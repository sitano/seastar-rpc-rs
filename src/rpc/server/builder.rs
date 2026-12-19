use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use tokio::net::{TcpListener, ToSocketAddrs};
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::rpc::codec::compress::Compression;
use crate::rpc::codec::exception::RemoteException;
use crate::rpc::codec::negotiation::Features;
use crate::rpc::codec::serialize::{Decode, Encode, from_payload, to_payload};
use crate::rpc::error::Result;
use crate::rpc::server::connection::{self, Registry};
use crate::rpc::server::{Reply, Request, Server};
use crate::rpc::verb::Verb;

/// A registered verb handler.
#[derive(Clone)]
pub(super) struct Handler {
    /// Runs the call. `None` means "send no reply".
    pub call: Arc<dyn Fn(Request) -> BoxFuture<'static, Option<Reply>> + Send + Sync>,
    /// Registered with `no_wait_handler`: the server never replies, not even
    /// with an exception it raises before the handler runs.
    pub no_wait: bool,
}

/// Configures a [`Server`]: its verb handlers and the features it accepts.
///
/// ```no_run
/// # async fn f() -> seastar_rpc::rpc::Result<()> {
/// use std::convert::Infallible;
/// use seastar_rpc::rpc::{Server, Verb};
///
/// /// `int (int, int)`
/// const ADD: Verb = 2;
///
/// let server = Server::builder()
///     .verb(ADD, |(a, b): (i32, i32)| async move { Ok::<_, Infallible>(a + b) })
///     .bind("127.0.0.1:10000")
///     .await?;
/// # server.shutdown().await;
/// # Ok(()) }
/// ```
pub struct ServerBuilder {
    handlers: HashMap<Verb, Handler>,
    pub(super) max_frame_size: usize,
    pub(super) max_memory: usize,
    pub(super) reply_queue: usize,
    pub(super) max_parked_streams: usize,
    pub(super) negotiation_timeout: Option<Duration>,
    pub(super) shutdown_timeout: Option<Duration>,
    pub(super) write_timeout: Option<Duration>,
    accept_timeout: bool,
    accept_handler_duration: bool,
    compression: Vec<Compression>,
    pub(super) streaming: bool,
}

impl std::fmt::Debug for ServerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerBuilder")
            .field("verbs", &self.handlers.keys().collect::<Vec<_>>())
            .field("max_frame_size", &self.max_frame_size)
            .field("max_memory", &self.max_memory)
            .field("reply_queue", &self.reply_queue)
            .field("max_parked_streams", &self.max_parked_streams)
            .field("negotiation_timeout", &self.negotiation_timeout)
            .field("shutdown_timeout", &self.shutdown_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("accept_timeout", &self.accept_timeout)
            .field("accept_handler_duration", &self.accept_handler_duration)
            .field("compression", &self.compression)
            .field("streaming", &self.streaming)
            .finish()
    }
}

impl Default for ServerBuilder {
    fn default() -> Self {
        ServerBuilder {
            handlers: HashMap::new(),
            max_frame_size: 16 * 1024 * 1024,
            max_memory: 64 * 1024 * 1024,
            reply_queue: 1024,
            max_parked_streams: 64,
            negotiation_timeout: None,
            shutdown_timeout: None,
            write_timeout: None,
            accept_timeout: true,
            accept_handler_duration: true,
            compression: Vec::new(),
            streaming: true,
        }
    }
}

impl ServerBuilder {
    /// A builder with no handlers and the default limits and features.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a handler for `verb` that sees the whole [`Request`] and
    /// returns the encoded reply payload, or an exception for the caller.
    /// Registering a verb again replaces its handler.
    ///
    /// ```no_run
    /// # fn f(b: seastar_rpc::rpc::ServerBuilder) -> seastar_rpc::rpc::ServerBuilder {
    /// use seastar_rpc::rpc::to_payload;
    ///
    /// b.handler(15, |req| async move {
    ///     let s: String = req.decode()?;
    ///     Ok(to_payload(&s))
    /// })
    /// # }
    /// ```
    #[must_use]
    pub fn handler<F, Fut>(mut self, verb: Verb, f: F) -> Self
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Reply> + Send + 'static,
    {
        // shortcut: one boxed future per call, on top of the task spawn; a
        // generic handler table would avoid it at the cost of a typed server.
        let handler = Handler {
            call: Arc::new(move |req| f(req).map(Some).boxed()),
            no_wait: false,
        };

        self.handlers.insert(verb, handler);
        self
    }

    /// Register a no-wait verb (`rpc::no_wait_type`): the handler runs and
    /// no reply is ever sent.
    #[must_use]
    pub fn no_wait_handler<F, Fut>(mut self, verb: Verb, f: F) -> Self
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler = Handler {
            call: Arc::new(move |req| f(req).map(|()| None).boxed()),
            no_wait: true,
        };

        self.handlers.insert(verb, handler);
        self
    }

    /// Register a typed handler: the payload is decoded as `Args` and the
    /// returned value encoded as the reply. A payload that doesn't decode is
    /// sent back as a `USER` exception with the decode error's message. An
    /// `Err` from the handler is sent back as the [`RemoteException`] it
    /// converts into, so the handler chooses what the caller sees; use
    /// [`Infallible`](std::convert::Infallible) for a handler that can't fail.
    #[must_use]
    pub fn verb<Args, Ret, E, F, Fut>(self, verb: Verb, f: F) -> Self
    where
        Args: Decode,
        Ret: Encode,
        E: Into<RemoteException>,
        F: Fn(Args) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Ret, E>> + Send + 'static,
    {
        self.handler(verb, move |req: Request| {
            // Decode before the future, so it doesn't borrow `f`.
            let call = from_payload::<Args>(req.payload).map(&f);

            async move {
                let ret = call?.await.map_err(Into::into)?;

                Ok(to_payload(&ret))
            }
        })
    }

    /// Largest request payload accepted; bigger frames close the connection.
    #[must_use]
    pub fn max_frame_size(mut self, bytes: usize) -> Self {
        self.max_frame_size = bytes;
        self
    }

    /// Bound on the payload bytes of requests being handled at once, across
    /// all connections (server guide §10). A connection
    /// stops reading while the bound is reached; a single request larger
    /// than it is answered with a `USER` exception. Capped at `u32::MAX`.
    #[must_use]
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.max_memory = bytes.clamp(1, u32::MAX as usize);
        self
    }

    /// Capacity of each connection's queue of replies waiting to be written.
    #[must_use]
    pub fn reply_queue(mut self, capacity: usize) -> Self {
        self.reply_queue = capacity.max(1);
        self
    }

    /// Most stream connections one call connection may have open and not
    /// yet claimed by a handler (default: 64). Past it the server hangs up
    /// on a new stream connection during negotiation, as it does for an
    /// unknown parent. Without a bound a client could open streams and never
    /// use them, holding a socket each until its connection closes.
    #[must_use]
    pub fn max_parked_streams(mut self, n: usize) -> Self {
        self.max_parked_streams = n;
        self
    }

    /// How long a new connection may take to negotiate, from accept until
    /// the server's reply is written, before the server hangs up (default:
    /// no limit). Without one, a peer that connects and stays silent, or
    /// never reads the reply, holds a task until shutdown.
    /// [`write_timeout`](Self::write_timeout) applies to the reply as well;
    /// whichever runs out first wins.
    #[must_use]
    pub fn negotiation_timeout(mut self, timeout: Duration) -> Self {
        self.negotiation_timeout = Some(timeout);
        self
    }

    /// How long a write to a call connection may wait for the peer to make
    /// room before the server hangs up (default: no limit). Only time with
    /// no progress at all counts, so a slow peer that keeps reading is fine.
    /// Without one, a peer that stops reading replies stalls its connection
    /// for good: handlers waiting to queue a reply keep their share of
    /// `max_memory`, and [`Server::shutdown`] waits for it. Stream
    /// connections handed to handlers get it too: a stuck sink write fails
    /// with the I/O error.
    #[must_use]
    pub fn write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = Some(timeout);
        self
    }

    /// How long a shutdown waits for connections to drain before it gives up
    /// on them (default: no limit). Past the deadline, handlers still
    /// running are dropped with their calls unanswered, and connections are
    /// closed with replies still queued. Without one, a handler that never
    /// finishes or a peer that stops reading replies keeps
    /// [`Server::shutdown`] waiting forever.
    #[must_use]
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = Some(timeout);
        self
    }

    /// Accept the client's `TIMEOUT` feature (default on). Requests whose
    /// deadline passed before their handler starts are then dropped unanswered.
    #[must_use]
    pub fn accept_timeout(mut self, on: bool) -> Self {
        self.accept_timeout = on;
        self
    }

    /// Accept the client's `HANDLER_DURATION` feature (default on).
    #[must_use]
    pub fn accept_handler_duration(mut self, on: bool) -> Self {
        self.accept_handler_duration = on;
        self
    }

    /// Algorithms the server accepts for `COMPRESS` (default none). The
    /// first one in the client's list that is also here wins.
    #[must_use]
    pub fn accept_compression(mut self, algos: impl IntoIterator<Item = Compression>) -> Self {
        self.compression = algos.into_iter().collect();
        self
    }

    /// Accept stream connections (default on). The server then sends
    /// `CONNECTION_ID` on every connection; when off it sends none and
    /// refuses connections offering `STREAM_PARENT`.
    #[must_use]
    pub fn streaming(mut self, on: bool) -> Self {
        self.streaming = on;
        self
    }

    /// Bind a TCP listener and start serving it.
    ///
    /// # Errors
    ///
    /// An I/O error from binding.
    pub async fn bind(self, addr: impl ToSocketAddrs) -> Result<Server> {
        self.serve(TcpListener::bind(addr).await?)
    }

    /// Start serving connections accepted from `listener` on a background
    /// task. Needs a running tokio runtime.
    ///
    /// # Errors
    ///
    /// An I/O error if the listener has no local address.
    pub fn serve(self, listener: TcpListener) -> Result<Server> {
        let local_addr = listener.local_addr()?;
        let shutdown = CancellationToken::new();

        let shared = Arc::new(Shared {
            memory: Arc::new(Semaphore::new(self.max_memory)),
            shutdown: shutdown.clone(),
            abort: CancellationToken::new(),
            handlers: TaskTracker::new(),
            registry: std::sync::Mutex::default(),
            stream_ready: Notify::new(),
            next_id: std::sync::atomic::AtomicU64::new(0),
            config: self,
        });

        let task = tokio::spawn(connection::accept_loop(shared, listener));

        Ok(Server {
            local_addr,
            shutdown,
            task,
        })
    }

    /// The reply to a client's negotiation offer, and the compression it
    /// settles on.
    pub(super) fn negotiate(
        &self,
        offer: &Features,
        connection_id: Option<u64>,
    ) -> (Features, Option<Compression>) {
        // The offer is a comma-separated list (`multi_algo_compressor_factory`).
        let compression = offer.compress.as_deref().and_then(|list| {
            list.split(|b| *b == b',')
                .filter_map(|name| Compression::from_name(name.trim_ascii()))
                .find(|c| self.compression.contains(c))
        });

        let reply = Features {
            compress: compression.map(|c| Bytes::from_static(c.name().as_bytes())),
            // Stream frames have no timeout field.
            timeout: offer.timeout && self.accept_timeout && offer.stream_parent.is_none(),
            connection_id,
            // Never echoed back (server guide §9).
            stream_parent: None,
            // Echoed unchanged, like the reference server.
            isolation: offer.isolation.clone(),
            handler_duration: offer.handler_duration && self.accept_handler_duration,
        };

        (reply, compression)
    }
}

/// State every connection of one server shares.
pub(super) struct Shared {
    pub config: ServerBuilder,
    /// Admission of request bytes, `max_memory` permits.
    pub memory: Arc<Semaphore>,
    pub shutdown: CancellationToken,
    /// Cancelled when `shutdown_timeout` runs out: running handlers stop.
    pub abort: CancellationToken,
    /// Handlers that did not finish on their first poll, each on its own
    /// task. Shutdown waits for them, so none outlives it.
    pub handlers: TaskTracker,
    pub registry: std::sync::Mutex<Registry>,
    /// Woken whenever a stream connection finishes negotiating.
    pub stream_ready: Notify,
    /// Last connection counter handed out.
    pub next_id: std::sync::atomic::AtomicU64,
}

impl Shared {
    pub fn handler(&self, verb: Verb) -> Option<&Handler> {
        self.config.handlers.get(&verb)
    }

    /// A fresh connection id: a counter that is never reused in bits 63..16
    /// and shard 0 in bits 15..0, like the reference layout.
    pub fn next_connection_id(&self) -> u64 {
        let n = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;

        n << 16
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiate_picks_first_supported_in_client_order() {
        let b = ServerBuilder::new().accept_compression([Compression::Lz4]);
        let offer = Features {
            compress: Some(Bytes::from_static(b"ZSTD, LZ4_FRAGMENTED,LZ4")),
            timeout: true,
            handler_duration: true,
            isolation: Some(Bytes::from_static(b"cookie")),
            ..Default::default()
        };

        let (reply, c) = b.negotiate(&offer, Some(1 << 16));

        assert_eq!(c, Some(Compression::Lz4));
        assert_eq!(reply.compress.as_deref(), Some(&b"LZ4"[..]));
        assert!(reply.timeout && reply.handler_duration);
        assert_eq!(reply.isolation, offer.isolation);
        assert_eq!(reply.connection_id, Some(1 << 16));
    }

    #[test]
    fn negotiate_declines_what_is_off_or_unsupported() {
        let b = ServerBuilder::new()
            .accept_timeout(false)
            .accept_handler_duration(false);
        let offer = Features {
            compress: Some(Bytes::from_static(b"LZ4")),
            timeout: true,
            handler_duration: true,
            ..Default::default()
        };

        let (reply, c) = b.negotiate(&offer, None);

        assert_eq!(c, None);
        assert_eq!(reply, Features::default());
    }

    #[test]
    fn stream_connection_never_gets_timeout_or_parent_echo() {
        let offer = Features {
            timeout: true,
            stream_parent: Some(1 << 16),
            ..Default::default()
        };

        let (reply, _) = ServerBuilder::new().negotiate(&offer, Some(2 << 16));

        assert!(!reply.timeout);
        assert_eq!(reply.stream_parent, None);
    }
}
