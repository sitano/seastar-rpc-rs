//! Server: accepts Seastar RPC connections and dispatches calls to verb
//! handlers (server guide, `docs/rpc-wire-protocol-server-guide.md`).
//!
//! Register a handler per verb on a [`ServerBuilder`], then
//! [`bind`](ServerBuilder::bind) or [`serve`](ServerBuilder::serve) a
//! listener. Each connection negotiates the features its client offers
//! that the builder accepts. Calls on one connection run concurrently and
//! replies go out in completion order. A verb with no handler gets an
//! `UNKNOWN_VERB` exception.
//!
//! A handler is first polled on its connection's task, and moves to a task
//! of its own only if it has to wait. Most handlers finish on that first
//! poll, so a call usually costs no task, and the replies to requests that
//! arrived together leave in one write. The flip side: the code before a
//! handler's first `.await` holds up the other calls on its connection, so
//! CPU-heavy work belongs in `tokio::task::spawn_blocking` or behind an
//! await.
//!
//! ```no_run
//! # async fn f() -> seastar_rpc::rpc::Result<()> {
//! use std::convert::Infallible;
//! use seastar_rpc::rpc::{RemoteException, Server, Verb};
//!
//! /// `int (int, int)`
//! const ADD: Verb = 2;
//! /// `void ()`, always throws
//! const THROW: Verb = 4;
//!
//! let server = Server::builder()
//!     .verb(ADD, |(a, b): (i32, i32)| async move { Ok::<_, Infallible>(a + b) })
//!     .handler(THROW, |_req| async { Err(RemoteException::User("exception!".into())) })
//!     .bind("127.0.0.1:10000")
//!     .await?;
//!
//! tokio::signal::ctrl_c().await?;
//! server.shutdown().await;
//! # Ok(()) }
//! ```
//!
//! # Streams
//!
//! With [`streaming`](ServerBuilder::streaming) on (the default) the server
//! sends every connection its `CONNECTION_ID` and accepts stream
//! connections naming an open one as their parent. A handler gets the
//! [`StreamId`] from the call's payload and claims the stream with
//! [`Request::take_stream`]. A verb returning `rpc::sink<..>` replies with
//! the same id.
//!
//! ```no_run
//! # fn f(b: seastar_rpc::rpc::ServerBuilder) -> seastar_rpc::rpc::ServerBuilder {
//! use seastar_rpc::rpc::{StreamConnection, StreamId, to_payload};
//!
//! // `rpc::sink<int> (rpc::source<int>)`: doubles every int.
//! b.handler(18, |req| async move {
//!     let id: StreamId = req.decode()?;
//!     let StreamConnection { mut sink, mut source, .. } = req.take_stream(id).await?;
//!
//!     tokio::spawn(async move {
//!         while let Ok(Some(x)) = source.recv_item::<i32>().await {
//!             if sink.send_item(&(x * 2)).await.is_err() {
//!                 break;
//!             }
//!         }
//!         // EOS for our direction; dropping the halves then ends the
//!         // connection, which the client's `finish` waits for.
//!         let _ = sink.close().await;
//!     });
//!
//!     Ok(to_payload(&id))
//! })
//! # }
//! ```
//!
//! Don't call [`StreamConnection::finish`](crate::rpc::StreamConnection::finish) on the server side: it waits for
//! the peer to close the connection, and a Seastar or `seastar-rpc` client
//! waits for the server to do that. Close the sink once done writing, read
//! the source to its end, and drop the connection. A stream nobody claims
//! is dropped when its parent connection closes.
//!
//! # Shutdown
//!
//! [`Server::shutdown`] stops accepting connections and reading requests,
//! lets running handlers finish and send their replies, then closes every
//! connection. Dropping the [`Server`] starts the same shutdown without
//! waiting for it. Streams already claimed by handlers are theirs and are
//! not closed. With no [`ServerBuilder::shutdown_timeout`], shutdown waits
//! as long as the slowest handler and the slowest peer take, possibly
//! forever.
//!
//! # Raw connections
//!
//! [`ServerBuilder::handshake_raw`] negotiates over any transport and hands
//! back a `Stream` of request frames and a `Sink` of replies, for a caller
//! that wants to dispatch calls itself.
//!
//! ```no_run
//! # async fn f(socket: tokio::net::TcpStream) -> seastar_rpc::rpc::Result<()> {
//! use futures_util::{SinkExt, StreamExt};
//! use seastar_rpc::rpc::Server;
//! use seastar_rpc::rpc::raw::ResponseFrame;
//! use seastar_rpc::rpc::server::RawServerConnection;
//!
//! let (read, write) = socket.into_split();
//! let RawServerConnection { mut requests, mut replies, .. } =
//!     Server::builder().handshake_raw(read, write).await?;
//!
//! // Echo every payload back.
//! while let Some(req) = requests.next().await {
//!     let req = req?;
//!     replies
//!         .send(ResponseFrame { msg_id: req.msg_id, handler_duration: None, payload: req.payload })
//!         .await?;
//! }
//! # Ok(()) }
//! ```

mod builder;
mod connection;
mod raw;

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use self::builder::ServerBuilder;
use self::builder::Shared;
pub use self::connection::TcpStreamConnection;
pub use self::raw::{RawReplies, RawRequests, RawServerConnection};
use crate::rpc::codec::exception::RemoteException;
use crate::rpc::codec::negotiation::Features;
use crate::rpc::codec::serialize::{Decode, from_payload};
use crate::rpc::error::DecodeError;
use crate::rpc::stream::{ConnectionId, StreamId};
use crate::rpc::verb::Verb;

/// What a handler returns: the encoded reply payload, or an exception sent
/// back in its place.
pub type Reply = std::result::Result<Bytes, RemoteException>;

/// A running server. Dropping it starts a shutdown in the background; use
/// [`shutdown`](Self::shutdown) to wait for it.
#[derive(Debug)]
pub struct Server {
    local_addr: SocketAddr,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl Server {
    /// Start configuring a server; same as [`ServerBuilder::new`].
    #[must_use]
    pub fn builder() -> ServerBuilder {
        ServerBuilder::new()
    }

    /// The address the listener is bound to.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stop accepting connections and reading requests, wait for running
    /// handlers to reply, and close every connection.
    ///
    /// Without a [`ServerBuilder::shutdown_timeout`] this may never return.
    /// Each connection waits until every reply it owes is written, so two
    /// things can block it for good: a handler that never finishes (a long
    /// poll, a deadlock), and a peer that stops reading, which fills the
    /// socket buffer and leaves the reply writer stuck in a write. One such
    /// connection holds up the whole shutdown. With a timeout set, those
    /// handlers are dropped and those connections closed once it runs out.
    pub async fn shutdown(mut self) {
        self.shutdown.cancel();

        // A panic in the accept loop has nothing left to clean up.
        let _ = (&mut self.task).await;
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

/// One call, as a handler sees it.
#[derive(Debug)]
#[non_exhaustive]
pub struct Request {
    /// The verb the caller asked for, which picked this handler.
    pub verb: Verb,
    /// The caller's id for this call, unique on its connection. The server
    /// sends the reply under it; handlers only need it for logging.
    pub msg_id: i64,
    /// The encoded arguments.
    pub payload: Bytes,
    /// When the caller stops waiting, if it sent a timeout (`TIMEOUT`
    /// negotiated and non-zero). Handlers may give up past it; the reply is
    /// still sent.
    pub deadline: Option<Instant>,
    conn: Arc<ConnInfo>,
}

/// The connection a request came in on.
struct ConnInfo {
    id: Option<u64>,
    peer: SocketAddr,
    /// What the server replied to the client's negotiation.
    features: Features,
    shared: Arc<Shared>,
}

impl std::fmt::Debug for ConnInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnInfo")
            .field("id", &self.id)
            .field("peer", &self.peer)
            .field("features", &self.features)
            .finish_non_exhaustive()
    }
}

impl Request {
    /// Decode the whole payload as `T`.
    ///
    /// # Errors
    ///
    /// A decode error if the payload is not exactly one `T`.
    pub fn decode<T: Decode>(&self) -> std::result::Result<T, DecodeError> {
        from_payload(self.payload.clone())
    }

    /// Address of the client.
    #[must_use]
    pub fn peer_addr(&self) -> SocketAddr {
        self.conn.peer
    }

    /// Id the server gave this connection, if streaming is on.
    #[must_use]
    pub fn connection_id(&self) -> Option<ConnectionId> {
        self.conn.id.map(ConnectionId)
    }

    /// Features negotiated on this connection, as the server sent them.
    /// `isolation` is the client's `ISOLATION` cookie, which a Seastar
    /// server uses to pick the scheduling group for the connection's calls.
    #[must_use]
    pub fn features(&self) -> &Features {
        &self.conn.features
    }

    /// Claim the stream connection `id`, which a call passes for an
    /// `rpc::sink` / `rpc::source` argument. Each stream can be taken once,
    /// and only by calls on its parent connection.
    ///
    /// # Errors
    ///
    /// A `USER` [`RemoteException`] if no stream of this connection has that
    /// id, or it was already taken. The id came from the caller, so `?` in a
    /// handler sends that exception back as is.
    pub async fn take_stream(
        &self,
        id: StreamId,
    ) -> std::result::Result<TcpStreamConnection, RemoteException> {
        connection::take_stream(&self.conn.shared, self.conn.id, id)
            .await
            .ok_or_else(|| RemoteException::User("no such stream on this connection".into()))
    }
}

/// A payload that doesn't decode becomes a `USER` exception with the
/// decode error's message. The caller sent that payload, so the message
/// tells it nothing it didn't already have.
///
/// There is deliberately no `From<`[`Error`](crate::rpc::Error)`>`: with
/// it, `?` on any error in a handler would send `e.to_string()` to the
/// caller, and that text can carry I/O errors, peer addresses and protocol
/// details of this server. A handler that wants to report such an error
/// builds the [`RemoteException`] itself and chooses what the caller sees.
impl From<DecodeError> for RemoteException {
    fn from(e: DecodeError) -> Self {
        RemoteException::User(e.to_string().into())
    }
}

/// Lets a typed handler that can't fail return `Result<_, Infallible>`.
impl From<std::convert::Infallible> for RemoteException {
    fn from(e: std::convert::Infallible) -> Self {
        match e {}
    }
}
