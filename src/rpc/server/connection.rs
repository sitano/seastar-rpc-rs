//! Per-connection tasks behind a [`Server`](super::Server).
//!
//! The accept loop spawns one task per TCP connection. It reads the
//! client's negotiation first (the server never speaks first), then either
//! serves calls or, for a `STREAM_PARENT` connection, parks the negotiated
//! stream in the [`Registry`] for a handler on the parent to claim.
//!
//! A call connection reads requests and writes replies concurrently in one
//! task. Each handler is polled once in that task, and only one that has to
//! wait moves to a task of its own; replies go through one queue, and the
//! writer drains it, flushing once per batch. Reading waits for
//! memory admission before taking the next frame, which is how a busy
//! server pushes back on the socket.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::rpc::codec::exception::RemoteException;
use crate::rpc::codec::frame::{FrameLayout, HANDLER_DURATION_UNKNOWN, ResponseFrame};
use crate::rpc::codec::negotiation::{Features, read_negotiation, write_negotiation};
use crate::rpc::server::builder::Shared;
use crate::rpc::server::raw::{RawReplies, RawRequests, by_deadline};
use crate::rpc::server::{ConnInfo, Reply, Request};
use crate::rpc::stream::{StreamConnection, StreamId};
use crate::rpc::write_timeout::WriteTimeout;

/// Most replies written before one flush.
const MAX_BATCH: usize = 64;
/// Memory charged per request on top of its payload, for the frame and task.
const REQUEST_OVERHEAD: usize = 64;
/// Pause after a failed `accept` (e.g. out of file descriptors), so the loop
/// doesn't spin.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// A stream connection over TCP, as handed to handlers.
pub type TcpStreamConnection = StreamConnection<OwnedReadHalf, OwnedWriteHalf>;

/// Open call connections and the stream connections waiting to be claimed.
#[derive(Default)]
pub(crate) struct Registry {
    /// Negotiated call connections that still read requests, by id, with
    /// the number of their entries in `streams`.
    parents: HashMap<u64, usize>,
    /// Stream connections by their own id, not yet taken by a handler.
    streams: HashMap<u64, PendingStream>,
}

impl Registry {
    /// Remove the parked stream `id`, if any, and uncount it from its parent.
    fn remove_stream(&mut self, id: u64) -> Option<PendingStream> {
        let stream = self.streams.remove(&id)?;

        // The parent may be gone already; its count went with it.
        if let Some(parked) = self.parents.get_mut(&stream.parent) {
            *parked -= 1;
        }

        Some(stream)
    }
}

struct PendingStream {
    parent: u64,
    /// `None` while the negotiation reply is still being written.
    conn: Option<TcpStreamConnection>,
}

pub(super) async fn accept_loop(shared: Arc<Shared>, listener: TcpListener) {
    let mut conns = JoinSet::new();

    loop {
        tokio::select! {
            biased;

            () = shared.shutdown.cancelled() => break,

            // Reap finished connections so the set doesn't grow.
            Some(_) = conns.join_next(), if !conns.is_empty() => {}

            accepted = listener.accept() => match accepted {
                Ok((socket, peer)) => {
                    conns.spawn(handle(shared.clone(), socket, peer));
                }
                Err(_) => tokio::time::sleep(ACCEPT_BACKOFF).await,
            },
        }
    }

    // Stop accepting, then let every connection drain its in-flight calls.
    drop(listener);

    if let Some(deadline) = shared.config.shutdown_timeout {
        let drained = tokio::time::timeout(deadline, async {
            while conns.join_next().await.is_some() {}
        })
        .await;

        if drained.is_err() {
            // Out of time: stop the handlers still running (they live on
            // tasks of their own), then drop the connections with whatever
            // replies they still hold.
            shared.abort.cancel();
            conns.shutdown().await;
        }
    } else {
        // No deadline: a stuck handler or a peer that stops reading replies
        // keeps its connection, and so this loop, waiting forever.
        while conns.join_next().await.is_some() {}
    }

    // Cancelled handler tasks may still be running their drop on another
    // worker, and those of a connection whose writer failed end on their
    // own. Either way they end promptly; wait so none outlives shutdown.
    shared.handlers.close();
    shared.handlers.wait().await;
}

async fn handle(shared: Arc<Shared>, socket: TcpStream, peer: SocketAddr) {
    let _ = socket.set_nodelay(true);

    let (mut read, mut write) = socket.into_split();

    let deadline = shared.config.negotiation_deadline();

    // A peer that never negotiates must not hold up shutdown.
    let offer = tokio::select! {
        () = shared.shutdown.cancelled() => return,
        offer = by_deadline(deadline, read_negotiation(&mut read)) => match offer {
            Ok(offer) => offer,
            Err(_) => return,
        },
    };

    if let Some(parent) = offer.stream_parent {
        return accept_stream(&shared, read, write, &offer, parent, deadline).await;
    }

    let id = shared.config.streaming.then(|| shared.next_connection_id());
    let (reply, compression) = shared.config.negotiate(&offer, id);

    // Registered before the reply goes out, so a stream the client opens
    // right after negotiating finds its parent.
    let parent = id.map(|id| Parent::register(&shared, id));

    let write_timeout = shared.config.write_timeout;
    let mut timed = WriteTimeout::new(&mut write, write_timeout);

    if by_deadline(deadline, write_negotiation(&mut timed, &reply))
        .await
        .is_ok()
    {
        let layout = FrameLayout::new(&reply, shared.config.max_frame_size);
        let conn = Arc::new(ConnInfo {
            id,
            peer,
            features: reply,
            shared: shared.clone(),
        });

        let requests = RawRequests::new(read, layout, compression);
        let replies = RawReplies::new(write, layout, compression, write_timeout);

        serve_calls(conn, parent, requests, replies).await;
    }
}

/// A call connection's entry in the [`Registry`], removed on drop, so a
/// panic on the connection task cannot leave it and its streams behind.
struct Parent {
    shared: Arc<Shared>,
    id: u64,
}

impl Parent {
    fn register(shared: &Arc<Shared>, id: u64) -> Self {
        shared.registry.lock().unwrap().parents.insert(id, 0);

        Self {
            shared: shared.clone(),
            id,
        }
    }
}

impl Drop for Parent {
    fn drop(&mut self) {
        forget_parent(&self.shared, self.id);
    }
}

/// Read requests and write replies until the peer hangs up, the connection
/// fails or the server shuts down, then wait for running handlers to reply.
async fn serve_calls<R, W>(
    conn: Arc<ConnInfo>,
    parent: Option<Parent>,
    requests: RawRequests<R>,
    replies: RawReplies<W>,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (tx, rx) = mpsc::channel(conn.shared.config.reply_queue);

    // Polled together in this task: the reader never waits on a write it
    // can't make progress on, since the writer runs alongside it.
    let writer = write_replies(replies, rx);
    tokio::pin!(writer);

    let writer_done = tokio::select! {
        () = read_requests(&conn, requests, tx) => false,
        // The reader holds a sender, so the writer only ends early on a
        // write error (or write timeout).
        () = &mut writer => true,
    };

    // The parent is gone for streams from here on: unclaimed ones are
    // dropped, which aborts them on the client.
    drop(parent);

    // Handlers still running hold senders; the writer ends after the last
    // one has replied. A finished writer must not be polled again.
    if !writer_done {
        writer.await;
    }
}

async fn read_requests<R: AsyncRead + Unpin>(
    conn: &Arc<ConnInfo>,
    mut requests: RawRequests<R>,
    tx: mpsc::Sender<ResponseFrame>,
) {
    let shared = &conn.shared;

    loop {
        let frame = tokio::select! {
            biased;
            () = shared.shutdown.cancelled() => return,
            frame = requests.next() => frame,
        };

        // EOF, or a broken frame after which the stream can't be trusted.
        let Some(Ok(frame)) = frame else {
            return;
        };

        // A reply negates `msg_id` to mark an exception, which only works
        // for a positive id (and `-i64::MIN` overflows). Seastar clients
        // count from 1; anything else breaks the protocol, so hang up.
        if frame.msg_id <= 0 {
            return;
        }

        let received = Instant::now();

        let Some(handler) = shared.handler(frame.verb) else {
            let reply = exception(frame.msg_id, &RemoteException::UnknownVerb(frame.verb));

            if tx.send(reply).await.is_err() {
                return;
            }

            continue;
        };

        let cost = REQUEST_OVERHEAD + frame.payload.len();

        if cost > shared.config.max_memory {
            // Seastar only logs this for a no-wait verb: its client keeps no
            // pending entry for the `msg_id`, so a reply would be stray.
            if handler.no_wait {
                continue;
            }

            let msg = Bytes::from_static(b"request is larger than the server's memory limit");

            if tx
                .send(exception(frame.msg_id, &RemoteException::User(msg)))
                .await
                .is_err()
            {
                return;
            }

            continue;
        }

        // Admission: waits while handlers hold too much request memory.
        let permit = tokio::select! {
            biased;
            () = shared.shutdown.cancelled() => return,
            permit = shared.memory.clone().acquire_many_owned(
                u32::try_from(cost).expect("cost <= max_memory, which fits in u32"),
            ) => {
                permit.expect("memory semaphore is never closed")
            }
        };

        // `0` means "no timeout"; an overflowing deadline is as good as none.
        let deadline = (frame.timeout_ms != 0)
            .then(|| received.checked_add(Duration::from_millis(frame.timeout_ms)))
            .flatten();

        let request = Request {
            verb: frame.verb,
            msg_id: frame.msg_id,
            payload: frame.payload,
            deadline,
            conn: conn.clone(),
        };

        // The caller has given up, so the work and the reply would be wasted
        // (server guide §5 step 4). Only possible after waiting for admission.
        if request.deadline.is_some_and(|d| d <= Instant::now()) {
            continue;
        }

        let msg_id = request.msg_id;
        let start = Instant::now();

        // A panic is caught so it ends only this call, as it would on the
        // handler's own task: the call gets no reply. Building the future
        // runs user code too (for `verb`, decoding and the closure body).
        let Ok(mut call) = panic::catch_unwind(AssertUnwindSafe(|| (handler.call)(request))) else {
            continue;
        };

        // Poll the handler once here: most finish on the first poll, and
        // then they need no task and no wakeup, and their replies leave in
        // one flush with the others from the same read. Only a handler that
        // waits gets a task of its own.
        let first = std::future::poll_fn(|cx| {
            Poll::Ready(panic::catch_unwind(AssertUnwindSafe(|| {
                call.as_mut().poll(cx)
            })))
        })
        .await;

        match first {
            Ok(Poll::Ready(reply)) => {
                drop(permit);

                // No let chain: the MSRV (1.85) predates them.
                if let Some(frame) = reply_frame(msg_id, start, reply) {
                    if tx.send(frame).await.is_err() {
                        return;
                    }
                }
            }
            Ok(Poll::Pending) => {
                shared.handlers.spawn(run(
                    call,
                    msg_id,
                    start,
                    tx.clone(),
                    permit,
                    shared.abort.clone(),
                ));
            }
            Err(_) => {}
        }
    }
}

/// Finish a handler that did not complete on its first poll, and queue its
/// reply.
async fn run(
    call: BoxFuture<'static, Option<Reply>>,
    msg_id: i64,
    start: Instant,
    tx: mpsc::Sender<ResponseFrame>,
    _permit: OwnedSemaphorePermit,
    abort: CancellationToken,
) {
    let reply = tokio::select! {
        () = abort.cancelled() => return,
        // The writer failed and the connection is gone: no reply can be
        // sent, and the handler must not keep its memory permit.
        () = tx.closed() => return,
        reply = call => reply,
    };

    if let Some(frame) = reply_frame(msg_id, start, reply) {
        // A closed queue means the connection failed; nobody is left to tell.
        let _ = tx.send(frame).await;
    }
}

/// The reply frame for a handler's result, `None` for a one-way call.
fn reply_frame(msg_id: i64, start: Instant, reply: Option<Reply>) -> Option<ResponseFrame> {
    let reply = reply?;

    // Too long for u32 µs (~71 min) is reported as "not measured".
    let duration = u32::try_from(start.elapsed().as_micros()).unwrap_or(HANDLER_DURATION_UNKNOWN);

    Some(match reply {
        Ok(payload) => ResponseFrame {
            msg_id,
            handler_duration: Some(duration),
            payload,
        },
        Err(e) => ResponseFrame {
            msg_id: -msg_id,
            handler_duration: Some(duration),
            payload: e.encode(),
        },
    })
}

/// An exception reply for a request no handler ran for.
fn exception(msg_id: i64, e: &RemoteException) -> ResponseFrame {
    ResponseFrame {
        msg_id: -msg_id,
        handler_duration: Some(HANDLER_DURATION_UNKNOWN),
        payload: e.encode(),
    }
}

/// Write queued replies, flushing once per batch, until every sender is
/// gone; then shut the write side down.
async fn write_replies<W: AsyncWrite + Unpin>(
    mut replies: RawReplies<W>,
    mut rx: mpsc::Receiver<ResponseFrame>,
) {
    let mut batch = Vec::with_capacity(MAX_BATCH);

    while rx.recv_many(&mut batch, MAX_BATCH).await > 0 {
        // A handler's reply wakes this task, and tokio runs a task it just
        // woke next, ahead of the other handlers already queued. Flushing now
        // would write one reply per syscall. While other handlers still hold
        // a sender (the reader holds one more) and stepping aside brought in
        // more replies, step aside again, so the ready ones join this flush.
        // A lone call doesn't wait.
        while batch.len() < MAX_BATCH && rx.sender_strong_count() > 1 {
            tokio::task::yield_now().await;

            let before = batch.len();
            while batch.len() < MAX_BATCH {
                let Ok(frame) = rx.try_recv() else { break };
                batch.push(frame);
            }

            if batch.len() == before {
                break;
            }
        }

        for frame in batch.drain(..) {
            if replies.feed(frame).await.is_err() {
                return;
            }
        }

        if replies.flush().await.is_err() {
            return;
        }
    }

    let _ = replies.close().await;
}

/// Negotiate a stream connection and park it for its parent's handlers.
async fn accept_stream(
    shared: &Shared,
    read: OwnedReadHalf,
    mut write: OwnedWriteHalf,
    offer: &Features,
    parent: u64,
    deadline: Option<Instant>,
) {
    // Without streaming we handed out no ids, so any parent is unknown.
    if !shared.config.streaming {
        return;
    }

    let id = shared.next_connection_id();

    // Reserve the id before replying: once the client has the reply it may
    // pass the id in a call on the parent right away.
    {
        let mut registry = shared.registry.lock().unwrap();

        // Unknown or already closed parent: refuse by hanging up, like the
        // reference server does before replying. A parent at its limit of
        // unclaimed streams is refused the same way, so a client can't hold
        // sockets here without ever using them.
        match registry.parents.get_mut(&parent) {
            Some(parked) if *parked < shared.config.max_parked_streams => *parked += 1,
            _ => return,
        }

        registry
            .streams
            .insert(id, PendingStream { parent, conn: None });
    }

    let (reply, compression) = shared.config.negotiate(offer, Some(id));

    let timeout = shared.config.write_timeout;

    let mut timed = WriteTimeout::new(&mut write, timeout);

    if by_deadline(deadline, write_negotiation(&mut timed, &reply))
        .await
        .is_err()
    {
        shared.registry.lock().unwrap().remove_stream(id);
        shared.stream_ready.notify_waiters();
        return;
    }

    let layout = FrameLayout::new(&reply, shared.config.max_frame_size);
    let mut stream = StreamConnection::new(read, write, layout, compression, StreamId(id));
    stream.sink.set_write_timeout(timeout);

    // The slot is gone if the parent closed meanwhile; dropping the
    // connection then aborts the stream.
    if let Some(slot) = shared.registry.lock().unwrap().streams.get_mut(&id) {
        slot.conn = Some(stream);
    }

    shared.stream_ready.notify_waiters();
}

/// Take the stream `id` if it belongs to the call connection `parent`,
/// waiting while its negotiation finishes.
pub(super) async fn take_stream(
    shared: &Shared,
    parent: Option<u64>,
    id: StreamId,
) -> Option<TcpStreamConnection> {
    loop {
        // Registered before looking, so a wakeup between the look and the
        // wait isn't lost.
        let ready = shared.stream_ready.notified();
        tokio::pin!(ready);
        ready.as_mut().enable();

        {
            let mut registry = shared.registry.lock().unwrap();
            let slot = registry.streams.get_mut(&id.0)?;

            if Some(slot.parent) != parent {
                return None;
            }

            if let Some(stream) = slot.conn.take() {
                registry.remove_stream(id.0);
                return Some(stream);
            }
        }

        ready.await;
    }
}

/// Mark the call connection `id` closed and drop its unclaimed streams.
fn forget_parent(shared: &Shared, id: u64) {
    // Runs from `Parent::drop`, maybe while unwinding: a poisoned lock must
    // not turn that into a double panic (an abort).
    let mut registry = shared
        .registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    registry.parents.remove(&id);
    registry.streams.retain(|_, s| s.parent != id);

    drop(registry);

    // Handlers waiting on a dropped reservation must see it gone.
    shared.stream_ready.notify_waiters();
}
