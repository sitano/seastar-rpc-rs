//! The crate's server against its own client, over loopback TCP.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::future::join_all;
use seastar_rpc::rpc::codec::frame::HANDLER_DURATION_UNKNOWN;
use seastar_rpc::rpc::{
    CallOptions, Client, Compression, ConnectionId, Error, RemoteException, Server, ServerBuilder,
    StreamConnection, StreamId, Verb, to_payload,
};
use tokio::sync::{Notify, mpsc};

const ADD: Verb = 2;
const THROW: Verb = 4;
const FIRE: Verb = 5;
const SLOW: Verb = 7;
const ECHO: Verb = 15;
const DEADLINE: Verb = 30;
const DOUBLE: Verb = 18;
const MISSING: Verb = 99;
const COOKIE: Verb = 31;
const PANIC: Verb = 32;
const PANIC_SYNC: Verb = 33;

/// Panics before it returns a future, on the connection task.
fn panic_sync(_: ()) -> std::future::Ready<Result<(), Infallible>> {
    panic!("handler panicked on purpose before returning its future")
}

fn builder() -> ServerBuilder {
    Server::builder()
        .verb(ADD, |(a, b): (i32, i32)| async move {
            Ok::<_, Infallible>(a + b)
        })
        .verb(ECHO, |s: String| async move { Ok::<_, Infallible>(s) })
        .handler(THROW, |_req| async {
            Err(RemoteException::User(Bytes::from_static(b"exception!")))
        })
        .verb(SLOW, |ms: u64| async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            Ok::<_, Infallible>(ms)
        })
        .handler(DEADLINE, |req| async move {
            Ok(to_payload(&req.deadline.is_some()))
        })
        .handler(PANIC, |_req| async {
            panic!("handler panicked on purpose")
        })
        .verb(PANIC_SYNC, panic_sync)
        .handler(COOKIE, |req| async move {
            let cookie = req.features().isolation.clone().unwrap_or_default();
            Ok(to_payload(&cookie))
        })
        .handler(DOUBLE, |req| async move {
            let id: StreamId = req.decode()?;
            let StreamConnection {
                mut sink,
                mut source,
                ..
            } = req.take_stream(id).await?;

            tokio::spawn(async move {
                while let Ok(Some(x)) = source.recv_item::<i32>().await {
                    if sink.send_item(&(x * 2)).await.is_err() {
                        return;
                    }
                }
                let _ = sink.close().await;
            });

            Ok(to_payload(&id))
        })
}

async fn start(b: ServerBuilder) -> (Server, Client) {
    let server = b.bind("127.0.0.1:0").await.unwrap();
    let client = Client::builder()
        .default_timeout(Duration::from_secs(5))
        .connect(server.local_addr())
        .await
        .unwrap();

    (server, client)
}

#[tokio::test]
async fn typed_calls_and_exceptions() {
    let (_server, client) = start(builder()).await;

    assert_eq!(client.call::<_, i32>(ADD, (3, 4)).await.unwrap(), 7);
    assert_eq!(
        client.call::<_, String>(ECHO, "hello").await.unwrap(),
        "hello"
    );

    let err = client.call::<_, ()>(THROW, ()).await.unwrap_err();
    assert!(matches!(err, Error::Remote(m) if m.to_str() == Ok("exception!")));

    let err = client.call::<_, ()>(MISSING, ()).await.unwrap_err();
    assert!(matches!(err, Error::UnknownVerb(MISSING)));

    // Bad arguments: a USER exception instead of silence.
    let err = client.call::<_, i32>(ADD, 1i32).await.unwrap_err();
    assert!(matches!(err, Error::Remote(_)), "{err:?}");

    // The connection survives all of the above.
    assert_eq!(client.call::<_, i32>(ADD, (1, 1)).await.unwrap(), 2);
}

#[tokio::test]
async fn negotiated_features() {
    let (_server, client) = start(builder()).await;
    let f = client.features();

    assert!(f.timeout && f.handler_duration);
    assert!(f.compress.is_none());
    assert_eq!(client.connection_id(), Some(ConnectionId(1 << 16)));
    assert_eq!(client.call::<_, Bytes>(COOKIE, ()).await.unwrap(), "");

    // Handlers see the client's isolation cookie.
    let c = Client::builder()
        .isolation_cookie("statement")
        .connect(_server.local_addr())
        .await
        .unwrap();
    assert_eq!(c.call::<_, Bytes>(COOKIE, ()).await.unwrap(), "statement");

    // Each connection gets a fresh id.
    let (server, _) = start(builder().streaming(false)).await;
    let c = Client::builder()
        .connect(server.local_addr())
        .await
        .unwrap();
    assert_eq!(c.connection_id(), None);
    assert!(matches!(c.open_stream().await, Err(Error::Unsupported(_))));
}

#[tokio::test]
async fn deadline_reaches_handler() {
    let (_server, client) = start(builder()).await;

    assert!(client.call::<_, bool>(DEADLINE, ()).await.unwrap());

    let c = Client::builder()
        .offer_timeout(false)
        .default_timeout(Duration::from_secs(5))
        .connect(_server.local_addr())
        .await
        .unwrap();
    assert!(!c.call::<_, bool>(DEADLINE, ()).await.unwrap());
}

#[tokio::test]
async fn no_wait_handler_runs_without_reply() {
    let (tx, mut rx) = mpsc::channel(1);
    let b = builder().no_wait_handler(FIRE, move |req| {
        let tx = tx.clone();
        async move {
            tx.send(req.decode::<i32>().unwrap()).await.unwrap();
        }
    });
    let server = b.bind("127.0.0.1:0").await.unwrap();

    // On the raw layer, so a reply would show up as a frame.
    let conn = Client::builder()
        .connect_raw(server.local_addr())
        .await
        .unwrap();
    let (mut tx_raw, mut rx_raw) = (conn.sender, conn.receiver);

    tx_raw
        .send_request(1, FIRE, to_payload(&42i32), None)
        .await
        .unwrap();
    assert_eq!(rx.recv().await, Some(42));

    tx_raw
        .send_request(2, MISSING, Bytes::new(), None)
        .await
        .unwrap();
    let reply = rx_raw.next().await.unwrap().unwrap();

    // The first reply is the unknown verb one: nothing came for msg_id 1.
    assert_eq!(reply.msg_id, -2);
    assert_eq!(reply.handler_duration, Some(HANDLER_DURATION_UNKNOWN));
    assert_eq!(
        RemoteException::decode(reply.payload).unwrap(),
        RemoteException::UnknownVerb(MISSING)
    );
}

#[tokio::test]
async fn slow_call_does_not_block_others() {
    let (_server, client) = start(builder()).await;

    let slow = client.call::<_, u64>(SLOW, 2000u64);
    let fast = async {
        let n = client.call::<_, u64>(SLOW, 0u64).await.unwrap();
        (n, tokio::time::Instant::now())
    };
    let started = tokio::time::Instant::now();

    let (slow, (fast, fast_done)) = tokio::join!(slow, fast);

    assert_eq!(slow.unwrap(), 2000);
    assert_eq!(fast, 0);
    assert!(fast_done - started < Duration::from_millis(1000));
}

/// The first poll of a handler runs on the connection task; a panic there
/// must end only that call, as it would on a task of its own.
#[tokio::test]
async fn panicking_handler_keeps_connection() {
    let (_server, client) = start(builder()).await;

    let opts = CallOptions::default().timeout(Duration::from_millis(200));
    let panicked = client.call_with::<_, ()>(PANIC, (), opts);
    let sum = client.call::<_, i32>(ADD, (1, 2));
    let (panicked, sum) = tokio::join!(panicked, sum);

    assert!(matches!(panicked, Err(Error::Timeout)), "{panicked:?}");
    assert_eq!(sum.unwrap(), 3);
    assert_eq!(client.call::<_, i32>(ADD, (3, 4)).await.unwrap(), 7);
}

/// Building the handler's future runs user code too, on the connection task.
#[tokio::test]
async fn handler_panicking_before_its_future_keeps_connection() {
    let (_server, client) = start(builder()).await;

    let opts = CallOptions::default().timeout(Duration::from_millis(200));
    let panicked = client.call_with::<_, ()>(PANIC_SYNC, (), opts).await;

    assert!(matches!(panicked, Err(Error::Timeout)), "{panicked:?}");
    assert_eq!(client.call::<_, i32>(ADD, (3, 4)).await.unwrap(), 7);
}

/// An exception reply negates `msg_id`, so a non-positive id is a protocol
/// error: the server hangs up instead of replying (or overflowing).
#[tokio::test]
async fn non_positive_msg_id_closes_connection() {
    use bytes::BytesMut;
    use seastar_rpc::rpc::codec::frame::{FrameLayout, RequestCodec, RequestFrame};
    use seastar_rpc::rpc::codec::negotiation::{Features, read_negotiation, write_negotiation};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_util::codec::Encoder;

    let server = builder().bind("127.0.0.1:0").await.unwrap();

    for msg_id in [i64::MIN, -1, 0] {
        // By hand: the client's `RawSender` refuses to send such an id.
        let mut io = tokio::net::TcpStream::connect(server.local_addr())
            .await
            .unwrap();
        write_negotiation(&mut io, &Features::default())
            .await
            .unwrap();
        let reply = read_negotiation(&mut io).await.unwrap();

        // An unknown verb would get an exception reply carrying `-msg_id`.
        let mut buf = BytesMut::new();
        RequestCodec::new(FrameLayout::new(&reply, usize::MAX))
            .encode(RequestFrame::new(msg_id, MISSING, Bytes::new()), &mut buf)
            .unwrap();
        io.write_all(&buf).await.unwrap();

        let n = tokio::time::timeout(Duration::from_secs(5), io.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 0, "msg_id {msg_id}: expected EOF");
    }

    // The server and other clients are unaffected.
    let client = Client::builder()
        .connect(server.local_addr())
        .await
        .unwrap();
    assert_eq!(client.call::<_, i32>(ADD, (1, 2)).await.unwrap(), 3);
}

#[tokio::test]
async fn many_pipelined_calls() {
    let (_server, client) = start(builder()).await;

    let sums = join_all((0..500).map(|i| client.call::<_, i32>(ADD, (i, 1)))).await;

    for (i, s) in sums.into_iter().enumerate() {
        assert_eq!(s.unwrap(), i as i32 + 1);
    }

    let many = client
        .call_many::<_, i32>(ADD, (0..100).map(|i| (i, i)))
        .await
        .unwrap();
    assert_eq!(many.map(|r| r.unwrap()).sum::<i32>(), 9900);
}

#[tokio::test]
async fn compression_each_algorithm() {
    for algo in [Compression::Lz4, Compression::Lz4Fragmented] {
        let server = builder()
            .accept_compression([Compression::Lz4, Compression::Lz4Fragmented])
            .bind("127.0.0.1:0")
            .await
            .unwrap();
        let client = Client::builder()
            .offer_compression([algo])
            .connect(server.local_addr())
            .await
            .unwrap();

        assert_eq!(
            client.features().compress.as_deref(),
            Some(algo.name().as_bytes())
        );

        // Big enough to span several LZ4_FRAGMENTED chunks.
        let big = "x".repeat(100_000);
        assert_eq!(client.call::<_, String>(ECHO, &big).await.unwrap(), big);

        let err = client.call::<_, ()>(MISSING, ()).await.unwrap_err();
        assert!(matches!(err, Error::UnknownVerb(MISSING)));
    }
}

#[tokio::test]
async fn request_over_memory_limit_is_rejected() {
    let (_server, client) = start(builder().max_memory(1024)).await;

    let err = client
        .call::<_, String>(ECHO, "x".repeat(2048))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Remote(_)), "{err:?}");

    assert_eq!(client.call::<_, String>(ECHO, "ok").await.unwrap(), "ok");
}

#[tokio::test]
async fn no_wait_request_over_memory_limit_gets_no_reply() {
    let b = builder()
        .max_memory(1024)
        .no_wait_handler(FIRE, |_req| async { unreachable!("over the limit") });
    let server = b.bind("127.0.0.1:0").await.unwrap();

    // On the raw layer, so a reply would show up as a frame.
    let conn = Client::builder()
        .connect_raw(server.local_addr())
        .await
        .unwrap();
    let (mut tx_raw, mut rx_raw) = (conn.sender, conn.receiver);

    tx_raw
        .send_request(1, FIRE, Bytes::from(vec![0u8; 2048]), None)
        .await
        .unwrap();
    tx_raw
        .send_request(2, ECHO, to_payload(&"ok"), None)
        .await
        .unwrap();

    // The first frame back is the echo: nothing came for msg_id 1.
    let reply = rx_raw.next().await.unwrap().unwrap();
    assert_eq!(reply.msg_id, 2);
}

#[tokio::test]
async fn memory_limit_bounds_concurrent_handlers() {
    let running = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (r, p) = (running.clone(), peak.clone());

    // Each request costs at least 64 bytes of overhead: room for two at once.
    let b = Server::builder()
        .max_memory(150)
        .handler(SLOW, move |_req| {
            let (r, p) = (r.clone(), p.clone());
            async move {
                let now = r.fetch_add(1, Ordering::SeqCst) + 1;
                p.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                r.fetch_sub(1, Ordering::SeqCst);
                Ok(Bytes::new())
            }
        });
    let (_server, client) = start(b).await;

    let replies = join_all((0..10).map(|_| client.call::<_, ()>(SLOW, ()))).await;

    assert!(replies.into_iter().all(|r| r.is_ok()));
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn stream_both_directions() {
    let (_server, client) = start(builder()).await;

    let mut stream = client.open_stream().await.unwrap();
    let back: StreamId = client.call(DOUBLE, stream.id).await.unwrap();
    assert_eq!(back, stream.id);

    for i in 0..100 {
        stream.sink.feed_item(&i).await.unwrap();
    }
    stream.sink.close().await.unwrap();

    let mut got = Vec::new();
    while let Some(x) = stream.source.recv_item::<i32>().await.unwrap() {
        got.push(x);
    }
    assert_eq!(got, (0..100).map(|i| i * 2).collect::<Vec<_>>());

    tokio::time::timeout(Duration::from_secs(5), stream.finish())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn stream_rules() {
    let (server, client) = start(builder()).await;

    // An id that names no stream.
    let err = client
        .call::<_, StreamId>(DOUBLE, StreamId(12345))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Remote(_)), "{err:?}");

    // A stream can't be claimed from another connection.
    let stream = client.open_stream().await.unwrap();
    let other = Client::builder()
        .default_timeout(Duration::from_secs(5))
        .connect(server.local_addr())
        .await
        .unwrap();
    let err = other
        .call::<_, StreamId>(DOUBLE, stream.id)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Remote(_)), "{err:?}");
    assert_eq!(
        client.call::<_, StreamId>(DOUBLE, stream.id).await.unwrap(),
        stream.id
    );

    // A parent the server never handed out: refused during negotiation.
    let refused = Client::builder()
        .connect_stream(server.local_addr(), ConnectionId(0xdead << 16))
        .await;
    assert!(refused.is_err());
}

/// A parent at its limit of unclaimed streams is refused new ones until a
/// handler claims one.
#[tokio::test]
async fn parked_streams_per_parent_are_limited() {
    let (server, client) = start(builder().max_parked_streams(1)).await;

    let parked = client.open_stream().await.unwrap();
    assert!(client.open_stream().await.is_err());

    // Claiming the parked stream frees its place.
    assert_eq!(
        client.call::<_, StreamId>(DOUBLE, parked.id).await.unwrap(),
        parked.id
    );
    client.open_stream().await.unwrap();

    server.shutdown().await;
}

#[tokio::test]
async fn unclaimed_stream_dropped_with_parent() {
    let (server, client) = start(builder()).await;

    let mut stream = client.open_stream().await.unwrap();
    drop(client);

    // The server drops the parked stream, which ends our source.
    let end = tokio::time::timeout(Duration::from_secs(5), stream.source.next())
        .await
        .unwrap();
    assert!(matches!(end, Some(Err(Error::Closed)) | None), "{end:?}");

    server.shutdown().await;
}

#[tokio::test]
async fn shutdown_drains_in_flight_calls() {
    let entered = Arc::new(Notify::new());
    let e = entered.clone();
    let b = builder().handler(SLOW, move |_req| {
        let e = e.clone();
        async move {
            e.notify_one();
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(to_payload(&1u64))
        }
    });
    let (server, client) = start(b).await;
    let addr = server.local_addr();

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.call::<_, u64>(SLOW, ()).await }
    });

    entered.notified().await;
    tokio::time::timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap();

    // The handler that had started still got its reply out.
    assert_eq!(call.await.unwrap().unwrap(), 1);

    // No more requests on the old connection, nor new connections.
    let err = client
        .call_with::<_, i32>(
            ADD,
            (1, 2),
            CallOptions::default().timeout(Duration::from_secs(1)),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Closed | Error::Timeout), "{err:?}");
    assert!(Client::builder().connect(addr).await.is_err());
}

/// Counts drops of the handler futures that hold it.
struct Dropped(Arc<AtomicUsize>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// Multi-threaded: the cancelled handler is dropped on another worker, and
// shutdown must still not return before that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_timeout_drops_stuck_handler() {
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicUsize::new(0));
    let (e, d) = (entered.clone(), dropped.clone());
    let b = builder()
        .shutdown_timeout(Duration::from_millis(100))
        .handler(SLOW, move |_req| {
            let (e, guard) = (e.clone(), Dropped(d.clone()));
            async move {
                let _guard = guard;
                e.notify_one();
                std::future::pending().await
            }
        });
    let (server, client) = start(b).await;

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.call::<_, u64>(SLOW, ()).await }
    });

    entered.notified().await;
    tokio::time::timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap();

    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    let err = call.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Closed), "{err:?}");
}

#[tokio::test]
async fn write_timeout_drops_peer_that_stops_reading() {
    let server = builder()
        .write_timeout(Duration::from_millis(100))
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let conn = Client::builder()
        .connect_raw(server.local_addr())
        .await
        .unwrap();
    let (mut tx_raw, _rx_raw) = (conn.sender, conn.receiver);

    // Echo far more than the socket buffers hold and never read a reply.
    // Sending stalls too once the server's reader waits on its full reply
    // queue, so it runs on its own task.
    let big = "x".repeat(1 << 20);
    let flood = tokio::spawn(async move {
        for id in 1..=256 {
            if tx_raw
                .send_request(id, ECHO, to_payload(&big), None)
                .await
                .is_err()
            {
                return;
            }
        }
    });

    // Let the writer block on the full socket before shutting down.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // No `shutdown_timeout`: the write timeout alone frees the connection.
    tokio::time::timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap();
    flood.abort();
}

#[tokio::test]
async fn write_timeout_drops_pending_handlers() {
    const STUCK: Verb = 41;

    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicUsize::new(0));
    let (e, d) = (entered.clone(), dropped.clone());

    let server = builder()
        .write_timeout(Duration::from_millis(100))
        .handler(STUCK, move |_req| {
            let (e, guard) = (e.clone(), Dropped(d.clone()));
            async move {
                let _guard = guard;
                e.notify_one();
                std::future::pending().await
            }
        })
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let conn = Client::builder()
        .connect_raw(server.local_addr())
        .await
        .unwrap();
    let (mut tx_raw, _rx_raw) = (conn.sender, conn.receiver);

    tx_raw
        .send_request(1, STUCK, to_payload(&()), None)
        .await
        .unwrap();
    entered.notified().await;

    // Make the writer time out on replies nobody reads.
    let big = "x".repeat(1 << 20);
    let flood = tokio::spawn(async move {
        for id in 2..=256 {
            if tx_raw
                .send_request(id, ECHO, to_payload(&big), None)
                .await
                .is_err()
            {
                return;
            }
        }
    });

    // The connection fails without any shutdown, and takes the handler along.
    tokio::time::timeout(Duration::from_secs(5), async {
        while dropped.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    flood.abort();
    server.shutdown().await;
}

#[tokio::test]
async fn client_write_timeout_fails_calls_to_server_that_stops_reading() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Negotiates, then holds the connection and never reads a request.
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, write) = socket.into_split();
        let conn = Server::builder().handshake_raw(read, write).await.unwrap();
        std::future::pending::<()>().await;
        drop(conn);
    });

    let client = Client::builder()
        .write_timeout(Duration::from_millis(100))
        .connect(addr)
        .await
        .unwrap();

    // Far more than the socket buffers hold.
    let big = "x".repeat(1 << 20);
    let calls = (0..256).map(|_| client.call::<_, String>(ECHO, big.as_str()));
    let results = tokio::time::timeout(Duration::from_secs(5), join_all(calls))
        .await
        .unwrap();

    let err = results.into_iter().find_map(Result::err).unwrap();
    assert!(
        matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
        "{err:?}"
    );
    peer.abort();
}

#[tokio::test]
async fn write_timeout_fails_stream_sink_peer_does_not_read() {
    const FLOOD: Verb = 40;

    let (done_tx, mut done_rx) = mpsc::channel(1);
    let b = builder()
        .write_timeout(Duration::from_millis(100))
        .handler(FLOOD, move |req| {
            let done_tx = done_tx.clone();
            async move {
                let id: StreamId = req.decode()?;
                let mut stream = req.take_stream(id).await?;

                // Writes until the sink fails, then reports why.
                tokio::spawn(async move {
                    let big = "x".repeat(1 << 20);
                    let err = loop {
                        if let Err(e) = stream.sink.send_item(big.as_str()).await {
                            break e;
                        }
                    };
                    let _ = done_tx.send(err).await;
                });

                Ok(to_payload(&()))
            }
        });
    let (_server, client) = start(b).await;

    // Opened and named in a call, then never read.
    let stream = client.open_stream().await.unwrap();
    client.call::<_, ()>(FLOOD, stream.id).await.unwrap();

    let err = tokio::time::timeout(Duration::from_secs(5), done_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
        "{err:?}"
    );
    drop(stream);
}

#[tokio::test]
async fn write_timeout_fails_raw_sender_to_server_that_stops_reading() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Negotiates, then holds the connection and never reads a request.
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, write) = socket.into_split();
        let conn = Server::builder().handshake_raw(read, write).await.unwrap();
        std::future::pending::<()>().await;
        drop(conn);
    });

    let conn = Client::builder()
        .write_timeout(Duration::from_millis(100))
        .connect_raw(addr)
        .await
        .unwrap();
    let mut tx_raw = conn.sender;

    let big = to_payload(&"x".repeat(1 << 20));
    let flood = async {
        for id in 1.. {
            if let Err(e) = tx_raw.send_request(id, ECHO, big.clone(), None).await {
                return e;
            }
        }
        unreachable!()
    };
    let err = tokio::time::timeout(Duration::from_secs(5), flood)
        .await
        .unwrap();

    assert!(
        matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
        "{err:?}"
    );
    peer.abort();
}

#[tokio::test]
async fn shutdown_with_idle_unnegotiated_peer() {
    let server = builder().bind("127.0.0.1:0").await.unwrap();

    // Connects but never sends a negotiation frame.
    let _idle = tokio::net::TcpStream::connect(server.local_addr())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    tokio::time::timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn silent_peer_dropped_after_negotiation_timeout() {
    use tokio::io::AsyncReadExt;

    let server = builder()
        .negotiation_timeout(Duration::from_millis(50))
        .bind("127.0.0.1:0")
        .await
        .unwrap();

    let mut idle = tokio::net::TcpStream::connect(server.local_addr())
        .await
        .unwrap();

    // The server hangs up without a word: EOF, not a negotiation reply.
    let n = tokio::time::timeout(Duration::from_secs(5), idle.read(&mut [0; 1]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n, 0);

    // A prompt client is unaffected.
    let c = Client::builder()
        .connect(server.local_addr())
        .await
        .unwrap();
    assert_eq!(c.call::<_, i32>(ADD, (1, 2)).await.unwrap(), 3);
}

#[tokio::test]
async fn negotiation_timeout_covers_the_reply_write() {
    use seastar_rpc::rpc::codec::negotiation::{Features, write_negotiation};

    // A 1-byte pipe: the server's reply can't fit while the client reads
    // nothing, like a peer with a zero receive window.
    let (mut client_io, server_io) = tokio::io::duplex(1);

    tokio::spawn(async move {
        write_negotiation(&mut client_io, &Features::default())
            .await
            .unwrap();
        std::future::pending::<()>().await;
    });

    let (read, write) = tokio::io::split(server_io);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        Server::builder()
            .negotiation_timeout(Duration::from_millis(50))
            .handshake_raw(read, write),
    )
    .await
    .unwrap();

    assert!(matches!(res, Err(Error::Timeout)), "{res:?}");
}

#[tokio::test]
async fn raw_server_over_any_transport() {
    use futures_util::SinkExt;
    use seastar_rpc::rpc::raw::ResponseFrame;
    use seastar_rpc::rpc::server::RawServerConnection;

    let (client_io, server_io) = tokio::io::duplex(64 * 1024);

    let server = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        let RawServerConnection {
            mut requests,
            mut replies,
            offer,
            features,
            ..
        } = Server::builder()
            .accept_compression([Compression::Lz4])
            .handshake_raw(read, write)
            .await
            .unwrap();

        assert!(offer.compress.is_some());
        assert_eq!(features.compress.as_deref(), Some(&b"LZ4"[..]));
        assert_eq!(features.connection_id, None);

        // Echo ECHO, and answer anything else with UNKNOWN_VERB.
        while let Some(req) = requests.next().await {
            let req = req.unwrap();
            let reply = if req.verb == ECHO {
                ResponseFrame {
                    msg_id: req.msg_id,
                    handler_duration: None,
                    payload: req.payload,
                }
            } else {
                ResponseFrame {
                    msg_id: -req.msg_id,
                    handler_duration: None,
                    payload: RemoteException::UnknownVerb(req.verb).encode(),
                }
            };
            replies.send(reply).await.unwrap();
        }
    });

    let (read, write) = tokio::io::split(client_io);
    let client = Client::builder()
        .offer_compression([Compression::Lz4])
        .handshake(read, write)
        .await
        .unwrap();

    let big = "x".repeat(100_000);
    assert_eq!(client.call::<_, String>(ECHO, &big).await.unwrap(), big);

    let err = client.call::<_, ()>(MISSING, ()).await.unwrap_err();
    assert!(matches!(err, Error::UnknownVerb(MISSING)), "{err:?}");

    drop(client);
    server.await.unwrap();
}
