//! A Rust server with the verb table of the C++ reference server in
//! `examples/seastar` (see its `HACKING.md`), so the C++ client, the other
//! examples and the interop tests can run against it.
//!
//! ```text
//! cargo run --example server [-- [host:port]]
//! ```
//!
//! It accepts `LZ4` and `LZ4_FRAGMENTED` compression, like `rpc_server
//! --compress true`, and stops on Ctrl-C after in-flight calls reply.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use seastar_rpc::rpc::{
    Compression, RemoteException, Server, ServerBuilder, StreamConnection, StreamId,
    TcpStreamConnection, to_payload,
};

// jemalloc for steadier numbers under many threads than the system allocator.
#[cfg(not(any(dhat_heap, target_env = "msvc")))]
#[global_allocator]
static JEMALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:10000".into());
    let server = reference_server().bind(&addr).await?;

    println!("Rust RPC server listening on {} ...", server.local_addr());

    tokio::signal::ctrl_c().await?;
    server.shutdown().await;

    Ok(())
}

/// The C++ reference server's verb table. `tests/interop_server.rs` includes
/// this file to run the C++ client against it.
pub fn reference_server() -> ServerBuilder {
    let counter = Arc::new(AtomicU64::new(0));

    Server::builder()
        .accept_compression([Compression::Lz4, Compression::Lz4Fragmented])
        // Verb 14 relies on the reference server's 10 MB limit.
        .max_memory(10_000_000)
        .verb(1, move |i: i32| {
            let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
            async move {
                println!("test1 count {n} got {i}");
                ok(())
            }
        })
        .verb(2, |(a, b): (i32, i32)| async move {
            println!("test2 got {a} {b}");
            ok(a + b)
        })
        .verb(3, |x: f64| async move {
            println!("test3 got {x}");
            ok(x.sin())
        })
        .handler(4, |_req| async {
            println!("test4 throw!");
            Err(RemoteException::User(Bytes::from_static(b"exception!")))
        })
        .no_wait_handler(5, |_req| async { println!("test5 no wait") })
        .handler(6, |req| async move {
            let x: i32 = req.decode()?;
            println!("test6 client {}, {x}", req.peer_addr().ip());
            Ok(Bytes::new())
        })
        .verb(7, |(a, b): (i64, i64)| async move {
            println!("test7 got {a} {b}");
            tokio::time::sleep(Duration::from_secs(1)).await;
            ok(a - b)
        })
        .verb(8, |()| async {
            println!("test8 sleep for 2 sec");
            tokio::time::sleep(Duration::from_secs(2)).await;
            ok(())
        })
        .verb(9, |(a, b, c): (i64, i64, Option<i32>)| async move {
            println!("test9 got {a} {b} {c:?}");
            ok(if c.is_some() { 3i64 } else { 2 })
        })
        .verb(10, |()| async { ok((1i64, 2i32)) })
        .verb(11, |()| async { ok(1u64) })
        .verb(12, |(ms, _payload): (i32, String)| async move {
            tokio::time::sleep(Duration::from_millis(ms.max(0) as u64)).await;
            ok(())
        })
        .verb(13, |()| async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            ok(())
        })
        .verb(14, |_payload: String| async {
            println!("test message too big, should not get here");
            ok(())
        })
        .verb(15, |s: String| async move {
            println!("test15 echo got {} bytes", s.len());
            ok(s)
        })
        .verb(16, |(a, b): (i32, i32)| async move { ok(a + b) })
        // `struct sum { int x, y; }` is two ints back to back.
        .verb(17, |(x, y): (i32, i32)| async move {
            println!("test17 got {{{x}, {y}}}");
            ok(x + y)
        })
        .handler(18, |req| async move {
            let id: StreamId = req.decode()?;
            tokio::spawn(double_stream(18, req.take_stream(id).await?, true));
            Ok(to_payload(&id))
        })
        .handler(19, |req| async move {
            let id: StreamId = req.decode()?;
            tokio::spawn(double_stream(19, req.take_stream(id).await?, false));
            Ok(to_payload(&id))
        })
        .handler(20, |req| async move {
            let id: StreamId = req.decode()?;
            tokio::spawn(sum_stream(req.take_stream(id).await?));
            Ok(Bytes::new())
        })
        .handler(21, |req| async move {
            let (n, id): (i32, StreamId) = req.decode()?;
            tokio::spawn(count_stream(n, req.take_stream(id).await?));
            Ok(to_payload(&id))
        })
}

fn ok<T>(v: T) -> Result<T, Infallible> {
    Ok(v)
}

/// Verbs 18 and 19: write back every int doubled, close after the client's EOS.
async fn double_stream(verb: u64, stream: TcpStreamConnection, verbose: bool) {
    let StreamConnection {
        mut sink,
        mut source,
        ..
    } = stream;
    let mut n = 0;

    let result = async {
        loop {
            // Flush only once no more input is already here, so a burst of
            // items goes out in one write, like Seastar's send loop does.
            // Dropping a pending `recv_item` loses nothing: the source
            // buffers partial frames.
            let x = match source.recv_item::<i32>().now_or_never() {
                Some(x) => x?,
                None => {
                    sink.flush().await?;
                    source.recv_item::<i32>().await?
                }
            };
            let Some(x) = x else { break };

            sink.feed_item(&(x * 2)).await?;
            n += 1;
        }
        sink.close().await
    }
    .await;

    match result {
        Err(e) => println!("test{verb} stream failed after {n} items: {e}"),
        Ok(()) if verbose => println!("test{verb} doubled {n} items"),
        Ok(()) => {}
    }
}

/// Verb 20: sum the ints until EOS. No sink, so dropping the connection
/// afterwards is how the client learns we are done.
async fn sum_stream(stream: TcpStreamConnection) {
    let mut source = stream.source;
    let mut sum = 0i32;

    loop {
        match source.recv_item::<i32>().await {
            Ok(Some(x)) => sum = sum.wrapping_add(x),
            Ok(None) => break println!("test20 sum {sum}"),
            Err(e) => break println!("test20 stream failed at sum {sum}: {e}"),
        }
    }
}

/// Verb 21: write `0..n` and close; keep the connection until the client
/// drops it, never acting on what it sends.
async fn count_stream(n: i32, stream: TcpStreamConnection) {
    let StreamConnection {
        mut sink,
        mut source,
        ..
    } = stream;

    let result = async {
        for i in 0..n {
            sink.feed_item(&i).await?;
        }
        sink.close().await
    }
    .await;

    match result {
        Err(e) => println!("test21 stream failed: {e}"),
        Ok(()) => println!("test21 wrote {n} items"),
    }

    // Drained only to notice the client going away.
    while source.recv_item::<i32>().await.is_ok_and(|x| x.is_some()) {}
    let _ = source.wait_closed().await;
}
