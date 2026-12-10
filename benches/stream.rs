//! Stream benchmarks of the Rust client against the Rust server
//! (in-process) and the C++ reference server in `examples/seastar` (when
//! reachable, see `common`).
//!
//! ```text
//! SEASTAR_RPC_ADDR=127.0.0.1:10000 cargo bench --bench stream
//! ```
//!
//! Uses verb 19 (`rpc::sink<int> (rpc::source<int>)`, like verb 18 but the
//! server prints nothing): writes back every int doubled on the same stream
//! and closes after our EOS.

mod common;

use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use seastar_rpc::rpc::{Client, StreamConnection, StreamId, Verb};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::runtime::Runtime;

const DOUBLE: Verb = 19;

type Stream = StreamConnection<OwnedReadHalf, OwnedWriteHalf>;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn connect(rt: &Runtime, addr: &str) -> Client {
    rt.block_on(
        Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .default_timeout(Duration::from_secs(5))
            .connect(addr),
    )
    .unwrap()
}

/// Open a stream and hand it to the doubling verb.
async fn open(c: &Client) -> Stream {
    let s = c.open_stream().await.unwrap();
    let back: StreamId = c.call(DOUBLE, s.id).await.unwrap();
    assert_eq!(back, s.id);
    s
}

/// Send `n` ints sequentially over the stream flushing after each send and read
/// `n` doubled ints back, both directions at once: the server stops reading
/// once its replies fill a buffer nobody drains.
async fn round_seq(s: &mut Stream, n: i32) {
    let Stream { sink, source, .. } = s;

    let send = async {
        for i in 0..n {
            sink.send_item(&i).await.unwrap();
        }
    };

    let receive = async {
        for i in 0..n {
            assert_eq!(source.recv_item::<i32>().await.unwrap(), Some(i * 2));
        }
    };

    tokio::join!(send, receive);
}

/// Send a batch of `n` ints sequentially with single flush and read `n` doubled
/// ints back, both directions at once: the server stops reading once its
/// replies fill a buffer nobody drains.
async fn round_batch(s: &mut Stream, n: i32) {
    let Stream { sink, source, .. } = s;

    let send = async {
        for i in 0..n {
            sink.feed_item(&i).await.unwrap();
        }
        sink.flush().await.unwrap();
    };

    let receive = async {
        for i in 0..n {
            assert_eq!(source.recv_item::<i32>().await.unwrap(), Some(i * 2));
        }
    };

    tokio::join!(send, receive);
}

async fn close(mut s: Stream) {
    s.sink.close().await.unwrap();
    assert_eq!(s.source.recv_item::<i32>().await.unwrap(), None);
}

fn bench_stream(cr: &mut Criterion) {
    let rt = runtime();
    let targets = common::targets();
    let clients: Vec<_> = targets
        .iter()
        .map(|t| (t.id("rust"), connect(&rt, &t.addr)))
        .collect();

    // Whole stream life with no items: connect, negotiate, verb call, EOS
    // both ways.
    let mut g = cr.benchmark_group("stream/open_close");
    g.throughput(Throughput::Elements(1));
    for (id, client) in &clients {
        g.bench_function(id, |b| {
            b.to_async(&rt)
                .iter(|| async { close(open(client).await).await });
        });
    }
    g.finish();

    // `n` items over one long-lived stream; `n = 1` is the item round trip.
    for n in [1usize, 16, 1024] {
        let items = i32::try_from(n).unwrap();
        let mut streams: Vec<_> = clients
            .iter()
            .map(|(id, client)| (id, rt.block_on(open(client))))
            .collect();

        let mut g = cr.benchmark_group(format!("stream/seq_items/{n}"));
        g.throughput(Throughput::Elements(n as u64));
        for (id, s) in &mut streams {
            // `iter_custom` so the stream can be borrowed mutably across
            // iterations.
            g.bench_function(*id, |b| {
                b.iter_custom(|iters| {
                    rt.block_on(async {
                        let started = Instant::now();
                        for _ in 0..iters {
                            round_seq(s, items).await;
                        }
                        started.elapsed()
                    })
                });
            });
        }
        g.finish();

        let mut g = cr.benchmark_group(format!("stream/batch_items/{n}"));
        g.throughput(Throughput::Elements(n as u64));
        for (id, s) in &mut streams {
            g.bench_function(*id, |b| {
                b.iter_custom(|iters| {
                    rt.block_on(async {
                        let started = Instant::now();
                        for _ in 0..iters {
                            round_batch(s, items).await;
                        }
                        started.elapsed()
                    })
                });
            });
        }
        g.finish();

        for (_, s) in streams {
            rt.block_on(close(s));
        }
    }
}

criterion_group!(benches, bench_stream);
criterion_main!(benches);
