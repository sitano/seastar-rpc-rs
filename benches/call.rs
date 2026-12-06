//! Call benchmarks of the Rust client against the Rust server (in-process)
//! and the C++ reference server in `examples/seastar` (when reachable, see
//! `common`).
//!
//! ```text
//! SEASTAR_RPC_ADDR=127.0.0.1:10000 cargo bench --bench call
//! ```
//!
//! Uses verb 16 (`add(int, int) -> int`, like verb 2 but the server prints
//! nothing): fixed-size arguments and reply, so no per-call allocation on
//! either side beyond the frames themselves, and no stdout on the server.

mod common;

use std::time::Duration;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use futures_util::future::join_all;
use seastar_rpc::rpc::Client;
use tokio::runtime::Runtime;

const ADD: u64 = 16;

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

async fn add(c: &Client, a: i32, b: i32) {
    let r = c.call::<(i32, i32), i32>(ADD, (a, b)).await.unwrap();
    assert_eq!(r, a + b);
}

async fn add_many(c: &Client, depth: i32) {
    let sums = c
        .call_many::<(i32, i32), i32>(ADD, (0..depth).map(|i| (i, 1)))
        .await
        .unwrap();
    for (i, sum) in (0..depth).zip(sums) {
        assert_eq!(sum.unwrap(), i + 1);
    }
}

fn bench_add(cr: &mut Criterion) {
    let rt = runtime();
    let targets = common::targets();
    let clients: Vec<_> = targets
        .iter()
        .map(|t| (t.id("rust"), connect(&rt, &t.addr)))
        .collect();

    // One call in flight: round-trip latency.
    let mut g = cr.benchmark_group("add/latency");
    g.throughput(Throughput::Elements(1));
    for (id, client) in &clients {
        g.bench_function(id, |b| b.to_async(&rt).iter(|| add(client, 3, 4)));
    }
    g.finish();

    // `depth` concurrent calls multiplexed over one connection, as separate
    // calls and as one batch.
    for depth in [1usize, 16, 128] {
        let mut g = cr.benchmark_group(format!("add/pipelined/{depth}"));
        g.throughput(Throughput::Elements(depth as u64));
        for (id, client) in &clients {
            g.bench_function(id, |b| {
                b.to_async(&rt)
                    .iter(|| join_all((0..depth as i32).map(|i| add(client, i, 1))))
            });
        }
        g.finish();

        let mut g = cr.benchmark_group(format!("add/batch/{depth}"));
        g.throughput(Throughput::Elements(depth as u64));
        for (id, client) in &clients {
            g.bench_function(id, |b| {
                b.to_async(&rt).iter(|| add_many(client, depth as i32))
            });
        }
        g.finish();
    }
}

criterion_group!(benches, bench_add);
criterion_main!(benches);
