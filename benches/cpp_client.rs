//! The workloads of `call.rs` and `stream.rs` run by the C++ client against
//! the Rust server (in-process) and the C++ reference server (when reachable,
//! see `common`), to compare with the Rust client.
//!
//! Opt-in: build the C++ benchmark client (`make seastar-release`, see
//! `examples/seastar/HACKING.md`), then run
//!
//! ```text
//! SEASTAR_RPC_ADDR=127.0.0.1:10000 cargo bench --bench cpp_client
//! ```
//!
//! `SEASTAR_RPC_BENCH` picks the client binary, by default
//! `examples/seastar/build/release/rpc_bench`. One long-lived `rpc_bench`
//! process per server keeps its connection warm; for each sample criterion
//! sends it `<op> <n> <iters>` on stdin and it answers with the nanoseconds
//! the iterations took, so its startup is never measured. `batch` has no C++
//! counterpart: Seastar has no batch API.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};

/// One `rpc_bench` process connected to one server.
struct Worker {
    child: Child,
    /// `None` once dropped, which is what stops the process.
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    line: String,
}

impl Worker {
    fn spawn(bin: &str, addr: &str) -> std::io::Result<Self> {
        let mut child = Command::new(bin)
            // One shard, left unpinned: Seastar pins shard 0 to CPU 0 by
            // default, where the C++ server's shard 0 already spins.
            .args(["--smp", "1", "--thread-affinity", "0", "--memory", "1G"])
            .args(["--server", addr])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().unwrap());

        Ok(Self {
            child,
            stdin,
            stdout,
            line: String::new(),
        })
    }

    /// Run `iters` iterations of `op` and return how long they took.
    fn run(&mut self, op: &str, n: usize, iters: u64) -> Duration {
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(stdin, "{op} {n} {iters}").unwrap();
        stdin.flush().unwrap();

        self.line.clear();
        self.stdout.read_line(&mut self.line).unwrap();
        let ns = self
            .line
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("rpc_bench {op} {n} failed: {:?}", self.line));
        Duration::from_nanos(ns)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // EOF on stdin makes it close its stream and connection cleanly;
        // killing it would leave the server logging a broken stream.
        self.stdin.take();
        let _ = self.child.wait();
    }
}

fn bench_cpp_client(cr: &mut Criterion) {
    let bin = std::env::var("SEASTAR_RPC_BENCH").unwrap_or_else(|_| {
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/seastar/build/release/rpc_bench"
        )
        .into()
    });
    let targets = common::targets();
    let mut workers = Vec::new();
    for t in &targets {
        match Worker::spawn(&bin, &t.addr) {
            Ok(w) => workers.push((t.id("cpp"), w)),
            Err(e) => {
                eprintln!("skipping: cannot run {bin}: {e} (make seastar-release?)");
                return;
            }
        }
    }

    // (group, op, n, items per iteration), the same groups as call.rs and
    // stream.rs.
    let mut cases = vec![
        ("add/latency".to_string(), "latency", 0, 1),
        ("stream/open_close".to_string(), "open_close", 0, 1),
    ];
    for depth in [1usize, 16, 128] {
        cases.push((format!("add/pipelined/{depth}"), "pipelined", depth, depth));
    }
    for n in [1usize, 16, 1024] {
        cases.push((format!("stream/seq_items/{n}"), "seq_items", n, n));
        cases.push((format!("stream/batch_items/{n}"), "batch_items", n, n));
    }

    for (group, op, n, items) in cases {
        let mut g = cr.benchmark_group(group);
        g.throughput(Throughput::Elements(items as u64));
        for (id, w) in &mut workers {
            g.bench_function(&*id, |b| b.iter_custom(|iters| w.run(op, n, iters)));
        }
        g.finish();
    }
}

criterion_group!(benches, bench_cpp_client);
criterion_main!(benches);
