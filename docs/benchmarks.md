# Benchmark results

Rough numbers for one CPU core on the server. Each run uses one connection,
which Seastar serves on one shard, so one server core; a stream adds its own
connection, which may land on a second shard. The client is a single-threaded
tokio runtime. Both sides ran on the same host over loopback, so take these
as an order of magnitude, not as per-machine throughput.

Setup, 2026-10-29: release C++ server
(`examples/seastar/build/release/rpc_server --compress 1`), release client,
4-byte payloads.

## Calls

`SEASTAR_RPC_ADDR=127.0.0.1:10000 cargo bench --bench call`

| Mode | Time per iteration | Calls/s |
|------|--------------------|---------|
| One call at a time | 5.3 µs | 189k |
| Pipelined, 16 in flight | 13.7 µs | 1.17M |
| Pipelined, 128 in flight | 75.2 µs | 1.70M |
| Batch of 16 | 10.7 µs | 1.50M |
| Batch of 128 | 46.8 µs | 2.73M |

One call at a time is bound by the round trip: the client waits idle for
each reply.

## Streams

`SEASTAR_RPC_ADDR=127.0.0.1:10000 cargo bench --bench stream`: ints sent to
verb 19 over one long-lived stream and read back doubled, both directions at
once. `seq` flushes after every item (`send_item`); `batch` queues all `n`
with `feed_item` and flushes once.

| Mode | Time per iteration | Items/s |
|------|--------------------|---------|
| Open and close a stream, no items | 61 µs | 16.4k streams/s |
| 1 item (seq or batch) | 8.0 µs | 125k |
| seq, 16 items | 34.4 µs | 465k |
| batch, 16 items | 17.8 µs | 901k |
| seq, 1024 items | 1.00 ms | 1.02M |
| batch, 1024 items | 411 µs | 2.49M |

`cargo run --release --example client_streaming -- 127.0.0.1:10000 <count>`: ints
sent to verb 18 and read back doubled, both directions at once.

| Run | Items/s |
|-----|---------|
| Debug server, 10k ints (for reference) | 18.7k |
| 10k / 100k / 1M ints | 0.8M / 1.0M / 1.03M |
| 100k ints, `--compress lz4` or `lz4_fragmented` | 1.01M |
| 1M ints, flush every 4 items | 2.43M |
| 1M ints, flush every 16 / 64 / 256 items, or only at close | 2.51M / 2.53M / 2.56M / 2.56M |

The flush-every-N rows come from a throwaway client that uses `feed_item` and a
`flush` every N items; `send_item` flushes after every item. The bench agrees:
batch of 1024 matches the 2.5M rate, seq of 1024 matches the 1.0M. With one
flush per item the client spends 0.64 s of a 1.0 s run in the kernel, one
`write` per int. With 16 or more items per flush that drops to 0.01–0.06 s, the
client is idle about 80% of the time, and the server or the round trip sets the
rate.

## Rust server against C++ server, Rust client against C++ client

Setup, 2026-12-06: `make bench`, which runs every workload in each
client-server pair. Release C++ server (`rpc_server --compress 1`, all
shards, one per connection). The Rust server runs in the bench process on a
tokio runtime with one worker thread, so one server core. Rust client on a
single-threaded tokio runtime. C++ client is `rpc_bench --smp 1` with thread
affinity off: Seastar pins shard 0 to CPU 0 by default, where the C++
server's shard 0 already busy-polls, and sharing that core makes every round
trip take 300 µs or more. Time per iteration, loopback, 4-byte payloads.

| Workload | Rust → Rust | Rust → C++ | C++ → Rust | C++ → C++ |
|----------|-------------|------------|------------|-----------|
| `add/latency` | 4.9 µs | 5.3 µs | 4.5 µs | 4.7 µs |
| `add/pipelined/16` | 17.0 µs | 14.7 µs | 12.4 µs | 10.0 µs |
| `add/pipelined/128` | 99.0 µs | 77.3 µs | 65.9 µs | 46.9 µs |
| `add/batch/16` | 13.8 µs | 11.2 µs | n/a | n/a |
| `add/batch/128` | 70.0 µs | 50.2 µs | n/a | n/a |
| `stream/open_close` | 38.1 µs | 68 µs | 34.3 µs | 50.5 µs |
| `stream/seq_items/1` | 3.8 µs | 8.0 µs | 4.3 µs | 8.3 µs |
| `stream/seq_items/16` | 20.5 µs | 34.7 µs | 36.5 µs | 42.8 µs |
| `stream/batch_items/16` | 5.7 µs | 17.8 µs | 8.1 µs | 20.0 µs |
| `stream/seq_items/1024` | 1.14 ms | 1.00 ms | 2.18 ms | 1.72 ms |
| `stream/batch_items/1024` | 80 µs | 408 µs | 213 µs | 488 µs |

Column headings are client → server. The C++ client has no batch API.

With one call in flight the Rust server is a little faster. With many in
flight it is 1.2–1.4 times slower whichever client sends them; see
`docs/PERF_server_P5_pipelined_throughput.md`. Streams go the other way: the
Rust server answers single items about twice as fast, and batched items
2.5–5 times as fast.

Stream rows were re-measured after the doubling verb in `examples/server.rs`
stopped flushing after every item. It now queues replies with `feed_item` and
flushes once no more input is waiting, the way Seastar's send loop batches
writes. Before, `batch_items/1024` took 1.08 ms on the Rust server, no faster
than `seq_items/1024`: the handler made one `write()` per item, however the
client sent them. `seq_items` barely moved, since there the client flushes
every item.

Call rows were re-measured after the server stopped writing one reply per
syscall. Before, it was 2.5–5 times slower than the C++ server with many calls
in flight (`batch/128` took 235 µs, `pipelined/128` from the C++ client
228 µs). Each handler ran on its own task, and its reply woke the connection
task, which tokio runs next, ahead of the other handlers already queued. So
the writer found one reply each time and flushed it. Now a handler is polled
once on the connection task and gets a task only if it has to wait, and the
writer steps aside while spawned handlers are still running and their
replies keep arriving.
