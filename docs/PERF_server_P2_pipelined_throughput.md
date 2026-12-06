# Server throughput with many requests in flight

TL;DR: the Rust server matches the C++ server with one call in flight, but
it is 2.5–5 times slower when many calls or stream items are in flight, with
either client. Find where the time goes and fix it. Calls with depth 16 or
more are the common case for a database client.

Numbers from `make bench` (see `docs/benchmarks.md`), time per iteration:

| Workload | Rust server | C++ server |
|----------|-------------|------------|
| `add/pipelined/128`, C++ client | 228 µs | 47 µs |
| `add/batch/128`, Rust client | 235 µs | 51 µs |
| `stream/batch_items/1024`, Rust client | 1.08 ms | 408 µs |

The Rust server ran on one tokio worker thread, the C++ server on one
Seastar shard per connection, so each had one core.

Suspects, unmeasured:

- One `tokio::spawn` and one boxed future per call
  (`docs/PERF_server_P6_boxed_handler_futures.md`). Calls with a ready
  result could be answered without a task.
- Replies go through a bounded queue to the connection task one at a time.
  Check that a batch of ready replies becomes one write, not one per reply.
- The `max_memory` semaphore is acquired once per request frame.
- Stream items: the doubling handler in `examples/server.rs` may flush after
  every item.

Start with `perf record` on `cargo bench --bench call -- add/batch/128/rust-client/rust-server`.
