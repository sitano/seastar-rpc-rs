# Server throughput with many calls in flight

TL;DR: with 16 or more calls in flight, the Rust server is still 1.2–1.4
times slower than the C++ server, with either client. With one call in
flight it is a little faster. Find where the rest of the time goes.

Numbers from `make bench` (see `docs/benchmarks.md`), time per iteration:

| Workload | Rust server | C++ server |
|----------|-------------|------------|
| `add/pipelined/128`, C++ client | 65.9 µs | 46.9 µs |
| `add/batch/128`, Rust client | 70.0 µs | 50.2 µs |

The Rust server ran on one tokio worker thread, the C++ server on one
Seastar shard per connection, so each had one core.

Already done: the server used to flush once per reply, which made it 2.5–5
times slower. Handlers are now polled once on the connection task, and the
writer batches replies from spawned handlers. With temporary counters in
`write_replies`, `batch/128` still averaged about 9 replies per flush,
apparently one flush per socket read of requests.

Suspects, unmeasured:

- One boxed handler future per call
  (`docs/PERF_server_P6_boxed_handler_futures.md`).
- The `max_memory` semaphore is acquired once per request frame, and the
  permit is released once per call.
- Two `Instant::now()` per call: the arrival time for the deadline, and the
  start time for the handler duration.
- A flush per socket read: holding the flush until the reader has nothing
  buffered and has yielded once could merge more replies, at some latency
  cost.

`perf` and `strace` were not allowed where this was last measured; start
with `perf record` on
`cargo bench --bench call -- add/batch/128/rust-client/rust-server`.
