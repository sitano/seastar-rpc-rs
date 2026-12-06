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

## Findings, 2026-12-19

`perf` and `strace` still fail here, and not because of
`perf_event_paranoid`. The session runs under `graftcp`, which ptraces its
child and installs a seccomp filter, so `strace` can't attach and
`perf_event_open` fails. Callgrind works if the binary is built without
AVX-512 (`RUSTFLAGS="-C target-cpu=x86-64-v2"`; valgrind can't decode EVEX
instructions). The numbers below come from callgrind, temporary counters in
`connection.rs`, and A/B runs with one suspect removed at a time. The C++
server was not running, so only the Rust server was measured.

### Batching is not the problem

Counters on `add/batch/128` (Rust client):

- The reader takes all 128 requests from one socket read (7,813 read waits
  per 1M frames).
- The writer flushed about 2.75 times per iteration (46 replies per flush),
  not 9. The extra flushes come from tokio's coop budget: `tx.send` and the
  semaphore acquire each spend a unit, so the connection task runs out of
  budget after about 64 frames and yields. `MAX_BATCH = 64` sets the floor at 2.
- Wrapping the connection in `tokio::task::unconstrained` (2 flushes per
  iteration), and also raising `MAX_BATCH` to 1024 (1 flush per iteration),
  did not make it faster: 71–72 µs against 68.5 µs.

The flush count can be dropped as a suspect.

### The server is CPU-bound in user space

The server's worker thread is busy about 68% of wall time, almost all of it
user time: about 47 µs of CPU per 128-call iteration, roughly 370 ns per
`add`. Callgrind on a driver with the same workload counted about 3,400
instructions per call on the server thread (the client thread: about
2,600). Approximate inclusive instructions per call:

| Where | Instr/call | Notes |
|-------|-----------:|-------|
| `shutdown.cancelled()` in the two `select!`s of `read_requests` | ~400 | A fresh `WaitForCancellationFuture` per frame, twice: each poll registers a waiter in the token's `Notify` (mutex), each drop unregisters it |
| Handler future (`verb` `Map` + decode + `to_payload::<i32>`) | ~400 | `to_payload` grows an empty `BytesMut`: one allocation per reply, freed after the copy into the write buffer |
| Reply encode (`Feed` → `CompressionCodec` → `ResponseCodec::encode`) | ~400 | Includes the copy and the drop of the reply payload |
| Request decode (`FramedRead` → `RequestCodec::decode`) | ~325 | |
| `max_memory` semaphore acquire + release | ~290 | `Acquire::poll`, `acquire_many_owned`, `add_permits_locked` |
| `mpsc` send of the reply | ~265 | |
| Clock reads (`received`, deadline check, `start`, `elapsed`) | ~210 | Four `clock_gettime` per call, not two |
| Verb lookup in `HashMap<Verb, Handler>` | ~140 | SipHash on every request |

No single item dominates; the cost is spread over these steps.

### A/B timings

`cargo bench --bench call`, Rust client, Rust server, one change at a time
(hacks, not fixes):

| Removed | `batch/128` | `pipelined/128` |
|---------|------------:|----------------:|
| nothing (baseline) | 68.7 µs | 97.4 µs |
| shutdown `select!`s (plain `.await`) | 58.5 µs | 85.5 µs |
| semaphore (no permit) | 66.3 µs | 94.9 µs |
| clock reads (`start = received`, no deadline check) | 65.5 µs | 92.6 µs |
| `to_payload` presized (`BytesMut::with_capacity(16)`) | 69.0 µs | 97.1 µs |
| all four | 51.8 µs | 78.2 µs |

With all four removed, `batch/128` is about where the C++ server was
(50.2 µs).

### What to do, in order of payoff

1. **Shutdown token** (-10 µs, -15%): create the `cancelled()` future once
   per connection, pin it outside the loop, and poll `&mut` it in both
   `select!`s, so its waiter registers once instead of twice per frame.
   Checking `shutdown.is_cancelled()` before each frame and selecting only
   when the read would block also works.
2. **Clock reads** (-3 µs): reuse `received` as the handler start, and do the
   `deadline <= now` check only when admission actually waited.
3. **Semaphore** (-2.5 µs): skip `acquire_many_owned` when `try_acquire_many_owned`
   succeeds, or charge memory per socket read instead of per frame.
4. **Verb lookup** (~140 instr/call, not timed): a cheaper hasher or a
   `Vec` indexed by verb for small verb numbers.
5. Presizing in `to_payload` alone does not help; removing the reply
   allocation would mean encoding the reply straight into the write buffer,
   which `Reply = Result<Bytes, _>` does not allow today.

Not measured: the C++ server under the same Rust-client workloads, kernel
time (callgrind counts only user-space instructions), and the boxed handler
future on its own (`PERF_server_P6_boxed_handler_futures.md`).
