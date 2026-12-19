# Release notes

## 0.4.0 (2026-12-19)

Changes since 0.3.0. This release adds a server; the crate was client-only
before. Two small breaks, both for code that only exists on the new server
API: see [Breaking changes](#breaking-changes).

### Highlights

- **Server.** `Server::builder()` registers a handler per verb and serves
  Seastar RPC clients over TCP, calls and `rpc::sink` / `rpc::source`
  streams included. The C++ `rpc_client` runs against it
  (`make test-interop-server`).
- **Raw server layer.** `ServerBuilder::handshake_raw` negotiates over any
  `AsyncRead + AsyncWrite` and returns the request frames and a reply sink,
  the counterpart of the client's `handshake_raw`.
- **Timeouts for stuck peers.** `write_timeout` on both builders; on the
  server also `negotiation_timeout` and `shutdown_timeout`.

### Added

- Handlers, one of:
  - `verb`: typed arguments and result, decoded and encoded for you.
  - `handler`: sees the whole `Request` and returns the raw reply.
  - `no_wait_handler`: for one-way verbs, never replies.
- Handler errors and bad arguments go back as a `USER` exception; a verb
  with no handler gets `UNKNOWN_VERB`.
- `Request::take_stream` claims a stream the client passed as a sink or
  source argument. `Request::features` shows what was negotiated (for
  example the `ISOLATION` cookie, compression, timeouts).
- Server features: `TIMEOUT`, `HANDLER_DURATION`, `ISOLATION` and `COMPRESS`
  (LZ4, LZ4_FRAGMENTED) are accepted as the builder allows
  (`accept_timeout`, `accept_handler_duration`, `accept_compression`,
  `streaming`). Requests whose deadline passed while queued are dropped.
- Limits: `max_frame_size`, `max_memory` (server-wide cap on the bytes of
  requests being handled; reading pauses when it is used up), `reply_queue`,
  `max_parked_streams` (default 64: unclaimed stream connections per parent).
- Timeouts: `negotiation_timeout` (off by default) bounds the client's offer
  and our reply; `write_timeout` fails a write the peer makes no room for
  (the timer runs only while a write is blocked, so a slow reader that keeps
  reading never trips it); `shutdown_timeout` cancels handlers that never
  finish. `ClientBuilder::write_timeout` is the client side. Raw and stream
  connections get the write timeout too.
- `Server::shutdown` stops accepting and reading, lets running handlers
  reply, then closes.
- `RawServerConnection`, `RawRequests`, `RawReplies`, and
  `From<Infallible> for RemoteException`.
- `missing_docs` is now enforced; 29 public items gained docs.
- Examples: `server_calls`, `server_streaming`, `server_raw`,
  `server_negotiation` (each runs a server and a client in one process, no
  C++ needed; `make server-examples`), and `examples/server.rs`, the C++
  reference verb table in Rust (`make rust-server`).
- Benchmarks run the Rust server and the C++ server, with the Rust client
  and with a C++ client (`benches/cpp_client.rs`).

### Breaking changes

- **Client examples are renamed** to `client_calls`, `client_concurrent`,
  `client_batches`, `client_raw`, `client_streaming` and `client_serde`
  (`client` is unchanged). Update any `cargo run --example` lines.
- **Minimum tokio is 1.39** (was 1.38), for the reply batching below.
  `tokio-util` now needs its `rt` feature, which the crate enables itself.
- Server API changes made before it was ever released, listed for
  anyone building from git: `verb()` handlers now return
  `E: Into<RemoteException>`, and `From<rpc::Error> for RemoteException` does
  not exist. A handler that wants to send an error text builds its own
  `RemoteException::User(..)`. Handlers that cannot fail return
  `Ok::<_, Infallible>(..)`.

### Fixed

All of these concern the server added in this release; none affects 0.3.0.

- A request with `msg_id <= 0` closes the connection. It used to panic on
  `i64::MIN` in debug builds and could be answered on another call's id.
- A panic while a handler is being built (before its future exists) no
  longer drops the connection and its in-flight replies; the call gets no
  reply and the registry entry for the parent is still cleaned up.
- Internal error text (I/O errors, peer addresses) is no longer sent to
  callers.
- An oversize `no_wait` request gets no reply, as promised.
- Handlers still running when the reply writer fails are dropped, so they
  cannot hold `max_memory` permits forever.
- `Server::shutdown` waits for handler tasks, so nothing a handler holds
  outlives the server.
- A peer that stops reading no longer blocks the reply writer, and with it
  `shutdown`, forever. A writer that failed early is no longer awaited twice
  (a panic).
- The negotiation reply is bounded by `negotiation_timeout`, not just the
  read.

### Performance

- Replies to calls in flight together leave in one write instead of one
  write per reply. Time per iteration, Rust client, one server core
  (`docs/benchmarks.md`):

  | Workload             | Before  | After   | C++ server |
  |----------------------|---------|---------|------------|
  | add/pipelined/128    | 247 µs  | 99 µs   | 77 µs      |
  | add/batch/128        | 235 µs  | 70 µs   | 50 µs      |
  | add/latency          | 5.5 µs  | 4.9 µs  | 5.3 µs     |

  A handler is polled once on its connection task and spawned only if it is
  still pending, so code before its first `.await` runs on the connection
  task. A CPU-heavy handler should use `spawn_blocking`, as on Seastar.
- The reference doubling verb queues stream replies and flushes once:
  `stream/batch_items/1024` went from 1.08 ms to 80 µs. A stream handler
  should use `feed_item` plus one `flush` for the same effect.

### Known gaps

Tracked in `docs/`: request payloads are buffered whole before memory
admission (`DESIGN_server_P4_admit_before_reading_payload.md`), no read or
keepalive timeouts, no handler deadline, no logging of why a connection was
dropped, and calls still run slower than on C++ with many in flight.

### Dependencies

- `tokio` 1.39 or later; `tokio-util` with `rt`.
- Dev: `tikv-jemallocator` (examples and benches).

## 0.3.0 (2026-11-01)

Changes since 0.2.0. One small break: see
[Breaking changes](#breaking-changes).

### Highlights

- **Compression.** `ClientBuilder::offer_compression` offers `LZ4` and
  `LZ4_FRAGMENTED` (the Seastar `COMPRESS` feature) in preference order. A
  compressed connection reuses its buffers, so a warm one allocates nothing
  per frame.
- **Streams.** `rpc::sink` / `rpc::source` arguments and return values are
  supported. Each stream runs on its own connection, opened with
  `Client::open_stream` or `ClientBuilder::connect_stream` /
  `handshake_stream`. A warm stream allocates nothing per item.

### Added

- `Compression` (re-exported from `rpc`) and `ClientBuilder::offer_compression`.
  If the server picks an algorithm that was not offered, the connect fails.
  Before, the client rejected any server that enabled compression.
- `rpc::stream` with `StreamConnection`, `StreamSink`, `StreamSource` and
  `StreamId` (the value a call passes for a sink or source).
  `StreamFrame` is `#[non_exhaustive]`.
  - `send_item` sends one item and flushes. `feed_item` queues items for one
    `flush`; it is about 2.5x faster than `send_item` on many items (see
    `docs/benchmarks.md`).
  - `recv_item` reads the next item, `None` at end of stream.
  - `close` sends end-of-stream and flushes but keeps the socket open, since
    Seastar drops unread data, end-of-stream included, when the connection
    ends early.
  - `StreamConnection::finish` (or `StreamSource::wait_closed` on split
    halves) waits for the peer to close the connection, so the peer has read
    everything sent.
  - `StreamConnection::new` builds a stream over any socket.
- `Error::Unsupported`: the server did not negotiate a feature the call
  needs, e.g. `open_stream` on a server without `CONNECTION_ID`.
  `Error::InvalidState`: the call is not valid in this state, e.g. a send
  after `StreamSink::close`.
- `Client::open_stream` opens a stream to the address and with the builder
  the client was connected with.
- `codec::compress` (`CompressionCodec`) and `codec::stream`
  (`StreamCodec`, `StreamFrame`) for users of the raw codecs.
- Examples: `streaming.rs`; the Rust examples take `--compress`. The C++
  reference server enables LZ4 and LZ4_FRAGMENTED, adds a streaming domain
  and verbs 18–21 (see `examples/seastar/HACKING.md`), and builds in any
  Seastar mode with `SEASTAR_MODE` (`make seastar-<mode>`).
- Benchmark `benches/stream.rs`.

### Breaking changes

- `Client::connection_id` returns `Option<ConnectionId>` instead of
  `Option<u64>`; use `.0` for the number. `ConnectionId` is what
  `ClientBuilder::connect_stream` / `handshake_stream` take as the parent,
  so a `StreamId` can't be passed there by mistake.

### Dependencies

- Added `lz4_flex` 0.14 (decoder in its checked `safe-decode` mode).

### Documentation

- `docs/benchmarks.md`: call and stream throughput against the C++ server.
- Wire guide §9: how streams close, including the one-direction cases.
- README: compression, streams, and building the C++ server per mode.

## 0.2.0 (2026-10-18)

Changes since 0.1.0. This release breaks the 0.1 API; see
[Breaking changes](#breaking-changes-1) for how to migrate.

### Highlights

- **Batches.** `Client::batch()` returns a `Batch`: push several requests,
  then `send()` writes them back to back and flushes them together. Replies
  come back in push order, each with its own result. A batch reuses its
  buffers, so once warm a send allocates nothing (asserted by
  `tests/batch_allocs.rs`).
- **`call_many` / `call_many_with`** call one verb once per request as a
  single batch and decode each reply as it is read.

### Added

- `Batch` with `push`, `push_raw` (already-encoded payloads), `len`,
  `is_empty`, `clear`, `send` and `send_with(CallOptions)`. `send_with`
  applies the options to the whole batch: on the deadline it returns what
  arrived and `Err(Timeout)` for the rest.
- `Batch::shrink`, `shrink_arena`, `shrink_slots` and `set_arena_hint`, to
  release memory after an outlier send or to pre-size the payload buffer.
- `Replies` and `ManyReplies` iterators over a batch's results.
- `BATCH_LEAKED_PANIC`: the start of the panic message a `Batch` raises when
  it is used after one of its `send` futures was leaked (for example with
  `mem::forget`). See `docs/leaked-send-futures.md`.
- `RequestFrame::new(msg_id, verb, payload)` and
  `RequestFrame::with_timeout(Option<Duration>)`.
- `rpc::raw` re-exports `RequestFrame` and `ResponseFrame`; `rpc` re-exports
  `from_payload` and `to_payload`.
- Examples: `raw.rs` (pipelined calls over a raw connection) and `serde.rs`
  (`Encode` / `Decode` for serde types through bincode). The C++ reference
  server gained verb 16 (silent `add`) and verb 17 (struct sum).

### Breaking changes

- **`RequestFrame` is `#[non_exhaustive]`.** Struct literals no longer
  compile outside the crate:

  ```rust
  // 0.1
  let frame = RequestFrame { timeout_ms: 0, verb, msg_id, payload };
  // 0.2
  let frame = RequestFrame::new(msg_id, verb, payload).with_timeout(timeout);
  ```

- **`RawConnection::into_parts` is removed.** Destructure the struct instead:

  ```rust
  // 0.1
  let (sender, receiver, features) = conn.into_parts();
  // 0.2
  let RawConnection { sender, receiver, features, .. } = conn;
  ```

- **For users of 0.1.1-rc.1 only:** `Batch::send(opts)` is now `send()`;
  pass options with `send_with(opts)`.

### Fixed (since 0.1.1-rc.1)

- A `Batch` no longer keeps leftover bytes from an `encode` that panicked
  part-way; they used to prefix the next payload.
- A `Batch` used after a leaked `send` future panics with
  `BATCH_LEAKED_PANIC` instead of silently losing its requests.
- The result of `Batch::send` no longer keeps the batch borrowed for the
  whole scope of the result, `Err` included.
- A send that starts with `push_raw` now reserves room for the whole send.
- Result lists and the batch request list keep their capacity across a
  state switch and after a write error, instead of being reallocated.
- A pooled batch state keeps its arena-size hint, so a send larger than one
  chunk does not allocate every time.

### Documentation

- `docs/leaked-send-futures.md`: what leaking a send future costs and why a
  `Batch` panics afterwards.
- README: batches, raw connections, the new examples, and Tower middleware
  listed as not supported yet.
