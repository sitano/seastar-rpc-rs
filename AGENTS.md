# AGENTS.md

Rust (edition 2024, MSRV 1.85) client/server for the C++ Seastar RPC wire protocol, crate `seastar-rpc`. Repowise tooling notes live in `.claude/CLAUDE.md`.

## Commands

`make help` lists all targets.

- `make build` — `cargo build --all-targets`
- `make test` — unit tests, fake-server tests, dhat batch-allocation test
- `make lint` — clippy on all targets/features with `-D warnings`
- `make fmt` / `make fmt-check`
- `make ci` — what CI runs: fmt-check, lint, test, doc
- Single test: `cargo test --test fake_server <name>`, or `cargo test --lib <name>` for unit tests in `src/`
- `make server-examples` — `examples/server_{calls,streaming,raw,negotiation}.rs`, one per server feature; each runs its own server and client in one process, no C++ needed

Needs the C++ reference server (`make seastar-server`, listens on `127.0.0.1:10000`; requires a Seastar build, see `examples/seastar/HACKING.md`, default `~/Projects/seastar/build/debug`):

- `make test-interop` — `tests/interop.rs`, all `#[ignore]`d and run with `--ignored`, `SEASTAR_RPC_ADDR` picks the server
- `make test-interop-server` — `tests/interop_server.rs`, the C++ `rpc_client` (`SEASTAR_RPC_CLIENT`, needs `make seastar`, not the running server) against the Rust server with the C++ verb table, which it includes from `examples/server.rs`
- `make bench` — criterion benches, each workload against the in-process Rust server and the C++ server (skipped if unreachable): `benches/call.rs` and `benches/stream.rs` with the Rust client, `benches/cpp_client.rs` with the C++ client (`examples/seastar/rpc_bench.cc`, `make seastar-release`, `SEASTAR_RPC_BENCH` picks it). Ids read `<workload>/<client>-client/<server>-server`; `benches/common/` starts the servers
- `make examples`, `make example ARGS="2 3 4"`
- `make rust-server` — the Rust server with the C++ verb table (`examples/server.rs`) on `SEASTAR_RPC_ADDR`; `make test-interop`, `make examples` and the C++ `rpc_client` work against it too
- `make dhat` — heap profile of the client example (`--cfg dhat_heap`)

## Architecture

Layers under `src/rpc/`, each usable on its own:

- `codec/` — role-agnostic wire format: every codec both encodes and decodes, so the same code serves the client and the server. `negotiation.rs` (`SSTARRPC` handshake, `Features`), `frame.rs` (request/response frames; header layout depends on negotiated features, captured once in `FrameLayout`), `compress.rs` (`COMPRESS` envelope, LZ4 / LZ4_FRAGMENTED; `CompressionCodec<C>` wraps a frame codec and passes through when off), `exception.rs` (negative `msg_id` responses), `serialize.rs` (`Encode`/`Decode`). Module docs cite sections of `docs/rpc-wire-protocol-client-guide.md` ("wire guide §N").
- `raw.rs` — a negotiated connection as `RawSender` (`Sink<RequestFrame>`, caller picks `msg_id`) and `RawReceiver` (`Stream` of every response). No pending-call table.
- `stream.rs` — `rpc::sink`/`rpc::source` streams (wire guide §9): each stream is its own TCP connection, negotiated with `STREAM_PARENT` and without `TIMEOUT`, carrying `codec/stream.rs` frames both ways. `StreamSink`/`StreamSource` wrap the halves directly, with no task. Opened by `ClientBuilder::connect_stream`/`handshake_stream` or `Client::open_stream` (which remembers the peer address and builder from `connect`).
- `server/` — `Server` accepts TCP connections. `builder.rs` holds the handler table and the negotiation decision (`ServerBuilder::negotiate`); `connection.rs` runs one task per connection: negotiate, then read requests and write replies concurrently in that task (each handler is polled once in that task and `tokio::spawn`ed only if it is still pending, replies go through a bounded queue and are flushed per batch). Reading waits on a server-wide `max_memory` semaphore before taking the next frame. Stream connections are parked in a `Registry` (reserved before the negotiation reply goes out, so a call racing in waits instead of missing it) and claimed by `Request::take_stream`; unclaimed ones are dropped with their parent. `raw.rs` is the server's raw layer, `RawRequests`/`RawReplies` from `ServerBuilder::handshake_raw` over any transport; the call connections of `Server` run on the same halves. `examples/server.rs` mirrors the C++ verb table (`make rust-server`).
- `client/` — `Client` multiplexes calls over one raw connection. `dispatch.rs` runs separate writer and reader tasks (one task blocking on a write could deadlock against a peer blocked writing replies). Callers register a slot in a shared pending map before queueing; the reader completes it by `msg_id`. Slots hold the caller's waker, so a call allocates nothing per request. `batch.rs`: a `Batch` is one queue message whose frames are written contiguously and flushed together; its buffers are pooled and reused so a warm batch allocates nothing per send — `tests/batch_allocs.rs` asserts this with dhat (own binary because dhat replaces the global allocator).

Things that aren't obvious from one file:

- Payload encoding is not defined by Seastar; built-in `Encode`/`Decode` impls must match `examples/seastar/rpc_serializer.hh` (LE fixed-width scalars, `u32`-length-prefixed strings/bytes, tuples unframed, `Option` only in trailing position). Change both sides together.
- The verb table for the reference server is in `examples/seastar/HACKING.md`; `examples/seastar/rpc_server.cc` implements it. Adding a verb used by interop tests means editing the C++ server too, and `examples/server.rs` to keep the Rust copy of the table in step.
- Leaked (`mem::forget`) send futures permanently lose a queue slot; a leaked `Batch` panics on next use with `BATCH_LEAKED_PANIC`. Dropping/cancelling is always safe. See `docs/leaked-send-futures.md`.
- `Batch::send` returning outer `Err` means nothing was queued and the requests are still in the batch; once queued each item has its own result.
- `StreamSink::close` sends EOS and flushes but must not shut the socket down: Seastar throws away a queued EOS it hasn't read yet if the connection ends (`_stream_queue.abort`). `StreamConnection::finish` (`StreamSource::wait_closed` on split halves) waits for the peer to close the connection, which Seastar does once both its directions are closed; EOF without EOS counts as success there, since Seastar sends no EOS when it has no sink. Wire guide §9 has the one-direction cases.
- `tests/fake_server/` builds a scripted in-process server (`server.rs`) from the crate's own codecs in the server direction — the place for deterministic client behaviour tests without C++. Tests are split by topic: `calls.rs`, `connection.rs`, `batch.rs`, `compression.rs`, `streaming.rs` (`serve_streaming` accepts a parent connection and then one stream connection).
- Known follow-ups are tracked as `docs/{KIND}_{COMPONENT}_P{N}_{name}.md` files (excluded from the published crate); see the rules below.
- API design rationale (builder + cheap-clone handle, actor-per-connection, `#[non_exhaustive]` public types, transport vs application errors): `docs/client-api-examples.md`.

## Rules

- Never add AI co-author to commits.
- Commit messages follow `.gitmessage` (`git config commit.template .gitmessage`): `type(scope): subject`, then a body saying why, then how. Commit with `-s`.
- When you write English, ensure a human can understand what you are saying.
- We track follow-up work as one file each in `docs/`, named `{KIND}_{COMPONENT}_P{N}_{name}.md`:
  - `KIND` is one of `BUG` (wrong behaviour), `FEAT` (missing feature), `DESIGN` (open design question or refactor), `PERF` (speed or allocations), `TEST` (missing tests), `TODO` (anything else).
  - `COMPONENT` is the main area the work touches, lowercase with no `_`: a module such as `codec`, `raw`, `client`, `batch`, or `crate` when it spans several.
  - `N` is the priority, `0` (do now) to `9` (some day).
  - `name` is short snake_case, for example `FEAT_codec_P6_pluggable_compression.md`.
  - There is no index file: `ls docs` sorted by name shows the work grouped by kind, then by component, and the priority sits in the name.
  - Each file starts with a `# Title`, then a `TL;DR:` paragraph saying what the work is and why, then the details.
- Leftovers from a review that are not fixed right away become such files.
- Before implementing something, check `docs/` for a file about it and read it.
- When we implement one, we delete its file. If the outcome is worth keeping, write a separate doc in `docs/`.
- When you write code, separate logical blocks by empty lines to be easy to read with an eye.
- When you write code, comment non-obvious actions in the code for a reader to disambiguate.
- When you write code, try minimize allocations to zero on hot-paths.
