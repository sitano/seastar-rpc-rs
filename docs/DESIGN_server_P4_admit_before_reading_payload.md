# Request payloads are buffered before memory admission

TL;DR: `max_memory` only counts requests that handlers hold. Each
connection's reader buffers the next whole frame, up to `max_frame_size`
(16 MiB by default), before it asks for admission. With N connections the
real bound is about `max_memory + N × max_frame_size`. Nothing caps N, and
nothing limits how long a connection may take to finish a frame. Every
decoder also reserves the whole frame as soon as it has read the length,
so a peer can make us allocate 16 MiB by sending only a header. Seastar
also buffers the frame before admission, so in that respect we behave like
the reference. Three small fixes close the cheap attacks and make the bound
something an operator can configure: grow buffers with the bytes that
arrive, add a read timeout, and cap connections. Admitting memory before
reading the payload is a larger redesign for a guarantee Seastar doesn't
give. Found by the Copilot review of PR #14.

## Where the memory goes today

Per connection, in `read_requests` (`src/rpc/server/connection.rs`):

1. `requests.next()` drives `FramedRead<_, CompressionCodec<RequestCodec>>`.
   `RequestCodec::decode` (`src/rpc/codec/frame.rs`) reads the header,
   checks `len <= max_frame_size`, and then calls
   `src.reserve(header + len - src.len())`. That is the full payload size,
   reserved before any payload byte has arrived.
2. With compression, `CompressionCodec::decode` (`src/rpc/codec/compress.rs`)
   does the same for the compressed envelope. It then reserves and
   zero-fills an output buffer of the size the `LZ4` frame declares, up to
   `max_frame_size + MAX_FRAME_HEADER`. The zero-fill makes that buffer
   resident memory. It happens before decompression, so a few bytes of
   envelope that declare 16 MiB of output get 16 MiB touched even when the
   data is too short to produce it. Up to about 2 × `max_frame_size` per
   connection.
3. Only then is the frame checked against `max_memory`. A frame that is
   too big is rejected with an exception after it was fully read. A frame
   that fits waits on the semaphore while its payload stays buffered.

So every connection that is blocked on admission, or that is part-way
through sending a large frame, holds memory that `max_memory` doesn't see.

The same "reserve the whole frame from its header" pattern is in two more
decoders:

- `ResponseCodec::decode` (`src/rpc/codec/frame.rs`): the client, reading
  replies from a server.
- `StreamCodec::decode` (`src/rpc/codec/stream.rs`): both ends of a
  stream connection. On the server, stream frames are not counted against
  `max_memory` at all.

Some notes on how bad this is:

- The up-front `reserve` costs the peer one header for a 16 MiB
  allocation. On Linux a large untouched allocation is mostly address
  space: resident memory grows only as payload bytes arrive. It still
  counts against `vm.overcommit_memory=2`, cgroup limits on some
  allocators, and `ulimit -v`.
- Holding real memory needs the peer to actually send the bytes, which
  costs the peer the same as it would against Seastar. Holding it
  *indefinitely* costs nothing more: there is no read timeout, so a peer
  can send most of a frame and then go quiet. The builder has
  `negotiation_timeout`, `write_timeout` and `shutdown_timeout`, but nothing
  for reads.
- `Server` has no limit on the number of connections, so N is only limited
  by file descriptors.

## What Seastar does

`server::connection::process` (`rpc.cc:1252`) awaits
`read_request_frame_compressed`, which reads the full frame, and only then
calls the handler. The handler's `recv_helper` estimates the size, rejects
the request if it is too big, and otherwise awaits `wait_for_resources`
(`rpc_impl.hh:670-683`). So Seastar also holds one unadmitted frame per
connection. Our current behaviour is the reference's behaviour; the review
asks for something stricter.

## Options

Cheapest first. They are not exclusive.

1. **Grow with the data, not the header.** In all four decoders
   (`RequestCodec`, `ResponseCodec`, `StreamCodec`, the envelope in
   `CompressionCodec`), stop reserving the whole frame. Grow
   geometrically, capped at the end of the frame:

   ```rust
   let remaining = header + len - src.len();
   src.reserve(remaining.min(src.len().max(64 * 1024)));
   ```

   The buffer then holds at most about twice the bytes that have arrived,
   and the copying stays proportional to the frame size. Don't grow by a
   fixed step: 64 KiB steps mean about 256 reallocations for a 16 MiB
   frame, and the copying grows with the square of the frame size.
   Deleting the reserve also works, because `FramedRead` calls
   `reserve(1)` before every read (tokio-util 0.7.19,
   `codec/framed_impl.rs`) and `BytesMut::reserve` at least doubles the
   capacity when it reallocates (bytes 1.12.1), but that can overshoot the
   frame by up to 2×. Since the codecs are shared,
   the client gets the same protection against a hostile server. Measure
   large frames with `make bench` before and after.

   The decompression output buffer (step 2 above) is sized from the
   declared output size, after the whole envelope has arrived. Bounding
   that needs streaming decompression, which `lz4_flex` block mode doesn't
   offer. Leave it, and note that it is up to `max_frame_size` per
   connection, paid for with a compressed envelope.
2. **Read timeout.** Add `ServerBuilder::read_timeout`: the most time a
   connection may take between two reads while it is part-way through a
   frame (or while idle, if we want that too). This bounds how long
   unadmitted memory can be held, which a connection cap does not. It fits
   next to the existing timeouts. Waiting on the semaphore must not count
   against it, since that wait is ours, not the peer's.
3. **Cap connections.** Add `ServerBuilder::max_connections` and stop
   accepting at the cap. That turns the bound into
   `max_memory + max_connections × max_frame_size` (× 2 with compression),
   which an operator can size together with `max_frame_size`. Small and
   independent of the codecs.
4. **Admit on the header.** Split reading: decode the header, compute
   `cost` from `len`, acquire the permit, then read the payload under it.
   Reject `cost > max_memory` by skipping `len` bytes from the socket in
   chunks, without buffering them, so that answering an oversized request
   doesn't need memory either. This doesn't fit `FramedRead`'s
   one-item-per-decode model. It needs a hand-written read loop or a codec
   with a "header ready, waiting for permit" state that the connection
   drives. Compression makes it harder: the envelope length is known
   up front, but the decompressed size of `LZ4` is only known after its
   first 4 bytes. `LZ4_FRAGMENTED` needs two admissions, one for the
   envelope and one for the output. `RawRequests` (`handshake_raw`) has no
   admission at all and would have to stay as it is or get its own variant.
   Even when done, the bound is `max_memory` plus one header per
   connection, so option 3 is still useful alongside it.

Recommendation: do 1, 2 and 3 now. Each is small. Together they remove
the "header buys 16 MiB" amplification, limit how long a peer can hold
memory, and give a bound an operator can configure. When they land, move
what is left (option 4) to a lower priority (P6–P7): it redesigns the read
path for a strict server-wide bound that Seastar doesn't give, so only do
it if someone needs that.

## Docs to update with any fix

`ServerBuilder::max_memory` says "Bound on the payload bytes of requests
being handled at once, across all connections". It should say that frames
still being read, and frames on stream connections, are not counted, and
point at `max_connections`, `max_frame_size` and `read_timeout` for
sizing the rest.
