# Seastar RPC feature: `buffer_alignment` (ID 255)

TL;DR: support the `buffer_alignment` negotiation feature (ID 255) in the client and the server. When active, both sides pad the byte stream once after negotiation and zero-pad every call frame so the peer can receive it at an aligned offset (DMA, zero copy). It touches the codec (padding counted in `len`), and the client and server handshakes (the one-off stream padding, in a fixed order). Below is the wire specification.

Status: wire-level specification for independent client and server
implementations. Verified against the reference C++ implementation.

## Purpose

Lets the receiver place each frame into memory at an offset that is a
multiple of an agreed alignment (for example 128 bytes), for DMA and zero-copy
paths. The sender appends zero padding to each frame and counts it in the
frame's length field. Separately, after negotiation, both sides pad the
stream once, outside any frame.

## Base protocol recap

All integers are little-endian.

### Negotiation

```
negotiation header (12 B): magic[8] = "SSTARRPC", features_len: u32
feature record   (8+len B): id: u32, len: u32, data[len]
```

The client sends a negotiation frame (header plus `features_len` bytes of
records). The server answers with a frame of the same shape that lists the
features it accepted.

- Each feature ID appears at most once per frame. The reference
  implementation writes records sorted by ID. Receivers must accept any order.
- Receivers must ignore feature IDs they don't know. In particular, ignore
  `oddity` (ID 262, see section 2).

### Frames after negotiation

| Frame    | Header layout                                       | Header size |
|----------|-----------------------------------------------------|-------------|
| Request  | [`timeout_ms: u64`], `verb: u64`, `msg_id: i64`, `len: u32` | 28 or 20 |
| Response | `msg_id: i64`, `len: u32`                           | 12          |

- `timeout_ms` is present only when the `timeout` feature (ID 1) was
  negotiated.
- `len` is the number of bytes that follow the header in this frame.
- `msg_id > 0`: normal response. `msg_id < 0`: exception response for request
  `-msg_id`. `msg_id == 0`: keepalive (server to client, `len` covers only
  feature overhead).
- An exception payload is `type: u32`, `what_size: u32`, `what[what_size]`.
  Types: 0 user, 1 unknown_verb (`what` = verb as u64), 2 wrong_checksum,
  3 negotiation_failed, 4 unavailable.

## 1. Negotiation

### Client request

```
id   = 255
len  = 8
data = alignment as u64, little-endian
```

Example with alignment 128: `ff 00 00 00  08 00 00 00  80 00 00 00 00 00 00 00`

A client that does not want the feature omits the record.

**Valid alignment values:** 0, or a power of two no larger than 2 MiB
(2097152). The reference implementation fails the connection with an
alignment error on any other value, on either side.

### Server response

- **Accept:** the server echoes the record unchanged (same 8 data bytes). It
  adopts the client's value as is. It never proposes a different value. Its
  own configured value only matters as an on/off switch.
- **Decline:** the server leaves the record out of its reply. The reference
  server declines when its own alignment setting is 0, or when it rejects
  the client's version (feature 259).
- **Invalid value:** the reference server fails the negotiation.

### Client handling of the reply

- Record present: the feature is active. If the record has 8 data bytes, use
  that value (and validate it as above). If it is empty, keep the value the
  client requested.
- Record absent: the feature is inactive, and the connection behaves exactly
  as if the feature did not exist.

## 2. Post-negotiation stream padding (once per connection)

The negotiation frames are not padded themselves. After the exchange, each
side pads its outgoing byte stream once, so that the first frame in each
direction starts at an aligned stream offset.

Each side counts:

- `sent`: bytes it wrote in its negotiation frame (12 + its `features_len`)
- `received`: bytes it read in the peer's negotiation frame (12 + the
  peer's `features_len`)

```
align_pad(n, a) = 0              if a < 2 or n mod a == 0
                = a - (n mod a)  otherwise
```

When the feature is active, do the following.

**Client:**

1. Write `align_pad(sent, alignment)` zero bytes and flush.
2. Read and discard `align_pad(received, alignment)` bytes.
3. Only then send the first request.

**Server:**

1. Read and discard `align_pad(received, alignment)` bytes.
2. Write `align_pad(sent, alignment)` zero bytes and flush.
3. Then start reading requests.

The order matters. The reference server switches to an aligned receive
buffer between steps 1 and 2. Any request bytes that arrive before that
switch can be lost. A client therefore must not send a request until it has
fully read the server's padding (client step 2).

**`oddity` record (ID 262).** If a negotiation frame would come out already
aligned, the padding after it would be 0 bytes. The client would then have
nothing to wait for in step 2. To prevent that, the reference implementation
adds one extra record, `id = 262, len = 1, data = "x"`, whenever its frame
length would otherwise be a multiple of its alignment. This applies to both
sides, and the 9 extra bytes count toward `sent`.

- A **client** may omit this. Against the reference server it is never
  needed, because the server pads its own frame this way.
- A **server** that wants the same guarantee should do it too.
- Everyone must ignore feature 262 when receiving it.

Example: the client sends 12 + 16 = 28 bytes and receives 12 + 16 = 28 bytes
with alignment 128. It writes 100 zero bytes and then discards 100 bytes.

## 3. Per-frame padding

Every request, response, exception and keepalive frame sent after
negotiation is zero-padded at its end. **The padding is counted in the
header's `len` field.** The receiver needs no extra logic: it reads `len`
bytes as usual. The padding sits at the end of those bytes, and the
application decoder ignores it.

### Sender rule

```
trailer = 4 if header_checksum (ID 260) is active, else 0
base    = 28 for requests (always, see below), 12 for responses
pad     = align_pad(base + trailer + payload_size, alignment)
len     = trailer + payload_size + pad
```

The frame is: header, trailer (if any), payload, `pad` zero bytes.

**The request base is always 28.** The reference implementation builds every
request with an 8-byte `timeout_ms` slot in front and computes padding with
that slot included. If the `timeout` feature (ID 1) was not negotiated, it
removes the slot before sending and leaves the padding unchanged. Senders
must do the same. Use 28 even when the request header on the wire is 20
bytes. As a result, request frames are aligned on the wire only when
`timeout` is negotiated. Clients that care about alignment on the server
should negotiate `timeout` too. (The reference client does so by default.)

### Receiver rule

Read the header, then read exactly `len` bytes. Do not compute or skip any
padding separately. If the application payload has internal alignment (see
section 5), the decoder measures offsets from the same base: 28 for
requests, 12 for responses, plus 4 if `header_checksum` is active.

### Worked examples (alignment 128)

| Frame                 | header_checksum | payload | pad | `len` |
|-----------------------|-----------------|---------|-----|-------|
| request               | off             | 4       | 96  | 100   |
| request               | on              | 4       | 92  | 100   |
| request               | off             | 100     | 0   | 100   |
| response              | off             | 4       | 112 | 116   |
| response              | on              | 4       | 108 | 116   |
| response (void)       | off             | 0       | 116 | 116   |
| keepalive             | on              | 0       | 112 | 116   |

## 4. Scope

- **Covered:** requests, responses, exception responses (including
  `unknown_verb` and `wrong_checksum`) and keepalives. The reference
  implementation builds all of them with the same routine.
- **Not covered:** streaming frames (the 4-byte stream header used after
  `stream_parent`/`connection_id`). They are never padded.
- **Compression (feature 0):** compression wraps the whole padded frame
  (header, trailer, payload, padding) in its own envelope. Alignment on the
  wire is then no longer meaningful, but the padding is still present inside
  the decompressed frame.

## 5. Application-level alignment

The feature only pads frame ends. Applications that need aligned blocks
inside the payload (for example data blocks in a write request) insert their
own zero padding inside the payload. They compute it against the frame
offset, using the same base as in section 3. That padding is part of the
application payload and of `len`. Implementations should expose the
negotiated alignment and active flag to the application layer.

## 6. Implementation notes

- The alignment value comes from the peer. Validate it (power of two,
  at most 2 MiB) before using it.
- Write padding from a reusable zero buffer. Don't allocate a new one per
  frame.
- The alignment and the active flag belong to one connection. A reconnect
  negotiates again from scratch.

## 7. Test checklist

- Feature not requested: the bytes on the wire are identical to an
  implementation without the feature.
- Requested but declined: no padding anywhere.
- Invalid alignment (3, 0x400000) is rejected.
- `len` values match the worked examples.
- Several sequential requests with payload sizes 0, 1, `a-1`, `a`, `a+1` and
  several KiB on one connection.
- Run with and without `timeout` negotiated. The request padding must not
  change.
- Exception and keepalive frames are padded.
- Combined with `header_checksum`.
- Negotiation frames that are already aligned (the `oddity` path).

## Open questions

These need answers before the design is complete.

1. **Which C++ implementation is the reference?** Answered: a private
   Seastar fork that is not public and never will be. Upstream Seastar has
   no feature with ID 255, 259 or 262. As a result, `examples/seastar/rpc_server.cc`
   cannot enable the feature and there are no interop tests for it. The
   byte-exact examples in this document are the conformance check, run
   against `tests/fake_server/` and between the Rust client and the Rust
   server. Behaviour the document leaves unspecified gets answered by the
   fork's owner, as the questions below.
2. **How does `handler_duration` (ID 5) interact?** That feature is part of
   upstream Seastar (commit 5fc9acdf). With it, a response header is 16
   bytes: `msg_id: i64`, `len: u32`, `handler_duration: u32`. Does the
   response padding base become 16 instead of 12? Is the base the same for
   exception and keepalive frames when `handler_duration` is active?
3. **What happens on stream connections?** Section 4 says stream frames are
   never padded. Does a client offer ID 255 on a `STREAM_PARENT` connection,
   and does the server accept it there? If it is accepted, does the one-off
   stream padding from section 2 still happen?
4. **What is feature 259 (version)?** The server declines alignment when it
   rejects the client's version. Give its record format, or state that a
   client which never sends 259 is never declined for this reason.
5. **What is the order with compression?** Is the one-off padding of
   section 2 written as raw bytes below the `COMPRESS` envelope, or not at
   all when compression is negotiated?
6. **Which side requests, and with what value?** Answered: off by default
   on both sides. The client offers it only when `ClientBuilder` is given
   an alignment, and the server accepts it only when `ServerBuilder`
   enables it. All of the code sits behind the Cargo feature
   `buffer-alignment`, off by default, so a build without it is unchanged.
   `make test` must also run with the feature on (`make lint` already uses
   `--all-features`).
7. **How does the application get the alignment?** Section 5 asks for the
   negotiated alignment and the active flag to be exposed. Through which
   type: `Request` on the server and `Client` on the client, or the
   negotiated `Features`?
   Proposed: the negotiated `Features`. Add `buffer_alignment:
   Option<u64>` (and `header_checksum: bool` for the other feature) to
   it. Applications already read it through `Client::features()` and
   `Request::features()`, so no new accessor is needed.
