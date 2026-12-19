# Seastar RPC feature: `header_checksum` (ID 260)

TL;DR: support the `header_checksum` negotiation feature (ID 260). When active, every call frame carries a CRC32 of its header fields in a 4-byte trailer counted in `len`, so a corrupted header is caught instead of desyncing the stream or misrouting a reply. It is mostly a frame-codec change, plus mismatch handling in the server (reply `wrong_checksum`) and the client (fail the connection). Below is the wire specification.

Status: wire-level specification for independent client and server
implementations. Verified against the reference C++ implementation.

## Purpose

Protects the fields of every frame header (`verb`, `msg_id`, `len`) with a
CRC32. A corrupted header would otherwise desync the stream or deliver a
response to the wrong caller. The checksum covers header fields only, not
the payload.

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

- Each feature ID appears at most once per frame.
- Receivers must accept records in any order and ignore IDs they don't know.

### Frames after negotiation

| Frame    | Header layout                                       | Header size |
|----------|-----------------------------------------------------|-------------|
| Request  | [`timeout_ms: u64`], `verb: u64`, `msg_id: i64`, `len: u32` | 28 or 20 |
| Response | `msg_id: i64`, `len: u32`                           | 12          |

- `timeout_ms` is present only when the `timeout` feature (ID 1) was
  negotiated.
- `len` is the number of bytes that follow the header in this frame.
- `msg_id > 0`: normal response. `msg_id < 0`: exception response for request
  `-msg_id`. `msg_id == 0`: keepalive (server to client).
- An exception payload is `type: u32`, `what_size: u32`, `what[what_size]`.
  Types: 0 user, 1 unknown_verb (`what` = verb as u64), 2 wrong_checksum,
  3 negotiation_failed, 4 unavailable.

## 1. Negotiation

The feature is a presence flag. It has no value.

### Client request

```
id   = 260
len  = 0
```

Bytes: `04 01 00 00  00 00 00 00`

A client that does not want the feature omits the record.

### Server response

- **Accept:** the server echoes the same empty record. The reference server
  always accepts when asked.
- **Decline:** the server leaves the record out. A server may choose to accept
  only when its own configuration enables the feature. Clients must handle a
  decline.

### Client handling of the reply

- Record present: the feature is active in both directions.
- Record absent: the feature is inactive, and the connection behaves exactly
  as if the feature did not exist.

Negotiation frames never carry a checksum. The feature applies from the first
frame after negotiation.

## 2. Wire format

When the feature is active, a 4-byte trailer follows every frame header
directly:

```
+-----------------+---------------+---------------------------+
| header          | crc32: u32 LE | rest of frame             |
| (28/20 or 12 B) | 4 B           | (payload, padding if any) |
+-----------------+---------------+---------------------------+
|<- header ->|<------------------- len bytes ----------------->|
```

- **The trailer is counted in `len`.** `len` = 4 + payload size (+ alignment
  padding, if `buffer_alignment` is active). A receiver that does not know
  about the feature would see the trailer as the first 4 payload bytes.
- The `len` value covered by the CRC is this full value, trailer included.

### CRC input

| Frame    | Bytes covered                                           | Size |
|----------|---------------------------------------------------------|------|
| Request  | `verb`, `msg_id`, `len` (the `timeout_ms` field is excluded) | 20   |
| Response | `msg_id`, `len`                                         | 12   |

The `timeout_ms` slot is excluded because the reference sender fills it in
just before sending, after computing the CRC. So the CRC input is always the
same 20 bytes, whether `timeout` is negotiated or not.

### Algorithm

Standard CRC-32 (CRC-32/ISO-HDLC, the zlib/gzip/PNG CRC):

| Parameter        | Value                                   |
|------------------|-----------------------------------------|
| Polynomial       | `0x04C11DB7` (reflected `0xEDB88320`)   |
| Initial value    | `0xFFFFFFFF`                            |
| Reflect in / out | yes / yes                               |
| Final XOR        | `0xFFFFFFFF`                            |
| Check (`"123456789"`) | `0xCBF43926`                       |

Library equivalents: zlib `crc32(0, buf, n)`, Go `crc32.ChecksumIEEE`,
Python `zlib.crc32`, Java `java.util.zip.CRC32`, ISA-L
`crc32_gzip_refl(0, buf, n)` (used by the reference). Do not use CRC-32C
(Castagnoli).

### Test vectors (no `buffer_alignment`)

Request, `verb = 1`, `msg_id = 1`, 4-byte payload, so `len = 4 + 4 = 8`:

```
CRC input: 01 00 00 00 00 00 00 00  01 00 00 00 00 00 00 00  08 00 00 00
crc32    : 0x34A3C44B
trailer  : 4b c4 a3 34
```

Response, `msg_id = 1`, 4-byte payload, so `len = 8`:

```
CRC input: 01 00 00 00 00 00 00 00  08 00 00 00
crc32    : 0x25C4A2EF
trailer  : ef a2 c4 25
```

With `buffer_alignment` = 128, the same request has `len = 100`
(4 trailer + 4 payload + 92 padding) and a CRC of `0x45538CF0`.

## 3. Send and receive rules

**Sender:**

1. Build the frame body: trailer slot (4 bytes), payload, and padding if
   `buffer_alignment` is active.
2. Fill in the header with `len` = body size.
3. Compute the CRC over the header fields listed above and write it into the
   trailer slot.
4. For requests, fill in `timeout_ms` (or omit it if `timeout` is not
   negotiated).

**Receiver:**

1. Read the header and `len` bytes, as usual.
2. Take the first 4 of those bytes as the trailer.
3. Compute the CRC over the received header fields, using the `len` value as
   received.
4. On a match, the payload starts at offset 4 of the body.

### On mismatch

What the reference implementation does:

- **Server receiving a bad request:** it does not call the handler. It sends
  an exception response (`msg_id = -request_msg_id`, type 2
  `wrong_checksum`, `what_size = 0`) and keeps the connection open. That
  exception frame carries its own valid trailer.
- **Client receiving a bad response:** it treats the connection as broken,
  fails it and fails all pending calls.
- **Client receiving an exception of type 2:** it fails that call with a
  checksum error.

Keeping the connection open is safe only because `len` was read before the
check, so the receiver still knows where the next frame starts. A stricter
implementation may close the connection in either role.

## 4. Scope

- **Covered:** requests, responses, exception responses and keepalives. The
  reference implementation builds all of them with the same routine.
  - An exception frame is: header, trailer, exception payload.
  - A keepalive frame is: header (`msg_id = 0`), trailer, plus padding if
    `buffer_alignment` is active. Its `len` is at least 4.
- **Not covered:** streaming frames (the 4-byte stream header used after
  `stream_parent`/`connection_id`). They never carry a trailer.
- **Compression (feature 0):** compression wraps the whole frame (header,
  trailer, payload) in its own envelope. The CRC is computed and verified on
  the uncompressed frame.

## 5. Interaction with `buffer_alignment` (ID 255)

The two features are independent. When both are active, the trailer is part
of the aligned region:

```
pad = align_pad(base + 4 + payload_size, alignment)   # base: 28 request, 12 response
len = 4 + payload_size + pad
```

See the `buffer_alignment` specification for details.

## 6. Implementation notes

- Compute the CRC on the header field bytes as they are on the wire. Don't
  re-encode them from parsed values.
- The active flag belongs to one connection. A reconnect negotiates again
  from scratch.
- This feature does not protect payloads. Applications add their own payload
  checksums. Expose the active flag to the application layer.

## 7. Test checklist

- Feature not requested: the bytes on the wire are identical to an
  implementation without the feature.
- Requested but declined: no trailers in either direction.
- The test vectors above match, including `len` counting the trailer.
- Several sequential requests on one connection.
- Run with and without `timeout` negotiated. The CRC must not change.
- A flipped header bit in a request produces a `wrong_checksum` exception
  (or a closed connection, by policy), never a call to the handler.
- A flipped header bit in a response produces a checksum error, not a hang or
  a misrouted response.
- Exception and keepalive frames carry valid trailers.
- Combined with `buffer_alignment`.

## Open questions

These need answers before the design is complete.

1. **Which C++ implementation is the reference?** Answered: a private
   Seastar fork that is not public and never will be. Upstream Seastar has
   no feature with ID 260 and no exception type 2. As a result, `examples/seastar/rpc_server.cc`
   cannot enable the feature and there are no interop tests for it. The
   byte-exact examples in this document are the conformance check, run
   against `tests/fake_server/` and between the Rust client and the Rust
   server. Behaviour the document leaves unspecified gets answered by the
   fork's owner, as the questions below.
2. **How does `handler_duration` (ID 5) interact?** That feature is part of
   upstream Seastar (commit 5fc9acdf). With it, a response header is 16
   bytes: `msg_id: i64`, `len: u32`, `handler_duration: u32`. Does the CRC
   cover `handler_duration` (16 bytes) or skip it like `timeout_ms`
   (12 bytes)? Does the trailer come after `handler_duration`? If the
   sender fills `handler_duration` in after computing the CRC, it is most
   likely excluded, but that has to be confirmed.
3. **What happens on stream connections?** Section 4 says stream frames
   never carry a trailer. Does a client offer ID 260 on a `STREAM_PARENT`
   connection, and does the server accept it there?
4. **What if `len` itself is corrupted?** Section 3 keeps the connection
   open after a mismatch because `len` was already read. If `len` is the
   corrupted field, the receiver reads the wrong number of bytes and loses
   its place in the stream. Options: read only the 4-byte trailer first,
   check the CRC, and then read the body; or always close the connection
   on a mismatch. Which does the Rust server do?
   Proposed: the Rust server closes the connection on a mismatch, the
   stricter option section 3 allows. It never has to trust a `len` that
   may be wrong, and it needs no code path that replies on a stream that
   is possibly out of step. The client already treats a bad response
   this way. The fork's own behaviour still needs confirming, because
   the Rust client must handle whatever the fork's server does.
5. **How do the new exception types map to errors?** `codec/exception.rs`
   knows only types 0 and 1; types 2 (`wrong_checksum`),
   3 (`negotiation_failed`) and 4 (`unavailable`) land in
   `RemoteException::Unknown`. Do they get their own `Error` variants?
   Proposed: yes. Add `RemoteException` variants for types 2, 3 and 4
   and matching `Error` variants (for example `Error::WrongChecksum`),
   so a caller can tell a checksum failure from a user exception without
   matching on numbers. Types 3 and 4 are not specific to this feature,
   but they arrive through the same code.
6. **Who enables it?** Answered: off by default on both sides. The
   client offers it only when `ClientBuilder` enables it, and the server
   accepts it only when `ServerBuilder` enables it (unlike the reference
   server, which always accepts). All of the code, and the CRC dependency,
   sits behind the Cargo feature `header-checksum`, off by default, so a
   build without it is unchanged. `make test` must also run with the
   feature on (`make lint` already uses `--all-features`).
7. **Which CRC implementation?** The crate has no CRC dependency yet. Pick
   one (for example `crc32fast`, which computes CRC-32/ISO-HDLC) and check
   it against the test vectors in section 2.
   Proposed: `crc32fast`. It is small, widely used, has SIMD paths,
   and computes this exact CRC. It is an optional dependency, enabled
   only by the `header-checksum` Cargo feature.
