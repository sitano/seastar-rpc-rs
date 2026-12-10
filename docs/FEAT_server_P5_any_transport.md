# Server over transports other than TCP

TL;DR: `Server` only serves a `TcpListener`. `ServerBuilder::handshake_raw`
negotiates over any transport, but gives raw frames with no handler table and
no streams. A `Server::serve_connection(read, write)` would give TLS and Unix
sockets the handlers too.

The blocker is streams. The registry stores
`StreamConnection<OwnedReadHalf, OwnedWriteHalf>`, and `Request::take_stream`
returns that type. Supporting any transport means type-erasing the halves
(`Box<dyn AsyncRead + Send + Unpin>`) or making the server generic over the
transport. Call connections already work over any `AsyncRead`/`AsyncWrite`
(`serve_calls` is generic, on the raw halves).

Also missing: an automated test that runs the C++ `rpc_client` against
`examples/server.rs`. It was checked by hand for verbs 1-16, with and without
`--compress`.
