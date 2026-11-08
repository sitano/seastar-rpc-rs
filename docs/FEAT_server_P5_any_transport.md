# Server over transports other than TCP

TL;DR: the server only serves a `TcpListener`. A `serve_connection(read, write)`
like the client's `handshake` would allow TLS, Unix sockets and in-memory tests.

The blocker is streams. The registry stores
`StreamConnection<OwnedReadHalf, OwnedWriteHalf>`, and `Request::take_stream`
returns that type. Supporting any transport means type-erasing the halves
(`Box<dyn AsyncRead + Send + Unpin>`) or making the server generic over the
transport. Call connections already work over any `AsyncRead`/`AsyncWrite`
(`serve_calls` is generic).

Also missing: an automated test that runs the C++ `rpc_client` against
`examples/server.rs`. It was checked by hand for verbs 1-16, with and without
`--compress`.
