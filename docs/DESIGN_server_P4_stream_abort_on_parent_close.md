# Claimed streams outlive their parent connection

TL;DR: when a call connection closes, the server drops only the streams no
handler has claimed yet. Seastar also aborts the claimed ones. We should decide
whether to match that.

Seastar's server aborts every stream of a connection when the connection goes
away, which ends its sinks and sources with an error. Our `Request::take_stream`
hands the `StreamConnection` to the handler outright, so the server has no way
to reach it later. A stream task keeps running until its own peer hangs up,
and `Server::shutdown` doesn't close claimed streams either.

Possible fix: keep a cancellation handle per parent connection, cancel it in
`forget_parent`, and make claimed stream halves watch it (e.g. a wrapper
returned by `take_stream`). Compare with the client-side
`DESIGN_stream_P3_sink_drop_shutdown.md`.
