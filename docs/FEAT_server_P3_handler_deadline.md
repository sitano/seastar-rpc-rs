# Stop handlers whose deadline has passed

TL;DR: a handler that never finishes holds its memory permit and its
connection forever, and only `shutdown_timeout` gets rid of it. The write
timeout can't help here because no I/O is stuck. Enforce a deadline on
running handlers instead.

- The client's `TIMEOUT` deadline (`Request::deadline`) is already used to
  skip a request whose deadline passed before it started. Extend that to
  running handlers: drop the handler future once the deadline passes. The C++
  server doesn't cancel handlers, but in Rust dropping a future is cheap and
  normal. This changes behaviour, so make it a builder switch.
- For calls with no client deadline, add an optional server-side limit.

Tower: if handlers become `tower::Service`s (see
`PERF_server_P6_boxed_handler_futures.md`), `tower::timeout::TimeoutLayer`
gives the server-side limit for free, so don't build our own. Only the
per-request `Request::deadline` needs code here. Transport timeouts
(`write_timeout`, `negotiation_timeout`) sit below the `Service` layer and
stay builder settings either way, as in hyper and tonic.
