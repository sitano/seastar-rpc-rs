# Server boxes one future per call

TL;DR: every call allocates a boxed handler future, and a handler that has to
wait also gets a `tokio::spawn` task. Removing the box would cut one
allocation per request from the server's hot path.

`ServerBuilder::handler` stores handlers as
`Arc<dyn Fn(Request) -> BoxFuture<'static, Option<Reply>>>`, so the handler
table can hold different closure types. A handler that finishes on its first
poll, which the connection task makes, needs no task; one that has to wait
moves to a spawned task, a second allocation.

Options:

- A typed server, generic over one handler type (an enum or a `tower::Service`
  style trait), so the future type is known and nothing gets boxed.
- Keeping waiting handlers in the connection task too (a `FuturesUnordered`
  of a known future type) instead of spawning them. This saves the spawn but
  loses parallelism across worker threads.

Measure with a dhat test like `tests/batch_allocs.rs` before and after.
