# Server boxes one future per call

TL;DR: every call allocates a boxed handler future on top of its `tokio::spawn`
task. Removing the box would cut one allocation per request from the server's
hot path.

`ServerBuilder::handler` stores handlers as
`Arc<dyn Fn(Request) -> BoxFuture<'static, Option<Reply>>>`, so the handler
table can hold different closure types. The spawned task is a second allocation
per call that we can't avoid while each call runs on its own task.

Options:

- A typed server, generic over one handler type (an enum or a `tower::Service`
  style trait), so the future type is known and nothing gets boxed.
- Running handlers in the connection task (a `FuturesUnordered` of a known
  future type) instead of spawning them. This saves the spawn but loses
  parallelism across worker threads.

Measure with a dhat test like `tests/batch_allocs.rs` before and after.
