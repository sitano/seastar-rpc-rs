# Log why the server drops a connection

TL;DR: the server hangs up on a misbehaving client without a word: no reply
(the protocol has no frame for it) and no log line. Whoever runs the server
cannot tell why a client lost its connection. Log the reason at each place
the server drops a connection or a call. This needs a logging crate first,
and choosing it is the open question.

## Open question: which logging facade

The crate has no logging dependency. A library should only emit through a
facade and let the application pick the backend.

- `tracing`: standard in the tokio ecosystem, structured fields
  (`peer = %addr, msg_id`), spans. Heavier. Applications on `log` still get
  the events through tracing's `log` feature.
- `log`: tiny and the oldest facade, works with `env_logger` and friends.
  Plain formatted messages only.

Whichever we pick, consider putting it behind a default-on cargo feature so
users can compile it out.

## Where the server drops things silently

All in `src/rpc/server/connection.rs`. Each line should carry the peer
address and, once negotiated, the connection id. The levels follow one
rule: a misbehaving peer is `info`, network noise is `debug`, our own or the
user's bugs are `error`. Seastar logs most of these as
`"server connection dropped"` at `error`, which is too noisy for a library.

| Function | What happens | Level |
|---|---|---|
| `accept_loop` | `accept()` fails, e.g. out of file descriptors; the loop backs off | `warn` |
| `handle` | the peer sent no negotiation before `negotiation_timeout` | `debug` |
| `handle` | negotiation unreadable: bad magic, broken record, I/O error (EOF: `debug`) | `info` |
| `handle` | writing our negotiation reply failed | `debug` |
| `accept_stream` | a stream connection arrives while streaming is off | `info` |
| `accept_stream` | the stream names an unknown or already closed parent | `info` |
| `accept_stream` | writing the stream's negotiation reply failed | `debug` |
| `read_requests` | broken request frame: too large, bad compression, I/O error | `info` |
| `read_requests` | `msg_id <= 0`: an exception reply would negate it, so no reply can name the call | `info` |
| `write_replies` | writing replies failed: the peer reset or went away | `debug` |
| `read_requests` | a handler panicked on its first poll: the call gets no reply | `error` |

A clean EOF from the client is a normal close and needs no line.

The panic row drops a call, not a connection. The panic hook already
prints the panic message to stderr, but nothing ties it to the call, the
verb or the peer. The same holds for a panic on the handler's own task
(`run`, after `tokio::spawn`): tokio catches it and nobody reads the
`JoinHandle`. Log both places the same way. Item 2 of
`TODO_server_P0_review_before_merge.md` moves the first-poll
`catch_unwind`; land this after it.
