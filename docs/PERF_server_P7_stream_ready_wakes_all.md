# One `Notify` wakes every `take_stream` waiter

TL;DR: `Shared::stream_ready` is one `Notify` for the whole server. Each
stream connection that finishes negotiating (or fails, or loses its parent)
wakes every handler waiting in `Request::take_stream`, on every connection,
and each takes the registry lock to look. O(waiters) per event; fine today,
costly with many concurrent stream opens.

Where: `builder.rs` (`stream_ready`), `connection.rs` (`accept_stream`,
`take_stream`, `forget_parent`).

Option: a per-stream wakeup in `PendingStream` (its own `Notify`, or a
`oneshot` the negotiation fills), so only the handler waiting on that id
wakes. `forget_parent` then wakes the waiters of the streams it drops.
