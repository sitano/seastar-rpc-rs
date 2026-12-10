# Server review fixes before merging `ivan/server`

TL;DR: a review of `src/rpc/server/` found that one stuck peer can hang
`Server::shutdown` forever (item 3), plus a few hardening and polish items
(items 1 and 2 are fixed). Fix 3-5 before merging. 6-8 can become their own
`docs/` files if they slip.

## Should fix

### 3. A peer that stops reading makes `Server::shutdown` hang forever

After cancellation, `serve_calls` waits on `writer.await` (`connection.rs:176`).
If the client has stopped reading replies, `replies.feed` blocks on the socket
for good. A handler that never finishes, such as a long poll, blocks shutdown
the same way. `Server::shutdown` (`mod.rs:169`) waits for every connection, so
one bad client can stop the whole server from shutting down.

Fix: add an opt-in drain deadline, for example
`ServerBuilder::shutdown_timeout(Duration)`, and wrap `writer.await` in
`tokio::time::timeout` when it is set. At minimum, document the hang in
`Server::shutdown`.

### 4. `From<Error> for RemoteException` sends internal error text to the client

`mod.rs:267`: writing `?` on any `rpc::Error` in a handler sends
`e.to_string()` to the remote caller. That text can include I/O errors, peer
addresses and protocol details. Removing a public `From` impl after release is
a breaking change, so decide before publishing.

Fix: keep `From<DecodeError>`, since the caller sent that payload. Drop
`From<Error>`, or map it to a fixed `"internal error"` message.

### 5. No limit on parked streams per parent

`connection.rs:406`: a client can open stream connections that name its parent
and never claim them in a call. Each one holds a socket and a registry slot
until the parent closes. The OS file-descriptor limit is the only cap.

Fix: count a parent's parked streams under the registry lock and refuse new
ones past a limit (a builder setting), or drop a parked stream that nobody
claims before a deadline.

## Consider

### 6. The negotiation write has no timeout

`negotiation_timeout` covers only `read_negotiation`. A peer with a zero
receive window can stall `write_negotiation` (`raw.rs:612`,
`connection.rs:129`). `handle` still exits on shutdown, but `handshake_raw` has
no way to cancel. Put the read and the write under the same timeout.

### 7. Public items missing docs

`Server::builder` (`mod.rs:153`), `ServerBuilder::new` (`builder.rs:359`), and
the public fields `Request::verb` and `Request::msg_id`.

### 8. Clippy pedantic leftovers in `src/rpc/server/`

- `builder.rs:248,250`: replace `Default::default()` for `Mutex` and
  `AtomicU64` with the type name (`clippy::default_trait_access`).
- `connection.rs:231`: replace `cost as u32` with
  `u32::try_from(cost).expect(..)`, which states the invariant the comment
  describes in a form the compiler checks.
- `connection.rs:329`: `exception` could take `&RemoteException`
  (`clippy::needless_pass_by_value`). Optional.

Separately, consider adding a `[lints]` table to `Cargo.toml`. For example,
`arithmetic_side_effects` would have caught the `msg_id` overflow, and `missing_docs`
item 7.
