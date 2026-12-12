# Add a `[lints]` table to Cargo.toml

TL;DR: enforce a few extra lints crate-wide so the next review doesn't
have to catch them by hand.

The server review before merging `ivan/server` found issues that lints
would have flagged:

- `clippy::arithmetic_side_effects` would have caught the `msg_id` overflow.
- `missing_docs` would have caught undocumented public items
  (`Server::builder`, `Request::verb`, ...). The client still has some,
  such as `Client::builder` and `ClientBuilder::new`.
- `clippy::pedantic` caught `Default::default()` for named types, an
  unchecked `as u32` cast, and a needless pass by value.

Start with `missing_docs` and see how much each of the others reports
before turning it on; `arithmetic_side_effects` is noisy in codec code.
