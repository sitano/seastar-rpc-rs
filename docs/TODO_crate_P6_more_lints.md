# Turn on the noisier lints

TL;DR: `Cargo.toml` has a `[lints]` table with `missing_docs`,
`clippy::default_trait_access` and `clippy::needless_pass_by_value`. The
lints below were left off because they report too much to fix in one pass.
Turn each one on after its warnings are fixed or allowed with a reason.

Counts are from `cargo clippy --all-targets --all-features -- -W <lint>`
at the time the table was added.

- `clippy::cast_possible_truncation`, 16 warnings. Start with this one,
  because two of them are real: `RemoteException::encode`
  (`src/rpc/codec/exception.rs`) and `Features::encode`
  (`src/rpc/codec/negotiation.rs`) write `len() as u32` for data the
  caller supplies. Over 4 GiB, that length silently wraps and the frame
  is corrupt. Fixing that needs a length check, which may mean returning
  a `Result`. The casts in `compress.rs` are bounded by `CHUNK`, and the
  rest are in tests, benches and examples.
- `clippy::arithmetic_side_effects`, 104 warnings: 47 in `src`, most of
  them in codec offset math. It would have caught the `msg_id` overflow.
  Consider allowing it per module in tests, benches and examples, and
  turning it on only for `src`.
- The rest of `clippy::pedantic`, about 70 warnings, mostly
  `semicolon_if_nothing_returned`, `missing_errors_doc`, and the other
  `cast_*` lints. Pick individual lints instead of the whole group.
