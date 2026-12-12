# Handlers can't be unit-tested without a socket

TL;DR: `Request` is `#[non_exhaustive]` with a private `conn`, so code
outside the crate can't build one, and testing a handler means starting a
`Server` and a `Client`. Decide whether to offer a test constructor.

Options:

- A `#[doc(hidden)]` or feature-gated `Request::for_test(verb, payload)`
  with a dummy connection (no peer, no streams; `take_stream` always fails).
- Leave it: handlers built with `verb()` are plain closures over typed
  arguments, testable without a `Request` already.
