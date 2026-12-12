# `ServerBuilder` is not `Clone`

TL;DR: `serve(self)` consumes the builder, so serving two listeners (IPv4 and
IPv6, two ports) means building the handler table twice. Every field is
cheap to clone (handlers are `Arc`s): add `#[derive(Clone)]` (C-COMMON-TRAITS,
Rust API Guidelines).

`Handler` is already `Clone`; the rest are plain values and a
`Vec<Compression>`.
