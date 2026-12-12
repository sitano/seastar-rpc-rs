//! Seastar RPC protocol: codecs, raw connections, a multiplexed client and
//! a server.
//!
//! Layers, bottom up:
//!
//! - [`codec`]: negotiation, frames, exceptions and payload serialization.
//!   Role-agnostic: each codec both encodes and decodes.
//! - [`raw`]: a negotiated connection as a `Sink` of requests and a `Stream`
//!   of every response, with caller-chosen `msg_id`s and no bookkeeping.
//! - [`stream`]: `rpc::sink` / `rpc::source` streams, each on its own
//!   connection opened from a parent [`Client`].
//! - [`Client`]: multiplexes concurrent calls over one connection and
//!   matches replies to callers. Calls name a [`Verb`] id and pick their
//!   request/reply types, or pass raw payloads.
//! - [`Server`]: accepts connections and runs a handler per verb, each call
//!   on its own task, and hands stream connections to the calls naming them.

pub mod client;
pub mod codec;
pub mod error;
pub mod raw;
pub mod server;
pub mod stream;
mod verb;
mod write_timeout;

pub use client::{
    BATCH_LEAKED_PANIC, Batch, CallOptions, Client, ClientBuilder, ManyReplies, NO_WAIT, Replies,
    with_timeout,
};
pub use codec::compress::Compression;
pub use codec::exception::RemoteException;
pub use codec::serialize::{Decode, Encode, from_payload, to_payload};
pub use error::{DecodeError, Error, RemoteMessage, Result};
pub use server::{Reply, Request, Server, ServerBuilder, TcpStreamConnection};
pub use stream::{ConnectionId, StreamConnection, StreamId, StreamSink, StreamSource};
pub use verb::Verb;
