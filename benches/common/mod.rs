//! The servers every bench runs against, so results for the same workload
//! line up side by side: the Rust server with the C++ verb table
//! (`examples/server.rs`), always started in-process, and the C++ reference
//! server from `examples/seastar` at `SEASTAR_RPC_ADDR` (default
//! `127.0.0.1:10000`) when it is reachable.
//!
//! Benchmark ids read `<group>/<client>-client/<server>-server`, e.g.
//! `add/latency/rust-client/cpp-server`; filter with `cargo bench -- cpp-server`.

use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use seastar_rpc::rpc::Server;
use tokio::runtime::Runtime;

// Also brings the jemalloc global allocator of the examples.
#[path = "../../examples/server.rs"]
#[allow(dead_code)] // the example's `main`
mod reference;

pub struct Target {
    /// `rust` or `cpp`.
    pub name: &'static str,
    pub addr: String,
    /// The in-process Rust server and the runtime it runs on; `None` for the
    /// external C++ server.
    _server: Option<(Server, Runtime)>,
}

impl Target {
    /// The benchmark id of `client` (`rust` or `cpp`) against this server.
    pub fn id(&self, client: &str) -> String {
        format!("{client}-client/{}-server", self.name)
    }
}

pub fn targets() -> Vec<Target> {
    let mut targets = vec![rust_server()];

    let addr = std::env::var("SEASTAR_RPC_ADDR").unwrap_or_else(|_| "127.0.0.1:10000".into());
    match reachable(&addr) {
        Ok(()) => targets.push(Target {
            name: "cpp",
            addr,
            _server: None,
        }),
        Err(e) => eprintln!("skipping cpp-server: can't connect to C++ rpc_server at {addr}: {e}"),
    }

    targets
}

/// The Rust server on one worker thread of its own: one server core, like the
/// one Seastar shard that serves a connection, and off the client's thread.
fn rust_server() -> Target {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let server = rt
        .block_on(reference::reference_server().bind("127.0.0.1:0"))
        .unwrap();

    Target {
        name: "rust",
        addr: server.local_addr().to_string(),
        _server: Some((server, rt)),
    }
}

fn reachable(addr: &str) -> std::io::Result<()> {
    let addr = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| std::io::Error::other("no address"))?;
    TcpStream::connect_timeout(&addr, Duration::from_secs(1)).map(drop)
}
