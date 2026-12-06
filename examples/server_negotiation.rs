//! Negotiation outcome: a server that accepts no compression turns down a
//! client's `COMPRESS` offer without failing the handshake. The client reads
//! the features the server granted and decides whether to keep the connection.
//!
//! Self-contained: the server listens on a free local port, no C++ needed.
//!
//! ```text
//! cargo run --example server_negotiation
//! ```

use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::Duration;

use seastar_rpc::rpc::{Client, Compression, Server, Verb};

// jemalloc for steadier numbers under many threads than the system allocator.
#[cfg(not(any(dhat_heap, target_env = "msvc")))]
#[global_allocator]
static JEMALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// `int (int, int)`: returns `a + b`.
const ADD: Verb = 1;

/// Connects offering LZ4 and returns the client only if the server granted it.
async fn connect_requiring_lz4(
    addr: SocketAddr,
) -> Result<Option<Client>, seastar_rpc::rpc::Error> {
    let client = Client::builder()
        .offer_compression([Compression::Lz4])
        .default_timeout(Duration::from_secs(5))
        .connect(addr)
        .await?;

    // The server's reply is final; the handshake has already succeeded here.
    let granted = client.features().compress.clone();
    println!("server granted compress {granted:?}");

    if granted.as_deref() != Some(Compression::Lz4.name().as_bytes()) {
        // Nothing was sent on the connection yet, so dropping it is harmless.
        drop(client);
        return Ok(None);
    }

    Ok(Some(client))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // No `accept_compression`: the server accepts none (the default).
    let server = Server::builder()
        .verb(ADD, |(a, b): (i32, i32)| async move {
            Ok::<_, Infallible>(a + b)
        })
        .bind("127.0.0.1:0")
        .await?;

    let addr = server.local_addr();
    println!("server listening on {addr}, compression off");

    // A client that needs compression gives up on this server.
    let strict = connect_requiring_lz4(addr).await?;
    assert!(strict.is_none());
    println!("strict client: LZ4 not granted, connection dropped");

    // A client that only prefers compression keeps going uncompressed.
    let client = Client::builder()
        .offer_compression([Compression::Lz4])
        .default_timeout(Duration::from_secs(5))
        .connect(addr)
        .await?;
    assert!(client.features().compress.is_none());

    let sum: i32 = client.call(ADD, (2i32, 3i32)).await?;
    assert_eq!(sum, 5);
    println!("lenient client: add(2, 3) = {sum} without compression");

    drop(client);
    server.shutdown().await;

    Ok(())
}
