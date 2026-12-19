//! Server calls: register typed verbs, raw handlers, a no-wait verb and an
//! exception, then call each one from a client in the same process.
//!
//! Self-contained: the server listens on a free local port, no C++ needed.
//!
//! ```text
//! cargo run --example server_calls
//! ```

use std::convert::Infallible;
use std::time::Duration;

use seastar_rpc::rpc::{
    CallOptions, Client, Compression, Error, RemoteException, Server, Verb, to_payload,
};
use tokio::sync::mpsc;

// jemalloc for steadier numbers under many threads than the system allocator.
#[cfg(not(any(dhat_heap, target_env = "msvc")))]
#[global_allocator]
static JEMALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// `int (int, int)`: typed verb, returns `a + b`.
const ADD: Verb = 1;
/// `sstring (sstring)`: raw handler, echoes the string and logs the caller.
const ECHO: Verb = 2;
/// `int (int)`: typed verb that fails on negative input.
const SQRT: Verb = 3;
/// `void (sstring)`, `no_wait`: the client gets no reply at all.
const LOG: Verb = 4;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The no-wait handler reports here, so main can wait for it.
    let (logged_tx, mut logged_rx) = mpsc::unbounded_channel::<String>();

    let server = Server::builder()
        .accept_compression([Compression::Lz4])
        // A client that connects and never negotiates is dropped after this.
        .negotiation_timeout(Duration::from_secs(5))
        // `verb` decodes the arguments and encodes the return value; the
        // error type converts into the `RemoteException` the caller gets.
        .verb(ADD, |(a, b): (i32, i32)| async move {
            Ok::<_, Infallible>(a + b)
        })
        // `handler` sees the whole request: payload, peer, features, deadline.
        .handler(ECHO, |req| async move {
            let s: String = req.decode()?;
            let compress = req.features().compress.clone();
            println!(
                "echo from {} (connection {:?}, compress {compress:?}, deadline {:?})",
                req.peer_addr(),
                req.connection_id(),
                req.deadline,
            );
            Ok(to_payload(&s))
        })
        // An `Err` goes back to the caller as the exception it names.
        .verb(SQRT, |x: i32| async move {
            if x < 0 {
                let msg = format!("sqrt of negative {x}");
                return Err(RemoteException::User(msg.into()));
            }
            Ok(f64::from(x).sqrt() as i32)
        })
        .no_wait_handler(LOG, move |req| {
            let logged = logged_tx.clone();
            async move {
                if let Ok(line) = req.decode::<String>() {
                    let _ = logged.send(line);
                }
            }
        })
        // Port 0: the OS picks a free one, read back with `local_addr`.
        .bind("127.0.0.1:0")
        .await?;

    let addr = server.local_addr();
    println!("server listening on {addr}");

    let client = Client::builder()
        .offer_compression([Compression::Lz4])
        .default_timeout(Duration::from_secs(5))
        .connect(addr)
        .await?;
    println!("client negotiated {:?}", client.features());

    let sum: i32 = client.call(ADD, (2i32, 3i32)).await?;
    assert_eq!(sum, 5);
    println!("add(2, 3) = {sum}");

    let echo: String = client.call(ECHO, "hello").await?;
    assert_eq!(echo, "hello");

    let root: i32 = client.call(SQRT, 16i32).await?;
    assert_eq!(root, 4);

    // A handler error arrives as `Error::Remote` with its message.
    match client.call::<_, i32>(SQRT, -1i32).await {
        Err(Error::Remote(e)) => println!("sqrt(-1) failed remotely: {e}"),
        other => panic!("expected a remote exception, got {other:?}"),
    }

    // So does a verb the server never registered.
    let err = client.call::<_, ()>(99, ()).await.unwrap_err();
    println!("verb 99: {err}");

    // A no-wait call completes once sent; the handler runs later.
    client
        .call_with::<_, ()>(LOG, "fire and forget", CallOptions::default().no_wait())
        .await?;
    println!("no-wait handler got {:?}", logged_rx.recv().await);

    // In-flight calls reply before `shutdown` returns.
    drop(client);
    server.shutdown().await;

    Ok(())
}
