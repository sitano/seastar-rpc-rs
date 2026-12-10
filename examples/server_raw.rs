//! Raw server: answer a client's negotiation over any transport with
//! `ServerBuilder::handshake_raw`, then read request frames and write
//! response frames by hand. No handler table, no tasks per call: this loop
//! decides what to answer and when.
//!
//! The transport here is an in-memory pipe (`tokio::io::duplex`); a TLS
//! stream or a Unix socket works the same way.
//!
//! ```text
//! cargo run --example server_raw
//! ```

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use seastar_rpc::rpc::raw::{RequestFrame, ResponseFrame};
use seastar_rpc::rpc::server::RawServerConnection;
use seastar_rpc::rpc::{Client, Error, RemoteException, Server, Verb, from_payload, to_payload};

// jemalloc for steadier numbers under many threads than the system allocator.
#[cfg(not(any(dhat_heap, target_env = "msvc")))]
#[global_allocator]
static JEMALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// `int (int, int)`: returns `a + b`.
const ADD: Verb = 1;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);

    let server = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);

        // Only the builder's feature settings, frame size limit and
        // negotiation timeout apply to a raw connection.
        let builder = Server::builder().negotiation_timeout(Duration::from_secs(5));

        let RawServerConnection {
            mut requests,
            mut replies,
            features,
            ..
        } = builder.handshake_raw(read, write).await?;
        println!("server negotiated {features:?}");

        // Ends on clean EOF, when the client goes away.
        while let Some(request) = requests.next().await {
            // `send` writes and flushes one frame; `feed` plus a later
            // `flush` would batch a burst of replies into one write.
            replies.send(answer(request?)).await?;
        }

        Ok::<_, Error>(())
    });

    let (read, write) = tokio::io::split(client_io);
    let client = Client::builder()
        .default_timeout(Duration::from_secs(5))
        .handshake(read, write)
        .await?;

    let sum: i32 = client.call(ADD, (2i32, 3i32)).await?;
    assert_eq!(sum, 5);
    println!("add(2, 3) = {sum}");

    let err = client.call::<_, ()>(7, ()).await.unwrap_err();
    assert!(matches!(err, Error::UnknownVerb(7)));
    println!("verb 7: {err}");

    // Closing the client ends the server's request stream.
    drop(client);
    server.await??;

    Ok(())
}

/// One reply per request. An exception reply negates the `msg_id` and
/// carries the encoded exception.
fn answer(request: RequestFrame) -> ResponseFrame {
    let result = match request.verb {
        ADD => from_payload::<(i32, i32)>(request.payload)
            .map(|(a, b)| to_payload(&(a + b)))
            .map_err(RemoteException::from),
        verb => Err(RemoteException::UnknownVerb(verb)),
    };

    match result {
        Ok(payload) => ResponseFrame {
            msg_id: request.msg_id,
            // Ignored unless `HANDLER_DURATION` was negotiated.
            handler_duration: None,
            payload,
        },
        Err(e) => ResponseFrame {
            msg_id: -request.msg_id,
            handler_duration: None,
            payload: e.encode(),
        },
    }
}
