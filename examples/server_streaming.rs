//! Server streams: a verb takes an `rpc::source<int>` and returns an
//! `rpc::sink<int>` on the same stream, writing back every int doubled.
//! A client in the same process opens the stream and drives it.
//!
//! Self-contained: the server listens on a free local port, no C++ needed.
//!
//! ```text
//! cargo run --example server_streaming [-- count]
//! ```

use std::time::Duration;

use seastar_rpc::rpc::{
    Client, Error, Server, StreamConnection, StreamId, TcpStreamConnection, Verb, to_payload,
};

// jemalloc for steadier numbers under many threads than the system allocator.
#[cfg(not(any(dhat_heap, target_env = "msvc")))]
#[global_allocator]
static JEMALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// `rpc::sink<int> (rpc::source<int>)`: writes back every int doubled.
const DOUBLE: Verb = 1;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let count: i32 = std::env::args().nth(1).map_or(Ok(1_000), |s| s.parse())?;

    let server = Server::builder()
        .handler(DOUBLE, |req| async move {
            // The call carries the id of a stream connection the client
            // opened beforehand; claim it before replying.
            let id: StreamId = req.decode()?;
            let stream = req.take_stream(id).await?;

            // The stream outlives the call, so serve it on its own task.
            tokio::spawn(double(stream));

            // Returning the id hands the client our sink on the same stream.
            Ok(to_payload(&id))
        })
        .bind("127.0.0.1:0")
        .await?;

    let addr = server.local_addr();
    println!("server listening on {addr}");

    let client = Client::builder()
        .default_timeout(Duration::from_secs(5))
        .connect(addr)
        .await?;

    // `open_stream` dials a second connection tied to this client.
    let StreamConnection {
        mut sink,
        mut source,
        id,
        ..
    } = client.open_stream().await?;

    let back: StreamId = client.call(DOUBLE, id).await?;
    assert_eq!(back, id);

    let send = async {
        for i in 0..count {
            sink.feed_item(&i).await?;
        }
        sink.close().await
    };

    let receive = async {
        let mut n = 0;
        while let Some(x) = source.recv_item::<i32>().await? {
            assert_eq!(x, n * 2);
            n += 1;
        }
        Ok::<_, Error>(n)
    };

    // Both directions at once: the server stops reading when its replies
    // fill a buffer nobody drains.
    let ((), n) = tokio::try_join!(send, receive)?;
    assert_eq!(n, count, "stream ended early");
    println!("{n} items came back doubled");

    drop(client);
    server.shutdown().await;

    Ok(())
}

/// Read ints until the client's end-of-stream, write each one doubled, then
/// close our direction.
async fn double(stream: TcpStreamConnection) {
    let StreamConnection {
        mut sink,
        mut source,
        ..
    } = stream;

    let result = async {
        while let Some(x) = source.recv_item::<i32>().await? {
            // `feed_item` buffers; `close` flushes what is left and sends EOS.
            sink.feed_item(&(x * 2)).await?;
        }
        sink.close().await
    }
    .await;

    if let Err(e) = result {
        println!("stream failed: {e}");
    }
}
