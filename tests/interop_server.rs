//! Interop of the crate's server against the C++ reference client in
//! `examples/seastar`: the Rust server with the C++ verb table
//! (`examples/server.rs`) runs in-process and `rpc_client` makes one call per
//! process against it.
//!
//! Opt-in: build the C++ client (`make seastar`, see
//! `examples/seastar/HACKING.md`), then run
//!
//! ```text
//! cargo test --test interop_server -- --ignored
//! ```
//!
//! `SEASTAR_RPC_CLIENT` picks the client binary, by default
//! `examples/seastar/build/debug/rpc_client`. Leak checks in the debug client
//! are off unless `ASAN_OPTIONS` is set, e.g. `ASAN_OPTIONS= cargo test ...`.
//!
//! Verb 14 is not covered: its payload must exceed 10 MB, more than one
//! command-line argument can carry.

use std::process::Stdio;
use std::time::Duration;

use futures_util::future::join_all;
use tokio::process::Command;

#[path = "../examples/server.rs"]
#[allow(dead_code)] // the example's `main`
mod reference;

/// `(rpc_client arguments, its whole expected stdout)`. The client prints
/// the result of verbs that return one, `call failed: <what>` on a remote
/// exception, and nothing for a void verb that succeeds.
const CASES: &[(&[&str], &str)] = &[
    (&["1", "5"], ""),
    (&["2", "3", "4"], "verb 2 -> 7"),
    (&["3", "1.0"], "verb 3 -> 0.841471"),
    (&["4"], "call failed: exception!"),
    (&["5"], ""),
    (&["6", "42"], ""),
    (&["7", "10", "3"], "verb 7 -> 7"),
    (&["8"], ""),
    (&["9", "1", "2"], "verb 9 -> 2"),
    (&["9", "1", "2", "3"], "verb 9 -> 3"),
    (&["10"], "verb 10 -> 1, 2"),
    (&["11"], "verb 11 -> 1"),
    (&["12", "10", "payload"], ""),
    (&["13"], ""),
    (&["15", "hello"], "verb 15 -> hello"),
    (&["16", "3", "4"], "verb 16 -> 7"),
    (&["--compress", "true", "2", "3", "4"], "verb 2 -> 7"),
    (&["--compress", "true", "15", "hello"], "verb 15 -> hello"),
];

#[tokio::test]
#[ignore = "needs the C++ rpc_client (make seastar)"]
async fn cpp_client_against_rust_server() {
    let client = std::env::var("SEASTAR_RPC_CLIENT").unwrap_or_else(|_| {
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/seastar/build/debug/rpc_client"
        )
        .into()
    });
    let server = reference::reference_server()
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let addr = server.local_addr().to_string();

    // Each case is its own process, so they run concurrently and the slow
    // verbs (7 and 8) do not add up.
    let runs = CASES.iter().map(|&(args, expected)| {
        let client = &client;
        let mut cmd = Command::new(client);
        cmd.args(["--smp", "1", "--server", &addr])
            .args(args)
            .stdin(Stdio::null())
            .kill_on_drop(true);

        // The debug build's LeakSanitizer dies where ptrace is blocked
        // (seccomp sandboxes, debuggers), and leaks in the C++ client are not
        // what we test. A caller's own ASAN_OPTIONS, even empty, wins.
        if std::env::var_os("ASAN_OPTIONS").is_none() {
            cmd.env("ASAN_OPTIONS", "detect_leaks=0");
        }

        async move {
            let out = tokio::time::timeout(Duration::from_secs(30), cmd.output())
                .await
                .unwrap_or_else(|_| panic!("rpc_client {args:?} hung"))
                .unwrap_or_else(|e| panic!("cannot run {client}: {e} (make seastar?)"));

            // The client exits 0 even when the call fails, so stdout is the verdict.
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(
                out.status.success() && stdout.trim() == expected,
                "rpc_client {args:?}: {}, expected {expected:?}\nstdout:\n{stdout}\nstderr:\n{}",
                out.status,
                String::from_utf8_lossy(&out.stderr),
            );
        }
    });
    join_all(runs).await;

    server.shutdown().await;
}
