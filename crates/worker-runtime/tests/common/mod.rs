//! Shared helpers for the worker-runtime contract tests: cross-platform
//! fake-core endpoints, the echo-worker binary path, and unique temp paths.

#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/// A bound fake-core PAIR socket plus the endpoint a worker connects to.
pub struct BoundPair {
    /// Concrete endpoint string: an ipc path on Unix, an OS-assigned
    /// localhost TCP endpoint elsewhere.
    pub endpoint: String,
    pub socket: zmq::Socket,
    /// Unix ipc socket file to remove after the test; `None` for TCP.
    pub ipc_path: Option<PathBuf>,
}

/// Bind the fake-core PAIR socket.
///
/// Unix keeps the ipc transport (a filesystem rendezvous with no port
/// space). libzmq has no ipc transport on Windows, so there the socket
/// binds a wildcard localhost TCP port and the concrete OS-assigned
/// endpoint is read back from ZMQ_LAST_ENDPOINT — no fixed ports and no
/// reserve-then-close race.
pub fn bind_pair(context: &zmq::Context, tag: &str) -> BoundPair {
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    #[cfg(unix)]
    {
        let path = temp_file(&format!("{tag}.sock"));
        let endpoint = format!("ipc://{}", path.display());
        socket.bind(&endpoint).expect("bind ipc endpoint");
        BoundPair {
            endpoint,
            socket,
            ipc_path: Some(path),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tag;
        socket
            .bind("tcp://127.0.0.1:*")
            .expect("bind wildcard tcp endpoint");
        let endpoint = socket
            .get_last_endpoint()
            .expect("read ZMQ_LAST_ENDPOINT")
            .expect("last endpoint is valid UTF-8");
        BoundPair {
            endpoint,
            socket,
            ipc_path: None,
        }
    }
}

/// Remove the ipc socket file on Unix; a no-op for TCP endpoints.
pub fn remove_ipc(ipc_path: Option<PathBuf>) {
    if let Some(path) = ipc_path {
        let _ = std::fs::remove_file(path);
    }
}

/// Path to the echo-worker binary built alongside the tests (`CARGO_BIN_EXE`
/// carries the platform executable suffix).
pub fn worker_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_echo-worker"))
}

/// Unique per-process temp path. Wall-clock nanos are too coarse on some
/// platforms (µs on macOS): tests starting in the same tick would share a
/// path, so a process-local counter disambiguates every call.
pub fn temp_file(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("lite-server-{tag}-{}-{seq}", std::process::id()))
}
