// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

mod common;

use common::server_harness::{ServerConfig, TestDir};
use std::path::PathBuf;
use std::time::Duration;
#[cfg(unix)]
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(unix)]
use tokio::net::UnixStream;

fn ensure_model_repo(dir: &TestDir) -> PathBuf {
    let path = dir.join("model_repo");
    std::fs::create_dir(&path).expect("create per-test model repository");
    path
}

#[test]
fn test_dirs_are_unique_per_test() {
    let a = TestDir::with_label("uniq");
    let b = TestDir::with_label("uniq");
    assert_ne!(a.path(), b.path());
    assert!(a.path().is_dir());
    assert!(b.path().is_dir());
}

#[test]
fn test_dir_drop_removes_directory() {
    let path = {
        let dir = TestDir::with_label("drop");
        std::fs::write(dir.path().join("probe"), b"x").unwrap();
        dir.path().to_path_buf()
    };
    assert!(!path.exists(), "Drop must remove the per-test directory");
}

#[cfg(unix)]
#[tokio::test]
async fn test_unix_socket_server() {
    let dir = TestDir::with_label("uds");
    let socket_path = dir.join("s.sock");

    let repo = ensure_model_repo(&dir);
    // Held for its Drop guard, which stops the core before removing `dir`.
    let _server = ServerConfig::new(&repo)
        .uds_http(&socket_path)
        .start_in(dir)
        .await;

    // Send HTTP request via UDS
    let mut stream = UnixStream::connect(&socket_path).await.unwrap();
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();

    let mut buf = vec![0u8; 1024];
    let n = stream.read(&mut buf).await.unwrap();
    let response = String::from_utf8_lossy(&buf[..n]).to_lowercase();

    assert!(
        response.contains("200 ok"),
        "Expected 200 OK, got: {}",
        response
    );
    assert!(
        response.contains("ok"),
        "Expected 'ok' body, got: {}",
        response
    );
}

#[cfg(unix)]
#[tokio::test]
async fn test_keepalive_disabled_via_connection_close() {
    let dir = TestDir::with_label("ka");
    let socket_path = dir.join("s.sock");

    let repo = ensure_model_repo(&dir);
    // Held for its Drop guard, which stops the core before removing `dir`.
    let _server = ServerConfig::new(&repo)
        .uds_http(&socket_path)
        .extra_server_yaml("  keepalive_timeout: 0")
        .start_in(dir)
        .await;

    // Send HTTP/1.1 request (which defaults to keep-alive)
    let mut stream = UnixStream::connect(&socket_path).await.unwrap();
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();

    let mut buf = vec![0u8; 1024];
    let n = stream.read(&mut buf).await.unwrap();
    let response = String::from_utf8_lossy(&buf[..n]).to_lowercase();

    assert!(
        response.contains("connection: close"),
        "Expected 'connection: close' header when keep-alive is disabled, got: {}",
        response
    );
    assert!(
        response.contains("200 ok"),
        "Expected 200 OK, got: {}",
        response
    );
}

#[cfg(unix)]
#[tokio::test]
async fn test_graceful_shutdown_respects_timeout() {
    let dir = TestDir::with_label("graceful");
    let socket_path = dir.join("s.sock");

    let repo = ensure_model_repo(&dir);
    // graceful_timeout=1s + the default shutdown_stream_grace_ms=2000 is a
    // rejected combination (the negotiated close cannot fit a 1s drain
    // window) — declare the test's intent explicitly: no negotiated close,
    // just the backstop.
    let mut server = ServerConfig::new(&repo)
        .uds_http(&socket_path)
        .extra_server_yaml("  graceful_timeout: 1.0\n  shutdown_stream_grace_ms: 0")
        .start_in(dir)
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Send SIGTERM
    unsafe { libc::kill(server.pid() as i32, libc::SIGTERM) };

    // Server should exit within 3 seconds (1s graceful + overhead)
    let start = std::time::Instant::now();
    let status = server
        .guard_mut()
        .wait_for_exit(Duration::from_secs(5))
        .await;
    let elapsed = start.elapsed();

    assert!(status.is_some(), "Server did not exit within 5 seconds");
    assert!(
        elapsed < Duration::from_secs(3),
        "Server took too long to exit: {:?}",
        elapsed
    );
}
