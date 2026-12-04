// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

use serial_test::serial;
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(unix)]
use tokio::net::UnixStream;

fn lite_server_bin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("debug")
        .join("lite-server-core")
}

fn ensure_model_repo(dir: &TestDir) -> std::path::PathBuf {
    let path = dir.path().join("model_repo");
    std::fs::create_dir(&path).expect("create per-test model repository");
    path
}

/// Per-test unique temporary directory. The name carries the pid (unique
/// across concurrently running test binaries) plus a per-process sequence
/// (unique across tests in this binary), so no two tests ever share a socket
/// or config path. Drop removes the directory on success and on panic
/// (unwinding), so failed runs do not accumulate stale sockets.
struct TestDir {
    path: std::path::PathBuf,
}

impl TestDir {
    fn new(label: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        // Short names: UDS sun_path is ~104 bytes and TMPDIR on macOS is
        // already long, so the prefix stays terse. Fail rather than reuse a
        // stale directory left by a killed test process with a recycled pid.
        let path = std::env::temp_dir().join(format!("lsf-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir(&path).expect("create per-test temp dir");
        Self { path }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[test]
fn test_dirs_are_unique_per_test() {
    let a = TestDir::new("uniq");
    let b = TestDir::new("uniq");
    assert_ne!(a.path(), b.path());
    assert!(a.path().is_dir());
    assert!(b.path().is_dir());
}

#[test]
fn test_dir_drop_removes_directory() {
    let path = {
        let dir = TestDir::new("drop");
        std::fs::write(dir.path().join("probe"), b"x").unwrap();
        dir.path().to_path_buf()
    };
    assert!(!path.exists(), "Drop must remove the per-test directory");
}

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn test_unix_socket_server() {
    let bin = lite_server_bin();
    let dir = TestDir::new("uds");
    let socket_path = dir.path().join("s.sock");

    let repo = ensure_model_repo(&dir);
    let mut child = Command::new(&bin)
        .arg("serve")
        .arg("--host")
        .arg(format!("unix:{}", socket_path.display()))
        .arg("--model-repo")
        .arg(&repo)
        .arg("--no-metrics")
        .arg("--no-grpc")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("Failed to start server");

    // Wait for socket (endpoint worker startup can take ~4s)
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !socket_path.exists() {
        if tokio::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("Server did not create socket within 20 seconds");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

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

    // Cleanup
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn test_keepalive_disabled_via_connection_close() {
    let bin = lite_server_bin();
    let dir = TestDir::new("ka");
    let socket_path = dir.path().join("s.sock");

    let repo = ensure_model_repo(&dir);
    let mut child = Command::new(&bin)
        .arg("serve")
        .arg("--host")
        .arg(format!("unix:{}", socket_path.display()))
        .arg("--keepalive-timeout")
        .arg("0")
        .arg("--model-repo")
        .arg(&repo)
        .arg("--no-metrics")
        .arg("--no-grpc")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("Failed to start server");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !socket_path.exists() {
        if tokio::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("Server did not create socket within 20 seconds");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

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

    // Cleanup
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn test_graceful_shutdown_respects_timeout() {
    let bin = lite_server_bin();
    let dir = TestDir::new("graceful");
    let socket_path = dir.path().join("s.sock");

    let repo = ensure_model_repo(&dir);
    // graceful_timeout=1s + the default shutdown_stream_grace_ms=2000 is a
    // rejected combination (the negotiated close cannot fit a 1s drain
    // window) — declare the test's intent explicitly: no negotiated close,
    // just the backstop.
    let config_path = dir.path().join("server.yaml");
    std::fs::write(
        &config_path,
        format!(
            "server:\n  host: unix:{}\n  graceful_timeout: 1.0\n  shutdown_stream_grace_ms: 0\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\n",
            socket_path.display(),
            repo.display()
        ),
    )
    .expect("write config");
    let mut child = Command::new(&bin)
        .arg("serve")
        .arg("--config")
        .arg(&config_path)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("Failed to start server");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !socket_path.exists() {
        if tokio::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("Server did not create socket within 20 seconds");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Send SIGTERM
    let pid = child.id() as i32;
    unsafe { libc::kill(pid, libc::SIGTERM) };

    // Server should exit within 3 seconds (1s graceful + overhead)
    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        let _ = child.wait();
    })
    .await;
    let elapsed = start.elapsed();

    assert!(result.is_ok(), "Server did not exit within 5 seconds");
    assert!(
        elapsed < Duration::from_secs(3),
        "Server took too long to exit: {:?}",
        elapsed
    );
}
