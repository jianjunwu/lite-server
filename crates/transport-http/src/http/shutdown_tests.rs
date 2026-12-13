//! Graceful-shutdown regressions for the custom TCP/UDS accept loops.

use super::*;

// ===== graceful shutdown of idle keep-alive connections =====

/// Read one HTTP/1 response (headers + Content-Length body) off the wire.
async fn read_http_response<R: tokio::io::AsyncRead + Unpin>(stream: &mut R) -> String {
    fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        haystack
            .windows(needle.len())
            .position(|window| window == needle)
    }
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let n = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::io::AsyncReadExt::read(stream, &mut chunk),
        )
        .await
        .expect("response read timed out")
        .expect("response read failed");
        assert!(n > 0, "connection closed before a full response");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(head_end) = find_subslice(&buf, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
            let length = head.lines().find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|value| value.trim().parse::<usize>().ok())
            });
            if let Some(length) = length {
                if buf.len() >= head_end + 4 + length {
                    return String::from_utf8_lossy(&buf).into_owned();
                }
            }
        }
    }
}

async fn start_tcp_server(
    keepalive_timeout: f32,
    app: axum::Router,
) -> (
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), AppError>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = crate::config::ServerConfig {
        keepalive_timeout,
        ..crate::config::ServerConfig::default()
    };
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(serve_tcp(listener, app, config, shutdown_rx, None, None));
    (addr, shutdown_tx, handle)
}

/// An idle HTTP/1 keep-alive connection must be closed by the shutdown
/// notification instead of holding the drain until `keepalive_timeout` (or the
/// outer graceful backstop). Covers both connection builders: the auto builder
/// (ka > 0) and the h1-only builder (ka <= 0).
#[tokio::test]
async fn idle_h1_keepalive_does_not_block_shutdown() {
    use tokio::io::AsyncWriteExt;
    for keepalive_timeout in [60.0_f32, 0.0] {
        let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let (addr, shutdown_tx, server) = start_tcp_server(keepalive_timeout, app).await;
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        assert!(
            read_http_response(&mut stream).await.contains("200 OK"),
            "keep-alive connection must be served before going idle"
        );

        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), server)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "serve_tcp waited for an idle keep-alive connection with \
                     keepalive_timeout={keepalive_timeout}; graceful shutdown must close it"
                )
            })
            .expect("server task must not panic")
            .expect("server must shut down cleanly");
    }
}

/// An idle h2c connection must also be closed by the shutdown notification:
/// hyper's h2 has no idle reaper, so without a per-connection graceful signal
/// the drain waits forever (until the outer backstop). The graceful GOAWAY is
/// a two-round-trip exchange (the server PINGs before its final GOAWAY), so
/// this test acts as a minimal well-behaved h2 peer: it ACKs SETTINGS and PING
/// frames and then observes the server close.
#[tokio::test]
async fn idle_h2c_does_not_block_shutdown() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_h2_frame<R: tokio::io::AsyncRead + Unpin>(
        stream: &mut R,
    ) -> std::io::Result<(u8, u8, Vec<u8>)> {
        let mut header = [0u8; 9];
        stream.read_exact(&mut header).await?;
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        let mut payload = vec![0u8; length];
        stream.read_exact(&mut payload).await?;
        Ok((header[3], header[4], payload))
    }

    let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
    let (addr, shutdown_tx, server) = start_tcp_server(60.0, app).await;
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    // HTTP/2 connection preface with an empty SETTINGS frame (prior knowledge).
    stream
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .await
        .unwrap();
    stream
        .write_all(&[0, 0, 0, 0x04, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    // The server's SETTINGS frame proves the connection was accepted as h2.
    let frame = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        read_h2_frame(&mut stream),
    )
    .await
    .expect("h2 server must send its SETTINGS frame")
    .expect("read h2 SETTINGS frame");
    assert_eq!(frame.0, 0x04, "expected an h2 SETTINGS frame");
    // ACK the server SETTINGS so the handshake is complete.
    stream
        .write_all(&[0, 0, 0, 0x04, 0x01, 0, 0, 0, 0])
        .await
        .unwrap();

    shutdown_tx.send(()).unwrap();

    // Service the server's shutdown PING until the connection closes.
    let mut peer = stream;
    let acker = tokio::spawn(async move {
        loop {
            match read_h2_frame(&mut peer).await {
                Ok((0x06, flags, payload)) if flags & 0x01 == 0 => {
                    let mut ack = vec![0, 0, 0, 0x06, 0x01, 0, 0, 0, 0];
                    ack.extend_from_slice(&payload);
                    if AsyncWriteExt::write_all(&mut peer, &ack).await.is_err() {
                        return;
                    }
                }
                Ok(_) => {}
                Err(_) => return,
            }
        }
    });

    tokio::time::timeout(std::time::Duration::from_secs(1), server)
        .await
        .expect("an idle h2c connection must not delay graceful shutdown")
        .expect("server task must not panic")
        .expect("server must shut down cleanly");
    acker.abort();
}

/// In-flight requests must still be allowed to finish: graceful shutdown
/// disables keep-alive but does not cut an active exchange.
#[tokio::test]
async fn in_flight_request_completes_during_shutdown() {
    use tokio::io::AsyncWriteExt;
    async fn slow() -> &'static str {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        "slow-done"
    }
    let app = axum::Router::new().route("/slow", axum::routing::get(slow));
    let (addr, shutdown_tx, server) = start_tcp_server(60.0, app).await;
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    // Let the request reach the handler before shutdown starts.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    shutdown_tx.send(()).unwrap();

    let response = read_http_response(&mut stream).await;
    assert!(response.contains("200 OK"), "response: {response}");
    assert!(
        response.contains("slow-done"),
        "in-flight response body must complete during shutdown: {response}"
    );
    tokio::time::timeout(std::time::Duration::from_secs(2), server)
        .await
        .expect("server must finish draining after the in-flight request completes")
        .expect("server task must not panic")
        .expect("server must shut down cleanly");
}

/// The UDS accept loop uses the same per-connection notification: an idle
/// keep-alive connection must not hold the drain.
#[cfg(unix)]
#[tokio::test]
async fn idle_uds_keepalive_does_not_block_shutdown() {
    use tokio::io::AsyncWriteExt;
    let dir = std::env::temp_dir().join(format!(
        "lite-http-shutdown-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("http.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
    let config = crate::config::ServerConfig {
        keepalive_timeout: 60.0,
        ..crate::config::ServerConfig::default()
    };
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve_unix(listener, app, config, shutdown_rx, None));

    let mut stream = tokio::net::UnixStream::connect(&path).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    assert!(
        read_http_response(&mut stream).await.contains("200 OK"),
        "keep-alive UDS connection must be served before going idle"
    );

    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), server)
        .await
        .expect("an idle UDS keep-alive connection must not delay graceful shutdown")
        .expect("server task must not panic")
        .expect("server must shut down cleanly");
    let _ = std::fs::remove_dir_all(&dir);
}
