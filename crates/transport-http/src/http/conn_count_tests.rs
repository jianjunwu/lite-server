// ===== Plaintext WebSocket upgrade connection accounting =====

async fn wait_until(mut condition: impl FnMut() -> bool, budget: std::time::Duration) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    while tokio::time::Instant::now() < deadline {
        if condition() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    condition()
}

/// An upgraded WebSocket session must hold its plaintext connection slot for
/// the session's lifetime. hyper completes the HTTP connection future at the
/// 101 response and hands the IO to the `on_upgrade` task, so a counter tied
/// to the connection task released the slot early — `max_connections` could be
/// bypassed and `liteserver_http_connections{transport="tcp"}` dropped to zero
/// while the session was still alive.
#[tokio::test]
async fn ws_upgrade_holds_plaintext_connection_slot_for_session_lifetime() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn ws_handler(ws: axum::extract::ws::WebSocketUpgrade) -> axum::response::Response {
        ws.on_upgrade(|mut socket| async move { while socket.recv().await.is_some() {} })
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().route("/ws", axum::routing::get(ws_handler));
    let open_connections = Arc::new(AtomicUsize::new(0));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let config = crate::config::ServerConfig {
        max_connections: 1,
        ..crate::config::ServerConfig::default()
    };
    let server = tokio::spawn(serve_tcp(
        listener,
        app,
        config,
        shutdown_rx,
        None,
        Some(open_connections.clone()),
    ));

    let url = format!("ws://{}/ws", addr);
    let (ws, _) = tokio_tungstenite::connect_async(url.as_str())
        .await
        .expect("the first WebSocket upgrade must succeed");

    assert!(
        wait_until(
            || open_connections.load(Ordering::Acquire) == 1,
            std::time::Duration::from_secs(2),
        )
        .await,
        "the upgraded session must count as one open connection"
    );
    // Give the HTTP connection task time to finish after the 101 response;
    // the regression released the slot exactly here.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(
        open_connections.load(Ordering::Acquire),
        1,
        "an upgraded WebSocket session must keep its connection slot"
    );

    // With the only slot still held, a second connection is refused at accept.
    let second = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tokio_tungstenite::connect_async(url.as_str()),
    )
    .await
    .expect("the refusal must not hang");
    assert!(
        second.is_err(),
        "a second connection must be refused while the WebSocket holds the only slot"
    );

    drop(ws);
    assert!(
        wait_until(
            || open_connections.load(Ordering::Acquire) == 0,
            std::time::Duration::from_secs(2),
        )
        .await,
        "closing the WebSocket must release the connection slot"
    );

    let _ = shutdown_tx.send(());
    server.await.unwrap().unwrap();
}

/// UDS parity: a WebSocket upgrade over the unix socket must keep the
/// `transport="uds"` gauge alive for the session, not just for the HTTP
/// connection task. Driven through a real 101 handshake on a unix socket.
#[cfg(unix)]
#[tokio::test]
async fn ws_upgrade_holds_uds_connection_slot_for_session_lifetime() {
    use std::os::unix::net::UnixListener as StdUnixListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn ws_handler(ws: axum::extract::ws::WebSocketUpgrade) -> axum::response::Response {
        ws.on_upgrade(|mut socket| async move { while socket.recv().await.is_some() {} })
    }

    let short = &uuid::Uuid::new_v4().simple().to_string()[..8];
    let sock = std::env::temp_dir().join(format!("lu-{}-{}.sock", std::process::id(), short));
    // Bind eagerly so the server construction cannot race the client.
    let std_listener = StdUnixListener::bind(&sock).expect("bind unix socket");
    std_listener.set_nonblocking(true).expect("set nonblocking");
    let listener = tokio::net::UnixListener::from_std(std_listener).expect("tokio listener");
    let app = axum::Router::new().route("/ws", axum::routing::get(ws_handler));
    let open_connections = Arc::new(AtomicUsize::new(0));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve_unix(
        listener,
        app,
        crate::config::ServerConfig::default(),
        shutdown_rx,
        Some(open_connections.clone()),
    ));

    let stream = tokio::net::UnixStream::connect(&sock)
        .await
        .expect("connect unix socket");
    let (ws, _) = tokio_tungstenite::client_async("ws://localhost/ws", stream)
        .await
        .expect("the unix-socket WebSocket upgrade must succeed");

    assert!(
        wait_until(
            || open_connections.load(Ordering::Acquire) == 1,
            std::time::Duration::from_secs(2),
        )
        .await,
        "the upgraded UDS session must count as one open connection"
    );
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(
        open_connections.load(Ordering::Acquire),
        1,
        "an upgraded UDS WebSocket must keep its connection gauge"
    );

    drop(ws);
    assert!(
        wait_until(
            || open_connections.load(Ordering::Acquire) == 0,
            std::time::Duration::from_secs(2),
        )
        .await,
        "closing the UDS WebSocket must release the connection gauge"
    );

    let _ = shutdown_tx.send(());
    server.await.unwrap().unwrap();
    let _ = std::fs::remove_file(&sock);
}
