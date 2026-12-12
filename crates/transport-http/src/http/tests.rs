use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::IntoResponse;
use tower::ServiceExt;

/// Minimal AppState for fallback tests (empty registry / no workers).
fn test_state() -> Arc<AppState> {
    test_state_with_config(Config::default())
}

/// Same as [`test_state`] with a caller-provided config.
fn test_state_with_config(config: Config) -> Arc<AppState> {
    use crate::callback::CallbackRunner;
    use crate::inference_queue::InferenceQueue;
    use crate::rate_limit::RateLimiter;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::path::PathBuf;
    let registry = Arc::new(ModelRegistry::new());
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(CallbackRunner::new());
    let worker_manager = Arc::new(WorkerManager::new(
        registry.clone(),
        PathBuf::new(),
        inference_queue.clone(),
        "info".to_string(),
        callback_runner.clone(),
    ));
    Arc::new(AppState::new(
        registry,
        worker_manager,
        inference_queue,
        config,
        PathBuf::new(),
        callback_runner,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Arc::new(RateLimiter::new(1024)),
    ))
}

/// Register a ready model with one declared custom route. No worker is
/// needed: the body is read (and rejected) before dispatch.
async fn test_state_with_custom_route(config: Config) -> Arc<AppState> {
    use crate::config::ModelConfig;
    use crate::registry::types::ModelType;
    use crate::worker::protocol::RouteDecl;
    let state = test_state_with_config(config);
    state
        .registry
        .register(
            "m",
            "1",
            ModelConfig::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.mark_ready("m", "1").unwrap();
    state.registry.activate_version("m", "1").unwrap();
    state
        .worker_manager
        .upsert_routes(
            "m",
            "1",
            vec![RouteDecl {
                route: "/custom/echo".to_string(),
                methods: vec!["POST".to_string()],
            }],
        )
        .await;
    state
}

#[tokio::test]
async fn test_draining_gate_rejects_with_retry_after() {
    let draining = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn_with_state(
            draining,
            draining_gate,
        ));

    let response = app
        .oneshot(Request::builder().uri("/test").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("1"),
        "a draining rejection is transient — the client must be told to retry"
    );
}

#[tokio::test]
async fn test_disable_keepalive_middleware_adds_connection_close() {
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn(disable_keepalive_middleware));

    let response = app
        .oneshot(Request::builder().uri("/test").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let connection = response.headers().get("connection");
    assert_eq!(
        connection,
        Some(&axum::http::HeaderValue::from_static("close"))
    );
}

// ===== Accept-error classification + injected-loop tests =====

#[cfg(unix)]
#[test]
fn f07_accept_error_classification() {
    use std::io::ErrorKind;
    // Transient: fd exhaustion / interrupted / aborted handshake.
    for raw in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
        assert!(
            is_transient_accept_error(&std::io::Error::from_raw_os_error(raw)),
            "raw {raw} must be transient"
        );
    }
    assert!(is_transient_accept_error(&std::io::Error::from(
        ErrorKind::Interrupted
    )));
    assert!(is_transient_accept_error(&std::io::Error::from(
        ErrorKind::ConnectionAborted
    )));
    // Fatal: permission / address errors.
    for raw in [libc::EPERM, libc::EACCES, libc::EBADF] {
        assert!(
            !is_transient_accept_error(&std::io::Error::from_raw_os_error(raw)),
            "raw {raw} must be fatal"
        );
    }
}

/// A stream of transient accept errors must not kill the loop;
/// shutdown still ends it cleanly.
#[cfg(unix)]
#[tokio::test]
async fn f07_transient_accept_errors_are_retried_not_fatal() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(accept_loop(
        || async {
            Err::<tokio::net::UnixStream, _>(std::io::Error::from_raw_os_error(libc::EMFILE))
        },
        rx,
        |_, _| async {},
    ));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !handle.is_finished(),
        "transient accept errors must not kill the accept loop"
    );
    let _ = tx.send(());
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), handle)
        .await
        .expect("accept loop must observe shutdown within 2s")
        .expect("accept loop task must not panic");
    assert!(
        result.is_ok(),
        "shutdown after transient errors must be clean"
    );
}

/// A non-transient accept error stays fatal.
#[cfg(unix)]
#[tokio::test]
async fn f07_fatal_accept_error_ends_the_loop() {
    let (_tx, rx) = tokio::sync::oneshot::channel::<()>();
    let result = accept_loop(
        || async {
            Err::<tokio::net::UnixStream, _>(std::io::Error::from_raw_os_error(libc::EPERM))
        },
        rx,
        |_, _| async {},
    )
    .await;
    assert!(result.is_err(), "non-transient accept error must be fatal");
}

/// On shutdown the UDS accept loop must drain in-flight connections
/// (serve_tcp parity) instead of abandoning them: it returns only after
/// every open connection's task has finished.
#[cfg(unix)]
#[tokio::test]
async fn uds_shutdown_drains_in_flight_connections() {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let (conn_started_tx, conn_started_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();

    let mut first_accept = true;
    let mut conn_started_tx = Some(conn_started_tx);
    let mut release_rx = Some(release_rx);
    let loop_handle = tokio::spawn(accept_loop(
        move || {
            // Accept one real stream, then never again.
            let pair = if first_accept {
                first_accept = false;
                Some(tokio::net::UnixStream::pair().unwrap())
            } else {
                None
            };
            async move {
                match pair {
                    Some((a, _b)) => Ok::<_, std::io::Error>(a),
                    None => std::future::pending::<std::io::Result<tokio::net::UnixStream>>().await,
                }
            }
        },
        shutdown_rx,
        move |_stream, _shutdown| {
            let started = conn_started_tx.take();
            let release = release_rx.take();
            async move {
                if let Some(tx) = started {
                    let _ = tx.send(());
                }
                if let Some(rx) = release {
                    let _ = rx.await;
                }
            }
        },
    ));

    // The connection task is running; shutdown must NOT complete while
    // the connection is still open.
    conn_started_rx.await.expect("connection task started");
    let _ = shutdown_tx.send(());
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !loop_handle.is_finished(),
        "the accept loop must drain in-flight connections, not abandon them"
    );
    let _ = release_tx.send(());
    tokio::time::timeout(std::time::Duration::from_secs(2), loop_handle)
        .await
        .expect("accept loop finishes once the connection closes")
        .expect("accept loop task must not panic")
        .expect("accept loop returns cleanly");
}

#[tokio::test]
async fn test_without_keepalive_disabled_no_connection_close() {
    let app = axum::Router::new().route("/test", axum::routing::get(|| async { "ok" }));

    let response = app
        .oneshot(Request::builder().uri("/test").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let connection = response.headers().get("connection");
    assert!(
        connection.is_none() || connection != Some(&axum::http::HeaderValue::from_static("close"))
    );
}

// ===== connection-task JoinSet must not accumulate =====

/// `serve_tcp`'s `connections` JoinSet must not retain every completed
/// connection task until shutdown (`join_next` in the shutdown branch only).
/// Otherwise each completed connection leaves a JoinHandle behind — unbounded
/// growth proportional to the total number of connections ever accepted.
///
/// The observer seam (`connection_tasks`) mirrors `connections.len()` after
/// every spawn, so the test asserts the retained count stays bounded after
/// a batch of short-lived connections instead of growing to their total.
#[tokio::test]
async fn l1_completed_connection_tasks_stay_bounded() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
    let connection_tasks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve_tcp(
        listener,
        app,
        crate::config::ServerConfig::default(),
        shutdown_rx,
        Some(connection_tasks.clone()),
        None,
    ));

    // Open 20 short-lived connections: GET /, read the body, drop.
    // Each server-side connection task completes when the client closes.
    for _ in 0..20 {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 4096];
        let mut body = Vec::new();
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            body.extend_from_slice(&buf[..n]);
        }
        assert!(
            String::from_utf8_lossy(&body).contains("200 OK"),
            "connection must be served"
        );
        drop(stream);
        // Let the server-side task finish closing before the next accept,
        // so the completed-task accounting is deterministic.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // A probe connection wakes the accept loop so it records the retained
    // count; then poll until the count converges (or timeout on the leak).
    {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 4096];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
        }
    }

    let mut retained = usize::MAX;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        retained = connection_tasks.load(std::sync::atomic::Ordering::Relaxed);
        // Completed connection tasks must be reaped; a small bound for the
        // in-flight probe is acceptable, but never the batch's full count.
        if retained <= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let _ = shutdown_tx.send(());
    server.await.unwrap().unwrap();

    assert!(
        retained <= 2,
        "completed connection tasks not reaped from the JoinSet: \
             retained {retained} (expected bounded) — each completed connection \
             leaks a JoinHandle until shutdown"
    );
}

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

// ===== Admission + body limit =====

/// Unconfigured `access_control.admin` is enforced as `is_loopback`
/// (`access_control.rs:154-156`), where `is_loopback` is read from the TCP
/// peer with a `.unwrap_or(true)` fallback for UDS / missing ConnectInfo
/// (`access_control_middleware` below). `docs/configuration.md:259`
/// documents admin as "loopback only".
///
/// A loopback ADDRESS is not a loopback CALLER. A page the operator visits
/// can `POST http://127.0.0.1:<port>/v2/models/<m>/reload`: a plain HTML
/// form is a CORS "simple request", so the browser sends no preflight, and
/// the browser's own socket makes the peer 127.0.0.1. The state-changing
/// admin handlers take no body extractor at all — bare/versioned
/// reload, unload and `DELETE /v2/models/{m}` are all `State + Path + cx`
/// (e.g. `http/handlers/admin.rs:490`, `:523`) — so no content-type and no
/// custom header is required either, and the admin class never consults
/// `Origin` / `Sec-Fetch-Site`.
///
/// The same trust also makes the documented "loopback only" claim false
/// behind a same-host reverse proxy, where every internet request arrives
/// from 127.0.0.1.
#[tokio::test]
async fn unconfigured_admin_rejects_a_cross_site_simple_post() {
    let ac = Arc::new(crate::access_control::AccessControl::default());
    assert!(
        ac.admin_denies_non_loopback(),
        "precondition: the default policy is Unconfigured for admin, so loopback is the gate"
    );

    // A real admin path, so `classify_http_path` yields EndpointClass::Admin.
    // The handler is a stub so this pins the middleware decision without
    // spawning a worker.
    let app = axum::Router::new()
        .route(
            "/v2/models/{model_name}/reload",
            axum::routing::post(|| async { "reached the admin handler" }),
        )
        .layer(axum::middleware::from_fn_with_state(
            ac,
            access_control_middleware,
        ));

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/m/reload")
                .header("host", "127.0.0.1:8000")
                // Browser-form shape: attacker origin, no credentials, and
                // the peer is loopback because the browser is local.
                .header("origin", "https://evil.example")
                .header("content-type", "text/plain;charset=UTF-8")
                .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                    [127, 0, 0, 1],
                    51234,
                ))))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_ne!(
        resp.status(),
        StatusCode::OK,
        "an unauthenticated cross-site POST reached the admin handler: the peer being \
             loopback is an address, not a credential — any page the operator visits can forge it"
    );
}

/// The counterpart guard: the CSRF check must reject only a DIFFERENT
/// site, never the operator's own tooling. A same-origin admin POST, and a
/// request that announces no caller origin at all (CLI/curl, or the BFF
/// acting as a server-side proxy), must both still reach the handler.
#[tokio::test]
async fn admin_post_without_a_cross_site_origin_still_reaches_the_handler() {
    let ac = Arc::new(crate::access_control::AccessControl::default());
    let app = axum::Router::new()
        .route(
            "/v2/models/{model_name}/reload",
            axum::routing::post(|| async { "reached the admin handler" }),
        )
        .layer(axum::middleware::from_fn_with_state(
            ac,
            access_control_middleware,
        ));

    for (label, origin) in [
        ("same origin", Some("http://127.0.0.1:8000")),
        ("no origin announced (CLI/curl/proxy)", None),
    ] {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/v2/models/m/reload")
            .header("host", "127.0.0.1:8000");
        if let Some(o) = origin {
            builder = builder.header("origin", o);
        }
        let resp = app
            .clone()
            .oneshot(
                builder
                    .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                        [127, 0, 0, 1],
                        51234,
                    ))))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "the admin CSRF guard must not block {label}"
        );
    }
}

/// Reverse-proxy deployment: the browser talks to `https://console.example`
/// and nginx forwards to this server, rewriting `Host` to the upstream
/// authority while relaying the browser's `Origin` verbatim. The guard's
/// Host comparison can never match there, so an explicit
/// `server.trusted_origins` allowlist must admit the operator's UI origin
/// — and only origins on that list.
#[tokio::test]
async fn admin_post_from_a_configured_trusted_origin_passes_the_guard() {
    let mut ac = crate::access_control::AccessControl::default();
    ac.set_trusted_origins(&["https://console.example".to_string()])
        .expect("valid trusted origin parses");
    let app = axum::Router::new()
        .route(
            "/v2/models/{model_name}/reload",
            axum::routing::post(|| async { "reached the admin handler" }),
        )
        .layer(axum::middleware::from_fn_with_state(
            Arc::new(ac),
            access_control_middleware,
        ));

    // Trusted origin: the proxied admin UI reaches the handler even though
    // the rewritten Host no longer matches the Origin's authority.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/m/reload")
                .header("host", "127.0.0.1:8000")
                .header("origin", "https://console.example")
                .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                    [127, 0, 0, 1],
                    51234,
                ))))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "an origin on server.trusted_origins must pass the admin CSRF guard"
    );

    // An origin NOT on the list is still rejected: the allowlist is exact,
    // not a suffix or parent-domain match.
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/m/reload")
                .header("host", "127.0.0.1:8000")
                .header("origin", "https://evil.example")
                .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                    [127, 0, 0, 1],
                    51234,
                ))))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(
        resp.status(),
        StatusCode::OK,
        "an origin not on server.trusted_origins must still be rejected"
    );
}

fn admission_app(cap: usize) -> (axum::Router, crate::admission::AdmissionCounter) {
    let admission = crate::admission::AdmissionCounter::new(cap);
    let app = axum::Router::new()
        .route(
            "/v2/models/foo/infer",
            axum::routing::any(|| async { "ok" }),
        )
        .route("/livez", axum::routing::get(|| async { "ok" }))
        .route("/readyz", axum::routing::get(|| async { "ok" }))
        .route("/v2/models", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn_with_state(
            admission.clone(),
            admission_middleware,
        ));
    (app, admission)
}

#[tokio::test]
async fn p_flow_admission_rejects_inference_over_cap_with_retry_after() {
    let (app, admission) = admission_app(1);
    // Saturate the single slot.
    let _fill = admission.try_acquire().expect("cap=1 admits one");
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v2/models/foo/infer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers().get("retry-after"),
        Some(&axum::http::HeaderValue::from_static("1")),
        "inference over cap must carry Retry-After"
    );
}

#[tokio::test]
async fn p_flow_admission_exempts_health_under_cap() {
    let (app, admission) = admission_app(1);
    // Saturate the single slot — health must still pass (probes stay live).
    let _fill = admission.try_acquire().expect("cap=1 admits one");
    let response = app
        .oneshot(
            Request::builder()
                .uri("/livez")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn admission_saturation_preserves_health_and_admin_headroom() {
    // The System priority tier (health probes + admin control plane) must not
    // starve while inference admission is rejecting: with the single slot
    // held, inference 503s but /readyz and the admin list-models route still
    // answer. Classification is path-based (classify_http_path), so the dummy
    // handlers exercise the production decision.
    let (app, admission) = admission_app(1);
    let _fill = admission.try_acquire().expect("cap=1 admits one");

    let infer = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v2/models/foo/infer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        infer.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "inference is rejected at the cap"
    );

    for path in ["/livez", "/readyz", "/v2/models"] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{path} must keep serving while inference admission rejects"
        );
    }
    assert_eq!(
        admission.current(),
        1,
        "System-tier traffic never consumes an inference slot"
    );
}

#[tokio::test]
async fn p_flow_admission_unlimited_when_cap_zero() {
    let (app, admission) = admission_app(0);
    for _ in 0..5 {
        assert!(admission.try_acquire().is_some());
    }
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v2/models/foo/infer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn p_flow_admission_holds_slot_across_unary_inference() {
    // Regression: the middleware parked the guard in
    // the request-extensions cell but kept no reference in scope, and the
    // unary handlers never take it out (unlike streaming handlers). The
    // guard was dropped when the handler's extractors consumed the request
    // — before the inference ran — so max_inflight never bounded unary
    // concurrency. The slot must be held until the response is produced.
    async fn slow() -> &'static str {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        "ok"
    }
    let admission = crate::admission::AdmissionCounter::new(1);
    let app = axum::Router::new()
        .route("/v2/models/foo/infer", axum::routing::any(slow))
        .layer(axum::middleware::from_fn_with_state(
            admission.clone(),
            admission_middleware,
        ));
    let req = || {
        Request::builder()
            .uri("/v2/models/foo/infer")
            .method("POST")
            .body(Body::empty())
            .unwrap()
    };
    // Fire two requests concurrently. The first is admitted and must hold
    // the single slot while the slow handler sleeps; the second must be
    // rejected with 503.
    let (a, b) = tokio::join!(app.clone().oneshot(req()), app.clone().oneshot(req()));
    let statuses = [a.unwrap().status(), b.unwrap().status()];
    assert_eq!(
        statuses.iter().filter(|s| **s == StatusCode::OK).count(),
        1,
        "exactly one admitted, got {statuses:?}"
    );
    assert_eq!(
        statuses
            .iter()
            .filter(|s| **s == StatusCode::SERVICE_UNAVAILABLE)
            .count(),
        1,
        "second request must be 503, got {statuses:?}"
    );
}

#[tokio::test]
async fn p_flow_body_limit_rejects_oversized_with_413() {
    async fn handler(body: axum::body::Bytes) -> String {
        format!("{}", body.len())
    }
    let app = axum::Router::new()
        .route("/v2/models/foo/infer", axum::routing::post(handler))
        .layer(axum::extract::DefaultBodyLimit::max(8));
    // Within limit → ok.
    let ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/foo/infer")
                .body(Body::from(&b"short"[..]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    // Over limit → 413.
    let too_big = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/foo/infer")
                .body(Body::from(vec![0u8; 64]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_big.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

// ===== fallback tests =====

#[tokio::test]
async fn test_fallback_route_not_found_standardized_body() {
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .fallback(route_fallback)
        .with_state(test_state());

    let response = app
        .oneshot(
            Request::builder()
                .uri("/no-such-route")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(body["error"]["type"], "not_found_error");
    assert_eq!(body["error"]["code"], "route_not_found");
    assert_eq!(body["error"]["param"], serde_json::Value::Null);
}

#[tokio::test]
async fn test_method_not_allowed_standardized_body() {
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .method_not_allowed_fallback(method_not_allowed_fallback);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/test")
                .method("POST")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(body["error"]["type"], "method_not_allowed");
    assert_eq!(body["error"]["code"], "method_not_allowed");
    assert_eq!(body["error"]["param"], serde_json::Value::Null);
}

/// The custom-route body cap follows `server.max_request_body_bytes`, not a
/// hardcoded constant: lowering the knob must bound custom routes too, and the
/// 413 must report the configured cap.
#[tokio::test]
async fn custom_route_body_limit_uses_configured_max_request_body_bytes() {
    let mut config = Config::default();
    config.server.max_request_body_bytes = Some(64);
    let state = test_state_with_custom_route(config).await;
    let app = axum::Router::new()
        .fallback(route_fallback)
        .with_state(state);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/m/custom/echo")
                .body(Body::from(vec![0u8; 65]))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body_bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    // The KServe error carries the message, which embeds the configured cap.
    assert!(
        body["error"].as_str().is_some_and(|m| m.contains("64")),
        "413 must name the configured max_request_body_bytes; got {body}"
    );
}

/// A non-limit body read failure (corrupt gzip after decompression, body idle
/// timeout) is the client's request being unusable — it must map to a 4xx,
/// matching the matched-route extractors, not a 500.
#[tokio::test]
async fn custom_route_body_read_failure_maps_to_4xx() {
    let state = test_state_with_custom_route(Config::default()).await;
    let app = axum::Router::new()
        .fallback(route_fallback)
        .with_state(state);

    let failing_body = Body::from_stream(futures::stream::iter(vec![Err::<
        bytes::Bytes,
        std::io::Error,
    >(std::io::Error::other(
        "corrupt gzip stream",
    ))]));
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/m/custom/echo")
                .body(failing_body)
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "a non-limit body read failure must be a 4xx, not a 500"
    );
}

// ===== observability middleware tests =====

#[tokio::test]
async fn test_observability_middleware_sets_headers() {
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn(observability_middleware));

    let response = app
        .oneshot(Request::builder().uri("/test").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let request_id = response
        .headers()
        .get("x-request-id")
        .expect("x-request-id should be present")
        .to_str()
        .unwrap();
    assert_eq!(
        request_id.len(),
        36,
        "absent client ID should fall back to UUID v4"
    );
    assert!(
        response.headers().get("x-processing-time-ms").is_some(),
        "x-processing-time-ms should be present"
    );
}

/// Every response goes through the outermost middleware, which records the
/// route-level RED counter under the bounded template (never the raw
/// model/version path).
#[tokio::test]
async fn test_observability_middleware_records_route_metrics() {
    let template = "/v2/models/{model}/versions/{version}/infer";
    let counter = || {
        crate::metrics::prometheus::HTTP_ROUTE_REQUESTS_TOTAL
            .with_label_values(&[template, "GET", "200"])
    };
    let before = counter().get();
    let app = axum::Router::new()
        .route(
            "/v2/models/demo/versions/1/infer",
            axum::routing::get(|| async { "ok" }),
        )
        .layer(axum::middleware::from_fn(observability_middleware));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/v2/models/demo/versions/1/infer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        counter().get() >= before + 1.0,
        "the route template counter must advance for a served request"
    );
    // The raw path with the concrete model/version must not become a series.
    let out = crate::metrics::prometheus::gather_metrics();
    assert!(
        !out.contains("route=\"/v2/models/demo/versions/1/infer\""),
        "raw paths must never reach a label value"
    );
}

#[tokio::test]
async fn test_x_client_request_id_propagation() {
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn(observability_middleware));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/test")
                .header("x-client-request-id", "my-trace-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(
        response.headers().get("x-request-id").unwrap(),
        "my-trace-123"
    );
}

#[tokio::test]
async fn test_x_client_request_id_too_long() {
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn(observability_middleware));

    let long_id = "a".repeat(513);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/test")
                .header("x-client-request-id", &long_id)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let returned = response
        .headers()
        .get("x-request-id")
        .unwrap()
        .to_str()
        .unwrap();
    assert_ne!(
        returned, &long_id,
        "over-length client ID should be rejected"
    );
    assert_eq!(returned.len(), 36, "should be UUID v4 (36 chars)");
}

#[tokio::test]
async fn test_x_client_request_id_empty_falls_back_to_uuid() {
    let app = axum::Router::new()
        .route("/test", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn(observability_middleware));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/test")
                .header("x-client-request-id", "")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let returned = response
        .headers()
        .get("x-request-id")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(!returned.is_empty(), "empty client ID should be rejected");
    assert_eq!(returned.len(), 36, "should fall back to UUID v4 (36 chars)");
}

#[test]
fn test_request_id_rejects_non_ascii() {
    // Non-ASCII cannot be carried by an HTTP header value, so the type-level
    // rule is the guard that also covers the gRPC metadata path.
    assert!(crate::request_context::RequestId::try_new("trace-id-中文").is_err());
    assert!(crate::request_context::RequestId::try_new("trace-id-é").is_err());
}

#[tokio::test]
async fn test_observability_headers_on_error_responses() {
    let app = axum::Router::new()
        .route(
            "/test",
            axum::routing::get(|| async {
                let err =
                    crate::http::api_error::ApiError::from(AppError::ModelNotFound("test".into()));
                err.into_response()
            }),
        )
        .layer(axum::middleware::from_fn(observability_middleware));

    let response = app
        .oneshot(Request::builder().uri("/test").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    // Headers MUST be present even on error responses
    assert!(
        response.headers().get("x-request-id").is_some(),
        "x-request-id must be on error responses too"
    );
    assert!(
        response.headers().get("x-processing-time-ms").is_some(),
        "x-processing-time-ms must be on error responses too"
    );
}

// ===== production stack order (observability → context_middleware) =====

#[tokio::test]
async fn test_context_reads_single_request_id_fill_by_observability() {
    // One fill, many readers — the handler's RequestContext
    // must carry the SAME request_id observability echoes on the response,
    // and the client_ip from the request headers.
    async fn cx_handler(cx: crate::http::context::HttpContext) -> String {
        format!("{}|{}", cx.request_id, cx.client_ip)
    }
    // Same order as start_http_server: context_middleware applied first
    // (inner), observability last (outermost).
    let app = axum::Router::new()
        .route("/test", axum::routing::get(cx_handler))
        .layer(axum::middleware::from_fn_with_state(
            std::sync::Arc::new(crate::client_ip::TrustedNetworks::new()),
            crate::http::context::context_middleware,
        ))
        .layer(axum::middleware::from_fn(observability_middleware));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/test")
                .header("x-client-request-id", "trace-abc")
                .header("x-forwarded-for", "10.1.2.3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let echoed = response
        .headers()
        .get("x-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    let body = String::from_utf8(body_bytes.to_vec()).unwrap();
    assert_eq!(
        body,
        format!("{}|10.1.2.3", echoed),
        "handler context must read the same request_id observability echoes"
    );
}

// ===== Source guards that span transport and engine layers =====

/// Guard: HTTP handlers read RequestContext instead of extracting the request
/// id/client IP inline.
#[test]
fn http_handlers_do_not_extract_inline() {
    for (name, src) in [
        ("inference.rs", include_str!("handlers/inference.rs")),
        ("stream.rs", include_str!("handlers/stream.rs")),
        (
            "custom_routes.rs",
            include_str!("handlers/custom_routes/mod.rs"),
        ),
        ("handlers/mod.rs", include_str!("handlers/mod.rs")),
    ] {
        let boundary = src.find("#[cfg(test)]").unwrap_or(src.len());
        let prod = &src[..boundary];
        assert!(
            !prod.contains("extract_client_ip"),
            "{name} must read RequestContext, not extract_client_ip inline"
        );
        assert!(
            !prod.contains("extract_request_id"),
            "{name} must read RequestContext, not extract_request_id inline"
        );
    }
}

/// Guard: the http.server span must stamp `endpoint.class` at creation so the
/// per-class sampler can see it.
#[test]
fn http_server_span_stamps_endpoint_class() {
    let src = include_str!("mod.rs");
    let boundary = src.find("#[cfg(test)]").unwrap_or(src.len());
    assert!(
        src[..boundary].contains("\"endpoint.class\" = crate::access_control::classify_http_path"),
        "http.server span must stamp endpoint.class at creation"
    );
}
