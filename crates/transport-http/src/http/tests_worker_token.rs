// ===== Per-worker loopback token =====

/// Access control with both admin and inference locked behind keys, so a
/// plain request gets 401 and only a worker token (or the configured key) can
/// pass.
fn key_locked_access_control() -> crate::access_control::AccessControl {
    use crate::config::{AccessControlConfig, EndpointControl, HealthControl, ProtocolControl};
    let key = |header: &str, secret: &str| {
        Some(EndpointControl::Key {
            key: header.to_string(),
            value: Some(secret.to_string()),
            value_env: None,
            value_file: None,
        })
    };
    crate::access_control::AccessControl::build(&AccessControlConfig {
        admin: ProtocolControl {
            http: key("x-admin-key", "admin-secret"),
            grpc: None,
        },
        inference: ProtocolControl {
            http: key("x-inference-key", "inference-secret"),
            grpc: None,
        },
        health: HealthControl::default(),
    })
    .expect("the test access-control policy resolves")
}

/// Router with the worker-facing routes plus the access-control middleware and
/// key-locked policy. `/v2/models/{m}/reload` is an admin mutation and
/// `/v2/models/{m}/infer` a data-plane path.
fn worker_token_app(state: Arc<AppState>) -> axum::Router {
    axum::Router::new()
        .route("/v2/models", axum::routing::get(|| async { "models" }))
        .route("/metrics", axum::routing::get(|| async { "metrics" }))
        .route(
            "/v2/models/{model_name}/infer",
            axum::routing::post(|headers: axum::http::HeaderMap| async move {
                if headers.contains_key(WORKER_TOKEN_HEADER) {
                    "token-leaked"
                } else {
                    "token-stripped"
                }
            }),
        )
        .route(
            "/v2/models/{model_name}/versions/{version}/infer",
            axum::routing::post(|| async { "infer-version" }),
        )
        .route(
            "/v2/models/{model_name}/reload",
            axum::routing::post(|| async { "admin-mutation" }),
        )
        .layer(axum::middleware::from_fn_with_state(
            state,
            access_control_middleware,
        ))
}

async fn send_status(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    loopback: bool,
) -> StatusCode {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(WORKER_TOKEN_HEADER, token);
    }
    let peer = if loopback {
        std::net::SocketAddr::from(([127, 0, 0, 1], 51234))
    } else {
        std::net::SocketAddr::from(([192, 0, 2, 1], 51234))
    };
    app.clone()
        .oneshot(
            builder
                .extension(axum::extract::ConnectInfo(peer))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn worker_token_admits_the_allowlisted_loopback_paths_under_key_auth() {
    let state = test_state_with_access_control(key_locked_access_control());
    state
        .worker_manager
        .insert_worker_token_for_test("echo", "1", "worker-token")
        .await;
    let app = worker_token_app(state);

    for (method, uri) in [
        ("GET", "/v2/models"),
        ("GET", "/metrics"),
        ("POST", "/v2/models/echo/infer"),
        ("POST", "/v2/models/echo/versions/1/infer"),
    ] {
        assert_eq!(
            send_status(&app, method, uri, Some("worker-token"), true).await,
            StatusCode::OK,
            "{method} {uri} must be admitted by a valid loopback worker token"
        );
    }
}

#[tokio::test]
async fn worker_token_does_not_authorize_admin_mutations() {
    let state = test_state_with_access_control(key_locked_access_control());
    state
        .worker_manager
        .insert_worker_token_for_test("echo", "1", "worker-token")
        .await;
    let app = worker_token_app(state);

    assert_eq!(
        send_status(
            &app,
            "POST",
            "/v2/models/echo/reload",
            Some("worker-token"),
            true
        )
        .await,
        StatusCode::UNAUTHORIZED,
        "the worker token is scoped to the allowlist, never admin mutations"
    );
}

#[tokio::test]
async fn worker_token_absent_invalid_or_non_loopback_stays_unauthorized() {
    let state = test_state_with_access_control(key_locked_access_control());
    state
        .worker_manager
        .insert_worker_token_for_test("echo", "1", "worker-token")
        .await;
    let app = worker_token_app(state);

    for (label, token, loopback) in [
        ("no token", None, true),
        ("invalid token", Some("bogus"), true),
        (
            "valid token from a non-loopback peer",
            Some("worker-token"),
            false,
        ),
    ] {
        assert_eq!(
            send_status(&app, "GET", "/v2/models", token, loopback).await,
            StatusCode::UNAUTHORIZED,
            "{label} must not bypass the configured key gate"
        );
    }
}

#[tokio::test]
async fn worker_token_revocation_removes_the_capability() {
    let state = test_state_with_access_control(key_locked_access_control());
    state
        .worker_manager
        .insert_worker_token_for_test("echo", "1", "worker-token")
        .await;
    let app = worker_token_app(state.clone());
    assert_eq!(
        send_status(&app, "GET", "/v2/models", Some("worker-token"), true).await,
        StatusCode::OK
    );

    // Removing the WorkerProcess record is the revocation mechanism.
    state
        .worker_manager
        .remove_worker_records_for_test("echo", "1")
        .await;
    assert_eq!(
        send_status(&app, "GET", "/v2/models", Some("worker-token"), true).await,
        StatusCode::UNAUTHORIZED,
        "a revoked token must fall back to the configured key gate"
    );
}

#[tokio::test]
async fn worker_token_header_is_stripped_before_the_handler() {
    let state = test_state_with_access_control(key_locked_access_control());
    state
        .worker_manager
        .insert_worker_token_for_test("echo", "1", "worker-token")
        .await;
    let app = worker_token_app(state);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/echo/infer")
                .header(WORKER_TOKEN_HEADER, "worker-token")
                .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                    [127, 0, 0, 1],
                    51234,
                ))))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        &body[..],
        b"token-stripped",
        "the worker credential must never reach the handler (or RequestMeta)"
    );
}

#[tokio::test]
async fn worker_token_header_is_stripped_even_when_the_token_is_invalid() {
    let state = test_state_with_access_control(crate::access_control::AccessControl::default());
    let app = worker_token_app(state);

    // The default policy admits read paths from loopback, so the handler runs;
    // the invalid credential must still have been removed before it.
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/echo/infer")
                .header(WORKER_TOKEN_HEADER, "bogus")
                .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                    [127, 0, 0, 1],
                    51234,
                ))))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(&body[..], b"token-stripped");
}

#[tokio::test]
async fn worker_token_header_is_stripped_even_when_not_utf8() {
    let state = test_state_with_access_control(crate::access_control::AccessControl::default());
    let app = worker_token_app(state);

    // A non-UTF-8 credential can never validate, but it must still be removed
    // before the handler: the header is single-purpose and must not travel
    // downstream (or into RequestMeta) merely because its bytes do not decode.
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v2/models/echo/infer")
                .header(
                    WORKER_TOKEN_HEADER,
                    axum::http::HeaderValue::from_bytes(b"\xff\xfe").unwrap(),
                )
                .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                    [127, 0, 0, 1],
                    51234,
                ))))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        &body[..],
        b"token-stripped",
        "a non-UTF-8 credential must not be forwarded downstream"
    );
}
