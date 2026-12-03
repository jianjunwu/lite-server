use super::*;
use crate::config::CorsPolicy;

fn cors_state(max_inflight: usize) -> Arc<AppState> {
    use crate::callback::CallbackRunner;
    use crate::inference_queue::InferenceQueue;
    use crate::rate_limit::RateLimiter;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    let mut config = Config::default();
    config.server.max_inflight = max_inflight;
    config.server.cors = Some(CorsPolicy {
        allow_origins: vec!["https://ok.example".to_string()],
        allow_methods: vec!["*".to_string()],
        ..Default::default()
    });
    let registry = Arc::new(ModelRegistry::new());
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(CallbackRunner::new());
    let worker_manager = Arc::new(WorkerManager::new(
        registry.clone(),
        PathBuf::new(),
        inference_queue.clone(),
        "error".to_string(),
        callback_runner.clone(),
    ));
    Arc::new(AppState::new(
        registry,
        worker_manager,
        inference_queue,
        config,
        PathBuf::new(),
        callback_runner,
        Arc::new(AtomicBool::new(false)),
        Arc::new(RateLimiter::new(1024)),
    ))
}

#[tokio::test]
async fn test_audit_order_admission_503_carries_cors_acao() {
    let state = cors_state(1);
    let admission = state.admission.clone();
    // Production order (outside → inside): cors → admission → route.
    let app = Router::new()
        .route(
            "/v2/models/foo/infer",
            axum::routing::post(|| async { "unreached" }),
        )
        .layer(axum::middleware::from_fn_with_state(
            admission.clone(),
            admission_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state,
            crate::http::cors::cors_middleware,
        ));
    // Fill the only admission slot → the next inference request gets a 503.
    let _held = admission.try_acquire().expect("cap=1 admits one");

    let response = tower::ServiceExt::oneshot(
        app,
        Request::builder()
            .method("POST")
            .uri("/v2/models/foo/infer")
            .header("origin", "https://ok.example")
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers().get("access-control-allow-origin"),
        Some(&HeaderValue::from_static("https://ok.example")),
        "§4.0.4: CORS 在错误响应上也附 ACAO——admission 503 在 cors 外侧短路,浏览器读不到"
    );
}

#[tokio::test]
async fn test_audit_order_draining_503_carries_cors_acao() {
    let state = cors_state(0);
    let draining = Arc::new(AtomicBool::new(true));
    // Production order (outside → inside): cors → draining_gate → route.
    let app = Router::new()
        .route(
            "/v2/models/foo/infer",
            axum::routing::post(|| async { "unreached" }),
        )
        .layer(axum::middleware::from_fn_with_state(
            draining,
            draining_gate,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state,
            crate::http::cors::cors_middleware,
        ));

    let response = tower::ServiceExt::oneshot(
        app,
        Request::builder()
            .method("POST")
            .uri("/v2/models/foo/infer")
            .header("origin", "https://ok.example")
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers().get("access-control-allow-origin"),
        Some(&HeaderValue::from_static("https://ok.example")),
        "§4.0.4: CORS 在错误响应上也附 ACAO——draining 503 在 cors 外侧短路,浏览器读不到"
    );
}
