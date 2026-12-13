/// A queue-side worker request timeout (retries exhausted) must render
/// as HTTP 504, not 200 `{}`: the engine fails the item with the
/// structured 504 single (Error status + numeric message, the
/// `no_routable_worker` convention), and `worker_error` maps that to a
/// 504 model error. Before the structured single, the synthesized
/// "Timeout" status was `WorkerResponseStatus::Unknown` and this
/// handler's default branch rendered an empty success.
#[tokio::test]
async fn unary_worker_timeout_renders_504_not_empty_success() {
    use crate::registry::types::{WorkerInfo, WorkerStatus};
    use axum::response::IntoResponse;

    let _ = prometheus::register_metrics();
    let state = test_state();
    let config = crate::config::ModelConfig {
        request_timeout: 0.2,
        max_retries: 0,
        ..Default::default()
    };
    state
        .registry
        .register(
            "a1_wtimeout",
            "1",
            config.clone(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.mark_ready("a1_wtimeout", "1").unwrap();
    state
        .registry
        .set_workers(
            "a1_wtimeout",
            "1",
            vec![WorkerInfo {
                worker_id: 0.into(),
                device: "cpu:0".to_string(),
                endpoint: String::new(),
                pid: None,
                status: WorkerStatus::Ready,
                capacity: None,
            }],
        )
        .unwrap();
    state.registry.activate_version("a1_wtimeout", "1").unwrap();

    // Live but silent worker: the queue's request_timeout is the only
    // bound that fires (no x-lite-timeout header, default server timeout).
    let sock = std::env::temp_dir().join(format!("a1-wtimeout-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sock);
    let endpoint = format!("ipc://{}", sock.display());
    std::thread::spawn({
        let endpoint = endpoint.clone();
        move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(8000);
            while s.recv_bytes(0).is_ok() {}
        }
    });
    let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
    let client: Arc<dyn crate::transport::WorkerTransport> =
        Arc::new(crate::transport::zmq::WorkerZmqClient::new(endpoint));
    state.inference_queue.register_model(
        "a1_wtimeout",
        "1",
        &config,
        vec![],
        vec![client],
        outlier,
        None,
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let result = do_infer(
        state,
        "a1_wtimeout".to_string(),
        Some("1".to_string()),
        "/predict".to_string(),
        HeaderMap::new(),
        json_body(),
        test_cx(),
        crate::protocol::ApiProtocol::Legacy,
        None,
        None,
        None,
        false,
    )
    .await;

    let err = result
        .expect_err("an exhausted worker request timeout must not render as a successful response");
    assert_eq!(err.http_status(), axum::http::StatusCode::GATEWAY_TIMEOUT);
    let response = crate::http::api_error::ApiError::from(err).into_response();
    assert_eq!(response.status(), axum::http::StatusCode::GATEWAY_TIMEOUT);
    let _ = std::fs::remove_file(&sock);
}
