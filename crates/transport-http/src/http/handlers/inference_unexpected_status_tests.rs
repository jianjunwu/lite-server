// Unary worker replies with a streaming/unknown status are protocol
// violations; they must fail upstream instead of rendering the reply as a
// fabricated successful body.
//
// Included by `rejection_metrics_tests`, so the enclosing module's
// `test_state` / `test_cx` / `json_body` fixtures are in scope.

use crate::registry::types::{WorkerInfo, WorkerStatus};
use prost::Message;

/// PAIR worker replying to every unary request with `code` on the status.
fn spawn_unary_status_worker(endpoint: String, code: &'static str) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let socket = ctx.socket(zmq::PAIR).expect("worker socket");
        socket.connect(&endpoint).expect("worker connect");
        let _ = socket.set_rcvtimeo(4000);
        while let Ok(bytes) = socket.recv_bytes(0) {
            let Ok(request) = pb::Request::decode(bytes.as_slice()) else {
                continue;
            };
            let response = pb::Response {
                uid: request.uid,
                metrics: None,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    data: bytes::Bytes::from_static(br#"{"ok":true}"#),
                    status: Some(pb::Status {
                        code: code.to_string(),
                        message: String::new(),
                    }),
                    headers: Default::default(),
                    status_code: 200,
                    media_type: "application/json".to_string(),
                    error_origin: None,
                })),
            };
            if socket.send(response.encode_to_vec(), 0).is_err() {
                break;
            }
        }
    })
}

/// A `Streaming` status on a unary reply used to hit the catch-all arm and
/// render the reply data as 200 `{}`-style success. It must be a 502.
#[tokio::test]
async fn unary_streaming_status_is_a_bad_gateway_not_fabricated_success() {
    let _ = prometheus::register_metrics();
    let state = test_state();
    let config = crate::config::ModelConfig {
        max_retries: 0,
        ..Default::default()
    };
    state
        .registry
        .register(
            "a1_unary_status",
            "1",
            config.clone(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.mark_ready("a1_unary_status", "1").unwrap();
    state
        .registry
        .set_workers(
            "a1_unary_status",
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
    state
        .registry
        .activate_version("a1_unary_status", "1")
        .unwrap();

    // `sun_path` is ~104 bytes; keep the temp socket name short.
    let short = &uuid::Uuid::new_v4().simple().to_string()[..8];
    let sock = std::env::temp_dir().join(format!("a1-us-{}-{}.sock", std::process::id(), short));
    let _ = std::fs::remove_file(&sock);
    let endpoint = format!("ipc://{}", sock.display());
    let _worker = spawn_unary_status_worker(endpoint.clone(), "Streaming");
    let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
    let client: Arc<dyn crate::transport::WorkerTransport> =
        Arc::new(crate::transport::zmq::WorkerZmqClient::new(endpoint));
    state.inference_queue.register_model(
        "a1_unary_status",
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
        "a1_unary_status".to_string(),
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

    let err = result.expect_err("an unexpected unary status must not render as success");
    assert_eq!(err.http_status(), axum::http::StatusCode::BAD_GATEWAY);
    let response = crate::http::api_error::ApiError::from(err).into_response();
    assert_eq!(
        response.status(),
        axum::http::StatusCode::BAD_GATEWAY,
        "a worker protocol violation must be a 502, not a 200 body"
    );
    let _ = std::fs::remove_file(&sock);
}
