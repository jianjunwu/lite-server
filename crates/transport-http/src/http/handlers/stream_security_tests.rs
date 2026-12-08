// Unknown-version auth-gate and stream-error sanitization regressions for the
// SSE and WS transports. Included in the stream handler test module.

fn register_secured_stream_model(state: &AppState) {
    state
        .registry
        .register(
            "secured_ok",
            "1",
            ModelConfig::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.set_policies(
        "secured_ok",
        "1",
        Some(crate::config::ModelPolicies {
            auth: Some(crate::config::AuthPolicy {
                header: "x-api-key".to_string(),
                keys: vec!["sk-a".to_string()],
            }),
            ..Default::default()
        }),
    );
    state.registry.mark_ready("secured_ok", "1").unwrap();
    state.registry.activate_version("secured_ok", "1").unwrap();
}

async fn secured_stream_state() -> Arc<AppState> {
    let state = make_state(Arc::new(CallbackRunner::new()));
    register_secured_stream_model(&state);
    state
}

/// Same secured model, with the canary override switch on so `x-lite-version`
/// actually takes part in resolution.
async fn secured_stream_state_canary() -> Arc<AppState> {
    let mut state = make_state(Arc::new(CallbackRunner::new()));
    Arc::get_mut(&mut state)
        .expect("freshly built state has no other owners")
        .config
        .features
        .canary_override = true;
    register_secured_stream_model(&state);
    state
}

fn pinned_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-lite-version", axum::http::HeaderValue::from_static("9"));
    headers
}

#[tokio::test]
async fn sse_gates_unknown_explicit_version_behind_auth() {
    for (model, version) in [("no_such_model", "9"), ("secured_ok", "9")] {
        let state = secured_stream_state().await;
        let resp = sse_infer_version_handler(
            State(state),
            Path((model.to_string(), version.to_string())),
            HeaderMap::new(),
            test_cx(),
            crate::http::context::HttpProtocolHint::default(),
            crate::admission::AdmissionSlot::default(),
            ApiBody(json_body(json!({}))),
        )
        .await;
        assert_eq!(
            resp.into_response().status(),
            axum::http::StatusCode::UNAUTHORIZED,
            "{model}/{version} must not reveal version existence"
        );
    }
}

#[tokio::test]
async fn sse_gates_unknown_pin_behind_auth() {
    let resp = sse_infer_handler(
        State(secured_stream_state_canary().await),
        Path("secured_ok".to_string()),
        pinned_headers(),
        test_cx(),
        crate::http::context::HttpProtocolHint::default(),
        crate::admission::AdmissionSlot::default(),
        ApiBody(json_body(json!({}))),
    )
    .await;
    assert_eq!(
        resp.into_response().status(),
        axum::http::StatusCode::UNAUTHORIZED,
        "a canary pin miss must not reveal version existence"
    );
}

/// PAIR worker that answers the stream Open with an arbitrary Error message.
fn spawn_stream_message_worker(
    endpoint: String,
    message: &'static str,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let is_open = matches!(
                req.payload,
                Some(pb::request::Payload::Stream(pb::StreamRequest {
                    action: Some(pb::stream_request::Action::Open(_)),
                    ..
                }))
            );
            if !is_open {
                continue;
            }
            let Some(pb::request::Payload::Stream(st)) = req.payload else {
                continue;
            };
            let resp = pb::Response {
                payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                    stream_id: st.stream_id.clone(),
                    payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                        message: message.to_string(),
                    })),
                })),
                ..Default::default()
            };
            let _ = s.send(resp.encode_to_vec(), 0);
            return;
        }
    })
}

async fn sse_error_body(model: &str, endpoint: String) -> String {
    let state = ready_state(model, endpoint, Arc::new(CallbackRunner::new())).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let sse = sse_infer_impl(
        state,
        model.to_string(),
        "1".to_string(),
        None,
        HeaderMap::new(),
        json_body(json!({})),
        test_cx(),
        crate::admission::AdmissionSlot::default(),
        false,
        SseFrameStyle::Legacy,
    )
    .await
    .expect("sse must open");
    let bytes = axum::body::to_bytes(sse.into_response().into_body(), 1 << 20)
        .await
        .expect("drain sse body");
    String::from_utf8_lossy(&bytes).into_owned()
}

#[tokio::test]
async fn sse_generic_worker_error_is_sanitized() {
    let model = "sec_sse_generic";
    let endpoint = ipc_endpoint(model);
    let _w = spawn_stream_message_worker(endpoint.clone(), "secret internal detail");
    let body = sse_error_body(model, endpoint).await;
    assert!(
        body.contains("service temporarily unavailable"),
        "expected the unary sanitized message, got: {body}"
    );
    assert!(
        !body.contains("secret internal detail"),
        "raw worker exception text leaked into the SSE frame: {body}"
    );
}

#[tokio::test]
async fn sse_structured_worker_error_keeps_the_author_message() {
    let model = "sec_sse_structured";
    let endpoint = ipc_endpoint(model);
    let _w = spawn_stream_message_worker(
        endpoint.clone(),
        r#"{"error":{"type":"invalid_request_error","message":"bad input"}}"#,
    );
    let body = sse_error_body(model, endpoint).await;
    assert!(
        body.contains("bad input"),
        "structured HTTPException message must pass through: {body}"
    );
    assert!(
        !body.contains("service temporarily unavailable"),
        "structured errors must not be replaced by the generic message: {body}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_gates_unknown_explicit_version_behind_auth() {
    use futures::StreamExt;
    let state = secured_stream_state().await;
    let base = spawn_ws_server(state).await;
    for (model, version) in [("no_such_model", "9"), ("secured_ok", "9")] {
        let (mut ws, _) =
            tokio_tungstenite::connect_async(format!("{}/{model}/{version}/stream", base))
                .await
                .expect("WS connect failed");
        let msg = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
            .await
            .expect("rejection frame within 2s")
            .expect("a frame before close")
            .expect("frame is Ok");
        let text = msg.into_text().expect("coded error frame is text");
        assert!(
            text.contains(r#""code":"unauthorized""#),
            "{model}/{version} must not reveal version existence, got: {text}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_gates_unknown_pin_behind_auth() {
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let state = secured_stream_state_canary().await;
    let base = spawn_ws_server(state).await;
    let mut request = format!("{}/secured_ok/stream", base)
        .into_client_request()
        .expect("valid WS request");
    request.headers_mut().insert(
        "x-lite-version",
        tokio_tungstenite::tungstenite::http::HeaderValue::from_static("9"),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("WS connect failed");
    let msg = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
        .await
        .expect("rejection frame within 2s")
        .expect("a frame before close")
        .expect("frame is Ok");
    let text = msg.into_text().expect("coded error frame is text");
    assert!(
        text.contains(r#""code":"unauthorized""#),
        "a canary pin miss must be gated behind auth, got: {text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_generic_worker_error_is_sanitized() {
    use futures::{SinkExt, StreamExt};
    let model = "sec_ws_generic";
    let endpoint = ipc_endpoint(model);
    let _w = spawn_stream_message_worker(endpoint.clone(), "secret internal detail");
    let state = ready_state(model, endpoint, Arc::new(CallbackRunner::new())).await;
    state.registry.activate_version(model, "1").unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let base = spawn_ws_server(state).await;

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{}/{}/1/stream", base, model))
        .await
        .expect("WS connect failed");
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        r#"{"input": 1}"#.to_string(),
    ))
    .await
    .unwrap();

    let text = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while let Some(Ok(msg)) = ws.next().await {
            if msg.is_text() {
                return msg.into_text().unwrap();
            }
        }
        panic!("WS closed without an error frame");
    })
    .await
    .expect("error frame within 3s");
    assert!(
        text.contains("service temporarily unavailable"),
        "expected the unary sanitized message, got: {text}"
    );
    assert!(
        !text.contains("secret internal detail"),
        "raw worker exception text leaked into the WS frame: {text}"
    );
}
