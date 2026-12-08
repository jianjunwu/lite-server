// Unknown-version auth-gate and structured-error passthrough regressions for
// the h2 bidi transport. Included in the bidi handler test module.

fn register_secured_bidi_model(state: &AppState) {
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

fn secured_bidi_state() -> Arc<AppState> {
    let state = make_state(Arc::new(CallbackRunner::new()));
    register_secured_bidi_model(&state);
    state
}

fn secured_bidi_state_canary() -> Arc<AppState> {
    let mut state = make_state(Arc::new(CallbackRunner::new()));
    Arc::get_mut(&mut state)
        .expect("freshly built state has no other owners")
        .config
        .features
        .canary_override = true;
    register_secured_bidi_model(&state);
    state
}

fn pinned_bidi_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-lite-version", axum::http::HeaderValue::from_static("9"));
    headers
}

fn bidi_version_request(model: &str, version: &str) -> axum::extract::Request {
    axum::http::Request::builder()
        .method("POST")
        .uri(format!("/v2/models/{model}/{version}/bidi"))
        .version(axum::http::Version::HTTP_2)
        .header("content-type", BIDI_CONTENT_TYPE)
        .body(Body::empty())
        .unwrap()
}

fn bidi_pin_request(model: &str) -> axum::extract::Request {
    axum::http::Request::builder()
        .method("POST")
        .uri(format!("/v2/models/{model}/bidi"))
        .version(axum::http::Version::HTTP_2)
        .header("content-type", BIDI_CONTENT_TYPE)
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn h2_bidi_gates_unknown_explicit_version_behind_auth() {
    for (model, version) in [("no_such_model", "9"), ("secured_ok", "9")] {
        let err = h2_bidi_version_handler(
            State(secured_bidi_state()),
            Path((model.to_string(), version.to_string())),
            HeaderMap::new(),
            test_cx(),
            crate::http::context::HttpProtocolHint::default(),
            crate::admission::AdmissionSlot::default(),
            bidi_version_request(model, version),
        )
        .await
        .expect_err("unknown (model, version) must be rejected");
        assert!(
            matches!(err.error, AppError::Unauthorized(_)),
            "{model}/{version} must not reveal version existence, got {:?}",
            err.error
        );
    }
}

#[tokio::test]
async fn h2_bidi_gates_unknown_pin_behind_auth() {
    let err = h2_bidi_handler(
        State(secured_bidi_state_canary()),
        Path("secured_ok".to_string()),
        pinned_bidi_headers(),
        test_cx(),
        crate::http::context::HttpProtocolHint::default(),
        crate::admission::AdmissionSlot::default(),
        bidi_pin_request("secured_ok"),
    )
    .await
    .expect_err("an unknown canary pin must be rejected");
    assert!(
        matches!(err.error, AppError::Unauthorized(_)),
        "a canary pin miss must not reveal version existence, got {:?}",
        err.error
    );
}

/// PAIR worker answering Stream Open with a structured HTTPException payload.
fn spawn_structured_error_worker_bidi(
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_bidi_structured_worker_error_keeps_the_author_message() {
    let model = "bidi_sec_structured";
    let endpoint = ipc_endpoint(model);
    let _w = spawn_structured_error_worker_bidi(
        endpoint.clone(),
        r#"{"error":{"type":"invalid_request_error","message":"bad input"}}"#,
    );
    let state = ready_state(model, endpoint).await;
    state.registry.activate_version(model, "1").unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let (body_tx, resp) = start_bidi_session(model, state).await;
    drop(body_tx);
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .expect("drain body");
    let frames = decode_all_frames(&body);
    assert_eq!(frames.len(), 1, "one terminal error frame expected");
    match &frames[0].payload {
        Some(pb::bidi_chunk::Payload::Error(e)) => assert!(
            e.message.contains("bad input"),
            "structured author message must pass through, got: {}",
            e.message
        ),
        other => panic!("expected an error frame, got {other:?}"),
    }
}
