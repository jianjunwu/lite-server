// Regression tests for the unknown-model auth gate and worker stream error
// sanitization. Included inside `request_metrics_tests` so the focused test
// fixtures (secured registry, ready workers, bidi request builder) are shared.

use tokio_stream::StreamExt;

fn secured_canary_service() -> (Arc<ModelRegistry>, GrpcService) {
    use crate::registry::types::VersionStatus;
    let registry = Arc::new(ModelRegistry::new());
    for (model, status) in [
        ("secured_ready", VersionStatus::Ready),
        ("secured_notready", VersionStatus::Failed),
    ] {
        registry
            .register(
                model,
                "1",
                secured_config(),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.set_policies(model, "1", Some(secured_policies()));
        if status == VersionStatus::Ready {
            registry.mark_ready(model, "1").unwrap();
        } else {
            registry.set_status(model, "1", status).unwrap();
        }
    }
    let service =
        build_service_with_canary(registry.clone(), Arc::new(InferenceQueue::new()), true);
    (registry, service)
}

fn stream_request(model: &str, version: &str) -> Request<pb::StreamInferRequest> {
    Request::new(pb::StreamInferRequest {
        model_name: model.to_string(),
        version: version.to_string(),
        data: Bytes::from_static(b"{}"),
        headers: HashMap::new(),
        sequence_id: None,
    })
}

fn batch_request(model: &str, version: &str) -> Request<pb::BatchInferRequest> {
    Request::new(pb::BatchInferRequest {
        model_name: model.to_string(),
        version: version.to_string(),
        items: vec![Bytes::from_static(b"{}")],
        headers: HashMap::new(),
    })
}

fn decoupled_request(model: &str, version: &str) -> Request<pb::DecoupledInferRequest> {
    Request::new(pb::DecoupledInferRequest {
        model_name: model.to_string(),
        version: version.to_string(),
        data: Bytes::from_static(b"{}"),
        headers: HashMap::new(),
        sequence_id: None,
    })
}

/// An unauthenticated probe of an EXISTING model with a NONEXISTENT explicit
/// version must look exactly like the same probe of an existing version:
/// Unauthenticated, never NotFound/ServiceUnavailable. Otherwise the version
/// dimension is an existence oracle on every inference RPC.
#[tokio::test]
async fn explicit_unknown_version_gated_behind_auth_on_every_infer_path() {
    let (_, service) = secured_registry();

    let s = service
        .infer(infer_request("secured_ready", "9"))
        .await
        .unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "infer: {s}");

    let s = service
        .stream_infer(stream_request("secured_ready", "9"))
        .await
        .unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "stream: {s}");

    let s = service
        .batch_infer(batch_request("secured_ready", "9"))
        .await
        .unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "batch: {s}");

    let s = service
        .decoupled_infer(decoupled_request("secured_ready", "9"))
        .await
        .unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "decoupled: {s}");

    let s = service
        .bidi_stream(bidi_open_request(
            "secured_ready",
            "9",
            b"{}",
            HashMap::new(),
        ))
        .await
        .unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "bidi: {s}");
}

/// The `x-lite-version` pin is an explicit version in disguise: a pin to an
/// unregistered version must pass through the same auth gate, not return
/// NotFound before credentials are checked.
#[tokio::test]
async fn canary_pin_miss_gated_behind_auth_on_every_infer_path() {
    let (_, service) = secured_canary_service();

    let mut req = infer_request("secured_ready", "");
    req.metadata_mut()
        .insert("x-lite-version", "9".parse().unwrap());
    let s = service.infer(req).await.unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "infer pin: {s}");

    let mut req = stream_request("secured_ready", "");
    req.metadata_mut()
        .insert("x-lite-version", "9".parse().unwrap());
    let s = service.stream_infer(req).await.unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "stream pin: {s}");

    let mut req = batch_request("secured_ready", "");
    req.metadata_mut()
        .insert("x-lite-version", "9".parse().unwrap());
    let s = service.batch_infer(req).await.unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "batch pin: {s}");

    let mut req = decoupled_request("secured_ready", "");
    req.metadata_mut()
        .insert("x-lite-version", "9".parse().unwrap());
    let s = service.decoupled_infer(req).await.unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "decoupled pin: {s}");

    let headers = HashMap::from([("x-lite-version".to_string(), "9".to_string())]);
    let s = service
        .bidi_stream(bidi_open_request("secured_ready", "", b"{}", headers))
        .await
        .unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unauthenticated, "bidi pin: {s}");
}

/// A client holding a valid key sees the real resolution status, and auth
/// continues to run before readiness (not-ready stays Unavailable).
#[tokio::test]
async fn authenticated_clients_keep_original_resolution_and_readiness_status() {
    let (_, service) = secured_registry();

    let mut req = infer_request("secured_ready", "9");
    req.metadata_mut()
        .insert("x-api-key", "sk-a".parse().unwrap());
    let s = service.infer(req).await.unwrap_err();
    assert_eq!(s.code(), tonic::Code::NotFound, "authed missing version");

    let mut req = infer_request("secured_notready", "1");
    req.metadata_mut()
        .insert("x-api-key", "sk-a".parse().unwrap());
    let s = service.infer(req).await.unwrap_err();
    assert_eq!(s.code(), tonic::Code::Unavailable, "authed not-ready");
}

/// PAIR worker answering a stream Open with an arbitrary Error message.
fn spawn_stream_error_message_worker(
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
                let ack = pb::Response {
                    uid: req.uid,
                    ..Default::default()
                };
                let _ = s.send(ack.encode_to_vec(), 0);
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
        }
    })
}

async fn drain_stream_error(service: &GrpcService, model: &str) -> Status {
    let resp = service
        .stream_infer(stream_request(model, "1"))
        .await
        .expect("stream must open");
    let mut stream = resp.into_inner();
    let mut terminal = None;
    while let Some(item) = stream.next().await {
        if let Err(status) = item {
            terminal = Some(status);
            break;
        }
    }
    terminal.expect("stream must carry a terminal error")
}

/// An unstructured worker exception is raw internal text: it must not be
/// echoed to the client. The unary face maps it to WorkerCrashed (Internal +
/// the static public message); streaming must match.
#[tokio::test]
async fn generic_worker_stream_error_is_sanitized() {
    let model = "sec_stream_generic";
    let endpoint = metric_test_endpoint(model);
    let _w = spawn_stream_error_message_worker(endpoint.clone(), "secret internal detail");
    let service = ready_service_with_worker(model, endpoint).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let status = drain_stream_error(&service, model).await;
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(status.message(), "service temporarily unavailable");
    assert!(!status.message().contains("secret internal detail"));
}

/// A structured HTTPException is an author-authored message: it passes
/// through unchanged (with the same code mapping as the unary face).
#[tokio::test]
async fn structured_worker_stream_error_keeps_author_message() {
    let model = "sec_stream_structured";
    let endpoint = metric_test_endpoint(model);
    let _w = spawn_stream_error_message_worker(
        endpoint.clone(),
        r#"{"error":{"type":"invalid_request_error","message":"bad input"}}"#,
    );
    let service = ready_service_with_worker(model, endpoint).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let status = drain_stream_error(&service, model).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(status.message(), "[invalid_request_error] bad input");
}
