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

#[tokio::test(flavor = "current_thread")]
async fn should_return_unavailable_and_record_5xx_when_queue_full() {
    let model = "met_full";
    let registry = Arc::new(ModelRegistry::new());
    registry
        .register(
            model,
            "1",
            test_config(2, 3600.0, 1),
            ModelType::LitAPI,
            std::env::temp_dir(),
        )
        .unwrap();
    registry.mark_ready(model, "1").unwrap();
    let queue = Arc::new(InferenceQueue::new());
    queue.register_model(
        model,
        "1",
        &test_config(2, 3600.0, 1),
        vec![],
        vec![],
        Arc::new(OutlierState::new(0)),
        None,
    );
    let service = build_service(registry, queue.clone());

    // Pre-fill the queue (capacity 1). current_thread runtime with no
    // intervening yield: the collector task never runs, so the channel
    // stays full and the next submit deterministically gets Full.
    let (filler_tx, _filler_rx) = oneshot::channel();
    queue
        .try_submit(
            model,
            "1",
            crate::inference_queue::QueueItem {
                uid: "filler".to_string(),
                data: Bytes::new(),
                meta: None,
                response_tx: filler_tx,
                inflight_guard: None,
                enqueued_at: Instant::now(),
                is_warmup: false,
                queue_depth_guard: None,
                request_span: None,
                cancellation: None,
                sequence_reservation: None,
            },
        )
        .unwrap();

    let counter = REQUESTS_TOTAL.with_label_values(&[model, "1", "5xx"]);
    let before = counter.get();

    let err = service.infer(infer_request(model, "1")).await.unwrap_err();
    assert_eq!(
        err.code(),
        tonic::Code::Unavailable,
        "queue-full must be Unavailable (ResourceExhausted 专给限流)"
    );
    assert_eq!(
        counter.get(),
        before + 1.0,
        "queue-full must record one 5xx request"
    );
    assert_eq!(
        err.metadata()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("1"),
        "queue-full/load-shedding must carry retry-after metadata"
    );
}

    // ===== handler tracing span =====

    /// The handler creates an `inference` span whose fields match the HTTP
    /// info_span! (model/version/request_id). A span-recording Layer is
    /// set_default on a dedicated thread with its own current_thread runtime —
    /// block_on polls on the same thread that holds the guard, so span creation
    /// necessarily goes through that thread's scoped subscriber. tracing-test
    /// was the suggested approach, but its attribute macro does not inject
    /// `logs` on this toolchain, so an equivalent approach is used.
    ///
    /// Parallel-suite stability: tracing's callsite interest is a process-global
    /// cache. When only ≤1 dispatch has ever been registered process-wide, the
    /// `has_just_one` fast path applies — the first thread to execute this
    /// callsite with NO subscriber (e.g. another parallel test's tokio worker)
    /// caches the interest as NEVER via NoSubscriber, after which every thread's
    /// `info_span!` macro short-circuits to `Span::none()` and the scoped
    /// subscriber is never consulted (this previously caused ~50% false
    /// negatives in this test). Fix: keep two live dispatches (anchor +
    /// recorder) so the fast path is permanently disabled — any subsequent
    /// interest rebuild then includes this test's dispatch (the default Layer
    /// votes always, and merging differing votes yields at least SOMETIMES), and
    /// the full rebuild triggered by `Dispatch::new` repairs a cache poisoned
    /// before the test started. The anchor must outlive join (interest only
    /// counts live dispatches).
    #[test]
    fn should_create_inference_span_with_fields() {
        use std::sync::{Arc, Mutex};
        use tracing::field::Visit;
        use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

        #[derive(Default)]
        struct FieldCollector(Vec<(String, String)>);
        impl Visit for FieldCollector {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0
                    .push((field.name().to_string(), format!("{:?}", value)));
            }
        }

        type Recorded = Arc<Mutex<Vec<(String, Vec<(String, String)>)>>>;
        type Declared = Arc<Mutex<Vec<String>>>;
        struct SpanLayer(Recorded, Declared);
        impl<S: tracing::Subscriber> Layer<S> for SpanLayer {
            fn on_new_span(
                &self,
                attrs: &tracing::span::Attributes<'_>,
                _id: &tracing::span::Id,
                _ctx: Context<'_, S>,
            ) {
                let mut collector = FieldCollector::default();
                attrs.record(&mut collector);
                self.0
                    .lock()
                    .unwrap()
                    .push((attrs.metadata().name().to_string(), collector.0));
                // Declared field names include `Empty` fields (the GenAI usage
                // slots), which the value visitor never sees.
                let mut names: Vec<String> = attrs
                    .metadata()
                    .fields()
                    .iter()
                    .map(|f| f.name().to_string())
                    .collect();
                self.1.lock().unwrap().append(&mut names);
            }
        }

        let recorded: Recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_thread = recorded.clone();
        let declared: Declared = Arc::new(Mutex::new(Vec::new()));
        let declared_thread = declared.clone();
        // See the doc comment above: both dispatches are registered before the
        // handler runs, ensuring `has_just_one` is false and the cache has been
        // rebuilt with this test's always vote.
        let _anchor = tracing::Dispatch::new(tracing_subscriber::registry().with(SpanLayer(
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Vec::new())),
        )));
        let recording = tracing::Dispatch::new(
            tracing_subscriber::registry().with(SpanLayer(recorded_thread, declared_thread)),
        );
        testkit::test_tracing::ensure_always_on_subscriber();
        let handle = std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&recording);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let service = build_service(
                    Arc::new(ModelRegistry::new()),
                    Arc::new(InferenceQueue::new()),
                );
                let mut req = infer_request("span_404", "");
                req.metadata_mut()
                    .insert("x-client-request-id", "span-rid".parse().unwrap());
                let _ = service.infer(req).await;
            });
        });
        handle.join().expect("span test thread must not panic");

        let spans = recorded.lock().unwrap();
        let inference = spans
            .iter()
            .find(|(name, _)| name == "inference")
            .expect("inference span must be created");
        let field = |key: &str| -> String {
            inference
                .1
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        assert!(
            field("model").contains("span_404"),
            "span model field: {:?}",
            inference.1
        );
        assert!(
            field("request_id").contains("span-rid"),
            "span request_id field: {:?}",
            inference.1
        );
        // OTel GenAI semconv attributes (same keys as the HTTP inference
        // span): operation, models, and the two usage slots.
        assert!(
            field("gen_ai.operation.name").contains("infer"),
            "span gen_ai.operation.name field: {:?}",
            inference.1
        );
        assert!(
            field("gen_ai.request.model").contains("span_404"),
            "span gen_ai.request.model field: {:?}",
            inference.1
        );
        assert!(
            field("gen_ai.response.model").contains("auto"),
            "span gen_ai.response.model field: {:?}",
            inference.1
        );
        let names = declared.lock().unwrap();
        for key in ["gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens"] {
            assert!(
                names.iter().any(|n| n == key),
                "span must declare {key}: {names:?}"
            );
        }
    }
