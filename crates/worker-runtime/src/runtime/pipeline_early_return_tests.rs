// Stage-level early-return tests: `Backend::decode_request` and
// `Backend::predict` can return `StageOutcome::Early`, which ships that
// response and skips the remaining stages and hooks. Python reference:
// `Pipeline._stage` / `run_single` in pipeline.py, and
// python/tests/test_inference_early_return.py.

use worker_sdk::metrics::MetricKind;

/// Records hook invocations and offers a decode-stage early response.
struct StageEcho {
    decode_calls: AtomicUsize,
    predict_calls: AtomicUsize,
    encode_calls: AtomicUsize,
    /// Reported before a predict-stage early return, proving model metrics
    /// still reach the response.
    gauge: Option<worker_sdk::MetricId>,
}

impl Default for StageEcho {
    fn default() -> Self {
        Self {
            decode_calls: AtomicUsize::new(0),
            predict_calls: AtomicUsize::new(0),
            encode_calls: AtomicUsize::new(0),
            gauge: None,
        }
    }
}

fn early_decode_response() -> WorkerResponse {
    WorkerResponse::json(&json!({"early": "decode_request"}))
        .expect("decode early response")
        .with_header("x-early-return", "decode_request")
        .with_header("x-explicit", "stage")
}

fn early_predict_response() -> WorkerResponse {
    WorkerResponse::html("<h1>rejected</h1>")
        .with_status(422)
        .with_header("x-early-return", "predict")
        .with_header("x-explicit", "stage")
}

impl Backend for StageEcho {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet::none();

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        self.decode_calls.fetch_add(1, Ordering::SeqCst);
        let value = match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        };
        if value.get("decode_early").is_some() {
            return Ok(StageOutcome::Early(early_decode_response()));
        }
        Ok(StageOutcome::Value(value))
    }

    async fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        self.predict_calls.fetch_add(1, Ordering::SeqCst);
        if input.get("predict_early").is_some() {
            if let Some(gauge) = self.gauge {
                ctx.metrics.report_metric(gauge, 3.0);
            }
            return Ok(StageOutcome::Early(early_predict_response()));
        }
        Ok(StageOutcome::Value(input))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        self.encode_calls.fetch_add(1, Ordering::SeqCst);
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }

    fn stream_predict<'a>(
        &'a self,
        _input: Self::Input,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        Box::pin(futures::stream::iter(vec![Ok(json!({"chunk": 0}))]))
    }
}

/// Records the hook order, tags a ctx header in `before_decode_request`, and
/// counts the per-output hooks so a skipped stage is observable.
struct StageRecorder {
    events: Arc<Mutex<Vec<&'static str>>>,
    after_predict_calls: Arc<AtomicUsize>,
    after_encode_calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Callback<StageEcho> for StageRecorder {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("before_decode_request");
        ctx.response_headers
            .insert("x-ctx".to_string(), "callback".to_string());
        ctx.response_headers
            .insert("x-explicit".to_string(), "callback".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn after_decode_request(
        &self,
        _input: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("after_decode_request");
        Ok(CallbackFlow::Continue)
    }

    async fn after_predict(
        &self,
        _output: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("after_predict");
        self.after_predict_calls.fetch_add(1, Ordering::SeqCst);
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        _response: &mut WorkerResponse,
        _ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        self.events.lock().unwrap().push("after_encode_response");
        self.after_encode_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn on_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.events.lock().unwrap().push("on_error");
        Ok(None)
    }

    async fn on_stream_close(&self, _ctx: &RequestContext, reason: StreamCloseReason) {
        let event = match reason {
            StreamCloseReason::Done => "close_done",
            StreamCloseReason::Cancel => "close_cancel",
            StreamCloseReason::Error
            | StreamCloseReason::Deadline
            | StreamCloseReason::Idle
            | StreamCloseReason::WorkerEof => "close_error",
        };
        self.events.lock().unwrap().push(event);
    }
}

struct Harness {
    backend: StageEcho,
    callbacks: Vec<Arc<dyn Callback<StageEcho>>>,
    metrics: MetricsHandle,
}

fn seen(events: &Arc<Mutex<Vec<&'static str>>>) -> Vec<&'static str> {
    events.lock().unwrap().clone()
}

#[tokio::test]
async fn decode_stage_early_skips_the_rest_of_the_pipeline() {
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let h = Harness {
        backend: StageEcho::default(),
        callbacks: vec![Arc::new(StageRecorder {
            events: Arc::clone(&events),
            after_predict_calls: Arc::new(AtomicUsize::new(0)),
            after_encode_calls: Arc::new(AtomicUsize::new(0)),
        })],
        metrics: MetricsHandle::new(),
    };
    let pipeline = Pipeline::new(&h.backend, &h.callbacks, &h.metrics);
    let mut ctx = RequestContext {
        metrics: h.metrics.clone(),
        ..RequestContext::default()
    };

    let response = pipeline
        .run_unary(request(json!({"decode_early": true})), &mut ctx)
        .await
        .expect("decode early");

    let body: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(body, json!({"early": "decode_request"}));
    assert_eq!(response.headers.get("x-explicit"), Some("stage"));
    assert_eq!(
        response.headers.get("x-ctx"),
        Some("callback"),
        "ctx headers merge into the early response"
    );
    assert_eq!(seen(&events), vec!["before_decode_request"]);
    assert_eq!(h.backend.decode_calls.load(Ordering::SeqCst), 1);
    assert_eq!(h.backend.predict_calls.load(Ordering::SeqCst), 0);
    assert_eq!(h.backend.encode_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn predict_stage_early_keeps_status_and_media_type() {
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let h = Harness {
        backend: StageEcho::default(),
        callbacks: vec![Arc::new(StageRecorder {
            events: Arc::clone(&events),
            after_predict_calls: Arc::new(AtomicUsize::new(0)),
            after_encode_calls: Arc::new(AtomicUsize::new(0)),
        })],
        metrics: MetricsHandle::new(),
    };
    let pipeline = Pipeline::new(&h.backend, &h.callbacks, &h.metrics);
    let mut ctx = RequestContext {
        metrics: h.metrics.clone(),
        ..RequestContext::default()
    };

    let response = pipeline
        .run_unary(request(json!({"predict_early": true})), &mut ctx)
        .await
        .expect("predict early");

    assert_eq!(response.status_code, 422);
    assert_eq!(response.media_type.as_deref(), Some("text/html"));
    assert_eq!(response.content.as_ref(), b"<h1>rejected</h1>");
    assert_eq!(response.headers.get("x-explicit"), Some("stage"));
    assert_eq!(
        response.headers.get("x-ctx"),
        Some("callback"),
        "ctx headers merge into the early response"
    );
    assert_eq!(
        seen(&events),
        vec!["before_decode_request", "after_decode_request"],
        "after_predict and after_encode_response are skipped"
    );
    assert_eq!(h.backend.predict_calls.load(Ordering::SeqCst), 1);
    assert_eq!(h.backend.encode_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn early_return_never_fires_on_error() {
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let h = Harness {
        backend: StageEcho::default(),
        callbacks: vec![Arc::new(StageRecorder {
            events: Arc::clone(&events),
            after_predict_calls: Arc::new(AtomicUsize::new(0)),
            after_encode_calls: Arc::new(AtomicUsize::new(0)),
        })],
        metrics: MetricsHandle::new(),
    };
    let pipeline = Pipeline::new(&h.backend, &h.callbacks, &h.metrics);
    let mut ctx = RequestContext {
        metrics: h.metrics.clone(),
        ..RequestContext::default()
    };

    pipeline
        .run_unary(request(json!({"predict_early": true})), &mut ctx)
        .await
        .expect("early is a success");

    assert!(
        !seen(&events).contains(&"on_error"),
        "an early return is not an error"
    );
}

#[tokio::test]
async fn stream_decode_early_ships_one_chunk_and_closes_done() {
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let h = Harness {
        backend: StageEcho::default(),
        callbacks: vec![Arc::new(StageRecorder {
            events: Arc::clone(&events),
            after_predict_calls: Arc::new(AtomicUsize::new(0)),
            after_encode_calls: Arc::new(AtomicUsize::new(0)),
        })],
        metrics: MetricsHandle::new(),
    };
    let pipeline = Pipeline::new(&h.backend, &h.callbacks, &h.metrics);
    let mut ctx = RequestContext {
        metrics: h.metrics.clone(),
        ..RequestContext::default()
    };
    let mut chunks = Vec::new();

    let outcome = pipeline
        .run_stream(request(json!({"decode_early": true})), &mut ctx, |chunk| {
            chunks.push(chunk)
        })
        .await
        .expect("stream decode early");

    assert!(matches!(outcome.termination, StreamTermination::Done));
    assert_eq!(outcome.tokens_generated, 0, "an open-time early reports no tokens");
    assert_eq!(chunks.len(), 1);
    let body: Value = serde_json::from_slice(&chunks[0].content).unwrap();
    assert_eq!(body, json!({"early": "decode_request"}));
    assert_eq!(
        chunks[0].headers.get("x-ctx"),
        Some("callback"),
        "ctx headers merge into the early chunk"
    );
    assert_eq!(
        seen(&events),
        vec!["before_decode_request", "close_done"]
    );
}

#[tokio::test]
async fn batch_decode_early_only_short_circuits_that_item() {
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let h = Harness {
        backend: StageEcho::default(),
        callbacks: vec![Arc::new(StageRecorder {
            events: Arc::clone(&events),
            after_predict_calls: Arc::new(AtomicUsize::new(0)),
            after_encode_calls: Arc::new(AtomicUsize::new(0)),
        })],
        metrics: MetricsHandle::new(),
    };
    let pipeline = Pipeline::new(&h.backend, &h.callbacks, &h.metrics);
    let mut ctxs = [RequestContext::default(), RequestContext::default()];

    let results = pipeline
        .run_batch(
            vec![
                request(json!({"decode_early": true})),
                request(json!({"input": 2})),
            ],
            &mut ctxs,
        )
        .await;

    let early: Value = serde_json::from_slice(&results[0].as_ref().unwrap().content).unwrap();
    assert_eq!(early, json!({"early": "decode_request"}));
    let normal: Value = serde_json::from_slice(&results[1].as_ref().unwrap().content).unwrap();
    assert_eq!(normal, json!({"input": 2}));
    assert_eq!(
        results[0].as_ref().unwrap().headers.get("x-ctx"),
        None,
        "batch items keep only their explicit headers (Python `_handle_batch`)"
    );
}

#[tokio::test]
async fn batch_predict_early_is_final_and_skips_postprocess() {
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let after_predict_calls = Arc::new(AtomicUsize::new(0));
    let after_encode_calls = Arc::new(AtomicUsize::new(0));
    let h = Harness {
        backend: StageEcho::default(),
        callbacks: vec![Arc::new(StageRecorder {
            events: Arc::clone(&events),
            after_predict_calls: Arc::clone(&after_predict_calls),
            after_encode_calls: Arc::clone(&after_encode_calls),
        })],
        metrics: MetricsHandle::new(),
    };
    let pipeline = Pipeline::new(&h.backend, &h.callbacks, &h.metrics);
    let mut ctxs = [RequestContext::default(), RequestContext::default()];

    let results = pipeline
        .run_batch(
            vec![
                request(json!({"predict_early": true})),
                request(json!({"input": 2})),
            ],
            &mut ctxs,
        )
        .await;

    let early = results[0].as_ref().unwrap();
    assert_eq!(early.status_code, 422);
    assert_eq!(early.media_type.as_deref(), Some("text/html"));
    assert_eq!(early.headers.get("x-explicit"), Some("stage"));
    assert_eq!(
        early.headers.get("x-ctx"),
        None,
        "batch predict early keeps only its own headers (Python parity)"
    );
    let normal: Value = serde_json::from_slice(&results[1].as_ref().unwrap().content).unwrap();
    assert_eq!(normal, json!({"input": 2}));
    assert_eq!(
        after_predict_calls.load(Ordering::SeqCst),
        1,
        "only the normal item reaches after_predict"
    );
    assert_eq!(
        after_encode_calls.load(Ordering::SeqCst),
        1,
        "only the normal item reaches encode"
    );
}

#[tokio::test]
async fn model_metrics_survive_a_predict_stage_early() {
    let metrics = MetricsHandle::new();
    let gauge = metrics.register_metric("my_gauge", MetricKind::Gauge);
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let h = Harness {
        backend: StageEcho {
            gauge: Some(gauge),
            ..StageEcho::default()
        },
        callbacks: vec![Arc::new(StageRecorder {
            events: Arc::clone(&events),
            after_predict_calls: Arc::new(AtomicUsize::new(0)),
            after_encode_calls: Arc::new(AtomicUsize::new(0)),
        })],
        metrics: metrics.clone(),
    };
    let pipeline = Pipeline::new(&h.backend, &h.callbacks, &h.metrics);
    let mut ctx = RequestContext {
        metrics: metrics.clone(),
        ..RequestContext::default()
    };

    pipeline
        .run_unary(request(json!({"predict_early": true})), &mut ctx)
        .await
        .expect("predict early");

    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.gauges.len(), 1);
    assert!((snapshot.gauges[0].1 - 3.0).abs() < 1e-9);
}
