// Batch fallback and batch postprocess parity tests, split out of
// pipeline_tests.rs to keep both files under the line ratchet. Included by
// `mod tests` in pipeline.rs after pipeline_tests.rs, so the shared imports
// and helpers (`request`, `recorded`) are in scope. Python reference:
// `_handle_batch` (worker/dispatch.py).

use std::sync::atomic::{AtomicUsize, Ordering};

/// Backend without the batch capability: the runtime must run per-item
/// `predict` concurrently and keep per-item results in request order
/// (Python `has_batch_methods` fallback parity). With `gate_total > 0`
/// every predict parks until that many predicts started, so a sequential
/// implementation deadlocks instead of silently passing.
struct FallbackBatch {
    gate_total: usize,
    started: Arc<AtomicUsize>,
    gate: Arc<tokio::sync::Notify>,
    predict_calls: Arc<AtomicUsize>,
}

impl FallbackBatch {
    fn ungated() -> Self {
        Self {
            gate_total: 0,
            started: Arc::new(AtomicUsize::new(0)),
            gate: Arc::new(tokio::sync::Notify::new()),
            predict_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn gated(total: usize) -> Self {
        Self {
            gate_total: total,
            ..Self::ungated()
        }
    }
}

impl Backend for FallbackBatch {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        Ok(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        })
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        self.predict_calls.fetch_add(1, Ordering::SeqCst);
        let started = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        if self.gate_total > 0 {
            if started >= self.gate_total {
                self.gate.notify_waiters();
            } else {
                loop {
                    let notified = self.gate.notified();
                    if self.started.load(Ordering::SeqCst) >= self.gate_total {
                        break;
                    }
                    notified.await;
                }
            }
        }
        if input.get("fail").and_then(Value::as_bool).unwrap_or(false) {
            return Err(BackendError::model_error(
                422,
                "rejected",
                "item rejected",
                Default::default(),
            ));
        }
        let value = input.get("input").and_then(Value::as_i64).unwrap_or(0);
        Ok(json!({ "output": value * 2 }))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        if output.get("output").and_then(Value::as_i64) == Some(4) {
            return Err(BackendError::internal("encode rejected the item"));
        }
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// Backend with the batch capability and a working native implementation.
/// `predict` (the unary stage) must never run on the native batch path.
struct NativeBatch {
    predict_calls: Arc<AtomicUsize>,
}

impl NativeBatch {
    fn new() -> Self {
        Self {
            predict_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Backend for NativeBatch {
    type Input = Value;
    type Output = Value;
    type BatchedInput = Vec<Value>;
    type BatchedOutput = Vec<Value>;
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        Ok(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        })
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        self.predict_calls.fetch_add(1, Ordering::SeqCst);
        Ok(input)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }

    async fn batch(
        &self,
        inputs: Vec<Self::Input>,
        _ctx: &BatchContext<'_>,
    ) -> Result<Self::BatchedInput, BackendError> {
        Ok(inputs)
    }

    async fn predict_batch(
        &self,
        input: Self::BatchedInput,
        _ctx: &BatchContext<'_>,
    ) -> Result<Self::BatchedOutput, BackendError> {
        Ok(input
            .into_iter()
            .map(|item| {
                let value = item.get("input").and_then(Value::as_i64).unwrap_or(0);
                json!({ "output": value * 2, "batched": true })
            })
            .collect())
    }

    async fn unbatch(
        &self,
        output: Self::BatchedOutput,
        _ctx: &BatchContext<'_>,
    ) -> Result<Vec<Self::Output>, BackendError> {
        Ok(output)
    }
}

/// Advertised-but-broken batch: the capability is declared but the batch
/// methods keep the unsupported defaults. The failure must surface — the
/// runtime must not hide it behind the per-item fallback.
struct BrokenBatch {
    predict_calls: Arc<AtomicUsize>,
}

impl Backend for BrokenBatch {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        Ok(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        })
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        self.predict_calls.fetch_add(1, Ordering::SeqCst);
        Ok(input)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// Records the per-item postprocess chain; can short-circuit or fail
/// `after_predict` for one chosen output value, and can arm a `map_error`
/// replacement to prove batch discards it.
struct BatchHook<B: Backend<Output = Value>> {
    events: Arc<Mutex<Vec<String>>>,
    respond_on: Option<i64>,
    fail_on: Option<i64>,
    override_body: Option<Value>,
    _backend: std::marker::PhantomData<B>,
}

fn batch_hook<B: Backend<Output = Value>>(
    events: &Arc<Mutex<Vec<String>>>,
    respond_on: Option<i64>,
    fail_on: Option<i64>,
    override_body: Option<Value>,
) -> Arc<BatchHook<B>> {
    Arc::new(BatchHook {
        events: Arc::clone(events),
        respond_on,
        fail_on,
        override_body,
        _backend: std::marker::PhantomData,
    })
}

#[async_trait::async_trait]
impl<B: Backend<Output = Value>> Callback<B> for BatchHook<B> {
    async fn after_predict(
        &self,
        output: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        let value = output.get("output").and_then(Value::as_i64).unwrap_or(-1);
        self.events.lock().unwrap().push(format!("after_predict:{value}"));
        if self.fail_on == Some(value) {
            return Err(BackendError::internal("after_predict rejected the item"));
        }
        if self.respond_on == Some(value) {
            let response = WorkerResponse::json(&json!({"early": value}))
                .map_err(|error| BackendError::internal(error.to_string()))?;
            return Ok(CallbackFlow::Respond(response));
        }
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        _ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        self.events.lock().unwrap().push("after_encode_response".to_string());
        response.headers.insert("x-encoded", "1");
        Ok(())
    }

    async fn on_error(&self, _ctx: &RequestContext, _error: &BackendError) {
        self.events.lock().unwrap().push("on_error".to_string());
    }

    async fn map_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        let Some(body) = &self.override_body else {
            return Ok(None);
        };
        self.events.lock().unwrap().push("map_error".to_string());
        WorkerResponse::json(body)
            .map(Some)
            .map_err(|error| BackendError::internal(error.to_string()))
    }
}

fn batch_requests(payloads: Vec<Value>) -> Vec<InboundRequest> {
    payloads.into_iter().map(request).collect()
}

fn ok_body(result: &Result<WorkerResponse, BackendError>) -> Value {
    let response = result.as_ref().expect("item must succeed");
    serde_json::from_slice(&response.data).unwrap()
}

#[tokio::test]
async fn fallback_predicts_each_item_and_keeps_result_order() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let backend = FallbackBatch::ungated();
    let callbacks: Vec<Arc<dyn Callback<FallbackBatch>>> =
        vec![batch_hook(&events, None, None, None)];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![RequestContext::default(), RequestContext::default(), RequestContext::default()];

    let results = pipeline
        .run_batch(
            batch_requests(vec![
                json!({"input": 1}),
                json!({"input": 2, "fail": true}),
                json!({"input": 3}),
            ]),
            &mut ctxs,
        )
        .await;

    assert_eq!(ok_body(&results[0]), json!({"output": 2}));
    let error = results[1].as_ref().unwrap_err();
    assert_eq!(error.status_code(), Some(422));
    assert_eq!(error.message(), "item rejected");
    assert_eq!(ok_body(&results[2]), json!({"output": 6}));
    assert_eq!(
        recorded(&events),
        vec!["on_error", "after_predict:2", "after_encode_response", "after_predict:6", "after_encode_response"],
        "one on_error for the failed item, then postprocess per surviving item (Python order)"
    );
}

#[tokio::test]
async fn fallback_runs_the_item_predicts_concurrently() {
    let backend = FallbackBatch::gated(3);
    let callbacks: Vec<Arc<dyn Callback<FallbackBatch>>> = Vec::new();
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![RequestContext::default(), RequestContext::default(), RequestContext::default()];

    let results = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        pipeline.run_batch(
            batch_requests(vec![
                json!({"input": 1}),
                json!({"input": 3}),
                json!({"input": 5}),
            ]),
            &mut ctxs,
        ),
    )
    .await
    .expect("gated predicts must all start before any finishes (concurrent fallback)");

    assert_eq!(ok_body(&results[0]), json!({"output": 2}));
    assert_eq!(ok_body(&results[1]), json!({"output": 6}));
    assert_eq!(ok_body(&results[2]), json!({"output": 10}));
}

#[tokio::test]
async fn fallback_discards_map_error_replacements() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let backend = FallbackBatch::ungated();
    let callbacks: Vec<Arc<dyn Callback<FallbackBatch>>> = vec![batch_hook(
        &events,
        None,
        None,
        Some(json!({"custom": "batch"})),
    )];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![RequestContext::default()];

    let results = pipeline
        .run_batch(batch_requests(vec![json!({"input": 1, "fail": true})]), &mut ctxs)
        .await;

    let error = results[0].as_ref().unwrap_err();
    assert_eq!(
        error.status_code(),
        Some(422),
        "Python parity: the map_error replacement is observed but discarded for batch items"
    );
    assert_eq!(recorded(&events), vec!["on_error", "map_error"]);
}

#[tokio::test]
async fn fallback_item_encode_error_fails_only_that_item() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let backend = FallbackBatch::ungated();
    let callbacks: Vec<Arc<dyn Callback<FallbackBatch>>> =
        vec![batch_hook(&events, None, None, None)];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![RequestContext::default(), RequestContext::default()];

    let results = pipeline
        .run_batch(
            batch_requests(vec![json!({"input": 2}), json!({"input": 1})]),
            &mut ctxs,
        )
        .await;

    let error = results[0].as_ref().unwrap_err();
    assert_eq!(error.message(), "encode rejected the item");
    assert_eq!(ok_body(&results[1]), json!({"output": 2}));
    assert_eq!(
        recorded(&events),
        vec!["after_predict:4", "on_error", "after_predict:2", "after_encode_response"]
    );
}

#[tokio::test]
async fn native_batch_runs_the_post_predict_chain_per_item() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let backend = NativeBatch::new();
    let callbacks: Vec<Arc<dyn Callback<NativeBatch>>> =
        vec![batch_hook(&events, None, None, None)];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![RequestContext::default(), RequestContext::default()];

    let results = pipeline
        .run_batch(
            batch_requests(vec![json!({"input": 1}), json!({"input": 2})]),
            &mut ctxs,
        )
        .await;

    assert_eq!(ok_body(&results[0]), json!({"output": 2, "batched": true}));
    assert_eq!(ok_body(&results[1]), json!({"output": 4, "batched": true}));
    for result in &results {
        let response = result.as_ref().unwrap();
        assert_eq!(
            response.headers.get("x-encoded"),
            Some("1"),
            "after_encode_response must run for every native batch item"
        );
    }
    assert_eq!(
        recorded(&events),
        vec![
            "after_predict:2",
            "after_encode_response",
            "after_predict:4",
            "after_encode_response",
        ],
        "Python parity: after_predict -> encode -> after_encode_response per item"
    );
    assert_eq!(
        backend.predict_calls.load(Ordering::SeqCst),
        0,
        "the native path never runs the unary predict stage"
    );
}

#[tokio::test]
async fn native_batch_after_predict_respond_ships_the_early_item() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let backend = NativeBatch::new();
    let callbacks: Vec<Arc<dyn Callback<NativeBatch>>> =
        vec![batch_hook(&events, Some(4), None, None)];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![
        RequestContext::default(),
        RequestContext::default(),
        RequestContext::default(),
    ];

    let results = pipeline
        .run_batch(
            batch_requests(vec![
                json!({"input": 1}),
                json!({"input": 2}),
                json!({"input": 3}),
            ]),
            &mut ctxs,
        )
        .await;

    assert_eq!(ok_body(&results[0]), json!({"output": 2, "batched": true}));
    assert_eq!(
        ok_body(&results[1]),
        json!({"early": 4}),
        "an after_predict short-circuit is the item's response"
    );
    assert_eq!(ok_body(&results[2]), json!({"output": 6, "batched": true}));
    assert_eq!(
        recorded(&events),
        vec![
            "after_predict:2",
            "after_encode_response",
            "after_predict:4",
            "after_predict:6",
            "after_encode_response",
        ],
        "the early item skips encode and after_encode_response"
    );
}

#[tokio::test]
async fn native_batch_discards_map_error_replacements() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let backend = NativeBatch::new();
    let callbacks: Vec<Arc<dyn Callback<NativeBatch>>> = vec![batch_hook(
        &events,
        None,
        Some(4),
        Some(json!({"custom": "native"})),
    )];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![RequestContext::default(), RequestContext::default()];

    let results = pipeline
        .run_batch(
            batch_requests(vec![json!({"input": 1}), json!({"input": 2})]),
            &mut ctxs,
        )
        .await;

    assert_eq!(ok_body(&results[0]), json!({"output": 2, "batched": true}));
    let error = results[1].as_ref().unwrap_err();
    assert_eq!(
        error.message(),
        "after_predict rejected the item",
        "Python parity: the map_error replacement is observed but discarded for batch items"
    );
    assert_eq!(
        recorded(&events),
        vec![
            "after_predict:2",
            "after_encode_response",
            "after_predict:4",
            "on_error",
            "map_error",
        ]
    );
}

#[tokio::test]
async fn advertised_but_broken_batch_never_falls_back() {
    let backend = BrokenBatch {
        predict_calls: Arc::new(AtomicUsize::new(0)),
    };
    let callbacks: Vec<Arc<dyn Callback<BrokenBatch>>> = Vec::new();
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctxs = vec![RequestContext::default(), RequestContext::default()];

    let results = pipeline
        .run_batch(
            batch_requests(vec![json!({"input": 1}), json!({"input": 2})]),
            &mut ctxs,
        )
        .await;

    for result in &results {
        let error = result.as_ref().unwrap_err();
        assert_eq!(error.status_code(), Some(501));
        assert!(
            error.message().contains("batch"),
            "the unsupported batch failure surfaces: {error}"
        );
    }
    assert_eq!(
        backend.predict_calls.load(Ordering::SeqCst),
        0,
        "an advertised-but-broken batch implementation must not be hidden by the fallback"
    );
}
