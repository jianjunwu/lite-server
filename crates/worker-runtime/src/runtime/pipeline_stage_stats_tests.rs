// ctx.stage / ctx.stream_stats parity tests, split out to keep the sibling
// test files under the line ratchet. Included by `mod tests` in pipeline.rs
// after pipeline_tests.rs, so the shared imports and helpers (`request`,
// `recorded`, `chunk_hook`, `error_mapper`) are in scope. Python reference:
// `Pipeline.preprocess/predict_value/postprocess/batch_predict`
// (pipeline.py) and `_consume_stream` (worker/streaming.py).

use worker_sdk::context::{PipelineStage, StreamStatsSnapshot};

/// Backend that logs the ctx stage at every stage method, so the tests can
/// assert the tag lands before the backend call (Python sets `ctx.stage`
/// before invoking the stage, and `on_error` reads it after a failure).
struct StageBackend {
    log: Arc<Mutex<Vec<String>>>,
}

impl StageBackend {
    fn new() -> (Self, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                log: Arc::clone(&log),
            },
            log,
        )
    }

    fn log(&self, what: &str, ctx: &RequestContext) {
        let stage = ctx.stage.map(PipelineStage::as_str).unwrap_or("none");
        self.log.lock().unwrap().push(format!("{what}:{stage}"));
    }
}

impl Backend for StageBackend {
    type Input = Value;
    type Output = Value;
    type BatchedInput = Vec<Value>;
    type BatchedOutput = Vec<Value>;
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        stream: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        self.log("decode_request", ctx);
        let InboundPayload::Json(value) = request.payload else {
            return Ok(StageOutcome::Value(Value::Null));
        };
        if value
            .get("decode_fail")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Err(BackendError::bad_request("decode rejected"));
        }
        Ok(StageOutcome::Value(value))
    }

    async fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        self.log("predict", ctx);
        if input.get("fail").and_then(Value::as_bool).unwrap_or(false) {
            return Err(BackendError::model_error(422, "rejected by model").with_code("rejected"));
        }
        Ok(StageOutcome::Value(input))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        self.log("encode_response", ctx);
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }

    fn stream_predict<'a>(
        &'a self,
        input: Self::Input,
        ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        self.log("stream", ctx);
        self.log
            .lock()
            .unwrap()
            .push(format!("stream_stats:{}", ctx.stream_stats.is_some()));
        let chunks = input.get("chunks").and_then(Value::as_i64).unwrap_or(1);
        let mut items: Vec<Result<Value, BackendError>> = (0..chunks)
            .map(|index| Ok(json!({ "chunk": index })))
            .collect();
        if input
            .get("stream_fail")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            items.push(Err(BackendError::unavailable("stream backend failed")));
        }
        Box::pin(futures::stream::iter(items))
    }

    async fn batch(
        &self,
        inputs: Vec<Self::Input>,
        ctx: &BatchContext<'_>,
    ) -> Result<Self::BatchedInput, BackendError> {
        for request_ctx in ctx.requests {
            self.log("batch", request_ctx);
        }
        Ok(inputs)
    }

    async fn predict_batch(
        &self,
        input: Self::BatchedInput,
        ctx: &BatchContext<'_>,
    ) -> Result<Self::BatchedOutput, BackendError> {
        for request_ctx in ctx.requests {
            self.log("predict_batch", request_ctx);
        }
        if input
            .iter()
            .any(|item| item.get("fail").and_then(Value::as_bool).unwrap_or(false))
        {
            return Err(BackendError::internal("batch rejected"));
        }
        Ok(input)
    }

    async fn unbatch(
        &self,
        output: Self::BatchedOutput,
        _ctx: &BatchContext<'_>,
    ) -> Result<Vec<Self::Output>, BackendError> {
        Ok(output)
    }
}

/// Records the stage tag at every hook and the stream-close stats, so the
/// tests compare exactly what a Python callback would read off `ctx`.
struct StageProbe {
    events: Arc<Mutex<Vec<String>>>,
}

impl StageProbe {
    fn new() -> (Arc<Self>, Arc<Mutex<Vec<String>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        (
            Arc::new(Self {
                events: Arc::clone(&events),
            }),
            events,
        )
    }

    fn push(&self, what: &str, ctx: &RequestContext) {
        let stage = ctx.stage.map(PipelineStage::as_str).unwrap_or("none");
        self.events.lock().unwrap().push(format!("{what}:{stage}"));
    }
}

#[async_trait::async_trait]
impl Callback<StageBackend> for StageProbe {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.push("before_decode_request", ctx);
        Ok(CallbackFlow::Continue)
    }

    async fn after_decode_request(
        &self,
        _input: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.push("after_decode_request", ctx);
        Ok(CallbackFlow::Continue)
    }

    async fn after_predict(
        &self,
        _output: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.push("after_predict", ctx);
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        _response: &mut WorkerResponse,
        ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        self.push("after_encode_response", ctx);
        Ok(())
    }

    async fn on_error(
        &self,
        ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.push("on_error", ctx);
        Ok(None)
    }

    async fn on_stream_close(&self, ctx: &RequestContext, reason: StreamCloseReason) {
        let stats = ctx
            .stream_stats
            .as_ref()
            .map(|stats| {
                let snapshot = stats.snapshot();
                format!("{}:{}", snapshot.chunks, snapshot.bytes)
            })
            .unwrap_or_else(|| "none".to_string());
        self.events
            .lock()
            .unwrap()
            .push(format!("close:{reason:?}:{stats}"));
    }
}

#[tokio::test]
async fn unary_tags_each_stage_before_it_runs() {
    let (backend, log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    pipeline
        .run_unary(request(json!({"input": 21})), &mut ctx)
        .await
        .expect("unary");

    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "decode_request:decode_request",
            "predict:predict",
            "encode_response:encode_response",
        ],
        "the stage tag lands before each backend stage (Python preprocess/\
         predict_value/postprocess parity)"
    );
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
        ],
        "hooks observe the stage of the pipeline half they run in"
    );
}

#[tokio::test]
async fn unary_error_hooks_see_the_failing_stage() {
    let (backend, _log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);

    let mut ctx = RequestContext::default();
    pipeline
        .run_unary(request(json!({"fail": true})), &mut ctx)
        .await
        .unwrap_err();
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "on_error:predict".to_string(),
        ],
        "a predict failure reports the predict stage (Python ctx.stage parity)"
    );

    events.lock().unwrap().clear();
    let mut ctx = RequestContext::default();
    pipeline
        .run_unary(request(json!({"decode_fail": true})), &mut ctx)
        .await
        .unwrap_err();
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request",
            "on_error:decode_request"
        ],
        "a decode failure reports the decode stage"
    );
}

#[tokio::test]
async fn native_batch_tags_batch_predict_then_encode() {
    let (backend, log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let requests = vec![request(json!({"input": 1})), request(json!({"input": 2}))];
    let mut ctxs = vec![RequestContext::default(), RequestContext::default()];

    let results = pipeline.run_batch(requests, &mut ctxs).await;
    assert!(results.iter().all(|result| result.is_ok()));

    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "decode_request:decode_request".to_string(),
            "decode_request:decode_request".to_string(),
            "batch:batch_predict".to_string(),
            "batch:batch_predict".to_string(),
            "predict_batch:batch_predict".to_string(),
            "predict_batch:batch_predict".to_string(),
            "encode_response:encode_response".to_string(),
            "encode_response:encode_response".to_string(),
        ],
        "Python batch_predict parity: every decoded item carries the batch \
         stage through batch/predict_batch, then the encode stage"
    );
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
        ]
    );
}

#[tokio::test]
async fn a_native_batch_failure_reports_the_batch_stage_to_every_item() {
    let (backend, _log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let requests = vec![request(json!({"input": 1})), request(json!({"fail": true}))];
    let mut ctxs = vec![RequestContext::default(), RequestContext::default()];

    let results = pipeline.run_batch(requests, &mut ctxs).await;
    assert!(results.iter().all(|result| result.is_err()));
    let on_errors: Vec<String> = recorded(&events)
        .into_iter()
        .filter(|event| event.starts_with("on_error"))
        .collect();
    assert_eq!(
        on_errors,
        vec!["on_error:batch_predict", "on_error:batch_predict"],
        "a batch-level failure reports batch_predict on each item's hooks"
    );
}

#[tokio::test]
async fn the_batch_fallback_tags_predict_per_item() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let backend = FallbackBatch::ungated();
    let callbacks: Vec<Arc<dyn Callback<FallbackBatch>>> = vec![error_mapper_fallback(&events)];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let requests = vec![request(json!({"input": 1})), request(json!({"fail": true}))];
    let mut ctxs = vec![RequestContext::default(), RequestContext::default()];

    let results = pipeline.run_batch(requests, &mut ctxs).await;
    assert_eq!(results.len(), 2);
    assert!(results[0].is_ok());
    assert!(results[1].is_err());
    assert_eq!(
        recorded(&events),
        vec!["on_error:predict"],
        "Python predict_value parity: the fallback tags the single-item \
         predict stage, not batch_predict"
    );
}

/// Stage-recording `on_error` probe for the fallback backend (the shared
/// `error_mapper` is typed to `Echo`).
fn error_mapper_fallback(events: &Arc<Mutex<Vec<String>>>) -> Arc<FallbackStageProbe> {
    Arc::new(FallbackStageProbe {
        events: Arc::clone(events),
    })
}

struct FallbackStageProbe {
    events: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl Callback<FallbackBatch> for FallbackStageProbe {
    async fn on_error(
        &self,
        ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        let stage = ctx.stage.map(PipelineStage::as_str).unwrap_or("none");
        self.events
            .lock()
            .unwrap()
            .push(format!("on_error:{stage}"));
        Ok(None)
    }
}

/// Serialized length of one `{"chunk": n}` body — the byte unit the stats
/// assertions below count in.
fn chunk_len(index: u64) -> u64 {
    serde_json::to_vec(&json!({ "chunk": index }))
        .unwrap()
        .len() as u64
}

/// `after_predict` probe for `StageBackend` that can short-circuit or fail
/// at a chosen call index (the shared `chunk_hook` is typed to `Echo`).
struct StageChunkHook {
    respond_at: Option<usize>,
    fail_at: Option<usize>,
    calls: Mutex<usize>,
}

impl StageChunkHook {
    fn new(respond_at: Option<usize>, fail_at: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            respond_at,
            fail_at,
            calls: Mutex::new(0),
        })
    }
}

#[async_trait::async_trait]
impl Callback<StageBackend> for StageChunkHook {
    async fn after_predict(
        &self,
        _output: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        let call = bump(&self.calls);
        if self.fail_at == Some(call) {
            return Err(BackendError::internal("predict hook rejected the chunk"));
        }
        if self.respond_at == Some(call) {
            let response = WorkerResponse::json(&json!({"early": call}))
                .map_err(|error| BackendError::internal(error.to_string()))?;
            return Ok(CallbackFlow::Respond(response));
        }
        Ok(CallbackFlow::Continue)
    }
}

/// `on_error` override probe for `StageBackend` (the shared `error_mapper`
/// is typed to `Echo`).
struct StageErrorMapper;

#[async_trait::async_trait]
impl Callback<StageBackend> for StageErrorMapper {
    async fn on_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        let response = WorkerResponse::json(&json!({"custom": "stream"}))
            .map_err(|error| BackendError::internal(error.to_string()))?;
        Ok(Some(response))
    }
}

#[tokio::test]
async fn a_finished_stream_close_observes_the_accumulated_stats() {
    let (backend, log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
        .expect("stream");

    let total: u64 = (0..3).map(chunk_len).sum();
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            format!("close:Done:3:{total}"),
        ],
        "on_stream_close reads the emitted chunk/byte totals (Python \
         ctx.stream_stats parity)"
    );
    assert!(
        log.lock()
            .unwrap()
            .contains(&"stream_stats:true".to_string()),
        "the backend's stream snapshot shares the installed stats handle"
    );
    assert_eq!(chunks.len(), 3);
}

#[tokio::test]
async fn a_mid_stream_error_close_keeps_the_partial_stats() {
    let (backend, _log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let result = pipeline
        .run_stream(
            request(json!({"chunks": 1, "stream_fail": true})),
            &mut ctx,
            |_response| {},
        )
        .await;
    assert!(result.is_err(), "the backend stream failure propagates");

    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            "on_error:encode_response".to_string(),
            format!("close:Error:1:{}", chunk_len(0)),
        ],
        "only the emitted chunk counts; the failed one never enters the stats"
    );
}

#[tokio::test]
async fn an_early_frame_is_not_counted_in_stream_stats() {
    let (backend, _log) = StageBackend::new();
    let (probe, probe_events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> =
        vec![StageChunkHook::new(Some(1), None), probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |_response| {})
        .await
        .expect("stream");

    assert_eq!(
        recorded(&probe_events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            format!("close:Done:1:{}", chunk_len(0)),
        ],
        "Python parity: the early frame counts toward the Done metrics but \
         never enters ctx.stream_stats"
    );
}

#[tokio::test]
async fn a_recovered_replacement_is_not_counted_in_stream_stats() {
    let (backend, _log) = StageBackend::new();
    let (probe, probe_events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![
        StageChunkHook::new(None, Some(1)),
        Arc::new(StageErrorMapper),
        probe,
    ];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |_response| {})
        .await
        .expect("the override ends the stream cleanly");

    assert_eq!(
        recorded(&probe_events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            "on_error:encode_response".to_string(),
            format!("close:Error:1:{}", chunk_len(0)),
        ],
        "Python `_handle_stream_error` parity: the replacement ships outside \
         the stats"
    );
}

/// Cancels the stream from `after_predict` of the first chunk, so the close
/// observes exactly one emitted chunk.
struct CancelOnFirstChunk;

#[async_trait::async_trait]
impl Callback<StageBackend> for CancelOnFirstChunk {
    async fn after_predict(
        &self,
        _output: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        ctx.cancellation.cancel();
        Ok(CallbackFlow::Continue)
    }
}

#[tokio::test]
async fn a_cancelled_stream_close_sees_the_emitted_stats() {
    let (backend, _log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![Arc::new(CancelOnFirstChunk), probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let outcome = pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |_response| {})
        .await
        .expect("stream");

    assert!(matches!(outcome.termination, StreamTermination::Cancelled));
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            format!("close:Cancel:1:{}", chunk_len(0)),
        ],
        "the cancel close reports the chunks emitted before the cancel"
    );
}

#[tokio::test]
async fn a_deadline_cut_close_sees_the_emitted_stats() {
    let (backend, _log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    // Already spent: the first chunk still ships (biased select), then the
    // cut lands between chunks (Python parity).
    ctx.meta.deadline_unix_ns = Some(1);

    let outcome = pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |_response| {})
        .await
        .expect("stream");

    assert!(matches!(outcome.termination, StreamTermination::Deadline));
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "after_decode_request:decode_request".to_string(),
            "after_predict:encode_response".to_string(),
            "after_encode_response:encode_response".to_string(),
            format!("close:Error:1:{}", chunk_len(0)),
        ],
        "a deadline cut closes as Error with the shipped chunks in the stats"
    );
}

#[tokio::test]
async fn pre_consume_stream_paths_leave_the_stats_unset() {
    let (backend, _log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);

    // A decode failure closes before the run starts consuming: Python never
    // enters `_consume_stream`, so `ctx.stream_stats` stays None.
    let mut ctx = RequestContext::default();
    let result = pipeline
        .run_stream(
            request(json!({"decode_fail": true})),
            &mut ctx,
            |_response| {},
        )
        .await;
    assert!(result.is_err(), "the decode failure propagates");
    assert_eq!(
        recorded(&events),
        vec![
            "before_decode_request:decode_request".to_string(),
            "on_error:decode_request".to_string(),
            "close:Error:none".to_string(),
        ]
    );

    // An open-time early response likewise closes without stats.
    events.lock().unwrap().clear();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    pipeline
        .run_stream(request(json!({"input": 1})), &mut ctx, |_response| {})
        .await
        .expect("stream");
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.starts_with("close:Done:") && !event.ends_with(":none")),
        "a consuming run installs the stats: {:?}",
        events.lock().unwrap()
    );
}

#[tokio::test]
async fn route_hooks_leave_the_stage_unset() {
    let (backend, _log) = StageBackend::new();
    let (probe, events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    pipeline
        .route_before_decode(request(json!({"input": 1})), &mut ctx)
        .await
        .expect("route decode");
    assert_eq!(
        recorded(&events),
        vec!["before_decode_request:none"],
        "Python parity: routes have no pipeline stages, so ctx.stage stays \
         unset"
    );
}

#[tokio::test]
async fn stream_stats_snapshot_matches_the_emitted_wire_bytes() {
    let (backend, _log) = StageBackend::new();
    let (probe, _events) = StageProbe::new();
    let callbacks: Vec<Arc<dyn Callback<StageBackend>>> = vec![probe];
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    pipeline
        .run_stream(request(json!({"chunks": 2})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
        .expect("stream");

    let wire_bytes: u64 = chunks.iter().map(|chunk| chunk.content.len() as u64).sum();
    let stats = ctx.stream_stats.as_ref().expect("stats installed");
    assert_eq!(
        stats.snapshot(),
        StreamStatsSnapshot {
            chunks: 2,
            bytes: wire_bytes,
        },
        "the byte counter sums the serialized chunk payloads, not frames"
    );
}
