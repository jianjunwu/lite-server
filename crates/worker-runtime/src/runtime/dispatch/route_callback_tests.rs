// Custom-route callback pipeline and error-header regression tests, split
// out of unary.rs to keep both files under the line ratchet. Included by
// `mod tests` there. Python references: `Pipeline.run_route`
// (pipeline.py), `_handle_route_call`/`_handle_batch` (worker/dispatch.py),
// `_merge_err_headers` (worker/common.py).

use serde_json::{json, Value};
use worker_backend::callbacks::CallbackFlow;
use worker_sdk::route::{RouteContext, RouteRequest, RouteResponse};

/// Route backend: echoes the exact body the handler received, fails on
/// demand, and serves streaming routes so the tests can observe frame-level
/// header merging and close reasons.
struct RouteProbe {
    events: Arc<Mutex<Vec<String>>>,
}

impl RouteProbe {
    fn reject_headers() -> Headers {
        let mut headers = Headers::new();
        headers.insert("x-error", "1");
        headers.insert("x-conflict", "error");
        headers
    }
}

impl Backend for RouteProbe {
    type Input = Value;
    type Output = Value;
    type BatchedInput = Vec<Value>;
    type BatchedOutput = Vec<Value>;
    // Declared so the batch tests below exercise the native batch path; an
    // undeclared batch capability now routes to the per-item fallback.
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        custom_routes: true,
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
        if input.get("fail").and_then(Value::as_bool).unwrap_or(false) {
            return Err(BackendError::model_error(422, "predict rejected")
                .with_code("rejected")
                .with_headers(Self::reject_headers()));
        }
        Ok(input)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        if output
            .get("fail_encode")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Err(BackendError::internal("encode failed"));
        }
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }

    async fn batch(
        &self,
        inputs: Vec<Self::Input>,
        _ctx: &worker_sdk::BatchContext<'_>,
    ) -> Result<Self::BatchedInput, BackendError> {
        Ok(inputs)
    }

    async fn predict_batch(
        &self,
        input: Self::BatchedInput,
        ctx: &worker_sdk::BatchContext<'_>,
    ) -> Result<Self::BatchedOutput, BackendError> {
        let mut outputs = Vec::with_capacity(input.len());
        for (index, item) in input.into_iter().enumerate() {
            let item_ctx = ctx
                .requests
                .get(index)
                .ok_or_else(|| BackendError::internal("batch context is empty"))?;
            outputs.push(self.predict(item, item_ctx).await?);
        }
        Ok(outputs)
    }

    async fn unbatch(
        &self,
        output: Self::BatchedOutput,
        _ctx: &worker_sdk::BatchContext<'_>,
    ) -> Result<Vec<Self::Output>, BackendError> {
        Ok(output)
    }

    async fn handle_route(
        &self,
        request: RouteRequest,
        ctx: &RouteContext,
    ) -> Result<RouteResponse, BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("handler:{}", request.path));
        match request.path.as_str() {
            "/probe/echo" => {
                // The handler sees the raw body; a JSON body proves callback
                // mutations were re-encoded into it.
                let body: Value = serde_json::from_slice(&request.body).unwrap_or_else(
                    |_| json!({"raw": request.body.iter().copied().collect::<Vec<u8>>()}),
                );
                let response = WorkerResponse::json(&json!({"handler_body": body}))
                    .map_err(|error| BackendError::internal(error.to_string()))?;
                Ok(RouteResponse::Unary(response))
            }
            "/probe/fail" => Err(BackendError::model_error(422, "route rejected")
                .with_code("rejected")
                .with_headers(Self::reject_headers())),
            "/probe/stream" => {
                let first = WorkerResponse::json(&json!({"chunk": 0}))
                    .map_err(|error| BackendError::internal(error.to_string()))?
                    .with_header("x-chunk", "1")
                    .with_header("x-conflict", "chunk");
                let second = WorkerResponse::json(&json!({"chunk": 1}))
                    .map_err(|error| BackendError::internal(error.to_string()))?;
                Ok(RouteResponse::Stream(Box::pin(futures::stream::iter(
                    vec![Ok(first), Ok(second)],
                ))))
            }
            "/probe/stream_fail" => {
                let first = WorkerResponse::json(&json!({"chunk": 0}))
                    .map_err(|error| BackendError::internal(error.to_string()))?;
                Ok(RouteResponse::Stream(Box::pin(futures::stream::iter(vec![
                    Ok(first),
                    Err(BackendError::internal("route stream failed")),
                ]))))
            }
            "/probe/empty_stream" => {
                Ok(RouteResponse::Stream(Box::pin(futures::stream::empty())))
            }
            "/probe/infinite" => {
                // A never-ending route stream: only a cancel can stop it.
                // The watcher proves the handler's own `RouteContext`
                // observes the cancel, not just the runtime's iteration.
                let events = Arc::clone(&self.events);
                let cancellation = ctx.cancellation.clone();
                tokio::spawn(async move {
                    cancellation.cancelled().await;
                    events.lock().unwrap().push("handler:cancelled".to_string());
                });
                Ok(RouteResponse::Stream(Box::pin(futures::stream::unfold(
                    0u64,
                    |n| async move {
                        // A small delay keeps the bounded test outbound from
                        // filling before the test issues its cancel.
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        let response = WorkerResponse::json(&json!({ "n": n })).ok()?;
                        Some((Ok(response), n + 1))
                    },
                ))))
            }
            other => Err(BackendError::not_found(format!("no route {other}"))),
        }
    }
}

/// Records hook order, mutates the request payload and ctx headers, and can
/// short-circuit or fail in `before_decode_request`. The decode/predict
/// hooks only record: routes must never drive them.
struct RouteHook {
    label: &'static str,
    events: Arc<Mutex<Vec<String>>>,
    respond: bool,
    fail_before_decode: bool,
    /// Copies the request's `id` field into ctx headers so batch tests can
    /// attribute accumulated headers to the right item.
    tag_item: bool,
}

impl RouteHook {
    fn new(label: &'static str, events: &Arc<Mutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            label,
            events: Arc::clone(events),
            respond: false,
            fail_before_decode: false,
            tag_item: false,
        })
    }
}

#[async_trait::async_trait]
impl Callback<RouteProbe> for RouteHook {
    async fn before_decode_request(
        &self,
        request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:before_decode", self.label));
        ctx.response_headers
            .insert(format!("x-ctx-{}", self.label), "1".to_string());
        ctx.response_headers
            .insert("x-conflict".to_string(), format!("ctx-{}", self.label));
        if self.tag_item {
            if let InboundPayload::Json(value) = &request.payload {
                if let Some(id) = value.get("id").and_then(Value::as_str) {
                    ctx.response_headers
                        .insert("x-item".to_string(), id.to_string());
                }
            }
        }
        if self.fail_before_decode {
            return Err(BackendError::internal("before_decode rejected"));
        }
        if self.respond {
            let response = WorkerResponse::json(&json!({"early": self.label}))
                .map_err(|error| BackendError::internal(error.to_string()))?;
            return Ok(CallbackFlow::Respond(response));
        }
        if let InboundPayload::Json(value) = &mut request.payload {
            if let Some(object) = value.as_object_mut() {
                object.insert(format!("hooked_{}", self.label), json!(true));
            }
        }
        Ok(CallbackFlow::Continue)
    }

    async fn after_decode_request(
        &self,
        _input: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:after_decode", self.label));
        Ok(CallbackFlow::Continue)
    }

    async fn after_predict(
        &self,
        _output: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:after_predict", self.label));
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        _ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:after_encode", self.label));
        response
            .headers
            .insert(format!("x-encoded-{}", self.label), "1");
        Ok(())
    }

    async fn on_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:on_error", self.label));
        Ok(None)
    }

    async fn on_stream_close(&self, _ctx: &RequestContext, reason: StreamCloseReason) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:close:{reason:?}", self.label));
    }
}

struct RouteHarness {
    state: Arc<RuntimeState<RouteProbe>>,
    outbound: Outbound,
    frames: std::sync::mpsc::Receiver<Vec<u8>>,
    events: Arc<Mutex<Vec<String>>>,
    _zmq: zmq::Context,
}

/// One event log shared by the probe and the hooks so order assertions
/// cover the handler between the chains.
fn route_harness(
    events: &Arc<Mutex<Vec<String>>>,
    callbacks: Vec<Arc<dyn Callback<RouteProbe>>>,
) -> RouteHarness {
    let state = Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(RouteProbe {
            events: Arc::clone(events),
        })),
        callbacks: Arc::new(callbacks),
        metrics: MetricsHandle::default(),
        config: worker_sdk::context::WorkerConfig::default(),
        streams: Mutex::new(HashMap::new()),
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashSet::new()),
        cb: tokio::sync::Mutex::new(None),
        openai: None,
    });
    let (outbound, frames, zmq_context) = crate::runtime::outbound::test_channel(64);
    RouteHarness {
        state,
        outbound,
        frames,
        events: Arc::clone(events),
        _zmq: zmq_context,
    }
}

fn hooked_harness(labels: &[&'static str]) -> RouteHarness {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<RouteProbe>>> = labels
        .iter()
        .map(|label| RouteHook::new(label, &events) as Arc<dyn Callback<RouteProbe>>)
        .collect();
    route_harness(&events, callbacks)
}

fn route_meta(method: &str, path: &str, headers: &[(&str, &str)]) -> pb::RequestMeta {
    pb::RequestMeta {
        route: path.to_string(),
        method: method.to_string(),
        headers: headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        ..Default::default()
    }
}

async fn drive_route(
    h: &RouteHarness,
    method: &str,
    path: &str,
    body: &[u8],
    headers: &[(&str, &str)],
) -> Outcome {
    h.state
        .handle_route(
            "route-uid".to_string(),
            Some(&route_meta(method, path, headers)),
            pb::SingleRequest {
                data: Bytes::from(body.to_vec()),
            },
            &h.outbound,
        )
        .await
}

fn single_of(outcome: Outcome) -> pb::SingleResponse {
    let Outcome::Reply(response) = outcome else {
        panic!("expected a reply");
    };
    let Some(pb::response::Payload::Single(single)) = response.payload else {
        panic!("expected a single response");
    };
    single
}

fn single_body(single: &pb::SingleResponse) -> Value {
    serde_json::from_slice(&single.data).expect("single body JSON")
}

async fn recv_route_frame(frames: &mut std::sync::mpsc::Receiver<Vec<u8>>) -> pb::Response {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let bytes = loop {
        match frames.try_recv() {
            Ok(bytes) => break bytes,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "frame timed out"
                );
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                panic!("frame channel closed")
            }
        }
    };
    pb::Response::decode(bytes.as_slice()).expect("frame decodes")
}

fn stream_payload(response: pb::Response) -> pb::stream_response::Payload {
    let Some(pb::response::Payload::Stream(stream)) = response.payload else {
        panic!("expected a stream frame");
    };
    stream.payload.expect("stream payload")
}

fn recorded_route(events: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    events.lock().unwrap().clone()
}

#[tokio::test]
async fn route_runs_before_decode_handler_after_encode_in_order() {
    let h = hooked_harness(&["a", "b"]);

    let single = single_of(
        drive_route(
            &h,
            "POST",
            "/probe/echo",
            br#"{"input": 1}"#,
            &[("content-type", "application/json")],
        )
        .await,
    );

    assert_eq!(single.status_code, 200);
    let body = single_body(&single);
    assert_eq!(body["handler_body"]["input"], json!(1));
    assert_eq!(
        body["handler_body"]["hooked_a"],
        json!(true),
        "callback mutations reach the route request body"
    );
    assert_eq!(body["handler_body"]["hooked_b"], json!(true));
    assert_eq!(
        single.headers.get("x-ctx-a").map(String::as_str),
        Some("1"),
        "ctx headers merge into the route response"
    );
    assert_eq!(single.headers.get("x-ctx-b").map(String::as_str), Some("1"));
    assert_eq!(
        single.headers.get("x-encoded-a").map(String::as_str),
        Some("1"),
        "after_encode_response mutations reach the route response"
    );
    assert_eq!(
        single.headers.get("x-encoded-b").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        recorded_route(&h.events),
        vec![
            "a:before_decode",
            "b:before_decode",
            "handler:/probe/echo",
            "a:after_encode",
            "b:after_encode",
        ],
        "registration order, no after_decode_request/after_predict for routes"
    );
}

#[tokio::test]
async fn route_early_respond_short_circuits_handler_and_after_encode() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let responding = Arc::new(RouteHook {
        label: "a",
        events: Arc::clone(&events),
        respond: true,
        fail_before_decode: false,
        tag_item: false,
    });
    let h = route_harness(&events, vec![responding]);

    let single = single_of(drive_route(&h, "POST", "/probe/echo", br#"{"input": 1}"#, &[]).await);

    assert_eq!(single.status_code, 200);
    assert_eq!(single_body(&single), json!({"early": "a"}));
    assert_eq!(
        single.headers.get("x-ctx-a").map(String::as_str),
        Some("1"),
        "ctx headers merge into the short-circuit response"
    );
    assert_eq!(
        recorded_route(&h.events),
        vec!["a:before_decode"],
        "the handler and after_encode_response never run"
    );
}

#[tokio::test]
async fn route_handler_error_fires_on_error_and_merges_ctx_headers() {
    let h = hooked_harness(&["a"]);

    let single = single_of(drive_route(&h, "GET", "/probe/fail", b"", &[]).await);

    assert_eq!(single.status_code, 422);
    assert_eq!(
        single.headers.get("x-ctx-a").map(String::as_str),
        Some("1"),
        "callback-accumulated ctx headers ride the error frame"
    );
    assert_eq!(single.headers.get("x-error").map(String::as_str), Some("1"));
    assert_eq!(
        single.headers.get("x-conflict").map(String::as_str),
        Some("error"),
        "the error's own headers win over ctx headers"
    );
    assert_eq!(
        recorded_route(&h.events),
        vec!["a:before_decode", "handler:/probe/fail", "a:on_error"],
    );
}

#[tokio::test]
async fn route_before_decode_error_fires_on_error_and_merges_ctx_headers() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut callbacks: Vec<Arc<dyn Callback<RouteProbe>>> = vec![RouteHook::new("a", &events)];
    callbacks.push(Arc::new(RouteHook {
        label: "b",
        events: Arc::clone(&events),
        respond: false,
        fail_before_decode: true,
        tag_item: false,
    }));
    let h = route_harness(&events, callbacks);

    let single = single_of(drive_route(&h, "POST", "/probe/echo", br#"{"input": 1}"#, &[]).await);

    assert_eq!(single.status_code, 500);
    assert_eq!(single.headers.get("x-ctx-a").map(String::as_str), Some("1"));
    assert_eq!(
        recorded_route(&h.events),
        vec![
            "a:before_decode",
            "b:before_decode",
            "a:on_error",
            "b:on_error",
        ],
        "the handler never runs; on_error fires on every callback"
    );
}

#[tokio::test]
async fn route_streaming_skips_after_encode_and_merges_ctx_headers_into_start() {
    let mut h = hooked_harness(&["a"]);

    let outcome = drive_route(&h, "GET", "/probe/stream", b"", &[]).await;
    assert!(matches!(outcome, Outcome::Consumed));

    let start = stream_payload(recv_route_frame(&mut h.frames).await);
    let pb::stream_response::Payload::Start(start) = start else {
        panic!("the first frame is the stream start");
    };
    assert_eq!(start.headers.get("x-ctx-a").map(String::as_str), Some("1"));
    assert_eq!(
        start.headers.get("x-chunk").map(String::as_str),
        Some("1"),
        "the first chunk's own headers ride the start frame"
    );
    assert_eq!(
        start.headers.get("x-conflict").map(String::as_str),
        Some("chunk"),
        "explicit response headers win over ctx headers"
    );

    let chunk = stream_payload(recv_route_frame(&mut h.frames).await);
    let pb::stream_response::Payload::Chunk(chunk) = chunk else {
        panic!("expected a chunk frame");
    };
    let body: Value = serde_json::from_slice(&chunk.data).expect("chunk JSON");
    assert_eq!(body, json!({"chunk": 0}), "route chunks ship verbatim");

    let _second = recv_route_frame(&mut h.frames).await;
    let done = stream_payload(recv_route_frame(&mut h.frames).await);
    assert!(matches!(done, pb::stream_response::Payload::Done(_)));

    let events = recorded_route(&h.events);
    assert!(
        !events.iter().any(|event| event.contains("after_encode")),
        "Python parity: a streaming route never runs after_encode_response: {events:?}"
    );
    assert!(
        !events.iter().any(|event| event.contains("after_predict")),
        "no per-chunk callbacks for route streams: {events:?}"
    );
    assert_eq!(
        events.last().map(String::as_str),
        Some("a:close:Done"),
        "on_stream_close fires once the stream is exhausted"
    );
}

#[tokio::test]
async fn route_empty_stream_still_sends_a_start_frame_with_ctx_headers() {
    let mut h = hooked_harness(&["a"]);

    let outcome = drive_route(&h, "GET", "/probe/empty_stream", b"", &[]).await;
    assert!(matches!(outcome, Outcome::Consumed));

    let start = stream_payload(recv_route_frame(&mut h.frames).await);
    let pb::stream_response::Payload::Start(start) = start else {
        panic!("an empty stream still opens with a start frame");
    };
    assert_eq!(start.headers.get("x-ctx-a").map(String::as_str), Some("1"));
    let done = stream_payload(recv_route_frame(&mut h.frames).await);
    assert!(matches!(done, pb::stream_response::Payload::Done(_)));
}

#[tokio::test]
async fn route_stream_error_frame_skips_on_error_and_closes_with_error() {
    let mut h = hooked_harness(&["a"]);

    let outcome = drive_route(&h, "GET", "/probe/stream_fail", b"", &[]).await;
    assert!(matches!(outcome, Outcome::Consumed));

    let _start = recv_route_frame(&mut h.frames).await;
    let _chunk = recv_route_frame(&mut h.frames).await;
    let error = stream_payload(recv_route_frame(&mut h.frames).await);
    assert!(
        matches!(error, pb::stream_response::Payload::Error(_)),
        "a mid-iteration failure ends the stream with an error frame"
    );
    let events = recorded_route(&h.events);
    assert!(
        !events.iter().any(|event| event.contains("on_error")),
        "Python parity: mid-iteration route stream errors do not run on_error: {events:?}"
    );
    assert!(
        events.iter().any(|event| event == "a:close:Error"),
        "on_stream_close fires with the error reason: {events:?}"
    );
}

#[tokio::test]
async fn route_invalid_json_body_is_a_400_without_callbacks() {
    let h = hooked_harness(&["a"]);

    let single = single_of(
        drive_route(
            &h,
            "POST",
            "/probe/echo",
            b"{oops",
            &[("content-type", "application/json")],
        )
        .await,
    );

    assert_eq!(single.status_code, 400);
    assert!(
        single_body(&single)["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid JSON"),
        "malformed route bodies are a client error"
    );
    assert!(
        recorded_route(&h.events).is_empty(),
        "body parsing happens before any callback runs"
    );
}

#[tokio::test]
async fn route_non_json_content_type_passes_the_raw_body() {
    let h = hooked_harness(&["a"]);

    let single = single_of(
        drive_route(
            &h,
            "POST",
            "/probe/echo",
            &[0, 1, 2],
            &[("content-type", "application/octet-stream")],
        )
        .await,
    );

    assert_eq!(single.status_code, 200);
    assert_eq!(
        single_body(&single)["handler_body"]["raw"],
        json!([0, 1, 2]),
        "a declared non-JSON content type delivers raw bytes untouched"
    );
}

#[tokio::test]
async fn unary_error_frame_merges_ctx_headers_with_error_precedence() {
    let h = hooked_harness(&["a"]);

    let response = h
        .state
        .handle_single(
            "unary-uid".to_string(),
            Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"fail": true}"#),
            },
        )
        .await;

    let single = single_of(Outcome::Reply(response));
    assert_eq!(single.status_code, 422);
    assert_eq!(
        single.headers.get("x-ctx-a").map(String::as_str),
        Some("1"),
        "callback-accumulated ctx headers ride the unary error frame"
    );
    assert_eq!(single.headers.get("x-error").map(String::as_str), Some("1"));
    assert_eq!(
        single.headers.get("x-conflict").map(String::as_str),
        Some("error"),
        "the error's own headers win over ctx headers"
    );
}

#[tokio::test]
async fn batch_item_error_merges_the_item_ctx_headers() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let tagging = Arc::new(RouteHook {
        label: "a",
        events: Arc::clone(&events),
        respond: false,
        fail_before_decode: false,
        tag_item: true,
    });
    let h = route_harness(&events, vec![tagging]);

    let batch = pb::BatchRequest {
        items: vec![
            pb::BatchItem {
                uid: "item-ok".to_string(),
                data: Bytes::from_static(br#"{"id": "ok"}"#),
            },
            pb::BatchItem {
                uid: "item-bad".to_string(),
                data: Bytes::from_static(br#"{"id": "bad", "fail_encode": true}"#),
            },
        ],
    };
    let response = h
        .state
        .handle_batch(
            "batch-uid".to_string(),
            Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
            batch,
        )
        .await;

    let Some(pb::response::Payload::Batch(batch)) = response.payload else {
        panic!("expected a batch response");
    };
    assert_eq!(batch.items.len(), 2);
    let ok = &batch.items[0];
    assert_eq!(ok.status_code, 0);
    assert!(
        !ok.headers.contains_key("x-item"),
        "successful batch items keep their existing wire shape"
    );
    let bad = &batch.items[1];
    assert_eq!(bad.status_code, 500);
    assert_eq!(
        bad.headers.get("x-item").map(String::as_str),
        Some("bad"),
        "the failed item carries the headers its own ctx accumulated"
    );
}

/// Records every `on_error` with the ctx's request id (the batch item uid)
/// so the tests can attribute notifications to item contexts. Can fail the
/// `after_batch` batch hook on demand, and can replace any error with a
/// canned response through `on_error`.
struct ErrorProbe {
    events: Arc<Mutex<Vec<String>>>,
    fail_after_batch: bool,
    override_body: Option<Value>,
}

#[async_trait::async_trait]
impl Callback<RouteProbe> for ErrorProbe {
    async fn after_batch(
        &self,
        _ctxs: &mut [RequestContext],
        _batched: &mut Vec<Value>,
    ) -> Result<(), BackendError> {
        if self.fail_after_batch {
            return Err(BackendError::internal("after_batch rejected"));
        }
        Ok(())
    }

    async fn on_error(
        &self,
        ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("on_error:{}", ctx.meta.request_id));
        let Some(body) = &self.override_body else {
            return Ok(None);
        };
        WorkerResponse::json(body)
            .map(Some)
            .map_err(|error| BackendError::internal(error.to_string()))
    }
}

fn error_probe_harness(events: &Arc<Mutex<Vec<String>>>, fail_after_batch: bool) -> RouteHarness {
    route_harness(
        events,
        vec![Arc::new(ErrorProbe {
            events: Arc::clone(events),
            fail_after_batch,
            override_body: None,
        })],
    )
}

fn error_override_harness(events: &Arc<Mutex<Vec<String>>>, override_body: Value) -> RouteHarness {
    route_harness(
        events,
        vec![Arc::new(ErrorProbe {
            events: Arc::clone(events),
            fail_after_batch: false,
            override_body: Some(override_body),
        })],
    )
}

fn batch_item(uid: &str, data: &'static [u8]) -> pb::BatchItem {
    pb::BatchItem {
        uid: uid.to_string(),
        data: Bytes::from_static(data),
    }
}

async fn drive_batch(h: &RouteHarness, items: Vec<pb::BatchItem>) -> pb::BatchResponse {
    let response = h
        .state
        .handle_batch(
            "batch-uid".to_string(),
            Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
            pb::BatchRequest { items },
        )
        .await;
    let Some(pb::response::Payload::Batch(batch)) = response.payload else {
        panic!("expected a batch response");
    };
    batch
}

#[tokio::test]
async fn route_expired_deadline_returns_504_before_body_callbacks_and_handler() {
    let h = hooked_harness(&["a"]);
    let mut meta = route_meta("POST", "/probe/echo", &[("content-type", "application/json")]);
    meta.deadline_unix_ns = Some(1);

    // The malformed body proves parsing never runs: a parse would be a 400.
    let single = single_of(
        h.state
            .handle_route(
                "route-uid".to_string(),
                Some(&meta),
                pb::SingleRequest {
                    data: Bytes::from_static(b"{oops"),
                },
                &h.outbound,
            )
            .await,
    );

    assert_eq!(single.status_code, 504);
    assert_eq!(
        single.status.as_ref().map(|s| s.message.as_str()),
        Some("504")
    );
    let body = single_body(&single);
    assert_eq!(body["error"]["type"], "server_error");
    assert_eq!(body["error"]["code"], "deadline_exceeded");
    assert_eq!(
        body["error"]["message"],
        "request deadline elapsed before dispatch"
    );
    assert!(
        recorded_route(&h.events).is_empty(),
        "Python parity: the pre-dispatch 504 precedes body parsing, callbacks, \
         the handler, and on_error: {:?}",
        recorded_route(&h.events)
    );
}

#[tokio::test]
async fn route_expired_deadline_precedes_a_streaming_handler() {
    let h = hooked_harness(&["a"]);
    let mut meta = route_meta("GET", "/probe/stream", &[]);
    meta.deadline_unix_ns = Some(1);

    let outcome = h
        .state
        .handle_route(
            "route-uid".to_string(),
            Some(&meta),
            pb::SingleRequest {
                data: Bytes::new(),
            },
            &h.outbound,
        )
        .await;

    let single = single_of(outcome);
    assert_eq!(single.status_code, 504);
    assert!(
        recorded_route(&h.events).is_empty(),
        "no callbacks, handler, or close hooks for an expired deadline"
    );
    assert!(
        h.frames.try_recv().is_err(),
        "no stream frames may ship for an expired deadline"
    );
}

#[tokio::test]
async fn unary_invalid_json_fires_on_error_before_any_hook() {
    let h = hooked_harness(&["a"]);

    let response = h
        .state
        .handle_single(
            "unary-uid".to_string(),
            Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
            pb::SingleRequest {
                data: Bytes::from_static(b"{oops"),
            },
        )
        .await;

    let single = single_of(Outcome::Reply(response));
    assert_eq!(single.status_code, 400);
    assert_eq!(single_body(&single)["error"]["code"], "invalid_json");
    assert_eq!(
        recorded_route(&h.events),
        vec!["a:on_error"],
        "Python parity: run_single's body parse sits inside the pipeline try, \
         so a malformed body still drives on_error"
    );
}

#[tokio::test]
async fn batch_item_parse_failure_fires_on_error_on_that_items_ctx() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = error_probe_harness(&events, false);

    let batch = drive_batch(
        &h,
        vec![
            batch_item("item-ok", br#"{"id": "ok"}"#),
            batch_item("item-bad", b"{oops"),
        ],
    )
    .await;

    assert_eq!(batch.items[0].status_code, 0);
    assert_eq!(batch.items[1].status_code, 400);
    assert_eq!(
        recorded_route(&events),
        vec!["on_error:item-bad"],
        "Python parity: a malformed item drives on_error on its own ctx; the \
         valid item is untouched"
    );
}

#[tokio::test]
async fn batch_predict_failure_fires_on_error_once_per_decoded_item() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = error_probe_harness(&events, false);

    let batch = drive_batch(
        &h,
        vec![
            batch_item("item-ok", br#"{"id": "ok"}"#),
            batch_item("item-bad", br#"{"id": "bad", "fail": true}"#),
            batch_item("item-ok2", br#"{"id": "ok2"}"#),
        ],
    )
    .await;

    for item in &batch.items {
        assert_eq!(item.status_code, 422, "one predict failure fails the batch");
    }
    assert_eq!(
        recorded_route(&events),
        vec!["on_error:item-ok", "on_error:item-bad", "on_error:item-ok2"],
        "Python parity: a batch-level predict failure drives on_error once per \
         decoded item, in item order"
    );
}

#[tokio::test]
async fn batch_level_failure_does_not_renotify_an_item_that_failed_parsing() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = error_probe_harness(&events, false);

    let batch = drive_batch(
        &h,
        vec![
            batch_item("item-bad", b"{oops"),
            batch_item("item-predict", br#"{"fail": true}"#),
        ],
    )
    .await;

    assert_eq!(batch.items[0].status_code, 400);
    assert_eq!(batch.items[1].status_code, 422);
    assert_eq!(
        recorded_route(&events),
        vec!["on_error:item-bad", "on_error:item-predict"],
        "the parse failure notifies once; the batch-level failure notifies only \
         the items that reached it"
    );
}

#[tokio::test]
async fn batch_encode_failure_fires_on_error_only_for_the_failed_item() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = error_probe_harness(&events, false);

    let batch = drive_batch(
        &h,
        vec![
            batch_item("item-ok", br#"{"id": "ok"}"#),
            batch_item("item-bad", br#"{"id": "bad", "fail_encode": true}"#),
            batch_item("item-ok2", br#"{"id": "ok2"}"#),
        ],
    )
    .await;

    assert_eq!(batch.items[0].status_code, 0);
    assert_eq!(batch.items[1].status_code, 500);
    assert_eq!(batch.items[2].status_code, 0);
    assert_eq!(
        recorded_route(&events),
        vec!["on_error:item-bad"],
        "Python parity: a per-item encode failure drives on_error on that \
         item's ctx only"
    );
}

#[tokio::test]
async fn batch_hook_failure_fires_on_error_once_per_item() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = error_probe_harness(&events, true);

    let batch = drive_batch(
        &h,
        vec![
            batch_item("item-a", br#"{"id": "a"}"#),
            batch_item("item-b", br#"{"id": "b"}"#),
        ],
    )
    .await;

    assert_eq!(batch.items[0].status_code, 500);
    assert_eq!(batch.items[1].status_code, 500);
    assert_eq!(
        recorded_route(&events),
        vec!["on_error:item-a", "on_error:item-b"],
        "Python parity: an after_batch hook failure is batch-level and \
         notifies every decoded item"
    );
}

#[tokio::test]
async fn route_stream_done_carries_no_metrics() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = route_harness(&events, Vec::new());
    // Custom metrics on the shared handle must not leak into a streaming
    // route's Done (Python `_send_route_stream` sends a bare Done).
    let id = h
        .state
        .metrics
        .register_metric("hits", worker_sdk::metrics::MetricKind::Counter);
    h.state.metrics.report_metric(id, 1.0);

    let outcome = drive_route(&h, "GET", "/probe/stream", b"", &[]).await;
    assert!(matches!(outcome, Outcome::Consumed), "stream route consumes");

    let mut frames = h.frames;
    let mut kinds = Vec::new();
    let mut done_metrics = None;
    for _ in 0..4 {
        match stream_payload(recv_route_frame(&mut frames).await) {
            pb::stream_response::Payload::Start(_) => kinds.push("start"),
            pb::stream_response::Payload::Chunk(_) => kinds.push("chunk"),
            pb::stream_response::Payload::Done(done) => {
                kinds.push("done");
                done_metrics = done.metrics;
            }
            other => panic!("unexpected route stream frame: {other:?}"),
        }
    }
    assert_eq!(kinds, vec!["start", "chunk", "chunk", "done"]);
    assert!(
        done_metrics.is_none(),
        "streaming routes end with a metrics-free Done (Python parity)"
    );
}
