// Pipeline hook-order and callback-semantics tests, split out of
// pipeline.rs to keep it under the line ratchet. Included by its
// `mod tests`. Python reference: `Pipeline` (pipeline.py).

use super::*;
use std::sync::Mutex;

use futures::stream::BoxStream;
use serde_json::{json, Value};
use worker_protocol::CapabilitySet;

use worker_backend::callbacks::CallbackFlow;
use worker_sdk::context::RequestContext;
use worker_sdk::metrics::MetricsHandle;
use worker_sdk::wire::{InboundPayload, InboundRequest, RequestMeta, WorkerResponse};

#[derive(Default)]
struct Echo;

impl Backend for Echo {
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
        Ok(StageOutcome::Value(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
        }))
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        if input.get("fail").and_then(Value::as_bool).unwrap_or(false) {
            return Err(BackendError::model_error(422, "rejected by model").with_code("rejected"));
        }
        Ok(StageOutcome::Value(input))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }

    fn stream_predict<'a>(
        &'a self,
        input: Self::Input,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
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
}

/// Records hook order and mutates data hooks.
struct Recorder {
    events: Arc<Mutex<Vec<&'static str>>>,
    short_circuit: Option<&'static str>,
}

#[async_trait::async_trait]
impl Callback<Echo> for Recorder {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("before_decode_request");
        if self.short_circuit == Some("before_decode_request") {
            let response = WorkerResponse::json(&json!({"short": "circuit"}))
                .map_err(|error| BackendError::internal(error.to_string()))?;
            return Ok(CallbackFlow::Respond(response));
        }
        Ok(CallbackFlow::Continue)
    }

    async fn after_decode_request(
        &self,
        input: &mut Value,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("after_decode_request");
        if let Some(object) = input.as_object_mut() {
            object.insert("decoded_by".to_string(), json!("callback"));
        }
        Ok(CallbackFlow::Continue)
    }

    async fn after_predict(
        &self,
        output: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        self.events.lock().unwrap().push("after_predict");
        if let Some(object) = output.as_object_mut() {
            object.insert("predicted_by".to_string(), json!("callback"));
        }
        ctx.response_headers
            .insert("x-callback".to_string(), "1".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        _ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        self.events.lock().unwrap().push("after_encode_response");
        response.headers.insert("x-encoded", "1");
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

    async fn on_stream_close(&self, _ctx: &RequestContext, _reason: StreamCloseReason) {
        self.events.lock().unwrap().push("on_stream_close");
    }
}

fn request(payload: Value) -> InboundRequest {
    InboundRequest {
        payload: InboundPayload::Json(payload),
        meta: RequestMeta::default(),
    }
}

fn recorder(
    events: &Arc<Mutex<Vec<&'static str>>>,
    short: Option<&'static str>,
) -> Arc<Recorder> {
    Arc::new(Recorder {
        events: Arc::clone(events),
        short_circuit: short,
    })
}

#[tokio::test]
async fn unary_runs_hooks_in_order_and_merges_their_outputs() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![recorder(&events, None)];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"input": 21})), &mut ctx)
        .await
        .expect("unary");
    let body: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(body["input"], json!(21));
    assert_eq!(body["decoded_by"], json!("callback"));
    assert_eq!(body["predicted_by"], json!("callback"));
    assert_eq!(response.headers.get("x-encoded"), Some("1"));
    assert_eq!(
        response.headers.get("x-callback"),
        Some("1"),
        "ctx headers merge into the response"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "before_decode_request",
            "after_decode_request",
            "after_predict",
            "after_encode_response"
        ]
    );
}

/// Terminal-hook probe for the header merge-order tests: it can add a ctx
/// header, add an explicit response header, and/or replace the response.
struct TerminalHook {
    ctx_header: Option<(&'static str, &'static str)>,
    response_header: Option<(&'static str, &'static str)>,
    replace_body: Option<Value>,
}

#[async_trait::async_trait]
impl Callback<Echo> for TerminalHook {
    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        if let Some((name, value)) = self.ctx_header {
            assert!(
                response.headers.get(name).is_none(),
                "after_encode_response runs before the ctx header merge"
            );
            ctx.response_headers
                .insert(name.to_string(), value.to_string());
        }
        if let Some((name, value)) = self.response_header {
            response.headers.insert(name.to_string(), value.to_string());
        }
        if let Some(body) = &self.replace_body {
            *response = WorkerResponse::json(body)
                .map_err(|error| BackendError::internal(error.to_string()))?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn terminal_hook_ctx_headers_reach_the_unary_response() {
    let hook = Arc::new(TerminalHook {
        ctx_header: Some(("x-terminal", "1")),
        response_header: None,
        replace_body: None,
    });
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![hook];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"input": 1})), &mut ctx)
        .await
        .expect("unary");
    assert_eq!(
        response.headers.get("x-terminal"),
        Some("1"),
        "a header added by the terminal hook's ctx reaches the final response"
    );
}

#[tokio::test]
async fn explicit_response_headers_win_over_terminal_hook_ctx_headers() {
    let hook = Arc::new(TerminalHook {
        ctx_header: Some(("x-order", "ctx")),
        response_header: Some(("x-order", "response")),
        replace_body: None,
    });
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![hook];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"input": 1})), &mut ctx)
        .await
        .expect("unary");
    assert_eq!(
        response.headers.get("x-order"),
        Some("response"),
        "explicit response headers win over ctx headers"
    );
}

#[tokio::test]
async fn a_terminal_hook_replacing_the_response_still_gets_ctx_headers() {
    let hook = Arc::new(TerminalHook {
        ctx_header: Some(("x-terminal", "1")),
        response_header: None,
        replace_body: Some(json!({"replaced": true})),
    });
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![hook];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"input": 1})), &mut ctx)
        .await
        .expect("unary");
    let body: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(body, json!({"replaced": true}));
    assert_eq!(
        response.headers.get("x-terminal"),
        Some("1"),
        "the ctx merge applies to the hook-replaced response too"
    );
}

#[tokio::test]
async fn a_respond_hook_short_circuits_the_pipeline() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> =
        vec![recorder(&events, Some("before_decode_request"))];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"input": 1})), &mut ctx)
        .await
        .expect("short circuit");
    let body: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(body, json!({"short": "circuit"}));
    assert_eq!(*events.lock().unwrap(), vec!["before_decode_request"]);
}

#[tokio::test]
async fn a_predict_error_fires_on_error_and_no_encode_hook() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![recorder(&events, None)];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let error = pipeline
        .run_unary(request(json!({"fail": true})), &mut ctx)
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), Some(422));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["before_decode_request", "after_decode_request", "on_error"]
    );
}

#[tokio::test]
async fn streaming_fires_on_stream_close_exactly_once() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![recorder(&events, None)];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    pipeline
        .run_stream(request(json!({"input": 1})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
        .expect("stream");

    assert_eq!(chunks.len(), 1);
    assert_eq!(
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| **event == "on_stream_close")
            .count(),
        1
    );
}

/// Per-chunk probe: records hook order, mutates the output/response,
/// and can short-circuit or fail at a chosen call index.
struct ChunkHook {
    label: &'static str,
    events: Arc<Mutex<Vec<String>>>,
    respond_at: Option<usize>,
    fail_predict_at: Option<usize>,
    fail_encode_at: Option<usize>,
    predict_calls: Mutex<usize>,
    encode_calls: Mutex<usize>,
}

fn chunk_hook(
    label: &'static str,
    events: &Arc<Mutex<Vec<String>>>,
    respond_at: Option<usize>,
    fail_predict_at: Option<usize>,
    fail_encode_at: Option<usize>,
) -> Arc<ChunkHook> {
    Arc::new(ChunkHook {
        label,
        events: Arc::clone(events),
        respond_at,
        fail_predict_at,
        fail_encode_at,
        predict_calls: Mutex::new(0),
        encode_calls: Mutex::new(0),
    })
}

fn bump(calls: &Mutex<usize>) -> usize {
    let mut calls = calls.lock().unwrap();
    *calls += 1;
    *calls - 1
}

#[async_trait::async_trait]
impl Callback<Echo> for ChunkHook {
    async fn after_predict(
        &self,
        output: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        let call = bump(&self.predict_calls);
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:after_predict:{call}", self.label));
        if self.fail_predict_at == Some(call) {
            return Err(BackendError::internal("predict hook rejected the chunk"));
        }
        if self.respond_at == Some(call) {
            let response = WorkerResponse::json(&json!({"early": call}))
                .map_err(|error| BackendError::internal(error.to_string()))?;
            return Ok(CallbackFlow::Respond(response));
        }
        if let Some(object) = output.as_object_mut() {
            object.insert("predicted_by".to_string(), json!(self.label));
        }
        ctx.response_headers
            .insert(format!("x-{}", self.label), "1".to_string());
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        _ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        let call = bump(&self.encode_calls);
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:after_encode:{call}", self.label));
        if self.fail_encode_at == Some(call) {
            return Err(BackendError::internal("encode hook rejected the chunk"));
        }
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

fn recorded(events: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    events.lock().unwrap().clone()
}

#[tokio::test]
async fn stream_chunks_run_the_post_predict_chain_in_registration_order() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![
        chunk_hook("a", &events, None, None, None),
        chunk_hook("b", &events, None, None, None),
    ];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    let outcome = pipeline
        .run_stream(request(json!({"chunks": 2})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
        .expect("stream");

    assert!(matches!(outcome.termination, StreamTermination::Done));
    assert_eq!(outcome.tokens_generated, 2, "one count per emitted chunk");
    assert_eq!(chunks.len(), 2);
    for (index, chunk) in chunks.iter().enumerate() {
        let body: Value = serde_json::from_slice(&chunk.content).unwrap();
        assert_eq!(body["chunk"], json!(index));
        assert_eq!(
            body["predicted_by"],
            json!("b"),
            "every chunk passes through after_predict"
        );
        assert_eq!(chunk.headers.get("x-encoded-a"), Some("1"));
        assert_eq!(chunk.headers.get("x-encoded-b"), Some("1"));
        assert_eq!(
            chunk.headers.get("x-a"),
            Some("1"),
            "callback ctx headers merge into every chunk"
        );
        assert_eq!(chunk.headers.get("x-b"), Some("1"));
    }
    assert_eq!(
        recorded(&events),
        vec![
            "a:after_predict:0",
            "b:after_predict:0",
            "a:after_encode:0",
            "b:after_encode:0",
            "a:after_predict:1",
            "b:after_predict:1",
            "a:after_encode:1",
            "b:after_encode:1",
            "a:close:Done",
            "b:close:Done",
        ]
    );
}

#[tokio::test]
async fn a_predict_respond_hook_ends_the_stream_with_the_early_chunk() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> =
        vec![chunk_hook("a", &events, Some(1), None, None)];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    let outcome = pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
        .expect("stream");

    assert!(matches!(outcome.termination, StreamTermination::Done));
    let bodies: Vec<Value> = chunks
        .iter()
        .map(|chunk| serde_json::from_slice(&chunk.content).unwrap())
        .collect();
    assert_eq!(
        bodies,
        vec![
            json!({"chunk": 0, "predicted_by": "a"}),
            json!({"early": 1}),
        ],
        "the early response is the final chunk; later chunks never ship"
    );
    assert_eq!(
        recorded(&events),
        vec![
            "a:after_predict:0",
            "a:after_encode:0",
            "a:after_predict:1",
            "a:close:Done",
        ]
    );
}

#[tokio::test]
async fn an_encode_hook_error_suppresses_the_chunk_and_fails_the_stream() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> =
        vec![chunk_hook("a", &events, None, None, Some(1))];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    let error = match pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("expected the encode hook error to fail the stream"),
    };

    assert_eq!(error.detail(), "encode hook rejected the chunk");
    let bodies: Vec<Value> = chunks
        .iter()
        .map(|chunk| serde_json::from_slice(&chunk.content).unwrap())
        .collect();
    assert_eq!(
        bodies,
        vec![json!({"chunk": 0, "predicted_by": "a"})],
        "the rejected chunk must not be emitted"
    );
    assert_eq!(
        recorded(&events),
        vec![
            "a:after_predict:0",
            "a:after_encode:0",
            "a:after_predict:1",
            "a:after_encode:1",
            "a:on_error",
            "a:close:Error",
        ]
    );
}

#[tokio::test]
async fn a_predict_hook_error_fails_the_stream_before_the_chunk() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> =
        vec![chunk_hook("a", &events, None, Some(0), None)];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    let error = match pipeline
        .run_stream(request(json!({"chunks": 2})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("expected the predict hook error to fail the stream"),
    };

    assert_eq!(error.detail(), "predict hook rejected the chunk");
    assert!(chunks.is_empty(), "no chunk may ship after a hook error");
    assert_eq!(
        recorded(&events),
        vec!["a:after_predict:0", "a:on_error", "a:close:Error"]
    );
}

/// Error-override probe (Python parity: an `on_error` hook returning a
/// `Response`). Records the error hooks, tags ctx headers in
/// `before_decode_request` so the merge into the replacement is observable,
/// and can fail the request there or fail its own `on_error`.
struct ErrorMapper {
    label: &'static str,
    events: Arc<Mutex<Vec<String>>>,
    override_response: Option<WorkerResponse>,
    fail_before_decode: bool,
    fail_map: bool,
}

fn error_mapper(
    label: &'static str,
    events: &Arc<Mutex<Vec<String>>>,
    override_body: Option<Value>,
) -> Arc<ErrorMapper> {
    Arc::new(ErrorMapper {
        label,
        events: Arc::clone(events),
        override_response: override_body.map(|body| {
            WorkerResponse::json(&body)
                .map(|response| response.with_header("x-mapper", "explicit"))
                .map_err(|error| BackendError::internal(error.to_string()))
                .expect("override response")
        }),
        fail_before_decode: false,
        fail_map: false,
    })
}

#[async_trait::async_trait]
impl Callback<Echo> for ErrorMapper {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        ctx.response_headers
            .insert(format!("x-ctx-{}", self.label), "1".to_string());
        ctx.response_headers
            .insert("x-mapper".to_string(), "ctx".to_string());
        if self.fail_before_decode {
            return Err(BackendError::bad_request("before_decode rejected"));
        }
        Ok(CallbackFlow::Continue)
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
        if self.fail_map {
            return Err(BackendError::internal("on_error hook failed"));
        }
        Ok(self.override_response.clone())
    }
}

#[tokio::test]
async fn an_on_error_override_replaces_the_unary_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![
        chunk_hook("a", &events, None, None, None),
        error_mapper("m", &events, Some(json!({"custom": "unary"}))),
    ];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"fail": true})), &mut ctx)
        .await
        .expect("the override replaces the error");
    let body: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(body, json!({"custom": "unary"}));
    assert_eq!(
        response.headers.get("x-ctx-m"),
        Some("1"),
        "ctx headers merge into the replacement"
    );
    assert_eq!(
        response.headers.get("x-mapper"),
        Some("explicit"),
        "the replacement's own headers win over ctx headers"
    );
    assert_eq!(
        recorded(&events),
        vec!["a:on_error", "m:on_error"],
        "every on_error observes the failure before the override is collected"
    );
}

#[tokio::test]
async fn an_on_error_override_replaces_a_hook_failure() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mapper = Arc::new(ErrorMapper {
        label: "m",
        events: Arc::clone(&events),
        override_response: Some(
            WorkerResponse::json(&json!({"custom": "hook"}))
                .map_err(|error| BackendError::internal(error.to_string()))
                .expect("override response"),
        ),
        fail_before_decode: true,
        fail_map: false,
    });
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![mapper];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"input": 1})), &mut ctx)
        .await
        .expect("the override replaces the hook error");
    let body: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(body, json!({"custom": "hook"}));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["m:on_error"],
        "decode/predict never ran, so the data hooks stayed silent"
    );
}

#[tokio::test]
async fn the_last_on_error_override_in_registration_order_wins() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![
        error_mapper("a", &events, Some(json!({"who": "a"}))),
        error_mapper("b", &events, Some(json!({"who": "b"}))),
    ];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let response = pipeline
        .run_unary(request(json!({"fail": true})), &mut ctx)
        .await
        .expect("override");
    let body: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(
        body,
        json!({"who": "b"}),
        "Python parity: the last response returned by a hook wins"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec!["a:on_error", "b:on_error"]
    );
}

#[tokio::test]
async fn a_failing_on_error_hook_never_masks_the_original_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mapper = Arc::new(ErrorMapper {
        label: "m",
        events: Arc::clone(&events),
        override_response: None,
        fail_before_decode: false,
        fail_map: true,
    });
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![mapper];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();

    let error = pipeline
        .run_unary(request(json!({"fail": true})), &mut ctx)
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), Some(422));
    assert_eq!(error.detail(), "rejected by model");
    assert_eq!(*events.lock().unwrap(), vec!["m:on_error"]);
}

#[tokio::test]
async fn a_stream_hook_error_override_ships_as_the_final_chunk_then_done() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![
        chunk_hook("a", &events, None, Some(1), None),
        error_mapper("m", &events, Some(json!({"custom": "stream"}))),
    ];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    let outcome = pipeline
        .run_stream(request(json!({"chunks": 3})), &mut ctx, |response| {
            chunks.push(response)
        })
        .await
        .expect("the override ends the stream cleanly");

    assert!(matches!(outcome.termination, StreamTermination::Done));
    assert_eq!(
        outcome.tokens_generated, 0,
        "a recovered stream reports zero tokens (Python parity)"
    );
    let bodies: Vec<Value> = chunks
        .iter()
        .map(|chunk| serde_json::from_slice(&chunk.content).unwrap())
        .collect();
    assert_eq!(
        bodies,
        vec![
            json!({"chunk": 0, "predicted_by": "a"}),
            json!({"custom": "stream"}),
        ],
        "the replacement is the final chunk; the failing chunk never ships"
    );
    assert_eq!(
        recorded(&events),
        vec![
            "a:after_predict:0",
            "a:after_encode:0",
            "a:after_predict:1",
            "a:on_error",
            "m:on_error",
            "a:close:Error",
        ],
        "one close reports Error even though the wire ends with Done"
    );
}

#[tokio::test]
async fn a_mid_stream_backend_error_override_closes_error() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![
        chunk_hook("a", &events, None, None, None),
        error_mapper("m", &events, Some(json!({"custom": "backend"}))),
    ];
    let backend = Echo;
    let metrics = MetricsHandle::new();
    let pipeline = Pipeline::new(&backend, &callbacks, &metrics);
    let mut ctx = RequestContext::default();
    let mut chunks = Vec::new();

    let outcome = pipeline
        .run_stream(
            request(json!({"chunks": 1, "stream_fail": true})),
            &mut ctx,
            |response| chunks.push(response),
        )
        .await
        .expect("the override ends the stream cleanly");

    assert!(matches!(outcome.termination, StreamTermination::Done));
    assert_eq!(
        outcome.tokens_generated, 0,
        "a recovered stream reports zero tokens (Python parity)"
    );
    let bodies: Vec<Value> = chunks
        .iter()
        .map(|chunk| serde_json::from_slice(&chunk.content).unwrap())
        .collect();
    assert_eq!(
        bodies,
        vec![
            json!({"chunk": 0, "predicted_by": "a"}),
            json!({"custom": "backend"}),
        ]
    );
    assert_eq!(
        recorded(&events),
        vec![
            "a:after_predict:0",
            "a:after_encode:0",
            "a:on_error",
            "m:on_error",
            "a:close:Error",
        ],
        "exactly one close reports Error; the wire still ends with Done"
    );
}
