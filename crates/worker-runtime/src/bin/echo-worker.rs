//! Reference Rust backend used by the contract kit and e2e tests.
//!
//! JSON requests with an integer `input` are doubled (`{"input": 21}` →
//! `{"output": 42}`); every other JSON value is echoed under `output`. Raw
//! payloads are JSON-encoded as a byte array so they round-trip losslessly.

// `#[path]` keeps test probes out of Cargo's src/bin autodiscovery.
#[path = "echo-worker/bidi_probe.rs"]
mod bidi_probe;
#[path = "echo-worker/cb_probe.rs"]
mod cb_probe;
#[path = "echo-worker/decoupled_hold.rs"]
mod decoupled_hold;
#[path = "echo-worker/early_return_probe.rs"]
mod early_return_probe;
#[path = "echo-worker/stdout_probe.rs"]
mod stdout_probe;

use std::collections::HashMap;
use std::sync::Arc;

use bidi_probe::EchoBidi;
use futures::stream::BoxStream;
use futures::FutureExt;
use serde_json::{json, Value};
use worker_backend::chat::OpenAiFuture;
use worker_backend::{Backend, Callback, CallbackFlow, ChatBackend, StageOutcome};
use worker_protocol::{
    CapabilitySet, ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage, ChatRequest,
    ChatResponse, ChatUsage, CompletionChoice, CompletionChunk, CompletionRequest,
    CompletionResponse, EmbeddingObject, EmbeddingRequest, EmbeddingResponse, EmbeddingUsage,
    OpenAiCapabilities, TensorMetadata, WorkerMetadata,
};
use worker_sdk::{
    encode_tensor, AcceleratorReading, BackendError, BidiStreamHandler, CBSequence, InboundPayload,
    InboundRequest, Method, MetricId, MetricKind, RequestContext, ResponseSender, RouteContext,
    RouteDef, RouteRequest, RouteResponse, SequenceId, SetupContext, StreamStatsSnapshot,
    WorkerResponse,
};

#[derive(Default)]
struct Echo {
    /// Incremented by `on_file_changed`; requests opt into reporting it so
    /// tests can observe a weight/config hot-swap without a restart.
    generation: u64,
    /// Per-sequence generation limit for the continuous-batching demo.
    cb_limits: HashMap<SequenceId, usize>,
    /// Custom counter registered in setup and reported per prediction.
    hits: Option<MetricId>,
    /// Set by `setup`; exposed on the lifecycle route.
    ready: bool,
    /// The `custom` subtree of the parsed model config, captured in setup so
    /// requests can echo it (Python parity: `self.config.get("custom")`).
    custom_config: Value,
    /// Incremented by the stream-close callback; exposed on the lifecycle
    /// route so tests can observe that a cancelled stream was reaped.
    stream_closes: Arc<std::sync::atomic::AtomicUsize>,
    /// Incremented by every `predict` call (warmup dummies and real
    /// inferences alike; health probes never reach `predict`). Served on the
    /// Rust-only `/echo/predicts` route so e2e tests can assert exact warmup
    /// execution counts before and after readiness.
    predicts: std::sync::atomic::AtomicU64,
    /// Incremented by every `/echo/status` route call. Served on the
    /// Rust-only `/echo/predicts` route so e2e tests can assert exact
    /// custom-route warmup counts without the counted route doubling as the
    /// observation channel.
    status_hits: std::sync::atomic::AtomicU64,
    /// Stats of the last closed uni-stream, recorded by the stream-close
    /// callback and echoed by the `include_stream_stats` probe (Python
    /// parity: the echo model's `Audit.last_stream_stats`).
    last_stream_stats: Arc<std::sync::Mutex<Option<StreamStatsSnapshot>>>,
}

impl Backend for Echo {
    type Input = Value;
    type Output = Value;
    type BatchedInput = Vec<Value>;
    type BatchedOutput = Vec<Value>;

    // The reference backend serves every transport shape the SDK supports.
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        stream: true,
        bidi: true,
        decoupled: true,
        continuous_batching: true,
        custom_routes: true,
        protocols: worker_protocol::ProtocolCapabilities {
            native: true,
            kserve: true,
            openai: true,
        },
        ..CapabilitySet::none()
    };

    fn metadata() -> WorkerMetadata {
        // Declared so e2e tests can watch the handshake metadata flow into
        // the KServe model-metadata endpoints.
        WorkerMetadata {
            inputs: vec![TensorMetadata {
                name: "input".to_string(),
                datatype: "INT64".to_string(),
                shape: vec![-1],
            }],
            outputs: vec![TensorMetadata {
                name: "output".to_string(),
                datatype: "INT64".to_string(),
                shape: vec![-1],
            }],
        }
    }

    async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
        // Contract-test hooks, all inert unless the env var is set:
        // - ECHO_SETUP_FD1_NOISE writes raw bytes to fd 1 the way a native
        //   library emits init logs, to prove the runtime keeps the handshake
        //   line clean.
        // - ECHO_SETUP_BLOCK_FILE blocks setup until the named file exists
        //   (dropping a sibling ".entered" marker first) so a test can kill
        //   the parent deterministically while setup is in flight.
        // - ECHO_SETUP_FAIL fails setup with the given message, to prove the
        //   structured error handshake.
        if let Ok(noise) = std::env::var("ECHO_SETUP_FD1_NOISE") {
            stdout_probe::write_fd1(&noise);
        }
        if let Ok(release) = std::env::var("ECHO_SETUP_BLOCK_FILE") {
            block_setup_until_release(&release);
        }
        if let Ok(reason) = std::env::var("ECHO_SETUP_FAIL") {
            return Err(BackendError::internal(format!(
                "echo setup failed: {reason}"
            )));
        }
        self.hits = Some(
            ctx.metrics
                .register_metric("parity_hits", MetricKind::Counter),
        );
        self.custom_config = ctx.config.get("custom").cloned().unwrap_or(Value::Null);
        self.ready = true;
        Ok(())
    }

    async fn teardown(
        &mut self,
        _ctx: &mut worker_sdk::TeardownContext<'_>,
    ) -> Result<(), BackendError> {
        // Contract-test probe: teardown only runs when every runtime task
        // released its state clone, so the marker proves an orderly stop.
        if let Ok(marker) = std::env::var("ECHO_TEARDOWN_MARKER") {
            let _ = std::fs::write(marker, b"teardown");
        }
        Ok(())
    }

    async fn decode_request(
        &self,
        request: InboundRequest,
        ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        if let Some(response) =
            early_return_probe::stage(ctx.meta.headers.get("x-early-stage"), "decode_request")?
        {
            return Ok(StageOutcome::Early(response));
        }
        Ok(StageOutcome::Value(match request.payload {
            InboundPayload::Json(value) => value,
            InboundPayload::TritonBinary { head, .. } => head,
            InboundPayload::Raw { bytes, .. } => json!({
                "raw": bytes.iter().copied().collect::<Vec<u8>>(),
            }),
        }))
    }

    async fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        self.predicts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(delay_ms) = input.get("predict_delay_ms").and_then(Value::as_u64) {
            // Test-only pacing probe (mirrors `chunk_delay_ms` on streams):
            // lets e2e tests drive deterministic unary timeouts. Production
            // shapes omit the key and stay on the unpaced path.
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        }
        if let Some(response) =
            early_return_probe::stage(ctx.meta.headers.get("x-early-stage"), "predict")?
        {
            return Ok(StageOutcome::Early(response));
        }
        if input.get("panic").and_then(Value::as_bool).unwrap_or(false) {
            // Deliberate failure-isolation probe: the runtime must contain
            // this panic at the request boundary and keep serving.
            panic!("echo backend panic requested by input");
        }
        if input
            .get("reject")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            // Deterministic typed error used by the runtime parity suite.
            return Err(BackendError::bad_request("rejected"));
        }
        if let Some(other) = input.get("error").and_then(Value::as_str) {
            // Error vocabulary probe shared with the Python echo model and
            // tests/parity/fixtures/error_matrix.json.
            return Err(match other {
                "bad_request" => BackendError::bad_request("bad request"),
                "unauthorized" => BackendError::unauthorized("unauthorized"),
                "forbidden" => BackendError::forbidden("forbidden"),
                "not_found" => BackendError::not_found("not found"),
                // Author-declared 500 (Python `InternalServerError` parity):
                // `BackendError::internal` is the *unexpected*-failure origin
                // and its detail is sanitized by the core.
                "internal" => BackendError::server_error("internal"),
                "unavailable" => BackendError::unavailable("unavailable"),
                "not_implemented" => BackendError::not_implemented("capability"),
                "deadline_exceeded" => BackendError::deadline_exceeded("deadline exceeded"),
                "model_error" => BackendError::model_error(409, "conflict"),
                _ => BackendError::bad_request(format!("unknown error probe {other}")),
            });
        }
        if let Some(hits) = self.hits {
            ctx.metrics.report_metric(hits, 1.0);
        }
        ctx.metrics.report_accelerator_metrics(AcceleratorReading {
            device: "cpu:0".to_string(),
            accel: "cpu".to_string(),
            utilization_percent: Some(50.0),
            memory_used_bytes: Some(1024.0),
            memory_total_bytes: Some(2048.0),
            temperature_celsius: None,
        });
        if input
            .get("probe_invalid_output")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            // json_schema parity probe: deliberately violates the compiled
            // output schema (Python parity: the echo model returns the same).
            return Ok(StageOutcome::Value(json!({ "probe_result": 42 })));
        }
        // Response-helper probes pass through untouched so encode_response
        // can build the helper response (parity: the Python model returns
        // PlainTextResponse/HTMLResponse/RedirectResponse/encode_tensor).
        if input.get("respond").is_some() || input.get("tensor").is_some() {
            return Ok(StageOutcome::Value(input));
        }
        let mut output = match input.get("input").and_then(Value::as_i64) {
            Some(value) => json!({ "output": value.saturating_mul(2) }),
            None => json!({ "output": input }),
        };
        if input
            .get("include_generation")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            if let Some(object) = output.as_object_mut() {
                object.insert("generation".to_string(), json!(self.generation));
            }
        }
        if input
            .get("include_config")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            // Parsed-model-config probe: echo the `custom` subtree captured
            // in setup so the parity suite can compare both runtimes.
            if let Some(object) = output.as_object_mut() {
                object.insert("config".to_string(), self.custom_config.clone());
            }
        }
        if input
            .get("include_meta")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            if let Some(object) = output.as_object_mut() {
                object.insert(
                    "sequence_id".to_string(),
                    json!(ctx.meta.sequence_id.clone()),
                );
                object.insert("sequence_start".to_string(), json!(ctx.meta.sequence_start));
                object.insert("sequence_end".to_string(), json!(ctx.meta.sequence_end));
                object.insert(
                    "header".to_string(),
                    json!(ctx.meta.headers.get("x-parity-meta")),
                );
            }
        }
        if input
            .get("include_stage")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            // Stage probe (Python parity: the echo model echoes `ctx.stage`):
            // `encode_response` adds its own tag when it sees this one.
            if let Some(object) = output.as_object_mut() {
                object.insert(
                    "predict_stage".to_string(),
                    json!(ctx.stage.map(|stage| stage.as_str())),
                );
            }
        }
        if input
            .get("include_stream_stats")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            let stats = self
                .last_stream_stats
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let value = match stats.as_ref() {
                Some(snapshot) => json!({"chunks": snapshot.chunks, "bytes": snapshot.bytes}),
                None => Value::Null,
            };
            if let Some(object) = output.as_object_mut() {
                object.insert("stream_stats".to_string(), value);
            }
        }
        Ok(StageOutcome::Value(output))
    }

    async fn on_file_changed(
        &mut self,
        _changed_files: &[std::path::PathBuf],
        _ctx: &worker_sdk::ChangeContext<'_>,
    ) -> Result<worker_sdk::ChangeOutcome, BackendError> {
        // Weight/config hot-swap: refresh in place and keep serving. Source
        // changes would return RestartRequired (the core restarts the worker).
        self.generation += 1;
        Ok(worker_sdk::ChangeOutcome::Reloaded)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        // Stage probe (Python parity): an output carrying `predict_stage`
        // opted in via `include_stage`, so the encode stage tag rides along.
        let mut output = output;
        if output.get("predict_stage").is_some() {
            if let Some(object) = output.as_object_mut() {
                object.insert(
                    "encode_stage".to_string(),
                    json!(ctx.stage.map(|stage| stage.as_str())),
                );
            }
        }
        // Opt-in response-helper branches driven by the parity fixtures; the
        // default JSON path below is unchanged.
        if let Some(kind) = output.get("respond").and_then(Value::as_str) {
            let content = output
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            return match kind {
                "text" => Ok(WorkerResponse::text(content)),
                "html" => Ok(WorkerResponse::html(content)),
                "redirect" => {
                    let location = output
                        .get("location")
                        .and_then(Value::as_str)
                        .ok_or_else(|| BackendError::bad_request("redirect requires a location"))?;
                    let status = output.get("status").and_then(Value::as_u64).unwrap_or(302) as u16;
                    Ok(WorkerResponse::redirect(location).with_status(status))
                }
                other => Err(BackendError::bad_request(format!(
                    "unknown respond kind: {other}"
                ))),
            };
        }
        if let Some(spec) = output.get("tensor") {
            let dtype = spec
                .get("dtype")
                .and_then(Value::as_str)
                .ok_or_else(|| BackendError::bad_request("tensor requires a dtype"))?;
            let shape = json_u64_list(spec.get("shape"), "tensor shape")?
                .into_iter()
                .map(|dim| {
                    usize::try_from(dim)
                        .map_err(|_| BackendError::bad_request("tensor shape is too large"))
                })
                .collect::<Result<Vec<usize>, BackendError>>()?;
            let bytes = json_u64_list(spec.get("bytes"), "tensor bytes")?
                .into_iter()
                .map(|value| {
                    u8::try_from(value)
                        .map_err(|_| BackendError::bad_request("tensor bytes must be in 0..=255"))
                })
                .collect::<Result<Vec<u8>, BackendError>>()?;
            return encode_tensor(bytes, dtype, &shape);
        }
        WorkerResponse::json(&output)
            .map_err(|error| BackendError::internal(format!("encode response: {error}")))
    }

    fn stream_predict<'a>(
        &'a self,
        input: Self::Input,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        // `{"chunks": n}` controls the count; the default is 3. An optional
        // `chunk_delay_ms` paces the generator so a core-side first_chunk
        // cancel deterministically lands mid-stream on an otherwise instant
        // generator (test probe; production shapes omit it).
        let count = input
            .get("chunks")
            .and_then(Value::as_u64)
            .unwrap_or(3)
            .min(1024) as usize;
        let delay = input
            .get("chunk_delay_ms")
            .and_then(Value::as_u64)
            .map(std::time::Duration::from_millis);
        Box::pin(futures::stream::unfold(
            (0usize, count, delay),
            move |(index, count, delay)| async move {
                if index >= count {
                    return None;
                }
                if index > 0 {
                    if let Some(delay) = delay {
                        tokio::time::sleep(delay).await;
                    }
                }
                Some((Ok(json!({ "chunk": index })), (index + 1, count, delay)))
            },
        ))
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
            let request_ctx = ctx
                .requests
                .get(index)
                .or_else(|| ctx.requests.first())
                .ok_or_else(|| BackendError::internal("batch context is empty"))?;
            let mut output = match self.predict(item, request_ctx).await? {
                StageOutcome::Value(output) => output,
                StageOutcome::Early(_) => {
                    return Err(BackendError::internal(
                        "early return is not supported by predict_batch",
                    ));
                }
            };
            // Prove aggregation reached the same `predict_batch` call.
            if let Some(object) = output.as_object_mut() {
                object.insert(
                    "batch_size".to_string(),
                    serde_json::json!(ctx.requests.len()),
                );
            }
            outputs.push(output);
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

    async fn predict_decoupled(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
        sender: ResponseSender<Self::Output>,
    ) -> Result<(), BackendError> {
        decoupled_hold::predict_decoupled(self, input, ctx, sender).await
    }

    fn bidi_stream(
        &self,
        _ctx: &RequestContext,
    ) -> Result<Box<dyn BidiStreamHandler<Self::Output>>, BackendError> {
        Ok(Box::new(EchoBidi::default()))
    }

    async fn prefill(
        &mut self,
        seq: SequenceId,
        input: &Self::Input,
        ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        let limit = input.get("max_tokens").and_then(Value::as_u64).unwrap_or(3) as usize;
        self.cb_limits.insert(seq, limit);
        cb_probe::record_prefill(input, ctx);
        Ok(())
    }

    async fn step(
        &mut self,
        active_sequences: &mut [CBSequence<Self::Input>],
    ) -> Result<Vec<bytes::Bytes>, BackendError> {
        Ok(active_sequences.iter().map(cb_probe::step_token).collect())
    }

    fn has_finished(
        &self,
        seq: &SequenceId,
        _token: Option<&bytes::Bytes>,
        generated_sequence: &[bytes::Bytes],
        _ctx: &RequestContext,
    ) -> bool {
        generated_sequence.len() >= self.cb_limits.get(seq).copied().unwrap_or(3)
    }

    async fn encode_sequence(
        &self,
        tokens: Vec<bytes::Bytes>,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        let tokens: Vec<String> = tokens
            .iter()
            .map(|token| String::from_utf8_lossy(token).into_owned())
            .collect();
        let mut body = json!({
            "count": tokens.len(),
            "text": tokens.join(" "),
            "tokens": tokens,
        });
        if let Some(rows) = cb_probe::rows(ctx) {
            body["probe"] = rows;
        }
        WorkerResponse::json(&body).map_err(|error| BackendError::internal(error.to_string()))
    }

    fn routes(&self) -> Vec<RouteDef> {
        vec![
            RouteDef {
                method: Method::Get,
                path: "/echo/status",
            },
            RouteDef {
                method: Method::Post,
                path: "/echo/proxy",
            },
            RouteDef {
                method: Method::Get,
                path: "/echo/stream",
            },
            RouteDef {
                method: Method::Get,
                path: "/echo/lifecycle",
            },
            // Rust-only (not part of the Python parity surface): the exact
            // `predict` call count, so e2e tests can assert warmup execution
            // counts without touching the parity-compared lifecycle body.
            RouteDef {
                method: Method::Get,
                path: "/echo/predicts",
            },
        ]
    }

    async fn handle_route(
        &self,
        request: RouteRequest,
        ctx: &RouteContext,
    ) -> Result<RouteResponse, BackendError> {
        match (request.method, request.path.as_str()) {
            (Method::Get, "/echo/status") => {
                self.status_hits
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let response = WorkerResponse::json(&json!({"status": "ok"}))
                    .map_err(|error| BackendError::internal(error.to_string()))?;
                Ok(RouteResponse::Unary(response))
            }
            (Method::Get, "/echo/lifecycle") => {
                let response = WorkerResponse::json(&json!({
                    "ready": self.ready,
                    "generation": self.generation,
                    "stream_closes": self
                        .stream_closes
                        .load(std::sync::atomic::Ordering::SeqCst),
                }))
                .map_err(|error| BackendError::internal(error.to_string()))?;
                Ok(RouteResponse::Unary(response))
            }
            (Method::Get, "/echo/predicts") => {
                let response = WorkerResponse::json(&json!({
                    "predicts": self.predicts.load(std::sync::atomic::Ordering::SeqCst),
                    "status_hits": self.status_hits.load(std::sync::atomic::Ordering::SeqCst),
                    // Process identity: lets e2e tests detect a respawned
                    // replacement deterministically instead of inferring it
                    // from timing.
                    "pid": std::process::id(),
                }))
                .map_err(|error| BackendError::internal(error.to_string()))?;
                Ok(RouteResponse::Unary(response))
            }
            (Method::Get, "/echo/stream") => {
                let stream = futures::stream::iter(
                    (0..3)
                        .map(|index| {
                            WorkerResponse::json(&json!({"chunk": index}))
                                .map(|mut response| {
                                    response.media_type = Some("text/event-stream".to_string());
                                    response
                                })
                                .map_err(|error| BackendError::internal(error.to_string()))
                        })
                        .collect::<Vec<_>>(),
                );
                Ok(RouteResponse::Stream(Box::pin(stream)))
            }
            (Method::Post, "/echo/proxy") => {
                // Prove `ctx.server` reaches the hosting core: proxy the body
                // to whatever model the caller names.
                let body: Value = serde_json::from_slice(&request.body)
                    .map_err(|error| BackendError::bad_request(error.to_string()))?;
                let model = body
                    .get("model")
                    .and_then(Value::as_str)
                    .ok_or_else(|| BackendError::bad_request("proxy requires a model"))?;
                let version = body.get("version").and_then(Value::as_str);
                let payload = body.get("input").cloned().unwrap_or(Value::Null);
                let payload = serde_json::to_vec(&payload)
                    .map_err(|error| BackendError::internal(error.to_string()))?;
                let response = ctx
                    .server
                    .inference()
                    .infer(model, version, payload.into())
                    .await?;
                Ok(RouteResponse::Unary(response))
            }
            _ => Err(BackendError::not_found(format!(
                "route {} {} is not handled",
                request.method.as_str(),
                request.path
            ))),
        }
    }
}

/// Unary-only variant selected by `ECHO_UNARY_ONLY`: declares only unary
/// inference (reusing the echo pipeline stages) so e2e tests exercise the
/// runtime's batch/stream fallbacks and the fallback-upgraded capability
/// advertisement. The batch/stream methods keep their unsupported defaults;
/// the runtime must never call them.
struct UnaryEcho(Echo);

impl Backend for UnaryEcho {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        protocols: worker_protocol::ProtocolCapabilities {
            native: true,
            kserve: true,
            openai: true,
        },
        ..CapabilitySet::none()
    };

    async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
        self.0.setup(ctx).await
    }

    async fn decode_request(
        &self,
        request: InboundRequest,
        ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        self.0.decode_request(request, ctx).await
    }

    async fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        self.0.predict(input, ctx).await
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        self.0.encode_response(output, ctx).await
    }
}

/// Deterministic typed OpenAI surface for the worker protocol contract test.
struct EchoOpenAi;

fn last_content(request: &ChatRequest) -> String {
    request
        .messages
        .last()
        .and_then(|message| message.content.as_str())
        .unwrap_or_default()
        .to_string()
}

fn has_tools(request: &ChatRequest) -> bool {
    request
        .extra
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| !tools.is_empty())
}

fn wants_logprobs(request: &ChatRequest) -> bool {
    request
        .extra
        .get("logprobs")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn wants_json_object(request: &ChatRequest) -> bool {
    request
        .extra
        .get("response_format")
        .and_then(|format| format.get("type"))
        .and_then(Value::as_str)
        == Some("json_object")
}

fn logprobs() -> Value {
    json!({"content": [{"token": "hi", "logprob": -0.1}]})
}

fn tool_call() -> Value {
    json!({
        "id": "call_1",
        "type": "function",
        "function": {"name": "lookup", "arguments": "{\"q\":\"hi\"}"}
    })
}

impl ChatBackend for EchoOpenAi {
    fn chat_capabilities(&self) -> OpenAiCapabilities {
        OpenAiCapabilities {
            chat: true,
            completions: true,
            embeddings: true,
            stream: true,
            tools: true,
            structured_outputs: true,
            logprobs: true,
            usage_reporting: true,
        }
    }

    fn chat<'a>(
        &'a self,
        request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, ChatResponse> {
        let logprobs = wants_logprobs(&request).then(logprobs);
        let (content, tool_calls, finish) = if has_tools(&request) {
            (Value::Null, Some(vec![tool_call()]), "tool_calls")
        } else if wants_json_object(&request) {
            (
                Value::String("{\"answer\":\"hi\"}".to_string()),
                None,
                "stop",
            )
        } else {
            (
                Value::String(format!("echo:{}", last_content(&request))),
                None,
                "stop",
            )
        };
        let response = ChatResponse {
            id: "chatcmpl-echo".to_string(),
            object: "chat.completion".to_string(),
            created: 1,
            model: request.model.unwrap_or_else(|| "echo".to_string()),
            choices: vec![ChatChoice {
                index: 0,
                message: ChatMessage {
                    role: "assistant".to_string(),
                    content,
                    name: None,
                    tool_calls,
                    tool_call_id: None,
                    extra: Default::default(),
                },
                finish_reason: Some(finish.to_string()),
                logprobs,
            }],
            usage: Some(ChatUsage::new(1, 1)),
            extra: Default::default(),
        };
        async move { Ok(response) }.boxed()
    }

    fn chat_stream<'a>(
        &'a self,
        request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<ChatChunk, BackendError>> {
        let logprobs = wants_logprobs(&request).then(logprobs);
        let chunk = |delta: ChatDelta, finish: Option<&str>, usage: Option<ChatUsage>| {
            Ok(ChatChunk {
                id: "chatcmpl-echo".to_string(),
                object: "chat.completion.chunk".to_string(),
                created: 1,
                model: "echo".to_string(),
                choices: vec![ChatChunkChoice {
                    index: 0,
                    delta,
                    finish_reason: finish.map(str::to_string),
                    logprobs: logprobs.clone(),
                    extra: Default::default(),
                }],
                usage,
                extra: Default::default(),
            })
        };
        let chunks = if has_tools(&request) {
            vec![
                chunk(
                    ChatDelta {
                        role: None,
                        content: None,
                        tool_calls: Some(vec![json!({
                            "index": 0,
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "lookup", "arguments": ""}
                        })]),
                        extra: Default::default(),
                    },
                    None,
                    None,
                ),
                chunk(
                    ChatDelta {
                        role: None,
                        content: None,
                        tool_calls: Some(vec![json!({
                            "index": 0,
                            "function": {"arguments": "{\"q\":\"hi\"}"}
                        })]),
                        extra: Default::default(),
                    },
                    Some("tool_calls"),
                    Some(ChatUsage::new(1, 2)),
                ),
            ]
        } else {
            let chunks = if wants_json_object(&request) {
                vec!["{\"answer\":\"hi\"}", ""]
            } else {
                vec!["a", "b"]
            };
            chunks
                .into_iter()
                .enumerate()
                .map(|(index, content)| {
                    chunk(
                        ChatDelta {
                            role: None,
                            content: Some(content.to_string()),
                            tool_calls: None,
                            extra: Default::default(),
                        },
                        (index == 1).then_some("stop"),
                        (index == 1).then(|| ChatUsage::new(1, 2)),
                    )
                })
                .collect()
        };
        Box::pin(futures::stream::iter(chunks))
    }

    fn completion<'a>(
        &'a self,
        request: CompletionRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, CompletionResponse> {
        let prompt = request.prompt.as_str().unwrap_or_default().to_string();
        let response = CompletionResponse {
            id: "cmpl-echo".to_string(),
            object: "text_completion".to_string(),
            created: 1,
            model: request.model.unwrap_or_else(|| "echo".to_string()),
            choices: vec![CompletionChoice {
                index: 0,
                text: format!("echo:{prompt}"),
                finish_reason: Some("stop".to_string()),
                logprobs: None,
            }],
            usage: Some(ChatUsage::new(1, 2)),
            extra: Default::default(),
        };
        async move { Ok(response) }.boxed()
    }

    fn completion_stream<'a>(
        &'a self,
        _request: CompletionRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<CompletionChunk, BackendError>> {
        Box::pin(futures::stream::once(async {
            Ok(CompletionChunk {
                id: "cmpl-echo".to_string(),
                object: "text_completion".to_string(),
                created: 1,
                model: "echo".to_string(),
                choices: vec![CompletionChoice {
                    index: 0,
                    text: "echo".to_string(),
                    finish_reason: Some("stop".to_string()),
                    logprobs: None,
                }],
                usage: Some(ChatUsage::new(1, 1)),
            })
        }))
    }

    fn embeddings<'a>(
        &'a self,
        request: EmbeddingRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, EmbeddingResponse> {
        let response = EmbeddingResponse {
            object: "list".to_string(),
            data: vec![EmbeddingObject {
                object: "embedding".to_string(),
                index: 0,
                embedding: json!([0.1, 0.2]),
            }],
            model: request.model.unwrap_or_else(|| "echo".to_string()),
            usage: Some(EmbeddingUsage {
                prompt_tokens: 1,
                total_tokens: 1,
            }),
            extra: Default::default(),
        };
        async move { Ok(response) }.boxed()
    }
}

/// Records the data-callback order into a response header so the parity suite
/// can compare it without a side channel.
#[derive(Default)]
struct EchoCallbacks {
    /// Shared with `Echo`: counts `on_stream_close` so tests can observe
    /// that a cancelled stream was reaped.
    stream_closes: Arc<std::sync::atomic::AtomicUsize>,
    /// Shared with `Echo`: remembers the last closed uni-stream's stats for
    /// the `include_stream_stats` probe.
    last_stream_stats: Arc<std::sync::Mutex<Option<StreamStatsSnapshot>>>,
}

fn mark(ctx: &mut RequestContext, name: &str) {
    let current = ctx
        .response_headers
        .get("x-callback-events")
        .cloned()
        .unwrap_or_default();
    let value = if current.is_empty() {
        name.to_string()
    } else {
        format!("{current},{name}")
    };
    ctx.response_headers
        .insert("x-callback-events".to_string(), value);
}

#[async_trait::async_trait]
impl Callback<Echo> for EchoCallbacks {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        mark(ctx, "before_decode_request");
        early_return_probe::early(
            ctx.meta.headers.get("x-early-hook"),
            "before_decode_request",
        )
    }

    async fn after_decode_request(
        &self,
        _input: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        mark(ctx, "after_decode_request");
        Ok(CallbackFlow::Continue)
    }

    async fn after_predict(
        &self,
        _output: &mut Value,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        mark(ctx, "after_predict");
        early_return_probe::early(ctx.meta.headers.get("x-early-hook"), "after_predict")
    }

    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        let current = ctx
            .response_headers
            .get("x-callback-events")
            .cloned()
            .unwrap_or_default();
        let value = if current.is_empty() {
            "after_encode_response".to_string()
        } else {
            format!("{current},after_encode_response")
        };
        response.headers.insert("x-callback-events", value);
        Ok(())
    }

    async fn on_stream_close(
        &self,
        ctx: &RequestContext,
        _reason: worker_backend::callbacks::StreamCloseReason,
    ) {
        self.stream_closes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Python parity: the echo model's Audit callback stores
        // `dict(ctx.stream_stats)` for the `include_stream_stats` probe.
        if let Some(stats) = &ctx.stream_stats {
            *self
                .last_stream_stats
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(stats.snapshot());
        }
    }
}

/// Parse a JSON array of unsigned integers for the response-helper probes.
fn json_u64_list(value: Option<&Value>, name: &str) -> Result<Vec<u64>, BackendError> {
    value
        .and_then(Value::as_array)
        .ok_or_else(|| BackendError::bad_request(format!("{name} must be an array")))?
        .iter()
        .map(|item| {
            item.as_u64()
                .ok_or_else(|| BackendError::bad_request(format!("{name} must be unsigned")))
        })
        .collect()
}

/// Block setup until `release` exists, first dropping a sibling
/// `<release>.entered` marker so a test can observe that setup is in flight
/// (and the parent pid has therefore already been captured) before killing the
/// parent. Only reached when `ECHO_SETUP_BLOCK_FILE` is set. A generous cap
/// keeps a broken test from hanging the worker forever.
fn block_setup_until_release(release: &str) {
    let entered = std::path::PathBuf::from(format!("{release}.entered"));
    let release = std::path::Path::new(release);
    let _ = std::fs::write(&entered, b"entered");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !release.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

fn main() {
    // Contract-test hook: run the unary-only variant so the core boots a
    // backend whose batch/stream surfaces exist only as runtime fallbacks.
    if std::env::var_os("ECHO_UNARY_ONLY").is_some() {
        let builder = worker_runtime::WorkerBuilder::new(UnaryEcho(Echo::default()));
        if let Err(error) = builder.run() {
            eprintln!("[ERROR] unary echo worker failed: {error}");
            std::process::exit(1);
        }
        return;
    }
    let stream_closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let last_stream_stats = Arc::new(std::sync::Mutex::new(None));
    let backend = Echo {
        stream_closes: Arc::clone(&stream_closes),
        last_stream_stats: Arc::clone(&last_stream_stats),
        ..Echo::default()
    };
    // Only the json-schema registration below mutates the list.
    #[cfg_attr(not(feature = "json-schema"), allow(unused_mut))]
    let mut callbacks: Vec<Arc<dyn Callback<Echo>>> = vec![Arc::new(EchoCallbacks {
        stream_closes,
        last_stream_stats,
    })];
    #[cfg(feature = "json-schema")]
    {
        // Python parity: the echo model registers the same conditional
        // validator after its audit callback.
        let (input_schema, output_schema) = parity_schemas();
        let validator = match worker_backend::JsonSchemaValidator::new(
            Some(&input_schema),
            Some(&output_schema),
        ) {
            Ok(validator) => validator,
            Err(error) => {
                eprintln!("[ERROR] echo worker schema validator failed: {error}");
                std::process::exit(1);
            }
        };
        callbacks.push(Arc::new(validator));
    }
    let builder = worker_runtime::WorkerBuilder::new(backend)
        .callbacks(callbacks)
        .openai(Arc::new(EchoOpenAi));
    if let Err(error) = builder.run() {
        eprintln!("[ERROR] echo worker failed: {error}");
        std::process::exit(1);
    }
}

/// Conditional probe schemas shared verbatim with the Python parity model
/// and `tests/parity/fixtures/json_schema.json`. They constrain only
/// requests that opt in via the `schema_probe` key (or carry the probed
/// property names), so the other parity probes on this shared binary pass
/// through unvalidated.
#[cfg(feature = "json-schema")]
fn parity_schemas() -> (serde_json::Value, serde_json::Value) {
    let input = serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "dependentRequired": {"schema_probe": ["prompt"]},
        "properties": {
            "prompt": {"type": "string", "minLength": 1},
            "probe_nested": {
                "type": "object",
                "properties": {"tags": {"type": "array", "items": {"type": "string"}}}
            }
        }
    });
    let output = serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"probe_result": {"type": "string"}}
    });
    (input, output)
}
