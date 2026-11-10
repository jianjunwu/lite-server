//! Reference Rust backend used by the contract kit and e2e tests.
//!
//! JSON requests with an integer `input` are doubled (`{"input": 21}` →
//! `{"output": 42}`); every other JSON value is echoed under `output`. Raw
//! payloads are JSON-encoded as a byte array so they round-trip losslessly.

use futures::stream::BoxStream;
use lite_server_worker::{
    Backend, BackendError, InboundPayload, InboundRequest, Method, RequestContext, RouteContext,
    RouteRequest, RouteResponse, RouteSpec, WorkerResponse,
};
use lite_server_worker_protocol::{CapabilitySet, WorkerMetadata};
use serde_json::{json, Value};

#[derive(Default)]
struct Echo {
    /// Incremented by `on_file_changed`; requests opt into reporting it so
    /// tests can observe a weight/config hot-swap without a restart.
    generation: u64,
}

impl Backend for Echo {
    type Input = Value;
    type Output = Value;
    type BatchedInput = Vec<Value>;
    type BatchedOutput = Vec<Value>;

    // W7-W10 advertise unary, batch, stream, and the lifecycle surface; W13
    // adds bidi/decoupled and W15 adds custom routes.
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        stream: true,
        bidi: true,
        decoupled: true,
        custom_routes: true,
        protocols: lite_server_worker_protocol::ProtocolCapabilities {
            native: true,
            kserve: true,
            openai: false,
        },
        ..CapabilitySet::none()
    };

    fn metadata() -> WorkerMetadata {
        WorkerMetadata::default()
    }

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        Ok(match request.payload {
            InboundPayload::Json(value) => value,
            InboundPayload::TritonBinary { head, .. } => head,
            InboundPayload::Raw { bytes, .. } => json!({
                "raw": bytes.iter().copied().collect::<Vec<u8>>(),
            }),
        })
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        if input.get("panic").and_then(Value::as_bool).unwrap_or(false) {
            // Deliberate failure-isolation probe: the runtime must contain
            // this panic at the request boundary and keep serving.
            panic!("echo backend panic requested by input");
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
        Ok(output)
    }

    async fn on_file_changed(
        &mut self,
        _changed: &[std::path::PathBuf],
        _ctx: &lite_server_worker::ChangeContext<'_>,
    ) -> Result<lite_server_worker::ChangeOutcome, BackendError> {
        // Weight/config hot-swap: refresh in place and keep serving. Source
        // changes would return RestartRequired (the core restarts the worker).
        self.generation += 1;
        Ok(lite_server_worker::ChangeOutcome::Reloaded)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output)
            .map_err(|error| BackendError::internal(format!("encode response: {error}")))
    }

    fn stream<'a>(
        &'a self,
        input: Self::Input,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        // `{"chunks": n}` controls the count; the default is 3.
        let count = input
            .get("chunks")
            .and_then(Value::as_u64)
            .unwrap_or(3)
            .min(1024) as usize;
        Box::pin(futures::stream::iter(
            (0..count).map(move |index| Ok(json!({ "chunk": index }))),
        ))
    }

    async fn batch(
        &self,
        inputs: Vec<Self::Input>,
        _ctx: &lite_server_worker::BatchContext<'_>,
    ) -> Result<Self::BatchedInput, BackendError> {
        Ok(inputs)
    }

    async fn predict_batch(
        &self,
        input: Self::BatchedInput,
        ctx: &lite_server_worker::BatchContext<'_>,
    ) -> Result<Self::BatchedOutput, BackendError> {
        let mut outputs = Vec::with_capacity(input.len());
        for (index, item) in input.into_iter().enumerate() {
            let request_ctx = ctx
                .requests
                .get(index)
                .or_else(|| ctx.requests.first())
                .ok_or_else(|| BackendError::internal("batch context is empty"))?;
            let mut output = self.predict(item, request_ctx).await?;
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
        _ctx: &lite_server_worker::BatchContext<'_>,
    ) -> Result<Vec<Self::Output>, BackendError> {
        Ok(output)
    }

    fn routes(&self) -> Vec<RouteSpec> {
        vec![
            RouteSpec {
                method: Method::Get,
                path: "/echo/status",
            },
            RouteSpec {
                method: Method::Post,
                path: "/echo/proxy",
            },
            RouteSpec {
                method: Method::Get,
                path: "/echo/stream",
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
                let response = WorkerResponse::json(&json!({"status": "ok"}))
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
                    .map_err(|error| BackendError::invalid_request(error.to_string()))?;
                let model = body
                    .get("model")
                    .and_then(Value::as_str)
                    .ok_or_else(|| BackendError::invalid_request("proxy requires a model"))?;
                let version = body.get("version").and_then(Value::as_str);
                let payload = body.get("input").cloned().unwrap_or(Value::Null);
                let payload = serde_json::to_vec(&payload)
                    .map_err(|error| BackendError::internal(error.to_string()))?;
                let response = ctx.server.infer(model, version, payload.into()).await?;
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

fn main() {
    if let Err(error) = lite_server_worker::run(Echo::default()) {
        eprintln!("[ERROR] echo worker failed: {error}");
        std::process::exit(1);
    }
}
