//! Reference Rust backend used by the contract kit and e2e tests.
//!
//! JSON requests with an integer `input` are doubled (`{"input": 21}` →
//! `{"output": 42}`); every other JSON value is echoed under `output`. Raw
//! payloads are JSON-encoded as a byte array so they round-trip losslessly.

use futures::stream::BoxStream;
use lite_server_worker::{
    Backend, BackendError, InboundPayload, InboundRequest, RequestContext, WorkerResponse,
};
use lite_server_worker_protocol::{CapabilitySet, WorkerMetadata};
use serde_json::{json, Value};

#[derive(Default)]
struct Echo;

impl Backend for Echo {
    type Input = Value;
    type Output = Value;
    type BatchedInput = Vec<Value>;
    type BatchedOutput = Vec<Value>;

    // W7/W8/W9 advertise unary, batch, and stream.
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        stream: true,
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
        let output = match input.get("input").and_then(Value::as_i64) {
            Some(value) => json!({ "output": value.saturating_mul(2) }),
            None => json!({ "output": input }),
        };
        Ok(output)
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
}

fn main() {
    if let Err(error) = lite_server_worker::run(Echo) {
        eprintln!("[ERROR] echo worker failed: {error}");
        std::process::exit(1);
    }
}
