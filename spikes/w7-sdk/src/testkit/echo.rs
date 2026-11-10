//! Reference echo backend.
//!
//! Implements the core unary pipeline over JSON only; every optional surface
//! falls back to the trait's `unsupported` defaults.

use crate::backend::Backend;
use crate::capability::CapabilitySet;
use crate::context::RequestContext;
use crate::error::BackendError;
use crate::wire::{InboundPayload, InboundRequest, WorkerResponse};

/// Unary capability only.
#[derive(Clone, Copy, Debug, Default)]
pub struct EchoBackend;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EchoInput(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EchoOutput(pub i64);

impl Backend for EchoBackend {
    type Input = EchoInput;
    type Output = EchoOutput;
    type BatchedInput = ();
    type BatchedOutput = ();

    const CAPABILITIES: CapabilitySet = CapabilitySet::UNARY;

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => value
                .get("input")
                .and_then(serde_json::Value::as_i64)
                .map(EchoInput)
                .ok_or_else(|| BackendError::invalid_request("missing integer field `input`")),
            _ => Err(BackendError::invalid_request(
                "echo backend only accepts JSON payloads",
            )),
        }
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        Ok(EchoOutput(input.0 * 2))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&serde_json::json!({ "output": output.0 }))
            .map_err(|err| BackendError::internal(err.to_string()))
    }
}
