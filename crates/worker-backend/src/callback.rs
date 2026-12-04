//! Typed callback chain.
//!
//! Callbacks are heterogeneous and dynamically dispatched, so this is the one
//! place that uses `#[async_trait]` (boxed futures). The trait is generic over
//! the backend, which keeps data hooks typed instead of `Any` + downcast.

use async_trait::async_trait;

use crate::backend::Backend;
use worker_sdk::context::{RequestContext, SetupContext, WorkerConfig};
use worker_sdk::error::BackendError;
use worker_sdk::wire::{InboundRequest, WorkerResponse};

/// Whether the callback chain continues or short-circuits with a response.
pub enum CallbackFlow {
    Continue,
    Respond(WorkerResponse),
}

/// Why a streaming response closed; passed to `on_stream_close`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamCloseReason {
    Done,
    Cancel,
    Deadline,
    Idle,
    Error,
    WorkerEof,
}

/// A callback in the builder-owned chain.
#[async_trait]
pub trait Callback<B: Backend>: Send + Sync {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        Ok(CallbackFlow::Continue)
    }

    async fn after_decode_request(
        &self,
        _input: &mut B::Input,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        Ok(CallbackFlow::Continue)
    }

    async fn after_predict(
        &self,
        _output: &mut B::Output,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        _response: &mut WorkerResponse,
        _ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        Ok(())
    }

    async fn after_batch(
        &self,
        _ctxs: &mut [RequestContext],
        _batched: &mut B::BatchedInput,
    ) -> Result<(), BackendError> {
        Ok(())
    }

    async fn after_unbatch(
        &self,
        _ctxs: &mut [RequestContext],
        _outputs: &mut [B::Output],
    ) -> Result<(), BackendError> {
        Ok(())
    }

    async fn on_error(&self, _ctx: &RequestContext, _error: &BackendError) {}

    /// Error-response override (Python parity: an `on_error` hook returning
    /// a `Response`). A `Some` replaces unary, route, and stream errors;
    /// batch responses observe but discard replacements, as Python does.
    /// The runtime keeps the last `Some` in registration order. The original
    /// error still reaches `on_error` first, and a failure here is logged
    /// and ignored so it can never mask that error.
    async fn map_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        Ok(None)
    }

    async fn on_stream_close(&self, _ctx: &RequestContext, _reason: StreamCloseReason) {}

    async fn before_setup(&self, _config: &WorkerConfig, _device: &str) {}

    async fn after_setup(&self, _backend: &B, _ctx: &SetupContext<'_>) {}

    async fn before_teardown(&self, _backend: &B) {}

    async fn after_teardown(&self, _backend: &B) {}
}
