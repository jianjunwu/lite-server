//! Typed callback chain.
//!
//! Callbacks are heterogeneous and dynamically dispatched, so this is the one
//! place that uses `#[async_trait]` (boxed futures). The trait is generic over
//! the backend, which keeps data hooks typed instead of `Any` + downcast.

use async_trait::async_trait;

use crate::backend::Backend;
use worker_sdk::context::{ModelConfig, RequestContext, SetupContext};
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

impl StreamCloseReason {
    /// The Python close-reason string. Python collapses the server-side
    /// reasons into three values, so `Deadline`, `Idle`, `Error`, and
    /// `WorkerEof` all project to `"error"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Cancel => "cancel",
            Self::Error | Self::Deadline | Self::Idle | Self::WorkerEof => "error",
        }
    }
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

    /// Terminal response hook. Runs after `encode_response` and after the
    /// runtime has encoded the response but before `ctx.response_headers`
    /// are merged in, so a hook may mutate the response and the context
    /// (Python parity: `Pipeline.finalize` merges ctx headers last, with
    /// explicit response headers winning).
    async fn after_encode_response(
        &self,
        _response: &mut WorkerResponse,
        _ctx: &mut RequestContext,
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

    /// Observe a failure and optionally replace the response (Python parity:
    /// `on_error(ctx, exc) -> Response | None`).
    ///
    /// Every hook sees the original error, in registration order. A
    /// `Some(response)` replaces unary, route, and stream errors, and the
    /// last `Some` wins; batch responses observe but discard replacements,
    /// as Python does. A returned `Err` is logged and ignored, so a failing
    /// hook can never mask the original error.
    async fn on_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        Ok(None)
    }

    async fn on_stream_close(&self, _ctx: &RequestContext, _reason: StreamCloseReason) {}

    async fn before_setup(&self, _config: &ModelConfig, _device: &str) {}

    async fn after_setup(&self, _backend: &B, _ctx: &SetupContext<'_>) {}

    async fn before_teardown(&self, _backend: &B) {}

    async fn after_teardown(&self, _backend: &B) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_reasons_project_the_python_vocabulary() {
        assert_eq!(StreamCloseReason::Done.as_str(), "done");
        assert_eq!(StreamCloseReason::Cancel.as_str(), "cancel");
        assert_eq!(StreamCloseReason::Error.as_str(), "error");
        assert_eq!(StreamCloseReason::Deadline.as_str(), "error");
        assert_eq!(StreamCloseReason::Idle.as_str(), "error");
        assert_eq!(StreamCloseReason::WorkerEof.as_str(), "error");
    }
}
