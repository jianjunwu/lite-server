//! The worker SDK trait.
//!
//! Async spelling: native `impl Future + Send` return types with `async fn`
//! implementations. This keeps the hot path monomorphized (no boxed future per
//! call) while giving the runtime a `Send` future it can spawn. The `Sync`
//! bound is required so a shared `Arc<B>` can be moved into spawned request
//! tasks (verified by the SDK risk spike).

use std::future::Future;
use std::path::PathBuf;

use bytes::Bytes;
use futures::stream::BoxStream;
use worker_protocol::{CapabilitySet, WorkerMetadata};

use worker_sdk::context::{
    BatchContext, ChangeContext, ChangeOutcome, RequestContext, SetupContext, TeardownContext,
};
use worker_sdk::error::BackendError;
use worker_sdk::route::{RouteContext, RouteDef, RouteRequest, RouteResponse};
use worker_sdk::sender::{BidiStreamHandler, CBSequence, ResponseSender, SequenceId};
use worker_sdk::wire::{InboundRequest, WorkerResponse};

/// Result of a model pipeline stage.
///
/// Python parity: `decode_request` and `predict` may return a `Response`
/// instead of their declared value, which short-circuits the pipeline with
/// that response. `StageOutcome` is the typed form of that signal.
///
/// `From<T>` lets ordinary implementations keep returning `Ok(value)`.
pub enum StageOutcome<T> {
    /// Continue to the next pipeline stage.
    Value(T),
    /// Ship this response as the result; later stages are skipped.
    Early(WorkerResponse),
}

impl<T> From<T> for StageOutcome<T> {
    fn from(value: T) -> Self {
        Self::Value(value)
    }
}

/// The single worker SDK trait.
///
/// Not object-safe by design; the runtime is generic over `B`.
///
/// This trait intentionally stays open: model authors implement it, so it is
/// not sealed like the engine's internal ports. New methods must ship with a
/// default implementation or be gated on a declared capability, so existing
/// backends keep compiling unchanged.
pub trait Backend: Send + Sync + 'static {
    /// `Sync` is required because continuous batching holds `&Input` across
    /// the `prefill` await inside a spawned step-loop task.
    type Input: Send + Sync + 'static;
    type Output: Send + 'static;
    /// `()` when batching is unsupported.
    type BatchedInput: Send + 'static;
    /// `()` when batching is unsupported.
    type BatchedOutput: Send + 'static;

    /// Authoritative capability declaration; validated against config at load
    /// and advertised in the handshake.
    const CAPABILITIES: CapabilitySet;

    /// Model input/output metadata advertised in the handshake.
    fn metadata() -> WorkerMetadata {
        WorkerMetadata::default()
    }

    // Lifecycle

    fn setup(
        &mut self,
        _ctx: &mut SetupContext<'_>,
    ) -> impl Future<Output = Result<(), BackendError>> + Send {
        async { Ok(()) }
    }

    fn teardown(
        &mut self,
        _ctx: &mut TeardownContext<'_>,
    ) -> impl Future<Output = Result<(), BackendError>> + Send {
        async { Ok(()) }
    }

    // Core pipeline

    /// Decode the inbound request. Returning [`StageOutcome::Early`] is a
    /// model-driven short-circuit: the pipeline ships that response and skips
    /// the remaining decode hooks, predict, and encode stages.
    fn decode_request(
        &self,
        request: InboundRequest,
        ctx: &RequestContext,
    ) -> impl Future<Output = Result<StageOutcome<Self::Input>, BackendError>> + Send;

    /// Run inference for one decoded input. Returning [`StageOutcome::Early`]
    /// ships that response and skips `after_predict`, encode, and
    /// `after_encode_response`.
    fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> impl Future<Output = Result<StageOutcome<Self::Output>, BackendError>> + Send;

    fn encode_response(
        &self,
        output: Self::Output,
        ctx: &RequestContext,
    ) -> impl Future<Output = Result<WorkerResponse, BackendError>> + Send;

    // Batching

    fn batch(
        &self,
        _inputs: Vec<Self::Input>,
        _ctx: &BatchContext<'_>,
    ) -> impl Future<Output = Result<Self::BatchedInput, BackendError>> + Send {
        async { Err(BackendError::not_implemented("batch")) }
    }

    fn predict_batch(
        &self,
        _input: Self::BatchedInput,
        _ctx: &BatchContext<'_>,
    ) -> impl Future<Output = Result<Self::BatchedOutput, BackendError>> + Send {
        async { Err(BackendError::not_implemented("predict_batch")) }
    }

    fn unbatch(
        &self,
        _output: Self::BatchedOutput,
        _ctx: &BatchContext<'_>,
    ) -> impl Future<Output = Result<Vec<Self::Output>, BackendError>> + Send {
        async { Err(BackendError::not_implemented("unbatch")) }
    }

    // Regular streaming; the runtime encodes each yielded output.

    fn stream_predict<'a>(
        &'a self,
        _input: Self::Input,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<Self::Output, BackendError>> {
        Box::pin(futures::stream::once(async {
            Err::<Self::Output, BackendError>(BackendError::not_implemented("stream_predict"))
        }))
    }

    // Decoupled 1:N streaming; the model keeps the sender.

    fn predict_decoupled(
        &self,
        _input: Self::Input,
        _ctx: &RequestContext,
        _sender: ResponseSender<Self::Output>,
    ) -> impl Future<Output = Result<(), BackendError>> + Send {
        async { Err(BackendError::not_implemented("predict_decoupled")) }
    }

    // Bidi streaming; one session per connection.

    /// Open one bidi stream. Implementors return the handler that will
    /// receive `on_open`/`on_chunk`/`on_close` callbacks; the default rejects
    /// bidi connections.
    ///
    /// # Errors
    ///
    /// Implementations return an error (typically `not_implemented` or
    /// `bad_request`) when the connection cannot be served; the runtime
    /// renders it as the session's terminal error frame.
    fn bidi_stream(
        &self,
        _ctx: &RequestContext,
    ) -> Result<Box<dyn BidiStreamHandler<Self::Output>>, BackendError> {
        Err(BackendError::not_implemented("bidi_stream"))
    }

    // Continuous batching.

    /// Initialize a sequence. The input is borrowed because the runtime keeps
    /// it for every subsequent `step` call.
    fn prefill(
        &mut self,
        _seq: SequenceId,
        _input: &Self::Input,
        _ctx: &RequestContext,
    ) -> impl Future<Output = Result<(), BackendError>> + Send {
        async { Err(BackendError::not_implemented("prefill")) }
    }

    /// Generate one token per active sequence. Tokens are raw bytes because
    /// continuous batching appends them to the sequence's output list.
    ///
    /// Python parity: `LitAPI.step(active_sequences)` takes no context, and
    /// neither does this method — a batch-level context would silently
    /// attribute one sequence's metadata and state to the whole batch.
    /// Every [`CBSequence`] carries its own `ctx` (plus `meta()` /
    /// `state()` accessors) and its `output` token history, so per-
    /// sequence data is read from the sequence, never from a batch-wide
    /// value.
    fn step(
        &mut self,
        _active_sequences: &mut [CBSequence<Self::Input>],
    ) -> impl Future<Output = Result<Vec<Bytes>, BackendError>> + Send {
        async { Err(BackendError::not_implemented("step")) }
    }

    fn has_finished(
        &self,
        _seq: &SequenceId,
        _token: Option<&Bytes>,
        _generated_sequence: &[Bytes],
        _ctx: &RequestContext,
    ) -> bool {
        true
    }

    /// Encode a completed continuous-batching sequence. The counterpart of
    /// `encode_response` for CB: it receives the whole generated token list,
    /// mirroring Python's `encode_response(output)` on the accumulated list.
    fn encode_sequence(
        &self,
        _tokens: Vec<Bytes>,
        _ctx: &RequestContext,
    ) -> impl Future<Output = Result<WorkerResponse, BackendError>> + Send {
        async { Err(BackendError::not_implemented("encode_sequence")) }
    }

    // Custom routes.

    fn routes(&self) -> Vec<RouteDef> {
        Vec::new()
    }

    fn handle_route(
        &self,
        _request: RouteRequest,
        _ctx: &RouteContext,
    ) -> impl Future<Output = Result<RouteResponse, BackendError>> + Send {
        async { Err(BackendError::not_implemented("route")) }
    }

    // Hot reload.

    fn on_file_changed(
        &mut self,
        _changed_files: &[PathBuf],
        _ctx: &ChangeContext<'_>,
    ) -> impl Future<Output = Result<ChangeOutcome, BackendError>> + Send {
        async { Ok(ChangeOutcome::RestartRequired) }
    }
}
