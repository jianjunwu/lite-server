//! The backend trait under test.
//!
//! Async spelling decision: native `impl Future + Send` return types with
//! `async fn` in implementations. This keeps the hot path monomorphized (no
//! boxed future per call) while giving the runtime a `Send` future it can spawn.
//! The spike verifies both halves: the trait compiles with default methods and
//! an `async fn` implementation satisfies the signature.

use std::future::Future;

use crate::capability::CapabilitySet;
use crate::context::{BatchContext, RequestContext, SetupContext, TeardownContext};
use crate::error::BackendError;
use crate::wire::{InboundRequest, WorkerResponse};

/// The single worker SDK trait.
///
/// Not object-safe by design; the runtime is generic over `B`. The `Sync` bound
/// is required so a shared `Arc<B>` can be moved into spawned request tasks
/// (the spike's spawn probe fails without it).
pub trait Backend: Send + Sync + 'static {
    type Input: Send + 'static;
    type Output: Send + 'static;
    /// `()` when batching is unsupported.
    type BatchedInput: Send + 'static;
    /// `()` when batching is unsupported.
    type BatchedOutput: Send + 'static;

    /// Authoritative capability declaration; validated against config at load.
    const CAPABILITIES: CapabilitySet;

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

    fn decode_request(
        &self,
        request: InboundRequest,
        ctx: &RequestContext,
    ) -> impl Future<Output = Result<Self::Input, BackendError>> + Send;

    fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> impl Future<Output = Result<Self::Output, BackendError>> + Send;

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
        async { Err(BackendError::unsupported("batch")) }
    }

    fn predict_batch(
        &self,
        _input: Self::BatchedInput,
        _ctx: &BatchContext<'_>,
    ) -> impl Future<Output = Result<Self::BatchedOutput, BackendError>> + Send {
        async { Err(BackendError::unsupported("predict_batch")) }
    }

    fn unbatch(
        &self,
        _output: Self::BatchedOutput,
        _ctx: &BatchContext<'_>,
    ) -> impl Future<Output = Result<Vec<Self::Output>, BackendError>> + Send {
        async { Err(BackendError::unsupported("unbatch")) }
    }
}
