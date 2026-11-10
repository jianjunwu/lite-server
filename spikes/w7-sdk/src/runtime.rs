//! Minimal dispatch seam used by the spike.
//!
//! The production runtime owns the ZMQ loop and the worker-protocol frames.
//! This module only proves the trait's futures are `Send` and can be spawned
//! from shared state.

use std::sync::Arc;

use crate::backend::Backend;
use crate::context::RequestContext;
use crate::error::BackendError;
use crate::wire::{InboundRequest, WorkerResponse};

/// Drives one request through the backend pipeline.
pub async fn handle<B: Backend>(
    backend: &B,
    request: InboundRequest,
    ctx: &RequestContext,
) -> Result<WorkerResponse, BackendError> {
    let input = backend.decode_request(request, ctx).await?;
    let output = backend.predict(input, ctx).await?;
    backend.encode_response(output, ctx).await
}

/// Compile-time probe: the runtime can move `Arc<B>` into a spawned task and
/// hold `&B` / `&RequestContext` across the backend awaits.
///
/// This is the check that forced `Backend: Sync`: with only `Send`, the spawned
/// future is not `Send` because `Arc<B>` and `&RequestContext` are shared.
pub fn spawn_handle<B: Backend>(
    backend: Arc<B>,
    request: InboundRequest,
    ctx: RequestContext,
) -> tokio::task::JoinHandle<Result<WorkerResponse, BackendError>> {
    tokio::spawn(async move { handle(backend.as_ref(), request, &ctx).await })
}
