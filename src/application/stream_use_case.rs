//! Streaming use case seam.
//!
//! The SSE and WS transport adapters resolve the model, authenticate, apply
//! policy, and render frames; this use case owns the worker-stream lifetime:
//! open a direct worker stream through the narrow [`WorkerStreamPort`] and
//! expose the session for the forward loop. It is a strangler seam: a later
//! slice can substitute a scripted port in application tests without booting
//! a worker.

use std::sync::Arc;

use crate::application::stream_port::{OpenedWorkerStream, WorkerStreamOpen, WorkerStreamPort};
use crate::error::AppError;

/// Orchestrates direct worker streams for the streaming transports.
#[derive(Clone)]
pub struct StreamUseCase {
    port: Arc<dyn WorkerStreamPort>,
}

impl StreamUseCase {
    pub fn new(port: Arc<dyn WorkerStreamPort>) -> Self {
        Self { port }
    }

    /// Open one direct worker stream.
    pub async fn open(&self, request: WorkerStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        self.port.open(request).await
    }
}
