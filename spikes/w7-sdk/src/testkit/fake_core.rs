//! In-process fake core: worker-protocol boundary without ZMQ or ports.

use std::sync::Arc;

use tokio::sync::mpsc;

use crate::backend::Backend;
use crate::capability::CapabilitySet;
use crate::context::RequestContext;
use crate::metrics::MetricsHandle;
use crate::error::BackendError;
use crate::routes::RouteSpec;
use crate::runtime::handle;
use crate::wire::{InboundRequest, WorkerResponse};

/// The subset of the v2 handshake the spike validates.
#[derive(Clone, Debug, PartialEq)]
pub struct Handshake {
    pub protocol_version: u16,
    pub capabilities: CapabilitySet,
    pub metrics: Vec<(String, crate::metrics::MetricKind)>,
    pub routes: Vec<RouteSpec>,
}

impl Handshake {
    /// The worker advertises exactly what the backend declares.
    pub fn v2<B: Backend>(backend: &B, metrics: &MetricsHandle) -> Self {
        Self {
            protocol_version: 2,
            capabilities: B::CAPABILITIES,
            metrics: metrics.specs(),
            routes: backend.routes(),
        }
    }
}

/// Handle to a spawned worker loop; dropping it stops the loop.
pub struct FakeCore {
    to_worker: mpsc::Sender<(InboundRequest, RequestContext)>,
    from_worker: mpsc::Receiver<Result<WorkerResponse, BackendError>>,
}

impl FakeCore {
    /// Boots a worker task that owns the backend and serves requests in order.
    pub fn start<B: Backend>(backend: B) -> Self {
        let (to_worker, mut requests) = mpsc::channel(16);
        let (responses, from_worker) = mpsc::channel(16);
        let backend = Arc::new(backend);

        tokio::spawn(async move {
            while let Some((request, ctx)) = requests.recv().await {
                let reply = handle(backend.as_ref(), request, &ctx).await;
                if responses.send(reply).await.is_err() {
                    break;
                }
            }
        });

        Self {
            to_worker,
            from_worker,
        }
    }

    pub async fn infer(&mut self, request: InboundRequest) -> Result<WorkerResponse, BackendError> {
        let ctx = RequestContext::new(request.meta.clone());
        self.to_worker
            .send((request, ctx))
            .await
            .map_err(|_| BackendError::unavailable("fake core worker stopped"))?;
        self.from_worker
            .recv()
            .await
            .ok_or_else(|| BackendError::unavailable("fake core worker stopped"))?
    }
}
