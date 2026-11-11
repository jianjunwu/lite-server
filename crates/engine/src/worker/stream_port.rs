//! Outbound adapter for the application [`WorkerStreamPort`].
//!
//! Owns everything the old HTTP streaming handlers used to reach for
//! directly: worker selection (sequence affinity / outlier skip / worker pin),
//! the stream concurrency permit, the in-flight guard, and the ZMQ stream
//! open. The transport adapters now only build the worker metadata and render
//! frames.

use crate::application::stream_port::{
    OpenedWorkerStream, StreamRecvElapsed, WorkerStreamHandle, WorkerStreamOpen, WorkerStreamPort,
    WorkerStreamSession,
};
use crate::error::AppError;
use crate::inference_queue::InferenceQueue;
use crate::metrics::prometheus;
use crate::registry::ModelRegistry;
use crate::streaming::{self, StreamInflightGuard};
use crate::transport::zmq::WorkerZmqClient;
use crate::worker::{pick_streaming_worker, PickError, WorkerManager};
use liteserver_proto::liteserver as pb;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Worker-side dependencies of the direct stream path.
#[derive(Clone)]
pub struct StreamDeps {
    pub registry: Arc<ModelRegistry>,
    pub worker_manager: Arc<WorkerManager>,
    pub inference_queue: Arc<InferenceQueue>,
}

/// The direct (non-ensemble) worker-stream adapter.
pub struct DirectWorkerStreamPort {
    deps: StreamDeps,
}

impl DirectWorkerStreamPort {
    pub fn new(deps: StreamDeps) -> Self {
        Self { deps }
    }
}

#[async_trait::async_trait]
impl WorkerStreamPort for DirectWorkerStreamPort {
    async fn open(&self, request: WorkerStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        // The handle keeps the model/version labels for the broadcast-cancel
        // fallback after the open request has been consumed.
        let model = request.model.clone();
        let version = request.version.clone();
        let (stream_id, client, chunk_rx, inflight_guard, worker_id) =
            open_stream(&self.deps, request).await?;
        let handle = Arc::new(DirectStreamHandle {
            stream_id: stream_id.clone(),
            client: Arc::clone(&client),
            model,
            version,
            worker_manager: Arc::clone(&self.deps.worker_manager),
        });
        let session = DirectStreamSession {
            stream_id,
            chunk_rx,
            _inflight_guard: inflight_guard,
            handle,
        };
        Ok(OpenedWorkerStream {
            session: Box::new(session),
            worker_id: worker_id as u32,
        })
    }
}

async fn open_stream(
    deps: &StreamDeps,
    request: WorkerStreamOpen,
) -> Result<
    (
        String,
        Arc<WorkerZmqClient>,
        mpsc::Receiver<pb::StreamResponse>,
        Option<StreamInflightGuard>,
        usize,
    ),
    AppError,
> {
    let model_name = request.model.as_str();
    let resolved_version = request.version.as_str();
    let mv = deps
        .registry
        .get(model_name, Some(resolved_version))
        .ok_or_else(|| {
            AppError::ModelNotFound(format!("{} version {}", model_name, resolved_version))
        })?;

    let num_workers = mv.workers.len();
    if num_workers == 0 {
        return Err(AppError::WorkerCrashed(format!(
            "{} has no workers",
            model_name
        )));
    }

    let clients = deps
        .worker_manager
        .get_zmq_clients(model_name, resolved_version)
        .await
        .ok_or_else(|| {
            AppError::WorkerCrashed(format!(
                "{} {} has no ZMQ clients",
                model_name, resolved_version
            ))
        })?;

    // Skip ejected workers for streaming requests; a sequence_id already
    // mapped to a live worker is sticky.
    let outlier = deps
        .worker_manager
        .get_outlier_state(model_name, resolved_version)
        .await;
    let seq_registry = deps.inference_queue.sequence_registry();
    let worker_id = pick_streaming_worker(
        &request.meta,
        num_workers,
        outlier.as_deref(),
        seq_registry,
        model_name,
        resolved_version,
    )
    .map_err(|e| match e {
        PickError::InvalidPin(msg) => AppError::Validation(msg),
        PickError::NoLiveWorkers(msg) => AppError::ModelNotReady(msg),
        PickError::WorkerRecycling(msg) => AppError::WorkerRecycling(msg),
    })?;

    // G4: stream concurrency cap — rejected pre-open (429 / ResourceExhausted).
    let permit = deps
        .inference_queue
        .try_acquire_stream_permit(model_name, resolved_version)?;
    // G1/G3: count the in-flight stream on its slot from open until the
    // session drops the guard — the recycle drain waits on this.
    let inflight_guard =
        outlier.map(|o| StreamInflightGuard::new(o, worker_id).with_permit(permit));

    if worker_id >= clients.len() {
        return Err(AppError::WorkerCrashed("invalid worker index".to_string()));
    }

    // S8: per-worker dispatch count (recorded after a successful pick).
    prometheus::record_worker_inference(model_name, resolved_version, worker_id, 1);

    let client = Arc::clone(&clients[worker_id]);
    let stream_id = format!("stream-{}", uuid::Uuid::new_v4());
    let open_req = streaming::build_stream_open(
        stream_id.clone(),
        request.payload,
        Some(request.meta),
        request.decoupled,
    );
    let chunk_rx = client.send_stream(open_req, stream_id.clone()).await?;
    // G3: count the stream toward the slot's max_requests budget.
    deps.inference_queue
        .record_stream_served(model_name, resolved_version, worker_id);

    Ok((stream_id, client, chunk_rx, inflight_guard, worker_id))
}

struct DirectStreamSession {
    stream_id: String,
    chunk_rx: mpsc::Receiver<pb::StreamResponse>,
    /// Released when the session drops (end of the forward task).
    _inflight_guard: Option<StreamInflightGuard>,
    handle: Arc<DirectStreamHandle>,
}

#[async_trait::async_trait]
impl WorkerStreamSession for DirectStreamSession {
    fn stream_id(&self) -> &str {
        &self.stream_id
    }

    async fn recv(
        &mut self,
        deadline: Option<Instant>,
        idle: Option<Duration>,
    ) -> Result<Option<pb::StreamResponse>, StreamRecvElapsed> {
        streaming::recv_chunk(&mut self.chunk_rx, deadline, idle)
            .await
            .map_err(|elapsed| match elapsed {
                streaming::RecvElapsed::Deadline => StreamRecvElapsed::Deadline,
                streaming::RecvElapsed::Idle => StreamRecvElapsed::Idle,
            })
    }

    fn handle(&self) -> Arc<dyn WorkerStreamHandle> {
        self.handle.clone()
    }
}

struct DirectStreamHandle {
    stream_id: String,
    client: Arc<WorkerZmqClient>,
    model: String,
    version: String,
    worker_manager: Arc<WorkerManager>,
}

#[async_trait::async_trait]
impl WorkerStreamHandle for DirectStreamHandle {
    fn stream_id(&self) -> &str {
        &self.stream_id
    }

    async fn send_chunk(&self, data: bytes::Bytes) {
        let chunk_req = streaming::build_stream_chunk(self.stream_id.clone(), data);
        let _ = self.client.send_raw(chunk_req).await;
    }

    async fn close(&self) {
        let close_req = streaming::build_stream_close(self.stream_id.clone());
        let _ = self.client.send_raw(close_req).await;
    }

    async fn cancel(&self) {
        // Fire-and-forget: a stream Cancel carries no unary reply, so
        // `send_raw` avoids the 300s pending-response wait.
        let cancel_req = streaming::build_stream_cancel(self.stream_id.clone());
        let _ = self.client.send_raw(cancel_req).await;
    }

    async fn cancel_all(&self) {
        let cancel_req = streaming::build_stream_cancel(self.stream_id.clone());
        if let Some(clients) = self
            .worker_manager
            .get_zmq_clients(&self.model, &self.version)
            .await
        {
            for client in &clients {
                let _ = client.send_raw(cancel_req.clone()).await;
            }
        }
    }
}
