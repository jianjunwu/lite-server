//! Outbound adapter for the application [`WorkerStreamPort`].
//!
//! Owns everything the old HTTP streaming handlers used to reach for
//! directly: worker selection (sequence affinity / outlier skip / worker pin),
//! the stream concurrency permit, the in-flight guard, and the ZMQ stream
//! open. The transport adapters now only build the worker metadata and render
//! frames.

use crate::application::stream_port::{
    BidiStreamOpen, OpenedWorkerStream, StreamRecvElapsed, WorkerStreamHandle, WorkerStreamOpen,
    WorkerStreamPort, WorkerStreamSession,
};
use crate::error::AppError;
use crate::inference_queue::InferenceQueue;
use crate::metrics::prometheus;
use crate::registry::ModelRegistry;
use crate::streaming::{self, StreamInflightGuard};
use crate::transport::zmq::WorkerZmqClient;
use crate::worker::{pick_streaming_worker, PickError, WorkerManager};
use ids::StreamId;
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

impl crate::sealed::Sealed for DirectWorkerStreamPort {}

#[async_trait::async_trait]
impl WorkerStreamPort for DirectWorkerStreamPort {
    async fn open(&self, request: WorkerStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        let prepared =
            prepare_stream(&self.deps, &request.model, &request.version, &request.meta).await?;
        let stream_id = streaming::generated_stream_id("stream");
        let open_req = streaming::build_stream_open(
            stream_id.clone(),
            request.payload,
            Some(request.meta),
            request.decoupled,
        );
        finish_open(
            &self.deps,
            prepared,
            open_req,
            stream_id,
            request.model,
            request.version,
        )
        .await
    }

    async fn open_bidi(&self, request: BidiStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        let prepared =
            prepare_stream(&self.deps, &request.model, &request.version, &request.meta).await?;
        let open_req = streaming::build_bidi_open(
            request.stream_id.clone(),
            request.payload,
            Some(request.meta),
        );
        finish_open(
            &self.deps,
            prepared,
            open_req,
            request.stream_id,
            request.model,
            request.version,
        )
        .await
    }
}

/// Selection and admission outcome shared by the unary-stream and bidi open
/// paths: the picked worker's client, the in-flight guard, and the worker
/// index (already recorded on the per-worker dispatch counter).
struct PreparedStream {
    client: Arc<WorkerZmqClient>,
    inflight_guard: Option<StreamInflightGuard>,
    worker_id: usize,
}

/// Pick the worker and take the stream permits. Identical for every direct
/// stream flavor — only the open frame built afterwards differs.
async fn prepare_stream(
    deps: &StreamDeps,
    model_name: &str,
    resolved_version: &str,
    meta: &pb::RequestMeta,
) -> Result<PreparedStream, AppError> {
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
        .outlier_state(model_name, resolved_version)
        .await;
    let seq_registry = deps.inference_queue.sequence_registry();
    let worker_id = pick_streaming_worker(
        meta,
        num_workers,
        outlier.as_deref(),
        seq_registry,
        model_name,
        resolved_version,
    )
    .map_err(|e| match e {
        PickError::InvalidPin { detail: msg } => AppError::Validation(msg),
        PickError::NoLiveWorkers { detail: msg } => AppError::ModelNotReady(msg),
        PickError::WorkerRecycling { detail: msg } => AppError::WorkerRecycling(msg),
    })?;

    // Stream concurrency cap — rejected pre-open (429 / ResourceExhausted).
    let permit = deps
        .inference_queue
        .try_acquire_stream_permit(model_name, resolved_version)?;
    // Count the in-flight stream on its slot from open until the
    // session drops the guard — the recycle drain waits on this.
    let inflight_guard =
        outlier.map(|o| StreamInflightGuard::new(o, worker_id).with_permit(permit));

    if worker_id >= clients.len() {
        return Err(AppError::WorkerCrashed("invalid worker index".to_string()));
    }

    // Per-worker dispatch count (recorded after a successful pick).
    prometheus::record_worker_inference(model_name, resolved_version, worker_id, 1);

    Ok(PreparedStream {
        client: Arc::clone(&clients[worker_id]),
        inflight_guard,
        worker_id,
    })
}

/// Send the open frame and wrap the live stream in its session/handle pair.
async fn finish_open(
    deps: &StreamDeps,
    prepared: PreparedStream,
    open_req: pb::Request,
    stream_id: StreamId,
    model: String,
    version: String,
) -> Result<OpenedWorkerStream, AppError> {
    let chunk_rx = prepared
        .client
        .send_stream(open_req, stream_id.clone())
        .await?;
    // Count the stream toward the slot's max_requests budget.
    deps.inference_queue
        .record_stream_served(&model, &version, prepared.worker_id);

    let handle = Arc::new(DirectStreamHandle {
        stream_id: stream_id.clone(),
        client: Arc::clone(&prepared.client),
        model,
        version,
        worker_manager: Arc::clone(&deps.worker_manager),
    });
    let session = DirectStreamSession {
        stream_id,
        chunk_rx,
        _inflight_guard: prepared.inflight_guard,
        handle,
    };
    Ok(OpenedWorkerStream {
        session: Box::new(session),
        worker_id: prepared.worker_id as u32,
    })
}

struct DirectStreamSession {
    stream_id: StreamId,
    chunk_rx: mpsc::Receiver<pb::StreamResponse>,
    /// Released when the session drops (end of the forward task).
    _inflight_guard: Option<StreamInflightGuard>,
    handle: Arc<DirectStreamHandle>,
}

impl crate::sealed::Sealed for DirectStreamSession {}

#[async_trait::async_trait]
impl WorkerStreamSession for DirectStreamSession {
    fn stream_id(&self) -> &StreamId {
        &self.stream_id
    }

    async fn recv(
        &mut self,
        deadline: Option<Instant>,
        idle: Option<Duration>,
        first_chunk_deadline: Option<Instant>,
    ) -> Result<Option<pb::StreamResponse>, StreamRecvElapsed> {
        streaming::recv_chunk(&mut self.chunk_rx, deadline, idle, first_chunk_deadline)
            .await
            .map_err(|elapsed| match elapsed {
                streaming::RecvElapsed::Deadline => StreamRecvElapsed::Deadline,
                streaming::RecvElapsed::Idle => StreamRecvElapsed::Idle,
                streaming::RecvElapsed::FirstChunk => StreamRecvElapsed::FirstChunk,
            })
    }

    fn handle(&self) -> Arc<dyn WorkerStreamHandle> {
        self.handle.clone()
    }
}

struct DirectStreamHandle {
    stream_id: StreamId,
    client: Arc<WorkerZmqClient>,
    model: String,
    version: String,
    worker_manager: Arc<WorkerManager>,
}

impl crate::sealed::Sealed for DirectStreamHandle {}

#[async_trait::async_trait]
impl WorkerStreamHandle for DirectStreamHandle {
    fn stream_id(&self) -> &StreamId {
        &self.stream_id
    }

    async fn send_chunk(&self, data: bytes::Bytes) -> Result<(), AppError> {
        let chunk_req = streaming::build_stream_chunk(self.stream_id.clone(), data);
        self.client.send_raw(chunk_req).await
    }

    async fn close(&self) -> Result<(), AppError> {
        let close_req = streaming::build_stream_close(self.stream_id.clone());
        self.client.send_raw(close_req).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::ModelConfig;
    use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};
    use bytes::Bytes;
    use prost::Message;
    use std::path::PathBuf;

    fn ipc_endpoint(tag: &str) -> String {
        #[cfg(unix)]
        {
            format!(
                "ipc://{}",
                std::env::temp_dir()
                    .join(format!("stream-port-{}-{}.sock", tag, std::process::id()))
                    .display()
            )
        }
        #[cfg(not(unix))]
        {
            format!("tcp://127.0.0.1:{}", 38000 + std::process::id() % 1000)
        }
    }

    async fn port_with_ready_model(model: &str, endpoint: String) -> DirectWorkerStreamPort {
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            PathBuf::new(),
            queue.clone(),
            "warn".to_string(),
            callback_runner,
        ));
        registry
            .register(
                model,
                "1",
                ModelConfig::default(),
                ModelType::LitAPI,
                PathBuf::new(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        registry
            .set_workers(
                model,
                "1",
                vec![WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: String::new(),
                    pid: None,
                    status: WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        // Test hook: populate the client map without spawning workers.
        worker_manager
            .insert_zmq_clients_for_test(model, "1", vec![client])
            .await;
        DirectWorkerStreamPort::new(StreamDeps {
            registry,
            worker_manager,
            inference_queue: queue,
        })
    }

    /// PAIR worker that captures the first StreamRequest::Open it receives.
    fn spawn_open_capture_worker(endpoint: String) -> std::sync::mpsc::Receiver<pb::StreamRequest> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(8000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let Ok(req) = pb::Request::decode(bytes.as_slice()) else {
                    continue;
                };
                if let Some(pb::request::Payload::Stream(st)) = req.payload {
                    if matches!(st.action, Some(pb::stream_request::Action::Open(_))) {
                        let _ = tx.send(st);
                        return;
                    }
                }
            }
        });
        rx
    }

    fn test_meta() -> pb::RequestMeta {
        pb::RequestMeta {
            route: "/predict".to_string(),
            request_id: "rid".to_string(),
            client_ip: "127.0.0.1".to_string(),
            payload: Bytes::from_static(b"{}"),
            ..Default::default()
        }
    }

    /// The bidi open must carry the caller-owned stream id and the
    /// `StreamOpen.bidi` flag that routes the worker to its bidi backend;
    /// the unary-stream open keeps a generated id and no flag.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_bidi_marks_the_open_frame_and_keeps_the_caller_stream_id() {
        let model = "port_bidi";
        let endpoint = ipc_endpoint(model);
        let seen = spawn_open_capture_worker(endpoint.clone());
        let port = port_with_ready_model(model, endpoint).await;

        let opened = port
            .open_bidi(BidiStreamOpen {
                model: model.to_string(),
                version: "1".to_string(),
                payload: Bytes::from_static(b"{}"),
                meta: test_meta(),
                stream_id: StreamId::try_new("http-bidi-test-id").unwrap(),
            })
            .await
            .expect("bidi open");

        assert_eq!(opened.session.stream_id().as_str(), "http-bidi-test-id");
        assert_eq!(opened.worker_id, 0);
        let st = seen
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("worker must receive the open frame");
        assert_eq!(st.stream_id, "http-bidi-test-id");
        let Some(pb::stream_request::Action::Open(open)) = st.action else {
            panic!("expected StreamOpen, got {st:?}");
        };
        assert_eq!(open.bidi, Some(true), "bidi open must set the bidi flag");
        assert_eq!(open.decoupled, None);
        assert_eq!(open.data.as_ref(), b"{}");
    }

    /// A closed worker client must surface on the input side: silently
    /// returning `()` let a chunk (or the half-close) vanish while the
    /// request still looked successful.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_chunk_and_close_report_a_closed_worker_client() {
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry,
            PathBuf::new(),
            queue,
            "warn".to_string(),
            Arc::new(CallbackRunner::new()),
        ));
        let client = Arc::new(WorkerZmqClient::new(ipc_endpoint("closed-client")));
        // Stop the actor: every later enqueue observes a closed command
        // channel, exactly like a worker whose transport has gone away.
        client.shutdown().await;

        let handle = DirectStreamHandle {
            stream_id: StreamId::try_new("closed-handle").unwrap(),
            client,
            model: "closed".to_string(),
            version: "1".to_string(),
            worker_manager,
        };

        assert!(
            handle.send_chunk(Bytes::from_static(b"x")).await.is_err(),
            "a rejected chunk send must not be swallowed"
        );
        assert!(
            handle.close().await.is_err(),
            "a rejected half-close must not be swallowed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_generates_a_stream_id_and_leaves_the_bidi_flag_unset() {
        let model = "port_stream";
        let endpoint = ipc_endpoint(model);
        let seen = spawn_open_capture_worker(endpoint.clone());
        let port = port_with_ready_model(model, endpoint).await;

        let opened = port
            .open(WorkerStreamOpen {
                model: model.to_string(),
                version: "1".to_string(),
                payload: Bytes::from_static(b"{}"),
                meta: test_meta(),
                decoupled: false,
            })
            .await
            .expect("stream open");

        assert!(opened.session.stream_id().as_str().starts_with("stream-"));
        let st = seen
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("worker must receive the open frame");
        assert_eq!(st.stream_id, opened.session.stream_id().as_str());
        let Some(pb::stream_request::Action::Open(open)) = st.action else {
            panic!("expected StreamOpen, got {st:?}");
        };
        assert_eq!(open.bidi, None);
        assert_eq!(open.decoupled, None);
    }
}
