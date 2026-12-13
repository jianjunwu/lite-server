//! Send-side reclaim tests for the server-streaming forwarder.
//!
//! A client that stops draining the response stream forces the forwarder's
//! bounded send to time out. That truncation must end the stream with an
//! `Err(Status)` item; a dropped sender would look like a clean EOF.

use super::*;
use crate::app::state::AppState;
use crate::application::ir::{
    CanonicalError, CapabilitySet, CodecRegistry, EnvelopeMeta, InferEnvelope, InferOutput,
    ProtocolErrorResponse, ProtocolFrame, ProtocolHeaders, ProtocolResponse, RouteSpec,
    StreamCodec,
};
use crate::callback::CallbackRunner;
use crate::config::ModelConfig;
use crate::grpc::test_workers::{metric_test_endpoint, spawn_burst_stream_worker};
use crate::grpc::GrpcServiceDeps;
use crate::inference_queue::InferenceQueue;
use crate::rate_limit::RateLimiter;
use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};
use crate::registry::ModelRegistry;
use crate::transport::zmq::WorkerZmqClient;
use crate::worker::WorkerManager;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::StreamExt;

fn stream_request(model: &str) -> Request<pb::StreamInferRequest> {
    Request::new(pb::StreamInferRequest {
        model_name: model.to_string(),
        version: String::new(),
        data: Bytes::from_static(b"{}"),
        headers: HashMap::new(),
        sequence_id: None,
    })
}

/// One ready model backed by a worker that emits a burst of chunks and then
/// stalls. `protocols` overrides the codec registry when set.
async fn make_service(
    model: &str,
    endpoint: String,
    idle: Option<Duration>,
    protocols: Option<Arc<CodecRegistry>>,
) -> (GrpcService, std::thread::JoinHandle<()>) {
    let cb = Arc::new(CallbackRunner::new());
    let registry = Arc::new(ModelRegistry::new());
    let queue = Arc::new(InferenceQueue::new());
    let wm = Arc::new(WorkerManager::new(
        registry.clone(),
        std::path::PathBuf::new(),
        queue.clone(),
        "warn".to_string(),
        cb.clone(),
    ));
    registry
        .register(
            model,
            "1",
            ModelConfig::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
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
    registry.activate_version(model, "1").unwrap();

    let worker = spawn_burst_stream_worker(endpoint.clone(), 200);
    let client = Arc::new(WorkerZmqClient::new(endpoint));
    wm.insert_zmq_clients_for_test(model, "1", vec![client])
        .await;

    let mut app_state = AppState::new(
        registry.clone(),
        wm.clone(),
        queue,
        crate::config::Config::default(),
        std::path::PathBuf::new(),
        cb,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Arc::new(RateLimiter::default()),
    );
    if let Some(protocols) = protocols {
        app_state.protocols = protocols;
    }
    let app_state = Arc::new(app_state);
    let svc = GrpcService::new(GrpcServiceDeps {
        registry,
        worker_manager: wm,
        streaming_metrics: false,
        canary_override: false,
        grpc_streaming: true,
        callback_runner: app_state.callback_runner.clone(),
        shutdown_state: app_state.shutdown_state.clone(),
        server_timeout: Duration::ZERO,
        rate_limiter: app_state.rate_limiter.clone(),
        decoupled_idle_timeout: idle,
        app_state,
        trusted: Arc::new(Vec::new()),
    });
    (svc, worker)
}

async fn open_stream(
    svc: &GrpcService,
    model: &str,
) -> ReceiverStream<Result<pb::StreamChunk, Status>> {
    let mut version = String::new();
    let mut request_id = String::new();
    svc.stream_infer_impl(
        stream_request(model),
        &mut version,
        &mut request_id,
        Instant::now(),
        tracing::Span::current(),
        crate::admission::AdmissionCounter::new(0)
            .try_acquire()
            .expect("cap 0 always admits"),
    )
    .await
    .expect("stream must open")
    .into_inner()
}

async fn drain(
    mut stream: ReceiverStream<Result<pb::StreamChunk, Status>>,
) -> Vec<Result<pb::StreamChunk, Status>> {
    let mut items = Vec::new();
    while let Ok(Some(item)) = tokio::time::timeout(Duration::from_secs(4), stream.next()).await {
        items.push(item);
    }
    items
}

/// The client stops draining the response channel, so the forwarder blocks in
/// its bounded send; the always-on idle fires on the send side. The stream
/// must end with a DeadlineExceeded status, not a clean EOF.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_side_idle_ends_stream_with_deadline_status() {
    let model = "grpc_send_idle";
    let endpoint = metric_test_endpoint(model);
    let (svc, _worker) =
        make_service(model, endpoint, Some(Duration::from_millis(100)), None).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let stream = open_stream(&svc, model).await;
    // Absent reader: fill the bounded outbound channel so the forwarder
    // blocks on its send and the idle bound fires on the send side.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let items = drain(stream).await;
    let ok_chunks = items.iter().filter(|item| item.is_ok()).count();
    assert!(
        ok_chunks >= 8,
        "the worker chunks should have filled the outbound channel before the reclaim: {items:?}"
    );
    let last = items.last().expect("stream should yield items");
    let status = match last {
        Err(status) => status,
        Ok(_) => panic!("send-side idle must end with Err(Status): {items:?}"),
    };
    assert_eq!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "items: {items:?}"
    );
    assert!(
        status.message().contains("stream closed: idle timeout"),
        "items: {items:?}"
    );
}

struct EndChunkStream;

impl StreamCodec for EndChunkStream {
    fn start(&self, _meta: &EnvelopeMeta) -> ProtocolFrame {
        ProtocolFrame::End
    }

    fn chunk(&self, _data: Bytes) -> ProtocolFrame {
        // Deliberately not a Chunk frame: exercises the missing-frame guard.
        ProtocolFrame::End
    }

    fn end(&self) -> ProtocolFrame {
        ProtocolFrame::End
    }

    fn error(&self, _error: CanonicalError) -> ProtocolFrame {
        ProtocolFrame::End
    }
}

static END_CHUNK_STREAM: EndChunkStream = EndChunkStream;

struct EndChunkCodec;

impl ProtocolCodec for EndChunkCodec {
    fn protocol(&self) -> ClientProtocol {
        ClientProtocol::Native
    }

    fn detect(
        &self,
        _path: &str,
        _headers: &ProtocolHeaders,
        _body: &[u8],
    ) -> Option<ClientProtocol> {
        None
    }

    fn routes(&self) -> Vec<RouteSpec> {
        Vec::new()
    }

    fn decode(&self, _body: Bytes, _meta: EnvelopeMeta) -> Result<InferEnvelope, CanonicalError> {
        unreachable!("stream tests never decode")
    }

    fn encode(&self, _output: InferOutput) -> ProtocolResponse {
        unreachable!("stream tests never encode")
    }

    fn encode_error(&self, _error: CanonicalError) -> ProtocolErrorResponse {
        unreachable!("stream tests never encode errors")
    }

    fn stream_frames(&self) -> &dyn StreamCodec {
        &END_CHUNK_STREAM
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet::default()
    }
}

/// A registered codec that fails to produce a chunk frame must end the stream
/// with an internal status rather than a clean EOF.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_stream_frame_ends_with_internal_status() {
    let model = "grpc_missing_frame";
    let endpoint = metric_test_endpoint(model);
    let mut protocols = CodecRegistry::new();
    assert!(protocols.register(Box::new(EndChunkCodec)));
    let (svc, _worker) = make_service(model, endpoint, None, Some(Arc::new(protocols))).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let stream = open_stream(&svc, model).await;
    let items = drain(stream).await;

    let last = items.last().expect("stream should yield items");
    let status = match last {
        Err(status) => status,
        Ok(_) => panic!("a missing frame must end with Err(Status): {items:?}"),
    };
    assert_eq!(status.code(), tonic::Code::Internal, "items: {items:?}");
    assert!(
        status.message().contains("stream frame codec missing"),
        "items: {items:?}"
    );
}
