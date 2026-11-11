//! Worker stream open for the HTTP/2 bidi handler.

use std::sync::Arc;

use tokio::sync::mpsc;

use crate::error::AppError;
use crate::http::state::AppState;
use crate::metrics::prometheus;
use crate::proto::liteserver as pb;
use crate::streaming;
use crate::transport::zmq::WorkerZmqClient;

/// Open a worker stream for bidi.
pub(super) async fn open_worker_stream_bidi(
    state: &Arc<AppState>,
    model_name: &str,
    resolved_version: &str,
    meta: pb::RequestMeta,
    stream_id: &str,
) -> Result<
    (
        Arc<WorkerZmqClient>,
        mpsc::Receiver<pb::StreamResponse>,
        Option<crate::streaming::StreamInflightGuard>,
        usize,
    ),
    AppError,
> {
    let mv = state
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

    let clients = state
        .worker_manager
        .get_zmq_clients(model_name, resolved_version)
        .await
        .ok_or_else(|| {
            AppError::WorkerCrashed(format!(
                "{} {} has no ZMQ clients",
                model_name, resolved_version
            ))
        })?;

    let outlier = state
        .worker_manager
        .get_outlier_state(model_name, resolved_version)
        .await;
    let seq_registry = state.inference_queue.sequence_registry();
    let worker_id = crate::worker::pick_streaming_worker(
        &meta,
        num_workers,
        outlier.as_deref(),
        seq_registry,
        model_name,
        resolved_version,
    )
    .map_err(|e| match e {
        crate::worker::PickError::InvalidPin(msg) => AppError::Validation(msg),
        crate::worker::PickError::NoLiveWorkers(msg) => AppError::ModelNotReady(msg),
        crate::worker::PickError::WorkerRecycling(msg) => AppError::WorkerRecycling(msg),
    })?;

    // Stream concurrency cap — rejected pre-open (429 / ResourceExhausted).
    let permit = state
        .inference_queue
        .try_acquire_stream_permit(model_name, resolved_version)?;
    // Count the in-flight stream on its slot; the caller moves the
    // guard into the chunk-consuming task (see the guard's doc).
    let inflight_guard = outlier
        .map(|o| crate::streaming::StreamInflightGuard::new(o, worker_id).with_permit(permit));

    if worker_id >= clients.len() {
        return Err(AppError::WorkerCrashed("invalid worker index".to_string()));
    }

    // Per-worker dispatch count, recorded right after a successful pick
    // (same position as gRPC/SSE).
    prometheus::record_worker_inference(model_name, resolved_version, worker_id, 1);

    let client = &clients[worker_id];
    let open_req =
        streaming::build_bidi_open(stream_id.to_string(), meta.payload.clone(), Some(meta));

    let chunk_rx = client.send_stream(open_req, stream_id.to_string()).await?;
    // Count the stream toward the slot's max_requests budget.
    state
        .inference_queue
        .record_stream_served(model_name, resolved_version, worker_id);
    Ok((Arc::clone(client), chunk_rx, inflight_guard, worker_id))
}
