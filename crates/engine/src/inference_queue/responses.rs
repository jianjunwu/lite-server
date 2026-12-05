use super::QueueItem;
use crate::metrics::prometheus;
use liteserver_proto::liteserver as pb;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Map one item of a worker BatchResponse to the pb::Response delivered to
/// its caller.  `resp_item` of None means the worker omitted this uid.
/// Per-item status / status_code / media_type / headers propagate so each
/// caller of an aggregated batch sees its own response metadata.
pub(super) fn batch_item_to_single_response(
    uid: String,
    resp_item: Option<&pb::BatchItemResponse>,
    metrics: Option<pb::Metrics>,
) -> pb::Response {
    match resp_item {
        Some(item) => pb::Response {
            uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                data: item.data.clone(),
                headers: item.headers.clone(),
                status: item.status.clone(),
                status_code: item.status_code,
                media_type: item.media_type.clone(),
            })),
            metrics,
        },
        None => pb::Response {
            uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                status: Some(pb::Status {
                    code: "Error".to_string(),
                    message: "missing in batch response".to_string(),
                }),
                ..Default::default()
            })),
            metrics: None,
        },
    }
}

/// Failure of one dispatch attempt against a specific worker. The failed
/// items are left in the batch so the caller can retry them elsewhere.
pub(super) struct BatchError {
    pub(super) worker_idx: usize,
    pub(super) code: String,
    pub(super) message: String,
    /// The worker's original error response, forwarded verbatim when retries
    /// are exhausted so status_code / headers / metrics survive to the caller.
    /// Present only for Single-response worker errors.
    pub(super) single: Option<(pb::SingleResponse, Option<pb::Metrics>)>,
}

/// Send an error response to every remaining item in `batch` and drain it.
pub(super) fn fail_batch_items(batch: &mut Vec<QueueItem>, err: &BatchError) {
    for queue_item in batch.drain(..) {
        let (single, metrics) = match &err.single {
            Some((s, m)) => (s.clone(), m.clone()),
            None => (
                pb::SingleResponse {
                    data: Default::default(),
                    headers: Default::default(),
                    status: Some(pb::Status {
                        code: err.code.clone(),
                        message: err.message.clone(),
                    }),
                    ..Default::default()
                },
                None,
            ),
        };
        let _ = queue_item.response_tx.send(pb::Response {
            uid: queue_item.uid,
            payload: Some(pb::response::Payload::Single(single)),
            metrics,
        });
    }
}

/// Send a batch to a single worker. Returns Err on transport/worker failure.
/// On success, all items are drained and responses sent to callers.
/// On worker-level failure (timeout, transport error, 5xx/no-status Error,
/// malformed response), the items are LEFT in the batch for the caller to
/// retry; the returned [`BatchError`] carries what to report if retries are
/// exhausted. Errors that retrying cannot fix are NOT retried: a Single Error
/// with a 4xx status_code (request-level) is forwarded verbatim, and a Batch
/// response with per-item errors delivers each item's own response — both
/// drain the batch.
/// Scaling metric: worker saturation = the hot worker's concurrent in-flight
/// batch count (the label allowlist excludes worker_id, so it is exposed as an
/// aggregate gauge). Called after each inflight increment/decrement.
pub(super) fn update_worker_saturation(
    model_name: &str,
    version: &str,
    inflight: &[Arc<AtomicUsize>],
) {
    let max = inflight
        .iter()
        .map(|c| c.load(Ordering::Relaxed))
        .max()
        .unwrap_or(0);
    prometheus::set_worker_saturation(model_name, version, max as f64);
}
