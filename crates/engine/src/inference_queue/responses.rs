use super::QueueItem;
use crate::metrics::prometheus;
use liteserver_proto::liteserver as pb;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Map one item of a worker BatchResponse to the pb::Response delivered to
/// its caller.  `resp_item` of None means the worker omitted this uid.
/// Per-item status / status_code / media_type / headers propagate so each
/// caller of an aggregated batch sees its own response metadata.
///
/// Never attach metrics here: the response-level metrics on a BatchResponse
/// are a batch-level aggregate, and every waiter records whatever rides its
/// own response — fanning the aggregate out once per item would report every
/// counter N times. The aggregate is recorded exactly once by
/// [`deliver_batch_responses`] instead.
pub(super) fn batch_item_to_single_response(
    uid: String,
    resp_item: Option<&pb::BatchItemResponse>,
) -> pb::Response {
    match resp_item {
        Some(item) => pb::Response {
            uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                error_origin: item.error_origin.clone(),
                data: item.data.clone(),
                headers: item.headers.clone(),
                status: item.status.clone(),
                status_code: item.status_code,
                media_type: item.media_type.clone(),
            })),
            metrics: None,
        },
        None => pb::Response {
            uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                // An omitted item is an infrastructure failure: the worker
                // broke its own batch contract, so it keeps scoring the worker.
                error_origin: Some("worker".to_string()),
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

/// Deliver a worker BatchResponse to its waiters and attribute the
/// batch-level aggregate metrics exactly once.
///
/// The worker reports `metrics` once per batch, so the recording point must
/// be per batch, not per item: recording at the waiter overcounts every
/// aggregate counter by the batch size, and attaching the aggregate to only
/// the first item's response loses the metrics when that waiter is already
/// gone. Recording at dispatch counts the work that was actually done,
/// independent of waiter liveness.
///
/// `record_metrics` receives the aggregate; production passes the Prometheus
/// recorder, tests pass a counting fake. Returns `true` when every item was
/// present and Ok.
pub(super) fn deliver_batch_responses(
    batch: &mut Vec<QueueItem>,
    batch_resp: pb::BatchResponse,
    metrics: Option<pb::Metrics>,
    record_metrics: &dyn Fn(Option<&pb::Metrics>),
) -> bool {
    record_metrics(metrics.as_ref());
    let resp_map: std::collections::HashMap<String, pb::BatchItemResponse> = batch_resp
        .items
        .into_iter()
        .map(|item| (item.uid.clone(), item))
        .collect();

    let mut all_ok = true;
    for mut queue_item in batch.drain(..) {
        let resp_item = resp_map.get(&queue_item.uid);
        let item_failed = resp_item.is_none()
            || crate::worker::protocol::status_is_error(
                resp_item.and_then(|item| item.status.as_ref()),
            );
        if item_failed {
            all_ok = false;
        } else if let Some(reservation) = queue_item.sequence_reservation.take() {
            // The worker answered this item ok, so the boundary transition it
            // was admitted for is proven to have landed. A failed or missing
            // item keeps the reservation on the item, whose drop rolls the
            // transition back.
            reservation.success();
        }
        let single_resp = batch_item_to_single_response(queue_item.uid, resp_item);
        let _ = queue_item.response_tx.send(single_resp);
    }
    all_ok
}

/// Failure of one dispatch attempt. The failed items are left in the batch so
/// the caller can retry them elsewhere. `worker_idx` is `Some` only when a
/// real worker was tried and failed (the retry exclusion set names it);
/// synthetic routing errors (no routable worker, empty pool, all dead) name
/// no worker and must not poison the exclusion set.
#[derive(Debug)]
pub(super) struct BatchError {
    pub(super) worker_idx: Option<usize>,
    pub(super) code: String,
    pub(super) message: String,
    /// Whether retrying this identical request elsewhere can succeed. Model
    /// and cancellation origins fail fast; worker-level failures stay
    /// retryable until the retry budget is spent.
    pub(super) retryable: bool,
    /// The original error response, forwarded verbatim when retries
    /// are exhausted so status_code / headers / metrics survive to the caller.
    /// Present for Single-response worker errors and for synthesized
    /// dispatch failures that carry a structured status (503 no-routable,
    /// 504 timeout).
    pub(super) single: Option<(pb::SingleResponse, Option<pb::Metrics>)>,
}

/// Send an error response to every remaining item in `batch` and drain it.
pub(super) fn fail_batch_items(batch: &mut Vec<QueueItem>, err: &BatchError) {
    for queue_item in batch.drain(..) {
        let (single, metrics) = match &err.single {
            Some((s, m)) => (s.clone(), m.clone()),
            None => (
                pb::SingleResponse {
                    error_origin: None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::cell::RefCell;
    use std::time::Instant;
    use tokio::sync::oneshot;

    fn item(uid: &str) -> (QueueItem, oneshot::Receiver<pb::Response>) {
        let (tx, rx) = oneshot::channel();
        (
            QueueItem {
                uid: uid.to_string(),
                data: Bytes::from_static(b"body"),
                meta: None,
                response_tx: tx,
                inflight_guard: None,
                enqueued_at: Instant::now(),
                is_warmup: false,
                queue_depth_guard: None,
                request_span: None,
                cancellation: None,
                sequence_reservation: None,
            },
            rx,
        )
    }

    fn item_with_reservation(
        uid: &str,
        reservation: crate::sequence_lifecycle::SequenceReservation,
    ) -> (QueueItem, oneshot::Receiver<pb::Response>) {
        let (mut item, rx) = item(uid);
        item.sequence_reservation = Some(reservation);
        (item, rx)
    }

    fn start_reservation(
        lc: &Arc<crate::sequence_lifecycle::SequenceLifecycle>,
        id: &str,
    ) -> crate::sequence_lifecycle::SequenceReservation {
        lc.admit(&crate::sequence_lifecycle::SequenceRequest {
            model: "m",
            version: "1",
            sequence_id: Some(id),
            start: true,
            end: false,
        })
        .unwrap()
        .expect("start reservation")
    }

    fn ok_batch_item(uid: &str) -> pb::BatchItemResponse {
        pb::BatchItemResponse {
            error_origin: None,
            uid: uid.to_string(),
            data: Bytes::from_static(b"ok"),
            status: Some(pb::Status {
                code: "Ok".to_string(),
                ..Default::default()
            }),
            status_code: 200,
            ..Default::default()
        }
    }

    /// The batch aggregate (e.g. tokens_generated=5) is recorded exactly
    /// once no matter how many items the batch carried, and no per-item
    /// response carries it — the waiters would each record it again.
    #[test]
    fn batch_aggregate_is_recorded_once_and_never_fanned_out() {
        let (i1, r1) = item("d1");
        let (i2, r2) = item("d2");
        let (i3, r3) = item("d3");
        let mut batch = vec![i1, i2, i3];
        let batch_resp = pb::BatchResponse {
            items: vec![
                ok_batch_item("d1"),
                ok_batch_item("d2"),
                ok_batch_item("d3"),
            ],
            ..Default::default()
        };
        let aggregate = Some(pb::Metrics {
            tokens_generated: 5,
            ..Default::default()
        });
        let recorded: RefCell<Vec<Option<pb::Metrics>>> = RefCell::new(Vec::new());
        let recorder = |m: Option<&pb::Metrics>| recorded.borrow_mut().push(m.cloned());

        let all_ok = deliver_batch_responses(&mut batch, batch_resp, aggregate, &recorder);

        assert!(all_ok);
        assert!(batch.is_empty(), "a delivered batch drains its items");
        let recorded = recorded.into_inner();
        assert_eq!(
            recorded.len(),
            1,
            "the aggregate is recorded once per batch, got {recorded:?}"
        );
        assert_eq!(recorded[0].as_ref().map(|m| m.tokens_generated), Some(5));
        for (mut rx, uid) in [(r1, "d1"), (r2, "d2"), (r3, "d3")] {
            let resp = rx.try_recv().expect("waiter receives its item response");
            assert_eq!(resp.uid, uid);
            assert_eq!(resp.metrics, None);
        }
    }

    /// A uid missing from the worker's response and an errored item both flag
    /// `all_ok = false`, still get their own responses, and the aggregate is
    /// still recorded exactly once.
    #[test]
    fn partial_failure_items_still_deliver_and_flag_not_all_ok() {
        let (i1, mut r1) = item("p1");
        let (i2, mut r2) = item("p2");
        let (i3, mut r3) = item("p3");
        let mut batch = vec![i1, i2, i3];
        let mut errored = ok_batch_item("p2");
        errored.status = Some(pb::Status {
            code: "Error".to_string(),
            message: "boom".to_string(),
        });
        let batch_resp = pb::BatchResponse {
            items: vec![ok_batch_item("p1"), errored],
            ..Default::default()
        };
        let recorded: RefCell<usize> = RefCell::new(0);
        let recorder = |_: Option<&pb::Metrics>| *recorded.borrow_mut() += 1;

        let all_ok = deliver_batch_responses(&mut batch, batch_resp, None, &recorder);

        assert!(!all_ok);
        assert_eq!(*recorded.borrow(), 1);
        let r1 = r1.try_recv().unwrap();
        assert!(matches!(
            r1.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ));
        let r2 = r2.try_recv().unwrap();
        assert!(matches!(
            r2.payload,
            Some(pb::response::Payload::Single(ref s))
                if s.status.as_ref().map(|st| st.message.as_str()) == Some("boom")
        ));
        let r3 = r3.try_recv().unwrap();
        assert!(matches!(
            r3.payload,
            Some(pb::response::Payload::Single(ref s))
                if s.status.as_ref().map(|st| st.message.as_str())
                    == Some("missing in batch response")
        ));
    }

    #[test]
    fn item_error_origin_propagates_and_missing_items_are_worker_origin() {
        let origin = Some("internal".to_string());
        let via_item = batch_item_to_single_response("i".to_string(), Some(&ok_batch_item("i")));
        assert_eq!(via_item_origin(&via_item), None, "ok items carry no origin");

        let mut errored = ok_batch_item("e");
        errored.status = Some(pb::Status {
            code: "Error".to_string(),
            message: "500".to_string(),
        });
        errored.error_origin = origin.clone();
        let forwarded = batch_item_to_single_response("e".to_string(), Some(&errored));
        assert_eq!(via_item_origin(&forwarded), origin);

        let missing = batch_item_to_single_response("m".to_string(), None);
        assert_eq!(
            via_item_origin(&missing).as_deref(),
            Some("worker"),
            "an omitted item breaks the batch contract, so it scores the worker"
        );
    }

    fn via_item_origin(response: &pb::Response) -> Option<String> {
        let Some(pb::response::Payload::Single(single)) = &response.payload else {
            panic!("expected single");
        };
        single.error_origin.clone()
    }

    /// Metrics attribution must not depend on waiter liveness: a dead
    /// waiter's channel silently drops its response, the aggregate is still
    /// recorded exactly once. (Attaching the aggregate to only the first
    /// item's response would lose it when the first waiter is gone.)
    #[test]
    fn dead_waiter_does_not_lose_the_aggregate() {
        let (i1, r1) = item("x1");
        let (i2, mut r2) = item("x2");
        drop(r1); // first waiter's channel closed before delivery
        let mut batch = vec![i1, i2];
        let batch_resp = pb::BatchResponse {
            items: vec![ok_batch_item("x1"), ok_batch_item("x2")],
            ..Default::default()
        };
        let recorded: RefCell<usize> = RefCell::new(0);
        let recorder = |_: Option<&pb::Metrics>| *recorded.borrow_mut() += 1;

        let all_ok = deliver_batch_responses(&mut batch, batch_resp, None, &recorder);

        assert!(all_ok);
        assert_eq!(*recorded.borrow(), 1);
        r2.try_recv()
            .expect("the live waiter still receives its item");
    }

    /// A per-item ok response consumes that item's sequence reservation with
    /// success: the boundary transition commits, so a later start for the
    /// same id sees the open sequence instead of admitting again.
    #[test]
    fn per_item_ok_commits_the_sequence_reservation() {
        let lc = Arc::new(crate::sequence_lifecycle::SequenceLifecycle::new(
            std::time::Duration::from_secs(3600),
            8,
        ));
        let (i1, _r1) = item_with_reservation("c1", start_reservation(&lc, "seq-c1"));
        let (i2, _r2) = item_with_reservation("c2", start_reservation(&lc, "seq-c2"));
        let mut batch = vec![i1, i2];
        let batch_resp = pb::BatchResponse {
            items: vec![ok_batch_item("c1"), ok_batch_item("c2")],
            ..Default::default()
        };
        let recorded: RefCell<usize> = RefCell::new(0);
        let recorder = |_: Option<&pb::Metrics>| *recorded.borrow_mut() += 1;

        let all_ok = deliver_batch_responses(&mut batch, batch_resp, None, &recorder);

        assert!(all_ok);
        for id in ["seq-c1", "seq-c2"] {
            assert_eq!(
                lc.admit(&crate::sequence_lifecycle::SequenceRequest {
                    model: "m",
                    version: "1",
                    sequence_id: Some(id),
                    start: true,
                    end: false,
                })
                .err(),
                Some(crate::sequence_lifecycle::SequenceLifecycleError::SequenceAlreadyOpen),
                "an ok response must commit the start for {id}"
            );
        }
    }

    /// A failed or missing per-item response leaves the reservation on the
    /// item; draining the batch drops it, rolling the transition back so the
    /// id is fully unknown again and a retry can start cleanly.
    #[test]
    fn per_item_failure_rolls_back_the_sequence_reservation() {
        let lc = Arc::new(crate::sequence_lifecycle::SequenceLifecycle::new(
            std::time::Duration::from_secs(3600),
            8,
        ));
        let (i1, mut r1) = item_with_reservation("f1", start_reservation(&lc, "seq-f1"));
        // f2 is omitted from the batch response entirely (missing item).
        let (i2, mut r2) = item_with_reservation("f2", start_reservation(&lc, "seq-f2"));
        let mut batch = vec![i1, i2];
        let batch_resp = pb::BatchResponse {
            items: vec![pb::BatchItemResponse {
                error_origin: None,
                uid: "f1".to_string(),
                data: Bytes::from_static(b"bad"),
                status: Some(pb::Status {
                    code: "Error".to_string(),
                    message: "boom".to_string(),
                }),
                status_code: 500,
                ..Default::default()
            }],
            ..Default::default()
        };
        let recorded: RefCell<usize> = RefCell::new(0);
        let recorder = |_: Option<&pb::Metrics>| *recorded.borrow_mut() += 1;

        let all_ok = deliver_batch_responses(&mut batch, batch_resp, None, &recorder);

        assert!(!all_ok);
        assert!(batch.is_empty(), "delivery drains the batch either way");
        // Both waiters got their own (error) responses.
        assert!(matches!(
            r1.try_recv().unwrap().payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 500
        ));
        assert!(matches!(
            r2.try_recv().unwrap().payload,
            Some(pb::response::Payload::Single(ref s))
                if s.status.as_ref().map(|st| st.message.as_str())
                    == Some("missing in batch response")
        ));
        for id in ["seq-f1", "seq-f2"] {
            assert!(
                lc.admit(&crate::sequence_lifecycle::SequenceRequest {
                    model: "m",
                    version: "1",
                    sequence_id: Some(id),
                    start: true,
                    end: false,
                })
                .unwrap()
                .is_some(),
                "a failed item must roll the start back for {id}"
            );
        }
    }
}
