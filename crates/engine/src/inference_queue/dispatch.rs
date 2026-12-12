use super::recycle::record_dispatch_fields;
use super::{
    batch_affinity, batch_direct_pin, check_queue_timeout, check_worker_budget,
    compute_adaptive_timeout, deliver_batch_responses, drop_if_waiter_gone, fail_batch_items,
    pick_worker, registered_sequence_worker, reject_expired_batch_items, update_worker_saturation,
    BalanceConfig, BatchError, OutlierState, PriorityReceiver, QueueDepthGuard, QueueItem,
    RespawnSignal, WorkerBudget,
};
use crate::error::AppError;
use crate::metrics::prometheus;
use crate::sequence::SequenceRegistry;
use crate::transport::WorkerTransport;
use liteserver_proto::liteserver as pb;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, error, warn};

/// Dispatch-side context for the batch send path (`do_send_batch` /
/// `send_batch_with_retry`): worker pool + routing identity. Grouped so the
/// collector's per-dispatch spawns share one `Arc` clone instead of cloning
/// seven fields (the `Vec<Arc<_>>` client list included) for every batch.
pub(super) struct BatchDispatch {
    pub(super) zmq_clients: Vec<Arc<dyn WorkerTransport>>,
    pub(super) outlier: Arc<OutlierState>,
    pub(super) model_name: String,
    pub(super) version: String,
    /// Recycle + health-kill escalation channel. None (tests) disables
    /// triggering — never eject a slot no one can respawn.
    pub(super) respawn_tx: Option<mpsc::UnboundedSender<RespawnSignal>>,
    pub(super) budgets: Vec<WorkerBudget>,
    /// Bound for the recycle drain-wait: request_timeout when set (each
    /// in-flight batch is bounded by it), else worker_kill_timeout. Not a
    /// correctness bound — the stop message is FIFO-ordered behind in-flight
    /// batches on the reused PAIR socket.
    pub(super) recycle_drain_timeout: Duration,
    /// Bound for waiting out a rolling recycle before dispatch: while the only
    /// routable slot is claimed, a new batch must not be sent into its draining
    /// PAIR peer (the send would only hit the 300s transport backstop). This
    /// covers the stop + replacement startup window; a shorter client budget
    /// (request_timeout measured from enqueue) wins. Kept long enough for a
    /// normal worker startup when request_timeout is disabled.
    pub(super) replacement_wait_timeout: Duration,
    /// Bound for the STREAM drain-wait: how long the recycle waits for
    /// in-flight streams on the slot before force-evicting them (client-
    /// visible terminal error frame via `fail_all`) and stopping the worker.
    /// Long streams get a grace window without slowing the batch drain.
    pub(super) recycle_stream_drain_timeout: Duration,
    /// Negotiated-close window after the stream drain times out — the
    /// slot's streams get a grace cancel asking the model to wrap up and
    /// close itself (client sees a normal Done); survivors are evicted.
    /// ZERO = evict immediately.
    pub(super) recycle_stream_grace: Duration,
    pub(super) sequence_registry: Arc<SequenceRegistry>,
    pub(super) balance: BalanceConfig,
    /// Queue-timeout policy (enqueue age → first worker execution). Shared by
    /// the collector's dequeue check and the dispatch-side waits the dequeue
    /// cannot see — the batch-buffering flush and the replacement-worker
    /// wait — so a request is rejected at the same deadline no matter where
    /// it spent its wait. Once an execution attempt happened, dispatch
    /// passes `Duration::ZERO` and this no longer applies.
    pub(super) queue_timeout: Duration,
    pub(super) queue_timeout_action: crate::config::QueueTimeoutAction,
}

/// Batching/timeout knobs resolved from [`ModelConfig`] at register time —
/// value types only, passed to `batch_collector` by value.
pub(super) struct BatchTunables {
    pub(super) max_batch_size: usize,
    pub(super) base_timeout: Duration,
    pub(super) adaptive: bool,
    pub(super) min_timeout: Duration,
    pub(super) queue_threshold: usize,
    pub(super) request_timeout: Duration,
    pub(super) max_retries: usize,
}

/// Retryable 503 failure for "the version has no routable worker right now".
/// Mirrors the numeric-status convention used by the empty/all-dead guards so
/// adapters render HTTP 503 / gRPC Unavailable instead of a dropped channel.
/// `worker_idx` is None: no worker was tried, so the retry exclusion set must
/// stay untouched.
fn no_routable_worker(message: &str) -> BatchError {
    BatchError {
        worker_idx: None,
        code: "Error".to_string(),
        message: message.to_string(),
        retryable: true,
        single: Some((
            pb::SingleResponse {
                error_origin: None,
                status: Some(pb::Status {
                    code: "Error".to_string(),
                    message: "503".to_string(),
                }),
                status_code: 503,
                ..Default::default()
            },
            None,
        )),
    }
}

/// Deadline for waiting out a recycle claim. The replacement window is
/// anchored at the wait's entry (`replacement_deadline` — recomputing
/// `now + wait` every poll would slide the window forward and the wait would
/// never expire when no client budget bounds it); each pass only recomputes
/// the surviving items' own budgets (request_timeout counted from enqueue)
/// and takes the earlier of the two.
fn wait_deadline(
    batch: &[QueueItem],
    replacement_deadline: Instant,
    request_timeout: Duration,
) -> Instant {
    let mut deadline = replacement_deadline;
    if request_timeout > Duration::ZERO {
        for item in batch {
            let item_deadline = item.enqueued_at + request_timeout;
            if item_deadline < deadline {
                deadline = item_deadline;
            }
        }
    }
    deadline
}

/// Select a routable worker, waiting out in-progress rolling recycles.
///
/// While a slot is claimed for recycle, its process is draining/stopped and
/// its PAIR peer stops reading; sending there would hang until the transport
/// backstop (300s). Instead this waits for the replacement (`reset`), for the
/// slot to be declared dead (respawn failure → fail fast), or for the client's
/// deadline, whichever comes first. On selection the inflight count is
/// incremented BEFORE the caller sends: the recycle drain waits on that count,
/// and re-checking after the increment closes the claim-vs-send race.
///
/// Selection reads the circuit purely; the chosen slot is claimed with
/// [`OutlierState::try_claim_dispatch`] at the final send decision. A losing
/// claim (another half-open probe is in flight) is treated like an ejected
/// slot for the rest of this attempt: it joins the local avoid list and the
/// loop re-picks, rather than sending a second probe.
async fn await_routable_worker(
    batch: &mut Vec<QueueItem>,
    dispatch: &BatchDispatch,
    inflight: &[Arc<AtomicUsize>],
    exclude: &[usize],
    request_timeout: Duration,
    queue_timeout: Duration,
) -> Result<usize, BatchError> {
    let mut warned_invalid_pin = false;
    // Workers that failed the final claim during this wait must not be
    // re-picked: their circuit is open or another probe is already in flight.
    let mut avoid: Vec<usize> = exclude.to_vec();
    // Anchor the replacement window at entry (see `wait_deadline`): sliding it
    // every poll would let the wait outlive the configured window.
    let replacement_deadline = Instant::now() + dispatch.replacement_wait_timeout;
    loop {
        // A client that gave up (deadline/response channel closed/cancel
        // token) must not hold a worker slot once one appears.
        batch.retain(|item| !item.is_abandoned());
        if batch.is_empty() {
            return Err(no_routable_worker(
                "request abandoned while waiting for a worker",
            ));
        }
        // The replacement wait is still pre-execution scheduling: items that
        // age past queue_timeout here are rejected individually (503) so a
        // partially expired batch keeps its fresh items, and a fully expired
        // batch must not park until the replacement deadline. Callers pass
        // ZERO once an execution attempt happened.
        reject_expired_batch_items(batch, queue_timeout, dispatch.queue_timeout_action);
        if batch.is_empty() {
            return Err(no_routable_worker(
                "queue timeout expired while waiting for a worker",
            ));
        }
        if dispatch.outlier.all_dead() {
            return Err(no_routable_worker("all workers have exited"));
        }

        let pin = batch_direct_pin(batch.as_slice());
        let chosen = match pin {
            Some(w)
                if w < inflight.len()
                    && !dispatch.outlier.is_ejected(w)
                    && !dispatch.outlier.is_dead(w)
                    && !dispatch.outlier.is_recycling(w)
                    && !avoid.contains(&w) =>
            {
                Some(w)
            }
            Some(w) => {
                if !warned_invalid_pin {
                    warn!(
                        worker_idx = w,
                        "direct pin became invalid after submit (ejected/recycling/excluded) — falling back to normal worker selection"
                    );
                    warned_invalid_pin = true;
                }
                let affinity = batch_affinity(
                    batch.as_slice(),
                    &dispatch.sequence_registry,
                    &dispatch.model_name,
                    &dispatch.version,
                );
                pick_worker(
                    inflight,
                    &dispatch.outlier,
                    &avoid,
                    affinity,
                    dispatch.balance,
                )
            }
            None => {
                let affinity = batch_affinity(
                    batch.as_slice(),
                    &dispatch.sequence_registry,
                    &dispatch.model_name,
                    &dispatch.version,
                );
                pick_worker(
                    inflight,
                    &dispatch.outlier,
                    &avoid,
                    affinity,
                    dispatch.balance,
                )
            }
        };

        if let Some(worker_idx) = chosen {
            inflight[worker_idx].fetch_add(1, Ordering::SeqCst);
            // The recycle claim may have landed between selection and the
            // increment. Increment first, then verify: either the recycle
            // drain observes our count (and waits for this batch), or we see
            // the claim and back out without sending.
            if !dispatch.outlier.is_recycling(worker_idx)
                && !dispatch.outlier.is_dead(worker_idx)
                && dispatch.outlier.try_claim_dispatch(worker_idx)
            {
                return Ok(worker_idx);
            }
            inflight[worker_idx].fetch_sub(1, Ordering::SeqCst);
            // Failed claim (open circuit or a probe already in flight) or a
            // raced recycle/death: do not send, avoid the slot for the rest
            // of this wait, and re-pick.
            if !avoid.contains(&worker_idx) {
                avoid.push(worker_idx);
            }
        }

        // Recompute from the SURVIVING items: batchmates removed above
        // (abandoned / queue-timeout rejected) must not keep dictating the
        // wait — their earlier request_timeout deadline would fail the
        // fresh items before their own budget elapsed. This runs only on
        // the no-worker-yet path, never when selection succeeds.
        let deadline = wait_deadline(batch, replacement_deadline, request_timeout);
        let now = Instant::now();
        if now >= deadline {
            return Err(no_routable_worker(
                "no routable worker before the request deadline",
            ));
        }
        // No completion notification exists for `reset`, so poll at a short
        // interval. The wait lives in the per-batch dispatch task, never on
        // the collector loop, so it cannot stall dequeue or batching.
        let remaining = deadline.saturating_duration_since(now);
        tokio::time::sleep(remaining.min(Duration::from_millis(20))).await;
    }
}

pub(super) async fn do_send_batch(
    batch: &mut Vec<QueueItem>,
    dispatch: &BatchDispatch,
    inflight: &[Arc<AtomicUsize>],
    request_timeout: Duration,
    exclude: &[usize],
    attempt: u32,
) -> Result<usize, BatchError> {
    let BatchDispatch {
        zmq_clients,
        outlier,
        model_name,
        version,
        sequence_registry,
        ..
    } = dispatch;
    if batch.is_empty() {
        // Unreachable from send_batch_with_retry (guards on is_empty), but
        // keep the guard total: no worker served anything, attribute to 0.
        return Ok(0);
    }
    // A 0-worker model can still deliver a
    // batch here (queue registered with no workers, or the pool drained
    // between collect and dispatch) — an empty inflight must fail the batch,
    // never index-panic the collector. The structured 503 single rides the
    // numeric-status convention so HTTP renders 503 and gRPC Unavailable
    // (upstream unavailable, retryable) instead of a dropped response
    // channel.
    if inflight.is_empty() {
        return Err(BatchError {
            worker_idx: None,
            code: "Error".to_string(),
            message: "no workers available".to_string(),
            retryable: true,
            single: Some((
                pb::SingleResponse {
                    error_origin: None,
                    status: Some(pb::Status {
                        code: "Error".to_string(),
                        message: "503".to_string(),
                    }),
                    status_code: 503,
                    ..Default::default()
                },
                None,
            )),
        });
    }
    // Crash-death gate: items accepted before the last worker died must not
    // dispatch to a dead peer (the send would hang until request_timeout).
    // Same structured-503 convention as the 0-worker guard above.
    if outlier.all_dead() {
        return Err(BatchError {
            worker_idx: None,
            code: "Error".to_string(),
            message: "all workers have exited".to_string(),
            retryable: true,
            single: Some((
                pb::SingleResponse {
                    error_origin: None,
                    status: Some(pb::Status {
                        code: "Error".to_string(),
                        message: "503".to_string(),
                    }),
                    status_code: 503,
                    ..Default::default()
                },
                None,
            )),
        });
    }

    // A batch made entirely of synthetic warmup items must not touch the
    // queue-level inference metrics — cold-start dummy inferences are exactly
    // the slow outliers these series exist to expose on real traffic. The
    // collector never mixes warmup with live traffic, so batches are
    // homogeneous and this check is exact.
    let all_warmup = batch.iter().all(|i| i.is_warmup);
    // Selection also waits out a rolling recycle of every routable slot and
    // increments the chosen slot's inflight count (see await_routable_worker).
    // The direct-mode pin (x-lite-worker-id) outranks every other choice; it
    // was validated at submit, so only a post-submit race remains (ejected,
    // recycling, or excluded by a retry) and it falls back to normal selection.
    let worker_idx = await_routable_worker(
        batch,
        dispatch,
        inflight,
        exclude,
        request_timeout,
        // Queue-timeout REJECT governs only the pre-execution scheduling
        // wait; once an execution attempt happened, request_timeout and the
        // retry policy bound the rest.
        if attempt == 0 {
            dispatch.queue_timeout
        } else {
            Duration::ZERO
        },
    )
    .await?;
    // Re-read after the wait: abandoned items are pruned while waiting.
    let batch_size = batch.len();
    debug!(
        model = %model_name,
        version = %version,
        batch_size = batch_size,
        worker_idx = worker_idx,
        "sending batch"
    );
    for item in batch.iter() {
        record_dispatch_fields(item, worker_idx, attempt);
    }
    update_worker_saturation(model_name, version, inflight);
    let zmq_client = &zmq_clients[worker_idx];
    if !all_warmup {
        prometheus::observe_batch_size(model_name, version, batch_size);
        // GetModelStats: count logical inferences per worker (batch size here;
        // per-attempt like observe_inference_duration above, so retries count too).
        prometheus::record_worker_inference(model_name, version, worker_idx, batch_size);
    }
    // Record sequence_id → chosen worker for every sequenced item so the
    // next same-sequence request biases here (last-writer-wins; a retry to a
    // different worker updates the mapping to the actual handler).
    for item in batch.iter() {
        if let Some(seq) = crate::sequence::normalize_sequence_id(
            item.meta.as_ref().and_then(|m| m.sequence_id.as_deref()),
        ) {
            sequence_registry.record(seq, model_name, version, worker_idx);
        }
    }

    // Build protobuf request (Single if batch.len() == 1, else Batch). The
    // legacy meta payload is stripped at the wire boundary: the body already
    // rides the payload-variant data field, and no worker reads it.
    let request = if batch.len() == 1 {
        let item = &batch[0];
        pb::Request {
            uid: item.uid.clone(),
            meta: item.meta.as_deref().cloned().map(|mut m| {
                crate::worker::protocol::strip_meta_payload(&mut m);
                m
            }),
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: item.data.clone(),
            })),
        }
    } else {
        // Per-item meta rides only when the item itself carries sequence
        // identity or lifecycle markers — unsequenced items keep the
        // historical None so a batch mixes old-worker (meta-less) and new-
        // worker items without inventing metadata. Payload stripping matches
        // the single-request boundary: the body already rides the data field.
        let items: Vec<pb::BatchItem> = batch
            .iter()
            .map(|item| pb::BatchItem {
                uid: item.uid.clone(),
                data: item.data.clone(),
                meta: item
                    .meta
                    .as_deref()
                    .filter(|m| {
                        crate::sequence::normalize_sequence_id(m.sequence_id.as_deref()).is_some()
                            || m.sequence_start.is_some()
                            || m.sequence_end.is_some()
                    })
                    .cloned()
                    .map(|mut m| {
                        crate::worker::protocol::strip_meta_payload(&mut m);
                        m
                    }),
            })
            .collect();
        pb::Request {
            uid: format!("batch-{}", uuid::Uuid::new_v4()),
            meta: batch
                .first()
                .and_then(|i| i.meta.as_deref().cloned())
                .map(|mut m| {
                    crate::worker::protocol::strip_meta_payload(&mut m);
                    m
                }),
            payload: Some(pb::request::Payload::Batch(pb::BatchRequest { items })),
        }
    };

    let send_start = Instant::now();
    // Single timeout layer: the configured request_timeout is passed down to
    // the ZMQ wait itself, so it is the real effective bound (previously the
    // outer wrapper raced a hardcoded inner timeout and the shorter one won).
    let send_fut = async {
        if request_timeout > Duration::ZERO {
            zmq_client.send_with_timeout(request, request_timeout).await
        } else {
            zmq_client.send(request).await
        }
    };
    // Race the send against the batch items' cancellation tokens so a
    // cancelled item tells the worker to stop instead of burning compute for
    // a dead waiter. The send future is NOT abandoned until every item is
    // gone: batchmates still waiting need their responses from this same
    // reply frame. With no tokens the path is the plain direct await.
    let has_tokens = batch.iter().any(|item| item.cancellation.is_some());
    let result = if !has_tokens {
        send_fut.await
    } else {
        use futures::stream::{FuturesUnordered, StreamExt};
        let mut fired: FuturesUnordered<_> = batch
            .iter()
            .enumerate()
            .filter_map(|(idx, item)| {
                item.cancellation.clone().map(|token| async move {
                    token.cancelled_owned().await;
                    idx
                })
            })
            .collect();
        tokio::pin!(send_fut);
        loop {
            tokio::select! {
                result = &mut send_fut => break result,
                Some(idx) = fired.next() => {
                    zmq_client.cancel(&batch[idx].uid, "client_cancel");
                    if batch.iter().all(QueueItem::is_abandoned) {
                        // Nobody can receive the reply: tell the worker to
                        // stop every item (the token that woke us is not
                        // necessarily the only one already closed), then drop
                        // the send future (the actor reaps the pending slot)
                        // instead of holding a worker slot for a dead batch.
                        for item in batch.iter() {
                            zmq_client.cancel(&item.uid, "client_cancel");
                        }
                        if !all_warmup {
                            prometheus::observe_inference_duration(
                                model_name,
                                version,
                                send_start.elapsed().as_secs_f64(),
                            );
                        }
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        return Err(BatchError {
                            worker_idx: Some(worker_idx),
                            code: "Error".to_string(),
                            message: "all batch items abandoned".to_string(),
                            retryable: true,
                            single: None,
                        });
                    }
                }
            }
        }
    };
    if !all_warmup {
        prometheus::observe_inference_duration(
            model_name,
            version,
            send_start.elapsed().as_secs_f64(),
        );
    }

    match result {
        Ok(resp) => {
            // Metrics attribution split by response shape: a genuine Single
            // response (batch of one) keeps its metrics on the response and
            // the waiter records them; the response-level metrics on a
            // BatchResponse are a batch-level aggregate, recorded exactly
            // once here — never per delivered item (an N-item batch would
            // count the aggregate N times).
            match resp.payload {
                Some(pb::response::Payload::Batch(batch_resp)) => {
                    // Only a worker-origin (or legacy origin-less) failed item
                    // is evidence the worker is sick. A model/internal/cancel
                    // item is the request's outcome, so a batch of those keeps
                    // the worker healthy even though not every item succeeded.
                    let worker_failure = batch.iter().any(|queue_item| {
                        match batch_resp
                            .items
                            .iter()
                            .find(|item| item.uid == queue_item.uid)
                        {
                            None => true,
                            Some(item) => {
                                crate::worker::protocol::status_is_error(item.status.as_ref())
                                    && matches!(item.error_origin.as_deref(), None | Some("worker"))
                            }
                        }
                    });
                    let all_ok =
                        deliver_batch_responses(&mut *batch, batch_resp, resp.metrics, &|m| {
                            if !all_warmup {
                                prometheus::record_worker_metrics(model_name, version, m);
                            }
                        });

                    inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                    update_worker_saturation(model_name, version, inflight);
                    if worker_failure {
                        if outlier.record_error(worker_idx) {
                            prometheus::inc_worker_ejection(model_name, version);
                        }
                        debug!(
                            model = %model_name,
                            version = %version,
                            worker_idx = worker_idx,
                            all_ok,
                            "batch delivered with worker-origin failures"
                        );
                    } else {
                        outlier.record_success(worker_idx);
                        debug!(
                            model = %model_name,
                            version = %version,
                            worker_idx = worker_idx,
                            all_ok,
                            "batch delivered"
                        );
                    }
                    // Per-item responses (real errors included) were already
                    // delivered above — every item is settled, so no retry.
                    Ok(worker_idx)
                }
                Some(pb::response::Payload::Single(single_resp)) => {
                    // A worker that answers an N-item batch with a single
                    // response has violated the batch contract. Popping one
                    // item would silently deliver another item's response and
                    // drop the rest, so reject the whole reply: the items stay
                    // in the batch for a retry and the worker is scored.
                    if batch.len() > 1 {
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        if outlier.record_error(worker_idx) {
                            prometheus::inc_worker_ejection(model_name, version);
                        }
                        return Err(BatchError {
                            worker_idx: Some(worker_idx),
                            code: "Error".to_string(),
                            message: "worker answered a multi-item batch with a single response"
                                .to_string(),
                            retryable: true,
                            single: None,
                        });
                    }
                    let is_error =
                        crate::worker::protocol::status_is_error(single_resp.status.as_ref());
                    if is_error && (400..500).contains(&single_resp.status_code) {
                        // Request-level error (e.g. BadRequestError) — deterministic,
                        // retrying on another worker can't help. Forward the
                        // worker's response verbatim (status_code/headers intact).
                        // Deliberately NOT scored against the worker: the client
                        // input alone caused this, and counting it would let a
                        // replayed malformed request eject healthy workers.
                        if let Some(queue_item) = batch.pop() {
                            let _ = queue_item.response_tx.send(pb::Response {
                                uid: queue_item.uid,
                                payload: Some(pb::response::Payload::Single(single_resp)),
                                metrics: resp.metrics,
                            });
                        }
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        Err(BatchError {
                            worker_idx: Some(worker_idx),
                            code: "Error".to_string(),
                            message: "request-level error".to_string(),
                            retryable: false,
                            single: None,
                        })
                    } else if is_error {
                        // Keep the item for a possible retry on another worker,
                        // carrying the worker's real response for verbatim
                        // delivery if retries are exhausted or skipped.
                        let origin = single_resp.error_origin.as_deref();
                        let worker_fault = matches!(origin, None | Some("worker"));
                        // Author-declared transient statuses keep the retry
                        // table; every other model/internal/cancel outcome is
                        // deterministic for this request and fails fast.
                        let retryable = match origin {
                            Some("model") => {
                                matches!(single_resp.status_code, 429 | 502 | 503 | 504)
                            }
                            Some("internal") | Some("cancel") => false,
                            _ => true,
                        };
                        let st = single_resp.status.clone().unwrap_or_default();
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        if worker_fault && outlier.record_error(worker_idx) {
                            prometheus::inc_worker_ejection(model_name, version);
                        }
                        Err(BatchError {
                            worker_idx: Some(worker_idx),
                            code: st.code,
                            message: st.message,
                            retryable,
                            single: Some((single_resp, resp.metrics)),
                        })
                    } else {
                        if let Some(mut queue_item) = batch.pop() {
                            if let Some(reservation) = queue_item.sequence_reservation.take() {
                                // A successful unary response commits the
                                // boundary; error and abandoned paths roll it
                                // back when the item drops.
                                reservation.success();
                            }
                            let _ = queue_item.response_tx.send(pb::Response {
                                uid: queue_item.uid,
                                payload: Some(pb::response::Payload::Single(single_resp)),
                                metrics: resp.metrics,
                            });
                        }
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        outlier.record_success(worker_idx);
                        debug!(model = %model_name, version = %version, worker_idx = worker_idx, "batch ok");
                        Ok(worker_idx)
                    }
                }
                _ => {
                    warn!(
                        "Unexpected response type from worker for {} {}",
                        model_name, version
                    );
                    inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                    update_worker_saturation(model_name, version, inflight);
                    if outlier.record_error(worker_idx) {
                        prometheus::inc_worker_ejection(model_name, version);
                    }
                    Err(BatchError {
                        worker_idx: Some(worker_idx),
                        code: "Error".to_string(),
                        message: "unexpected response type".to_string(),
                        retryable: true,
                        single: None,
                    })
                }
            }
        }
        Err(e) => {
            error!("Batch request failed for {} {}: {}", model_name, version, e);
            // A timeout must keep its failure semantics through the final
            // rendering boundary: carry the structured 504 single (the
            // numeric-status convention of `no_routable_worker`) so both
            // transports answer HTTP 504 / gRPC DeadlineExceeded. Without
            // it, `fail_batch_items` synthesizes a bare "Timeout" status,
            // which `WorkerResponseStatus` does not recognize and the
            // transports render as success (HTTP 200 `{}` / gRPC OK).
            let (code, message, single) = if matches!(e, AppError::InferenceTimeout(_)) {
                (
                    "Timeout".to_string(),
                    "request timeout".to_string(),
                    Some((
                        pb::SingleResponse {
                            error_origin: None,
                            status: Some(pb::Status {
                                code: "Error".to_string(),
                                message: "504".to_string(),
                            }),
                            status_code: 504,
                            ..Default::default()
                        },
                        None,
                    )),
                )
            } else {
                ("Error".to_string(), e.to_string(), None)
            };
            inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
            update_worker_saturation(model_name, version, inflight);
            if outlier.record_error(worker_idx) {
                prometheus::inc_worker_ejection(model_name, version);
            }
            Err(BatchError {
                worker_idx: Some(worker_idx),
                code,
                message,
                retryable: true,
                single,
            })
        }
    }
}

/// Send a batch with retry on failure. Retries on a different worker (if available).
pub(super) async fn send_batch_with_retry(
    mut batch: Vec<QueueItem>,
    dispatch: &Arc<BatchDispatch>,
    inflight: &[Arc<AtomicUsize>],
    request_timeout: Duration,
    max_retries: usize,
) {
    let BatchDispatch {
        zmq_clients,
        model_name,
        version,
        ..
    } = &**dispatch;
    // Prune anything abandoned between the collector's check and dispatch:
    // a cancelled token or a closed response channel means no one can receive
    // the result, so spending a worker slot on it is pure waste.
    batch.retain(|item| !item.is_abandoned());
    if batch.is_empty() {
        return;
    }
    // Queue-timeout REJECT covers the whole pre-execution wait, including the
    // batch-buffering time these items just spent in the collector: aged-out
    // items are rejected individually (503) so a partially expired batch
    // still dispatches its fresh items, in order.
    reject_expired_batch_items(
        &mut batch,
        dispatch.queue_timeout,
        dispatch.queue_timeout_action,
    );
    if batch.is_empty() {
        return;
    }

    // An all-warmup batch is synthetic load —
    // it must not touch real-traffic series (queue wait, retries) nor
    // consume the per-slot max_requests recycle budget (worker-scope warmup
    // multiplies the unit count by the worker count; counting it could cross
    // the threshold during load and recycle a slot immediately after every
    // load — a recycle loop, since the respawn re-warms against a fresh
    // budget). The collector never mixes warmup with live items, so a
    // batch is homogeneous and this check is exact.
    let all_warmup = batch.iter().all(|i| i.is_warmup);

    // Decrement queue depth once per item at dispatch start — retries must
    // not decrement again (the guard is taken, so a later drop is a no-op).
    for item in &mut batch {
        item.queue_depth_guard.take();
    }
    // Scaling metric: sample submission → first dispatch (including batching
    // wait) once; retries do not sample again.
    if !all_warmup {
        for item in &batch {
            prometheus::observe_queue_wait(
                model_name,
                version,
                item.enqueued_at.elapsed().as_secs_f64(),
            );
        }
    }

    let batch_size = batch.len();

    // Fast path: single worker, or retries disabled (max_retries == 0)
    if zmq_clients.len() <= 1 || max_retries == 0 {
        let result = do_send_batch(&mut batch, dispatch, inflight, request_timeout, &[], 0).await;
        match result {
            Ok(worker_idx) => {
                if !all_warmup {
                    check_worker_budget(dispatch, inflight, worker_idx, batch_size);
                }
            }
            Err(e) => fail_batch_items(&mut batch, &e),
        }
        return;
    }

    let mut excluded: Vec<usize> = Vec::new();
    let mut last_err: Option<BatchError> = None;
    for attempt in 0..max_retries {
        if attempt > 0 {
            // No caller is waiting any more: retrying only burns a worker on
            // a response nobody can receive.
            if batch.iter().all(QueueItem::is_abandoned) {
                return;
            }
            if !all_warmup {
                prometheus::inc_retry(model_name, version);
            }
            // Exponential backoff with jitter, capped so a retry cannot stall
            // a healthy queue behind a flapping worker.
            let backoff_ms = 50u64.saturating_mul(1u64 << (attempt as u32 - 1).min(4));
            let jitter = rand::random::<u64>() % (backoff_ms / 2 + 1);
            tokio::time::sleep(Duration::from_millis(backoff_ms + jitter)).await;
        }
        match do_send_batch(
            &mut batch,
            dispatch,
            inflight,
            request_timeout,
            &excluded,
            attempt as u32,
        )
        .await
        {
            Ok(worker_idx) => {
                if !all_warmup {
                    check_worker_budget(dispatch, inflight, worker_idx, batch_size);
                }
                return;
            }
            Err(e) => {
                if batch.is_empty() {
                    return; // per-item responses already delivered — nothing to retry
                }
                if !e.retryable {
                    // A deterministic failure (model/internal/cancel) would
                    // fail identically elsewhere; retrying only burns compute.
                    fail_batch_items(&mut batch, &e);
                    return;
                }
                // Only a real worker failure excludes that worker from the
                // retry routing; synthetic routing errors name no worker and
                // must not shrink the candidate set.
                if let Some(failed_idx) = e.worker_idx {
                    excluded.push(failed_idx);
                }
                warn!(
                    model = %model_name,
                    version = %version,
                    attempt = attempt + 1,
                    worker_idx = e.worker_idx,
                    "batch failed, retrying on another worker"
                );
                last_err = Some(e);
            }
        }
    }
    // All retries exhausted — report the last failure to remaining items.
    if let Some(e) = last_err {
        fail_batch_items(&mut batch, &e);
    }
}

/// The collector's batching state: the buffered items plus everything that
/// must reset together on a flush — the batching timers and the sequence-
/// affinity guard. Keeping them in one struct makes every flush path reset
/// the whole state instead of relying on each call site to clear fields.
struct OpenBatch {
    items: Vec<QueueItem>,
    deadline: Option<tokio::time::Instant>,
    /// Earliest queue-timeout expiry among the buffered items. When REJECT is
    /// armed and batch_timeout is longer than queue_timeout, the batch would
    /// otherwise sit past the items' queue deadline: the flush must also wake
    /// at this expiry and let the dispatch entry filter reject aged items.
    queue_expiry: Option<tokio::time::Instant>,
    /// Incremental sequence-affinity guard: the worker the registry maps the
    /// batch's registered sequences to (`None` while no buffered item has a
    /// registered mapping). Dispatch records every sequence in a batch onto
    /// the batch's single worker, so a candidate mapped to a different worker
    /// must not join — one sequence would migrate in this very request.
    /// Tracked incrementally so the hot path costs at most one registry
    /// lookup per candidate instead of a scan of the open batch.
    registered_sequence_worker: Option<usize>,
}

impl OpenBatch {
    fn new(max_batch_size: usize) -> Self {
        Self {
            items: Vec::with_capacity(max_batch_size),
            deadline: None,
            queue_expiry: None,
            registered_sequence_worker: None,
        }
    }

    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Flush the open batch into its own dispatch task and reset the whole
    /// batching state so the next item starts a clean batch.
    fn flush(
        &mut self,
        dispatch: &Arc<BatchDispatch>,
        worker_inflight: &[Arc<AtomicUsize>],
        request_timeout: Duration,
        max_retries: usize,
    ) {
        let current_batch = std::mem::take(&mut self.items);
        let dispatch = dispatch.clone();
        let worker_inflight = worker_inflight.to_vec();
        crate::task_scope::spawn_observed("queue-dispatch", async move {
            send_batch_with_retry(
                current_batch,
                &dispatch,
                &worker_inflight,
                request_timeout,
                max_retries,
            )
            .await;
        });
        self.deadline = None;
        self.queue_expiry = None;
        self.registered_sequence_worker = None;
    }
}

/// Background task that collects requests into batches and dispatches them.
pub(super) async fn batch_collector(
    rx: PriorityReceiver,
    tunables: BatchTunables,
    dispatch: Arc<BatchDispatch>,
    worker_inflight: Vec<Arc<AtomicUsize>>,
) {
    let BatchTunables {
        max_batch_size,
        base_timeout,
        adaptive,
        min_timeout,
        queue_threshold,
        request_timeout,
        max_retries,
    } = tunables;

    if max_batch_size <= 1 {
        // Fast path: no batching, send immediately and concurrently
        while let Some(mut item) = rx.recv().await {
            item.queue_depth_guard = Some(QueueDepthGuard::new(
                &dispatch.model_name,
                &dispatch.version,
            ));
            let Some(item) =
                check_queue_timeout(item, dispatch.queue_timeout, dispatch.queue_timeout_action)
            else {
                continue;
            };
            let Some(item) = drop_if_waiter_gone(item) else {
                continue;
            };
            let batch = vec![item];
            let dispatch = dispatch.clone();
            let worker_inflight = worker_inflight.clone();
            crate::task_scope::spawn_observed("queue-dispatch", async move {
                send_batch_with_retry(
                    batch,
                    &dispatch,
                    &worker_inflight,
                    request_timeout,
                    max_retries,
                )
                .await;
            });
        }
        return;
    }

    let mut open = OpenBatch::new(max_batch_size);
    let queue_reject = dispatch.queue_timeout > Duration::ZERO
        && dispatch.queue_timeout_action == crate::config::QueueTimeoutAction::Reject;

    loop {
        tokio::select! {
            biased;
            Some(mut item) = rx.recv() => {
                item.queue_depth_guard =
                    Some(QueueDepthGuard::new(&dispatch.model_name, &dispatch.version));
                let Some(item) = check_queue_timeout(
                    item,
                    dispatch.queue_timeout,
                    dispatch.queue_timeout_action,
                ) else {
                    continue;
                };
                let Some(item) =
                    drop_if_waiter_gone(item)
                else {
                    continue;
                };
                // Never batch warmup items with live
                // traffic. A mixed batch can carry conflicting
                // x-lite-worker-id pins — the conflict fallback then drops
                // BOTH pins (the re-warm lands on a random worker while
                // reporting success), and unpinned live items get dragged
                // onto the warmup pin. Flush the open batch on a
                // warmup/live boundary instead; warmup items still batch
                // among themselves (groups are pin-unanimous), and
                // live+live behavior is unchanged.
                if !open.is_empty() && open.items[0].is_warmup != item.is_warmup {
                    open.flush(&dispatch, &worker_inflight, request_timeout, max_retries);
                }
                // Sequence-affinity conflict: joining `item` would merge two
                // sequences whose registered handlers are different workers,
                // and dispatch records every sequence in a batch onto the
                // batch's single worker — one of them would migrate in this
                // very request. Flush the open batch and let the candidate
                // start a new one. Candidates without a registered mapping
                // never vote, and same-worker mappings agree, so ordinary
                // affinity traffic still batches.
                let candidate_worker = registered_sequence_worker(
                    &item,
                    &dispatch.sequence_registry,
                    &dispatch.model_name,
                    &dispatch.version,
                );
                if !open.is_empty()
                    && matches!(
                        (open.registered_sequence_worker, candidate_worker),
                        (Some(current), Some(candidate)) if current != candidate
                    )
                {
                    open.flush(&dispatch, &worker_inflight, request_timeout, max_retries);
                }
                if open.registered_sequence_worker.is_none() {
                    open.registered_sequence_worker = candidate_worker;
                }
                if queue_reject {
                    let expiry =
                        tokio::time::Instant::from(item.enqueued_at + dispatch.queue_timeout);
                    open.queue_expiry = Some(match open.queue_expiry {
                        Some(e) if e <= expiry => e,
                        _ => expiry,
                    });
                }
                open.items.push(item);
                if open.items.len() >= max_batch_size {
                    open.flush(&dispatch, &worker_inflight, request_timeout, max_retries);
                } else if open.deadline.is_none() {
                    let timeout = if adaptive {
                        let queue_depth = rx.len();
                        compute_adaptive_timeout(
                            open.items.len(),
                            queue_depth,
                            max_batch_size,
                            base_timeout,
                            min_timeout,
                            queue_threshold,
                        )
                    } else {
                        base_timeout
                    };
                    open.deadline = Some(tokio::time::Instant::now() + timeout);
                }
            }
            _ = async {
                match (open.deadline, open.queue_expiry) {
                    (Some(d), Some(q)) => {
                        tokio::time::sleep_until(if q < d { q } else { d }).await;
                    }
                    (Some(d), None) => tokio::time::sleep_until(d).await,
                    (None, Some(q)) => tokio::time::sleep_until(q).await,
                    (None, None) => std::future::pending::<()>().await,
                }
            }, if open.deadline.is_some() || open.queue_expiry.is_some() => {
                if !open.is_empty() {
                    // The wake is the earlier of the batch_timeout and the
                    // earliest buffered item's queue-timeout expiry; label
                    // which one fired so the log is not mistaken for a full
                    // batch_timeout flush.
                    let queue_first = match (open.deadline, open.queue_expiry) {
                        (Some(d), Some(q)) => q <= d,
                        (None, Some(_)) => true,
                        _ => false,
                    };
                    debug!(
                        model = %dispatch.model_name,
                        version = %dispatch.version,
                        batch_size = open.items.len(),
                        reason = if queue_first { "queue timeout" } else { "batch timeout" },
                        "batch flush"
                    );
                    open.flush(&dispatch, &worker_inflight, request_timeout, max_retries);
                }
            }
            else => break,
        }
    }

    // Drain remaining items
    if !open.is_empty() {
        open.flush(&dispatch, &worker_inflight, request_timeout, max_retries);
    }
}
