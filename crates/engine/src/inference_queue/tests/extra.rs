use super::*;
use crate::inference_queue::recycle::record_dispatch_fields;

mod cancel;
mod error_origin;
mod retry_recovery;
mod seq_conflict;
mod seq_lifecycle;

#[test]
fn model_version_key_format() {
    assert_eq!(model_version_key("my_model", "1"), "my_model\x001");
    assert_eq!(model_version_key("resnet", "v2"), "resnet\x00v2");
    assert_eq!(model_version_key("", ""), "\x00");
}

#[test]
fn model_version_key_roundtrip() {
    // Test roundtrip with underscores in both name and version
    let test_cases = vec![
        ("simple", "1"),
        ("bert_base_2024", "03_v1"), // underscored model & version
        ("my-model", "1.0.0-beta"),  // semver-style version
    ];
    for (model, version) in test_cases {
        let key = model_version_key(model, version);
        let (parsed_model, parsed_version) = parse_model_version_key(&key);
        assert_eq!(
            parsed_model, model,
            "model_name roundtrip failed for '{}_{}'",
            model, version
        );
        assert_eq!(
            parsed_version, version,
            "version roundtrip failed for '{}_{}'",
            model, version
        );
    }
}

#[test]
fn model_version_key_single_allocation() {
    // String::with_capacity should pre-allocate exactly the right size
    let key = model_version_key("model", "1");
    assert_eq!(key.len(), key.capacity(), "no over-allocation");
}

#[tokio::test]
async fn model_version_key_used_in_try_submit() {
    // Verify that try_submit internally uses the same key format
    let queue = InferenceQueue::new();
    let config = ModelConfig {
        max_queue_size: 10,
        max_batch_size: 1,
        batch_timeout: 0.0,
        adaptive_batching: false,
        min_batch_timeout: 0.0,
        adaptive_queue_threshold: 0,
        ..Default::default()
    };
    let outlier = Arc::new(OutlierState::new(0));
    queue.register_model("test_model", "1", &config, vec![], vec![], outlier, None);

    // has_queue should find it using the same key
    assert!(queue.has_queue("test_model", "1"));
    assert!(!queue.has_queue("test_model", "2"));
}

#[test]
fn test_adaptive_timeout_full_batch() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    let result = compute_adaptive_timeout(8, 0, 8, base, min, 10);
    assert_eq!(
        result,
        Duration::ZERO,
        "full batch should dispatch immediately"
    );
}

#[test]
fn test_adaptive_timeout_low_load() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // Empty batch, no queue -> should use ~full timeout
    let result = compute_adaptive_timeout(0, 0, 8, base, min, 10);
    assert!(
        result >= Duration::from_millis(49),
        "low load should use near-full timeout"
    );
    // Allow tiny floating-point drift from mul_f32
    assert!(
        result <= base + Duration::from_micros(1),
        "should never exceed base timeout"
    );
}

#[test]
fn test_adaptive_timeout_high_queue_pressure() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // Empty batch but queue depth exceeds threshold -> should use min timeout
    let result = compute_adaptive_timeout(1, 20, 8, base, min, 10);
    assert_eq!(result, min, "high queue pressure should use min timeout");
}

#[test]
fn test_adaptive_timeout_fill_pressure() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // Batch 50% full -> timeout should be significantly reduced
    let result = compute_adaptive_timeout(4, 0, 8, base, min, 10);
    assert!(result < base, "50% fill should reduce timeout");
    assert!(result >= min, "should respect min timeout");
}

#[test]
fn test_adaptive_timeout_respects_minimum() {
    let base = Duration::from_secs(1);
    let min = Duration::from_millis(5);
    // Extreme pressure: scale = 0.01 -> scaled = 10ms, which is > min (5ms)
    let result = compute_adaptive_timeout(7, 100, 8, base, min, 10);
    assert!(result >= min, "should never go below min_timeout");
    // At extreme pressure result should be close to min but not clamped unless scaled < min
    assert!(
        result < base / 2,
        "extreme pressure should significantly reduce timeout"
    );
}

#[test]
fn test_adaptive_timeout_zero_threshold() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // queue_threshold=0 disables queue pressure consideration
    let result = compute_adaptive_timeout(1, 100, 8, base, min, 0);
    assert!(result > min, "zero threshold should ignore queue depth");
}

#[test]
fn test_adaptive_timeout_monotonic() {
    // More queue pressure should always yield <= less pressure
    let base = Duration::from_millis(100);
    let min = Duration::from_millis(1);
    let t1 = compute_adaptive_timeout(2, 0, 8, base, min, 10);
    let t2 = compute_adaptive_timeout(2, 5, 8, base, min, 10);
    let t3 = compute_adaptive_timeout(2, 10, 8, base, min, 10);
    assert!(t1 >= t2, "increasing queue depth should reduce timeout");
    assert!(t2 >= t3, "increasing queue depth should reduce timeout");
}

/// A cancelled attempt token prunes its queued item exactly like a
/// dropped response channel. Without this, a disconnected client's request
/// would keep burning a batch slot and worker compute.
#[tokio::test]
async fn collector_must_not_dispatch_items_whose_token_cancelled() {
    let queue = InferenceQueue::new();
    let config = ModelConfig {
        max_queue_size: 10,
        max_batch_size: 1,
        batch_timeout: 0.0,
        adaptive_batching: false,
        min_batch_timeout: 0.0,
        adaptive_queue_threshold: 0,
        health_check_interval: 0.0,
        ..Default::default()
    };
    let outlier = Arc::new(OutlierState::new(1));
    let endpoint = drain_test_endpoint("cancelled-waiter-0");
    let received = spawn_recording_worker(endpoint.clone());
    let client = Arc::new(WorkerZmqClient::new(endpoint));
    queue.register_model("m", "1", &config, vec![], vec![client], outlier, None);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let token = CancellationToken::new();
    let (mut cancelled, cancelled_rx) = hint_item_rx("cancelled", meta_with_headers(&[]));
    cancelled.cancellation = Some(token.clone());
    queue.try_submit("m", "1", cancelled).unwrap();
    token.cancel();
    tokio::time::sleep(Duration::from_millis(150)).await;

    let (live, live_rx) = hint_item_rx("live", meta_with_headers(&[]));
    queue.try_submit("m", "1", live).unwrap();
    tokio::time::timeout(Duration::from_secs(5), live_rx)
        .await
        .expect("live request answered in time")
        .expect("live channel open");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let got = received.lock().unwrap().clone();
    assert!(
        got.iter().any(|u| u == "live"),
        "the live request must be dispatched; received: {got:?}"
    );
    assert!(
        !got.iter().any(|u| u == "cancelled"),
        "a cancelled item must be pruned before dispatch; received: {got:?}"
    );
    assert!(
        cancelled_rx.await.is_err(),
        "the cancelled request's waiter must observe no response"
    );
}

/// The dispatcher fills the request span's worker_id/attempt fields —
/// the transport creates them empty because only the queue knows the final
/// worker and retry index.
#[test]
fn dispatch_records_worker_and_attempt_on_the_request_span() {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tracing::field::Visit;
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

    #[derive(Default)]
    struct Records(HashMap<String, Vec<(String, String)>>);

    struct RecLayer(Arc<Mutex<Records>>);
    struct Visitor(Vec<(String, String)>);

    impl Visit for Visitor {
        fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
            self.0.push((field.name().to_string(), value.to_string()));
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .push((field.name().to_string(), format!("{value:?}")));
        }
    }

    impl<S: tracing::Subscriber> Layer<S> for RecLayer {
        fn on_record(
            &self,
            _id: &tracing::span::Id,
            values: &tracing::span::Record<'_>,
            _ctx: Context<'_, S>,
        ) {
            let mut visitor = Visitor(Vec::new());
            values.record(&mut visitor);
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .0
                .entry("inference".to_string())
                .or_default()
                .extend(visitor.0);
        }
    }

    let records = Arc::new(Mutex::new(Records::default()));
    let recording =
        tracing::Dispatch::new(tracing_subscriber::registry().with(RecLayer(records.clone())));
    // Keep the callsite interest from resolving to NEVER under the
    // process-global subscriber (test_tracing's anti-poisoning pattern).
    testkit::test_tracing::ensure_always_on_subscriber();
    let _anchor = tracing::Dispatch::new(
        tracing_subscriber::registry().with(RecLayer(Arc::new(Mutex::new(Records::default())))),
    );

    std::thread::spawn(move || {
        let _guard = tracing::dispatcher::set_default(&recording);
        let span = tracing::info_span!(
            "inference",
            worker_id = tracing::field::Empty,
            attempt = tracing::field::Empty,
        );
        let (tx, _rx) = oneshot::channel();
        let item = QueueItem {
            uid: "e7".to_string(),
            data: Bytes::new(),
            meta: None,
            response_tx: tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: Some(span.clone()),
            cancellation: None,
            sequence_reservation: None,
        };
        record_dispatch_fields(&item, 2, 3);
    })
    .join()
    .expect("span recording must not panic");

    let records = records.lock().unwrap_or_else(|e| e.into_inner());
    let fields: HashMap<&str, &str> = records
        .0
        .get("inference")
        .expect("the inference span must receive records")
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(fields.get("worker_id"), Some(&"2"));
    assert_eq!(fields.get("attempt"), Some(&"3"));
}

/// In-memory transport used to prove the queue depends only on the
/// `WorkerTransport` port, not on the ZMQ adapter.
#[derive(Default)]
pub(super) struct FakeTransport {
    pub(super) seen: Mutex<Vec<pb::Request>>,
}

impl crate::sealed::Sealed for FakeTransport {}

#[async_trait::async_trait]
impl WorkerTransport for FakeTransport {
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        self.seen.lock().unwrap().push(request.clone());
        Ok(pb::Response {
            uid: request.uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                data: Bytes::from_static(b"ok"),
                status: Some(pb::Status {
                    code: "Ok".to_string(),
                    ..Default::default()
                }),
                status_code: 200,
                ..Default::default()
            })),
            metrics: None,
        })
    }

    async fn send_with_timeout(
        &self,
        request: pb::Request,
        _timeout: Duration,
    ) -> Result<pb::Response, AppError> {
        self.send(request).await
    }

    async fn send_stream(
        &self,
        _request: pb::Request,
        _stream_id: ids::StreamId,
    ) -> Result<mpsc::Receiver<pb::StreamResponse>, AppError> {
        unreachable!("the queue only opens streams through the streaming port")
    }

    fn fail_all(&self, _reason: &str) {}

    fn graceful_cancel_all(&self, _reason: &str, _grace_ms: u32) {}
}

#[tokio::test]
async fn queue_dispatches_through_the_worker_transport_port() {
    let queue = InferenceQueue::new();
    let config = ModelConfig {
        max_queue_size: 10,
        max_batch_size: 1,
        batch_timeout: 0.0,
        adaptive_batching: false,
        min_batch_timeout: 0.0,
        adaptive_queue_threshold: 0,
        health_check_interval: 0.0,
        ..Default::default()
    };
    let transport = Arc::new(FakeTransport::default());
    queue.register_model(
        "port",
        "1",
        &config,
        vec![],
        vec![transport.clone()],
        Arc::new(OutlierState::new(1)),
        None,
    );

    let (item, rx) = hint_item_rx("port-uid", meta_with_headers(&[]));
    queue.try_submit("port", "1", item).unwrap();

    let response = tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .expect("queued request must be dispatched")
        .expect("response channel must stay open");
    assert_eq!(response.uid, "port-uid");
    assert_eq!(
        transport.seen.lock().unwrap().len(),
        1,
        "the fake transport must receive exactly one dispatch"
    );
}

/// A single-worker version whose only slot is claimed for rolling recycle has
/// no replacement yet. New work must NOT be sent into the draining/stopped
/// PAIR process (the send would hang until the 300s transport backstop); the
/// dispatcher waits for the bounded replacement window and then fails the
/// request fast with the retryable 503 convention.
#[tokio::test]
async fn single_worker_recycling_defers_new_batch_instead_of_sending_to_dying_process() {
    let transport = Arc::new(FakeTransport::default());
    let dispatch = Arc::new(test_dispatch(vec![transport.clone()], "recycle_defer"));
    assert!(
        dispatch.outlier.claim_recycle(0),
        "setup: slot claimed for rolling recycle"
    );
    let inflight = mk_inflight(&[0]);
    let (item, rx) = wire_item("recycle-defer-u1");

    // The request_timeout also bounds the replacement wait (the client budget).
    send_batch_with_retry(
        vec![item],
        &dispatch,
        &inflight,
        Duration::from_millis(150),
        0,
    )
    .await;

    assert!(
        transport.seen.lock().unwrap().is_empty(),
        "the batch must not enter the recycling slot's old process"
    );
    let resp = tokio::time::timeout(Duration::from_secs(1), rx)
        .await
        .expect("deadline expiry must answer the waiter")
        .expect("response channel must be answered");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => {
            assert_eq!(
                s.status_code, 503,
                "a slot that cannot be replaced before the deadline must fail fast/retryable"
            );
        }
        other => panic!("expected Single, got {other:?}"),
    }
}

/// While the recycle claim is held, dispatch waits; once `reset` marks the
/// replacement ready it resumes and the request lands on the new process
/// without ever touching the draining one.
#[tokio::test]
async fn single_worker_recycle_wait_resumes_when_replacement_is_ready() {
    let transport = Arc::new(FakeTransport::default());
    let dispatch = Arc::new(test_dispatch(vec![transport.clone()], "recycle_wake"));
    assert!(dispatch.outlier.claim_recycle(0));
    let inflight = mk_inflight(&[0]);
    let (item, rx) = wire_item("recycle-wake-u1");

    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        send_batch_with_retry(
            vec![item],
            &task_dispatch,
            &task_inflight,
            Duration::from_secs(5),
            0,
        )
        .await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        transport.seen.lock().unwrap().is_empty(),
        "dispatch must wait while the slot is recycling"
    );

    // Replacement up: the recycle claim clears and the slot is routable again.
    dispatch.outlier.reset(0);

    let resp = tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .expect("waiting request must resume after the replacement is ready")
        .expect("response channel must be answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ),
        "the request must be served by the replacement"
    );
    task.await.expect("dispatch task must not panic");
    assert_eq!(
        transport.seen.lock().unwrap().len(),
        1,
        "exactly one dispatch, only after the replacement was ready"
    );
}

/// Respawn failure integration: the failed replacement leaves the slot dead
/// (process.rs marks it when the old process is gone). A waiter on the
/// recycle claim must observe `all_dead` and fail fast rather than park until
/// the replacement window elapses.
#[tokio::test]
async fn single_worker_recycle_failure_fails_waiters_fast_when_slot_is_dead() {
    let transport = Arc::new(FakeTransport::default());
    let dispatch = Arc::new(test_dispatch(vec![transport.clone()], "recycle_dead"));
    assert!(dispatch.outlier.claim_recycle(0));
    let inflight = mk_inflight(&[0]);
    let (item, rx) = wire_item("recycle-dead-u1");

    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        send_batch_with_retry(
            vec![item],
            &task_dispatch,
            &task_inflight,
            Duration::from_secs(5),
            0,
        )
        .await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(transport.seen.lock().unwrap().is_empty());

    // What a failed graceful respawn leaves behind after the old process is
    // reaped: the claim is released, the slot is ejected for visibility, and
    // the process is marked dead (no peer can ever reply on the reused PAIR).
    dispatch.outlier.release_recycle(0);
    dispatch.outlier.mark_dead(0);

    let resp = tokio::time::timeout(Duration::from_secs(1), rx)
        .await
        .expect("all-dead must fail the waiter fast, not wait out the window")
        .expect("response channel must be answered");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => assert_eq!(s.status_code, 503),
        other => panic!("expected Single, got {other:?}"),
    }
    assert!(transport.seen.lock().unwrap().is_empty());
    task.await.expect("dispatch task must not panic");
}

/// Replies like a batching worker: a Single request gets a Single response,
/// a Batch request gets a Batch response with one item per request uid. Every
/// response carries the same batch-level aggregate metrics (what a real
/// worker reports once per batch via `collect_metrics`).
#[derive(Default)]
pub(super) struct BatchResponseTransport {
    pub(super) seen: Mutex<Vec<pb::Request>>,
}

impl crate::sealed::Sealed for BatchResponseTransport {}

#[async_trait::async_trait]
impl WorkerTransport for BatchResponseTransport {
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        self.seen.lock().unwrap().push(request.clone());
        let ok_status = pb::Status {
            code: "Ok".to_string(),
            ..Default::default()
        };
        let aggregate = Some(pb::Metrics {
            tokens_generated: 5,
            ..Default::default()
        });
        match request.payload {
            Some(pb::request::Payload::Batch(batch)) => {
                let items = batch
                    .items
                    .into_iter()
                    .map(|item| pb::BatchItemResponse {
                        uid: item.uid,
                        data: Bytes::from_static(b"ok"),
                        status: Some(ok_status.clone()),
                        status_code: 200,
                        ..Default::default()
                    })
                    .collect();
                Ok(pb::Response {
                    uid: request.uid,
                    payload: Some(pb::response::Payload::Batch(pb::BatchResponse {
                        items,
                        ..Default::default()
                    })),
                    metrics: aggregate,
                })
            }
            _ => Ok(pb::Response {
                uid: request.uid,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    data: Bytes::from_static(b"ok"),
                    status: Some(ok_status),
                    status_code: 200,
                    ..Default::default()
                })),
                metrics: aggregate,
            }),
        }
    }

    async fn send_with_timeout(
        &self,
        request: pb::Request,
        _timeout: Duration,
    ) -> Result<pb::Response, AppError> {
        self.send(request).await
    }

    async fn send_stream(
        &self,
        _request: pb::Request,
        _stream_id: ids::StreamId,
    ) -> Result<mpsc::Receiver<pb::StreamResponse>, AppError> {
        unreachable!("the queue only opens streams through the streaming port")
    }

    fn fail_all(&self, _reason: &str) {}

    fn graceful_cancel_all(&self, _reason: &str, _grace_ms: u32) {}
}

pub(super) fn test_dispatch(
    zmq_clients: Vec<Arc<dyn WorkerTransport>>,
    model_name: &str,
) -> BatchDispatch {
    BatchDispatch {
        zmq_clients,
        outlier: Arc::new(OutlierState::new(1)),
        model_name: model_name.to_string(),
        version: "1".to_string(),
        respawn_tx: None,
        budgets: vec![],
        recycle_drain_timeout: Duration::from_secs(1),
        recycle_stream_drain_timeout: Duration::from_secs(1),
        recycle_stream_grace: Duration::ZERO,
        replacement_wait_timeout: Duration::from_secs(5),
        sequence_registry: Arc::new(SequenceRegistry::new(Duration::from_secs(60), 1024)),
        balance: BalanceConfig::default(),
        queue_timeout: Duration::ZERO,
        queue_timeout_action: crate::config::QueueTimeoutAction::Delay,
    }
}

/// Like [`test_dispatch`] but with a caller-owned outlier state (tests that
/// mark the slot dead or claim a recycle need to keep the handle).
pub(super) fn test_dispatch_outlier(
    zmq_clients: Vec<Arc<dyn WorkerTransport>>,
    model_name: &str,
    outlier: Arc<OutlierState>,
) -> BatchDispatch {
    BatchDispatch {
        outlier,
        ..test_dispatch(zmq_clients, model_name)
    }
}

pub(super) fn wire_item(uid: &str) -> (QueueItem, oneshot::Receiver<pb::Response>) {
    let (tx, rx) = oneshot::channel();
    let body = Bytes::from_static(b"body");
    (
        QueueItem {
            uid: uid.to_string(),
            data: body.clone(),
            meta: Some(Arc::new(pb::RequestMeta {
                request_id: uid.to_string(),
                payload: body,
                ..Default::default()
            })),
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

// ----- queue_timeout REJECT at the dispatch-side waits -----

/// While the only slot is recycling, an item that ages past queue_timeout
/// mid-wait is rejected individually; its fresh batchmate is neither failed
/// nor reordered — it is served once the replacement is ready.
#[tokio::test]
async fn queue_timeout_reject_in_replacement_wait_keeps_fresh_batchmates() {
    let transport = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![transport.clone()], "qt_repl_mix");
    dispatch.queue_timeout = Duration::from_millis(150);
    dispatch.queue_timeout_action = crate::config::QueueTimeoutAction::Reject;
    let dispatch = Arc::new(dispatch);
    assert!(dispatch.outlier.claim_recycle(0));
    let inflight = mk_inflight(&[0]);

    // Aged 60ms: fresh at dispatch entry, expires 90ms into the wait.
    let (mut aging, aging_rx) = wire_item("qt-rm-old");
    aging.enqueued_at = Instant::now() - Duration::from_millis(60);
    let (fresh, fresh_rx) = wire_item("qt-rm-fresh");
    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        send_batch_with_retry(
            vec![aging, fresh],
            &task_dispatch,
            &task_inflight,
            Duration::from_secs(30),
            0,
        )
        .await;
    });

    let resp = tokio::time::timeout(Duration::from_secs(3), aging_rx)
        .await
        .expect("the aging item must be rejected at its queue deadline")
        .expect("response channel must be answered");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => {
            assert_eq!(s.status.unwrap().message, "503");
        }
        other => panic!("expected Single, got {other:?}"),
    }
    assert!(
        transport.seen.lock().unwrap().is_empty(),
        "the recycling slot must not serve anything"
    );

    // Replacement up: the fresh batchmate resumes and is served.
    dispatch.outlier.reset(0);
    let resp = tokio::time::timeout(Duration::from_secs(3), fresh_rx)
        .await
        .expect("the fresh item must be served after the replacement is ready")
        .expect("response channel must be answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ),
        "the fresh batchmate must not be failed with the expired one"
    );
    task.await.expect("dispatch task must not panic");
    let seen = transport.seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "exactly the fresh item is dispatched");
    assert_eq!(seen[0].uid, "qt-rm-fresh");
}

/// Worker-level failure after a fixed delay: lets a first execution attempt
/// outlast queue_timeout so the retry can be observed.
struct SlowFailTransport {
    delay: Duration,
    seen: Mutex<Vec<pb::Request>>,
}

impl crate::sealed::Sealed for SlowFailTransport {}

#[async_trait::async_trait]
impl WorkerTransport for SlowFailTransport {
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        tokio::time::sleep(self.delay).await;
        self.seen.lock().unwrap().push(request.clone());
        Ok(pb::Response {
            uid: request.uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                status: Some(pb::Status {
                    code: "Error".to_string(),
                    message: "boom".to_string(),
                }),
                status_code: 500,
                ..Default::default()
            })),
            metrics: None,
        })
    }

    async fn send_with_timeout(
        &self,
        request: pb::Request,
        _timeout: Duration,
    ) -> Result<pb::Response, AppError> {
        self.send(request).await
    }

    async fn send_stream(
        &self,
        _request: pb::Request,
        _stream_id: ids::StreamId,
    ) -> Result<mpsc::Receiver<pb::StreamResponse>, AppError> {
        unreachable!("the queue only opens streams through the streaming port")
    }

    fn fail_all(&self, _reason: &str) {}

    fn graceful_cancel_all(&self, _reason: &str, _grace_ms: u32) {}
}

/// queue_timeout governs only the pre-execution wait: an item that ages past
/// it DURING its first execution attempt (the slow worker held it longer
/// than queue_timeout) must still be retried and served — request_timeout
/// and the retry policy own the post-attempt phase.
#[tokio::test]
async fn retry_after_execution_attempt_ignores_queue_timeout() {
    let slow = Arc::new(SlowFailTransport {
        delay: Duration::from_millis(120),
        seen: Mutex::new(Vec::new()),
    });
    let ok = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![slow.clone(), ok.clone()], "qt_retry");
    dispatch.queue_timeout = Duration::from_millis(50);
    dispatch.queue_timeout_action = crate::config::QueueTimeoutAction::Reject;
    let dispatch = Arc::new(dispatch);
    let inflight = mk_inflight(&[0, 0]);

    // Pinned to worker 0 so the first attempt deterministically hits the
    // slow-failing transport; the retry must exclude it and land on worker 1.
    let (item, rx) = hint_item_rx(
        "qt-retry-1",
        meta_with_headers(&[("x-lite-worker-id", "0")]),
    );
    send_batch_with_retry(vec![item], &dispatch, &inflight, Duration::from_secs(30), 2).await;

    let resp = tokio::time::timeout(Duration::from_secs(3), rx)
        .await
        .expect("the retry must answer")
        .expect("response channel must be answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ),
        "an item past queue_timeout after an execution attempt must still be retried"
    );
    assert_eq!(
        slow.seen.lock().unwrap().len(),
        1,
        "the pinned first attempt hits the slow worker"
    );
    assert_eq!(
        ok.seen.lock().unwrap().len(),
        1,
        "the retry lands on the healthy worker"
    );
}

/// The response-level metrics on a BatchResponse are a batch-level aggregate
/// (one `collect_metrics` per batch on the worker). They must be recorded
/// exactly once per batch — recording them per delivered item overcounts by
/// the batch size (3 items × 5 tokens = 15).
#[tokio::test]
#[serial_test::serial(custom_metrics)]
async fn batch_aggregate_metrics_are_recorded_once_not_per_item() {
    let transport = Arc::new(BatchResponseTransport::default());
    let dispatch = test_dispatch(vec![transport.clone()], "batch_metrics_once");
    let inflight = mk_inflight(&[0]);
    let (i1, r1) = wire_item("bm-u1");
    let (i2, r2) = wire_item("bm-u2");
    let (i3, r3) = wire_item("bm-u3");
    let mut batch = vec![i1, i2, i3];

    do_send_batch(
        &mut batch,
        &dispatch,
        &inflight,
        Duration::from_secs(5),
        &[],
        0,
    )
    .await
    .expect("batch dispatch succeeds");

    // Every waiter receives its own response; the aggregate must not ride
    // any of them (each waiter records whatever its response carries).
    for rx in [r1, r2, r3] {
        let resp = rx.await.expect("waiter receives its item response");
        assert!(
            resp.metrics.is_none(),
            "per-item responses must not carry the batch aggregate"
        );
    }
    assert!(batch.is_empty(), "a delivered batch drains its items");

    let output = crate::metrics::prometheus::gather_metrics();
    let series = output
        .lines()
        .find(|l| {
            l.starts_with("liteserver_tokens_generated_total")
                && l.contains("model=\"batch_metrics_once\"")
        })
        .unwrap_or_else(|| panic!("tokens_generated series must exist:\n{output}"));
    assert!(
        series.trim_end().ends_with(" 5"),
        "the batch aggregate (5 tokens) must be recorded exactly once, got: {series}"
    );
}

/// A genuine Single response (batch of one) keeps its metrics on the
/// response: the single waiter records them — dispatch must not record and
/// must not strip them.
#[tokio::test]
#[serial_test::serial(custom_metrics)]
async fn single_response_metrics_still_reach_the_waiter() {
    let transport = Arc::new(BatchResponseTransport::default());
    let dispatch = test_dispatch(vec![transport.clone()], "single_metrics_waiter");
    let inflight = mk_inflight(&[0]);
    let (item, rx) = wire_item("sm-u1");
    let mut batch = vec![item];

    do_send_batch(
        &mut batch,
        &dispatch,
        &inflight,
        Duration::from_secs(5),
        &[],
        0,
    )
    .await
    .expect("single dispatch succeeds");

    let resp = rx.await.expect("waiter receives the response");
    assert_eq!(
        resp.metrics.as_ref().map(|m| m.tokens_generated),
        Some(5),
        "a Single response keeps its own metrics for the waiter to record"
    );

    let output = crate::metrics::prometheus::gather_metrics();
    assert!(
        !output.lines().any(|l| {
            l.starts_with("liteserver_tokens_generated_total")
                && l.contains("model=\"single_metrics_waiter\"")
        }),
        "dispatch must not record single-response metrics; the waiter owns them"
    );
}

// --- QueueError display/source contract ---

/// The Display text is part of the adapter contract (gRPC Status messages
/// and log details render from it) — pin every variant byte-for-byte.
#[test]
fn queue_error_display_text_is_stable() {
    assert_eq!(QueueError::Closed.to_string(), "queue closed");
    assert_eq!(
        QueueError::NotFound.to_string(),
        "queue not found for model"
    );
    assert_eq!(QueueError::Full.to_string(), "queue full");
    assert_eq!(
        QueueError::InvalidWorker {
            detail: "pin 3 out of range".to_string()
        }
        .to_string(),
        "invalid direct worker pin: pin 3 out of range"
    );
    assert_eq!(
        QueueError::NoLiveWorkers {
            detail: "all workers for m 1 have exited".to_string()
        }
        .to_string(),
        "all workers for m 1 have exited"
    );
}

/// QueueError is a leaf error: no variant carries an underlying cause.
#[test]
fn queue_error_has_no_source() {
    use std::error::Error;
    for err in [
        QueueError::Closed,
        QueueError::NotFound,
        QueueError::Full,
        QueueError::InvalidWorker {
            detail: "d".to_string(),
        },
        QueueError::NoLiveWorkers {
            detail: "d".to_string(),
        },
    ] {
        assert!(err.source().is_none(), "{err:?}");
    }
}

// --- Wire payload dedup: the body crosses the worker wire exactly once ---

use prost::Message as _;

/// A non-periodic byte pattern so an occurrence count of the whole body
/// inside the encoded request cannot be confused by self-overlap. The seed
/// differs per body so no body is a prefix of another.
fn wire_body(len: usize) -> Bytes {
    let mut buf = vec![0u8; len];
    let mut x: u32 = 0x9E37_79B9 ^ (len as u32);
    for b in buf.iter_mut() {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = (x & 0xFF) as u8;
    }
    Bytes::from(buf)
}

/// Count non-overlapping occurrences of `needle` in `haystack`.
fn occurrences(haystack: &[u8], needle: &[u8]) -> usize {
    if needle.is_empty() || haystack.len() < needle.len() {
        return 0;
    }
    haystack
        .windows(needle.len())
        .filter(|w| *w == needle)
        .count()
}

fn wire_item_with_body(uid: &str, body: Bytes) -> (QueueItem, oneshot::Receiver<pb::Response>) {
    let (tx, rx) = oneshot::channel();
    (
        QueueItem {
            uid: uid.to_string(),
            data: body.clone(),
            meta: Some(Arc::new(pb::RequestMeta {
                request_id: uid.to_string(),
                client_ip: "10.0.0.7".to_string(),
                headers: [("x-custom".to_string(), "value".to_string())]
                    .into_iter()
                    .collect(),
                payload: body,
                ..Default::default()
            })),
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

/// Single dispatch: `RequestMeta.payload` is a local carrier between the
/// transport and the queue, but the outgoing wire request must carry the
/// body only in `Single.data` — no worker reads the meta payload.
#[tokio::test]
async fn single_dispatch_sends_the_body_exactly_once() {
    let body = wire_body(1024 * 1024);
    let transport = Arc::new(BatchResponseTransport::default());
    let dispatch = test_dispatch(vec![transport.clone()], "wire_single_once");
    let inflight = mk_inflight(&[0]);
    let (item, mut rx) = wire_item_with_body("ws-1", body.clone());
    let mut batch = vec![item];

    do_send_batch(
        &mut batch,
        &dispatch,
        &inflight,
        Duration::from_secs(5),
        &[],
        0,
    )
    .await
    .expect("single dispatch succeeds");
    rx.try_recv().expect("waiter receives its response");

    let seen = transport.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let req = &seen[0];
    let meta = req.meta.as_ref().expect("wire request carries meta");
    assert!(
        meta.payload.is_empty(),
        "the legacy meta payload must be stripped at the wire boundary"
    );
    // Meta fields other than the payload are preserved.
    assert_eq!(meta.request_id, "ws-1");
    assert_eq!(meta.client_ip, "10.0.0.7");
    assert_eq!(
        meta.headers.get("x-custom").map(String::as_str),
        Some("value")
    );
    let Some(pb::request::Payload::Single(single)) = &req.payload else {
        panic!("expected Single payload");
    };
    assert_eq!(single.data, body, "Single.data keeps the full body");
    assert_eq!(
        occurrences(&req.encode_to_vec(), &body),
        1,
        "the encoded wire request must contain the body exactly once"
    );
}

/// Batch dispatch: the shared batch meta (from the first item) must not
/// duplicate that item's body either — each body crosses the wire exactly
/// once inside its own `BatchItem.data`.
#[tokio::test]
async fn batch_dispatch_sends_each_body_exactly_once() {
    let bodies: Vec<Bytes> = (0..3).map(|i| wire_body(256 * 1024 + i)).collect();
    let transport = Arc::new(BatchResponseTransport::default());
    let dispatch = test_dispatch(vec![transport.clone()], "wire_batch_once");
    let inflight = mk_inflight(&[0]);
    let mut receivers = Vec::new();
    let mut batch = Vec::new();
    for (i, body) in bodies.iter().enumerate() {
        let (item, rx) = wire_item_with_body(&format!("wb-{i}"), body.clone());
        batch.push(item);
        receivers.push(rx);
    }

    do_send_batch(
        &mut batch,
        &dispatch,
        &inflight,
        Duration::from_secs(5),
        &[],
        0,
    )
    .await
    .expect("batch dispatch succeeds");
    for mut rx in receivers {
        rx.try_recv().expect("waiter receives its item response");
    }

    let seen = transport.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let req = &seen[0];
    let meta = req.meta.as_ref().expect("batch request carries meta");
    assert!(
        meta.payload.is_empty(),
        "the shared batch meta must not duplicate the first item's body"
    );
    assert_eq!(meta.request_id, "wb-0");
    let Some(pb::request::Payload::Batch(batch_req)) = &req.payload else {
        panic!("expected Batch payload");
    };
    assert_eq!(batch_req.items.len(), 3);
    for (i, body) in bodies.iter().enumerate() {
        assert_eq!(batch_req.items[i].data, *body);
        assert_eq!(
            occurrences(&req.encode_to_vec(), body),
            1,
            "body {i} must appear exactly once on the wire"
        );
    }
}

/// The KServe `parameters.priority` mapping lands on the queue's lower-only
/// client range: default traffic (no header) dispatches first, and larger
/// Triton priorities (mapped to strictly smaller internal values) queue
/// strictly behind smaller ones.
#[tokio::test]
async fn kserve_mapped_priorities_queue_behind_default_traffic() {
    let (tx, rx) = priority_channel(8);
    let default = hint_item("default", meta_with_headers(&[]));
    let triton_p2 = hint_item("triton-2", meta_with_headers(&[("x-lite-priority", "-1")]));
    let triton_p3 = hint_item("triton-3", meta_with_headers(&[("x-lite-priority", "-2")]));
    let p0 = item_priority(&default);
    let p2 = item_priority(&triton_p2);
    let p3 = item_priority(&triton_p3);
    assert!(
        p0 > p2 && p2 > p3,
        "mapped values must strictly decrease: {p0} {p2} {p3}"
    );
    tx.try_send(triton_p3, p3).unwrap();
    tx.try_send(triton_p2, p2).unwrap();
    tx.try_send(default, p0).unwrap();
    assert_eq!(rx.recv().await.unwrap().uid, "default");
    assert_eq!(rx.recv().await.unwrap().uid, "triton-2");
    assert_eq!(rx.recv().await.unwrap().uid, "triton-3");
}

/// A successful rolling-recycle signal records the recycle counter with the
/// closed "rolling_recycle" reason, so operators can alert on churn.
#[tokio::test]
async fn rolling_recycle_records_counter_and_signals_respawn() {
    let transport = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![transport], "recycle_metric");
    let (tx, mut rx) = mpsc::unbounded_channel();
    dispatch.respawn_tx = Some(tx);
    let dispatch = Arc::new(dispatch);
    let counter = || {
        crate::metrics::prometheus::WORKER_RECYCLES_TOTAL
            .with_label_values(&["recycle_metric", "1", "rolling_recycle"])
            .get()
    };
    let before = counter();

    crate::inference_queue::recycle::recycle_worker(
        dispatch.clone(),
        Arc::new(AtomicUsize::new(0)),
        0,
    )
    .await;

    let signal = rx.try_recv().expect("recycle must signal a respawn");
    assert_eq!(signal.reason, "rolling_recycle");
    assert!(signal.graceful);
    assert_eq!(
        counter(),
        before + 1.0,
        "the recycle counter must advance once"
    );
}
