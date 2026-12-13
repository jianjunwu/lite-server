//! Graceful-drain and submit/drain interleaving regressions.
//!
//! Split out of the inline `inference_queue` test module to keep the parent
//! file under the size ratchet. The helpers are `pub(super)` because the rest
//! of the queue tests also build workers on these endpoints.

use super::super::submit_gate;
use super::*;

// ===== Graceful drain tests =====

/// Spawn a PAIR-socket worker that answers every unary request with a
/// Single Error carrying the given numeric `status_code` — a
/// deterministic request-level failure (e.g. the model rejected a
/// malformed payload with BadRequestError).
pub(super) fn spawn_status_code_worker(
    endpoint: String,
    status_code: i32,
) -> std::thread::JoinHandle<()> {
    use prost::Message;
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let resp = pb::Response {
                uid: req.uid,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    error_origin: None,
                    status: Some(pb::Status {
                        code: "Error".to_string(),
                        message: "bad request".to_string(),
                    }),
                    status_code,
                    ..Default::default()
                })),
                ..Default::default()
            };
            if s.send(resp.encode_to_vec(), 0).is_err() {
                return;
            }
        }
    })
}

/// An exhausted worker request timeout (retries exhausted) must deliver the
/// structured 504 single — the same numeric-status convention as
/// `no_routable_worker`'s 503 — so both transports render an explicit
/// failure (HTTP 504 / gRPC DeadlineExceeded). A bare synthesized status
/// of "Timeout" is not recognized by `WorkerResponseStatus` and used to
/// fall into the transports' success branch (HTTP 200 `{}` / gRPC OK).
#[tokio::test]
async fn request_timeout_after_retries_carries_structured_504() {
    let endpoint = drain_test_endpoint("timeout-504");
    let _worker = spawn_silent_worker(endpoint.clone());

    let queue = InferenceQueue::new();
    let config = ModelConfig {
        max_queue_size: 10,
        max_batch_size: 1,
        batch_timeout: 0.0,
        adaptive_batching: false,
        min_batch_timeout: 0.0,
        adaptive_queue_threshold: 0,
        health_check_interval: 0.0,
        request_timeout: 0.2,
        max_retries: 0,
        ..Default::default()
    };
    let outlier = Arc::new(OutlierState::new(1));
    let client = Arc::new(WorkerZmqClient::new(endpoint));
    queue.register_model("m", "1", &config, vec![], vec![client], outlier, None);
    // Let the PAIR connect establish.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (item, rx) = hint_item_rx("to", meta_with_headers(&[]));
    queue.try_submit("m", "1", item).unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .expect("response in time")
        .expect("channel open");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => {
            assert_eq!(
                s.status_code, 504,
                "an exhausted request_timeout must surface as 504"
            );
            let st = s.status.as_ref().expect("status");
            assert_eq!(
                st.code, "Error",
                "status must be the recognized error label"
            );
            assert_eq!(
                st.message, "504",
                "message must carry the numeric status both transports parse"
            );
        }
        other => panic!("expected Single, got {other:?}"),
    }
}

pub(super) fn drain_test_endpoint(name: &str) -> String {
    #[cfg(unix)]
    {
        format!(
            "ipc://{}",
            std::env::temp_dir()
                .join(format!(
                    "lite-server-dq-{}-{}.sock",
                    name,
                    std::process::id()
                ))
                .display()
        )
    }
    #[cfg(windows)]
    {
        format!("tcp://127.0.0.1:{}", 34000 + std::process::id() % 1000)
    }
}

/// Spawn a PAIR-socket worker that answers every unary request with an
/// empty Single response after `delay` (simulating in-flight work).
pub(super) fn spawn_echo_worker(endpoint: String, delay: Duration) -> std::thread::JoinHandle<()> {
    use prost::Message;
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            std::thread::sleep(delay);
            let resp = pb::Response {
                uid: req.uid,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    error_origin: None,
                    data: Bytes::new(),
                    ..Default::default()
                })),
                ..Default::default()
            };
            if s.send(resp.encode_to_vec(), 0).is_err() {
                return;
            }
        }
    })
}

#[tokio::test]
async fn test_begin_drain_rejects_new_but_completes_inflight() {
    let endpoint = drain_test_endpoint("drain");
    let _worker = spawn_echo_worker(endpoint.clone(), Duration::from_millis(300));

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
    let client = Arc::new(WorkerZmqClient::new(endpoint));
    queue.register_model("m", "1", &config, vec![], vec![client], outlier, None);
    // Let the PAIR connect establish.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Submit a request; the echo worker holds it ~300ms.
    let (resp_tx, resp_rx) = oneshot::channel();
    queue
        .try_submit(
            "m",
            "1",
            QueueItem {
                uid: "inflight".to_string(),
                data: Bytes::new(),
                meta: None,
                response_tx: resp_tx,
                inflight_guard: None,
                enqueued_at: Instant::now(),
                is_warmup: false,
                queue_depth_guard: None,
                request_span: None,
                cancellation: None,
                sequence_reservation: None,
            },
        )
        .unwrap();

    // Drain: new submissions are rejected immediately...
    let drain = queue.begin_drain("m", "1").expect("queue must exist");
    let (late_tx, _late_rx) = oneshot::channel();
    let err = queue
        .try_submit(
            "m",
            "1",
            QueueItem {
                uid: "late".to_string(),
                data: Bytes::new(),
                meta: None,
                response_tx: late_tx,
                inflight_guard: None,
                enqueued_at: Instant::now(),
                is_warmup: false,
                queue_depth_guard: None,
                request_span: None,
                cancellation: None,
                sequence_reservation: None,
            },
        )
        .unwrap_err();
    assert!(matches!(err, QueueError::NotFound));

    // ...while the in-flight request still gets its real response.
    tokio::time::timeout(Duration::from_secs(5), drain.wait_idle())
        .await
        .expect("in-flight request must drain");
    let resp = tokio::time::timeout(Duration::from_secs(1), resp_rx)
        .await
        .expect("response must arrive promptly after drain")
        .expect("in-flight response channel must not be dropped");
    assert!(matches!(
        resp.payload,
        Some(pb::response::Payload::Single(_))
    ));
    drain.abort();
}

/// A request whose `try_submit` has already selected the queue must be
/// counted before `begin_drain` can observe the version as idle. The gate
/// pauses `try_submit` right after it takes the entry (and, after the fix,
/// after counting), making the interleaving deterministic: if counting
/// happened after the entry guard was released, `begin_drain` + `wait_idle`
/// would return while the request is still queued/dispatching.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn begin_drain_waits_for_a_submission_that_already_selected_the_queue() {
    let endpoint = drain_test_endpoint("drain-submit-race");
    let _worker = spawn_tagged_worker(endpoint.clone(), b"w".to_vec());

    let queue = Arc::new(InferenceQueue::new());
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
    let client = Arc::new(WorkerZmqClient::new(endpoint));
    queue.register_model("m", "1", &config, vec![], vec![client], outlier, None);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let gate = submit_gate::Gate::new();
    let (item, rx) = hint_item_rx("race", meta_with_headers(&[]));
    let submit_queue = queue.clone();
    let submit_gate = gate.clone();
    let submit = tokio::task::spawn_blocking(move || {
        submit_gate.arm();
        submit_queue.try_submit("m", "1", item)
    });

    let wait_reached = {
        let gate = gate.clone();
        tokio::task::spawn_blocking(move || gate.wait_reached())
    };
    tokio::time::timeout(Duration::from_secs(2), wait_reached)
        .await
        .expect("try_submit must reach the gate")
        .expect("gate waiter must not panic");

    // The submit thread sits between "selected the queue" and "enqueued
    // the item". Drain must not declare the model idle in that window.
    let drain = queue.begin_drain("m", "1").expect("queue must exist");
    let waiter = tokio::spawn(async move { drain.wait_idle().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Always release the paused submit before asserting: a panicking test
    // would otherwise leave the blocking task parked and hang runtime
    // teardown.
    let idle_while_submit_paused = waiter.is_finished();
    gate.release();
    assert!(
        !idle_while_submit_paused,
        "wait_idle must still observe the accepted request; it returned while the \
         submitting thread had already taken the queue entry"
    );

    tokio::time::timeout(Duration::from_secs(2), submit)
        .await
        .expect("try_submit must finish after release")
        .expect("submit task must not panic")
        .expect("submission must be accepted by the still-draining collector");

    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("the accepted request must finish draining")
        .expect("drain waiter must not panic");
    rx.await.expect("accepted request receives its response");
}

#[tokio::test]
async fn test_begin_drain_idle_queue_drains_immediately() {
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
    let outlier = Arc::new(OutlierState::new(0));
    queue.register_model("m", "1", &config, vec![], vec![], outlier, None);

    let drain = queue.begin_drain("m", "1").expect("queue must exist");
    tokio::time::timeout(Duration::from_millis(500), drain.wait_idle())
        .await
        .expect("idle queue must drain immediately");

    // Draining an unknown version yields no handle.
    assert!(queue.begin_drain("m", "2").is_none());
    drain.abort();
}

#[tokio::test]
async fn test_drain_abort_stops_collector() {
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

    let outlier = Arc::new(OutlierState::new(0));
    queue.register_model("test_model", "1", &config, vec![], vec![], outlier, None);
    let handle = queue
        .queues
        .get(&model_version_key("test_model", "1"))
        .unwrap()
        .collector
        .clone();
    assert!(!handle.is_finished());

    let drain = queue
        .begin_drain("test_model", "1")
        .expect("queue must exist");
    drain.abort();

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        handle.is_finished(),
        "collector should be aborted after drain abort"
    );
}

// ===== queue_timeout REJECT coverage of the full pre-execution wait =====

use super::extra::{test_dispatch, wire_item, BatchResponseTransport, FakeTransport};

/// queue_timeout REJECT must cover the batch-buffering wait: a lone request
/// buffered under a batch_timeout far above queue_timeout is rejected at its
/// queue deadline (503), not executed after the full batch_timeout.
#[tokio::test]
async fn queue_timeout_reject_covers_batch_buffering() {
    let transport = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![transport.clone()], "qt_buf");
    dispatch.queue_timeout = Duration::from_millis(150);
    dispatch.queue_timeout_action = crate::config::QueueTimeoutAction::Reject;
    let (tx, rx) = priority_channel(8);
    let collector = tokio::spawn(batch_collector(
        rx,
        BatchTunables {
            max_batch_size: 4,
            base_timeout: Duration::from_secs(5),
            adaptive: false,
            min_timeout: Duration::ZERO,
            queue_threshold: 0,
            request_timeout: Duration::from_secs(30),
            max_retries: 0,
        },
        Arc::new(dispatch),
        mk_inflight(&[0]),
    ));

    let (item, resp_rx) = wire_item("qt-buf-1");
    tx.try_send(item, 0).unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(2), resp_rx)
        .await
        .expect("reject must arrive at the queue deadline, not after the 5s batch_timeout")
        .expect("response channel must be answered");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => {
            assert_eq!(s.status.unwrap().message, "503");
        }
        other => panic!("expected Single, got {other:?}"),
    }
    assert!(
        transport.seen.lock().unwrap().is_empty(),
        "an aged-out request must never reach the worker"
    );

    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(1), collector).await;
}

/// queue_timeout REJECT must cover the replacement-worker wait: while the
/// only slot is claimed for rolling recycle, a request aged past
/// queue_timeout is rejected at that deadline, not parked until the
/// replacement window elapses.
#[tokio::test]
async fn queue_timeout_reject_covers_replacement_wait() {
    let transport = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![transport.clone()], "qt_repl");
    dispatch.queue_timeout = Duration::from_millis(150);
    dispatch.queue_timeout_action = crate::config::QueueTimeoutAction::Reject;
    assert!(
        dispatch.outlier.claim_recycle(0),
        "setup: the only slot is claimed for rolling recycle"
    );
    let (tx, rx) = priority_channel(8);
    let collector = tokio::spawn(batch_collector(
        rx,
        BatchTunables {
            max_batch_size: 1,
            base_timeout: Duration::ZERO,
            adaptive: false,
            min_timeout: Duration::ZERO,
            queue_threshold: 0,
            request_timeout: Duration::from_secs(30),
            max_retries: 0,
        },
        Arc::new(dispatch),
        mk_inflight(&[0]),
    ));

    let (item, resp_rx) = wire_item("qt-repl-1");
    tx.try_send(item, 0).unwrap();
    let resp = tokio::time::timeout(Duration::from_secs(2), resp_rx)
        .await
        .expect("reject must arrive at the queue deadline, not after the replacement wait")
        .expect("response channel must be answered");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => {
            assert_eq!(s.status.unwrap().message, "503");
        }
        other => panic!("expected Single, got {other:?}"),
    }
    assert!(
        transport.seen.lock().unwrap().is_empty(),
        "an aged-out request must never reach the recycling slot"
    );

    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(1), collector).await;
}

/// Expired items are rejected one by one: in a batch buffered past one
/// item's queue deadline, only that item fails (503); the survivors keep
/// their order and are dispatched as a batch.
#[tokio::test]
async fn queue_timeout_reject_expired_only_and_preserves_order() {
    let transport = Arc::new(BatchResponseTransport::default());
    let mut dispatch = test_dispatch(vec![transport.clone()], "qt_partial");
    dispatch.queue_timeout = Duration::from_millis(100);
    dispatch.queue_timeout_action = crate::config::QueueTimeoutAction::Reject;
    let dispatch = Arc::new(dispatch);
    let inflight = mk_inflight(&[0]);

    let (i1, r1) = wire_item("qt-p-1");
    let (mut expired, expired_rx) = wire_item("qt-p-expired");
    expired.enqueued_at = Instant::now() - Duration::from_secs(5);
    let (i2, r2) = wire_item("qt-p-2");
    send_batch_with_retry(
        vec![i1, expired, i2],
        &dispatch,
        &inflight,
        Duration::from_secs(30),
        1,
    )
    .await;

    let resp = expired_rx.await.expect("the expired waiter is answered");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => {
            assert_eq!(s.status.unwrap().message, "503");
        }
        other => panic!("expected Single, got {other:?}"),
    }
    for (rx, uid) in [(r1, "qt-p-1"), (r2, "qt-p-2")] {
        let resp = rx.await.expect("the fresh waiter is answered");
        assert!(
            matches!(
                resp.payload,
                Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
            ),
            "{uid} must be served"
        );
    }
    let seen = transport.seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "the survivors dispatch as one batch");
    let Some(pb::request::Payload::Batch(batch_req)) = &seen[0].payload else {
        panic!("expected Batch payload");
    };
    let uids: Vec<&str> = batch_req.items.iter().map(|i| i.uid.as_str()).collect();
    assert_eq!(
        uids,
        ["qt-p-1", "qt-p-2"],
        "survivors must keep their relative order"
    );
}

/// action=Delay is unchanged: an item aged far past queue_timeout still
/// dispatches normally (request_timeout governs), never a proactive reject.
#[tokio::test]
async fn queue_timeout_delay_action_still_dispatches_aged_items() {
    let transport = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![transport.clone()], "qt_delay");
    dispatch.queue_timeout = Duration::from_millis(50);
    dispatch.queue_timeout_action = crate::config::QueueTimeoutAction::Delay;
    let dispatch = Arc::new(dispatch);
    let inflight = mk_inflight(&[0]);

    let (mut aged, rx) = wire_item("qt-delay-1");
    aged.enqueued_at = Instant::now() - Duration::from_secs(5);
    send_batch_with_retry(vec![aged], &dispatch, &inflight, Duration::from_secs(30), 0).await;

    let resp = rx.await.expect("the aged waiter is answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ),
        "Delay action must not reject even when expired"
    );
    assert_eq!(
        transport.seen.lock().unwrap().len(),
        1,
        "Delay action must dispatch the aged item"
    );
}

/// A batchmate removed mid-wait must not keep dictating the replacement
/// wait: its earlier request_timeout deadline would fail the fresh items
/// with "no routable worker" before their own budget elapsed. Here the old
/// item ages out via queue_timeout ~600ms into the wait (its own request
/// deadline passes at 800ms); the replacement lands at 900ms — after the
/// old item's deadline but before the fresh item's queue expiry (1s) and
/// request deadline (1.2s). The fresh item must still be served.
#[tokio::test]
async fn queue_timeout_removed_waiter_deadline_must_not_fail_fresh_batchmate() {
    let transport = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![transport.clone()], "qt_dl");
    dispatch.queue_timeout = Duration::from_millis(1000);
    dispatch.queue_timeout_action = crate::config::QueueTimeoutAction::Reject;
    let dispatch = Arc::new(dispatch);
    assert!(dispatch.outlier.claim_recycle(0));
    let inflight = mk_inflight(&[0]);
    let start = Instant::now();

    // 400ms old: inside queue_timeout at entry (rejected ~600ms into the
    // wait), but its request_timeout deadline (start - 400ms + 1.2s = 800ms)
    // is earlier than the fresh item's (start + 1.2s).
    let (mut aging, aging_rx) = wire_item("qt-dl-old");
    aging.enqueued_at = start - Duration::from_millis(400);
    let (fresh, fresh_rx) = wire_item("qt-dl-fresh");
    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        send_batch_with_retry(
            vec![aging, fresh],
            &task_dispatch,
            &task_inflight,
            Duration::from_millis(1200),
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

    // Between the removed item's request deadline (800ms) and the fresh
    // item's queue expiry (1s): with a stale deadline the batch fails at
    // 800ms.
    tokio::time::sleep_until(tokio::time::Instant::from(
        start + Duration::from_millis(900),
    ))
    .await;
    dispatch.outlier.reset(0);

    let resp = tokio::time::timeout(Duration::from_secs(3), fresh_rx)
        .await
        .expect("the fresh item must be served by the replacement")
        .expect("response channel must be answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ),
        "a removed batchmate's earlier deadline must not fail the fresh item"
    );
    task.await.expect("dispatch task must not panic");
    let seen = transport.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].uid, "qt-dl-fresh");
}

/// Same stale-deadline hazard via the abandoned path: a client that
/// disconnects mid-wait is retained out of the batch, but its earlier
/// request_timeout deadline must not cut the wait short for the surviving
/// batchmate.
#[tokio::test]
async fn abandoned_waiter_deadline_must_not_fail_fresh_batchmate() {
    let transport = Arc::new(FakeTransport::default());
    let dispatch = Arc::new(test_dispatch(vec![transport.clone()], "qt_abndl"));
    assert!(dispatch.outlier.claim_recycle(0));
    let inflight = mk_inflight(&[0]);
    let start = Instant::now();

    // 280ms old: its request_timeout deadline (720ms) precedes the fresh
    // item's (1s). queue_timeout stays disabled so only the abandoned
    // retain can remove it.
    let (mut aging, aging_rx) = wire_item("qt-ab-old");
    aging.enqueued_at = start - Duration::from_millis(280);
    let (fresh, fresh_rx) = wire_item("qt-ab-fresh");
    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        send_batch_with_retry(
            vec![aging, fresh],
            &task_dispatch,
            &task_inflight,
            Duration::from_secs(1),
            0,
        )
        .await;
    });

    // The client of the aged item gives up mid-wait; the next poll retains
    // it out of the batch.
    tokio::time::sleep_until(tokio::time::Instant::from(
        start + Duration::from_millis(100),
    ))
    .await;
    drop(aging_rx);

    tokio::time::sleep_until(tokio::time::Instant::from(
        start + Duration::from_millis(800),
    ))
    .await;
    dispatch.outlier.reset(0);

    let resp = tokio::time::timeout(Duration::from_secs(3), fresh_rx)
        .await
        .expect("the fresh item must be served by the replacement")
        .expect("response channel must be answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ),
        "an abandoned batchmate's earlier deadline must not fail the fresh item"
    );
    task.await.expect("dispatch task must not panic");
    let seen = transport.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].uid, "qt-ab-fresh");
}
