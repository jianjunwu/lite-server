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
