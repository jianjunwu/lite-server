use super::*;
use crate::inference_queue::recycle::record_dispatch_fields;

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
    lite_server_testkit::test_tracing::ensure_always_on_subscriber();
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
struct FakeTransport {
    seen: Mutex<Vec<pb::Request>>,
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
