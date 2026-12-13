//! Retry and outlier-scoring policy per worker error origin.
//!
//! A model-authored error and an unexpected exception in model code are the
//! request's outcome, not evidence that the worker is sick: they are delivered
//! without retrying or scoring. Only `worker` (or legacy absent) failures keep
//! the retry + ejection behavior.

use super::super::extra::{test_dispatch_outlier, wire_item, FakeTransport};
use super::super::*;

/// Always answers with one error frame carrying `origin`.
struct SingleErrorTransport {
    status_code: i32,
    origin: Option<&'static str>,
    seen: Mutex<Vec<pb::Request>>,
}

impl SingleErrorTransport {
    fn new(status_code: i32, origin: Option<&'static str>) -> Self {
        Self {
            status_code,
            origin,
            seen: Mutex::new(Vec::new()),
        }
    }
}

impl crate::sealed::Sealed for SingleErrorTransport {}

#[async_trait::async_trait]
impl WorkerTransport for SingleErrorTransport {
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        self.seen.lock().unwrap().push(request.clone());
        let body = serde_json::json!({
            "error": {
                "type": "model_error",
                "message": "model said no",
                "code": "nope",
                "param": "inputs[0]",
            }
        });
        Ok(pb::Response {
            uid: request.uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                data: serde_json::to_vec(&body).unwrap().into(),
                status: Some(pb::Status {
                    code: "Error".to_string(),
                    message: self.status_code.to_string(),
                }),
                status_code: self.status_code,
                media_type: "application/json".to_string(),
                error_origin: self.origin.map(str::to_string),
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

/// Answers a batch with its first item failed at `origin` and every later
/// item ok.
struct BatchOriginTransport {
    origin: Option<&'static str>,
    seen: Mutex<Vec<pb::Request>>,
}

impl crate::sealed::Sealed for BatchOriginTransport {}

#[async_trait::async_trait]
impl WorkerTransport for BatchOriginTransport {
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        self.seen.lock().unwrap().push(request.clone());
        let error_status = Some(pb::Status {
            code: "Error".to_string(),
            message: "500".to_string(),
        });
        let ok_status = Some(pb::Status {
            code: "Ok".to_string(),
            message: String::new(),
        });
        let items = match request.payload {
            Some(pb::request::Payload::Batch(batch)) => batch
                .items
                .into_iter()
                .enumerate()
                .map(|(idx, item)| pb::BatchItemResponse {
                    error_origin: if idx == 0 {
                        self.origin.map(str::to_string)
                    } else {
                        None
                    },
                    uid: item.uid,
                    data: Bytes::from_static(b"body"),
                    status: if idx == 0 {
                        error_status.clone()
                    } else {
                        ok_status.clone()
                    },
                    status_code: if idx == 0 { 500 } else { 200 },
                    ..Default::default()
                })
                .collect(),
            _ => unreachable!("the batch case always sends two items"),
        };
        Ok(pb::Response {
            uid: request.uid,
            payload: Some(pb::response::Payload::Batch(pb::BatchResponse {
                items,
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

fn single_status(response: pb::Response) -> (i32, Option<String>) {
    match response.payload {
        Some(pb::response::Payload::Single(single)) => (single.status_code, single.error_origin),
        other => panic!("expected Single, got {other:?}"),
    }
}

/// A deterministic model-authored 5xx is delivered verbatim on the first
/// attempt: no retry, no outlier score.
#[tokio::test]
async fn single_model_error_fails_fast_without_scoring() {
    let first = Arc::new(SingleErrorTransport::new(500, Some("model")));
    let second = Arc::new(FakeTransport::default());
    let outlier = Arc::new(OutlierState::new(2));
    let dispatch = Arc::new(test_dispatch_outlier(
        vec![first.clone(), second.clone()],
        "origin_model_single",
        outlier.clone(),
    ));
    let inflight = mk_inflight(&[0, 0]);
    let (item, rx) = wire_item("origin-model-1");

    send_batch_with_retry(vec![item], &dispatch, &inflight, Duration::ZERO, 3).await;

    let (status, origin) = single_status(rx.await.expect("waiter must be answered"));
    assert_eq!(status, 500);
    assert_eq!(origin.as_deref(), Some("model"));
    assert_eq!(
        first.seen.lock().unwrap().len(),
        1,
        "a model error is delivered on the first attempt"
    );
    assert!(
        second.seen.lock().unwrap().is_empty(),
        "a model error must not be retried on another worker"
    );
    assert_eq!(outlier.consecutive_errors(0), 0);
    assert!(!outlier.is_ejected(0));
}

/// An unexpected exception in model code is deterministic too: delivered,
/// never scored, never retried.
#[tokio::test]
async fn single_internal_error_fails_fast_without_scoring() {
    let first = Arc::new(SingleErrorTransport::new(500, Some("internal")));
    let second = Arc::new(FakeTransport::default());
    let outlier = Arc::new(OutlierState::new(2));
    let dispatch = Arc::new(test_dispatch_outlier(
        vec![first.clone(), second.clone()],
        "origin_internal_single",
        outlier.clone(),
    ));
    let inflight = mk_inflight(&[0, 0]);
    let (item, rx) = wire_item("origin-internal-1");

    send_batch_with_retry(vec![item], &dispatch, &inflight, Duration::ZERO, 3).await;

    let (status, origin) = single_status(rx.await.expect("waiter must be answered"));
    assert_eq!(status, 500);
    assert_eq!(origin.as_deref(), Some("internal"));
    assert_eq!(first.seen.lock().unwrap().len(), 1);
    assert!(second.seen.lock().unwrap().is_empty());
    assert_eq!(outlier.consecutive_errors(0), 0);
}

/// An author-declared transient 503 keeps the retry table but never scores
/// the worker.
#[tokio::test]
async fn single_model_503_is_retried_once_without_scoring() {
    let first = Arc::new(SingleErrorTransport::new(503, Some("model")));
    let second = Arc::new(FakeTransport::default());
    let outlier = Arc::new(OutlierState::new(2));
    let dispatch = Arc::new(test_dispatch_outlier(
        vec![first.clone(), second.clone()],
        "origin_model_retry",
        outlier.clone(),
    ));
    let inflight = mk_inflight(&[0, 0]);
    let (item, rx) = wire_item("origin-model-retry-1");

    send_batch_with_retry(vec![item], &dispatch, &inflight, Duration::ZERO, 2).await;

    let (status, _) = single_status(rx.await.expect("waiter must be answered"));
    assert_eq!(status, 200, "the retry must reach the healthy worker");
    assert_eq!(first.seen.lock().unwrap().len(), 1);
    assert_eq!(second.seen.lock().unwrap().len(), 1);
    assert_eq!(
        outlier.consecutive_errors(0),
        0,
        "an author 503 is not worker evidence"
    );
}

/// A batch item's origin decides whether the worker is scored; every item is
/// still delivered with its own response.
#[tokio::test]
async fn batch_scoring_follows_item_origin() {
    for (origin, expected_errors) in [
        (Some("model"), 0),
        (Some("internal"), 0),
        (Some("cancel"), 0),
        (Some("worker"), 1),
        (None, 1),
    ] {
        let transport = Arc::new(BatchOriginTransport {
            origin,
            seen: Mutex::new(Vec::new()),
        });
        let outlier = Arc::new(OutlierState::new(1));
        let model_name = format!("origin_batch_{}", origin.unwrap_or("absent"));
        let dispatch = Arc::new(test_dispatch_outlier(
            vec![transport.clone()],
            &model_name,
            outlier.clone(),
        ));
        let inflight = mk_inflight(&[0]);
        let (bad, bad_rx) = wire_item(&format!("{model_name}-bad"));
        let (good, good_rx) = wire_item(&format!("{model_name}-good"));

        send_batch_with_retry(vec![bad, good], &dispatch, &inflight, Duration::ZERO, 0).await;

        let (bad_status, bad_origin) =
            single_status(bad_rx.await.expect("failed item must be delivered"));
        let (good_status, _) = single_status(good_rx.await.expect("sibling must be delivered"));
        assert_eq!(bad_status, 500, "origin {origin:?}");
        assert_eq!(bad_origin, origin.map(str::to_string), "origin {origin:?}");
        assert_eq!(good_status, 200, "sibling of {origin:?}");
        assert_eq!(transport.seen.lock().unwrap().len(), 1);
        assert_eq!(
            outlier.consecutive_errors(0),
            expected_errors,
            "scoring for origin {origin:?}"
        );
    }
}
