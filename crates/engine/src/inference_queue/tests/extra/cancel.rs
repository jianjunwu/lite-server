use super::*;

/// Worker transport whose `send` parks until the test releases the gate, so
/// the dispatch-side cancellation race can be observed while the send future
/// is still in flight. Records every `cancel` the dispatcher emits.
#[derive(Default)]
pub(super) struct GateTransport {
    pub(super) seen: Mutex<Vec<pb::Request>>,
    pub(super) cancelled: Mutex<Vec<(String, &'static str)>>,
    pub(super) started: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
}

impl crate::sealed::Sealed for GateTransport {}

#[async_trait::async_trait]
impl WorkerTransport for GateTransport {
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        self.seen.lock().unwrap().push(request.clone());
        self.started.notify_one();
        self.release.notified().await;
        let ok_status = pb::Status {
            code: "Ok".to_string(),
            ..Default::default()
        };
        match request.payload {
            Some(pb::request::Payload::Batch(batch)) => {
                let items = batch
                    .items
                    .into_iter()
                    .map(|item| pb::BatchItemResponse {
                        error_origin: None,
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
                    metrics: None,
                })
            }
            _ => Ok(pb::Response {
                uid: request.uid,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    error_origin: None,
                    data: Bytes::from_static(b"ok"),
                    status: Some(ok_status),
                    status_code: 200,
                    ..Default::default()
                })),
                metrics: None,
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

    fn cancel(&self, uid: &str, reason: &'static str) {
        self.cancelled
            .lock()
            .unwrap()
            .push((uid.to_string(), reason));
    }
}

/// A cancelled item tells the worker to stop while the in-flight send is kept
/// alive for its batchmate: the sibling still needs the shared reply frame.
#[tokio::test]
async fn batch_cancel_keeps_send_alive_for_live_siblings() {
    let transport = Arc::new(GateTransport::default());
    let dispatch = Arc::new(test_dispatch(
        vec![transport.clone()],
        "batch_cancel_sibling",
    ));
    let inflight = mk_inflight(&[0]);
    let (mut cancelled_item, cancelled_rx) = wire_item("bc-u1");
    let token = CancellationToken::new();
    cancelled_item.cancellation = Some(token.clone());
    let (live_item, live_rx) = wire_item("bc-u2");
    let mut batch = vec![cancelled_item, live_item];

    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        do_send_batch(
            &mut batch,
            &task_dispatch,
            &task_inflight,
            Duration::ZERO,
            &[],
            0,
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(3), transport.started.notified())
        .await
        .expect("the send must start");
    token.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(
        *transport.cancelled.lock().unwrap(),
        vec![("bc-u1".to_string(), "client_cancel")],
        "the cancelled uid must be reported to the worker exactly once"
    );

    transport.release.notify_one();
    let worker_idx = task
        .await
        .expect("dispatch task must not panic")
        .expect("one live sibling keeps the send alive");
    assert_eq!(worker_idx, 0);

    for (uid, rx) in [("bc-u1", cancelled_rx), ("bc-u2", live_rx)] {
        let resp = tokio::time::timeout(Duration::from_secs(3), rx)
            .await
            .expect("response must be delivered")
            .expect("response channel must be answered");
        assert_eq!(resp.uid, uid);
    }
}

/// When every item is abandoned there is no receiver for the reply, so the
/// dispatcher drops the send future and reports a per-worker batch error
/// instead of holding the slot for a dead batch.
#[tokio::test]
async fn batch_dispatch_drops_send_when_all_items_are_cancelled() {
    let transport = Arc::new(GateTransport::default());
    let dispatch = Arc::new(test_dispatch(vec![transport.clone()], "batch_cancel_all"));
    let inflight = mk_inflight(&[0]);
    let (mut first, _first_rx) = wire_item("ba-u1");
    let (mut second, _second_rx) = wire_item("ba-u2");
    let first_token = CancellationToken::new();
    let second_token = CancellationToken::new();
    first.cancellation = Some(first_token.clone());
    second.cancellation = Some(second_token.clone());
    let mut batch = vec![first, second];

    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        do_send_batch(
            &mut batch,
            &task_dispatch,
            &task_inflight,
            Duration::ZERO,
            &[],
            0,
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(3), transport.started.notified())
        .await
        .expect("the send must start");
    // Cancel one at a time so both uids are reported before the abort.
    first_token.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
    second_token.cancel();

    let err = task
        .await
        .expect("dispatch task must not panic")
        .expect_err("an all-abandoned batch cannot be delivered");
    assert_eq!(err.message, "all batch items abandoned");
    assert_eq!(err.worker_idx, Some(0));

    // The send future was dropped rather than left parked on the gate.
    assert_eq!(transport.seen.lock().unwrap().len(), 1);
}
