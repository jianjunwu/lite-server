//! Health-check kill escalation and slow-retry tests.

use super::super::health::{escalate_to_kill, slow_kill_retry_due, MAX_CONSECUTIVE_KILLS};
use super::extra::{test_dispatch, wire_item};
use super::*;

/// A worker that violates the batch contract: it answers every request,
/// including a multi-item Batch, with a single unary response.
#[derive(Default)]
struct SingleReplyTransport {
    seen: Mutex<Vec<pb::Request>>,
}

impl crate::sealed::Sealed for SingleReplyTransport {}

#[async_trait::async_trait]
impl WorkerTransport for SingleReplyTransport {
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

/// A Batch request must be answered with a Batch response. A worker that
/// replies with one Single to a multi-item batch gives dispatch no uid to
/// attribute it to: popping an arbitrary item would deliver the response to
/// the wrong waiter and silently drop the rest. The reply is rejected as a
/// retryable contract violation and every item is kept.
#[tokio::test]
async fn single_reply_to_multi_item_batch_is_rejected_without_popping() {
    let transport = Arc::new(SingleReplyTransport::default());
    let dispatch = test_dispatch(vec![transport.clone()], "single_reply_multi");
    let inflight = mk_inflight(&[0]);
    let (i1, mut r1) = wire_item("srm-u1");
    let (i2, mut r2) = wire_item("srm-u2");
    let mut batch = vec![i1, i2];

    let err = do_send_batch(
        &mut batch,
        &dispatch,
        &inflight,
        Duration::from_secs(5),
        &[],
        0,
    )
    .await
    .expect_err("a Single reply to a 2-item batch is a contract violation");

    assert!(err.retryable, "the batch may be retried on another worker");
    assert_eq!(err.worker_idx, Some(0));
    assert_eq!(
        batch.len(),
        2,
        "no item may be popped or delivered from a batch the reply cannot address"
    );
    assert!(
        r1.try_recv().is_err(),
        "the first item must not receive the unaddressed Single response"
    );
    assert!(
        r2.try_recv().is_err(),
        "the second item must not receive the unaddressed Single response"
    );
    assert_eq!(
        transport.seen.lock().unwrap().len(),
        1,
        "the worker was asked exactly once before the violation surfaced"
    );
}

#[tokio::test]
async fn test_rn7_kill_escalation_must_cap_at_three_consecutive_kills() {
    // A slow-starting worker (startup longer than threshold x probe
    // interval) is repeatedly killed and respawned with no cap on
    // consecutive kill signals. The planned fix caps escalation at 3
    // consecutive kills, then gives up with a warning. This test pins the
    // cap: 10 failure rounds must produce at most 3 respawn signals.
    let outlier = OutlierState::new(1);
    let (respawn_tx, mut respawn_rx) = mpsc::unbounded_channel();
    const KILL_THRESHOLD: usize = 3;
    let mut received = 0;
    for _ in 0..10 {
        for _ in 0..KILL_THRESHOLD {
            outlier.record_error(0);
        }
        escalate_to_kill(
            &outlier,
            0,
            KILL_THRESHOLD,
            // Slow retries disabled: the cap must stay a permanent stop
            // for this test.
            Duration::ZERO,
            &Some(respawn_tx.clone()),
            "m",
            "1",
        )
        .await;
        while let Ok(sig) = respawn_rx.try_recv() {
            assert_eq!(sig.model_name, "m");
            assert_eq!(sig.version, "1");
            assert_eq!(sig.worker_id, 0);
            assert_eq!(sig.reason, "health_check");
            received += 1;
        }
    }
    assert!(
        received <= 3,
        "respawn signals must be capped at 3 consecutive kills, got {received}"
    );
}

#[test]
fn slow_kill_retry_requires_cap_enabled_interval_and_elapsed_time() {
    use std::time::Instant;
    let now = Instant::now();
    assert!(
        !slow_kill_retry_due(MAX_CONSECUTIVE_KILLS - 1, None, Duration::from_secs(5)),
        "below the cap there is nothing to slow down"
    );
    assert!(
        !slow_kill_retry_due(MAX_CONSECUTIVE_KILLS, None, Duration::ZERO),
        "a zero interval restores the permanent give-up"
    );
    assert!(
        slow_kill_retry_due(MAX_CONSECUTIVE_KILLS, None, Duration::from_secs(5)),
        "no previous kill means the first slow retry is due"
    );
    assert!(
        !slow_kill_retry_due(MAX_CONSECUTIVE_KILLS, Some(now), Duration::from_secs(5)),
        "just killed: the slow interval has not elapsed"
    );
    assert!(
        slow_kill_retry_due(
            MAX_CONSECUTIVE_KILLS,
            Some(now - Duration::from_secs(10)),
            Duration::from_secs(5)
        ),
        "the interval elapsed since the last kill"
    );
}

#[tokio::test]
async fn health_kill_slow_retry_fires_past_cap_once_interval_elapsed() {
    let outlier = OutlierState::new(1);
    let (respawn_tx, mut respawn_rx) = mpsc::unbounded_channel();
    const KILL_THRESHOLD: usize = 3;
    let slow_interval = Duration::from_millis(50);
    async fn kill_once(
        outlier: &OutlierState,
        tx: &mpsc::UnboundedSender<RespawnSignal>,
        slow_interval: Duration,
    ) {
        for _ in 0..KILL_THRESHOLD {
            outlier.record_error(0);
        }
        escalate_to_kill(
            outlier,
            0,
            KILL_THRESHOLD,
            slow_interval,
            &Some(tx.clone()),
            "m",
            "1",
        )
        .await;
    }

    for _ in 0..MAX_CONSECUTIVE_KILLS {
        kill_once(&outlier, &respawn_tx, slow_interval).await;
    }
    let mut received = 0;
    while respawn_rx.try_recv().is_ok() {
        received += 1;
    }
    assert_eq!(received, MAX_CONSECUTIVE_KILLS);

    // Cap reached and the interval has not elapsed: stay quiet.
    kill_once(&outlier, &respawn_tx, slow_interval).await;
    assert!(
        respawn_rx.try_recv().is_err(),
        "no retry before the slow interval elapses"
    );

    tokio::time::sleep(Duration::from_millis(120)).await;
    kill_once(&outlier, &respawn_tx, slow_interval).await;
    let signal = respawn_rx
        .try_recv()
        .expect("the slow retry must fire after the interval");
    assert_eq!(signal.reason, "health_check");
}
