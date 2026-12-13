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

// ===== Circuit breaker: half-open probe exclusivity =====

/// A half-open circuit must admit exactly ONE probe. The claim is explicit
/// (`try_claim_dispatch`), so concurrent callers cannot both win it and a
/// recovering worker does not receive the whole burst at once.
#[test]
fn try_claim_dispatch_admits_exactly_one_half_open_probe() {
    let outlier = std::sync::Arc::new(OutlierState::with_config(1, &breaker_cfg()));
    outlier.record_error(0); // eject, series 1
    std::thread::sleep(Duration::from_millis(300)); // backoff elapsed

    let threads = 8;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(threads));
    let handles: Vec<_> = (0..threads)
        .map(|_| {
            let outlier = outlier.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                outlier.try_claim_dispatch(0)
            })
        })
        .collect();
    let claimed = handles
        .into_iter()
        .map(|h| h.join().expect("probe thread must not panic"))
        .filter(|won| *won)
        .count();
    assert_eq!(
        claimed, 1,
        "exactly one caller may claim the half-open probe; every other \
         caller must be refused"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "the probe claim blocks further dispatch until success/failure/deadline"
    );
}

/// `is_ejected` is a pure observe predicate now: no number of routing,
/// pin-validation, or status reads may consume the single probe. This is the
/// direct-pin regression: `try_submit` validates with `is_ejected`, then
/// dispatch claims at the send decision.
#[test]
fn pure_reads_never_claim_the_half_open_probe() {
    let outlier = OutlierState::with_config(1, &breaker_cfg());
    outlier.record_error(0);
    std::thread::sleep(Duration::from_millis(300)); // > 200ms base backoff

    for _ in 0..4 {
        assert!(
            !outlier.is_ejected(0),
            "pure read past the backoff reports the slot routable"
        );
        assert!(outlier.is_usable(0));
        assert!(!outlier.is_ejected_observed(0));
    }
    assert!(
        outlier.probe_deadline(0).is_none(),
        "pure/observed reads must never claim the probe"
    );

    // Dispatch then wins the (still unclaimed) probe.
    assert!(outlier.try_claim_dispatch(0), "dispatch claims the probe");
    assert!(
        outlier.probe_deadline(0).is_some(),
        "the dispatch claim is recorded"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "a second dispatch is refused while the probe is in flight"
    );
    // Pure reads still describe the slot as routable; only the claim
    // arbitrates.
    assert!(!outlier.is_ejected(0));
    assert!(outlier.is_usable_observed(0));
}

/// A successful probe closes the circuit and clears the probe claim, so
/// every subsequent dispatch is admitted (there is no ejection state left).
#[test]
fn half_open_success_clears_probe_claim() {
    let outlier = OutlierState::with_config(1, &breaker_cfg());
    outlier.record_error(0);
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        outlier.try_claim_dispatch(0),
        "first caller claims the probe"
    );
    assert!(outlier.probe_deadline(0).is_some(), "probe claim recorded");

    outlier.record_success(0);
    assert_eq!(outlier.probe_deadline(0), None, "probe claim cleared");
    for _ in 0..4 {
        assert!(
            outlier.try_claim_dispatch(0),
            "closed circuit admits every dispatch"
        );
    }
    assert_eq!(
        outlier.workers[0].ejection_series.load(Ordering::Relaxed),
        0,
        "success resets the backoff series"
    );
}

/// A failed probe re-opens the circuit immediately with a longer backoff
/// and clears the probe claim (no stale "in flight" state survives).
#[test]
fn half_open_failure_reopens_and_clears_probe_claim() {
    let outlier = OutlierState::with_config(1, &breaker_cfg());
    outlier.record_error(0);
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        outlier.try_claim_dispatch(0),
        "first caller claims the probe"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "probe in flight refuses the rest"
    );

    assert!(
        outlier.record_error(0),
        "a failed probe is a new ejection event"
    );
    assert!(outlier.is_ejected(0), "circuit re-opened immediately");
    assert_eq!(
        outlier.probe_deadline(0),
        None,
        "the failed probe's claim must not survive into the Open state"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "a fresh Open/backoff admits no trial yet"
    );
    assert_eq!(
        outlier.workers[0].ejection_series.load(Ordering::Relaxed),
        2,
        "the failed probe doubles the backoff series"
    );
}

/// A probe that is lost (cancelled request, dropped future) must not wedge
/// the slot: once its deadline passes another caller may reclaim it.
#[test]
fn expired_half_open_probe_can_be_reclaimed() {
    let outlier = OutlierState::with_config(1, &breaker_cfg());
    outlier.record_error(0);
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        outlier.try_claim_dispatch(0),
        "first caller claims the probe"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "claim is held while in flight"
    );

    // The probe window is at least one second; wait it out.
    std::thread::sleep(Duration::from_millis(1_100));
    assert!(
        outlier.try_claim_dispatch(0),
        "an expired probe claim is reclaimable so a lost probe cannot \
         keep the worker ejected forever"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "the reclaimed probe is again exclusive to one caller"
    );
}

// ===== Observe-only reads (status/readiness must not claim the probe) =====

/// A status-only read after the backoff must see the slot as usable without
/// claiming the single half-open probe; only a dispatch claim may take it.
#[test]
fn observed_half_open_read_reports_usable_without_claiming_probe() {
    let outlier = OutlierState::with_config(1, &breaker_cfg());
    outlier.record_error(0);
    std::thread::sleep(Duration::from_millis(300)); // > 200ms base backoff

    assert!(
        !outlier.is_ejected_observed(0),
        "an observed read past the backoff reports the slot as usable"
    );
    assert!(
        outlier.is_usable_observed(0),
        "is_usable_observed mirrors is_ejected_observed for a live slot"
    );
    assert!(
        outlier.probe_deadline(0).is_none(),
        "an observed read must not claim the half-open probe"
    );

    // Dispatch is what claims: the first claim wins, the next is refused
    // while the probe is in flight.
    assert!(
        outlier.try_claim_dispatch(0),
        "the first dispatch claims and is allowed"
    );
    assert!(
        outlier.probe_deadline(0).is_some(),
        "dispatch records the probe claim"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "a second dispatch is blocked by the in-flight probe"
    );
    assert!(
        outlier.is_usable_observed(0),
        "status reads stay usable while a probe is in flight"
    );
}

/// Before the backoff expires an observed read reports the slot as ejected,
/// and still must not mutate (or claim) anything.
#[test]
fn observed_open_read_reports_ejected_without_claiming_probe() {
    let outlier = OutlierState::with_config(1, &breaker_cfg());
    outlier.record_error(0); // ejected, backoff 200ms

    assert!(
        outlier.is_ejected_observed(0),
        "an observed read inside the backoff reports the slot as ejected"
    );
    assert!(
        !outlier.is_usable_observed(0),
        "an observed usable read agrees while the circuit is Open"
    );
    assert!(
        outlier.probe_deadline(0).is_none(),
        "an observed read must not claim a probe"
    );

    assert!(
        outlier.is_ejected(0),
        "a pure read inside the backoff is still denied"
    );
    assert!(
        !outlier.try_claim_dispatch(0),
        "a claim inside the backoff is denied"
    );
    assert!(
        outlier.probe_deadline(0).is_none(),
        "a denied claim does not record a probe"
    );
}
