//! Recovery/retry correctness around the dispatch-side replacement wait.
//!
//! Two defects lived here: the replacement wait recomputed its deadline from
//! the current time on every poll, so with the per-item client budget off it
//! slid forward forever and the wait never expired; and every dispatch error
//! — including synthetic no-routable errors that name no worker — pushed
//! `worker_idx` into the retry exclusion set, so a routing error excluded
//! worker 0 from later attempts.

use super::super::extra::{test_dispatch, test_dispatch_outlier, wire_item, FakeTransport};
use super::super::*;

/// request_timeout=0 means no per-item client budget can bound the
/// replacement wait, so the replacement window itself must be anchored at the
/// wait's entry: recomputing `now + replacement_wait` every poll would slide
/// the window forward forever while the only slot stays recycling. The client
/// must see the retryable 503 when the window expires.
#[tokio::test]
async fn replacement_wait_expires_when_request_timeout_is_disabled() {
    let transport = Arc::new(FakeTransport::default());
    let mut dispatch = test_dispatch(vec![transport.clone()], "repl_wait_expire");
    dispatch.replacement_wait_timeout = Duration::from_millis(60);
    let dispatch = Arc::new(dispatch);
    assert!(dispatch.outlier.claim_recycle(0));
    let inflight = mk_inflight(&[0]);
    let (item, rx) = wire_item("repl-wait-expire-1");

    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        send_batch_with_retry(
            vec![item],
            &task_dispatch,
            &task_inflight,
            Duration::ZERO,
            0,
        )
        .await;
    });

    let resp = tokio::time::timeout(Duration::from_secs(3), rx)
        .await
        .expect("the anchored replacement window must expire without a client budget")
        .expect("response channel must be answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 503
        ),
        "a slot that cannot be replaced inside the window must fail fast/retryable"
    );
    assert!(
        transport.seen.lock().unwrap().is_empty(),
        "the batch must not enter the recycling slot's old process"
    );
    task.await.expect("the dispatch task must finish");
}

/// A synthetic no-routable error names no worker, so it must not add worker 0
/// to the retry exclusion set — the set exists to steer retries away from
/// workers that actually failed (see `retry_after_execution_attempt_ignores_queue_timeout`).
/// Both slots start claimed for recycle, so attempt 0 expires its replacement
/// wait with the synthetic 503; once both slots recover, the retry must be
/// free to pick worker 0 (the least-loaded tie-break) instead of skipping it.
#[tokio::test]
async fn synthetic_no_routable_error_does_not_exclude_worker_zero_on_retry() {
    let first = Arc::new(FakeTransport::default());
    let second = Arc::new(FakeTransport::default());
    // Both slots must be claimable at once: raise the recycle ticket cap.
    let outlier = OutlierState::with_config(
        2,
        &crate::inference_queue::EjectionConfig {
            recycle_max_percent: 100,
            ..Default::default()
        },
    );
    let mut dispatch = test_dispatch_outlier(
        vec![first.clone(), second.clone()],
        "syn_no_exclude",
        Arc::new(outlier),
    );
    dispatch.replacement_wait_timeout = Duration::from_millis(60);
    let dispatch = Arc::new(dispatch);
    assert!(dispatch.outlier.claim_recycle(0));
    assert!(dispatch.outlier.claim_recycle(1));
    let inflight = mk_inflight(&[0, 0]);
    let (item, rx) = wire_item("syn-no-excl-1");

    let task_dispatch = dispatch.clone();
    let task_inflight = inflight.clone();
    let task = tokio::spawn(async move {
        send_batch_with_retry(
            vec![item],
            &task_dispatch,
            &task_inflight,
            Duration::from_millis(60),
            2,
        )
        .await;
    });

    // Attempt 0's replacement wait expires at the item's fixed request
    // deadline (60ms) while both slots are still claimed, producing the
    // synthetic no-routable error. Wait until the retry counter proves
    // attempt 0 finished (the exclusion is recorded before the counter
    // increments at the top of attempt 1), then restore both slots: attempt 1
    // picks a worker BEFORE re-checking the (now past) deadline.
    let _ = crate::metrics::prometheus::register_metrics();
    let retry_count = || {
        crate::metrics::prometheus::gather_metrics()
            .lines()
            .find(|l| {
                l.starts_with("liteserver_retries_total") && l.contains("model=\"syn_no_exclude\"")
            })
            .and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    let observe_deadline = Instant::now() + Duration::from_secs(5);
    while retry_count() < 1.0 {
        assert!(
            Instant::now() < observe_deadline,
            "attempt 0 must fail and schedule a retry"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    dispatch.outlier.reset(0);
    dispatch.outlier.reset(1);

    let resp = tokio::time::timeout(Duration::from_secs(3), rx)
        .await
        .expect("the retry must answer")
        .expect("response channel must be answered");
    assert!(
        matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ),
        "a synthetic routing error must not fail the batch once workers recovered"
    );
    assert_eq!(
        first.seen.lock().unwrap().len(),
        1,
        "worker 0 must remain eligible after a synthetic no-routable error"
    );
    assert!(
        second.seen.lock().unwrap().is_empty(),
        "the least-loaded tie-break picks worker 0; only a poisoned exclusion set routes here"
    );
    task.await.expect("the dispatch task must finish");
}
