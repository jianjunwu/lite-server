//! Health-check kill escalation and slow-retry tests.

use super::super::health::{escalate_to_kill, slow_kill_retry_due, MAX_CONSECUTIVE_KILLS};
use super::*;

#[tokio::test]
async fn test_rn7_kill_escalation_must_cap_at_three_consecutive_kills() {
    // A slow-starting worker (startup longer than threshold x probe
    // interval) is repeatedly killed and respawned with no cap on
    // consecutive kill signals. The planned fix caps escalation at 3
    // consecutive kills, then gives up with a warning. This test pins the
    // cap: 10 failure rounds must produce at most 3 respawn signals.
    let outlier = OutlierState::new(1);
    let (respawn_tx, mut respawn_rx) = mpsc::channel(8);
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
        // Drain per round: channel capacity (8) is smaller than the 10
        // rounds, so an undrained send would block forever.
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
    let (respawn_tx, mut respawn_rx) = mpsc::channel(8);
    const KILL_THRESHOLD: usize = 3;
    let slow_interval = Duration::from_millis(50);
    async fn kill_once(
        outlier: &OutlierState,
        tx: &mpsc::Sender<RespawnSignal>,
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
