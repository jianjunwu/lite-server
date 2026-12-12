use super::{OutlierState, RespawnSignal};
use crate::metrics::prometheus;
use crate::transport::WorkerTransport;
use liteserver_proto::liteserver as pb;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

/// Background task that periodically probes workers for health.
/// Probes ALL workers concurrently (including ejected ones) for early recovery.
///
/// Failure handling is a two-level escalation on the shared consecutive-error
/// count: reaching the ejection threshold stops routing to the worker
/// ([`OutlierState`]); reaching `kill_threshold` (0 = never) kills + respawns
/// the process via `respawn_tx`.
/// Health-check probe: a Single with empty data (pre-marker workers
/// short-circuit on empty data) AND an explicit `x-lite-probe` meta header
/// so post-marker workers identify probes by marker — an empty-body
/// real request then runs the pipeline instead of getting a fake 200.
pub(super) fn health_probe_request(uid: String) -> pb::Request {
    let mut headers = std::collections::HashMap::new();
    headers.insert("x-lite-probe".to_string(), "health-check".to_string());
    pb::Request {
        uid,
        meta: Some(pb::RequestMeta {
            headers,
            ..Default::default()
        }),
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: Default::default(),
        })),
    }
}

// allow: the health-probe pipeline spawned once per register_model; the
// parameters (probe interval/timeout/threshold) are heterogeneous parts.
#[allow(clippy::too_many_arguments)]
pub(super) async fn health_checker(
    interval: Duration,
    probe_timeout: Duration,
    zmq_clients: Vec<Arc<dyn WorkerTransport>>,
    outlier: Arc<OutlierState>,
    model_name: String,
    version: String,
    kill_threshold: usize,
    kill_slow_interval: Duration,
    respawn_tx: Option<mpsc::UnboundedSender<RespawnSignal>>,
) {
    let uid_prefix = format!("health-{}-{}", model_name, version);
    loop {
        tokio::time::sleep(interval).await;
        // Probe all workers concurrently to avoid O(N * timeout) sequential delay
        let futs: Vec<_> = zmq_clients.iter().enumerate().map(|(idx, client)| {
            let client = client.clone();
            let outlier = outlier.clone();
            let model_name = model_name.clone();
            let version = version.clone();
            let respawn_tx = respawn_tx.clone();
            let uid = format!("{}-{}", uid_prefix, idx);
            async move {
                // A slot mid-rolling-recycle is about to die on purpose —
                // probing its dead window would only accumulate phantom
                // errors and risk a spurious kill escalation against the
                // fresh replacement.
                if outlier.is_recycling(idx) {
                    return;
                }
                let was_ejected = outlier.is_ejected(idx);
                let request = health_probe_request(uid);
                let result = tokio::time::timeout(probe_timeout, client.send(request)).await;
                match result {
                    Ok(Ok(resp)) => {
                        let is_error = crate::worker::protocol::is_error_response(&resp);
                        if is_error {
                            if outlier.record_error(idx) {
                                prometheus::inc_worker_ejection(&model_name, &version);
                            }
                            prometheus::inc_health_check(&model_name, &version, "error");
                            escalate_to_kill(&outlier, idx, kill_threshold, kill_slow_interval, &respawn_tx, &model_name, &version).await;
                        } else {
                            outlier.record_success(idx);
                            prometheus::inc_health_check(&model_name, &version, "ok");
                            if was_ejected {
                                info!(
                                    "Worker {} for {} {} recovered via active health check",
                                    idx, model_name, version
                                );
                            }
                        }
                    }
                    Ok(Err(_)) | Err(_) => {
                        if outlier.record_error(idx) {
                            prometheus::inc_worker_ejection(&model_name, &version);
                        }
                        prometheus::inc_health_check(&model_name, &version, "error");
                        escalate_to_kill(&outlier, idx, kill_threshold, kill_slow_interval, &respawn_tx, &model_name, &version).await;
                        if !was_ejected && outlier.is_ejected(idx) {
                            warn!(model = %model_name, version = %version, worker_idx = idx, "worker ejected");
                        }
                    }
                }
                prometheus::set_worker_health(
                    &model_name,
                    &version,
                    idx,
                    !outlier.is_ejected(idx),
                );
            }
        }).collect();
        futures::future::join_all(futs).await;
    }
}

/// Cap on consecutive health-kill escalations per worker slot.
/// A slow-starting worker (startup > threshold × probe interval) used to be
/// killed + respawned forever: each respawn queued the next kill behind the
/// serial listener, and reset_error_count only throttled the loop. Past this
/// many kills without an intervening successful probe, escalation slows to
/// `kill_slow_interval` (0 = stop for good) so the slot still gets a bounded
/// recovery path instead of staying dead forever. Traffic keeps avoiding the
/// ejected slot in the meantime. A successful probe (record_success) ends the
/// streak and clears the cooldown.
pub(super) const MAX_CONSECUTIVE_KILLS: usize = 3;

/// May a capped slot be health-killed again? True only once the streak
/// reached the cap, the slow interval is enabled, and enough time passed
/// since the last kill. Split out so the decision is testable without real
/// processes.
pub(super) fn slow_kill_retry_due(
    consecutive_kills: usize,
    last_kill: Option<Instant>,
    slow_interval: Duration,
) -> bool {
    consecutive_kills >= MAX_CONSECUTIVE_KILLS
        && !slow_interval.is_zero()
        && last_kill.is_none_or(|t| t.elapsed() >= slow_interval)
}

/// Kill escalation after a failed probe: once the shared consecutive-error
/// count reaches `kill_threshold`, ask the worker manager to kill + respawn
/// the process. `kill_threshold == 0` disables killing (ejection-only).
pub(super) async fn escalate_to_kill(
    outlier: &OutlierState,
    idx: usize,
    kill_threshold: usize,
    kill_slow_interval: Duration,
    respawn_tx: &Option<mpsc::UnboundedSender<RespawnSignal>>,
    model_name: &str,
    version: &str,
) {
    if kill_threshold == 0 || outlier.consecutive_errors(idx) < kill_threshold {
        return;
    }
    // Defense in depth: never hard-kill a slot a rolling recycle is already
    // replacing (probes skip recycling slots, but keep the guard for any
    // future error source reaching this path).
    if outlier.is_recycling(idx) {
        return;
    }
    let Some(tx) = respawn_tx.as_ref() else {
        return;
    };
    let consecutive_kills = outlier.consecutive_kills(idx);
    if consecutive_kills >= MAX_CONSECUTIVE_KILLS {
        if !slow_kill_retry_due(
            consecutive_kills,
            outlier.last_kill(idx),
            kill_slow_interval,
        ) {
            // Slow interval disabled (0) or not yet elapsed. Only the
            // permanent give-up is worth an error; waiting out the interval
            // would otherwise spam once per probe.
            if kill_slow_interval.is_zero() {
                error!(
                    model = %model_name, version = %version, worker_idx = idx,
                    consecutive_kills,
                    "Health-kill escalation cap reached; worker stays ejected, not respawning again"
                );
            }
            return;
        }
        warn!(
            model = %model_name, version = %version, worker_idx = idx,
            consecutive_kills,
            slow_interval_secs = kill_slow_interval.as_secs_f64(),
            "Health-kill escalation cap reached; slow retry interval elapsed, respawning worker again"
        );
    } else {
        error!(
            model = %model_name, version = %version, worker_idx = idx,
            consecutive_failures = outlier.consecutive_errors(idx),
            kill_threshold,
            "Health probe failures reached kill threshold, respawning worker"
        );
    }
    // Fails only when the respawn listener is gone (manager dropping), which
    // means no replacement can be launched anyway.
    let _ = tx.send(RespawnSignal {
        model_name: model_name.to_string(),
        version: version.to_string(),
        worker_id: idx as u32,
        reason: "health_check",
        graceful: false,
        delayed: false,
    });
    outlier.record_kill(idx);
    // Throttle re-sends while the respawn is in flight: the replacement must
    // accumulate kill_threshold fresh failures before the next escalation.
    // Ejection state is left intact so traffic keeps avoiding the dead slot.
    outlier.reset_error_count(idx);
}
