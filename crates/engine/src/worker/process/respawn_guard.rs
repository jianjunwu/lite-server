//! Guards applied to a respawn signal before it may mutate version state:
//! target liveness, route registration, and capability narrowing.

use super::super::handshake::{await_ready, ReadyOutcome};
use super::super::win_job::SupervisedChild;
use super::{WorkerManager, RESPAWN_RETRY_BASE_DELAY};
use crate::error::AppError;
use crate::inference_queue::{model_version_key, RespawnSignal};
use crate::registry::types::VersionStatus;
use crate::worker::protocol::RouteDecl;
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncRead};

/// May a respawn still touch this version? A signal can wait behind the
/// serial listener (or a crash backoff) while the version is torn down; only
/// serving states own a worker slot to replace. `Unloading`/`Failed` (and any
/// load-phase state belonging to a newer generation) must leave the teardown
/// to the unload path. Absent and shutdown also mean there is no live target.
pub(super) fn respawn_target_alive(
    registry: &crate::registry::ModelRegistry,
    shutdown_token: &tokio_util::sync::CancellationToken,
    model_name: &str,
    version: &str,
) -> bool {
    !shutdown_token.is_cancelled()
        && registry.get(model_name, Some(version)).is_some_and(|mv| {
            matches!(
                mv.status,
                VersionStatus::Ready | VersionStatus::Impaired | VersionStatus::Degraded
            )
        })
}

/// A replacement worker may only narrow a version's capability set: the set
/// is the intersection over the whole worker pool, so adopting one worker's
/// (possibly wider) handshake would advertise capabilities its siblings lack.
pub(super) fn intersect_respawn_capabilities(
    current: Option<crate::domain::CapabilitySet>,
    replacement: crate::domain::CapabilitySet,
) -> crate::domain::CapabilitySet {
    current.map_or(replacement, |current| current.intersection(&replacement))
}

/// True when the slot still has a live process, derived from process facts
/// rather than map presence alone.
///
/// A `WorkerProcess` record can outlive its process: the crash monitor clears
/// the registry pid but leaves the record behind, and a retryable respawn
/// failure can return before the record is removed. Map presence alone would
/// then mistake a dead slot for a recovered one and drop the retry, stranding
/// the slot until an operator reloads the model. Both facts must therefore
/// agree: the registry names a pid (`mark_worker_stopped` clears it on crash,
/// `replace_worker` sets it only after a replacement handshakes) and the
/// manager still tracks a process record (removed on teardown and before a
/// spawn attempt). A pid left over from a failed replacement still fails the
/// record half, so the retry is re-sent instead of staying suppressed.
pub(super) async fn respawn_slot_is_live(
    wm: &WorkerManager,
    model_name: &str,
    version: &str,
    worker_id: u32,
) -> bool {
    let registry_pid = wm.registry.get(model_name, Some(version)).and_then(|mv| {
        mv.workers
            .iter()
            .find(|w| w.worker_id.as_u32() == worker_id)
            .and_then(|w| w.pid)
    });
    if registry_pid.is_none() {
        return false;
    }
    let key = model_version_key(model_name, version);
    wm.workers
        .read()
        .await
        .get(&key)
        .is_some_and(|procs| procs.iter().any(|p| p.worker_id == worker_id))
}

/// Wait for the replacement's ready line, racing the server shutdown token.
///
/// Mirrors the load path: shutdown outraces `startup_timeout`, so a respawn
/// running from the detached retry task cannot keep a child starting while
/// the server exits, and the hard-exit paths cannot rely on process teardown
/// to reap it. The child is killed and reaped here. Every failure derives the
/// slot's status from the facts at failure time; `Internal` is not retryable,
/// so shutdown never schedules another attempt.
#[allow(clippy::too_many_arguments)]
pub(super) async fn await_respawn_ready<R, S>(
    wm: &WorkerManager,
    child: &mut SupervisedChild,
    reader: &mut R,
    ready_line: &mut Vec<u8>,
    stderr: &mut S,
    model_name: &str,
    version: &str,
    worker_id: u32,
    startup_timeout: Duration,
    worker_kill_timeout: f32,
    tunables: &crate::config::ServerTunables,
) -> Result<ReadyOutcome, AppError>
where
    R: AsyncBufRead + Unpin,
    S: AsyncRead + Unpin,
{
    let context = format!("worker {worker_id} for {model_name} v{version}");
    let outcome = tokio::select! {
        _ = wm.shutdown_token.cancelled() => {
            let status = wm.derive_spawn_failure_status(model_name, version, worker_id);
            wm.set_version_status(model_name, version, status);
            let _ = child.start_kill();
            let _ = tokio::time::timeout(
                Duration::from_secs_f32(worker_kill_timeout),
                child.wait(),
            )
            .await;
            return Err(AppError::Internal(format!(
                "respawn of {context} cancelled: server shutting down"
            )));
        }
        result = await_ready(reader, ready_line, startup_timeout, &context) => result,
    };
    match outcome {
        Ok(outcome) => Ok(outcome),
        Err(AppError::InferenceTimeout(_)) => {
            let status = wm.derive_spawn_failure_status(model_name, version, worker_id);
            wm.set_version_status(model_name, version, status);
            // A replacement that hangs before ready leaves no trace in the
            // server log: its stderr is not streamed until the handshake
            // succeeds. Kill it first (so the pipe reaches EOF instead of
            // waiting out the drain deadline), retain the bounded stderr
            // tail, and attach it to the timeout so the operator can see
            // where the start got stuck.
            let _ = child.start_kill();
            let _ =
                tokio::time::timeout(Duration::from_secs_f32(worker_kill_timeout), child.wait())
                    .await;
            let stderr_tail = super::drain_worker_stderr(&mut *stderr, tunables).await;
            Err(AppError::InferenceTimeout(super::startup_timeout_message(
                &stderr_tail,
                &String::from_utf8_lossy(ready_line),
            )))
        }
        Err(e) => {
            let status = wm.derive_spawn_failure_status(model_name, version, worker_id);
            wm.set_version_status(model_name, version, status);
            Err(e)
        }
    }
}

/// True when the respawn may proceed; false when the target was torn down
/// while the signal waited. An absent model stays a hard error so a misrouted
/// signal still feeds the failure metric and retry path.
/// Spawn/handshake failures are allowed to be transient. `Internal` covers
/// the stale-signal drop and JSON handshake corruption — deterministic, so
/// retrying only burns the budget.
pub(super) fn is_retryable_respawn_error(err: &AppError) -> bool {
    matches!(
        err,
        AppError::InferenceTimeout(_)
            | AppError::WorkerCrashed(_)
            | AppError::Io(_)
            | AppError::Backend(_)
    )
}

/// Delay before retry `attempt` (1-based), or `None` when the error is
/// permanent or `max_retries` is exhausted (0 disables retrying).
pub(super) fn respawn_retry_delay(
    err: &AppError,
    attempt: u32,
    max_retries: u32,
) -> Option<Duration> {
    if attempt == 0 || attempt > max_retries || !is_retryable_respawn_error(err) {
        return None;
    }
    Some(RESPAWN_RETRY_BASE_DELAY * 2u32.pow(attempt - 1))
}

impl WorkerManager {
    /// Clear the retry streak after a successful respawn of the slot.
    pub(super) fn clear_respawn_retry(&self, signal: &RespawnSignal) {
        self.respawn_retries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(
                signal.model_name.clone(),
                signal.version.clone(),
                signal.worker_id,
            ));
    }

    /// Derive the version state to leave behind when THIS slot's spawn fails,
    /// from the worker facts AT CALL TIME (see the spawn-site comment). Sync —
    /// `try_read`, never await — because the failure callers are
    /// `inspect_err` closures that cannot await. A contended outlier lock
    /// degrades to "no outlier state", i.e. registry siblings count as usable:
    /// the safe direction (`Impaired`, still serving) rather than a spurious
    /// `Degraded` that takes a healthy model out of service.
    pub(super) fn derive_spawn_failure_status(
        &self,
        model_name: &str,
        version: &str,
        worker_id: u32,
    ) -> VersionStatus {
        let key = model_version_key(model_name, version);
        let outlier = self
            .outlier_states
            .try_read()
            .ok()
            .and_then(|guard| guard.get(&key).cloned());
        let siblings_usable = self
            .registry
            .get(model_name, Some(version))
            .map(|mv| {
                mv.workers
                    .iter()
                    .filter(|w| w.worker_id.as_u32() != worker_id)
                    .filter(|w| {
                        outlier
                            .as_deref()
                            .map(|o| o.is_usable_observed(w.worker_id.as_u32() as usize))
                            .unwrap_or(true)
                    })
                    .count()
            })
            .unwrap_or(0);
        if siblings_usable > 0 {
            VersionStatus::Impaired
        } else {
            VersionStatus::Degraded
        }
    }
}

pub(super) fn check_respawn_target(
    wm: &WorkerManager,
    model_name: &str,
    version: &str,
    worker_id: u32,
    reason: &'static str,
) -> Result<bool, AppError> {
    if respawn_target_alive(&wm.registry, &wm.shutdown_token, model_name, version) {
        return Ok(true);
    }
    if wm.registry.get(model_name, Some(version)).is_none() {
        return Err(AppError::ModelNotFound(format!(
            "{} v{}",
            model_name, version
        )));
    }
    tracing::info!(
        model = %model_name, version = %version, worker_id,
        reason,
        "Dropping stale respawn signal; version is no longer serving"
    );
    Ok(false)
}

/// Register the replacement's custom routes only while the version is still
/// live. The liveness check runs under the route-table write lock: an unload
/// flips the status before it removes routes, so either this insert lands
/// before the removal (and is removed with the generation) or the check sees
/// the torn-down status and leaves the map untouched.
pub(super) async fn register_respawn_routes(
    wm: &WorkerManager,
    model_name: &str,
    version: &str,
    routes: Vec<RouteDecl>,
) -> Result<(), AppError> {
    let registered = wm
        .upsert_routes_if_alive(model_name, version, routes, || {
            respawn_target_alive(&wm.registry, &wm.shutdown_token, model_name, version)
        })
        .await;
    if registered {
        Ok(())
    } else {
        Err(AppError::Internal(format!(
            "respawn of {model_name} {version} aborted: torn down concurrently"
        )))
    }
}
