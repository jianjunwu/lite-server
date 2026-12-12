//! Worker process management: child spawn/monitor/respawn, endpoint
//! construction, and stderr capture/classification for crash diagnostics.

use super::hooks::{execute_hook, policies_from_config};
use super::launch::{
    ensure_supported_backend, python_launch_spec, rust_launch_spec, PythonWorkerParams,
    RustWorkerParams,
};
use super::win_job::{close_job, terminate_tree, SupervisedChild};
use super::{HookTasks, WorkerManager, WorkerProcess};
use crate::registry::types::*;
use crate::worker::protocol::*;
use crate::{
    error::AppError,
    inference_queue::{model_version_key, RespawnSignal},
};

/// Await a worker's natural exit, bounded by its `kill_timeout`; escalate to
/// the monitor's SIGKILL (via `shutdown_tx`) only when the worker is hung
/// (never read the graceful-stop message). Always waits for the reap — an
/// un-reaped worker is an orphan whose ZMQ auto-reconnect steals the
/// re-bound socket on reload/restart. Returns true when SIGKILL escalation
/// fired (the worker never consumed the stop message).
pub(super) async fn stop_worker_gracefully(
    proc: &mut super::WorkerProcess,
    model_name: &str,
    version: &str,
) -> bool {
    match proc.done_rx.take() {
        None => {
            if let Some(tx) = proc.shutdown_tx.take() {
                let _ = tx.send(());
            }
            false
        }
        Some(rx) => {
            tokio::pin!(rx);
            let mut escalated = false;
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    _ = tokio::time::sleep(proc.kill_timeout) => {
                        if escalated {
                            break;
                        }
                        escalated = true;
                        tracing::warn!(
                            model = %model_name, version = %version,
                            worker_id = proc.worker_id,
                            "Worker did not exit gracefully within kill_timeout; SIGKILLing"
                        );
                        if let Some(tx) = proc.shutdown_tx.take() {
                            let _ = tx.send(());
                        }
                    }
                }
            }
            escalated
        }
    }
}
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Has the worker's reap signal already fired (the process exited on its
/// own)? Resolved either by the monitor's send or by its end of the channel
/// dropping. The graceful recycle path uses this to avoid queueing a stop
/// for a dead peer — ZMQ PAIR replays it to the replacement on reconnect
/// On a resolved channel the receiver is TAKEN OUT: a completed
/// oneshot panics when polled again, so `stop_worker_gracefully` must find
/// `done_rx` already gone.
fn worker_already_reaped(proc: &mut WorkerProcess) -> bool {
    let reaped = proc
        .done_rx
        .as_mut()
        .map(|rx| !matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)))
        .unwrap_or(false);
    if reaped {
        proc.done_rx.take();
    }
    reaped
}
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::sync::oneshot;
use tokio::time::timeout;
use tracing::{error, info, warn};

// ===== stderr capture (crash diagnostics) =====

/// Trailing stderr lines folded into the crash message. Python tracebacks put
/// the actionable error on the last line.
const WORKER_STDERR_TAIL_LINES: usize = 5;

/// Return the last `n` lines of `text`, in order. `n == 0` or empty input
/// yields an empty string.
fn tail_lines(text: &str, n: usize) -> String {
    if n == 0 {
        return String::new();
    }
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(n);
    lines[start..].join("\n")
}

/// Read up to `cap_bytes` bytes from `stderr` (or until EOF), bounded by
/// `deadline`, and return the last [`WORKER_STDERR_TAIL_LINES`]
/// lines. Surfaces a crashed worker's real traceback in the error message
/// instead of a bare "worker exited before ready". Generic over the reader so
/// it is unit-testable without spawning a real process.
async fn drain_worker_stderr_bounded<R>(stderr: R, deadline: Duration, cap_bytes: usize) -> String
where
    R: AsyncRead + Unpin,
{
    let mut reader = stderr;
    let mut cap: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut buf = [0u8; 4096];

    let read_loop = async {
        loop {
            match reader.read(&mut buf).await {
                Ok(0) => break,
                Ok(k) => {
                    let remaining = cap_bytes.saturating_sub(cap.len());
                    if remaining == 0 {
                        break;
                    }
                    let take = k.min(remaining);
                    cap.extend_from_slice(&buf[..take]);
                    if cap.len() >= cap_bytes {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    };

    let _ = timeout(deadline, read_loop).await;
    tail_lines(&String::from_utf8_lossy(&cap), WORKER_STDERR_TAIL_LINES)
}

/// Production wrapper: drains worker stderr with the configured deadline and
/// capture bound (`tunables:` in server.yaml).
pub(super) async fn drain_worker_stderr<R>(
    stderr: R,
    tunables: &crate::config::ServerTunables,
) -> String
where
    R: AsyncRead + Unpin,
{
    drain_worker_stderr_bounded(
        stderr,
        Duration::from_secs_f32(tunables.worker_stderr_drain_secs),
        tunables.worker_stderr_tail_bytes,
    )
    .await
}

/// Classify a stderr line from the Python worker into a tracing level.
pub(super) fn classify_stderr_line(line: &str) -> tracing::Level {
    let trimmed = line.trim();
    if trimmed.starts_with("[ERROR]") {
        tracing::Level::ERROR
    } else if trimmed.starts_with("[WARN]") {
        tracing::Level::WARN
    } else if trimmed.starts_with("[INFO]") {
        tracing::Level::INFO
    } else {
        tracing::Level::DEBUG
    }
}

/// Strip the [LEVEL] prefix from a stderr line, returning the message content.
pub(super) fn strip_level_prefix(line: &str) -> &str {
    let trimmed = line.trim();
    trimmed
        .strip_prefix("[ERROR]")
        .or_else(|| trimmed.strip_prefix("[WARN]"))
        .or_else(|| trimmed.strip_prefix("[INFO]"))
        .or_else(|| trimmed.strip_prefix("[DEBUG]"))
        .unwrap_or(trimmed)
        .trim()
}

/// Emit a single stderr line at the given tracing level.
pub(super) fn emit_stderr_line(
    level: tracing::Level,
    msg: &str,
    worker_id: usize,
    model: &str,
    version: &str,
) {
    super::log_buffer::push(
        model,
        version,
        worker_id as u32,
        super::log_buffer::level_label(level),
        msg,
    );
    match level {
        tracing::Level::ERROR => {
            tracing::error!(worker_id = worker_id, model = %model, version = %version, "{}", msg);
        }
        tracing::Level::WARN => {
            tracing::warn!(worker_id = worker_id, model = %model, version = %version, "{}", msg);
        }
        tracing::Level::INFO => {
            tracing::info!(worker_id = worker_id, model = %model, version = %version, "{}", msg);
        }
        _ => {
            tracing::debug!(worker_id = worker_id, model = %model, version = %version, "{}", msg);
        }
    }
}

/// Bounded self-heal for a failed replacement start. Once a respawn fails the
/// slot has no process, and with the default `health_check_kill_threshold = 0`
/// nothing else re-spawns it: one environmental hiccup (load spike, slow
/// network disk) would strand the slot until an operator reloads the model.
/// The retry count is per-model config (`respawn_max_retries`); transient
/// failures back off from `RESPAWN_RETRY_BASE_DELAY`, while a stale signal or
/// a registry/config error is never retried.
#[cfg(not(test))]
const RESPAWN_RETRY_BASE_DELAY: Duration = Duration::from_secs(2);
#[cfg(test)]
const RESPAWN_RETRY_BASE_DELAY: Duration = Duration::from_millis(50);

/// Spawn/handshake failures are allowed to be transient. `Internal` covers
/// the stale-signal drop and JSON handshake corruption — deterministic, so
/// retrying only burns the budget.
fn is_retryable_respawn_error(err: &AppError) -> bool {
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
fn respawn_retry_delay(err: &AppError, attempt: u32, max_retries: u32) -> Option<Duration> {
    if attempt == 0 || attempt > max_retries || !is_retryable_respawn_error(err) {
        return None;
    }
    Some(RESPAWN_RETRY_BASE_DELAY * 2u32.pow(attempt - 1))
}

/// Build the diagnosis attached to a startup timeout: the replacement's
/// bounded stderr tail plus whatever partial ready line it had written (a
/// worker that prints without a newline before hanging would otherwise leave
/// no trace at all).
fn startup_timeout_message(stderr_tail: &str, ready_line: &str) -> String {
    const PARTIAL_CAP: usize = 512;
    let mut msg = String::from("worker startup timeout");
    let stderr_tail = stderr_tail.trim();
    if !stderr_tail.is_empty() {
        msg.push_str("; stderr tail: ");
        msg.push_str(stderr_tail);
    }
    let partial = ready_line.trim();
    if !partial.is_empty() {
        let len = partial.chars().count();
        let tail: String = if len > PARTIAL_CAP {
            partial.chars().skip(len - PARTIAL_CAP).collect()
        } else {
            partial.to_string()
        };
        msg.push_str("; partial stdout: ");
        msg.push_str(&tail);
    }
    msg
}

// ===== spawn / monitor helpers =====

/// How a monitored worker process terminated. Passed to the `on_exit`
/// callback of [`spawn_worker_monitor`]: `Clean` skips in-flight cleanup
/// (the unload path's client drop handles it), while `Crash`/`Killed` must
/// fail in-flight requests fast — ZMQ PAIR has no peer-disconnect event,
/// so waiters would otherwise hang until their caller-side timeouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkerExitKind {
    /// Zero exit status (graceful stop / intentional exit).
    Clean,
    /// Unexpected non-zero exit outside a drain, or the wait itself failed.
    Crash,
    /// Supervisor-initiated kill via the shutdown channel (health-check
    /// kill escalation, or an unload's kill grace expiring). A non-zero
    /// exit observed while draining also classifies here — teardown is
    /// expected, so it must not count as a crash.
    Killed,
}

/// Grace window after a respawn during which a Clean exit is treated as a
/// crash (stale-stop replay): the replacement consumed a stop message
/// queued for its predecessor on the reused PAIR socket and exited 0.
/// Legitimate Clean exits never happen spontaneously — a worker exits 0 only
/// on a stop request, and by then its monitor is torn down (unload) or the
/// slot is mid-recycle (whose own respawn re-resets the flags it sets here).
/// 30s covers connect → consume → teardown of a replayed stop with margin.
const RESPAWN_CLEAN_GRACE: Duration = Duration::from_secs(30);

/// Side effects the crash handler may trigger beyond its local bookkeeping.
/// Assembled at the monitor construction site. `refresh_status` re-derives the
/// version's readiness from live facts immediately (the periodic coordinator
/// may be disabled); `respawn_tx` enqueues the delayed crash-restart path.
#[derive(Default)]
pub(crate) struct CrashRecovery {
    pub respawn_tx: Option<tokio::sync::mpsc::Sender<RespawnSignal>>,
    pub refresh_status: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Terminating signal of a Unix exit status. Other platforms report none.
#[cfg(unix)]
fn terminating_signal(status: &std::process::ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    status.signal()
}

#[cfg(not(unix))]
fn terminating_signal(_status: &std::process::ExitStatus) -> Option<i32> {
    None
}

/// The single crash-bookkeeping closure for both monitor sites (initial
/// spawn + respawn): a non-clean exit fails in-flight requests fast, marks
/// the slot dead so routing stops sending new work to a process that can
/// never reply, and flips the registry entry to Stopped. Clean exits are
/// ignored (graceful unload has its own teardown path). The dead flag
/// outlives ejection timeouts; only a respawned replacement (`reset`)
/// revives the slot.
#[allow(clippy::too_many_arguments)]
pub(crate) fn crash_exit_handler(
    fail_client: Option<Arc<crate::transport::zmq::WorkerZmqClient>>,
    outlier: Option<Arc<crate::inference_queue::OutlierState>>,
    registry: Arc<crate::registry::ModelRegistry>,
    model_name: String,
    version: String,
    worker_id: u32,
    worker_pid: Option<u32>,
    recovery: CrashRecovery,
) -> impl FnOnce(WorkerExitKind) + Send + 'static {
    crash_exit_handler_with_grace(
        fail_client,
        outlier,
        registry,
        model_name,
        version,
        worker_id,
        worker_pid,
        None,
        recovery,
    )
}

/// `crash_exit_handler` with an optional Clean-exit grace window: a Clean
/// exit observed within `clean_grace` of handler creation is reclassified as
/// a crash (fail_all + mark_dead + Stopped — deliberately NO auto-respawn,
/// bounding kill→respawn loops; health-check kill escalation, when enabled,
/// is the self-heal path). Used for respawned replacements, where a Clean
/// exit moments after startup means the worker consumed a stale stop
/// replayed on the reused PAIR socket.
#[allow(clippy::too_many_arguments)]
pub(crate) fn crash_exit_handler_with_grace(
    fail_client: Option<Arc<crate::transport::zmq::WorkerZmqClient>>,
    outlier: Option<Arc<crate::inference_queue::OutlierState>>,
    registry: Arc<crate::registry::ModelRegistry>,
    model_name: String,
    version: String,
    worker_id: u32,
    worker_pid: Option<u32>,
    clean_grace: Option<Duration>,
    recovery: CrashRecovery,
) -> impl FnOnce(WorkerExitKind) + Send + 'static {
    let spawned_at = std::time::Instant::now();
    move |kind| {
        let mut reclassified_clean = false;
        let kind = match kind {
            WorkerExitKind::Clean if clean_grace.is_some_and(|g| spawned_at.elapsed() < g) => {
                error!(
                    model = %model_name, version = %version, worker_id,
                    "Replacement exited cleanly within the respawn grace window; \
                     likely consumed a stale stop replayed on the reused PAIR \
                     socket — treating as crash (no auto-respawn)"
                );
                reclassified_clean = true;
                WorkerExitKind::Crash
            }
            other => other,
        };
        let reason = match kind {
            WorkerExitKind::Crash => "worker process exited unexpectedly",
            WorkerExitKind::Killed => "worker terminated by supervisor",
            // Clean exit: the unload path's client drop handles in-flight
            // requests — no spurious fail on stops.
            WorkerExitKind::Clean => return,
        };
        // A LATE exit event from a previous
        // occupant of this slot must not poison the current one. After a
        // reap-timeout respawn the replacement owns the slot (shared ZMQ
        // client, shared OutlierState, registry entry with the new pid);
        // the old worker's delayed death would otherwise fail_all the
        // replacement's in-flight requests, mark the healthy slot dead
        // (no recovery except another respawn — permanent NoLiveWorkers for
        // single-worker versions), and flip the live registry entry to
        // Stopped. Act only when the registry still names this handler's
        // pid for the slot; a mismatch (replacement present, entry gone)
        // discards the event as stale. `None` pid = unknown, act as before.
        if let Some(pid) = worker_pid {
            let current_pid = registry.get(&model_name, Some(&version)).and_then(|mv| {
                mv.workers
                    .iter()
                    .find(|w| w.worker_id.as_u32() == worker_id)
                    .and_then(|w| w.pid)
            });
            if current_pid != Some(pid) {
                info!(
                    model = %model_name, version = %version, worker_id,
                    "Discarding stale {kind:?} exit event for pid {pid} \
                     (slot's current occupant: {current_pid:?})"
                );
                return;
            }
        }
        // Count only genuine crashes; a supervisor kill or the clean unload
        // path is an expected exit, not a failure.
        if matches!(kind, WorkerExitKind::Crash) {
            crate::metrics::prometheus::record_worker_crash(&model_name, &version);
        }
        if let Some(c) = &fail_client {
            c.fail_all(reason);
        }
        if let Some(o) = &outlier {
            o.mark_dead(worker_id as usize);
        }
        registry.mark_worker_stopped(&model_name, &version, worker_id);

        // Readiness must reflect the death immediately: `reconcile_status_now`
        // derives Impaired/Degraded from the facts above rather than waiting
        // for the periodic coordinator (which may be disabled entirely).
        if let Some(refresh) = &recovery.refresh_status {
            refresh();
        }

        // A stale-stop replay is bookkeeping-only: it must not feed the
        // crash-restart loop, which would ping-pong stop messages forever.
        if !reclassified_clean && matches!(kind, WorkerExitKind::Crash) {
            if let Some(tx) = &recovery.respawn_tx {
                if tx
                    .try_send(RespawnSignal {
                        model_name: model_name.clone(),
                        version: version.clone(),
                        worker_id,
                        reason: "crash",
                        graceful: false,
                        delayed: false,
                    })
                    .is_err()
                {
                    warn!(
                        model = %model_name, version = %version, worker_id,
                        "Crash restart signal dropped: respawn channel is full"
                    );
                }
            }
        }
    }
}

/// Read ONE line from a perpetual stderr pipe,
/// capping the buffered bytes at `cap`. The startup-time drain has the
/// `worker_stderr_tail_bytes` cap, but the long-lived loggers used a bare
/// `read_until(b'\n')` — a worker printing a huge object without a newline
/// (tensor repr, minified JSON) made the host accumulate the entire line in
/// RAM per worker. An overlong line is truncated to `cap` bytes plus a
/// marker, and the remainder up to the newline is discarded so the next
/// call starts at the next line. Returns Ok(0) on EOF.
pub(super) async fn read_stderr_line_bounded<R>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    cap: usize,
) -> std::io::Result<usize>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    buf.clear();
    let n = (&mut *reader)
        .take(cap as u64 + 1)
        .read_until(b'\n', buf)
        .await?;
    if n == 0 {
        return Ok(0);
    }
    if !buf.ends_with(b"\n") {
        // Overlong line: truncate, then discard through the newline.
        buf.truncate(cap);
        buf.extend_from_slice(b"...[truncated]");
        let mut scratch = Vec::new();
        loop {
            scratch.clear();
            let m = reader.read_until(b'\n', &mut scratch).await?;
            if m == 0 || scratch.ends_with(b"\n") {
                break;
            }
        }
    }
    Ok(n)
}

/// Does the registry's CURRENT entry for this
/// slot still name the process `pid`? A detached respawn re-warm completes
/// after a possible reload swapped every map under the same key — acting on
/// a map lookup at completion time would force-eject / mark Degraded the
/// NEW generation for the OLD one's failure. Same pid-guard shape as the
/// late-on_exit guard.
pub(super) fn slot_occupied_by(
    registry: &crate::registry::ModelRegistry,
    model_name: &str,
    version: &str,
    worker_id: u32,
    pid: Option<u32>,
) -> bool {
    registry.get(model_name, Some(version)).and_then(|mv| {
        mv.workers
            .iter()
            .find(|w| w.worker_id.as_u32() == worker_id)
            .and_then(|w| w.pid)
    }) == pid
}

/// Spawn a background task that monitors a worker child process.
/// - If the process exits on its own (crash, OOM kill), logs the event and runs cleanup.
/// - If a shutdown signal is sent via `shutdown_rx`, kills the process and runs cleanup.
/// - Fires lifecycle hooks (on_exit / on_error) if configured.
///
/// Health probing lives in the inference queue's health checker (single probe
/// loop with eject → kill escalation); this task owns only process lifecycle.
///
/// Returns a receiver that resolves once the child has been reaped (natural
/// exit or kill confirmed). Callers that need orphan-free shutdown must await
/// it; otherwise the process may outlive the server and steal the re-bound
/// ZMQ socket after a restart.
// allow: the worker lifecycle monitor pipeline (child/shutdown channel/hooks/
// draining and other heterogeneous parts), assembled at one lifecycle site.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_worker_monitor(
    // The child arrives bundled with its Windows process-tree guard: the
    // monitor owns both so the Job Object is released only after the reap
    // (a graceful stop's ZMQ teardown always completes first), and the kill
    // arm below terminates the whole tree through it.
    SupervisedChild { mut child, job }: SupervisedChild,
    model_name: &str,
    version: &str,
    worker_id: u32,
    mut shutdown_rx: oneshot::Receiver<()>,
    on_exit: impl FnOnce(WorkerExitKind) + Send + 'static,
    hooks: Option<Arc<crate::config::WorkerHooksConfig>>,
    hook_tasks: HookTasks,
    draining: Arc<AtomicBool>,
) -> oneshot::Receiver<()> {
    let (done_tx, done_rx) = oneshot::channel::<()>();
    let model = model_name.to_string();
    let ver = version.to_string();
    let hook_vars: Vec<(String, String)> = vec![
        ("$MODEL".to_string(), model_name.to_string()),
        ("$VERSION".to_string(), version.to_string()),
        ("$WORKER_ID".to_string(), worker_id.to_string()),
    ];
    tokio::spawn(async move {
        let kind = tokio::select! {
            result = child.wait() => {
                match result {
                    Ok(status) => {
                        if status.success() {
                            info!(
                                model = %model, version = %ver, worker_id,
                                "Worker process exited cleanly"
                            );
                            if let Some(ref h) = hooks {
                                execute_hook("exit", h, hook_vars.clone(), &hook_tasks);
                            }
                            WorkerExitKind::Clean
                        } else {
                            let exit_code = status.code().unwrap_or(-1);
                            let signal = terminating_signal(&status);
                            // During draining/shutdown, a worker exit (including via
                            // signal) is expected — the server is shutting workers down.
                            // Log at WARN instead of ERROR, skip the error hook, and
                            // classify as Killed so crash metrics/respawn stay silent.
                            // Outside of draining this is a real worker crash.
                            if draining.load(Ordering::Relaxed) {
                                warn!(
                                    model = %model, version = %ver, worker_id,
                                    exit_code, signal = ?signal,
                                    "Worker process exited during drain (not unexpected)"
                                );
                                WorkerExitKind::Killed
                            } else {
                                match signal {
                                    Some(sig) => error!(
                                        model = %model, version = %ver, worker_id,
                                        exit_code, signal = sig,
                                        "Worker process exited unexpectedly"
                                    ),
                                    None => error!(
                                        model = %model, version = %ver, worker_id,
                                        exit_code,
                                        "Worker process exited unexpectedly"
                                    ),
                                }
                                // The numeric signal separates OOM kills
                                // (SIGKILL) from native faults (SIGSEGV/SIGILL).
                                if let Some(sig) = signal {
                                    crate::metrics::prometheus::record_worker_crash_signal(
                                        &model, &ver, sig,
                                    );
                                }
                                if let Some(ref h) = hooks {
                                    let mut vars = hook_vars.clone();
                                    vars.push(("$EXIT_CODE".to_string(), exit_code.to_string()));
                                    vars.push(("$REASON".to_string(), "crash".to_string()));
                                    execute_hook("error", h, vars, &hook_tasks);
                                }
                                WorkerExitKind::Crash
                            }
                        }
                    }
                    Err(e) => {
                        error!(
                            model = %model, version = %ver, worker_id,
                            error = %e,
                            "Failed to wait on worker process"
                        );
                        // The wait failed, not the child necessarily — but
                        // failing in-flight requests beats hanging them.
                        WorkerExitKind::Crash
                    }
                }
            }
            _ = &mut shutdown_rx => {
                info!(
                    model = %model, version = %ver, worker_id,
                    "Shutting down worker process"
                );
                // Windows: kill the whole job (worker + descendants) first;
                // no-op on Unix and when job assignment failed. The direct
                // child kill below stays as the universal fallback.
                terminate_tree(job.as_ref());
                let _ = child.kill().await;
                WorkerExitKind::Killed
            }
        };
        // Closing the job terminates any remaining descendants. Waiters must
        // not observe the reap or the exit callback before the tree is gone.
        close_job(job);
        on_exit(kind);

        // Signal that the child has been reaped (kill confirmed or natural
        // exit observed). Receivers that already dropped are fine.
        let _ = done_tx.send(());
    });
    done_rx
}

/// Sliding window for the process-wide crash-restart budget.
const CRASH_RESTART_WINDOW: Duration = Duration::from_secs(60);
/// Upper bound of the deterministic jitter added to a crash-restart delay.
const CRASH_RESTART_MAX_JITTER_MS: u64 = 250;

/// Per-slot crash-restart backoff state. The streak survives successful
/// respawns: it resets only after the slot has been crash-free for
/// `crash_restart_reset_secs`, so a flapping worker keeps backing off instead
/// of restarting on every crash.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct CrashRestartState {
    attempts: usize,
    last_crash: Option<std::time::Instant>,
}

/// Crash-restart knobs resolved from a model's config at signal time.
#[derive(Debug, Clone, Copy)]
pub(super) struct CrashRestartConfig {
    enabled: bool,
    initial_delay: Duration,
    max_delay: Duration,
    max_fast_attempts: usize,
    slow_delay: Duration,
    reset_after: Duration,
    rate_limit_per_minute: usize,
}

impl CrashRestartConfig {
    fn from_model(config: &crate::config::ModelConfig) -> Self {
        Self {
            enabled: config.crash_restart_enabled,
            initial_delay: Duration::from_secs_f32(config.crash_restart_initial_delay_secs),
            max_delay: Duration::from_secs_f32(config.crash_restart_max_delay_secs),
            max_fast_attempts: config.crash_restart_max_fast_attempts,
            slow_delay: Duration::from_secs_f32(config.crash_restart_slow_delay_secs),
            reset_after: Duration::from_secs_f32(config.crash_restart_reset_secs),
            rate_limit_per_minute: config.crash_restart_rate_limit_per_minute,
        }
    }
}

/// Deterministic jitter in `0..250ms` derived from the slot identity and
/// attempt number: identical crash loops on different slots are spread out,
/// while a unit test can predict the value.
fn crash_restart_jitter(model: &str, version: &str, worker_id: u32, attempt: usize) -> Duration {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (model, version, worker_id, attempt).hash(&mut hasher);
    Duration::from_millis(hasher.finish() % CRASH_RESTART_MAX_JITTER_MS)
}

/// Compute the next crash-restart delay and advance the slot + process-wide
/// state. `None` when crash restart is disabled.
///
/// - A streak older than `reset_after` starts over at attempt 1.
/// - Attempts 1..=`max_fast_attempts` use `initial × 2^(attempt−1)`, capped
///   at `max_delay`; later attempts use `slow_delay`.
/// - When the sliding one-minute budget is full, the delay is forced to
///   `slow_delay` and the slot does NOT consume a budget ticket — the burst
///   is deferred instead of dropped, and the budget keeps counting only the
///   restarts it actually admits.
#[allow(clippy::too_many_arguments)]
fn next_crash_restart_delay(
    config: &CrashRestartConfig,
    state: &mut CrashRestartState,
    window: &mut std::collections::VecDeque<std::time::Instant>,
    model: &str,
    version: &str,
    worker_id: u32,
    now: std::time::Instant,
) -> Option<Duration> {
    if !config.enabled {
        return None;
    }
    if state
        .last_crash
        .is_some_and(|last| now.saturating_duration_since(last) > config.reset_after)
    {
        state.attempts = 0;
    }
    state.last_crash = Some(now);
    state.attempts += 1;

    // Insertion order is chronological, so pruning from the front is enough.
    while window
        .front()
        .is_some_and(|t| now.saturating_duration_since(*t) >= CRASH_RESTART_WINDOW)
    {
        window.pop_front();
    }
    let rate_limited =
        config.rate_limit_per_minute > 0 && window.len() >= config.rate_limit_per_minute;

    let base = if rate_limited {
        config.slow_delay
    } else {
        if config.rate_limit_per_minute > 0 {
            window.push_back(now);
        }
        if state.attempts <= config.max_fast_attempts {
            // Cap the exponent: higher values are truncated by max_delay and
            // Duration::mul_f64 would overflow.
            let shift = state.attempts.saturating_sub(1).min(20) as i32;
            config
                .initial_delay
                .mul_f64(2f64.powi(shift))
                .min(config.max_delay)
        } else {
            config.slow_delay
        }
    };
    // A zero base means "restart immediately"; jitter would only add latency.
    if base.is_zero() {
        Some(base)
    } else {
        Some(base + crash_restart_jitter(model, version, worker_id, state.attempts))
    }
}

impl WorkerManager {
    /// Start the respawn listener. Must be called once after construction.
    pub async fn start_respawn_listener(self: &Arc<Self>) {
        // Remember the Arc for event-driven status refreshes assembled by
        // monitor sites that only hold `&self` (initial load).
        let _ = self.self_weak.set(Arc::downgrade(self));
        let mut rx_guard = self.respawn_rx.lock().await;
        if let Some(mut rx) = rx_guard.take() {
            let wm = Arc::downgrade(self);
            let shutdown = self.shutdown_token.clone();
            tokio::spawn(async move {
                // Exit on shutdown — a rolling-recycle signal can arrive
                // up to recycle_drain_timeout after its trigger, i.e. while
                // the unload sweep is running; spawning a worker then would
                // leak it past the sweep. The is_cancelled re-check covers a
                // signal that raced the token in the same select iteration.
                loop {
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        signal = rx.recv() => {
                            let Some(signal) = signal else { break };
                            if shutdown.is_cancelled() {
                                info!(
                                    model = %signal.model_name, version = %signal.version,
                                    worker_id = signal.worker_id,
                                    "Dropping respawn signal; server is shutting down"
                                );
                                continue;
                            }
                            if let Some(wm) = wm.upgrade() {
                                // A fresh crash signal is scheduled behind its
                                // backoff, not respawned inline: the wait must
                                // not block the serial listener for other
                                // models. The delayed re-send comes back
                                // through this same loop and respawns.
                                if signal.reason == "crash" && !signal.delayed {
                                    wm.schedule_crash_restart(&signal).await;
                                    continue;
                                }
                                info!(
                                    model = %signal.model_name, version = %signal.version,
                                    worker_id = signal.worker_id, reason = signal.reason,
                                    graceful = signal.graceful,
                                    "Respawning worker"
                                );
                                if let Err(e) = wm
                                    .respawn_worker(
                                        &signal.model_name,
                                        &signal.version,
                                        signal.worker_id,
                                        signal.reason,
                                        signal.graceful,
                                    )
                                    .await
                                {
                                    error!(
                                        model = %signal.model_name, version = %signal.version,
                                        worker_id = signal.worker_id,
                                        "Worker respawn failed: {}", e
                                    );
                                    wm.schedule_respawn_retry(&signal, &e).await;
                                } else {
                                    wm.clear_respawn_retry(&signal);
                                }
                            } else {
                                break; // WorkerManager dropped
                            }
                        }
                    }
                }
            });
        }
    }

    /// Resolve a fresh crash signal's backoff and schedule the delayed
    /// re-send off the serial listener. State is advanced here, at signal
    /// time, so the streak and the process-wide budget count attempts rather
    /// than successful restarts.
    async fn schedule_crash_restart(self: &Arc<Self>, signal: &RespawnSignal) {
        let Some(delay) = self.crash_restart_delay(signal) else {
            info!(
                model = %signal.model_name, version = %signal.version,
                worker_id = signal.worker_id,
                "Crash restart disabled; leaving the slot out of rotation"
            );
            return;
        };
        info!(
            model = %signal.model_name, version = %signal.version,
            worker_id = signal.worker_id, restart_in = ?delay,
            "Scheduling crash restart"
        );

        let wm = Arc::downgrade(self);
        let model_name = signal.model_name.clone();
        let version = signal.version.clone();
        let worker_id = signal.worker_id;
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let Some(wm) = wm.upgrade() else { return };
            if wm.shutdown_token.is_cancelled() {
                return;
            }
            // Unloaded, failed at load, or mid-unload while the backoff
            // slept: no serving generation to recover. Degraded is included —
            // that is exactly the state a crash-restart recovers from.
            let recoverable = wm
                .registry
                .get(&model_name, Some(&version))
                .is_some_and(|mv| {
                    matches!(
                        mv.status,
                        VersionStatus::Ready | VersionStatus::Impaired | VersionStatus::Degraded
                    )
                });
            if !recoverable {
                return;
            }
            // The crashed WorkerProcess entry stays in `workers` until a
            // respawn removes it, so its presence does not mean the slot is
            // alive. The outlier liveness flag is the authoritative signal:
            // it is marked dead by the crash handler and revived only by a
            // completed replacement (`reset`), so a rolling recycle or a
            // health-kill respawn that won the race leaves it false.
            let key = model_version_key(&model_name, &version);
            let slot_needs_restart = {
                let outliers = wm.outlier_states.read().await;
                outliers
                    .get(&key)
                    .map(|o| o.is_dead(worker_id as usize))
                    .unwrap_or(false)
            };
            if !slot_needs_restart {
                // Another recovery path already brought the slot back (or
                // the version's outlier state is gone with the generation).
                return;
            }
            if let Err(e) = wm.respawn_tx.try_send(RespawnSignal {
                model_name,
                version,
                worker_id,
                reason: "crash",
                graceful: false,
                delayed: true,
            }) {
                warn!(
                    worker_id,
                    "Crash restart signal dropped: respawn channel is full ({e})"
                );
            }
        });
    }

    /// Compute the crash-restart delay for a fresh signal from the model
    /// config at signal time (a reload's new knobs take effect next crash).
    fn crash_restart_delay(&self, signal: &RespawnSignal) -> Option<Duration> {
        let config = self
            .registry
            .get(&signal.model_name, Some(&signal.version))?;
        let config = CrashRestartConfig::from_model(&config.config);
        let slot = (
            signal.model_name.clone(),
            signal.version.clone(),
            signal.worker_id,
        );
        let mut states = self
            .crash_restart_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let state = states.entry(slot).or_default();
        let mut window = self
            .crash_restart_window
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        next_crash_restart_delay(
            &config,
            state,
            &mut window,
            &signal.model_name,
            &signal.version,
            signal.worker_id,
            std::time::Instant::now(),
        )
    }

    /// Build the event-driven status refresh for a version: the crash handler
    /// calls it right after marking a slot dead so readiness reflects the
    /// live facts even when `health_check_interval == 0`. None when the
    /// manager was never installed into an `Arc` (bare unit-test managers).
    pub(super) fn refresh_status_closure(
        &self,
        model_name: &str,
        version: &str,
    ) -> Option<Arc<dyn Fn() + Send + Sync>> {
        let weak = self.self_weak.get()?.clone();
        let model = model_name.to_string();
        let ver = version.to_string();
        Some(Arc::new(move || {
            let Some(wm) = weak.upgrade() else { return };
            let Ok(handle) = tokio::runtime::Handle::try_current() else {
                return;
            };
            let model = model.clone();
            let ver = ver.clone();
            handle.spawn(async move {
                wm.reconcile_status_now(&model, &ver).await;
            });
        }))
    }

    /// Respawn a single worker after it was killed (health-check kill escalation).
    /// Terminates the old worker first, then spawns a replacement and updates
    /// all registries. Failures are counted (WORKER_RESPAWN_FAILURES_TOTAL) —
    /// a replacement that never comes up must be metric-visible, not log-only.
    async fn respawn_worker(
        self: &Arc<Self>,
        model_name: &str,
        version: &str,
        worker_id: u32,
        reason: &'static str,
        graceful: bool,
    ) -> Result<(), AppError> {
        // A non-graceful (health-kill) signal for a slot already claimed by a
        // rolling recycle is stale: the recycle is replacing that very
        // process, and the listener is serial — acting now would hard-kill
        // the draining worker, or worse its fresh replacement.
        if !graceful {
            let key = model_version_key(model_name, version);
            let recycling = {
                let outliers = self.outlier_states.read().await;
                outliers
                    .get(&key)
                    .map(|o| o.is_recycling(worker_id as usize))
                    .unwrap_or(false)
            };
            if recycling {
                info!(
                    model = %model_name, version = %version, worker_id,
                    "Dropping stale health-kill signal; slot is mid-rolling-recycle"
                );
                return Ok(());
            }
        }
        let result = self
            .respawn_worker_inner(model_name, version, worker_id, reason, graceful)
            .await;
        if result.is_err() {
            crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
                .with_label_values(&[model_name, version, reason])
                .inc();
            // A failed rolling recycle must not strand the slot in the
            // recycling claim: fall back to a plain ejection so the
            // impairment stays visible (coordinator → Degraded) and the
            // circuit's half-open probe keeps a recovery path.
            if graceful {
                self.release_failed_recycle(model_name, version, worker_id)
                    .await;
            }
        }
        result
    }

    /// Schedule a bounded retry after a failed replacement start.
    ///
    /// Runs on the serial respawn listener, so the wait must not block it:
    /// the re-send happens from a detached task. The resend is skipped when
    /// the slot regained a live process in the meantime (another recovery
    /// path won the race), so a retry can never kill a healthy replacement.
    async fn schedule_respawn_retry(self: &Arc<Self>, signal: &RespawnSignal, err: &AppError) {
        let slot = (
            signal.model_name.clone(),
            signal.version.clone(),
            signal.worker_id,
        );
        // Config is read once per failure: a reload that changes the count
        // takes effect on the next failure, not mid-streak.
        let max_retries = self
            .registry
            .get(&signal.model_name, Some(&signal.version))
            .map(|mv| mv.config.respawn_max_retries.min(u32::MAX as usize) as u32)
            .unwrap_or(0);
        let (delay, attempt) = {
            let mut retries = self
                .respawn_retries
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let next = retries.get(&slot).copied().unwrap_or(0) + 1;
            match respawn_retry_delay(err, next, max_retries) {
                Some(delay) => {
                    retries.insert(slot.clone(), next);
                    (delay, next)
                }
                None => {
                    retries.remove(&slot);
                    if is_retryable_respawn_error(err) && next > max_retries {
                        error!(
                            model = %signal.model_name, version = %signal.version,
                            worker_id = signal.worker_id, max_retries,
                            "Respawn retry budget exhausted; slot stays out of rotation"
                        );
                    }
                    return;
                }
            }
        };
        info!(
            model = %signal.model_name, version = %signal.version,
            worker_id = signal.worker_id, attempt, retry_in = ?delay,
            "Scheduling respawn retry"
        );

        let wm = Arc::downgrade(self);
        let model_name = signal.model_name.clone();
        let version = signal.version.clone();
        let worker_id = signal.worker_id;
        let reason = signal.reason;
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let Some(wm) = wm.upgrade() else { return };
            if wm.shutdown_token.is_cancelled() {
                return;
            }
            if wm.registry.get(&model_name, Some(&version)).is_none() {
                // Unloaded while the retry slept: no slot left to recover.
                return;
            }
            let key = model_version_key(&model_name, &version);
            let slot_live = wm
                .workers
                .read()
                .await
                .get(&key)
                .map(|procs| procs.iter().any(|p| p.worker_id == worker_id))
                .unwrap_or(false);
            if slot_live {
                wm.respawn_retries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&(model_name, version, worker_id));
                return;
            }
            let _ = wm
                .respawn_tx
                .send(RespawnSignal {
                    model_name,
                    version,
                    worker_id,
                    reason,
                    // The old process is already gone, so the retry is a plain
                    // kill respawn, not a graceful recycle. Non-graceful also
                    // re-checks the recycling claim, so a retry can never race
                    // a fresh rolling recycle of the same slot. `delayed`
                    // marks a re-send, so a crash-reason retry is not
                    // backoff-scheduled a second time.
                    graceful: false,
                    delayed: true,
                })
                .await;
        });
    }

    /// Clear the retry streak after a successful respawn of the slot.
    fn clear_respawn_retry(&self, signal: &RespawnSignal) {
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
    fn derive_spawn_failure_status(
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
                            .map(|o| o.is_usable(w.worker_id.as_u32() as usize))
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

    async fn respawn_worker_inner(
        self: &Arc<Self>,
        model_name: &str,
        version: &str,
        worker_id: u32,
        reason: &'static str,
        graceful: bool,
    ) -> Result<(), AppError> {
        let key = model_version_key(model_name, version);

        // Get config from registry
        let model_version = self
            .registry
            .get(model_name, Some(version))
            .ok_or_else(|| AppError::ModelNotFound(format!("{} v{}", model_name, version)))?;
        let model_config = model_version.config;

        // Stale-signal guard: a respawn signal's worker_id is valid only for
        // the generation that produced it. A reload may have shrunk the
        // worker count while the signal sat in the channel — an out-of-range
        // id must fail the respawn BEFORE any status flip or old-proc
        // removal; the unchecked device_plan index below would otherwise
        // panic and kill the serial respawn listener server-wide.
        let device_plan = model_config
            .resolve_device_plan()
            .map_err(|e| AppError::Config(e.to_string()))?;
        let Some(&device_index) = device_plan.get(worker_id as usize) else {
            return Err(AppError::Internal(format!(
                "stale respawn signal: worker_id {worker_id} out of range for \
                 {model_name} {version} (workers: {})",
                device_plan.len()
            )));
        };

        let model_dir = crate::validation::resolve_model_dir(&self.repo_path, model_name, version)?;

        // Terminate the old (possibly hung) worker BEFORE respawning: signal
        // its monitor to kill it, then await the reap so no orphaned process
        // survives to leak memory or steal the re-bound socket (mirrors the
        // unload sequence).
        let old_proc = {
            let mut workers = self.workers.write().await;
            workers.get_mut(&key).and_then(|procs| {
                procs
                    .iter()
                    .position(|w| w.worker_id == worker_id)
                    .map(|pos| procs.remove(pos))
            })
        };
        if let Some(mut proc) = old_proc {
            if graceful {
                // Rolling recycle of a healthy, drained worker: send the ZMQ
                // stop message (FIFO-ordered behind any in-flight batches on
                // the reused PAIR socket, so they are still answered first)
                // and wait out kill_timeout for a clean exit. Unlike the kill
                // path, this is safe against the stale-stop replay hazard
                // because the collector only signals a recycle after the slot
                // drained — a healthy worker consumes the stop before exiting
                // and is reaped before the replacement spawns.
                //
                // Path-a guard: if the old worker already exited on its
                // own (crash during the drain), a stop sent now would sit
                // unconsumed in the dead peer's PAIR buffer and be replayed
                // to the replacement on reconnect — skip it and just reap.
                if worker_already_reaped(&mut proc) {
                    info!(
                        model = %model_name, version = %version, worker_id,
                        "Old worker already exited before recycle; skipping stop message"
                    );
                } else {
                    let client = {
                        let clients = self.zmq_clients.read().await;
                        clients
                            .get(&key)
                            .and_then(|cs| cs.get(worker_id as usize).cloned())
                    };
                    if let Some(client) = client {
                        let _ = client
                            .send_raw(crate::streaming::build_stop_request())
                            .await;
                    }
                }
                let escalated = stop_worker_gracefully(&mut proc, model_name, version).await;
                if escalated {
                    warn!(
                        model = %model_name, version = %version, worker_id,
                        "Worker hung during graceful recycle; an unconsumed stop \
                         message may be replayed to the replacement on the reused socket"
                    );
                }
            } else {
                // NO graceful stop here — kill escalation only. This path targets
                // a worker that failed health probes (likely hung), so teardown
                // would hang the respawn anyway; and a stop message sent now would
                // be replayed to the replacement worker when it reconnects to the
                // reused bound socket (ZMQ PAIR keeps queued messages across a
                // dead peer's reconnect), instantly killing the replacement in a
                // kill→respawn→kill loop. The graceful stop-then-wait sequence
                // (stop_worker_gracefully) belongs to the unload path and the
                // rolling-recycle path, where the worker is known healthy.
                if let Some(tx) = proc.shutdown_tx.take() {
                    let _ = tx.send(());
                }
                if let Some(done_rx) = proc.done_rx {
                    if timeout(proc.kill_timeout, done_rx).await.is_err() {
                        error!(
                            model = %model_name, version = %version, worker_id,
                            "Timed out waiting for old worker to die; respawning anyway"
                        );
                    }
                }
            }
        }

        // The ZMQ client is REUSED across respawn: the endpoint is stable
        // across this worker's kill+respawn (on Unix it embeds the server
        // pid; on Windows the wildcard-resolved address is read back from
        // the bound client), so the already-bound PAIR socket accepts the
        // replacement worker's reconnect. Do NOT create a new client or
        // re-bind (a second `bind` hits EEXIST), and do NOT unlink the
        // `.sock` here — the bound socket still owns it, and removing it
        // breaks the new worker's connect. The `.sock` is cleaned only at
        // genuine teardown (unload_version / load pre-bind), where the
        // client is actually dropped.
        let endpoint = self
            .respawn_endpoint(&key, model_name, version, worker_id)
            .await?;

        // Spawn new worker
        //
        // This slot is out of rotation for the whole stop+spawn window, so the
        // version is at most `Impaired` — NOT `Degraded`, which means "no
        // worker left" and would take the whole model out of service even
        // though the sibling slots are still healthy. When this was the only
        // worker there is nothing left to serve, and `Degraded` is correct.
        // `Loading` would be wrong for the other reason: it makes
        // `has_serving` false and stalls the siblings' traffic too. A
        // successful handshake restores the derived state below; a startup
        // failure leaves the version at the spawn-failure state (runtime
        // worker loss, not a load failure — `Failed` is load-phase only).
        //
        // Derived at each use site, NOT cached: the error paths below run
        // after the whole stop+spawn window (up to the startup timeout), and
        // sibling facts can change inside that window (a sibling dies, or an
        // ejection expires). Re-asserting a value computed before the window
        // could pin a stale `Impaired` with zero usable workers — the gate
        // admits and every request 503s.
        let on_spawn_failure = self.derive_spawn_failure_status(model_name, version, worker_id);
        //
        // Graceful rolling recycle is the exception for the UPFRONT write: the
        // recycling slot is already out of routing (routing skips
        // `is_recycling`), so the version's derived state is unchanged and the
        // stop+spawn window should not perturb it. A *failed* recycle still
        // falls back to `on_spawn_failure`, because then the slot is gone for
        // good rather than briefly.
        if !graceful {
            self.registry
                .set_status(model_name, version, on_spawn_failure)?;
        }
        let accelerator = model_config.accelerator.as_deref().unwrap_or("cpu");
        // Same resolver as the initial spawn (single source of truth), so a
        // respawned/recycled worker lands back on its original device.
        // Resolved and bounds-checked at the top of this function.
        let device = format!("{}:{}", accelerator, device_index);

        // The factory is the single source of truth for argv/CWD/env, so a
        // respawn cannot drift from the load-time spawn (a replacement
        // silently ran with the server's CWD before they were unified).
        ensure_supported_backend(model_config.backend, model_name, version)
            .map_err(|error| AppError::Config(error.to_string()))?;
        let spec = match model_config.backend {
            crate::domain::BackendKind::Rust => {
                // Same resolver as the initial spawn and repository discovery,
                // so a respawned/recycled worker launches the identical binary.
                let executable = model_config.rust_backend_executable(model_name);
                rust_launch_spec(&RustWorkerParams {
                    model_name,
                    version,
                    model_dir: &model_dir,
                    executable: &executable,
                    manifest: model_config.backend_manifest.as_deref(),
                    device: &device,
                    worker_id: worker_id as usize,
                    endpoint: &endpoint,
                    log_level: &self.log_level,
                    continuous_batching: model_config.continuous_batching,
                    server_http: self.server_http().as_deref(),
                    startup_timeout: model_config.startup_timeout,
                })
            }
            _ => python_launch_spec(&PythonWorkerParams {
                model_name,
                version,
                model_dir: &model_dir,
                device: &device,
                worker_id: worker_id as usize,
                endpoint: &endpoint,
                log_level: &self.log_level,
                continuous_batching: model_config.continuous_batching,
                server_http: self.server_http().as_deref(),
                startup_timeout: model_config.startup_timeout,
                python_module_dir: Self::find_python_module_path(),
                interpreter: self.python_interpreter(),
            }),
        }?;

        // Startup duration is measured from process spawn to the ready
        // handshake, so it reflects what an operator waits for.
        let startup_started = std::time::Instant::now();
        let child = self
            .launcher
            .command(&spec)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| AppError::Backend(format!("failed to spawn worker: {}", e)))
            .inspect_err(|_| {
                let status = self.derive_spawn_failure_status(model_name, version, worker_id);
                self.set_version_status(model_name, version, status);
            })?;

        // Tree supervision attaches before the worker can spawn descendants;
        // every early return below (pipe/handshake/timeout failures) drops
        // the bundle, and kill-on-job-close then terminates the whole tree
        // instead of just the direct child.
        let mut child = SupervisedChild::supervise(child, model_name, version, worker_id);

        let stdout = child
            .take_stdout()
            .ok_or_else(|| AppError::Internal("worker stdout not piped".to_string()))
            .inspect_err(|_| {
                let status = self.derive_spawn_failure_status(model_name, version, worker_id);
                self.set_version_status(model_name, version, status);
            })?;
        let stderr = child
            .take_stderr()
            .ok_or_else(|| AppError::Internal("worker stderr not piped".to_string()))
            .inspect_err(|_| {
                let status = self.derive_spawn_failure_status(model_name, version, worker_id);
                self.set_version_status(model_name, version, status);
            })?;

        // Wait for "ready" signal
        let mut reader = BufReader::new(stdout);
        let mut ready_line = String::new();
        let n = match timeout(spec.startup_timeout, reader.read_line(&mut ready_line)).await {
            Ok(Ok(n)) => n,
            Ok(Err(e)) => {
                let status = self.derive_spawn_failure_status(model_name, version, worker_id);
                self.set_version_status(model_name, version, status);
                return Err(AppError::Io(e));
            }
            Err(_) => {
                let status = self.derive_spawn_failure_status(model_name, version, worker_id);
                self.set_version_status(model_name, version, status);
                // A replacement that hangs before ready leaves no trace in the
                // server log: its stderr is not streamed until the handshake
                // succeeds. Kill it first (so the pipe reaches EOF instead of
                // waiting out the drain deadline), retain the bounded stderr
                // tail, and attach it to the timeout so the operator can see
                // where the start got stuck.
                let _ = child.start_kill();
                let _ = timeout(
                    Duration::from_secs_f32(model_config.worker_kill_timeout),
                    child.wait(),
                )
                .await;
                let stderr_tail = drain_worker_stderr(stderr, &self.server_tunables).await;
                return Err(AppError::InferenceTimeout(startup_timeout_message(
                    &stderr_tail,
                    &ready_line,
                )));
            }
        };
        if n == 0 {
            let status = self.derive_spawn_failure_status(model_name, version, worker_id);
            self.set_version_status(model_name, version, status);
            let stderr_tail = drain_worker_stderr(stderr, &self.server_tunables).await;
            let msg = if stderr_tail.trim().is_empty() {
                "worker exited before ready".to_string()
            } else {
                format!("worker exited before ready: {stderr_tail}")
            };
            return Err(AppError::WorkerCrashed(msg));
        }
        let stdout = reader.into_inner();

        let startup = WorkerHandshake::parse(ready_line.trim())
            .map_err(|e| match e {
                HandshakeParseError::UnsupportedVersion(_) => AppError::Config(format!(
                    "worker {} for {} v{}: {}",
                    worker_id, model_name, version, e
                )),
                HandshakeParseError::Json { .. } => AppError::Internal(e.to_string()),
            })
            .inspect_err(|_| {
                let status = self.derive_spawn_failure_status(model_name, version, worker_id);
                self.set_version_status(model_name, version, status);
            })?;
        if startup.is_legacy() {
            warn!(
                model = %model_name,
                version = %version,
                worker_id,
                "worker uses the legacy v1 handshake without capabilities; \
                 upgrade the worker to protocol v2 (v1 support is removed in 0.10)"
            );
        }
        if startup.backend_kind != model_config.backend {
            let status = self.derive_spawn_failure_status(model_name, version, worker_id);
            self.set_version_status(model_name, version, status);
            return Err(AppError::Config(format!(
                "worker {} for {} v{} declared backend {:?}, but the model config selects {:?}",
                worker_id, model_name, version, startup.backend_kind, model_config.backend
            )));
        }

        if !startup.is_ready() {
            let status = self.derive_spawn_failure_status(model_name, version, worker_id);
            self.set_version_status(model_name, version, status);
            return Err(AppError::WorkerCrashed(format!(
                "worker {} startup failed: {:?}",
                worker_id, startup.message
            )));
        }

        crate::metrics::prometheus::record_worker_startup(
            model_name,
            version,
            startup_started.elapsed().as_secs_f64(),
        );

        self.registry
            .set_capabilities(model_name, version, startup.capabilities);

        // An unload landing mid-respawn already
        // tore this version down (registry entry gone, metrics purged,
        // routes removed) — registering metrics/policies/routes now would
        // re-create just-purged state for a dead version (phantom family
        // refs pin the family forever; orphaned route entries linger until
        // a same-key reload). The load path has the aliveness guard;
        // respawn needs the same. Bail — the child self-heals: shutdown_tx
        // drops with this scope and the monitor SIGKILLs it.
        if self.registry.get(model_name, Some(version)).is_none()
            || self.shutdown_token.is_cancelled()
        {
            return Err(AppError::Internal(format!(
                "respawn of {model_name} {version} aborted: torn down concurrently"
            )));
        }

        // Register custom metrics from Python worker (gated by
        // features.custom_metrics; recording no-ops on unregistered ids).
        if self.custom_metrics {
            if let Some(ref specs) = startup.metric_specs {
                let spec_refs: Vec<(&str, &str)> = specs
                    .iter()
                    .map(|s| (s.name.as_str(), s.metric_type.as_str()))
                    .collect();
                crate::metrics::prometheus::register_custom_metrics(
                    model_name, version, &spec_refs,
                );
            }
        }

        // Store per-model policies declared in config.yaml
        self.registry
            .set_policies(model_name, version, policies_from_config(&model_config));

        // Register custom @route declarations (phase 2)
        self.upsert_routes(model_name, version, startup.custom_routes)
            .await;

        info!(
            "Worker {} for {} v{} respawned (pid={:?})",
            worker_id,
            model_name,
            version,
            child.id()
        );

        // Fire on_ready lifecycle hook
        execute_hook(
            "ready",
            &model_config.hooks,
            vec![
                ("$MODEL".to_string(), model_name.to_string()),
                ("$VERSION".to_string(), version.to_string()),
                ("$WORKER_ID".to_string(), worker_id.to_string()),
            ],
            &self.hook_tasks,
        );

        // Drain stdout
        tokio::spawn(async move {
            let mut discard = [0u8; 1024];
            let mut stdout = stdout;
            loop {
                match stdout.read(&mut discard).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        });

        // Start stderr logger
        let model_name_clone = model_name.to_string();
        let version_clone = version.to_string();
        let worker_id_clone = worker_id;
        // Per-line buffer cap (host memory bound for newline-less prints).
        let stderr_line_cap = self.server_tunables.worker_stderr_tail_bytes;
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut buf = Vec::with_capacity(1024);
            loop {
                match read_stderr_line_bounded(&mut reader, &mut buf, stderr_line_cap).await {
                    Ok(0) => break,
                    Ok(_) => {
                        while buf.last() == Some(&b'\n') || buf.last() == Some(&b'\r') {
                            buf.pop();
                        }
                        let line = String::from_utf8_lossy(&buf);
                        let level = classify_stderr_line(line.trim());
                        let msg = strip_level_prefix(line.trim());
                        emit_stderr_line(
                            level,
                            msg,
                            worker_id_clone as usize,
                            &model_name_clone,
                            &version_clone,
                        );
                    }
                    Err(e) => {
                        tracing::error!(
                            worker_id = worker_id_clone,
                            "Worker stderr read error: {}",
                            e
                        );
                        break;
                    }
                }
            }
        });

        let pid = child.id();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        // Spawn monitor for the new worker. The ZMQ client is reused (not
        // recreated) — the bound PAIR socket outlives this worker process and
        // accepts the replacement's reconnect — so there is no `.sock` to clean
        // on exit. `on_exit` fails in-flight requests fast when this worker
        // later dies: ZMQ PAIR has no peer-disconnect event, so waiters would
        // otherwise hang until their caller-side timeouts.
        let fail_client = {
            let clients = self.zmq_clients.read().await;
            clients
                .get(&key)
                .and_then(|cs| cs.get(worker_id as usize).cloned())
        };
        let outlier = {
            let outliers = self.outlier_states.read().await;
            outliers.get(&key).cloned()
        };
        let hooks_arc = Arc::new(model_config.hooks.clone());
        let done_rx = spawn_worker_monitor(
            child,
            model_name,
            version,
            worker_id,
            shutdown_rx,
            crash_exit_handler_with_grace(
                fail_client,
                outlier.clone(),
                self.registry.clone(),
                model_name.to_string(),
                version.to_string(),
                worker_id,
                pid,
                // A Clean exit moments after a respawn means the
                // replacement consumed a stale stop replayed on the reused
                // PAIR socket — treat it as a crash, never ignore it.
                Some(RESPAWN_CLEAN_GRACE),
                CrashRecovery {
                    respawn_tx: Some(self.respawn_tx.clone()),
                    refresh_status: self.refresh_status_closure(model_name, version),
                },
            ),
            Some(hooks_arc),
            self.hook_tasks.clone(),
            self.draining.clone(),
        );

        // Update registry worker info
        let new_info = WorkerInfo {
            worker_id: worker_id.into(),
            device,
            endpoint: endpoint.clone(),
            pid,
            status: WorkerStatus::Ready,
            capacity: None,
        };
        self.registry
            .replace_worker(model_name, version, worker_id, new_info)?;
        // Respawn replaced the process: point memory sampling at the new PID
        // (same worker_id overwrites the stale entry).
        if let Some(pid) = pid {
            crate::metrics::prometheus::set_worker_pid(model_name, version, worker_id, pid);
        }

        // Update WorkerProcess entry
        {
            let mut workers = self.workers.write().await;
            if let Some(procs) = workers.get_mut(&key) {
                procs.push(WorkerProcess {
                    worker_id,
                    endpoint,
                    shutdown_tx: Some(shutdown_tx),
                    done_rx: Some(done_rx),
                    kill_timeout: Duration::from_secs_f32(model_config.worker_kill_timeout),
                });
            }
        }

        // The replacement is a fresh, cold process — with warmup
        // enabled, re-warm it (pinned to its own slot). The re-warm runs as a
        // BACKGROUND task: the respawn listener is a global serial loop and
        // the re-warm has no default total budget, so running it inline would
        // stall crash recovery for every other model behind one slow/hung
        // warmup. The slot rejoins rotation at the reset below (live traffic
        // may route here during the re-warm window); a failed re-warm
        // force-ejects the slot after the fact, and the circuit's half-open
        // probe re-warms it lazily on later traffic.
        let rewarm = model_config
            .policies
            .warmup
            .clone()
            .filter(|p| p.enabled && p.respawn);

        // Clear the slot's ejection/recycling/error state so routing to the
        // replacement resumes immediately instead of waiting out the ejection
        // timeout. This must run BEFORE the Ready restore below: a status
        // coordinator tick landing in between must not re-flip the version to
        // Degraded on stale ejection state.
        {
            let outliers = self.outlier_states.read().await;
            if let Some(outlier) = outliers.get(&key) {
                outlier.reset(worker_id as usize);
            }
        }

        // Replacement worker is up: RE-DERIVE the version's state instead of
        // unconditionally marking it Ready. Marking Ready outright would claim
        // every worker is healthy while another slot is still ejected; leaving
        // the state untouched would keep a recovered version looking impaired.
        // The derivation lands on Ready when this really was the last outage
        // and on `Impaired` (still serving) when a sibling is out — never on a
        // state that refuses traffic while a worker is up.
        //
        // A graceful recycle normally never changed the state, so re-derive
        // only when the version is not already serving (kill mode, or a
        // coordinator tick that flipped it during a slow recycle).
        let already_serving = self
            .registry
            .get(model_name, Some(version))
            .map(|mv| mv.status.is_serving())
            .unwrap_or(false);
        if !graceful || !already_serving {
            self.reconcile_status_now(model_name, version).await;
        }

        // Record metric
        crate::metrics::prometheus::WORKER_RESPAWNS_TOTAL
            .with_label_values(&[model_name, version, reason])
            .inc();

        if let Some(p) = rewarm {
            let wm = Arc::clone(self);
            let model = model_name.to_string();
            let ver = version.to_string();
            // Pin the task to THIS generation — the outlier Arc captured
            // now (a reload replaces the map entry with a fresh Arc, so
            // ejecting the captured one can never poison the new
            // generation) and a pid check before any registry mutation.
            let outlier_for_slot = outlier.clone();
            tokio::spawn(async move {
                // run_warmup_budgeted adds a fallback total budget
                // (max(startup_timeout, 300s)) when the policy has none — a
                // hung replacement must not park this detached task forever.
                //
                // If a reload swapped the generation while this task was
                // queued, its warmup would run against the NEW workers with
                // the OLD generation's sample payloads — exit instead.
                if !slot_occupied_by(&wm.registry, &model, &ver, worker_id, pid) {
                    info!(
                        model = %model, version = %ver, worker_id,
                        "Dropping re-warm for a superseded generation"
                    );
                    return;
                }
                if let Err(reason) = wm
                    .run_warmup_budgeted(&model, &ver, &model_config, &p, Some(worker_id))
                    .await
                {
                    error!(
                        model = %model, version = %ver, worker_id,
                        reason = %reason,
                        "respawn re-warm failed; force-ejecting the cold replacement"
                    );
                    let newly_ejected = outlier_for_slot
                        .as_ref()
                        .map(|o| o.force_eject(worker_id as usize))
                        .unwrap_or(false);
                    if newly_ejected {
                        crate::metrics::prometheus::inc_worker_ejection(&model, &ver);
                    }
                    crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
                        .with_label_values(&[&model, &ver, "warmup"])
                        .inc();
                    // Only touch the version when the slot still belongs to
                    // this generation — a reload must not inherit the old
                    // generation's failure.
                    if slot_occupied_by(&wm.registry, &model, &ver, worker_id, pid) {
                        // Event-driven re-derivation: there may be no periodic
                        // coordinator at all (health_check_interval == 0). The
                        // force-eject above already left the outlier state
                        // current, so this lands on Impaired (the other slots
                        // serve) or Degraded (nothing left).
                        wm.reconcile_status_now(&model, &ver).await;
                    }
                }
            });
        }

        Ok(())
    }

    pub(super) fn find_python_module_path() -> Option<String> {
        // 1. Check compile-time manifest dir (development / cargo run)
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        let dev_path = PathBuf::from(manifest_dir).join("python");
        if dev_path.exists() {
            return Some(dev_path.to_string_lossy().to_string());
        }

        // 2. Check relative to executable
        if let Ok(exe_path) = std::env::current_exe() {
            if let Some(exe_dir) = exe_path.parent() {
                let exe_python = exe_dir.join("python");
                if exe_python.exists() {
                    return Some(exe_python.to_string_lossy().to_string());
                }
                // For target/debug/lite-server, check ../../python
                if let Ok(project_python) = exe_dir.join("../../python").canonicalize() {
                    if project_python.exists() {
                        return Some(project_python.to_string_lossy().to_string());
                    }
                }
            }
        }

        // 3. Check current working directory
        if let Ok(cwd) = std::env::current_dir() {
            let cwd_python = cwd.join("python");
            if cwd_python.exists() {
                return Some(cwd_python.to_string_lossy().to_string());
            }
        }

        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::launch::WorkerLaunchSpec;
    use std::ffi::OsString;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::process::Command;

    include!("process_extra_tests.rs");

    /// Command built through the launch spec, so the process-group and
    /// kill_on_drop guards below exercise the production `to_command`.
    fn test_command(script: &str) -> Command {
        WorkerLaunchSpec::builder(
            crate::worker::interpreter::resolve_python_interpreter(),
            vec![OsString::from("-c"), OsString::from(script)],
        )
        .startup_timeout(Duration::from_secs(1))
        .build()
        .expect("test launch spec is valid")
        .to_command()
    }

    // ===== Guard tests (stale-stop replay) =====

    fn proc_with_done_rx(done_rx: Option<oneshot::Receiver<()>>) -> WorkerProcess {
        WorkerProcess {
            worker_id: 0,
            endpoint: String::new(),
            shutdown_tx: None,
            done_rx,
            kill_timeout: Duration::from_secs(1),
        }
    }

    #[test]
    fn should_report_reaped_only_after_done_signal() {
        let (tx, rx) = oneshot::channel::<()>();
        let mut proc = proc_with_done_rx(Some(rx));
        assert!(
            !worker_already_reaped(&mut proc),
            "reap pending → the stop is still meaningful"
        );
        assert!(proc.done_rx.is_some(), "pending channel stays in place");
        let _ = tx.send(());
        assert!(
            worker_already_reaped(&mut proc),
            "reap observed → a stop would be replayed to the replacement"
        );
        assert!(
            proc.done_rx.is_none(),
            "a completed oneshot panics when re-polled — it is taken out"
        );
    }

    #[test]
    fn should_report_reaped_when_done_channel_dropped() {
        let (tx, rx) = oneshot::channel::<()>();
        drop(tx);
        let mut proc = proc_with_done_rx(Some(rx));
        assert!(
            worker_already_reaped(&mut proc),
            "a resolved-by-drop channel also means the process is gone"
        );
        assert!(proc.done_rx.is_none(), "dead channel is taken out");
    }

    #[test]
    fn should_report_not_reaped_without_done_rx() {
        let mut proc = proc_with_done_rx(None);
        assert!(
            !worker_already_reaped(&mut proc),
            "no reap channel → keep the legacy stop behavior"
        );
    }

    /// Spawn a child that exits 0 immediately and run its monitor with the
    /// given handler; returns once the monitor reaped it.
    async fn run_clean_exit_monitor(on_exit: impl FnOnce(WorkerExitKind) + Send + 'static) {
        #[cfg(unix)]
        let child = tokio::process::Command::new("sh")
            .args(["-c", "exit 0"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "0"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test_model",
            "1",
            0,
            shutdown_rx,
            on_exit,
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );
        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor did not observe the clean exit")
            .expect("completion channel dropped");
    }

    #[tokio::test]
    async fn should_treat_clean_exit_within_grace_as_crash() {
        let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        let handler = crash_exit_handler_with_grace(
            None,
            Some(outlier.clone()),
            registry,
            "test_model".to_string(),
            "1".to_string(),
            0,
            None,
            Some(Duration::from_secs(60)),
            CrashRecovery::default(),
        );
        run_clean_exit_monitor(handler).await;
        assert!(
            outlier.is_dead(0),
            "a Clean exit inside the grace window is a stale-stop replay — mark dead"
        );
    }

    #[tokio::test]
    async fn should_ignore_clean_exit_beyond_grace_window() {
        let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        let handler = crash_exit_handler_with_grace(
            None,
            Some(outlier.clone()),
            registry,
            "test_model".to_string(),
            "1".to_string(),
            0,
            None,
            Some(Duration::ZERO), // window already elapsed at creation
            CrashRecovery::default(),
        );
        run_clean_exit_monitor(handler).await;
        assert!(
            !outlier.is_dead(0),
            "a Clean exit outside the grace window keeps the ignore semantics"
        );
    }

    #[tokio::test]
    async fn should_ignore_clean_exit_without_grace() {
        let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        let handler = crash_exit_handler(
            None,
            Some(outlier.clone()),
            registry,
            "test_model".to_string(),
            "1".to_string(),
            0,
            None,
            CrashRecovery::default(),
        );
        run_clean_exit_monitor(handler).await;
        assert!(
            !outlier.is_dead(0),
            "initial-spawn monitors keep ignoring Clean exits (unload semantics)"
        );
    }

    #[tokio::test]
    async fn should_drop_respawn_signals_after_shutdown() {
        // A rolling-recycle signal can arrive up to recycle_drain_timeout
        // after its trigger — i.e. mid-shutdown. The listener must exit on
        // the shutdown token instead of spawning a worker that races the
        // unload sweep. Observed via the failure metric: a processed signal
        // for a nonexistent model increments it, a dropped one cannot.
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        let wm = Arc::new(WorkerManager::new(
            registry,
            std::env::temp_dir(),
            Arc::new(crate::inference_queue::InferenceQueue::new()),
            "debug".to_string(),
            Arc::new(crate::callback::CallbackRunner::new()),
        ));
        wm.start_respawn_listener().await;

        wm.shutdown().await;

        let metric = crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
            .with_label_values(&["m-shutdown-drop", "1", "health_check"]);
        let before = metric.get();
        let _ = wm
            .respawn_tx
            .send(crate::inference_queue::RespawnSignal {
                model_name: "m-shutdown-drop".to_string(),
                version: "1".to_string(),
                worker_id: 0,
                reason: "health_check",
                graceful: false,
                delayed: false,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            metric.get(),
            before,
            "a respawn signal sent after shutdown must be dropped, not processed"
        );
    }

    /// When a child process exits unexpectedly, the monitor task must detect it
    /// and invoke the cleanup callback.
    #[tokio::test]
    async fn test_worker_monitor_detects_exit() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // Spawn a process that exits immediately
        #[cfg(unix)]
        let child = tokio::process::Command::new("false")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let cleaned_up = Arc::new(AtomicBool::new(false));
        let cleaned_up_clone = cleaned_up.clone();

        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test_model",
            "1",
            0,
            shutdown_rx,
            move |_kind| {
                cleaned_up_clone.store(true, Ordering::SeqCst);
            },
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );

        // Wait for the monitor to detect the exit and run cleanup
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !cleaned_up.load(Ordering::SeqCst) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            cleaned_up.load(Ordering::SeqCst),
            "monitor should have triggered cleanup"
        );
    }

    /// A crash must fail the worker's in-flight requests
    /// immediately (monitor → on_exit(Crash) → fail_all) — ZMQ PAIR has no
    /// peer-disconnect event, so without this they hang until their
    /// caller-side timeouts (up to the 300s backstop).
    /// A zero-status exit reports Clean (in-flight cleanup is left to the
    /// unload path's client drop — no spurious fail_all on graceful stops).
    #[tokio::test]
    async fn test_monitor_reports_clean_exit_kind() {
        #[cfg(unix)]
        let child = tokio::process::Command::new("true")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "0"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
        let observed_c = observed.clone();
        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test_model",
            "1",
            0,
            shutdown_rx,
            move |kind| {
                *observed_c.lock().unwrap() = Some(kind);
            },
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );

        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor should signal completion")
            .expect("completion channel dropped");
        assert_eq!(*observed.lock().unwrap(), Some(WorkerExitKind::Clean));
    }

    /// A supervisor-initiated kill (shutdown channel) reports Killed — the
    /// health-check kill escalation and the unload kill grace both take this
    /// path, and their in-flight requests must fail fast too.
    #[tokio::test]
    async fn test_monitor_reports_killed_kind() {
        let mut cmd = Command::new("python");
        cmd.arg("-c").arg("import time; time.sleep(60)");
        let child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
        let observed_c = observed.clone();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test_model",
            "1",
            0,
            shutdown_rx,
            move |kind| {
                *observed_c.lock().unwrap() = Some(kind);
            },
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );

        shutdown_tx.send(()).unwrap();
        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor should signal completion after kill")
            .expect("completion channel dropped");
        assert_eq!(*observed.lock().unwrap(), Some(WorkerExitKind::Killed));
    }

    /// When draining is set, a worker exit (even non-zero) must NOT trigger
    /// the error hook. During normal operation (draining=false), the error hook
    /// fires on unexpected exit.
    #[tokio::test]
    async fn test_worker_monitor_draining_suppresses_error_hook() {
        // Spawn a process that exits with code 1 (simulates crash / signal kill)
        #[cfg(unix)]
        let child = tokio::process::Command::new("false")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let cleaned_up = Arc::new(AtomicBool::new(false));
        let cleaned_up_clone = cleaned_up.clone();

        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let hook_tasks = Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new()));
        let hook_tasks_clone = hook_tasks.clone();

        // Configure an on_error hook — it should NOT fire when draining=true
        let hooks = crate::config::WorkerHooksConfig {
            on_error: Some("echo 'should-not-run'".to_string()),
            ..Default::default()
        };

        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test_model",
            "1",
            0,
            shutdown_rx,
            move |_kind| {
                cleaned_up_clone.store(true, Ordering::SeqCst);
            },
            Some(Arc::new(hooks)),
            hook_tasks_clone,
            Arc::new(AtomicBool::new(true)), // draining=true
        );

        // Await the monitor's completion signal
        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor should signal completion even during drain")
            .expect("completion channel should not be dropped");

        assert!(
            cleaned_up.load(Ordering::SeqCst),
            "on_exit callback must fire during drain"
        );

        // The error hook task should NOT have been spawned (draining suppresses it)
        let tasks = hook_tasks.lock().unwrap();
        assert!(
            tasks.is_empty(),
            "error hook should NOT fire when draining=true (found {} tasks)",
            tasks.len()
        );
    }

    /// Inverse: with draining=false a non-zero worker exit
    /// is a genuine crash — the error hook MUST fire. The draining=true test only
    /// covers the draining=true direction, so an unconditional suppression would
    /// pass the suite; this pins the normal-operation contract.
    #[tokio::test]
    async fn test_worker_monitor_not_draining_fires_error_hook() {
        #[cfg(unix)]
        let child = tokio::process::Command::new("false")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let hook_tasks = Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new()));
        let hook_tasks_clone = hook_tasks.clone();

        let hooks = crate::config::WorkerHooksConfig {
            on_error: Some("echo 'crash-hook'".to_string()),
            ..Default::default()
        };

        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test_model",
            "1",
            0,
            shutdown_rx,
            |_kind| {},
            Some(Arc::new(hooks)),
            hook_tasks_clone,
            Arc::new(AtomicBool::new(false)), // draining=false — real crash
        );

        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor should signal completion")
            .expect("completion channel should not be dropped");

        let tasks = hook_tasks.lock().unwrap();
        assert!(
            !tasks.is_empty(),
            "error hook MUST fire on unexpected exit when draining=false"
        );
    }

    // ===== Respawn tests =====

    fn test_worker_manager() -> (
        WorkerManager,
        std::sync::Arc<crate::registry::ModelRegistry>,
    ) {
        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let queue = std::sync::Arc::new(crate::inference_queue::InferenceQueue::new());
        let cb = std::sync::Arc::new(crate::callback::CallbackRunner::new());
        let wm = WorkerManager::new(
            registry.clone(),
            std::path::PathBuf::new(),
            queue,
            "warn".to_string(),
            cb,
        );
        (wm, registry)
    }

    /// A spawn/handshake failure during load must count a load failure —
    /// otherwise the load failure rate is silently underestimated (only the
    /// warmup-failure path recorded it).
    #[tokio::test]
    async fn mark_load_failed_records_failure_metric() {
        let (wm, registry) = test_worker_manager();
        registry
            .register(
                "mfail",
                "1",
                crate::config::ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        let labels = &["mfail", "1", "load", "fail"];
        let before = crate::metrics::prometheus::MODEL_LOAD_TOTAL
            .with_label_values(labels)
            .get();
        wm.mark_load_failed("mfail", "1");
        let after = crate::metrics::prometheus::MODEL_LOAD_TOTAL
            .with_label_values(labels)
            .get();
        assert_eq!(
            after,
            before + 1.0,
            "mark_load_failed must count a model-load failure"
        );
        let status = registry.get("mfail", Some("1")).map(|mv| mv.status);
        assert_eq!(
            status,
            Some(crate::registry::types::VersionStatus::Failed),
            "the registry status flip must be preserved"
        );
    }

    /// A failed respawn (replacement never comes up) must be visible in
    /// metrics, not only in logs.
    #[tokio::test]
    async fn respawn_failure_records_metric() {
        let (wm, _registry) = test_worker_manager();
        let wm = std::sync::Arc::new(wm);
        let labels = &["ghost_m", "1", "health_check"];
        let before = crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
            .with_label_values(labels)
            .get();
        wm.respawn_worker("ghost_m", "1", 0, "health_check", false)
            .await
            .expect_err("respawning an unknown model must fail");
        let after = crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
            .with_label_values(labels)
            .get();
        assert_eq!(after, before + 1.0, "a failed respawn must be counted");
    }

    /// Stale-signal panic: a respawn signal carries a
    /// worker_id valid only for the generation that produced it. After a
    /// reload shrinks the worker count (config.yaml edited devices 2→1), the
    /// queued stale signal reaches respawn_worker_inner, whose
    /// `device_plan[worker_id as usize]` index is unchecked — an
    /// out-of-range worker_id PANICS the serial respawn listener, silently
    /// killing health-kill escalations and rolling recycles server-wide
    /// (the channel then backs up and wedges every model's health checker).
    /// An out-of-range worker_id must return Err, never panic.
    #[tokio::test]
    async fn respawn_with_out_of_range_worker_id_must_err_not_panic() {
        let (wm, registry) = test_worker_manager();
        let wm = std::sync::Arc::new(wm);
        // One-worker generation: device_plan.len() == 1.
        registry
            .register(
                "stale_m",
                "1",
                crate::config::ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry.mark_ready("stale_m", "1").unwrap();

        // worker_id 5 is valid for no generation of this model — the shape
        // of a signal queued before a reload shrank the worker count.
        let result = wm
            .respawn_worker("stale_m", "1", 5, "health_check", false)
            .await;
        assert!(
            result.is_err(),
            "an out-of-range worker_id must fail the respawn, not panic the listener"
        );
    }

    /// TOCTOU: the spawn-failure status was computed
    /// BEFORE the spawn attempt and re-asserted verbatim on every failure
    /// path. The stop+spawn window spans the whole startup timeout, and
    /// sibling facts can change inside it: if the last usable sibling dies
    /// mid-window, the stale re-assert pins the version at `Impaired` with
    /// zero usable workers — the request gate admits and every request 503s.
    /// The failure paths must re-derive the state from the facts at failure
    /// time.
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_failure_status_recovers_from_stale_sibling_cache() {
        use std::os::unix::fs::PermissionsExt;

        let repo = std::env::temp_dir().join(format!(
            "lite-server-respawn-toctou-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&repo);
        let model_dir = repo.join("mtoctou").join("1");
        std::fs::create_dir_all(&model_dir).unwrap();
        std::fs::write(model_dir.join("model.py"), "# stub\n").unwrap();
        std::fs::write(model_dir.join("config.yaml"), "max_batch_size: 1\n").unwrap();

        // Shim "python": hangs on this test's unique repo (a replacement that
        // never becomes ready). It is injected through the manager, so no
        // other test can observe it; the passthrough is a harmless fallback.
        let shim = repo.join("shim-python.sh");
        let pidfile = repo.join("shim.pid");
        std::fs::write(
            &shim,
            format!(
                "#!/bin/sh\ncase \" $* \" in\n  *\"{}\"*)\n    echo $$ > {}\n    exec sleep 300\n    ;;\nesac\nexec python3 \"$@\"\n",
                repo.display(),
                pidfile.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let queue = std::sync::Arc::new(crate::inference_queue::InferenceQueue::new());
        let cb = std::sync::Arc::new(crate::callback::CallbackRunner::new());
        let wm = std::sync::Arc::new(
            WorkerManager::new(
                registry.clone(),
                repo.clone(),
                queue,
                "warn".to_string(),
                cb,
            )
            .with_python_interpreter(&shim),
        );

        let model_config = crate::config::ModelConfig {
            startup_timeout: 3.0,
            ..Default::default()
        };
        registry
            .register(
                "mtoctou",
                "1",
                model_config,
                ModelType::LitAPI,
                model_dir.clone(),
            )
            .unwrap();
        registry.mark_ready("mtoctou", "1").unwrap();
        // Two slots: worker 0 is being respawned, worker 1 is the warm sibling.
        let worker = |id: u32| crate::registry::types::WorkerInfo {
            worker_id: id.into(),
            device: "cpu:0".to_string(),
            endpoint: format!("ipc://toctou-{id}"),
            pid: Some(1),
            status: crate::registry::types::WorkerStatus::Ready,
            capacity: None,
        };
        registry
            .set_workers("mtoctou", "1", vec![worker(0), worker(1)])
            .unwrap();

        let outlier = std::sync::Arc::new(crate::inference_queue::OutlierState::new(2));
        wm.insert_outlier_for_test("mtoctou", "1", outlier.clone())
            .await;

        let respawn = tokio::spawn({
            let wm = wm.clone();
            async move {
                wm.respawn_worker("mtoctou", "1", 0, "health_check", false)
                    .await
            }
        });

        // Wait for the shim to enter the spawn window (the wait is generous:
        // under parallel suite load, macOS exec authorization can take
        // seconds; the loop breaks as soon as the pidfile lands).
        for _ in 0..200 {
            if pidfile.is_file() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(
            pidfile.is_file(),
            "shim must have started (spawn window open)"
        );
        // Precondition: with the sibling usable, the pre-spawn write derived
        // Impaired — correct at that moment.
        assert_eq!(
            registry.get("mtoctou", Some("1")).map(|mv| mv.status),
            Some(crate::registry::types::VersionStatus::Impaired)
        );

        // The sibling dies inside the spawn window, before the startup
        // timeout fires.
        outlier.mark_dead(1);

        let result = tokio::time::timeout(std::time::Duration::from_secs(30), respawn)
            .await
            .expect("respawn finishes after the startup timeout")
            .unwrap();
        assert!(
            result.is_err(),
            "the hung replacement must fail the respawn"
        );

        let status = registry.get("mtoctou", Some("1")).map(|mv| mv.status);
        assert_eq!(
            status,
            Some(crate::registry::types::VersionStatus::Degraded),
            "the failure path must re-derive from the facts at failure time: \
             the sibling died mid-window, so zero usable workers remain. A \
             stale `Impaired` re-assert would admit traffic and 503 every request"
        );
    }

    /// Unix-only harness for respawn tests: a temp repo with one stub model
    /// plus a fake interpreter script. Returns (repo, model_dir, shim).
    #[cfg(unix)]
    fn respawn_shim_fixture(
        tag: &str,
        model: &str,
        script: &str,
    ) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt;

        let repo = std::env::temp_dir().join(format!(
            "lite-server-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&repo);
        let model_dir = repo.join(model).join("1");
        std::fs::create_dir_all(&model_dir).unwrap();
        std::fs::write(model_dir.join("model.py"), "# stub\n").unwrap();
        std::fs::write(model_dir.join("config.yaml"), "max_batch_size: 1\n").unwrap();

        let shim = repo.join("shim-python.sh");
        std::fs::write(&shim, script).unwrap();
        std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
        (repo, model_dir, shim)
    }

    /// A replacement that never prints the ready line is killed at
    /// `startup_timeout`. Its stderr tail must ride on the timeout error:
    /// otherwise the only trace of a silently stuck start is the bare
    /// "worker startup timeout" — no way to tell "still importing" from
    /// "blocked on an external dependency" without reproducing it by hand.
    #[cfg(unix)]
    #[tokio::test]
    async fn startup_timeout_surfaces_replacement_stderr() {
        let (repo, model_dir, shim) = respawn_shim_fixture(
            "timeout-stderr",
            "mstderr",
            "#!/bin/sh\necho 'REPLACEMENT-STDERR-MARKER: loading weights' >&2\nexec sleep 300\n",
        );

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let queue = std::sync::Arc::new(crate::inference_queue::InferenceQueue::new());
        let cb = std::sync::Arc::new(crate::callback::CallbackRunner::new());
        let wm = std::sync::Arc::new(
            WorkerManager::new(
                registry.clone(),
                repo.clone(),
                queue,
                "warn".to_string(),
                cb,
            )
            .with_python_interpreter(&shim),
        );
        let model_config = crate::config::ModelConfig {
            startup_timeout: 3.0,
            ..Default::default()
        };
        registry
            .register("mstderr", "1", model_config, ModelType::LitAPI, model_dir)
            .unwrap();
        registry.mark_ready("mstderr", "1").unwrap();

        let err = wm
            .respawn_worker("mstderr", "1", 0, "health_check", false)
            .await
            .expect_err("a replacement that never signals ready must fail");

        let msg = err.to_string();
        assert!(
            msg.contains("worker startup timeout"),
            "the timeout must still be reported, got: {msg}"
        );
        assert!(
            msg.contains("REPLACEMENT-STDERR-MARKER"),
            "the replacement's stderr must be attached to the timeout error so a \
             hung start is diagnosable; got: {msg}"
        );
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// A failed replacement start must be retried a bounded number of times:
    /// the slot has no process once the respawn fails, and with the default
    /// `health_check_kill_threshold = 0` nothing else re-spawns it — one
    /// environmental hiccup would strand the slot until an operator reloads
    /// the model.
    #[cfg(unix)]
    #[tokio::test]
    async fn failed_respawn_is_retried_up_to_the_budget() {
        let unique = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let model = format!("mretry-{unique}");
        let (repo, model_dir, shim) = respawn_shim_fixture(
            "retry-budget",
            &model,
            "#!/bin/sh\necho 'boot failed' >&2\nexit 1\n",
        );

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let queue = std::sync::Arc::new(crate::inference_queue::InferenceQueue::new());
        let cb = std::sync::Arc::new(crate::callback::CallbackRunner::new());
        let wm = std::sync::Arc::new(
            WorkerManager::new(
                registry.clone(),
                repo.clone(),
                queue,
                "warn".to_string(),
                cb,
            )
            .with_python_interpreter(&shim),
        );
        wm.start_respawn_listener().await;
        registry
            .register(
                &model,
                "1",
                crate::config::ModelConfig {
                    startup_timeout: 1.0,
                    respawn_max_retries: 2,
                    ..Default::default()
                },
                ModelType::LitAPI,
                model_dir,
            )
            .unwrap();
        registry.mark_ready(&model, "1").unwrap();

        wm.respawn_tx
            .send(crate::inference_queue::RespawnSignal {
                model_name: model.clone(),
                version: "1".to_string(),
                worker_id: 0,
                reason: "health_check",
                graceful: false,
                delayed: false,
            })
            .await
            .unwrap();

        let expected = 1.0 + 2.0; // initial failure + respawn_max_retries
        let metric = crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
            .with_label_values(&[&model, "1", "health_check"]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while metric.get() < expected && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(
            metric.get(),
            expected,
            "the initial failure plus respawn_max_retries retries must all run"
        );

        // The budget must cap the loop: no unbounded respawn storm.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            metric.get(),
            expected,
            "respawn retries must stop once the budget is exhausted"
        );
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// Retry policy: transient start failures are retried with a growing
    /// delay; a stale signal or a registry/config error is not, so a retry
    /// can never turn a permanent condition into a spawn loop.
    #[test]
    fn respawn_retry_policy_is_bounded_and_skips_permanent_errors() {
        let timeout = AppError::InferenceTimeout("worker startup timeout".to_string());
        let max = 2;
        let first = respawn_retry_delay(&timeout, 1, max).expect("timeout is retryable");
        let second = respawn_retry_delay(&timeout, 2, max).expect("second retry is retryable");
        assert!(second >= first, "retry delay must not shrink");
        assert_eq!(
            respawn_retry_delay(&timeout, max + 1, max),
            None,
            "the configured retry budget must be enforced"
        );
        assert_eq!(
            respawn_retry_delay(&timeout, 1, 0),
            None,
            "respawn_max_retries = 0 disables retrying"
        );

        assert!(respawn_retry_delay(&AppError::WorkerCrashed("x".into()), 1, max).is_some());
        assert!(respawn_retry_delay(&AppError::Backend("x".into()), 1, max).is_some());
        assert!(respawn_retry_delay(&AppError::Io(std::io::Error::other("x")), 1, max).is_some());

        assert_eq!(
            respawn_retry_delay(&AppError::ModelNotFound("m".into()), 1, max),
            None,
            "a signal for a model that no longer exists must not be retried"
        );
        assert_eq!(
            respawn_retry_delay(&AppError::Config("bad model config".into()), 1, max),
            None,
            "a config error is deterministic — retrying only burns the budget"
        );
        assert_eq!(
            respawn_retry_delay(&AppError::Internal("stale respawn signal".into()), 1, max),
            None,
            "a stale signal must be dropped, never retried"
        );
    }

    /// An overlong single line is truncated at the cap (host memory
    /// stays bounded) and the stream resumes at the NEXT line.
    #[tokio::test]
    async fn read_stderr_line_bounded_caps_overlong_lines() {
        let cap = 64;
        let huge = "x".repeat(1024 * 1024);
        let input = format!("{huge}\nshort line\nnext\n");
        let mut cursor = std::io::Cursor::new(input.into_bytes());
        let mut buf = Vec::new();

        let n = read_stderr_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert!(n > 0);
        assert!(
            buf.len() <= cap + b"...[truncated]".len(),
            "the buffered line must stay bounded, got {} bytes",
            buf.len()
        );
        assert!(
            buf.ends_with(b"...[truncated]"),
            "an overlong line carries the truncation marker"
        );

        // The discard consumed through the newline: the next read is the
        // following line, not the remainder of the huge one.
        read_stderr_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert_eq!(buf, b"short line\n");
        read_stderr_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert_eq!(buf, b"next\n");
    }

    /// A line exactly at the cap (newline inside the window) is not
    /// touched.
    #[tokio::test]
    async fn read_stderr_line_bounded_keeps_exact_fit() {
        let cap = 8;
        let input = b"12345678\n".to_vec(); // 8 bytes + newline
        let mut cursor = std::io::Cursor::new(input);
        let mut buf = Vec::new();
        read_stderr_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert_eq!(buf, b"12345678\n");
    }

    /// The re-warm generation check — true only
    /// when the registry's CURRENT slot entry names the same pid.
    #[test]
    fn slot_occupied_by_matches_only_the_same_generation_pid() {
        let registry = crate::registry::ModelRegistry::new();
        registry
            .register(
                "m",
                "1",
                crate::config::ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry.mark_ready("m", "1").unwrap();
        registry
            .set_workers(
                "m",
                "1",
                vec![crate::registry::types::WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: String::new(),
                    pid: Some(2222),
                    status: crate::registry::types::WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();

        assert!(
            slot_occupied_by(&registry, "m", "1", 0, Some(2222)),
            "same generation: the replacement still owns the slot"
        );
        assert!(
            !slot_occupied_by(&registry, "m", "1", 0, Some(1111)),
            "a stale re-warm (old pid) must not act on the new generation"
        );
        assert!(
            !slot_occupied_by(&registry, "m", "2", 0, Some(2222)),
            "entry gone (unload) → not ours"
        );
        assert!(
            !slot_occupied_by(&registry, "m", "1", 1, Some(2222)),
            "a different slot → not ours"
        );
    }

    /// After a reap-timeout respawn the OLD worker
    /// eventually dies and its load-time monitor fires a LATE exit event.
    /// The replacement already occupies the slot — same shared ZMQ client,
    /// same shared OutlierState, registry entry carrying the NEW pid. The
    /// stale event must be discarded: fail_all would kill the replacement's
    /// in-flight requests, mark_dead has no recovery path except another
    /// respawn (permanent 503 NoLiveWorkers for single-worker versions,
    /// since successful health probes never clear `dead`), and
    /// mark_worker_stopped would flip the live replacement's entry.
    #[tokio::test]
    async fn late_exit_from_previous_slot_occupant_does_not_poison_replacement() {
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        registry
            .register(
                "m",
                "1",
                crate::config::ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry.mark_ready("m", "1").unwrap();
        // The replacement currently occupies slot 0 with pid 2222.
        registry
            .set_workers(
                "m",
                "1",
                vec![crate::registry::types::WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: String::new(),
                    pid: Some(2222),
                    status: crate::registry::types::WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();
        let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));

        // The OLD worker's load-time handler, created for pid 1111, fires late.
        let handler = crash_exit_handler(
            None,
            Some(outlier.clone()),
            registry.clone(),
            "m".to_string(),
            "1".to_string(),
            0,
            Some(1111),
            CrashRecovery::default(),
        );
        handler(WorkerExitKind::Killed);

        assert!(
            !outlier.is_dead(0),
            "a stale exit event must not mark the replacement's slot dead"
        );
        let workers = registry.get("m", Some("1")).unwrap().workers;
        assert_eq!(
            workers[0].status,
            crate::registry::types::WorkerStatus::Ready,
            "a stale exit event must not flip the replacement's registry entry"
        );
        assert_eq!(
            workers[0].pid,
            Some(2222),
            "the replacement's pid must stay"
        );

        // Sanity: the CURRENT occupant's own exit event still acts.
        let outlier2 = Arc::new(crate::inference_queue::OutlierState::new(1));
        let handler2 = crash_exit_handler(
            None,
            Some(outlier2.clone()),
            registry.clone(),
            "m".to_string(),
            "1".to_string(),
            0,
            Some(2222),
            CrashRecovery::default(),
        );
        handler2(WorkerExitKind::Crash);
        assert!(
            outlier2.is_dead(0),
            "the current occupant's crash must still mark the slot dead"
        );
    }

    // ===== Crash restart scheduling =====

    fn crash_restart_config() -> CrashRestartConfig {
        CrashRestartConfig {
            enabled: true,
            initial_delay: Duration::from_secs(2),
            max_delay: Duration::from_secs(60),
            max_fast_attempts: 5,
            slow_delay: Duration::from_secs(300),
            reset_after: Duration::from_secs(600),
            rate_limit_per_minute: 0,
        }
    }

    fn assert_delay_within(delay: Duration, base: Duration) {
        let jitter = Duration::from_millis(CRASH_RESTART_MAX_JITTER_MS);
        assert!(
            delay >= base && delay < base + jitter,
            "expected {base:?} + jitter, got {delay:?}"
        );
    }

    #[test]
    fn crash_restart_delay_grows_exponentially_then_falls_back_to_slow() {
        let config = crash_restart_config();
        let mut state = CrashRestartState::default();
        let mut window = std::collections::VecDeque::new();
        let now = std::time::Instant::now();
        for (attempt, base_secs) in [(1, 2), (2, 4), (3, 8), (4, 16), (5, 32)] {
            let delay =
                next_crash_restart_delay(&config, &mut state, &mut window, "m", "1", 0, now)
                    .expect("enabled");
            assert_eq!(state.attempts, attempt);
            assert_delay_within(delay, Duration::from_secs(base_secs));
        }
        // Past max_fast_attempts the slot switches to the slow interval.
        let delay =
            next_crash_restart_delay(&config, &mut state, &mut window, "m", "1", 0, now).unwrap();
        assert_delay_within(delay, config.slow_delay);
    }

    #[test]
    fn crash_restart_delay_is_capped_at_max() {
        let mut config = crash_restart_config();
        config.initial_delay = Duration::from_secs(40);
        config.max_fast_attempts = 10;
        let mut state = CrashRestartState::default();
        let mut window = std::collections::VecDeque::new();
        let now = std::time::Instant::now();
        let first =
            next_crash_restart_delay(&config, &mut state, &mut window, "m", "1", 0, now).unwrap();
        assert_delay_within(first, Duration::from_secs(40));
        let second =
            next_crash_restart_delay(&config, &mut state, &mut window, "m", "1", 0, now).unwrap();
        assert_delay_within(second, config.max_delay);
    }

    #[test]
    fn crash_restart_streak_resets_after_the_reset_window() {
        let config = crash_restart_config();
        let now = std::time::Instant::now();
        let mut state = CrashRestartState {
            attempts: 4,
            last_crash: Some(now - Duration::from_secs(700)),
        };
        let mut window = std::collections::VecDeque::new();
        let delay =
            next_crash_restart_delay(&config, &mut state, &mut window, "m", "1", 0, now).unwrap();
        assert_eq!(state.attempts, 1, "a crash-free window resets the streak");
        assert_delay_within(delay, config.initial_delay);
    }

    #[test]
    fn crash_restart_rate_limit_forces_slow_without_consuming_budget() {
        let mut config = crash_restart_config();
        config.rate_limit_per_minute = 2;
        let mut state = CrashRestartState::default();
        let mut window = std::collections::VecDeque::new();
        let now = std::time::Instant::now();
        for _ in 0..2 {
            next_crash_restart_delay(&config, &mut state, &mut window, "m", "1", 0, now).unwrap();
        }
        assert_eq!(window.len(), 2, "the admitted restarts consume the budget");
        let limited =
            next_crash_restart_delay(&config, &mut state, &mut window, "m", "1", 0, now).unwrap();
        assert_delay_within(limited, config.slow_delay);
        assert_eq!(
            window.len(),
            2,
            "a deferred restart must not consume a budget ticket"
        );
    }

    #[test]
    fn crash_restart_disabled_returns_none() {
        let mut config = crash_restart_config();
        config.enabled = false;
        let mut state = CrashRestartState::default();
        let mut window = std::collections::VecDeque::new();
        assert!(next_crash_restart_delay(
            &config,
            &mut state,
            &mut window,
            "m",
            "1",
            0,
            std::time::Instant::now(),
        )
        .is_none());
        assert_eq!(state.attempts, 0);
        assert!(window.is_empty());
    }

    /// Regression: a crashed slot keeps its `WorkerProcess` entry until the
    /// respawn removes it, so slot presence must not suppress the delayed
    /// restart. Liveness comes from the outlier flag, which the crash marked
    /// dead and only a completed replacement revives.
    #[tokio::test]
    async fn delayed_crash_restart_ignores_the_crashed_process_entry() {
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        let config = crate::config::ModelConfig {
            crash_restart_initial_delay_secs: 0.0,
            crash_restart_rate_limit_per_minute: 0,
            ..Default::default()
        };
        registry
            .register(
                "crash_slot",
                "1",
                config,
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry
            .set_status("crash_slot", "1", VersionStatus::Degraded)
            .unwrap();

        let wm = Arc::new(WorkerManager::new(
            registry,
            std::path::PathBuf::new(),
            Arc::new(crate::inference_queue::InferenceQueue::new()),
            "debug".to_string(),
            Arc::new(crate::callback::CallbackRunner::new()),
        ));
        let key = model_version_key("crash_slot", "1");
        let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
        outlier.mark_dead(0);
        wm.outlier_states.write().await.insert(key.clone(), outlier);
        // The crashed process entry is still registered at this point.
        wm.workers.write().await.insert(
            key,
            vec![WorkerProcess {
                worker_id: 0,
                endpoint: String::new(),
                shutdown_tx: None,
                done_rx: None,
                kill_timeout: Duration::from_secs(1),
            }],
        );
        let mut rx = wm
            .respawn_rx
            .lock()
            .await
            .take()
            .expect("a fresh manager owns the receiver");

        wm.schedule_crash_restart(&RespawnSignal {
            model_name: "crash_slot".to_string(),
            version: "1".to_string(),
            worker_id: 0,
            reason: "crash",
            graceful: false,
            delayed: false,
        })
        .await;

        let signal = timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("the delayed restart must be scheduled")
            .expect("respawn channel stays open");
        assert_eq!(signal.reason, "crash");
        assert!(signal.delayed);
        assert!(!signal.graceful);
    }

    #[tokio::test]
    async fn crash_enqueues_restart_and_refreshes_only_for_current_occupant() {
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        registry
            .register(
                "crash_recovery",
                "1",
                crate::config::ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry
            .set_workers(
                "crash_recovery",
                "1",
                vec![crate::registry::types::WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: String::new(),
                    pid: Some(2222),
                    status: crate::registry::types::WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();
        let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));

        // Stale pid: neither refresh nor a restart signal may fire.
        let (stale_tx, mut stale_rx) = tokio::sync::mpsc::channel(4);
        let stale_refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stale_refreshes_c = stale_refreshes.clone();
        let stale_handler = crash_exit_handler(
            None,
            Some(outlier.clone()),
            registry.clone(),
            "crash_recovery".to_string(),
            "1".to_string(),
            0,
            Some(1111),
            CrashRecovery {
                respawn_tx: Some(stale_tx),
                refresh_status: Some(Arc::new(move || {
                    stale_refreshes_c.fetch_add(1, Ordering::SeqCst);
                })),
            },
        );
        stale_handler(WorkerExitKind::Crash);
        assert_eq!(
            stale_refreshes.load(Ordering::SeqCst),
            0,
            "a stale exit event must not refresh readiness"
        );
        assert!(
            stale_rx.try_recv().is_err(),
            "a stale exit event must not enqueue a crash restart"
        );
        assert!(!outlier.is_dead(0));

        // Current occupant: both side effects fire.
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let refreshes_c = refreshes.clone();
        let handler = crash_exit_handler(
            None,
            Some(outlier.clone()),
            registry.clone(),
            "crash_recovery".to_string(),
            "1".to_string(),
            0,
            Some(2222),
            CrashRecovery {
                respawn_tx: Some(tx),
                refresh_status: Some(Arc::new(move || {
                    refreshes_c.fetch_add(1, Ordering::SeqCst);
                })),
            },
        );
        handler(WorkerExitKind::Crash);
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        let signal = rx.try_recv().expect("crash must enqueue a restart");
        assert_eq!(signal.model_name, "crash_recovery");
        assert_eq!(signal.version, "1");
        assert_eq!(signal.worker_id, 0);
        assert_eq!(signal.reason, "crash");
        assert!(!signal.graceful);
        assert!(
            !signal.delayed,
            "a fresh crash signal is not a delayed re-send"
        );
        assert!(outlier.is_dead(0));
    }

    #[tokio::test]
    async fn reclassified_stale_stop_does_not_auto_respawn() {
        let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
        let registry = Arc::new(crate::registry::ModelRegistry::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let handler = crash_exit_handler_with_grace(
            None,
            Some(outlier.clone()),
            registry,
            "reclassified".to_string(),
            "1".to_string(),
            0,
            None,
            Some(Duration::from_secs(60)),
            CrashRecovery {
                respawn_tx: Some(tx),
                refresh_status: None,
            },
        );
        run_clean_exit_monitor(handler).await;
        assert!(outlier.is_dead(0), "the stale-stop replay is still a crash");
        assert!(
            rx.try_recv().is_err(),
            "a stale-stop replay must not feed the crash-restart loop"
        );
    }

    #[tokio::test]
    async fn draining_nonzero_exit_is_killed_not_crash() {
        let model = "drain_classify";
        let before = crate::metrics::prometheus::WORKER_CRASHES_TOTAL
            .with_label_values(&[model, "1"])
            .get();

        #[cfg(unix)]
        let child = tokio::process::Command::new("false")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let observed = Arc::new(std::sync::Mutex::new(None));
        let observed_c = observed.clone();
        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            model,
            "1",
            0,
            shutdown_rx,
            move |kind| {
                *observed_c.lock().unwrap() = Some(kind);
            },
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(true)), // draining
        );
        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor should signal completion")
            .expect("completion channel dropped");

        assert_eq!(
            *observed.lock().unwrap(),
            Some(WorkerExitKind::Killed),
            "a non-zero exit while draining is expected teardown, not a crash"
        );
        let after = crate::metrics::prometheus::WORKER_CRASHES_TOTAL
            .with_label_values(&[model, "1"])
            .get();
        assert_eq!(after, before, "drain exits must not count as crashes");
    }

    /// An unload landing while a respawn's
    /// replacement is still in setup() must not let the respawn re-create
    /// torn-down state (custom-metric refs/families, route entries) for the
    /// dead version. Deterministic: the unload runs while the replacement
    /// is blocked in its slow setup(), so registration would happen AFTER
    /// the unload completed.
    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial(custom_metrics)]
    async fn unload_landing_mid_respawn_leaves_no_metric_residue() {
        let key = "respawnrace_gauge:gauge";
        assert!(
            !crate::metrics::prometheus::custom_family_registered_for_test(key),
            "precondition: respawnrace_gauge must be unregistered"
        );
        let tag = "respawnrace";
        let repo =
            std::env::temp_dir().join(format!("lite-server-respawnrace-{}", std::process::id()));
        let model_dir = repo.join(tag).join("1");
        std::fs::create_dir_all(&model_dir).unwrap();
        std::fs::write(
            model_dir.join("model.py"),
            r#"import os
import time
from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        self.register_metric("respawnrace_gauge", "gauge")
        with open(f"setup_pid_{os.getpid()}.txt", "w") as f:
            f.write(str(os.getpid()))
        time.sleep(3)

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output
"#,
        )
        .unwrap();
        std::fs::write(
            model_dir.join("config.yaml"),
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\n",
        )
        .unwrap();

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let wm = std::sync::Arc::new(
            WorkerManager::new(
                registry.clone(),
                repo.clone(),
                std::sync::Arc::new(crate::inference_queue::InferenceQueue::new()),
                "error".to_string(),
                std::sync::Arc::new(crate::callback::CallbackRunner::new()),
            )
            .with_custom_metrics(true),
        );
        let config = crate::config::ModelConfig {
            startup_timeout: 60.0,
            worker_kill_timeout: 1.0,
            ..Default::default()
        };
        wm.load_model(tag, "1", &config)
            .await
            .expect("load must succeed");
        // The load registered the worker's custom metric.
        assert!(
            crate::metrics::prometheus::custom_family_registered_for_test(key),
            "setup: load registered the custom metric"
        );
        let pids_seen = || {
            std::fs::read_dir(&model_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| {
                    e.file_name()
                        .into_string()
                        .unwrap()
                        .starts_with("setup_pid_")
                })
                .count()
        };

        // Start a kill-mode respawn; wait for the REPLACEMENT's setup marker
        // (a second pid file), then unload mid-setup.
        let wm_respawn = wm.clone();
        let mut respawn = tokio::spawn(async move {
            wm_respawn
                .respawn_worker(tag, "1", 0, "health_check", false)
                .await
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if pids_seen() >= 2 {
                break;
            }
            if respawn.is_finished() {
                let r = (&mut respawn).await.expect("respawn task panicked");
                let contents: Vec<_> = std::fs::read_dir(&model_dir)
                    .unwrap()
                    .filter_map(|e| e.ok().map(|x| x.file_name()))
                    .collect();
                panic!(
                    "respawn finished before the replacement reached setup: {r:?}; dir: {contents:?}"
                );
            }
            assert!(
                std::time::Instant::now() < deadline,
                "replacement never reached setup()"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        wm.unload_version(tag, "1")
            .await
            .expect("unload mid-respawn must succeed");

        let result = (&mut respawn).await.expect("respawn task panicked");
        assert!(
            result.is_err(),
            "the respawn must not report success for a version unloaded underneath it"
        );
        assert!(
            !crate::metrics::prometheus::custom_family_registered_for_test(key),
            "the mid-respawn unload must not leave re-registered metric state"
        );
        assert!(
            wm.route_table
                .read()
                .await
                .get(&model_version_key(tag, "1"))
                .is_none(),
            "no route-table residue for the torn-down version"
        );

        // No worker of this model may survive (registered or not).
        tokio::time::sleep(Duration::from_secs(1)).await;
        for entry in std::fs::read_dir(&model_dir).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if let Some(pid_str) = name
                .strip_prefix("setup_pid_")
                .and_then(|s| s.strip_suffix(".txt"))
            {
                let pid: i32 = pid_str.parse().unwrap();
                let alive = unsafe { libc::kill(pid, 0) } == 0;
                if alive {
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                }
                assert!(!alive, "worker pid {pid} survived the mid-respawn unload");
            }
        }
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// Device-placement harness: an echo model whose `setup` appends the
    /// device string it received to a marker file, so tests can assert which
    /// device each spawned worker (initial or replacement) landed on.
    /// Returns (manager, repo, marker).
    #[cfg(unix)]
    async fn device_marker_harness(
        tag: &str,
        devices: serde_json::Value,
        continuous_batching: bool,
    ) -> (WorkerManager, std::path::PathBuf, std::path::PathBuf) {
        let repo =
            std::env::temp_dir().join(format!("lite-server-devplan-{tag}-{}", std::process::id()));
        let model_dir = repo.join(tag).join("1");
        std::fs::create_dir_all(&model_dir).unwrap();
        let marker = repo.join("devices.txt");
        std::fs::write(
            model_dir.join("model.py"),
            format!(
                r#"from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        with open({marker:?}, "a") as f:
            f.write(device + "\n")

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {{"output": x}}

    def encode_response(self, output):
        return output
"#,
                marker = marker.display().to_string()
            ),
        )
        .unwrap();
        std::fs::write(
            model_dir.join("config.yaml"),
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\n",
        )
        .unwrap();

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let wm = WorkerManager::new(
            registry,
            repo.clone(),
            std::sync::Arc::new(crate::inference_queue::InferenceQueue::new()),
            "debug".to_string(),
            std::sync::Arc::new(crate::callback::CallbackRunner::new()),
        );
        let config = crate::config::ModelConfig {
            devices: Some(devices),
            continuous_batching,
            ..Default::default()
        };
        wm.load_model(tag, "1", &config)
            .await
            .expect("load must succeed");
        (wm, repo, marker)
    }

    /// Device placement (list form): a respawned worker must land back on
    /// the device its slot started on — the respawn path resolves through
    /// the same plan as the initial spawn.
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_keeps_slot_device_for_list_form() {
        let (wm, _repo, marker) =
            device_marker_harness("devlist", serde_json::json!([0, 1]), false).await;
        let wm = std::sync::Arc::new(wm);
        // Load spawned worker 0 → cpu:0, worker 1 → cpu:1.
        wm.respawn_worker("devlist", "1", 1, "health_check", false)
            .await
            .expect("respawn must succeed");
        let recorded = std::fs::read_to_string(&marker).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines,
            vec!["cpu:0", "cpu:1", "cpu:1"],
            "the replacement for worker 1 must be spawned on cpu:1 again"
        );
    }

    /// Device placement (map form): explicit per-device counts survive a
    /// respawn — the replacement keeps its slot's device.
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_keeps_slot_device_for_map_form() {
        let (wm, _repo, marker) =
            device_marker_harness("devmap", serde_json::json!({ "1": 2 }), false).await;
        let wm = std::sync::Arc::new(wm);
        // Load spawned workers 0 and 1, both on cpu:1.
        wm.respawn_worker("devmap", "1", 0, "health_check", false)
            .await
            .expect("respawn must succeed");
        let recorded = std::fs::read_to_string(&marker).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines,
            vec!["cpu:1", "cpu:1", "cpu:1"],
            "the replacement for worker 0 must be spawned on cpu:1 again"
        );
    }

    /// Device placement under continuous_batching: per-device counts are
    /// forced to one worker per unique device (mirroring the
    /// workers_per_device=1 force), so a map count of 2 yields ONE worker.
    #[cfg(unix)]
    #[tokio::test]
    async fn cb_load_forces_one_worker_per_unique_device() {
        let (_wm, _repo, marker) =
            device_marker_harness("devcb", serde_json::json!({ "0": 2 }), true).await;
        let recorded = std::fs::read_to_string(&marker).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines,
            vec!["cpu:0"],
            "continuous_batching must spawn exactly one worker for the unique device"
        );
    }

    /// Harness: a temp repo with an echo model whose `predict` appends one
    /// marker line per call, so tests can count how many warmup inferences a
    /// worker process actually ran. Returns (manager, registry, repo, marker).
    #[cfg(unix)]
    async fn rewarm_harness(
        tag: &str,
        iterations: u32,
    ) -> (
        WorkerManager,
        std::sync::Arc<crate::registry::ModelRegistry>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        let repo =
            std::env::temp_dir().join(format!("lite-server-g2-{tag}-{}", std::process::id()));
        let model_dir = repo.join(tag).join("1");
        std::fs::create_dir_all(&model_dir).unwrap();
        let marker = repo.join("marker.txt");
        std::fs::write(
            model_dir.join("model.py"),
            format!(
                r#"from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        with open({marker:?}, "a") as f:
            f.write("w\n")
        return {{"output": x}}

    def encode_response(self, output):
        return output
"#,
                marker = marker.display().to_string()
            ),
        )
        .unwrap();
        std::fs::write(
            model_dir.join("config.yaml"),
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
        )
        .unwrap();
        std::fs::write(model_dir.join("warmup_input.json"), "{\"input\": 7}").unwrap();

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let wm = WorkerManager::new(
            registry.clone(),
            repo.clone(),
            std::sync::Arc::new(crate::inference_queue::InferenceQueue::new()),
            "debug".to_string(),
            std::sync::Arc::new(crate::callback::CallbackRunner::new()),
        );
        let mut config = crate::config::ModelConfig::default();
        config.policies.warmup = Some(crate::config::WarmupPolicy {
            enabled: true,
            samples: vec![crate::config::WarmupSample {
                input_ref: "warmup_input.json".to_string(),
                iterations,
                ..Default::default()
            }],
            timeout_secs: 30.0,
            ..Default::default()
        });
        wm.load_model(tag, "1", &config)
            .await
            .expect("load with a valid warmup sample must succeed");
        (wm, registry, repo, marker)
    }

    /// A respawned replacement is a cold process — with warmup enabled it
    /// must be re-warmed (pinned to its own slot) BEFORE the version returns
    /// to Ready, so post-recovery traffic never pays the cold-start cost.
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_rewarms_replacement_worker() {
        let warmups = || {
            crate::metrics::prometheus::MODEL_WARMUP_TOTAL
                .with_label_values(&["g2_rewarm", "1", "success"])
                .get()
        };
        let w0 = warmups();
        let (wm, registry, repo, marker) = rewarm_harness("g2_rewarm", 2).await;
        let wm = std::sync::Arc::new(wm);
        assert_eq!(warmups(), w0 + 1.0, "the load-time warmup must be counted");
        let lines = |p: &std::path::Path| {
            std::fs::read_to_string(p)
                .unwrap_or_default()
                .lines()
                .count()
        };
        assert_eq!(
            lines(&marker),
            2,
            "load warmup: 1 worker x 1 sample x 2 iterations"
        );

        wm.respawn_worker("g2_rewarm", "1", 0, "health_check", false)
            .await
            .expect("respawn must succeed");

        // The re-warm runs as a background task (the respawn listener is
        // a global serial loop) — poll for its effects instead of expecting
        // them synchronously.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while (lines(&marker) < 4 || warmups() < w0 + 2.0) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(warmups(), w0 + 2.0, "the respawn re-warm must be counted");
        assert_eq!(
            lines(&marker),
            4,
            "respawn must re-warm the cold replacement (2 more units)"
        );
        let status = registry.get("g2_rewarm", Some("1")).map(|mv| mv.status);
        assert_eq!(
            status,
            Some(crate::registry::types::VersionStatus::Ready),
            "a successful re-warm returns the version to Ready"
        );
        let outlier = wm
            .outlier_state("g2_rewarm", "1")
            .await
            .expect("outlier state");
        assert!(
            !outlier.is_ejected(0) && !outlier.is_dead(0),
            "re-warmed replacement must be back in rotation"
        );

        let _ = wm.unload_model("g2_rewarm", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// The respawn listener is a GLOBAL serial loop —
    /// a re-warm running inline would stall crash recovery for every other
    /// model (the re-warm has no default total budget). The respawn must
    /// return with the re-warm still running in the background; the cold
    /// slot is then force-ejected after the fact if the re-warm fails.
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_returns_before_rewarm_completes() {
        let repo =
            std::env::temp_dir().join(format!("lite-server-g2-async-{}", std::process::id()));
        let model_dir = repo.join("g2_async").join("1");
        std::fs::create_dir_all(&model_dir).unwrap();
        let marker = repo.join("marker.txt");
        // Sleep BEFORE the marker write: a completed re-warm is exactly 2 new
        // lines; an in-flight one is fewer.
        std::fs::write(
            model_dir.join("model.py"),
            format!(
                r#"from lite_server import LitAPI
import asyncio


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    async def predict(self, x):
        await asyncio.sleep(1.0)
        with open({marker:?}, "a") as f:
            f.write("w\n")
        return {{"output": x}}

    def encode_response(self, output):
        return output
"#,
                marker = marker.display().to_string()
            ),
        )
        .unwrap();
        std::fs::write(
            model_dir.join("config.yaml"),
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
        )
        .unwrap();
        std::fs::write(model_dir.join("warmup_input.json"), "{\"input\": 7}").unwrap();

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let wm = std::sync::Arc::new(WorkerManager::new(
            registry.clone(),
            repo.clone(),
            std::sync::Arc::new(crate::inference_queue::InferenceQueue::new()),
            "debug".to_string(),
            std::sync::Arc::new(crate::callback::CallbackRunner::new()),
        ));
        let mut config = crate::config::ModelConfig::default();
        config.policies.warmup = Some(crate::config::WarmupPolicy {
            enabled: true,
            samples: vec![crate::config::WarmupSample {
                input_ref: "warmup_input.json".to_string(),
                iterations: 2,
                ..Default::default()
            }],
            timeout_secs: 30.0,
            ..Default::default()
        });
        wm.load_model("g2_async", "1", &config)
            .await
            .expect("load with a valid warmup sample must succeed");
        let lines = || {
            std::fs::read_to_string(&marker)
                .unwrap_or_default()
                .lines()
                .count()
        };
        assert_eq!(lines(), 2, "load warmup: 2 iterations");

        wm.respawn_worker("g2_async", "1", 0, "health_check", false)
            .await
            .expect("respawn must succeed");

        assert!(
            lines() < 4,
            "respawn must NOT block on the re-warm (2 x 1s units), got {} lines",
            lines()
        );
        // The background re-warm still completes.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while lines() < 4 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(lines(), 4, "the background re-warm must finish");

        let _ = wm.unload_model("g2_async", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// When the re-warm fails (sample file unreadable), the cold
    /// replacement must LEAVE rotation — force-ejected, so the coordinator
    /// keeps the version Degraded and the circuit's half-open probe can still
    /// re-warm it lazily on later real traffic. The failure is counted and
    /// the version is never marked Failed (runtime recovery ≠ load failure).
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_warmup_failure_force_ejects_replacement() {
        let (wm, registry, repo, _marker) = rewarm_harness("g2_rewarm_fail", 1).await;
        let wm = std::sync::Arc::new(wm);
        // Break the sample AFTER load so only the re-warm fails reading it.
        std::fs::remove_file(
            repo.join("g2_rewarm_fail")
                .join("1")
                .join("warmup_input.json"),
        )
        .unwrap();
        let labels = &["g2_rewarm_fail", "1", "warmup"];
        let before = crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
            .with_label_values(labels)
            .get();

        wm.respawn_worker("g2_rewarm_fail", "1", 0, "health_check", false)
            .await
            .expect("the respawn itself succeeded — only the re-warm failed");

        // The re-warm (and thus the force-eject) runs in a background
        // task — poll for the ejection.
        let outlier = wm
            .outlier_state("g2_rewarm_fail", "1")
            .await
            .expect("outlier state");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !outlier.is_ejected(0) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            outlier.is_ejected(0),
            "cold replacement must be ejected from rotation"
        );
        assert!(
            !outlier.is_dead(0),
            "ejected, not dead: half-open recovery must stay possible"
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut after;
        let mut status;
        loop {
            after = crate::metrics::prometheus::WORKER_RESPAWN_FAILURES_TOTAL
                .with_label_values(labels)
                .get();
            status = registry
                .get("g2_rewarm_fail", Some("1"))
                .map(|mv| mv.status);
            if (after == before + 1.0
                && status == Some(crate::registry::types::VersionStatus::Degraded))
                || std::time::Instant::now() >= deadline
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(after, before + 1.0, "re-warm failure must be counted");
        assert_eq!(
            status,
            Some(crate::registry::types::VersionStatus::Degraded),
            "re-warm failure leaves the version Degraded, never Failed"
        );

        let _ = wm.unload_model("g2_rewarm_fail", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// Graceful-respawn harness: an echo model whose `teardown` runs
    /// `teardown_body`, so tests can tell a graceful stop (teardown ran)
    /// from a SIGKILL (no teardown). Returns (manager, registry, repo, marker).
    #[cfg(unix)]
    async fn teardown_marker_harness(
        tag: &str,
        teardown_body: &str,
        kill_timeout: f32,
    ) -> (
        std::sync::Arc<WorkerManager>,
        std::sync::Arc<crate::registry::ModelRegistry>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        let repo =
            std::env::temp_dir().join(format!("lite-server-grace-{tag}-{}", std::process::id()));
        let model_dir = repo.join(tag).join("1");
        std::fs::create_dir_all(&model_dir).unwrap();
        let marker = repo.join("teardown.txt");
        // `{marker}` in teardown_body expands to the absolute marker path.
        let teardown_body = teardown_body.replace("{marker}", &marker.display().to_string());
        std::fs::write(
            model_dir.join("model.py"),
            format!(
                r#"from lite_server import LitAPI


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {{"output": x}}

    def encode_response(self, output):
        return output

    def teardown(self):
        {teardown_body}
"#,
            ),
        )
        .unwrap();
        std::fs::write(
            model_dir.join("config.yaml"),
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
        )
        .unwrap();

        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        let wm = std::sync::Arc::new(WorkerManager::new(
            registry.clone(),
            repo.clone(),
            std::sync::Arc::new(crate::inference_queue::InferenceQueue::new()),
            "error".to_string(),
            std::sync::Arc::new(crate::callback::CallbackRunner::new()),
        ));
        let config = crate::config::ModelConfig {
            worker_kill_timeout: kill_timeout,
            ..Default::default()
        };
        wm.load_model(tag, "1", &config)
            .await
            .expect("load must succeed");
        (wm, registry, repo, marker)
    }

    /// Rolling recycle: a graceful respawn must send the ZMQ stop message and
    /// wait for the old worker, so it runs its teardown hook and exits
    /// cleanly instead of being SIGKILLed.
    #[cfg(unix)]
    #[tokio::test]
    async fn should_run_teardown_hook_in_graceful_respawn() {
        let (wm, registry, repo, marker) =
            teardown_marker_harness("grace_stop", "open(r'{marker}', 'a').write('t\\n')", 10.0)
                .await;

        wm.respawn_worker("grace_stop", "1", 0, "rolling_recycle", true)
            .await
            .expect("graceful respawn must succeed");

        assert!(
            marker.exists(),
            "graceful respawn must let the old worker run teardown"
        );
        let status = registry.get("grace_stop", Some("1")).map(|mv| mv.status);
        assert_eq!(
            status,
            Some(crate::registry::types::VersionStatus::Ready),
            "a successful graceful respawn returns the version to Ready"
        );

        let _ = wm.unload_model("grace_stop", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// Kill mode (health-check escalation) must keep its kill-only teardown:
    /// no stop message, no teardown hook — the worker is SIGKILLed.
    #[cfg(unix)]
    #[tokio::test]
    async fn should_not_run_teardown_hook_in_kill_respawn() {
        let (wm, _registry, repo, marker) =
            teardown_marker_harness("kill_mode", "open(r'{marker}', 'a').write('t\\n')", 10.0)
                .await;

        wm.respawn_worker("kill_mode", "1", 0, "health_check", false)
            .await
            .expect("kill-mode respawn must succeed");

        assert!(
            !marker.exists(),
            "kill-mode respawn must not send a stop message (no teardown)"
        );

        let _ = wm.unload_model("kill_mode", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }

    /// A worker hung inside teardown must not stall a graceful respawn:
    /// after kill_timeout the monitor SIGKILLs it and the replacement still
    /// comes up (the stale-stop replay hazard is warn-logged, not fatal).
    #[cfg(unix)]
    #[tokio::test]
    async fn should_escalate_to_sigkill_when_graceful_stop_hangs() {
        let (wm, registry, repo, _marker) =
            teardown_marker_harness("hang_stop", "import time; time.sleep(3600)", 1.0).await;

        timeout(
            Duration::from_secs(30),
            wm.respawn_worker("hang_stop", "1", 0, "rolling_recycle", true),
        )
        .await
        .expect("graceful respawn must not stall on a hung worker")
        .expect("respawn must succeed after SIGKILL escalation");

        let status = registry.get("hang_stop", Some("1")).map(|mv| mv.status);
        assert_eq!(
            status,
            Some(crate::registry::types::VersionStatus::Ready),
            "the replacement must come up after the hung worker is killed"
        );

        let _ = wm.unload_model("hang_stop", Some("1")).await;
        let _ = std::fs::remove_dir_all(&repo);
    }

    #[tokio::test]
    async fn test_respawn_channel_creation() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::inference_queue::RespawnSignal>(8);
        tx.send(crate::inference_queue::RespawnSignal {
            model_name: "m".to_string(),
            version: "1".to_string(),
            worker_id: 0,
            reason: "health_check",
            graceful: false,
            delayed: false,
        })
        .await
        .unwrap();
        let sig = rx.recv().await.unwrap();
        assert_eq!(sig.model_name, "m");
        assert_eq!(sig.worker_id, 0);
        assert_eq!(sig.reason, "health_check");
    }

    #[tokio::test]
    async fn test_monitor_exits_on_shutdown() {
        let mut cmd = Command::new("python");
        cmd.arg("-c").arg("import time; time.sleep(60)");
        let child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done = Arc::new(AtomicBool::new(false));
        let done_c = done.clone();

        spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test",
            "1",
            0,
            shutdown_rx,
            move |_kind| {
                done_c.store(true, Ordering::SeqCst);
            },
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );

        // Send shutdown
        shutdown_tx.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            done.load(Ordering::SeqCst),
            "monitor should exit on shutdown signal"
        );
    }

    // ===== Orphan prevention: kill completion signal =====

    /// Regression: shutdown/unload must not return before the worker process
    /// is actually killed+reaped. Otherwise the child is orphaned and its ZMQ
    /// socket auto-reconnect steals the re-bound socket after a restart.
    #[tokio::test]
    async fn test_monitor_signals_completion_after_shutdown_kill() {
        let mut cmd = Command::new("python");
        cmd.arg("-c").arg("import time; time.sleep(60)");
        let child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(unix)]
        let pid = child.id().unwrap() as i32;

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test",
            "1",
            0,
            shutdown_rx,
            |_kind| {},
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );

        shutdown_tx.send(()).unwrap();

        // Completion must arrive promptly — it may only be sent after
        // kill().await has reaped the child.
        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor should signal completion promptly after kill")
            .expect("completion channel should not be dropped without signal");

        #[cfg(unix)]
        {
            let alive = unsafe { libc::kill(pid, 0) } == 0;
            assert!(
                !alive,
                "worker process {} should be dead once completion fires",
                pid
            );
        }
    }

    /// Natural exit must also fire the completion signal (callers treat both
    /// paths uniformly).
    #[tokio::test]
    async fn test_monitor_signals_completion_on_natural_exit() {
        #[cfg(unix)]
        let child = tokio::process::Command::new("false")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test",
            "1",
            0,
            shutdown_rx,
            |_kind| {},
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );

        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor should signal completion after natural exit")
            .expect("completion channel should not be dropped without signal");
    }

    /// Guard: workers must be spawned with kill_on_drop so a server panic or
    /// runtime drop cannot orphan them — the Child handle is the last resort
    /// when graceful shutdown never runs.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_worker_command_kills_child_on_drop() {
        let child = test_command("import time; time.sleep(60)")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id().unwrap() as i32;

        drop(child);

        // kill_on_drop sends SIGKILL on drop and tokio reaps in the
        // background; poll briefly for the pid to disappear.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut alive = true;
        while std::time::Instant::now() < deadline {
            if unsafe { libc::kill(pid, 0) } != 0 {
                alive = false;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            !alive,
            "dropped worker process {} should be killed via kill_on_drop",
            pid
        );
    }

    /// Worker processes MUST be in their own process group so terminal SIGINT
    /// (Ctrl+C) only reaches the server, not the workers. Without this, SIGINT
    /// kills workers before the server can run graceful shutdown, producing
    /// spurious "exited unexpectedly" errors and ZMQ send failures.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_worker_command_uses_own_process_group() {
        let child = test_command("import time; time.sleep(10)")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let child_pid = child.id().unwrap() as i32;
        let server_pgid = unsafe { libc::getpgid(0) };
        let child_pgid = unsafe { libc::getpgid(child_pid) };

        // The child must be in its own process group (PGID == its own PID when
        // spawned with process_group(0)), different from the server's PGID.
        assert_eq!(
            child_pgid, child_pid,
            "worker should be process group leader (PGID == PID)"
        );
        assert_ne!(
            child_pgid, server_pgid,
            "worker process group {} must differ from server process group {}",
            child_pgid, server_pgid
        );

        // Clean up
        unsafe { libc::kill(child_pid, libc::SIGKILL) };
    }

    // ===== Worker startup stderr drain (diagnostics on early exit) =====
    // When a worker exits before sending "ready" (n==0 on the stdout handshake),
    // its stderr — holding the real Python traceback — used to be dropped.
    // These cover the pure `tail_lines` and async `drain_worker_stderr` helpers
    // that surface the last few stderr lines in the crash message.

    #[test]
    fn tail_lines_returns_last_n_lines() {
        let text = "line0\nline1\nline2\nline3\nline4\nline5\nline6";
        assert_eq!(tail_lines(text, 3), "line4\nline5\nline6");
    }

    #[test]
    fn tail_lines_returns_all_when_fewer_than_n() {
        assert_eq!(tail_lines("only\none", 5), "only\none");
    }

    #[test]
    fn tail_lines_empty_input_returns_empty() {
        assert_eq!(tail_lines("", 5), "");
    }

    #[test]
    fn tail_lines_zero_n_returns_empty() {
        assert_eq!(tail_lines("a\nb\nc", 0), "");
    }

    #[test]
    fn tail_lines_keeps_real_traceback_error_line() {
        // A realistic traceback: the actionable line (ModuleNotFoundError) is
        // the LAST line — it must survive the tail truncation.
        let tb = "Traceback (most recent call last):\n\
  File \"model.py\", line 10, in <module>\n    import torch\n\
ModuleNotFoundError: No module named 'torch'";
        let tail = tail_lines(tb, 5);
        assert!(tail.contains("ModuleNotFoundError: No module named 'torch'"));
    }

    #[tokio::test]
    async fn drain_worker_stderr_captures_until_eof_then_tails() {
        // 7 lines; drain reads all (EOF) and returns the last 5.
        let stderr: &[u8] = b"l0\nl1\nl2\nl3\nl4\nl5\nl6\n";
        let got = drain_worker_stderr(stderr, &Default::default()).await;
        assert_eq!(got, "l2\nl3\nl4\nl5\nl6");
    }

    #[tokio::test]
    async fn drain_worker_stderr_empty_returns_empty() {
        let got = drain_worker_stderr(&b""[..], &Default::default()).await;
        assert_eq!(got, "");
    }

    #[tokio::test]
    async fn drain_worker_stderr_caps_at_64kb_before_eof() {
        // 64KB of filler followed by a marker line that only exists past the
        // cap. If the drain respects the 64KB cap it stops reading BEFORE the
        // marker; if it ignores the cap and reads to EOF, the marker leaks in.
        let mut bytes: Vec<u8> = Vec::with_capacity(64 * 1024 + 32);
        while bytes.len() < 64 * 1024 {
            bytes.extend_from_slice(b"x\n");
        }
        bytes.extend_from_slice(b"AFTER_CAP_MARKER\n");
        assert!(bytes.len() > 64 * 1024);

        let got = drain_worker_stderr(&bytes[..], &Default::default()).await;
        assert!(
            !got.contains("AFTER_CAP_MARKER"),
            "drain read past the 64KB cap: {got:?}"
        );
    }

    #[tokio::test]
    async fn drain_worker_stderr_does_not_hang_on_open_pipe() {
        // A pipe that never writes and never closes: the drain must give up at
        // the deadline and return whatever it captured (empty), not hang.
        let (_tx, rx) = tokio::io::duplex(64);
        // keep _tx alive so the pipe never sees EOF
        let got = drain_worker_stderr_bounded(rx, Duration::from_millis(50), 64 * 1024).await;
        assert_eq!(got, "");
        let _ = _tx;
    }
}
