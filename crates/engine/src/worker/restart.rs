//! Crash-restart scheduling and bookkeeping: per-slot backoff, the
//! process-wide rate-limit budget, and the per-version teardown purge.

use super::WorkerManager;
use crate::inference_queue::{model_version_key, RespawnSignal};
use crate::registry::types::VersionStatus;
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

/// Side effects the crash handler may trigger beyond its local bookkeeping.
/// Assembled at the monitor construction site. `refresh_status` re-derives the
/// version's readiness from live facts immediately (the periodic coordinator
/// may be disabled); `respawn_tx` enqueues the delayed crash-restart path.
#[derive(Default)]
pub(crate) struct CrashRecovery {
    pub respawn_tx: Option<tokio::sync::mpsc::UnboundedSender<RespawnSignal>>,
    pub refresh_status: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Terminating signal of a Unix exit status. Other platforms report none.
#[cfg(unix)]
pub(super) fn terminating_signal(status: &std::process::ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    status.signal()
}

#[cfg(not(unix))]
pub(super) fn terminating_signal(_status: &std::process::ExitStatus) -> Option<i32> {
    None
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
    /// Resolve a fresh crash signal's backoff and schedule the delayed
    /// re-send off the serial listener. State is advanced here, at signal
    /// time, so the streak and the process-wide budget count attempts rather
    /// than successful restarts.
    pub(super) async fn schedule_crash_restart(self: &Arc<Self>, signal: &RespawnSignal) {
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
            // Only fails when the listener is gone (manager dropping), which
            // is exactly the case where no respawn can happen.
            if wm
                .respawn_tx
                .send(RespawnSignal {
                    model_name,
                    version,
                    worker_id,
                    reason: "crash",
                    graceful: false,
                    delayed: true,
                })
                .is_err()
            {
                tracing::debug!(worker_id, "Crash restart signal dropped: listener closed");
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
    /// Drop per-version restart bookkeeping when a generation is torn down:
    /// the pending retry count and the crash streak. A reload must start with
    /// a fresh backoff and retry budget rather than inheriting the old
    /// generation's counts; a retry already sleeping for this slot is dropped
    /// at fire time (no live process / no registry entry).
    pub(super) fn clear_restart_bookkeeping(&self, model_name: &str, version: &str) {
        self.respawn_retries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(m, v, _), _| !(m == model_name && v == version));
        self.crash_restart_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(m, v, _), _| !(m == model_name && v == version));
    }
}

#[cfg(test)]
mod tests {
    use super::super::WorkerProcess;
    use super::*;
    use crate::inference_queue::{model_version_key, RespawnSignal};
    use crate::registry::types::{ModelType, VersionStatus};
    use tokio::time::timeout;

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
                server_token: String::new(),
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
}
