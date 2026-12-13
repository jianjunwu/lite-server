//! Version health: gRPC Health reporter sync, Ready/Degraded status
//! coordination from outlier-ejection state, and load-failure marking.

use super::WorkerManager;
use crate::config::ReadinessPolicy;
use crate::inference_queue::{model_version_key, OutlierState};
use crate::registry::types::VersionStatus;
use crate::registry::ModelRegistry;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{info, warn};

/// Process-wide readiness rollup policy. The server config is immutable for
/// the lifetime of the process, so a static is a faithful carrier: the gRPC
/// health sync runs from background tasks that have no path to `Config`.
static READINESS_POLICY: AtomicU8 = AtomicU8::new(0);

/// Install the configured readiness rollup policy (called once by the
/// composition root before workers start). 0 = any, 1 = all.
pub fn set_readiness_policy(policy: ReadinessPolicy) {
    let encoded = match policy {
        ReadinessPolicy::Any => 0,
        ReadinessPolicy::All => 1,
    };
    READINESS_POLICY.store(encoded, Ordering::Relaxed);
}

fn readiness_policy() -> ReadinessPolicy {
    match READINESS_POLICY.load(Ordering::Relaxed) {
        1 => ReadinessPolicy::All,
        _ => ReadinessPolicy::Any,
    }
}

/// Transport-neutral health status pushed through [`HealthReporter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServingState {
    Serving,
    NotServing,
}

/// Sink for per-service health status. The gRPC adapter implements this over
/// tonic's `HealthReporter`, so the worker supervisor never names tonic.
///
/// Unlike the engine's other internal ports, this trait is intentionally
/// **not** sealed: its implementation lives in transport-grpc, and sealing it
/// would force the engine to depend on tonic — a layering inversion the
/// architecture gate forbids. It remains an open seam for transport adapters.
#[async_trait::async_trait]
pub trait HealthReporter: Send + Sync {
    async fn set_service_status(&self, service: &str, status: ServingState);
    async fn clear_service_status(&self, service: &str);
}

/// gRPC Health reporter state: the transport-neutral reporter plus the set of
/// per-model services currently published, so unloaded models can be cleared.
pub(super) struct GrpcHealthState {
    reporter: Arc<dyn HealthReporter>,
    known_models: std::collections::HashSet<String>,
    /// Once true, the overall "" service is forced NOT_SERVING so the
    /// gRPC LB health check drains during graceful shutdown.
    draining: bool,
}

/// Shared handle to the optional gRPC Health state (None until the gRPC
/// server installs its reporter).
pub(super) type GrpcHealthHandle = Arc<RwLock<Option<GrpcHealthState>>>;

/// Push registry health to the gRPC Health service:
/// - service `""` — whole server: follows `health.readiness_policy` (`any`:
///   SERVING while any version is serving; `all`: SERVING only when every
///   loaded version is serving, and NOT_SERVING for an empty registry)
/// - service `"{model}"` — SERVING when the model's active version is serving;
///   Loading/Failed/no-active → NOT_SERVING
///
/// "Serving" is exactly [`VersionStatus::is_serving`] — `Ready` or `Impaired`.
/// `Degraded` is NOT serving (no worker left in rotation), and the same
/// predicate gates the request paths, so a client can never get a 200 from
/// health and a 503 from inference. Services for models no longer in the
/// registry are cleared.
async fn sync_grpc_health(registry: &ModelRegistry, handle: &GrpcHealthHandle) {
    sync_grpc_health_with_policy(registry, handle, readiness_policy()).await;
}

/// Policy-explicit variant (unit-testable without touching the process
/// global).
async fn sync_grpc_health_with_policy(
    registry: &ModelRegistry,
    handle: &GrpcHealthHandle,
    policy: ReadinessPolicy,
) {
    let status = registry.server_status();

    // Mirror per-version readiness to Prometheus BEFORE the
    // reporter check below. The gauge tracks the state machine, not gRPC: with
    // gRPC disabled (`grpc.enabled: false` / `--no-grpc`) there is no reporter,
    // so doing this inside the reporter scope left `liteserver_model_ready`
    // never written — an orchestrator or alert scraping it saw nothing while
    // /readyz and inference behaved normally. Same predicate as the gRPC status
    // and the request gate, so the three cannot disagree.
    for e in &status.entries {
        crate::metrics::prometheus::set_model_ready(&e.name, &e.version, e.status.is_serving());
    }

    let mut guard = handle.write().await;
    let Some(state) = guard.as_mut() else {
        return;
    };

    let overall = match policy {
        // An empty registry has nothing to serve, so `all` must not be
        // vacuously ready.
        ReadinessPolicy::Any => status.has_serving(),
        ReadinessPolicy::All => {
            !status.entries.is_empty() && status.entries.iter().all(|e| e.status.is_serving())
        }
    };
    let overall = if overall {
        ServingState::Serving
    } else {
        ServingState::NotServing
    };
    // Once draining, force the overall "" service to NOT_SERVING so the
    // gRPC LB health check drains; per-model statuses still reflect reality.
    let overall = if state.draining {
        ServingState::NotServing
    } else {
        overall
    };
    state.reporter.set_service_status("", overall).await;

    let mut current: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut seen_models: std::collections::HashSet<String> = std::collections::HashSet::new();
    for e in &status.entries {
        // Per-version service "{model}/{version}".
        let version_svc = format!("{}/{}", e.name, e.version);
        let version_serving = e.status.is_serving();
        let version_status = if version_serving {
            ServingState::Serving
        } else {
            ServingState::NotServing
        };
        // The readiness gauge is written above, outside the reporter
        // scope (gRPC health only carries a binary serving/not-serving per
        // service, and the gauge must exist even when gRPC does not).
        state
            .reporter
            .set_service_status(&version_svc, version_status)
            .await;
        current.insert(version_svc);

        // Per-model service "{model}": follows the active version.
        if !seen_models.insert(e.name.to_string()) {
            continue; // already pushed this model
        }
        let serving = registry
            .active_version(&e.name)
            .and_then(|v| {
                status
                    .entries
                    .iter()
                    .find(|e2| e2.name == e.name && e2.version.as_str() == v)
            })
            .map(|e2| e2.status.is_serving())
            .unwrap_or(false);
        let svc_status = if serving {
            ServingState::Serving
        } else {
            ServingState::NotServing
        };
        state.reporter.set_service_status(&e.name, svc_status).await;
        current.insert(e.name.to_string());
    }

    let stale: Vec<String> = state.known_models.difference(&current).cloned().collect();
    for name in stale {
        state.reporter.clear_service_status(&name).await;
    }
    state.known_models = current;
}

/// Compute the reconciled status for a version from its outlier-ejection
/// state (status coordinator).
///
/// Returns `Some(new_status)` only when the status should change. Versions in
/// Pending/Loading/Failed/Unloading are event-driven and return `None` —
/// Failed in particular is load-phase only and must not be rewritten at
/// runtime (outlier ejection auto-recovers, so runtime impairment is always
/// Degraded). A missing outlier state means "no ejection info" and counts
/// every worker as healthy.
fn reconcile_version_status(
    registry: &ModelRegistry,
    model_name: &str,
    version: &str,
    outlier: Option<&OutlierState>,
) -> Option<VersionStatus> {
    let mv = registry.get(model_name, Some(version))?;
    // Only the states this coordinator owns are reconciled; the load-phase
    // states (Pending/Loading/WarmingUp/Failed/Unloading) belong to the load
    // path, and Failed deliberately does not self-heal here.
    if !matches!(
        mv.status,
        VersionStatus::Ready | VersionStatus::Impaired | VersionStatus::Degraded
    ) {
        return None;
    }
    // An ensemble owns no workers of its own: its readiness is its
    // DEPENDENCIES'. Every step must be runnable for any request to succeed, so
    // "some sub-models down" is not a partially-serving state — the ensemble
    // refuses traffic, which is also what the executor does per step. Recording
    // the deps (at plan parse) is what makes this derivable; while they are
    // still UNKNOWN this returns no change, i.e. the load-time `Ready`, and the
    // executor's per-step gate remains the only protection — exactly the
    // previous behaviour, so nothing regresses on that path.
    if mv.model_type == crate::registry::types::ModelType::Ensemble {
        let deps = registry.ensemble_deps(model_name, version)?;
        let steps_runnable = deps.iter().all(|(dep_model, dep_version)| {
            match registry.get(dep_model, dep_version.as_deref()) {
                // Absent (or no active version): the executor auto-loads
                // sub-models on demand (`ensure_sub_model_loaded`), so this is
                // NOT a serving failure — treating it as one would gate out the
                // very request whose execution triggers the load.
                None => true,
                Some(dep) => match dep.status {
                    // Settled non-serving: this step cannot run, and no
                    // in-flight load is going to change that on its own.
                    // `Unloading` is transitional but ALSO non-serving — a
                    // reload must finish before the dep can take traffic, so
                    // for the window the ensemble advertises Degraded rather
                    // than admit requests the executor would 503.
                    VersionStatus::Degraded | VersionStatus::Failed | VersionStatus::Unloading => {
                        false
                    }
                    // Serving, or still working its way there (a load is in
                    // flight) — not a settled failure.
                    _ => true,
                },
            }
        });
        let target = if steps_runnable {
            VersionStatus::Ready
        } else {
            VersionStatus::Degraded
        };
        return (target != mv.status).then_some(target);
    }

    let total = mv.workers.len();
    let healthy = match outlier {
        Some(o) => mv
            .workers
            .iter()
            .filter(|w| o.is_usable_observed(w.worker_id.as_u32() as usize))
            .count(),
        None => total,
    };
    let target = if total == 0 {
        // A LitAPI version with no workers at all cannot serve. (An ensemble
        // has no workers by design and was handled above.)
        VersionStatus::Degraded
    } else if healthy == total {
        VersionStatus::Ready
    } else if healthy == 0 {
        // Nothing usable left in rotation. The outlier breaker cannot recover
        // this on its own, so the version genuinely stops serving.
        VersionStatus::Degraded
    } else {
        // Some workers ejected, the rest still taking traffic — the ORDINARY
        // outcome of the outlier breaker, so it must stay servable. Reporting
        // this as Degraded is what previously made one tripped worker 503 an
        // entire model while every readiness surface called it healthy.
        VersionStatus::Impaired
    };
    (target != mv.status).then_some(target)
}

impl WorkerManager {
    /// Get outlier detection state for a model version (used for streaming worker selection).
    pub async fn outlier_state(
        &self,
        model_name: &str,
        version: &str,
    ) -> Option<Arc<OutlierState>> {
        let key = model_version_key(model_name, version);
        let guard = self.outlier_states.read().await;
        guard.get(&key).cloned()
    }

    /// Mark a version Failed during load (startup crash / timeout). Failed is
    /// load-phase only; runtime impairment is Degraded via the coordinator.
    /// Also counts the load failure — spawn/handshake failures otherwise
    /// never reach MODEL_LOAD_TOTAL (only the warmup path recorded it), so
    /// the load failure rate was silently underestimated.
    pub(super) fn mark_load_failed(&self, model_name: &str, version: &str) {
        if let Err(e) = self
            .registry
            .set_status(model_name, version, VersionStatus::Failed)
        {
            warn!(model = %model_name, version = %version, "failed to mark version failed: {}", e);
        }
        crate::metrics::prometheus::record_model_load(model_name, version, false);
        self.queue_grpc_health_sync();
    }

    /// Re-derive and apply this version's serving state right now from the
    /// current worker facts (ejection + death), instead of waiting for a
    /// coordinator tick. The coordinator may be disabled entirely
    /// (`health_check_interval == 0`), and an event-driven caller must not
    /// leave a stale state standing in the meantime.
    ///
    /// Uses the same derivation as the coordinator (`reconcile_version_status`),
    /// so a partially-impaired version lands on `Impaired` — still serving —
    /// and only a version with no usable worker left lands on `Degraded`.
    pub(super) async fn reconcile_status_now(&self, model_name: &str, version: &str) {
        let outlier = self.outlier_state(model_name, version).await;
        match reconcile_version_status(&self.registry, model_name, version, outlier.as_deref()) {
            // `mark_ready` rather than `set_status` so a genuine recovery keeps
            // the original load timestamp and clears any stale failure reason.
            Some(VersionStatus::Ready) => {
                if let Err(e) = self.registry.mark_ready(model_name, version) {
                    warn!(
                        model = %model_name, version = %version,
                        "failed to mark version ready: {}", e
                    );
                }
                self.queue_grpc_health_sync();
            }
            Some(other) => self.set_version_status(model_name, version, other),
            None => {}
        }
    }

    /// Apply an explicit serving state for a version and refresh gRPC health.
    ///
    /// Sync so the worker-respawn error paths (which cannot await, being
    /// `inspect_err` closures) can apply the state derived from the worker
    /// facts at failure time. Callers are responsible for having derived
    /// `status` from the worker facts — do not hand-code a state here.
    pub(super) fn set_version_status(
        &self,
        model_name: &str,
        version: &str,
        status: VersionStatus,
    ) {
        if let Err(e) = self.registry.set_status(model_name, version, status) {
            warn!(
                model = %model_name, version = %version, status = ?status,
                "failed to set version status: {}", e
            );
        }
        self.queue_grpc_health_sync();
    }

    /// Start the status coordinator for a model version: every `interval`,
    /// reconcile Ready/Degraded from the outlier-ejection state. Called at
    /// load when `health_check_interval > 0`; an interval of 0 means no
    /// periodic coordination — status is then purely event-driven.
    pub(super) async fn start_status_coordinator(
        &self,
        model_name: &str,
        version: &str,
        interval: Duration,
    ) {
        let key = model_version_key(model_name, version);
        let task_key = key.clone();
        let registry = self.registry.clone();
        let outlier_states = self.outlier_states.clone();
        let grpc_health = self.grpc_health.clone();
        let shutdown = self.shutdown_token.clone();
        let model = model_name.to_string();
        let ver = version.to_string();
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    // Defense in depth: shutdown also aborts this task, but a
                    // token check guarantees no tick starts after teardown
                    // even if the abort races the interval wakeup.
                    _ = shutdown.cancelled() => break,
                    _ = ticker.tick() => {}
                };
                let outlier = {
                    let guard = outlier_states.read().await;
                    guard.get(&task_key).cloned()
                };
                if let Some(new_status) =
                    reconcile_version_status(&registry, &model, &ver, outlier.as_deref())
                {
                    info!(
                        model = %model, version = %ver, status = ?new_status,
                        "status coordinator: version status changed"
                    );
                    if let Err(e) = registry.set_status(&model, &ver, new_status) {
                        // Version unloaded mid-tick; the task is aborted on
                        // unload, so losing this race is expected and benign.
                        tracing::debug!(
                            model = %model, version = %ver,
                            "status coordinator: set_status failed: {}", e
                        );
                    }
                }
                // Keep gRPC Health fresh even when no transition happened —
                // the overall "" service depends on every version.
                sync_grpc_health(&registry, &grpc_health).await;
            }
        });
        self.replace_status_coordinator(key, handle).await;
    }

    /// Install a coordinator handle, aborting and returning any handle it
    /// replaces. A plain `insert` would overwrite (and detach) a live task,
    /// leaking it past the unload that should have stopped it.
    async fn replace_status_coordinator(
        &self,
        key: String,
        handle: tokio::task::JoinHandle<()>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let mut coordinators = self.status_coordinators.write().await;
        let previous = coordinators.insert(key, handle);
        if let Some(previous) = &previous {
            previous.abort();
        }
        previous
    }

    /// Stop the status coordinator for a model version (on unload).
    pub(super) async fn stop_status_coordinator(&self, model_name: &str, version: &str) {
        let key = model_version_key(model_name, version);
        if let Some(handle) = self.status_coordinators.write().await.remove(&key) {
            handle.abort();
        }
    }

    /// Select the readiness rollup policy (`health.readiness_policy`) used by
    /// the aggregate gRPC health service. Builder-style so the composition
    /// root can chain it onto construction; the value is process-wide because
    /// the server config is immutable after startup.
    pub fn with_readiness_policy(self, policy: ReadinessPolicy) -> Self {
        set_readiness_policy(policy);
        self
    }

    /// Install the gRPC Health reporter (called once by start_grpc_server).
    pub async fn set_grpc_health_reporter(&self, reporter: Arc<dyn HealthReporter>) {
        *self.grpc_health.write().await = Some(GrpcHealthState {
            reporter,
            known_models: std::collections::HashSet::new(),
            draining: false,
        });
    }

    /// Mark the server as draining — subsequent gRPC Health syncs
    /// report the overall "" service as NOT_SERVING (the gRPC LB drains), and an
    /// immediate sync pushes it right away rather than waiting for the next
    /// coordinator tick. No-op before the reporter is installed.
    ///
    /// Also cancels in-flight loads: this is the earliest shutdown signal
    /// (sent before the HTTP/gRPC drain window), so a worker stuck in setup()
    /// starts unwinding immediately instead of holding the load until
    /// startup_timeout.
    pub async fn mark_draining(&self) {
        self.shutdown_token.cancel();
        if let Some(state) = self.grpc_health.write().await.as_mut() {
            state.draining = true;
        }
        self.sync_grpc_health().await;
    }

    /// Push the current registry health to the gRPC Health service. No-op
    /// until the reporter is installed.
    pub async fn sync_grpc_health(&self) {
        sync_grpc_health(&self.registry, &self.grpc_health).await;
    }

    /// Fire-and-forget variant for sync contexts (error paths that can't
    /// await, e.g. `inspect_err` closures).
    fn queue_grpc_health_sync(&self) {
        let registry = self.registry.clone();
        let handle = self.grpc_health.clone();
        crate::task_scope::spawn_observed("grpc-health-sync", async move {
            sync_grpc_health(&registry, &handle).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};

    // ===== status coordinator (reconcile_version_status) =====

    /// Registry with one version in Ready and `workers` ready workers.
    fn ready_registry(workers: u32) -> ModelRegistry {
        let reg = ModelRegistry::new();
        reg.register(
            "m",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::LitAPI,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.set_workers(
            "m",
            "1",
            (0..workers)
                .map(|i| WorkerInfo {
                    worker_id: i.into(),
                    device: "cpu:0".to_string(),
                    endpoint: format!("ipc:///tmp/reconcile-test-{}.sock", i),
                    pid: None,
                    status: WorkerStatus::Ready,
                    capacity: None,
                })
                .collect(),
        )
        .unwrap();
        reg.mark_ready("m", "1").unwrap();
        reg
    }

    #[test]
    fn reconcile_ready_all_healthy_no_change() {
        let reg = ready_registry(2);
        let outlier = OutlierState::new(2);
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            None
        );
    }

    #[test]
    fn reconcile_ready_with_one_ejected_worker_becomes_impaired() {
        // A partially-impaired version is the ORDINARY outcome of the outlier
        // breaker (default threshold: 3 consecutive errors), so it must stay
        // servable — `Impaired`, not `Degraded`. `Degraded` now means "no
        // worker left"; emitting it here would take the whole model out of
        // service because a single slot tripped, while every readiness surface
        // still reported it healthy.
        let reg = ready_registry(2);
        let outlier = OutlierState::new(2);
        for _ in 0..3 {
            outlier.record_error(0);
        }
        assert!(outlier.is_ejected(0));
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            Some(VersionStatus::Impaired)
        );
    }

    #[test]
    fn reconcile_ready_with_every_worker_ejected_degrades() {
        // Nothing usable left: the circuit cannot recover this on its own, so
        // the version genuinely stops serving.
        let reg = ready_registry(2);
        let outlier = OutlierState::new(2);
        // `force_eject` because the default max-ejection-percent cap (50% of
        // 2 slots = 1) would refuse the second outlier-driven ejection.
        assert!(outlier.force_eject(0));
        assert!(outlier.force_eject(1));
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            Some(VersionStatus::Degraded)
        );
    }

    #[test]
    fn reconcile_ready_with_a_dead_worker_counts_it_unusable() {
        // The crash monitor marks a slot dead WITHOUT ejecting it (`mark_dead`
        // deliberately leaves the circuit alone so the health checker keeps
        // observing the slot), so counting ejections alone would report a
        // version as fully healthy while every request to it fails on the dead
        // worker. This is the readiness half of that defect.
        let reg = ready_registry(1);
        let outlier = OutlierState::new(1);
        outlier.mark_dead(0);
        assert!(!outlier.is_ejected(0), "test setup: death does not eject");
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            Some(VersionStatus::Degraded)
        );
    }

    #[test]
    fn reconcile_ready_with_recycling_worker_stays_ready() {
        // Rolling recycle claims the slot WITHOUT ejecting it: the
        // version must not flap to Degraded for a planned, healthy-sibling
        // worker swap.
        let reg = ready_registry(2);
        let outlier = OutlierState::new(2);
        assert!(outlier.claim_recycle(0));
        assert!(!outlier.is_ejected(0), "test setup: recycle never ejects");
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            None
        );
    }

    #[test]
    fn reconcile_degraded_recovers_to_ready() {
        let reg = ready_registry(2);
        reg.set_status("m", "1", VersionStatus::Degraded).unwrap();
        let outlier = OutlierState::new(2);
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            Some(VersionStatus::Ready)
        );
    }

    #[test]
    fn reconcile_failed_is_not_rewritten_at_runtime() {
        let reg = ready_registry(2);
        reg.set_status("m", "1", VersionStatus::Failed).unwrap();
        let outlier = OutlierState::new(2);
        for _ in 0..3 {
            outlier.record_error(0);
        }
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            None
        );
    }

    #[test]
    fn reconcile_loading_is_event_driven_not_reconciled() {
        let reg = ready_registry(2);
        reg.set_status("m", "1", VersionStatus::Loading).unwrap();
        let outlier = OutlierState::new(2);
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            None
        );
    }

    #[test]
    fn reconcile_without_outlier_state_counts_all_healthy() {
        let reg = ready_registry(2);
        assert_eq!(reconcile_version_status(&reg, "m", "1", None), None);
    }

    #[test]
    fn reconcile_ready_with_zero_workers_degrades() {
        let reg = ready_registry(0);
        let outlier = OutlierState::new(0);
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            Some(VersionStatus::Degraded)
        );
    }

    #[test]
    fn reconcile_unloaded_version_no_change() {
        let reg = ModelRegistry::new();
        let outlier = OutlierState::new(1);
        assert_eq!(
            reconcile_version_status(&reg, "m", "1", Some(&outlier)),
            None
        );
    }

    /// An ensemble owns no workers, so its readiness has to come from its
    /// DEPENDENCIES. The executor gates every step on the sub-model being
    /// strictly ready, so an ensemble that advertises `Ready` while a sub-model
    /// is down reports one thing to `/readyz` (and gRPC Health) and does another
    /// to every client — all requests 503.
    #[test]
    fn reconcile_ensemble_follows_its_sub_models() {
        let reg = ModelRegistry::new();
        reg.register(
            "ens",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::Ensemble,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.mark_ready("ens", "1").unwrap();
        reg.register(
            "sub",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::LitAPI,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.mark_ready("sub", "1").unwrap();
        reg.activate_version("sub", "1").unwrap();

        // Deps UNKNOWN (plan not parsed yet) → no change, so the load-time
        // Ready stands and the executor's per-step gate remains the protection.
        assert_eq!(reconcile_version_status(&reg, "ens", "1", None), None);

        // `None` version = resolved at execution time, i.e. the sub-model's
        // active version — how the executor resolves it too.
        reg.set_ensemble_deps("ens", "1", vec![("sub".to_string(), None)]);
        assert_eq!(
            reconcile_version_status(&reg, "ens", "1", None),
            None,
            "a dependency that is serving must leave the ensemble Ready"
        );

        // A dependency that is not loaded at all must NOT degrade the ensemble:
        // the executor auto-loads sub-models on demand, so gating the request
        // here would block the very request that triggers the load. Same for a
        // load in flight.
        reg.set_ensemble_deps("ens", "1", vec![("never_loaded".to_string(), None)]);
        assert_eq!(
            reconcile_version_status(&reg, "ens", "1", None),
            None,
            "an unloaded sub-model is auto-loadable, not a serving failure"
        );
        reg.set_status("sub", "1", VersionStatus::WarmingUp)
            .unwrap();
        reg.set_ensemble_deps("ens", "1", vec![("sub".to_string(), None)]);
        assert_eq!(
            reconcile_version_status(&reg, "ens", "1", None),
            None,
            "a sub-model that is still loading must not degrade the ensemble"
        );
        reg.mark_ready("sub", "1").unwrap();

        // The sub-model loses its last worker → the ensemble is not serving
        // either, and must say so. Apply the transition the coordinator would,
        // so the recovery below is a real round-trip rather than a no-op against
        // an unchanged status.
        reg.set_status("sub", "1", VersionStatus::Degraded).unwrap();
        let down = reconcile_version_status(&reg, "ens", "1", None);
        assert_eq!(
            down,
            Some(VersionStatus::Degraded),
            "an ensemble whose dependency cannot serve must not advertise itself as ready"
        );
        reg.set_status("ens", "1", down.unwrap()).unwrap();

        // ... and it recovers when the dependency does.
        reg.mark_ready("sub", "1").unwrap();
        assert_eq!(
            reconcile_version_status(&reg, "ens", "1", None),
            Some(VersionStatus::Ready)
        );
    }

    /// A dependency mid-`Unloading` cannot serve, and no in-flight load is
    /// going to change that — the reload has to finish first. Advertising
    /// `Ready` for that window admits requests the executor 503s on every
    /// step touching that dep. (Distinct from Pending/Loading/WarmingUp,
    /// which are "working its way up" and must NOT gate out the request that
    /// triggers the load.)
    #[test]
    fn reconcile_ensemble_dep_unloading_is_not_runnable() {
        let reg = ModelRegistry::new();
        reg.register(
            "ens",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::Ensemble,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.mark_ready("ens", "1").unwrap();
        reg.register(
            "sub",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::LitAPI,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.mark_ready("sub", "1").unwrap();
        reg.activate_version("sub", "1").unwrap();
        reg.set_ensemble_deps("ens", "1", vec![("sub".to_string(), None)]);

        reg.set_status("sub", "1", VersionStatus::Unloading)
            .unwrap();
        assert_eq!(
            reconcile_version_status(&reg, "ens", "1", None),
            Some(VersionStatus::Degraded),
            "a dependency being unloaded cannot serve — the ensemble must not advertise Ready"
        );
    }

    // ===== readiness policy (aggregate gRPC service) =====
    //
    // The per-version readiness gauge must be written even when gRPC health is
    // disabled. It used to be set only INSIDE the reporter scope, which returns
    // early when no reporter is installed (`grpc.enabled: false` / `--no-grpc`)
    // — so `liteserver_model_ready` was never emitted at all, and an
    // orchestrator or alert scraping it saw nothing while `/readyz` and
    // inference behaved perfectly normally.

    /// Health reporter that records every pushed status in shared storage, so
    /// a test can inspect it after the reporter was type-erased.
    struct RecordingReporter {
        statuses: Arc<std::sync::Mutex<std::collections::HashMap<String, ServingState>>>,
    }

    #[async_trait::async_trait]
    impl HealthReporter for RecordingReporter {
        async fn set_service_status(&self, service: &str, status: ServingState) {
            self.statuses
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(service.to_string(), status);
        }

        async fn clear_service_status(&self, service: &str) {
            self.statuses
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(service);
        }
    }

    type RecordedStatuses = Arc<std::sync::Mutex<std::collections::HashMap<String, ServingState>>>;

    fn recording_handle() -> (GrpcHealthHandle, RecordedStatuses) {
        let statuses: RecordedStatuses =
            Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let reporter: Arc<dyn HealthReporter> = Arc::new(RecordingReporter {
            statuses: statuses.clone(),
        });
        let handle = Arc::new(RwLock::new(Some(GrpcHealthState {
            reporter,
            known_models: std::collections::HashSet::new(),
            draining: false,
        })));
        (handle, statuses)
    }

    fn status_of(statuses: &RecordedStatuses, service: &str) -> Option<ServingState> {
        statuses
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(service)
            .copied()
    }

    /// `any` (the default) keeps a serving sibling enough for the aggregate.
    #[tokio::test]
    async fn aggregate_any_policy_serves_with_one_healthy_version() {
        let reg = ready_registry(1);
        reg.register(
            "bad",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::LitAPI,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.mark_failed("bad", "1", "boom").unwrap();

        let (handle, statuses) = recording_handle();
        sync_grpc_health_with_policy(&reg, &handle, ReadinessPolicy::Any).await;

        assert_eq!(status_of(&statuses, ""), Some(ServingState::Serving));
        // Per-version/model services keep their own semantics.
        assert_eq!(
            status_of(&statuses, "bad"),
            Some(ServingState::NotServing),
            "a failed model stays not-serving even when the aggregate is ready"
        );
    }

    /// `all` requires every loaded version to be serving.
    #[tokio::test]
    async fn aggregate_all_policy_requires_every_version() {
        let reg = ready_registry(1);
        reg.register(
            "bad",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::LitAPI,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.mark_failed("bad", "1", "boom").unwrap();

        let (handle, statuses) = recording_handle();
        sync_grpc_health_with_policy(&reg, &handle, ReadinessPolicy::All).await;

        assert_eq!(
            status_of(&statuses, ""),
            Some(ServingState::NotServing),
            "one non-serving version must take the aggregate down under `all`"
        );
        // Per-version services keep their own semantics regardless of policy.
        assert_eq!(status_of(&statuses, "m/1"), Some(ServingState::Serving));
    }

    /// A fully serving registry is ready under `all`; an empty registry is
    /// not (no models is not the same as all-models-serving).
    #[tokio::test]
    async fn aggregate_all_policy_ready_when_all_serve_and_not_when_empty() {
        let reg = ready_registry(1);
        let (handle, statuses) = recording_handle();
        sync_grpc_health_with_policy(&reg, &handle, ReadinessPolicy::All).await;
        assert_eq!(status_of(&statuses, ""), Some(ServingState::Serving));

        let empty = ModelRegistry::new();
        let (handle, statuses) = recording_handle();
        sync_grpc_health_with_policy(&empty, &handle, ReadinessPolicy::All).await;
        assert_eq!(status_of(&statuses, ""), Some(ServingState::NotServing));
    }

    /// Draining forces the aggregate down regardless of policy.
    #[tokio::test]
    async fn aggregate_draining_forces_not_serving_under_all_policy() {
        let reg = ready_registry(1);
        let (handle, statuses) = recording_handle();
        handle
            .write()
            .await
            .as_mut()
            .expect("reporter installed")
            .draining = true;
        sync_grpc_health_with_policy(&reg, &handle, ReadinessPolicy::All).await;
        assert_eq!(status_of(&statuses, ""), Some(ServingState::NotServing));
    }

    #[tokio::test]
    async fn model_ready_gauge_is_written_without_a_grpc_reporter() {
        const MODEL: &str = "gauge-without-grpc";
        crate::metrics::prometheus::remove_model_ready(MODEL, "1");
        assert_eq!(
            crate::metrics::prometheus::MODEL_READY
                .with_label_values(&[MODEL, "1"])
                .get(),
            0.0,
            "precondition: the gauge starts clear, so a stale value cannot pass this test"
        );

        let reg = ModelRegistry::new();
        reg.register(
            MODEL,
            "1",
            crate::config::ModelConfig::default(),
            ModelType::LitAPI,
            std::env::temp_dir(),
        )
        .unwrap();
        reg.mark_ready(MODEL, "1").unwrap();

        // No reporter installed — the early return this test exists for.
        let handle: GrpcHealthHandle = Arc::new(tokio::sync::RwLock::new(None));
        sync_grpc_health(&reg, &handle).await;

        assert_eq!(
            crate::metrics::prometheus::MODEL_READY
                .with_label_values(&[MODEL, "1"])
                .get(),
            1.0,
            "the serving-state gauge must be written whether or not gRPC health is running"
        );
        crate::metrics::prometheus::remove_model_ready(MODEL, "1");
    }

    /// A repeated start (a load racing a stale coordinator, or a reload)
    /// must abort the old task instead of overwriting the map entry and
    /// leaking the task forever.
    #[tokio::test]
    async fn start_status_coordinator_aborts_previous_task() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                "coord_replace",
                "1",
                crate::config::ModelConfig::default(),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.mark_ready("coord_replace", "1").unwrap();
        let wm = Arc::new(WorkerManager::new(
            registry,
            std::path::PathBuf::new(),
            Arc::new(crate::inference_queue::InferenceQueue::new()),
            "warn".to_string(),
            Arc::new(crate::callback::CallbackRunner::new()),
        ));

        let dropped = Arc::new(AtomicBool::new(false));
        // The flag is constructed inside the task body, so wait until the
        // task actually started before replacing it. Aborting a task that was
        // never polled would drop only its captured variables, never the flag.
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let old = tokio::spawn({
            let dropped = dropped.clone();
            async move {
                let _flag = DropFlag(dropped);
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
            }
        });
        started_rx
            .await
            .expect("the old coordinator task must start");
        wm.status_coordinators
            .write()
            .await
            .insert(model_version_key("coord_replace", "1"), old);

        wm.start_status_coordinator("coord_replace", "1", Duration::from_secs(3600))
            .await;

        // Abort is observed asynchronously, but the future (and its flag
        // guard) is dropped as soon as the task is cancelled.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !dropped.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "start_status_coordinator must abort the previously registered task"
        );
        wm.stop_status_coordinator("coord_replace", "1").await;
    }
}
