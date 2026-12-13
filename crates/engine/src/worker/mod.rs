pub mod protocol;

mod handshake;
mod health;
mod hooks;
pub mod interpreter;
mod launch;
use launch::{ProcessLauncher, WorkerLauncher};
mod endpoint;
mod lifecycle;
pub mod log_buffer;
mod process;
#[cfg(test)]
mod process_crash_tests;
mod restart;
mod routing;
mod stderr;
pub mod stream_port;
mod win_job;

pub use hooks::execute_hook;
pub(crate) use routing::select_warmup_route_method;
pub use routing::{pick_streaming_worker, PickError};
pub use routing::{pick_worker_random, pick_worker_skip_ejected};

use crate::callback::CallbackRunner;
use crate::inference_queue::{
    model_version_key, parse_model_version_key, InferenceQueue, OutlierState, RespawnSignal,
};
use crate::registry::ModelRegistry;
use crate::transport::zmq::WorkerZmqClient;
use crate::worker::protocol::RouteDecl;
use dashmap::DashMap;
use health::GrpcHealthHandle;
pub use health::{HealthReporter, ServingState};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, RwLock};
use tracing::info;

/// Tracks fire-and-forget lifecycle hook tasks (execute_hook) so
/// WorkerManager::shutdown can abort them instead of leaving them dangling
/// past server teardown. std Mutex: execute_hook is sync.
pub type HookTasks = Arc<std::sync::Mutex<tokio::task::JoinSet<()>>>;

/// Fresh 256-bit loopback credential for one worker process. Two independent
/// UUIDv4 values concatenated: a single UUIDv4 is 122 random bits, which this
/// doubles without pulling in a second RNG dependency.
pub(crate) fn new_worker_token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

pub struct WorkerManager {
    registry: Arc<ModelRegistry>,
    repo_path: PathBuf,
    // Track spawned child processes
    workers: Arc<RwLock<HashMap<String, Vec<WorkerProcess>>>>,
    inference_queue: Arc<InferenceQueue>,
    // ZMQ clients for active workers
    zmq_clients: Arc<RwLock<HashMap<String, Vec<Arc<WorkerZmqClient>>>>>,
    // Outlier detection state per model version (shared with batch_collector)
    outlier_states: Arc<RwLock<HashMap<String, Arc<OutlierState>>>>,
    // Custom @route declarations per model version. Keyed by
    // model_version_key; upserted at worker handshake, cleared on unload.
    route_table: Arc<RwLock<HashMap<String, Vec<RouteDecl>>>>,

    // Respawn channel for health-check-kill / rolling-recycle worker restarts.
    // Unbounded: a mass crash (OOM, node eviction) can enqueue one signal per
    // worker slot before the serial listener drains any, and a dropped signal
    // leaves that slot dead forever when health-kill escalation is disabled.
    // The live signal count is bounded by the number of worker slots, so the
    // queue cannot grow without bound.
    respawn_tx: mpsc::UnboundedSender<RespawnSignal>,
    respawn_rx: tokio::sync::Mutex<Option<mpsc::UnboundedReceiver<RespawnSignal>>>,
    // Bounded respawn-retry bookkeeping: (model, version, worker_id) → number
    // of retries scheduled since the last successful replacement start.
    // Lives here rather than on RespawnSignal so the signal's public shape
    // stays stable; cleared on success and on version teardown.
    respawn_retries: std::sync::Mutex<HashMap<(String, String, u32), u32>>,
    // Per-slot crash-restart backoff streak. Deliberately not cleared on a
    // successful respawn — only a crash-free `crash_restart_reset_secs`
    // window resets it, so a flapping worker keeps backing off.
    crash_restart_state:
        std::sync::Mutex<HashMap<(String, String, u32), restart::CrashRestartState>>,
    // Process-wide sliding one-minute crash-restart budget. Bounds a
    // fleet-wide crash loop (fork bomb) independently of per-slot backoff.
    crash_restart_window: std::sync::Mutex<std::collections::VecDeque<std::time::Instant>>,
    // Weak self, installed when the respawn listener starts: lets the
    // initial-load monitor site (which only has `&self`) build the
    // event-driven status refresh closure.
    self_weak: std::sync::OnceLock<std::sync::Weak<WorkerManager>>,
    // Serializes load/unload/reload for one (model, version) so a warmup or
    // registration phase cannot interleave with a concurrent teardown of the
    // same generation. Keyed separately from the upload/admin op locks: those
    // may be held across a call into this manager (delete_version holds the
    // version op lock while unloading), so reusing them here would deadlock.
    // Entries are Weak so a released (model, version) does not pin its mutex
    // forever; the map is swept once it crosses a size threshold, and an
    // entry still held by an in-flight lifecycle call is never swept.
    lifecycle_locks: std::sync::Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    // Serializes load/reload for one model. Those paths hold a version
    // lifecycle lock while evicting another version of the same model (LRU
    // `max_loaded_versions`), so two concurrent loads of different versions
    // could otherwise wait on each other's version locks. Acquired before the
    // per-version lock; unload only takes the version lock, so there is no
    // reverse edge.
    model_lifecycle_locks: std::sync::Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    // Log level passed to Python workers
    log_level: String,
    // Interpreter used to spawn Python workers. Resolved once at construction
    // and overridable so tests never mutate the process-global
    // `LITESERVER_PYTHON` while other tests are spawning workers.
    python_interpreter: std::ffi::OsString,
    // Process launcher port (tests substitute a recording implementation).
    launcher: Arc<dyn WorkerLauncher>,
    // Callback runner for lifecycle events
    callback_runner: Arc<CallbackRunner>,
    // Status coordinator tasks per model version. Reconciles
    // Ready/Impaired/Degraded from the outlier-ejection + worker-death state at the version's
    // health_check_interval cadence; no task when the interval is 0
    // (status then stays purely event-driven).
    status_coordinators: Arc<RwLock<HashMap<String, tokio::task::JoinHandle<()>>>>,
    // gRPC Health reporter, installed by start_grpc_server.
    // None until the gRPC server is up; pushes are no-ops before that.
    grpc_health: GrpcHealthHandle,
    // Loopback HTTP base URL of this server (e.g. http://127.0.0.1:8000),
    // passed to workers as --server-http so @route handlers can query the
    // hosting server via ctx.server. None for unix-socket HTTP. Behind a
    // lock because the composition root rewrites it once the real listener
    // is bound: a configured port 0 only resolves to the OS-assigned port
    // at bind time, which happens after construction but before any spawn.
    server_http: std::sync::RwLock<Option<String>>,
    // Grace period for draining in-flight requests on unload.
    // Defaults to the server.timeout default; overridden via
    // `set_unload_grace` at startup.
    unload_grace: Duration,
    // Server-level tunables from server.yaml `tunables:` (worker stderr
    // diagnostics bounds, FILE_CHANGED hook timeout).
    server_tunables: crate::config::ServerTunables,
    // Whether worker-declared custom metrics are registered. From
    // `features.custom_metrics` (config.rs); false = registration skipped
    // (recording then no-ops on unregistered ids — prometheus.rs).
    custom_metrics: bool,
    // Fire-and-forget lifecycle hook tasks, aborted on shutdown.
    hook_tasks: HookTasks,
    // Server-level `model_defaults` overrides, applied to configs re-read
    // from disk by reload_model (the validate-then-swap disk path).
    model_defaults: crate::config::ModelTunables,
    /// Set true at shutdown start so worker monitors know to suppress
    /// ERROR-level "exited unexpectedly" for workers killed during drain.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Cancelled at shutdown start (mark_draining / shutdown): in-flight
    /// `load_model` calls select on this around the ready handshake and
    /// warmup so a slow worker setup cannot hold the process until
    /// startup_timeout, and workers already spawned mid-loop are unwound
    /// through the load's error path instead of being orphaned (they are
    /// registered incrementally, so teardown can reach them).
    shutdown_token: tokio_util::sync::CancellationToken,
    // Ensemble plan cache, invalidated from the lifecycle single
    // collection point (unload_version / reload_model).
    ensemble_plans: Option<Arc<crate::ensemble::EnsemblePlanCache>>,
    // Global streaming-DAG semaphore (server.max_concurrent_streaming_dags).
    // None = unlimited (0) or bare unit-test WorkerManager.
    streaming_capacity: Option<Arc<crate::ensemble::StreamingCapacityState>>,
    // Per-stream chunk channel depth for newly constructed worker
    // stream channels (server.stream_channel_size).
    stream_channel_size: usize,
    // Content-hash ledger of recent config-PATCH writes (path →
    // (etag, when)). The PATCH's atomic rename echoes back through the
    // file watcher; the watcher consumes a matching entry to recognize
    // the event as control-plane-originated and leave the PATCH mode's
    // reload decision alone (write_only = no reload, apply_reload =
    // already reloaded, rollback = restored). TTL-pruned on insert.
    config_write_ledger: DashMap<PathBuf, (String, std::time::Instant)>,
}

struct WorkerProcess {
    worker_id: u32,
    // Unix cleanup reads the ipc path; Windows respawn resolves the concrete
    // TCP endpoint from the bound client instead.
    #[cfg_attr(windows, allow(dead_code))]
    endpoint: String,
    /// Per-worker loopback credential handed to the process at spawn and
    /// accepted only on the allowlisted read/infer paths. Removing this record
    /// (unload, respawn, shutdown) revokes it.
    server_token: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    /// Resolves once the worker process has been reaped. unload/shutdown must
    /// await this so no orphaned worker survives to steal the re-bound socket.
    done_rx: Option<oneshot::Receiver<()>>,
    /// Max seconds to wait for the OS to reap this killed worker.
    kill_timeout: Duration,
}

impl WorkerManager {
    pub fn new(
        registry: Arc<ModelRegistry>,
        repo_path: PathBuf,
        inference_queue: Arc<InferenceQueue>,
        log_level: String,
        callback_runner: Arc<CallbackRunner>,
    ) -> Self {
        // Canonicalized at the boundary (see `config::resolve_repo_path`): this
        // path is the key of the control-plane write ledger, which the
        // watcher — which canonicalizes its own copy — has to match. Taking the
        // configured path verbatim made the two spellings differ and the
        // suppression never fired.
        let repo_path = crate::config::resolve_repo_path(repo_path);
        let (respawn_tx, respawn_rx) = mpsc::unbounded_channel::<RespawnSignal>();
        Self {
            registry,
            repo_path,
            workers: Arc::new(RwLock::new(HashMap::new())),
            inference_queue,
            zmq_clients: Arc::new(RwLock::new(HashMap::new())),
            outlier_states: Arc::new(RwLock::new(HashMap::new())),
            route_table: Arc::new(RwLock::new(HashMap::new())),
            respawn_tx,
            respawn_rx: tokio::sync::Mutex::new(Some(respawn_rx)),
            respawn_retries: std::sync::Mutex::new(HashMap::new()),
            crash_restart_state: std::sync::Mutex::new(HashMap::new()),
            crash_restart_window: std::sync::Mutex::new(std::collections::VecDeque::new()),
            self_weak: std::sync::OnceLock::new(),
            lifecycle_locks: std::sync::Mutex::new(HashMap::new()),
            model_lifecycle_locks: std::sync::Mutex::new(HashMap::new()),
            log_level,
            python_interpreter: crate::worker::interpreter::resolve_python_interpreter().into(),
            launcher: Arc::new(ProcessLauncher),
            callback_runner,
            status_coordinators: Arc::new(RwLock::new(HashMap::new())),
            grpc_health: Arc::new(RwLock::new(None)),
            server_http: std::sync::RwLock::new(None),
            unload_grace: Duration::from_secs(30),
            server_tunables: crate::config::ServerTunables::default(),
            custom_metrics: false,
            hook_tasks: Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_token: tokio_util::sync::CancellationToken::new(),
            model_defaults: crate::config::ModelTunables::default(),
            // Ensemble plan cache. None when the caller did not
            // install one (unit-test WorkerManager::new) — execute_ensemble
            // then loads plans uncached (behaviour parity).
            ensemble_plans: None,
            // Installed on the production path (server/mod.rs)
            // from server.max_concurrent_streaming_dags; 0/None = unlimited.
            streaming_capacity: None,
            // Default matches ServerConfig; the production path
            // overrides via with_stream_channel_size.
            stream_channel_size: 64,
            config_write_ledger: DashMap::new(),
        }
    }

    /// Release a rolling-recycle claim after its replacement failed to start.
    ///
    /// A failure before the old process is reaped leaves a live peer, so
    /// returning the slot to routing is safe. A failure after it was removed
    /// leaves no peer at all: mark the slot dead so `all_dead` fails waiters
    /// fast instead of letting them poll until the replacement window ends.
    /// A later respawn retry's `reset` revives the slot.
    pub(crate) async fn release_failed_recycle(
        &self,
        model_name: &str,
        version: &str,
        worker_id: u32,
    ) {
        let key = crate::inference_queue::model_version_key(model_name, version);
        let slot_has_process = self
            .workers
            .read()
            .await
            .get(&key)
            .is_some_and(|procs| procs.iter().any(|p| p.worker_id == worker_id));
        let outliers = self.outlier_states.read().await;
        if let Some(outlier) = outliers.get(&key) {
            outlier.release_recycle(worker_id as usize);
            if !slot_has_process {
                outlier.mark_dead(worker_id as usize);
            }
        }
    }

    /// Upper bound on how long a control-plane write entry stays in the
    /// ledger. Only the watcher's debounce window after the write needs the
    /// suppression; the TTL just keeps the map bounded.
    const CONFIG_WRITE_LEDGER_TTL: Duration = Duration::from_secs(120);

    /// Record a control-plane config write (config PATCH, or the file
    /// rollback after a failed apply_reload) so the file watcher can
    /// recognize its own echo of the atomic rename. `etag` is the content
    /// hash of the bytes that were written.
    pub fn note_config_write(&self, path: &std::path::Path, etag: String) {
        self.config_write_ledger
            .retain(|_, (_, at)| at.elapsed() < Self::CONFIG_WRITE_LEDGER_TTL);
        self.config_write_ledger
            .insert(path.to_path_buf(), (etag, std::time::Instant::now()));
    }

    /// True (consuming the entry) when `path`'s current content etag
    /// matches a recent control-plane write — i.e. the file event is the
    /// watcher's own echo of a config PATCH, not a human edit.
    pub fn take_config_write(&self, path: &std::path::Path, etag: &str) -> bool {
        self.config_write_ledger
            .remove_if(path, |_, (recorded, _)| recorded == etag)
            .is_some()
    }

    /// Install the ensemble plan cache. Invalidated from the
    /// lifecycle single collection point (unload_version / reload_model)
    /// — see `ensemble_plans` accessor.
    pub fn with_ensemble_plans(mut self, cache: Arc<crate::ensemble::EnsemblePlanCache>) -> Self {
        self.ensemble_plans = Some(cache);
        self
    }

    /// Accessor for the ensemble plan cache (None in tests that build a
    /// bare WorkerManager).
    pub fn ensemble_plans(&self) -> Option<Arc<crate::ensemble::EnsemblePlanCache>> {
        self.ensemble_plans.clone()
    }

    /// Install the global streaming-DAG semaphore.
    pub fn with_streaming_capacity(
        mut self,
        capacity: Arc<crate::ensemble::StreamingCapacityState>,
    ) -> Self {
        self.streaming_capacity = Some(capacity);
        self
    }

    /// Accessor for the streaming-DAG semaphore (None = unlimited).
    pub fn streaming_capacity(&self) -> Option<Arc<crate::ensemble::StreamingCapacityState>> {
        self.streaming_capacity.clone()
    }

    /// Override the Python interpreter used to spawn workers.
    ///
    /// Production leaves the default (resolved from `LITESERVER_PYTHON`/PATH at
    /// construction). Tests inject a shim here instead of mutating the
    /// process-global environment, so concurrent tests never observe each
    /// other's interpreter.
    pub fn with_python_interpreter(mut self, interpreter: impl Into<std::ffi::OsString>) -> Self {
        self.python_interpreter = interpreter.into();
        self
    }

    /// The interpreter used for Python worker launches.
    pub(crate) fn python_interpreter(&self) -> &std::ffi::OsStr {
        &self.python_interpreter
    }

    /// Set the loopback HTTP base URL workers receive as --server-http
    /// (ctx.server for @route handlers). Builder-style so existing
    /// WorkerManager::new call sites stay untouched.
    pub fn with_server_http(mut self, server_http: Option<String>) -> Self {
        self.server_http = std::sync::RwLock::new(server_http);
        self
    }

    /// Rewrite the loopback HTTP base URL once the real HTTP listener is
    /// bound. A configured port 0 resolves to the OS-assigned port only at
    /// bind time, so the composition root calls this before any worker
    /// spawn; spawn paths then read the resolved value.
    pub fn set_server_http(&self, server_http: Option<String>) {
        *self.server_http.write().unwrap_or_else(|e| e.into_inner()) = server_http;
    }

    /// Snapshot of the loopback HTTP base URL for one worker launch. The
    /// read guard is dropped with the clone, so no lock is held across the
    /// spawn/handshake awaits that follow.
    fn server_http(&self) -> Option<String> {
        self.server_http
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Set the unload drain grace period, from `server.timeout`.
    pub fn with_unload_grace(mut self, grace: Duration) -> Self {
        self.unload_grace = grace;
        self
    }

    /// Set server-level tunables (worker stderr diagnostics, FILE_CHANGED
    /// timeout). Builder-style, from `tunables:` in server.yaml.
    pub fn with_server_tunables(mut self, tunables: crate::config::ServerTunables) -> Self {
        self.server_tunables = tunables;
        self
    }

    /// Set whether worker-declared custom metrics are registered
    /// (`features.custom_metrics`).
    pub fn with_custom_metrics(mut self, enabled: bool) -> Self {
        self.custom_metrics = enabled;
        self
    }

    /// Per-stream chunk channel depth
    /// (`server.stream_channel_size`), applied to every worker stream channel
    /// created from now on. Values < 1 clamp to 1.
    pub fn with_stream_channel_size(mut self, size: usize) -> Self {
        self.stream_channel_size = size.max(1);
        self
    }

    /// Set server-level `model_defaults` overrides. reload_model re-reads
    /// config.yaml from disk and applies these before validating —
    /// the same application the initial load and reconcile perform, so a
    /// disk-triggered reload never drops CLI/global defaults.
    #[cfg(test)]
    pub(crate) fn with_launcher(mut self, launcher: Arc<dyn WorkerLauncher>) -> Self {
        self.launcher = launcher;
        self
    }

    pub fn with_model_defaults(mut self, model_defaults: crate::config::ModelTunables) -> Self {
        self.model_defaults = model_defaults;
        self
    }

    /// Accessor for the unified inference queue. Used by the gRPC service to
    /// route unary inference through the same queue as REST (#1), so gRPC
    /// inherits batching, least-loaded selection, outlier ejection, retry, and
    /// max_requests recycling.
    pub fn inference_queue(&self) -> &Arc<InferenceQueue> {
        &self.inference_queue
    }

    /// Get ZMQ clients for a model version (used for streaming).
    pub async fn get_zmq_clients(
        &self,
        model_name: &str,
        version: &str,
    ) -> Option<Vec<Arc<WorkerZmqClient>>> {
        let key = model_version_key(model_name, version);
        let guard = self.zmq_clients.read().await;
        guard.get(&key).cloned()
    }

    /// Test-only hook: populate the zmq client map without spawning workers
    /// (unit tests that drive streaming handlers against a mock worker).
    #[doc(hidden)]
    pub async fn insert_zmq_clients_for_test(
        &self,
        model_name: &str,
        version: &str,
        clients: Vec<Arc<WorkerZmqClient>>,
    ) {
        let key = model_version_key(model_name, version);
        self.zmq_clients.write().await.insert(key, clients);
    }

    /// Test-only hook: populate the outlier map without spawning workers
    /// (unit tests that drive crash-death routing gates).
    #[doc(hidden)]
    pub async fn insert_outlier_for_test(
        &self,
        model_name: &str,
        version: &str,
        outlier: Arc<crate::inference_queue::OutlierState>,
    ) {
        let key = model_version_key(model_name, version);
        self.outlier_states.write().await.insert(key, outlier);
    }

    /// Test-only hook: register one live worker record carrying `token`
    /// without spawning a process.
    #[doc(hidden)]
    pub async fn insert_worker_token_for_test(
        &self,
        model_name: &str,
        version: &str,
        token: impl Into<String>,
    ) {
        let key = model_version_key(model_name, version);
        self.workers
            .write()
            .await
            .entry(key)
            .or_default()
            .push(WorkerProcess {
                worker_id: 0,
                endpoint: String::new(),
                server_token: token.into(),
                shutdown_tx: None,
                done_rx: None,
                kill_timeout: Duration::ZERO,
            });
    }

    /// Test-only hook: drop every worker record for a model version, which is
    /// how unload/respawn revoke the worker tokens they carried.
    #[doc(hidden)]
    pub async fn remove_worker_records_for_test(&self, model_name: &str, version: &str) {
        let key = model_version_key(model_name, version);
        self.workers.write().await.remove(&key);
    }

    /// True when `token` matches the credential of any live worker AND the
    /// request is on the worker allowlist. Called only after the transport has
    /// confirmed the peer is loopback.
    ///
    /// Every live record is compared with a constant-time equality and the
    /// results are OR-ed without short-circuiting, so neither an early match
    /// nor an early miss is observable in timing. A removed record (unload,
    /// respawn, shutdown) is no longer compared, which is the revocation path.
    pub async fn validate_worker_token(&self, token: &str, method: &str, path: &str) -> bool {
        if token.is_empty() || !crate::access_control::worker_token_allows(method, path) {
            return false;
        }
        let workers = self.workers.read().await;
        let mut matched = false;
        for processes in workers.values() {
            for process in processes {
                matched |=
                    crate::access_control::ct_eq(process.server_token.as_bytes(), token.as_bytes());
            }
        }
        matched
    }

    pub async fn shutdown(&self) {
        // Signal all worker monitors that we're in draining mode so they
        // suppress spurious "exited unexpectedly" errors during teardown.
        self.draining
            .store(true, std::sync::atomic::Ordering::Relaxed);
        // Cancel in-flight loads FIRST: a worker stuck in setup() would
        // otherwise hold its load_model (and the spawned process, invisible
        // to the unload loop below until the loop finished registering)
        // until startup_timeout.
        self.shutdown_token.cancel();
        info!("Shutting down all workers");
        // Stop every status coordinator up front. Their map is the only
        // record of versions that own no workers — notably ensembles, which
        // never enter `self.workers` and would otherwise keep ticking (and
        // their registry entry Ready) past shutdown.
        let coordinator_keys: Vec<String> = {
            let mut coordinators = self.status_coordinators.write().await;
            let keys = coordinators.keys().cloned().collect();
            for handle in coordinators.values() {
                handle.abort();
            }
            coordinators.clear();
            keys
        };

        let workers = self.workers.read().await;
        let keys: Vec<String> = workers.keys().cloned().collect();
        drop(workers);

        for key in keys {
            let (model_name, version) = parse_model_version_key(&key);
            if !model_name.is_empty() && !version.is_empty() {
                let _ = self.unload_version(model_name, version).await;
            }
        }

        // Worker-backed versions were unloaded above (and are no longer
        // registered); anything a coordinator still points at is a version
        // with no workers to unload, so run the same unload path for it.
        for key in coordinator_keys {
            let (model_name, version) = parse_model_version_key(&key);
            if model_name.is_empty() || version.is_empty() {
                continue;
            }
            if self.registry.get(model_name, Some(version)).is_some() {
                let _ = self.unload_version(model_name, version).await;
            }
        }

        // Abort fire-and-forget hook tasks so they don't dangle past
        // server teardown; bounded reap so a task mid-abort doesn't stall us.
        {
            let mut set = self.hook_tasks.lock().unwrap_or_else(|e| e.into_inner());
            set.abort_all();
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let drained = {
                let mut set = self.hook_tasks.lock().unwrap_or_else(|e| e.into_inner());
                while set.try_join_next().is_some() {}
                set.is_empty()
            };
            if drained || tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Fallback budget for warmup when the policy sets no explicit timeout.
/// 300s floors it so a tiny startup_timeout cannot park load forever.
pub(crate) fn warmup_fallback_budget(
    model_config: &crate::config::ModelConfig,
) -> std::time::Duration {
    std::time::Duration::from_secs_f32(model_config.startup_timeout)
        .max(std::time::Duration::from_secs(300))
}

#[cfg(test)]
mod tests {
    use super::*;

    // ===== Config-write ledger: path identity =====

    /// The suppression ledger is keyed by path string, but its two ends
    /// disagree on how to spell that path — and this is not an exotic edge
    /// case, it is the DEFAULT configuration.
    ///
    /// Writer: the PATCH records `state.repo_path.join(model).join(version)`
    /// (`http/handlers/config.rs:720`), where `AppState::repo_path` is
    /// `PathBuf::from(&config.model_repository.path)` verbatim
    /// (`server/mod.rs:142`) — default `"./model_repo"` (`config.rs:716`),
    /// never canonicalized.
    ///
    /// Reader: the watcher looks the entry up under a canonicalized repo root
    /// (`server/mod.rs:388-390` canonicalizes; `watcher.rs:160`/`:171` join and
    /// look up from that), so its keys are absolute and symlink-resolved.
    ///
    /// `PathBuf` equality is component-wise and literal, so `"./model_repo/…"`
    /// never equals `"/abs/cwd/model_repo/…"` — `take_config_write` never
    /// matches, and the suppression is dead code. A `mode=write_only` PATCH
    /// therefore still triggers a watcher reload, which is exactly the outcome
    /// the ledger exists to prevent.
    ///
    /// The same writer/reader asymmetry exists for the `.lma` dedup set
    /// (`server/scanner.rs:61` filled from the raw path at `server/mod.rs:900`,
    /// read back from the canonical path by the reconcile task), so a shared
    /// fix is the point of this pin.
    fn test_manager_with_repo(repo_path: std::path::PathBuf) -> WorkerManager {
        WorkerManager::new(
            Arc::new(ModelRegistry::new()),
            repo_path,
            Arc::new(InferenceQueue::new()),
            "info".to_string(),
            Arc::new(CallbackRunner::new()),
        )
    }

    #[test]
    fn worker_manager_accepts_a_launcher_port() {
        struct StubLauncher;

        impl WorkerLauncher for StubLauncher {
            fn command(&self, _spec: &super::launch::WorkerLaunchSpec) -> tokio::process::Command {
                tokio::process::Command::new("/bin/true")
            }
        }

        let _manager =
            test_manager_with_repo(std::path::PathBuf::new()).with_launcher(Arc::new(StubLauncher));
    }

    /// Every subsystem must resolve the configured repo root to ONE spelling.
    ///
    /// `PathBuf` equality is literal and component-wise, so a repo root spelled
    /// two ways gives the same file two identities in every keyed structure.
    /// The old code took `config.model_repository.path` verbatim here (a
    /// RELATIVE `./model_repo` by default) while only the watcher canonicalized
    /// its copy.
    #[test]
    fn repo_root_is_resolved_to_one_spelling() {
        let base =
            std::env::temp_dir().join(format!("lite-server-reporoot-{}", std::process::id()));
        let nested = base.join("nested");
        std::fs::create_dir_all(&nested).unwrap();

        // The same directory, spelled with a `..` that still resolves to it —
        // the shape a relative or symlinked config value takes.
        let spelled_from_parent = nested.join("..").join("nested");

        let wm = test_manager_with_repo(spelled_from_parent.clone());
        assert_eq!(
            wm.repo_path,
            nested.canonicalize().expect("the directory exists"),
            "the worker manager must hold the resolved repo root, not the configured spelling"
        );

        // And a caller that resolves the same configured value on its own (the
        // watcher) lands on that identical path.
        assert_eq!(
            crate::config::resolve_repo_path(&spelled_from_parent),
            wm.repo_path,
            "two subsystems given the same configured value must agree"
        );
    }

    /// The property the suppression actually needs: a ledger entry written
    /// by the PATCH path must be found by the watcher's lookup, when both were
    /// handed the same configured repo root.
    #[test]
    fn config_write_ledger_matches_across_subsystems_for_one_configured_root() {
        let base = std::env::temp_dir().join(format!("lite-server-ledger-{}", std::process::id()));
        let nested = base.join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        let config_path = nested.join("config.yaml");
        let bytes = b"name: m\n";
        std::fs::write(&config_path, bytes).unwrap();
        let etag = crate::config::content_etag(bytes);

        let spelled_from_parent = nested.join("..").join("nested");

        // Writer: the PATCH builds its path from the state's repo root.
        let writer = test_manager_with_repo(spelled_from_parent.clone());
        let written = writer.repo_path.join("m").join("1").join("config.yaml");
        writer.note_config_write(&written, etag.clone());

        // Reader: the watcher builds the same path from ITS resolved root.
        let reader = test_manager_with_repo(spelled_from_parent);
        let looked_up = crate::config::resolve_repo_path(&reader.repo_path)
            .join("m")
            .join("1")
            .join("config.yaml");

        assert!(
            writer.take_config_write(&looked_up, &etag),
            "the watcher's lookup must find the PATCH's ledger entry: otherwise the \
             suppression never fires and a `mode=write_only` PATCH still triggers a reload, \
             which is the exact outcome H3 exists to prevent"
        );
    }

    // ===== Loopback HTTP URL: resolved-port rewrite =====

    /// A configured port 0 only resolves at bind time, so the composition
    /// root rewrites the loopback URL through `set_server_http` before any
    /// worker spawn; every spawn path must observe the rewritten value.
    #[test]
    fn set_server_http_rewrites_the_loopback_url_for_later_spawns() {
        let wm = test_manager_with_repo(std::path::PathBuf::new())
            .with_server_http(Some("http://127.0.0.1:0".to_string()));
        assert_eq!(wm.server_http().as_deref(), Some("http://127.0.0.1:0"));

        wm.set_server_http(Some("http://127.0.0.1:54321".to_string()));
        assert_eq!(
            wm.server_http().as_deref(),
            Some("http://127.0.0.1:54321"),
            "spawn paths must read the resolved URL, not the configured placeholder"
        );

        // The unix-socket deployment keeps ctx.server disabled.
        wm.set_server_http(None);
        assert_eq!(wm.server_http(), None);
    }

    // ===== Key format: underscore in model name / version =====

    #[test]
    fn test_model_version_key_roundtrip_with_underscores() {
        // Reproduce the bug: model_name="bert_base_2024" version="03_v1"
        // Old key = "bert_base_2024_03_v1"
        // rsplitn(2, '_') = ["v1", "bert_base_2024_03"] — model_name truncated!
        let key_with_underscore_version = "bert_base_2024_03_v1";
        let parts: Vec<&str> = key_with_underscore_version.rsplitn(2, '_').collect();
        // Assert the BUG: model_name should be "bert_base_2024" but is "bert_base_2024_03"
        assert_ne!(
            parts[1], "bert_base_2024",
            "rsplitn('_', 2) mis-parses keys when version contains underscores"
        );
        // Assert the version is also wrong
        assert_eq!(
            parts[0], "v1",
            "rsplitn only captures last segment of underscored version"
        );

        // Also breaks when model_name contains underscores and version is simple:
        let key_with_underscore_model = "my_model_v1";
        let parts2: Vec<&str> = key_with_underscore_model.rsplitn(2, '_').collect();
        // This happens to work: "my_model" + "v1" → ["v1", "my_model"] ✓
        assert_eq!(parts2[0], "v1");
        assert_eq!(parts2[1], "my_model");
    }

    // ===== per-worker loopback token =====

    #[test]
    fn worker_tokens_are_non_empty_and_unique() {
        let a = new_worker_token();
        let b = new_worker_token();
        assert_eq!(a.len(), 64, "two simple UUIDs must yield 256 bits of hex");
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b, "a respawn must not reuse the previous token");
    }

    #[tokio::test]
    async fn validate_worker_token_accepts_the_live_record_and_checks_the_allowlist() {
        let wm = test_manager_with_repo(std::path::PathBuf::new());
        wm.insert_worker_token_for_test("echo", "1", "live-token")
            .await;

        assert!(
            wm.validate_worker_token("live-token", "GET", "/v2/models")
                .await
        );
        assert!(
            wm.validate_worker_token("live-token", "POST", "/v2/models/echo/infer")
                .await
        );
        assert!(
            !wm.validate_worker_token("live-token", "POST", "/v2/models/echo/reload")
                .await,
            "the token must not authorize admin mutations"
        );
        assert!(
            !wm.validate_worker_token("wrong-token", "GET", "/v2/models")
                .await
        );
        assert!(
            !wm.validate_worker_token("", "GET", "/v2/models").await,
            "an empty token never matches"
        );
    }

    #[tokio::test]
    async fn validate_worker_token_matches_any_live_worker_and_revokes_on_removal() {
        let wm = test_manager_with_repo(std::path::PathBuf::new());
        wm.insert_worker_token_for_test("a", "1", "token-a").await;
        wm.insert_worker_token_for_test("b", "1", "token-b").await;

        assert!(wm.validate_worker_token("token-a", "GET", "/metrics").await);
        assert!(wm.validate_worker_token("token-b", "GET", "/metrics").await);

        // Removing one record revokes only that token; the other worker keeps
        // its capability.
        wm.remove_worker_records_for_test("a", "1").await;
        assert!(!wm.validate_worker_token("token-a", "GET", "/metrics").await);
        assert!(wm.validate_worker_token("token-b", "GET", "/metrics").await);

        wm.remove_worker_records_for_test("b", "1").await;
        assert!(!wm.validate_worker_token("token-b", "GET", "/metrics").await);
    }
}
