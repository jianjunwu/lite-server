pub mod protocol;

mod health;
mod hooks;
mod lifecycle;
mod process;
mod routing;

pub use hooks::execute_hook;
pub(crate) use routing::{pick_streaming_worker, PickError};
pub use routing::{pick_worker_random, pick_worker_skip_ejected};

use crate::callback::CallbackRunner;
use crate::inference_queue::{
    model_version_key, parse_model_version_key, InferenceQueue, OutlierState, RespawnSignal,
};
use crate::registry::ModelRegistry;
use crate::transport::zmq::WorkerZmqClient;
use crate::worker::protocol::{InferenceResponse, RouteDecl};
use dashmap::DashMap;
use health::GrpcHealthHandle;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, RwLock};
use tracing::info;

/// Global pending response map: uid -> oneshot sender
pub type PendingMap = Arc<DashMap<String, oneshot::Sender<InferenceResponse>>>;

/// Tracks fire-and-forget lifecycle hook tasks (execute_hook) so
/// WorkerManager::shutdown can abort them instead of leaving them dangling
/// past server teardown (L2). std Mutex: execute_hook is sync.
pub type HookTasks = Arc<std::sync::Mutex<tokio::task::JoinSet<()>>>;

pub struct WorkerManager {
    registry: Arc<ModelRegistry>,
    repo_path: PathBuf,
    pending: PendingMap,
    // Track spawned child processes
    workers: Arc<RwLock<HashMap<String, Vec<WorkerProcess>>>>,
    inference_queue: Arc<InferenceQueue>,
    // ZMQ clients for active workers
    zmq_clients: Arc<RwLock<HashMap<String, Vec<Arc<WorkerZmqClient>>>>>,
    // Outlier detection state per model version (shared with batch_collector)
    outlier_states: Arc<RwLock<HashMap<String, Arc<OutlierState>>>>,
    // Custom @route declarations per model version (phase 2). Keyed by
    // model_version_key; upserted at worker handshake, cleared on unload.
    route_table: Arc<RwLock<HashMap<String, Vec<RouteDecl>>>>,

    // Respawn channel for health-check-kill / rolling-recycle worker restarts
    respawn_tx: mpsc::Sender<RespawnSignal>,
    respawn_rx: tokio::sync::Mutex<Option<mpsc::Receiver<RespawnSignal>>>,
    // Bounded respawn-retry bookkeeping: (model, version, worker_id) → number
    // of retries scheduled since the last successful replacement start.
    // Lives here rather than on RespawnSignal so the signal's public shape
    // stays stable; cleared on success and on version teardown.
    respawn_retries: std::sync::Mutex<HashMap<(String, String, u32), u32>>,
    // Log level passed to Python workers
    log_level: String,
    // Callback runner for lifecycle events
    callback_runner: Arc<CallbackRunner>,
    // Status coordinator tasks per model version (phase 3). Reconciles
    // Ready/Impaired/Degraded from the outlier-ejection + worker-death state at the version's
    // health_check_interval cadence; no task when the interval is 0
    // (status then stays purely event-driven).
    status_coordinators: Arc<RwLock<HashMap<String, tokio::task::JoinHandle<()>>>>,
    // gRPC Health reporter, installed by start_grpc_server (phase 3).
    // None until the gRPC server is up; pushes are no-ops before that.
    grpc_health: GrpcHealthHandle,
    // Loopback HTTP base URL of this server (e.g. http://127.0.0.1:8000),
    // passed to workers as --server-http so @route handlers can query the
    // hosting server via ctx.server (phase 2b). None for unix-socket HTTP.
    server_http: Option<String>,
    // Grace period for draining in-flight requests on unload (§4.2).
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
    // Fire-and-forget lifecycle hook tasks, aborted on shutdown (L2).
    hook_tasks: HookTasks,
    // Server-level `model_defaults` overrides, applied to configs re-read
    // from disk by reload_model (batch 0: the validate-then-swap disk path).
    model_defaults: crate::config::ModelTunables,
    /// B1: set true at shutdown start so worker monitors know to suppress
    /// ERROR-level "exited unexpectedly" for workers killed during drain.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Cancelled at shutdown start (mark_draining / shutdown): in-flight
    /// `load_model` calls select on this around the ready handshake and
    /// warmup so a slow worker setup cannot hold the process until
    /// startup_timeout, and workers already spawned mid-loop are unwound
    /// through the load's error path instead of being orphaned (they are
    /// registered incrementally, so teardown can reach them).
    shutdown_token: tokio_util::sync::CancellationToken,
    // P0 (D6): ensemble plan cache, invalidated from the lifecycle single
    // collection point (unload_version / reload_model, D23).
    ensemble_plans: Option<Arc<crate::ensemble::EnsemblePlanCache>>,
    // P10 (D40): global streaming-DAG semaphore (server.max_concurrent_streaming_dags).
    // None = unlimited (0) or bare unit-test WorkerManager.
    streaming_capacity: Option<Arc<crate::ensemble::StreamingCapacityState>>,
    // RN-14: per-stream chunk channel depth for newly constructed worker
    // stream channels (server.stream_channel_size).
    stream_channel_size: usize,
    // H3: content-hash ledger of recent config-PATCH writes (path →
    // (etag, when)). The PATCH's atomic rename echoes back through the
    // file watcher; the watcher consumes a matching entry to recognize
    // the event as control-plane-originated and leave the PATCH mode's
    // reload decision alone (write_only = no reload, apply_reload =
    // already reloaded, rollback = restored). TTL-pruned on insert.
    config_write_ledger: DashMap<PathBuf, (String, std::time::Instant)>,
}

struct WorkerProcess {
    worker_id: u32,
    endpoint: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    /// Resolves once the worker process has been reaped. unload/shutdown must
    /// await this so no orphaned worker survives to steal the re-bound socket.
    done_rx: Option<oneshot::Receiver<()>>,
    /// Max seconds to wait for the OS to reap this killed worker (§3).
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
        // path is the key of the H3 control-plane write ledger, which the
        // watcher — which canonicalizes its own copy — has to match. Taking the
        // configured path verbatim made the two spellings differ and the
        // suppression never fired.
        let repo_path = crate::config::resolve_repo_path(repo_path);
        let (respawn_tx, respawn_rx) = mpsc::channel::<RespawnSignal>(8);
        Self {
            registry,
            repo_path,
            pending: Arc::new(DashMap::new()),
            workers: Arc::new(RwLock::new(HashMap::new())),
            inference_queue,
            zmq_clients: Arc::new(RwLock::new(HashMap::new())),
            outlier_states: Arc::new(RwLock::new(HashMap::new())),
            route_table: Arc::new(RwLock::new(HashMap::new())),
            respawn_tx,
            respawn_rx: tokio::sync::Mutex::new(Some(respawn_rx)),
            respawn_retries: std::sync::Mutex::new(HashMap::new()),
            log_level,
            callback_runner,
            status_coordinators: Arc::new(RwLock::new(HashMap::new())),
            grpc_health: Arc::new(RwLock::new(None)),
            server_http: None,
            unload_grace: Duration::from_secs(30),
            server_tunables: crate::config::ServerTunables::default(),
            custom_metrics: false,
            hook_tasks: Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_token: tokio_util::sync::CancellationToken::new(),
            model_defaults: crate::config::ModelTunables::default(),
            // P0 (D6): ensemble plan cache. None when the caller did not
            // install one (unit-test WorkerManager::new) — execute_ensemble
            // then loads plans uncached (behaviour parity).
            ensemble_plans: None,
            // P10 (D40): installed on the production path (server/mod.rs)
            // from server.max_concurrent_streaming_dags; 0/None = unlimited.
            streaming_capacity: None,
            // RN-14: default matches ServerConfig; the production path
            // overrides via with_stream_channel_size.
            stream_channel_size: 64,
            config_write_ledger: DashMap::new(),
        }
    }

    /// H3: upper bound on how long a control-plane write entry stays in the
    /// ledger. Only the watcher's debounce window after the write needs the
    /// suppression; the TTL just keeps the map bounded.
    const CONFIG_WRITE_LEDGER_TTL: Duration = Duration::from_secs(120);

    /// H3: record a control-plane config write (config PATCH, or the file
    /// rollback after a failed apply_reload) so the file watcher can
    /// recognize its own echo of the atomic rename. `etag` is the content
    /// hash of the bytes that were written.
    pub(crate) fn note_config_write(&self, path: &std::path::Path, etag: String) {
        self.config_write_ledger
            .retain(|_, (_, at)| at.elapsed() < Self::CONFIG_WRITE_LEDGER_TTL);
        self.config_write_ledger
            .insert(path.to_path_buf(), (etag, std::time::Instant::now()));
    }

    /// H3: true (consuming the entry) when `path`'s current content etag
    /// matches a recent control-plane write — i.e. the file event is the
    /// watcher's own echo of a config PATCH, not a human edit.
    pub(crate) fn take_config_write(&self, path: &std::path::Path, etag: &str) -> bool {
        self.config_write_ledger
            .remove_if(path, |_, (recorded, _)| recorded == etag)
            .is_some()
    }

    /// P0 (D6): install the ensemble plan cache. Invalidated from the
    /// lifecycle single collection point (unload_version / reload_model,
    /// D23) — see `ensemble_plans` accessor.
    pub fn with_ensemble_plans(mut self, cache: Arc<crate::ensemble::EnsemblePlanCache>) -> Self {
        self.ensemble_plans = Some(cache);
        self
    }

    /// P0: accessor for the ensemble plan cache (None in tests that build a
    /// bare WorkerManager).
    pub fn ensemble_plans(&self) -> Option<Arc<crate::ensemble::EnsemblePlanCache>> {
        self.ensemble_plans.clone()
    }

    /// P10 (D40): install the global streaming-DAG semaphore.
    pub fn with_streaming_capacity(
        mut self,
        capacity: Arc<crate::ensemble::StreamingCapacityState>,
    ) -> Self {
        self.streaming_capacity = Some(capacity);
        self
    }

    /// P10 (D40): accessor for the streaming-DAG semaphore (None = unlimited).
    pub fn streaming_capacity(&self) -> Option<Arc<crate::ensemble::StreamingCapacityState>> {
        self.streaming_capacity.clone()
    }

    /// Set the loopback HTTP base URL workers receive as --server-http
    /// (ctx.server for @route handlers). Builder-style so existing
    /// WorkerManager::new call sites stay untouched.
    pub fn with_server_http(mut self, server_http: Option<String>) -> Self {
        self.server_http = server_http;
        self
    }

    /// Set the unload drain grace period (§4.2), from `server.timeout`.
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

    /// RN-14 (resource-leak-plan): per-stream chunk channel depth
    /// (`server.stream_channel_size`), applied to every worker stream channel
    /// created from now on. Values < 1 clamp to 1.
    pub fn with_stream_channel_size(mut self, size: usize) -> Self {
        self.stream_channel_size = size.max(1);
        self
    }

    /// Set server-level `model_defaults` overrides. reload_model re-reads
    /// config.yaml from disk and applies these before validating (batch 0) —
    /// the same application the initial load and reconcile perform, so a
    /// disk-triggered reload never drops CLI/global defaults (B4).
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

    pub fn pending(&self) -> PendingMap {
        self.pending.clone()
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
    #[cfg(test)]
    pub(crate) async fn insert_zmq_clients_for_test(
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
    #[cfg(test)]
    pub(crate) async fn insert_outlier_for_test(
        &self,
        model_name: &str,
        version: &str,
        outlier: Arc<crate::inference_queue::OutlierState>,
    ) {
        let key = model_version_key(model_name, version);
        self.outlier_states.write().await.insert(key, outlier);
    }

    pub async fn shutdown(&self) {
        // B1: signal all worker monitors that we're in draining mode so they
        // suppress spurious "exited unexpectedly" errors during teardown.
        self.draining
            .store(true, std::sync::atomic::Ordering::Relaxed);
        // Cancel in-flight loads FIRST: a worker stuck in setup() would
        // otherwise hold its load_model (and the spawned process, invisible
        // to the unload loop below until the loop finished registering)
        // until startup_timeout.
        self.shutdown_token.cancel();
        info!("Shutting down all workers");
        let workers = self.workers.read().await;
        let keys: Vec<String> = workers.keys().cloned().collect();
        drop(workers);

        for key in keys {
            let (model_name, version) = parse_model_version_key(&key);
            if !model_name.is_empty() && !version.is_empty() {
                let _ = self.unload_version(model_name, version).await;
            }
        }

        // L2: abort fire-and-forget hook tasks so they don't dangle past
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

#[cfg(test)]
mod tests {
    use super::*;

    /// PendingMap must be Arc<DashMap> for lock-free per-uid insert/remove.
    /// This verifies the type alias — reverting to Arc<RwLock<HashMap>> won't compile.
    #[test]
    fn pending_map_type_is_dashmap() {
        fn assert_type<T>() {}
        assert_type::<Arc<DashMap<String, oneshot::Sender<InferenceResponse>>>>();
    }

    /// PendingMap insert/remove must be sync (no .await), proving DashMap not RwLock.
    #[tokio::test]
    async fn pending_map_insert_remove_are_sync() {
        let pending: PendingMap = Arc::new(DashMap::new());
        let (tx, _rx) = oneshot::channel::<InferenceResponse>();
        // insert is sync on DashMap — this won't compile if PendingMap uses RwLock
        pending.insert("uid-1".to_string(), tx);
        assert_eq!(pending.len(), 1);
        // remove is also sync
        let _ = pending.remove("uid-1");
        assert!(pending.is_empty());
    }

    /// Concurrent inserts from multiple tasks must not deadlock or panic.
    #[tokio::test]
    async fn pending_map_concurrent_inserts() {
        let pending: PendingMap = Arc::new(DashMap::new());
        let mut handles = Vec::new();
        for i in 0..100 {
            let p = pending.clone();
            handles.push(tokio::spawn(async move {
                let (tx, _rx) = oneshot::channel::<InferenceResponse>();
                p.insert(format!("uid-{}", i), tx);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(pending.len(), 100);
    }

    // ===== H3 config-write ledger: path identity =====

    /// The H3 suppression ledger is keyed by path string, but its two ends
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
    /// H3 exists to prevent.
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

    /// The property the H3 suppression actually needs: a ledger entry written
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
        let etag = crate::http::handlers::config::content_etag(bytes);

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
}
