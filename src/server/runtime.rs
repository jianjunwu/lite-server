//! Server startup, graceful shutdown, and the tasks that keep the model
//! repository in sync. Owns the transport-neutral side of orchestration; the
//! HTTP, gRPC, and metrics listeners are started from here but live in their
//! adapters.

use super::listeners;
use super::reconcile::{reconcile_models, start_reconcile_task};
use super::tmp_cleanup;
use super::watcher::{process_watch_events, start_file_watcher, WatchEventKind};
use super::ShutdownState;
use crate::callback::{CallbackRunner, ServerContext};
use crate::config::Config;
use crate::error::AppError;
use crate::http;
use crate::inference_queue::InferenceQueue;
use crate::metrics::prometheus;
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use std::collections::HashSet;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::signal;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration, Instant};
use tracing::{error, info, warn};

/// Test-only count of early-startup aborts (the pre-serving failures that must
/// flush telemetry and reap worker actors before returning their error).
#[cfg(test)]
static EARLY_STARTUP_ABORTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

pub struct LiteServer {
    config: Config,
    registry: Arc<ModelRegistry>,
    worker_manager: Arc<WorkerManager>,
    inference_queue: Arc<InferenceQueue>,
    callback_runner: Arc<CallbackRunner>,
    /// CLI overrides captured at startup, forwarded to the HTTP/gRPC
    /// AppState for `/v2/server/config` source labels.
    cli_overrides: crate::config::CliOverrides,
    /// Runtime log-level control from `logging::init`, forwarded to the HTTP
    /// AppState for `/v2/logging`. `None` when an external subscriber owns
    /// the process (or the server was built without `logging::init`).
    log_control: Option<Arc<dyn transport_common::log_control::LogLevelControl>>,
}

impl LiteServer {
    /// Build from a configuration that already passed the resolver's
    /// precedence and validation rules.
    pub fn from_resolved(config: crate::config::ResolvedConfig) -> Self {
        Self::new(config.into_config())
    }

    pub fn new(config: Config) -> Self {
        let repo_path = PathBuf::from(&config.model_repository.path);
        let registry = Arc::new(ModelRegistry::new());
        // One shared sequence→worker affinity map for the queue path and
        // the streaming direct path (the latter reaches it via
        // `inference_queue.sequence_registry()`). Built from server config.
        let sequence_registry = Arc::new(crate::sequence::SequenceRegistry::new(
            std::time::Duration::from_secs_f64(config.server.sequence_ttl_secs as f64),
            config.server.max_sequences,
        ));
        let balance = crate::inference_queue::BalanceConfig {
            abs_threshold: config.server.balance_abs_threshold,
            rel_threshold: config.server.balance_rel_threshold,
        };
        let inference_queue = Arc::new(InferenceQueue::with_sequence(
            sequence_registry.clone(),
            balance,
        ));
        let callback_runner = Arc::new({
            // Per-callback timeout from config (0 = off).
            let mut r = CallbackRunner::new();
            r.set_dispatch_timeout(crate::deadline::idle_budget(config.callbacks.timeout_secs));
            r
        });
        // Install the ensemble plan cache on the production path; lifecycle
        // unload/reload invalidates it from a single collection point.
        let ensemble_plans = Arc::new(crate::ensemble::EnsemblePlanCache::new());
        // Global streaming-DAG semaphore; 0 = unlimited (no cap).
        let streaming_capacity = (config.server.max_concurrent_streaming_dags > 0).then(|| {
            Arc::new(crate::ensemble::StreamingCapacityState::new(
                config.server.max_concurrent_streaming_dags,
            ))
        });
        let mut wm = WorkerManager::new(
            registry.clone(),
            repo_path,
            inference_queue.clone(),
            config.logging.level.clone(),
            callback_runner.clone(),
        )
        .with_server_http(Self::loopback_http_base(&config))
        .with_unload_grace(Duration::from_secs_f32(config.server.timeout))
        .with_server_tunables(config.tunables.clone())
        .with_custom_metrics(config.features.custom_metrics)
        .with_model_defaults(config.model_defaults.clone())
        .with_stream_channel_size(config.server.stream_channel_size)
        .with_readiness_policy(config.health.readiness_policy)
        .with_ensemble_plans(ensemble_plans);
        if let Some(capacity) = streaming_capacity {
            wm = wm.with_streaming_capacity(capacity);
        }
        let worker_manager = Arc::new(wm);

        Self {
            config,
            registry,
            worker_manager,
            inference_queue,
            callback_runner,
            cli_overrides: crate::config::CliOverrides::default(),
            log_control: None,
        }
    }

    /// Record the CLI overrides so `/v2/server/config` can label the
    /// fields they forced as "cli".
    pub fn with_cli_overrides(mut self, overrides: crate::config::CliOverrides) -> Self {
        self.cli_overrides = overrides;
        self
    }

    /// Hand the runtime log-level control (from `logging::init`) to the HTTP
    /// adapter for `/v2/logging`. `None` leaves the endpoint reporting 503.
    pub fn with_log_control(
        mut self,
        control: Option<Arc<crate::logging::RuntimeLogControl>>,
    ) -> Self {
        self.log_control =
            control.map(|c| c as Arc<dyn transport_common::log_control::LogLevelControl>);
        self
    }

    /// Tear down a startup that failed after telemetry was initialized but
    /// before the serving select loop: arm the force-quit watcher, flush
    /// buffered traces/metrics, and reap worker actors so the Python CLI
    /// runtime can drop cleanly. An early `?` return used to skip all of this.
    async fn abort_failed_startup(&self, error: AppError) -> AppError {
        #[cfg(test)]
        EARLY_STARTUP_ABORTS.fetch_add(1, Ordering::SeqCst);
        arm_force_quit_watcher();
        crate::telemetry::flush().await;
        self.worker_manager.shutdown().await;
        error
    }

    /// Loopback HTTP base URL handed to workers as --server-http so @route
    /// handlers can reach this server via ctx.server, computed from the
    /// CONFIGURED host/port. This is a placeholder: run() rewrites it from
    /// the bound listener (resolving a configured port 0) before any worker
    /// spawns. Wildcard binds collapse to 127.0.0.1; unix-socket HTTP has
    /// no TCP loopback and yields None (ctx.server stays None in that
    /// deployment).
    fn loopback_http_base(config: &Config) -> Option<String> {
        if config.server.host.starts_with("unix:") {
            return None;
        }
        let host = match config.server.host.as_str() {
            "" | "0.0.0.0" | "::" => "127.0.0.1",
            h => h,
        };
        // Bracket IPv6 literals so even the placeholder is a valid URL.
        Some(match host.parse::<std::net::IpAddr>() {
            Ok(ip) => {
                format!(
                    "http://{}",
                    std::net::SocketAddr::new(ip, config.server.http_port)
                )
            }
            Err(_) => format!("http://{}:{}", host, config.server.http_port),
        })
    }

    // The force-quit signal watcher installs shutdown-signal handlers at
    // startup (signals on unix, console control events on Windows); a failure
    // there is unrecoverable and must abort the process. The one FFI call
    // reads the parent pid for the opt-in die-with-parent watchdog.
    ///
    /// # Errors
    /// Returns `AppError::Config` for an invalid configuration (metrics
    /// namespace, TLS, access control), `AppError::Io` when a listener
    /// cannot bind, and the startup/serve errors of the HTTP, gRPC, and
    /// metrics servers.
    ///
    /// # Panics
    /// Panics when a shutdown signal handler (SIGINT/SIGTERM on unix, the
    /// console control events on Windows) cannot be installed — at startup or
    /// in the second-signal force-quit watcher. The server could not be
    /// stopped gracefully in that state, so aborting is the deliberate
    /// fail-safe.
    #[allow(clippy::expect_used, unsafe_code)]
    pub async fn run(
        &self,
        shutdown_rx: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Result<(), AppError> {
        // Prometheus gauges are process-global and a prior in-process serve()
        // left the draining gauge at 1; clear it so the fresh run reports
        // healthy from the first scrape.
        reset_startup_gauges();

        // Register prometheus metrics
        if let Err(e) = prometheus::register_metrics() {
            error!("Failed to register metrics: {}", e);
        }
        // GIE/EPP semantic gauges, named via the
        // configurable metrics.metric_namespace; an invalid namespace fails
        // startup fast.
        if let Err(e) = prometheus::register_gie_metrics(&self.config.metrics.metric_namespace) {
            return Err(self
                .abort_failed_startup(AppError::Config(format!(
                    "invalid metrics.metric_namespace: {}",
                    e
                )))
                .await);
        }

        // Shared RateLimiter construction: same instance for HTTP/gRPC plus a
        // 60s cleanup.
        let rate_limiter = std::sync::Arc::new(crate::rate_limit::RateLimiter::new(
            self.config.rate_limit.max_buckets,
        ));
        // Handles kept for the shutdown abort list below — these
        // maintenance loops must not outlive the drain window.
        let rate_limit_sweep_handle = {
            let limiter = rate_limiter.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
                loop {
                    tick.tick().await;
                    let removed = limiter.cleanup_stale(std::time::Duration::from_secs(600));
                    if removed > 0 {
                        tracing::debug!(removed, "rate limiter: evicted stale buckets");
                    }
                }
            })
        };

        // Reap expired / over-cap sequence→worker affinity entries every
        // 60s so unauthenticated sequence hints cannot grow the map unbounded.
        let sequence_sweep_handle = {
            let seq_reg = self.inference_queue.sequence_registry().clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
                loop {
                    tick.tick().await;
                    let removed = seq_reg.cleanup();
                    if removed > 0 {
                        tracing::debug!(
                            removed,
                            "sequence registry: reaped stale affinity entries"
                        );
                    }
                }
            })
        };

        // Hourly reaper for abandoned upload/unpack staging dirs — the
        // startup sweep (below) runs once, but sessions abandoned mid-run
        // would otherwise linger until the next restart. Same 24h gate and
        // session.json liveness double-gate as the startup sweep.
        let staging_reaper_handle = {
            let repo = std::path::PathBuf::from(&self.config.model_repository.path);
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(3600));
                // Consume the immediate first tick — startup_tmp_cleanup
                // just ran the same sweep.
                tick.tick().await;
                loop {
                    tick.tick().await;
                    let removed = tmp_cleanup::sweep_staging_dirs(
                        &repo,
                        std::time::SystemTime::now(),
                        tmp_cleanup::DEFAULT_MAX_AGE,
                    )
                    .await;
                    if removed > 0 {
                        info!(removed, "staging reaper: swept abandoned staging dirs");
                    }
                }
            })
        };

        // Start respawn listener for health-check-kill / rolling-recycle
        // worker restarts
        self.worker_manager.start_respawn_listener().await;

        // Sweep crash leftovers (staging dirs, swap backups, stale pack
        // temp dirs, dead-pid sockets) before the initial model load — a
        // restored swap backup must be visible to the scanner.
        let (cleaned, restored) = tmp_cleanup::startup_tmp_cleanup(
            &std::path::PathBuf::from(&self.config.model_repository.path),
            &std::env::temp_dir(),
            std::time::SystemTime::now(),
            tmp_cleanup::DEFAULT_MAX_AGE,
        )
        .await;
        if cleaned > 0 || restored > 0 {
            info!(
                removed = cleaned,
                restored, "startup tmp cleanup swept crash residue"
            );
        }

        // Load initial models; the returned seen_lma set is handed to the
        // reconcile task so .lma artifacts unpacked at startup are not
        // re-unpacked (i.e. overwritten) on the first reconcile tick.
        //
        // Race the load against shutdown: worker spawn + warmup can take
        // minutes (or wedge on a broken model), and before the main select!
        // below nothing listens for signals. On the Python-embedded path a
        // startup Ctrl+C is otherwise swallowed entirely — CPython's SIGINT
        // handler only sets a flag for KeyboardInterrupt, and the calling
        // thread is parked in thread.join() inside serve(), so the exception
        // can never fire until startup completes on its own. The signal
        // future is pinned once and reused by the main select!, so there is
        // no unlistened gap after the load completes.
        let shutdown_sig = shutdown_signal();
        tokio::pin!(shutdown_sig);
        // Fan the programmatic-stop oneshot out to a watch so both the
        // startup race and the main select! can observe it (a bare oneshot
        // receiver can be awaited only once). The binary path passes no
        // receiver, so no forwarder runs and the watch never fires (the
        // sender is held to the end of run()).
        let (stop_watch_tx, mut startup_stop_rx) = tokio::sync::watch::channel(());
        let mut loop_stop_rx = stop_watch_tx.subscribe();
        if let Some(rx) = shutdown_rx {
            tokio::spawn(async move {
                let _ = rx.await;
                let _ = stop_watch_tx.send(());
            });
        }

        // Build rotating TLS stores before binding anything — invalid
        // PEM / key mismatch / empty CA bundle fail startup here (fail fast),
        // before any worker loads. Structural checks (pairing, UDS
        // exclusivity) already ran in Config::validate; tls_settings() is
        // None unless cert+key are set.
        let http_tls = match self.config.server.tls_settings() {
            // ka <= 0 disables keep-alive — on the TLS path that means
            // dropping the h2 ALPN offer (h2 has no Connection: close).
            Some(s) => match crate::tls::TlsConfigStore::load_with_h1_only(
                &s,
                crate::tls::TlsProtocol::Http,
                self.config.server.keepalive_timeout <= 0.0,
            ) {
                Ok(store) => Some(Arc::new(store)),
                Err(e) => return Err(self.abort_failed_startup(e).await),
            },
            None => None,
        };
        let grpc_tls = if self.config.grpc.enabled {
            match self.config.grpc.tls_settings() {
                Some(s) => {
                    match crate::tls::TlsConfigStore::load(&s, crate::tls::TlsProtocol::Grpc) {
                        Ok(store) => Some(Arc::new(store)),
                        Err(e) => return Err(self.abort_failed_startup(e).await),
                    }
                }
                None => None,
            }
        } else {
            None
        };

        // metrics always needs a TCP host (UDS not supported); when HTTP uses a
        // Unix socket, fall back to loopback. gRPC resolves its own bind target
        // from grpc.host / server.host (may itself be a `unix:/path`).
        let tcp_host = if crate::config::unix_socket_path(&self.config.server.host).is_some() {
            "127.0.0.1".to_string()
        } else {
            self.config.server.host.clone()
        };
        let grpc_host = crate::config::resolve_grpc_host(
            self.config.grpc.host.as_deref(),
            &self.config.server.host,
        );

        // The dedicated metrics listener serves `/metrics` with NO
        // authentication, and its default bind follows `server.host` — which
        // defaults to `0.0.0.0`. So the out-of-the-box posture is "every metric,
        // including model names, versions and queue depths, is world-readable",
        // the opposite of the main port's unconfigured-admin default
        // (loopback-only). Keeping remote Prometheus scraping working is why the
        // default is not changed here; the exposure is ANNOUNCED instead, and
        // `metrics.host` gives operators the control.
        let metrics_host = self.config.metrics_bind_host(&tcp_host);
        if self.config.metrics.enabled && crate::preflight::bind_is_remote(&metrics_host) {
            warn!(
                host = %metrics_host, port = self.config.server.metrics_port,
                "Metrics listener binds a non-loopback address and requires no credentials — \
                 /metrics is readable by anyone who can route to it. Set `metrics.host` to a \
                 loopback address (and scrape through a proxy) if that is not intended."
            );
        }

        // Bind every enabled listener BEFORE the initial model load so the
        // actual addresses — including OS-assigned ports from a configured
        // port 0 — are known before any worker spawns. Accept loops start
        // only after the load, in the same relative order as before. A bind
        // failure drops every earlier-bound listener (owned by the failed
        // call) and exits before any worker has loaded.
        let bound =
            match listeners::PreboundListeners::bind(&self.config, &grpc_host, &metrics_host).await
            {
                Ok(bound) => bound,
                Err(e) => return Err(self.abort_failed_startup(e).await),
            };
        let resolved_ports = bound.resolved_ports(&self.config);

        // Opt-in (test-only) bound-address announcement: only after every
        // listener has bound, before any worker spawns. A write failure
        // takes the same cleanup path as a bind failure.
        if let Err(e) = super::bound_file::announce_if_requested(&bound) {
            return Err(self.abort_failed_startup(e).await);
        }

        // Workers spawned by the initial load (and every later spawn) must
        // receive the resolved loopback URL — a configured port 0 is only
        // known now. Unix-socket HTTP keeps ctx.server disabled (None).
        self.worker_manager
            .set_server_http(bound.worker_loopback_base());

        // A failed initial load is a startup error, not an early `?` return:
        // fall through to the shared teardown below so telemetry is flushed and
        // the ZMQ worker actors are reaped (an early return wedged the Python
        // CLI runtime on live worker actors and left them orphaned).
        let mut server_error: Option<AppError> = None;
        let seen_lma = tokio::select! {
            _ = &mut shutdown_sig => {
                info!("shutdown signal received during startup; exiting before serving");
                // The signal that entered this branch is the first event; a
                // repeat during teardown must force the process out.
                arm_force_quit_watcher();
                crate::telemetry::flush().await;
                self.worker_manager.shutdown().await;
                return Ok(());
            }
            _ = startup_stop_rx.changed() => {
                info!("stop_server received during startup; exiting before serving");
                arm_force_quit_watcher();
                crate::telemetry::flush().await;
                self.worker_manager.shutdown().await;
                return Ok(());
            }
            result = self.load_initial_models() => match StartupLoad::from_result(result) {
                StartupLoad::Done(seen) => seen,
                StartupLoad::Failed(error) => {
                    server_error = Some(error);
                    HashSet::new()
                }
            },
        };
        // A pre-serving failure skips the listener/task setup; the teardown
        // below still runs for every startup failure.
        let serving = server_error.is_none();

        // Single source of truth for the repo root spelling: the watcher,
        // the reconcile task and the scanner all key on this, and it must agree
        // with what `AppState` / `WorkerManager` hold.
        let repo_path = crate::config::resolve_repo_path(&self.config.model_repository.path);

        // Create shared shutdown state for pending request tracking
        let shutdown_state = Arc::new(ShutdownState::new());
        // Shared draining flag — set true at the start of graceful
        // shutdown so /livez, /readyz fail and new HTTP inference is rejected
        // (503) while in-flight work drains. gRPC health fail-fast is driven
        // separately via WorkerManager::mark_draining.
        let draining = Arc::new(AtomicBool::new(false));

        // Graceful-shutdown channels are created even when startup already
        // failed (no accept loop owns the receiver): the teardown below sends
        // unconditionally and ignores the closed-receiver error.
        let (http_shutdown_tx, http_shutdown_rx) = tokio::sync::oneshot::channel();
        let (grpc_shutdown_tx, grpc_shutdown_rx) = tokio::sync::oneshot::channel();

        // Task handles stay optional so the pre-serving failure path can skip
        // setup entirely while sharing the teardown code.
        let mut http_handle: Option<tokio::task::JoinHandle<Result<(), AppError>>> = None;
        let mut metrics_handle: Option<tokio::task::JoinHandle<Result<(), AppError>>> = None;
        let mut grpc_handle: Option<tokio::task::JoinHandle<Result<(), AppError>>> = None;
        let mut cert_reloader_handle: Option<tokio::task::JoinHandle<()>> = None;
        let mut timeline_handle: Option<tokio::task::JoinHandle<()>> = None;
        let mut watcher_handle: Option<tokio::task::JoinHandle<()>> = None;
        let mut poller_handle: Option<tokio::task::JoinHandle<()>> = None;
        let mut reload_handle: Option<tokio::task::JoinHandle<()>> = None;

        if serving {
            // Fire ServerStart callbacks with the actual bound ports — a
            // configured port 0 resolves only at bind time. Disabled listeners
            // keep their configured values.
            self.callback_runner
                .on_server_start(&ServerContext {
                    http_port: resolved_ports.http,
                    grpc_port: resolved_ports.grpc,
                    metrics_port: resolved_ports.metrics,
                })
                .await;

            // Check if any loaded model has hot_reload enabled
            let has_hot_reload = Arc::new(AtomicBool::new(self.registry_has_hot_reload_models()));
            if has_hot_reload.load(Ordering::Relaxed) {
                info!("Hot reload: enabled models detected, starting file watcher");
            } else {
                // The watcher still runs (unconditionally, below) — without
                // hot_reload models it gates events: lifecycle-only (dir-gone
                // unloads, auto-mode reconcile).
                info!("Hot reload: no models with hot_reload enabled — watcher active for lifecycle events only");
            }

            // Start HTTP server as spawned task with graceful shutdown channel.
            // The listener was pre-bound above; the accept loop starts here.
            let has_hot_reload_for_http = has_hot_reload.clone();
            let draining_for_http = draining.clone();
            http_handle = Some(tokio::spawn(http::start_http_server(
                http::HttpServerOptions {
                    config: self.config.clone(),
                    listener: bound.http,
                    registry: self.registry.clone(),
                    worker_manager: self.worker_manager.clone(),
                    inference_queue: self.inference_queue.clone(),
                    shutdown_state: shutdown_state.clone(),
                    draining: draining_for_http,
                    callback_runner: self.callback_runner.clone(),
                    has_hot_reload: has_hot_reload_for_http,
                    rate_limiter: rate_limiter.clone(),
                    tls: http_tls.clone(),
                    cli_overrides: self.cli_overrides.clone(),
                    log_control: self.log_control.clone(),
                },
                http_shutdown_rx,
            )));

            // Start metrics server if enabled (listener pre-bound above).
            metrics_handle = bound
                .metrics
                .map(|metrics_listener| tokio::spawn(listeners::serve_metrics(metrics_listener)));

            // Start gRPC server if enabled (the graceful-shutdown channel
            // mirrors HTTP's; sent in parallel during drain). Listener
            // pre-bound above.
            grpc_handle = bound.grpc.map(|grpc_listener| {
                tokio::spawn(crate::grpc::start_grpc_server(
                    crate::grpc::GrpcServerOptions {
                        listener: grpc_listener,
                        registry: self.registry.clone(),
                        worker_manager: self.worker_manager.clone(),
                        streaming_metrics: self.config.features.streaming_metrics,
                        canary_override: self.config.features.canary_override,
                        callback_runner: self.callback_runner.clone(),
                        shutdown_state: shutdown_state.clone(),
                        server_timeout: Duration::from_secs_f64(self.config.server.timeout as f64),
                        grpc_config: self.config.grpc.clone(),
                        rate_limiter: rate_limiter.clone(),
                        tls: grpc_tls.clone(),
                        config: self.config.clone(),
                        has_hot_reload: has_hot_reload.clone(),
                        cli_overrides: self.cli_overrides.clone(),
                    },
                    grpc_shutdown_rx,
                ))
            });

            // Certificate hot rotation: SIGHUP triggers
            // immediately + 10s content polling as a fallback (covers k8s
            // secret symlink swaps); start only when either side enables TLS.
            cert_reloader_handle = crate::tls::spawn_cert_reloader(
                [http_tls.clone(), grpc_tls.clone()]
                    .into_iter()
                    .flatten()
                    .collect(),
                std::time::Duration::from_secs(10),
            );

            // Start timeline sampler (uses list_loaded_keys to avoid cloning
            // ModelVersion). No-op when features.timeline is off: the task
            // returns immediately and the abort below is safe on a completed
            // handle. The /metrics/timeline routes are also unmounted
            // (routes.rs), so sampling would serve no one. Apply the configured
            // windows to the singleton (it is created lazily, possibly before
            // config load).
            crate::metrics::aggregator::TIMELINE.configure(
                self.config.metrics.timeline_max_points,
                self.config.metrics.timeline_sample_interval_secs,
                self.config.metrics.p99_window_max_samples,
                self.config.metrics.p99_window_max_age_secs,
            );
            // Gate the accelerator record path on the feature toggle (route
            // mounting is gated in routes.rs).
            crate::metrics::accelerator::set_enabled(self.config.features.accelerator_metrics);
            let timeline_enabled = self.config.features.timeline;
            let timeline_sample_interval = self.config.metrics.timeline_sample_interval_secs.max(1);
            let registry_for_timeline = self.registry.clone();
            timeline_handle = Some(tokio::spawn(async move {
                if !timeline_enabled {
                    return;
                }
                let mut tick = interval(Duration::from_secs(timeline_sample_interval));
                loop {
                    tick.tick().await;
                    let models = registry_for_timeline.list_loaded_keys();
                    // One tick-level gather/refresh/CPU window shared by
                    // all loaded keys, instead of per-key repetition.
                    crate::metrics::aggregator::TIMELINE
                        .sample_tick(&models)
                        .await;
                }
            }));

            // Start the hot reload watcher. In auto mode events are always
            // forwarded — directory-level events feed the reconcile task even
            // when no loaded model has hot_reload enabled.
            let auto_mode = self.config.orchestration.control_mode == "auto";
            let (watch_tx, mut watch_rx) = mpsc::channel::<Vec<(PathBuf, WatchEventKind)>>(32);
            let has_hot_reload_for_watcher = has_hot_reload.clone();
            watcher_handle = Some(tokio::spawn(start_file_watcher(
                repo_path.clone(),
                self.worker_manager.clone(),
                watch_tx,
                has_hot_reload_for_watcher,
                auto_mode,
                Duration::from_secs_f32(self.config.tunables.watcher_debounce_secs),
                self.registry.clone(),
            )));

            // Start the reconcile task for control_mode = "auto": directory
            // events trigger a reconcile (near-real-time), the poll interval is
            // the resync backstop (watch events can be lost on network FS).
            let (reconcile_tx, poller) = if auto_mode {
                let (tx, rx) = mpsc::channel::<()>(8);
                (
                    Some(tx),
                    Some(tokio::spawn(start_reconcile_task(
                        repo_path.clone(),
                        self.config.orchestration.clone(),
                        self.worker_manager.clone(),
                        self.registry.clone(),
                        self.config.model_defaults.clone(),
                        self.config.tunables.clone(),
                        rx,
                        seen_lma,
                    ))),
                )
            } else {
                (None, None)
            };
            poller_handle = poller;

            // Process reload events
            let reload_worker = self.worker_manager.clone();
            let reload_registry = self.registry.clone();
            let server_tunables = self.config.tunables.clone();
            let has_hot_reload_for_reload = has_hot_reload.clone();
            reload_handle = Some(tokio::spawn(async move {
                let mut last_reload: std::collections::HashMap<(String, String), Instant> =
                    std::collections::HashMap::new();
                while let Some(events) = watch_rx.recv().await {
                    if let Err(e) = process_watch_events(
                        events,
                        repo_path.clone(),
                        reload_worker.clone(),
                        reload_registry.clone(),
                        &mut last_reload,
                        &server_tunables,
                        &has_hot_reload_for_reload,
                        &reconcile_tx,
                    )
                    .await
                    {
                        warn!("Hot reload processing error: {}", e);
                    }
                }
            }));
        }

        // Self-terminate if our parent dies — robust to the parent being
        // SIGKILLed (atexit/Drop can't catch SIGKILL). A surviving child polls
        // its parent pid; once reparented, it falls through to the same
        // graceful-shutdown path below (which reaps python workers). Gated by
        // a test-only env flag; production never sets it, so the watchdog
        // future is disabled (never polled) there.
        let die_with_parent = std::env::var("LITESERVER_DIE_WITH_PARENT")
            .map(|v| v == "1")
            .unwrap_or(false);
        #[cfg(unix)]
        let parent_pid = unsafe { libc::getppid() };
        #[cfg(not(unix))]
        let parent_pid = 0i32;

        // Wait for any server to exit or shutdown signal.
        //
        // A startup or serving error must NOT `return Err` directly — that
        // skips the graceful teardown below and leaves the ZMQ worker actors
        // (spawn_blocking loops that exit only when their command channel
        // closes) live. On the Python CLI path the tokio Runtime then drops
        // normally and BlockingPool::shutdown dead-locks waiting for those
        // actors, wedging the process with no error and orphaned workers. The
        // binary path dodges this only because main.rs exits via
        // std::process::exit(1). Capture the error and fall through to the same
        // teardown a normal shutdown runs (it unloads workers, which clears the
        // ZMQ client map in unload_version and lets the actors exit), then
        // return Err at the end.
        //
        // A pre-serving failure (initial model load) already set `server_error`
        // above; no task was spawned, so skip the wait and run the teardown.
        //
        // A listener that exits or fails here did so WHILE SERVING: the other
        // listener must still drain. Record which handles completed so the
        // drain phase never re-polls a finished JoinHandle (that panics).
        let mut http_exited = false;
        let mut grpc_exited = false;
        let mut metrics_exited = false;
        let shutdown_reason = if server_error.is_some() {
            "startup_error".to_string()
        } else {
            tokio::select! {
                _ = loop_stop_rx.changed() => "stop_server".to_string(),
                result = async {
                    match http_handle.as_mut() {
                        Some(h) => h.await,
                        None => futures::future::pending().await,
                    }
                } => {
                    http_exited = true;
                    match result {
                        Ok(Ok(())) => "http_server_finished".to_string(),
                        Ok(Err(e)) => { server_error = Some(e); "http_server_error".to_string() }
                        Err(e) => {
                            server_error = Some(AppError::Internal(format!("HTTP task panicked: {}", e)));
                            "http_server_panic".to_string()
                        }
                    }
                }
                result = async {
                    match metrics_handle.as_mut() {
                        Some(h) => h.await,
                        None => futures::future::pending().await,
                    }
                } => {
                    metrics_exited = true;
                    match result {
                        Ok(Ok(())) => "metrics_server_finished".to_string(),
                        Ok(Err(e)) => { server_error = Some(e); "metrics_server_error".to_string() }
                        Err(e) => {
                            server_error = Some(AppError::Internal(format!("Metrics task panicked: {}", e)));
                            "metrics_server_panic".to_string()
                        }
                    }
                }
                result = async {
                    match grpc_handle.as_mut() {
                        Some(h) => h.await,
                        None => futures::future::pending().await,
                    }
                } => {
                    grpc_exited = true;
                    match result {
                        Ok(Ok(())) => "grpc_server_finished".to_string(),
                        Ok(Err(e)) => { server_error = Some(e); "grpc_server_error".to_string() }
                        Err(e) => {
                            server_error = Some(AppError::Internal(format!("gRPC task panicked: {}", e)));
                            "grpc_server_panic".to_string()
                        }
                    }
                }
                _ = &mut shutdown_sig => "shutdown_signal".to_string(),
                _ = parent_died(parent_pid), if die_with_parent => "parent_died".to_string(),
            }
        };

        // Completed handles are never polled again: the drain phase awaits only
        // the listeners still running. A finished handle is dropped here.
        if http_exited {
            http_handle = None;
        }
        if grpc_exited {
            grpc_handle = None;
        }
        if metrics_exited {
            metrics_handle = None;
        }

        info!("{} received, starting graceful shutdown", shutdown_reason);

        // A second shutdown event during teardown force-quits. The first
        // signal future has already resolved (tokio's registry swallows
        // repeats into a resolved future — a wedged teardown would otherwise
        // leave SIGKILL / taskkill as the only way out, e.g. a hung
        // on_model_unload before workers ever get the stop message). A
        // startup-load failure reaches this common path too and arms the same
        // watcher; its first signal during teardown is the repeat.
        arm_force_quit_watcher();

        // Fire ServerEnd callbacks with the same resolved ports ServerStart
        // reported. A pre-serving failure never fired ServerStart, so it must
        // not fire ServerEnd either.
        if serving {
            self.callback_runner
                .on_server_end(&ServerContext {
                    http_port: resolved_ports.http,
                    grpc_port: resolved_ports.grpc,
                    metrics_port: resolved_ports.metrics,
                })
                .await;
        }

        // Mark shutdown start for pending request tracking
        shutdown_state.mark_start();

        // Fail health fast so the LB stops sending new traffic before
        // the drain window — /livez, /readyz return 503 (HTTP draining flag) and
        // the gRPC overall Health service goes NOT_SERVING (mark_draining pushes
        // immediately rather than waiting for the next coordinator tick).
        draining.store(true, Ordering::Relaxed);
        prometheus::set_draining(true);
        self.worker_manager.mark_draining().await;

        // Abort background tasks (the serving tasks are absent on a pre-serving
        // startup failure).
        if let Some(h) = watcher_handle {
            h.abort();
        }
        if let Some(h) = timeline_handle {
            h.abort();
        }
        if let Some(h) = reload_handle {
            h.abort();
        }
        rate_limit_sweep_handle.abort();
        sequence_sweep_handle.abort();
        staging_reaper_handle.abort();
        if let Some(h) = cert_reloader_handle {
            h.abort();
        }
        if let Some(h) = poller_handle {
            h.abort();
        }

        // Notify HTTP and gRPC servers to start graceful shutdown (drain in
        // parallel). gRPC stops accepting new streams and sends GOAWAY; HTTP
        // stops accepting new connections. The
        // draining flag set above also fails readyz/livez + gRPC health so the
        // LB stops sending new traffic during the drain window.
        let _ = http_shutdown_tx.send(());
        let _ = grpc_shutdown_tx.send(());

        // Spawn periodic shutdown status logger. Streams bypass the request
        // queue (their pending count drops once headers are sent), so the
        // logger counts them separately via the queue's per-slot counters —
        // otherwise a shutdown draining only long streams would report
        // "all requests drained" while they are still open.
        let state_for_monitor = shutdown_state.clone();
        let queue_for_monitor = self.inference_queue.clone();
        let monitor_graceful = self.config.server.graceful_timeout;
        let monitor_handle = tokio::spawn(async move {
            let mut tick = interval(Duration::from_secs(2));
            loop {
                tick.tick().await;
                let pending = state_for_monitor.pending();
                let streams = queue_for_monitor.total_stream_inflight();
                if pending == 0 && streams == 0 {
                    let elapsed = state_for_monitor
                        .elapsed()
                        .map(|d| d.as_secs())
                        .unwrap_or(0);
                    info!("Graceful shutdown: all requests drained after {}s", elapsed);
                    break;
                }
                let elapsed = state_for_monitor
                    .elapsed()
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                info!(
                    "Graceful shutdown: {} in-flight ({} streams) after {}s (timeout {}s)",
                    pending, streams, elapsed, monitor_graceful
                );
            }
        });

        // Drain HTTP and gRPC in parallel, each bounded by graceful_timeout;
        // anything still running after the grace window is force-aborted below.
        //
        // A pre-serving failure never served, so nothing drains. A listener
        // that failed or finished while serving must not be awaited again
        // ("JoinHandle polled after completion"); the surviving listener still
        // drains so in-flight work on it is not cut off.
        let plan = drain_plan(serving, http_handle.is_none(), grpc_handle.is_none());
        let graceful_timeout = Duration::from_secs_f32(self.config.server.graceful_timeout);
        if plan.drain {
            let http_fut = async {
                if plan.await_http {
                    if let Some(h) = http_handle.as_mut() {
                        match tokio::time::timeout(graceful_timeout, h).await {
                            Ok(Ok(Ok(()))) => info!("HTTP server shut down gracefully"),
                            Ok(Ok(Err(e))) => error!("HTTP server error during shutdown: {}", e),
                            Ok(Err(e)) => error!("HTTP task panicked during shutdown: {}", e),
                            Err(_) => warn!(
                                "HTTP server graceful shutdown timed out after {}s ({} requests still pending)",
                                self.config.server.graceful_timeout,
                                shutdown_state.pending()
                            ),
                        }
                    }
                }
            };
            let grpc_fut = async {
                if plan.await_grpc {
                    if let Some(h) = grpc_handle.as_mut() {
                        match tokio::time::timeout(graceful_timeout, h).await {
                            Ok(Ok(Ok(()))) => info!("gRPC server shut down gracefully"),
                            Ok(Ok(Err(e))) => error!("gRPC server error during shutdown: {}", e),
                            Ok(Err(e)) => error!("gRPC task panicked during shutdown: {}", e),
                            Err(_) => warn!(
                                "gRPC server graceful shutdown timed out after {}s",
                                self.config.server.graceful_timeout
                            ),
                        }
                    }
                }
            };
            // At shutdown, streams bypass the queue, so the connection
            // drain above would otherwise hold them open until the backstop
            // and then hard-cut them. Give them the same negotiated close a
            // rolling recycle gets (client sees a normal stream end), with
            // any survivors evicted on a terminal error frame just before the
            // backstop fires. Runs concurrently with the drain; aborted below
            // once the drain finishes.
            let stream_grace =
                Duration::from_millis(u64::from(self.config.server.shutdown_stream_grace_ms));
            let stream_close_handle = if stream_grace.is_zero() {
                None
            } else {
                Some(tokio::spawn(close_streams_for_shutdown(
                    self.inference_queue.clone(),
                    graceful_timeout,
                    stream_grace,
                )))
            };
            tokio::join!(http_fut, grpc_fut);
            if let Some(h) = stream_close_handle {
                h.abort();
            }
            prometheus::record_shutdown_drain(
                shutdown_state
                    .elapsed()
                    .map(|d| d.as_secs_f64())
                    .unwrap_or(0.0),
            );
        }

        monitor_handle.abort();

        // Force-abort HTTP/gRPC if the grace window expired mid-drain.
        if let Some(h) = http_handle {
            h.abort();
        }
        if let Some(h) = grpc_handle {
            h.abort();
        }

        // Flush OTel traces/metrics before reaping workers. The provider is
        // NOT shut down: an in-process re-serve reuses the subscriber and its
        // OTel layer, which stays bound to this provider. The flush runs on a
        // blocking thread with a timeout cap so a slow collector cannot stall
        // the graceful-shutdown window (avoids the Drop-timeout deadlock in
        // opentelemetry-rust #2715).
        crate::telemetry::flush().await;

        // cache_registry: snapshot strategy + active-version pins before
        // worker_manager.shutdown() unloads everything (registry.remove empties
        // the version table). A failure here must never block shutdown. Skip it
        // when serving never started (a partial load must not overwrite the
        // snapshot).
        if serving && self.config.server.cache_registry {
            let repo_path = crate::config::resolve_repo_path(&self.config.model_repository.path);
            if let Err(e) = crate::registry::cache::save(&self.registry, &repo_path).await {
                warn!("registry cache snapshot failed: {e}");
            }
        }

        self.worker_manager.shutdown().await;

        // Abort metrics last (no graceful protocol): keeping the endpoint
        // alive through the drain and worker teardown lets a final scrape
        // observe the shutdown counters (evicted/closed streams) instead of
        // racing the abrupt abort that used to follow the HTTP drain.
        if let Some(h) = metrics_handle {
            h.abort();
        }

        // Surface a captured startup error now that the teardown above has
        // released the worker/ZMQ resources (so the Runtime can drop cleanly on
        // the Python CLI path instead of dead-locking on live ZMQ actors).
        if let Some(e) = server_error {
            return Err(e);
        }
        Ok(())
    }

    /// Check if any loaded model has hot_reload enabled.
    fn registry_has_hot_reload_models(&self) -> bool {
        self.registry
            .list_loaded()
            .iter()
            .any(|(_, _, mv)| mv.config.hot_reload)
    }

    async fn load_initial_models(
        &self,
    ) -> Result<HashSet<(PathBuf, std::time::SystemTime)>, AppError> {
        let repo_path = crate::config::resolve_repo_path(&self.config.model_repository.path);
        let orch = &self.config.orchestration;

        // cache_registry: restore strategy + active-version pins from the on-disk
        // snapshot BEFORE the config-strategy loop, so config wins for strategy
        // and reconcile's default_version branch can still override the pin. The
        // version table is intentionally not restored (see registry::cache).
        if self.config.server.cache_registry {
            let restored = crate::registry::cache::restore(&self.registry, &repo_path).await;
            if restored > 0 {
                info!(restored, "restored model strategies from registry cache");
            }
        }

        // Apply strategies to registry
        for strategy in &orch.models {
            self.registry.set_strategy(&strategy.name, strategy)?;
        }

        let mut seen_lma = HashSet::new();
        reconcile_models(
            &repo_path,
            orch,
            &self.worker_manager,
            &self.registry,
            &self.config.model_defaults,
            &self.config.tunables,
            &mut seen_lma,
        )
        .await;

        Ok(seen_lma)
    }
}

/// Outcome of the initial model-load race. Extracted so the failure branch is
/// unit-testable: a load error must become the captured `server_error` that
/// drives the shared teardown, never an early return that skips it.
enum StartupLoad<T> {
    Done(T),
    Failed(AppError),
}

impl<T> StartupLoad<T> {
    fn from_result(result: Result<T, AppError>) -> Self {
        match result {
            Ok(value) => Self::Done(value),
            Err(error) => Self::Failed(error),
        }
    }
}

/// How the shared teardown treats the listeners after the main select.
///
/// A pre-serving failure never served, so it must not drain. A listener whose
/// handle already completed (clean finish or a runtime error) must not be
/// awaited a second time; the listener still running drains normally so its
/// in-flight work is not cut off by the backstop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DrainPlan {
    drain: bool,
    await_http: bool,
    await_grpc: bool,
}

fn drain_plan(serving: bool, http_done: bool, grpc_done: bool) -> DrainPlan {
    DrainPlan {
        drain: serving,
        await_http: serving && !http_done,
        await_grpc: serving && !grpc_done,
    }
}

/// Shutdown stream closer: near the end of the drain window, ask every
/// in-flight stream (across all versions) to wrap up within `grace` — the
/// same negotiated close a rolling recycle performs, so cooperative clients
/// end with a normal stream Done instead of a dropped connection at the
/// backstop. Streams still open after the grace window are evicted with a
/// client-visible terminal error.
///
/// Timing: the cancel fires `grace + margin` before the drain backstop so
/// wrap-up output and the eviction frame land while the connections are
/// still being drained (the HTTP/gRPC drain only force-aborts AT `window`).
async fn close_streams_for_shutdown(queue: Arc<InferenceQueue>, window: Duration, grace: Duration) {
    const BACKSTOP_MARGIN: Duration = Duration::from_millis(500);
    let fire_after = window.saturating_sub(grace).saturating_sub(BACKSTOP_MARGIN);
    tokio::time::sleep(fire_after).await;
    let asked = queue.graceful_cancel_all_streams("shutdown", grace.as_millis() as u32);
    if asked.is_empty() {
        return;
    }
    info!(
        "Graceful shutdown: {} in-flight stream(s) asked to wrap up (grace {}ms)",
        asked.iter().map(|(_, _, n)| n).sum::<usize>(),
        grace.as_millis()
    );
    let wait = async {
        while queue.total_stream_inflight() > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let _ = tokio::time::timeout(grace, wait).await;
    let evicted = queue.fail_all_streams("server shutting down: evicting in-flight streams");
    for (model, version, n) in &evicted {
        warn!(
            model = %model, version = %version, evicted = n,
            "Shutdown stream grace elapsed; evicting in-flight streams"
        );
        prometheus::record_shutdown_streams_evicted(model, version, *n as u64);
    }
    // asked − evicted per version = streams that closed cleanly in the window.
    for (model, version, n) in &asked {
        let evicted_n = evicted
            .iter()
            .find(|(m, v, _)| m == model && v == version)
            .map(|(_, _, n)| *n)
            .unwrap_or(0);
        let closed = n.saturating_sub(evicted_n);
        if closed > 0 {
            prometheus::record_shutdown_streams_closed(model, version, closed as u64);
        }
    }
}

/// Reset process-global gauges for a fresh serve().
///
/// `DRAINING` is a process-global Prometheus gauge set at the start of every
/// teardown. Without this, a serve/stop/serve cycle kept reporting
/// `liteserver_draining 1` (and failing health) for the new run.
fn reset_startup_gauges() {
    prometheus::set_draining(false);
}

/// Decide whether a shutdown event force-quits the process.
///
/// The event that starts teardown is graceful; only a repeat event while
/// teardown is already running forces an exit. `teardown_started` encodes the
/// phase so one helper covers both — `false` models the first event (no
/// force), `true` a repeat (force). Every production teardown site arms it with
/// `true`: the trigger (signal, stop, or startup failure) has already started
/// teardown, so the next event is the repeat.
///
/// Events are injected so tests can drive the decision through channels
/// instead of signals and never call `process::exit`.
async fn force_quit_decision(
    events: Vec<Pin<Box<dyn Future<Output = ()> + Send>>>,
    teardown_started: bool,
) -> bool {
    first_event(events).await;
    teardown_started
}

/// Arm the force-quit watcher for a teardown path.
///
/// Without it, teardown paths that never reach the main select! would leave
/// SIGINT/SIGTERM unhandled until SIGKILL if the teardown wedged (e.g. a hung
/// worker unload). The watcher subscribes to the signal set fresh because the
/// signal futures consumed by the startup race are one-shot.
fn arm_force_quit_watcher() {
    tokio::spawn(async {
        if force_quit_decision(shutdown_events(), true).await {
            warn!("shutdown event received during teardown; forcing exit");
            std::process::exit(130);
        }
    });
}

async fn shutdown_signal() {
    first_event(shutdown_events()).await;
    info!("signal received, starting graceful shutdown");
}

/// Resolve when the first of the given one-shot event futures completes.
/// Shared by the initial shutdown listener and the second-signal force-quit
/// watcher so each platform defines its event set exactly once and every
/// waiter subscribes to each event exactly once.
async fn first_event(events: Vec<Pin<Box<dyn Future<Output = ()> + Send>>>) {
    // The event set is never empty (each platform defines at least one), so
    // select_all's empty-input panic cannot trigger.
    futures::future::select_all(events).await;
}

/// The events that request a graceful shutdown on this platform. Defined
/// once so the startup listener and the force-quit watcher cannot drift.
/// Failing to install a handler means the process cannot be stopped
/// gracefully, so aborting is the deliberate fail-safe at either call site.
#[allow(clippy::expect_used)]
#[cfg(unix)]
fn shutdown_events() -> Vec<Pin<Box<dyn Future<Output = ()> + Send>>> {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };
    vec![Box::pin(ctrl_c), Box::pin(terminate)]
}

// Windows has no SIGTERM; the console control events that request process
// teardown are CTRL_C, CTRL_CLOSE (console window closing) and CTRL_SHUTDOWN
// (system shutdown, delivered to services). Without the latter two the
// default handler terminates the process without running the graceful drain.
// Not executed by the host test suite (compiled on Windows only).
#[allow(clippy::expect_used)]
#[cfg(windows)]
fn shutdown_events() -> Vec<Pin<Box<dyn Future<Output = ()> + Send>>> {
    let ctrl_c = async {
        signal::windows::ctrl_c()
            .expect("failed to install Ctrl+C handler")
            .recv()
            .await;
    };
    let ctrl_close = async {
        signal::windows::ctrl_close()
            .expect("failed to install Ctrl+Close handler")
            .recv()
            .await;
    };
    let ctrl_shutdown = async {
        signal::windows::ctrl_shutdown()
            .expect("failed to install Ctrl+Shutdown handler")
            .recv()
            .await;
    };
    vec![
        Box::pin(ctrl_c),
        Box::pin(ctrl_close),
        Box::pin(ctrl_shutdown),
    ]
}

/// Resolve once this process is reparented — i.e. its original parent died.
/// Polls `getppid` at 1Hz: one trivial syscall in a standalone task, never on
/// the inference hot path. Used only when `LITESERVER_DIE_WITH_PARENT` is set
/// (test-only), so production never polls this.
// `getppid` is signal-free and has no failure mode; it is read only by the
// opt-in (test-only) die-with-parent watchdog.
#[allow(unsafe_code)]
async fn parent_died(parent_pid: i32) {
    #[cfg(unix)]
    {
        // Race closure: if the parent died during our fork→exec→run startup
        // (before we could capture its real pid), getppid() is already 1 and a
        // naive "getppid() != parent_pid" watcher would never fire. Treat
        // already-orphaned (captured ppid 1) as "parent dead" → exit now.
        // (ppid 0 means we ourselves are init — no parent to watch; the loop's
        // `getppid() != 0` is always false, correctly never firing.)
        if parent_pid == 1 {
            return;
        }
        loop {
            if unsafe { libc::getppid() } != parent_pid {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    #[cfg(not(unix))]
    {
        // No portable parent-death signal on Windows; the flag is test-only
        // (unix), so this branch is effectively unused. Never resolve.
        let _ = parent_pid;
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use super::{
        drain_plan, first_event, force_quit_decision, reset_startup_gauges, DrainPlan, LiteServer,
        StartupLoad, EARLY_STARTUP_ABORTS,
    };
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    /// `liteserver_draining` is process-global and was only ever set, never
    /// cleared: a serve/stop/serve cycle kept reporting draining (and failing
    /// health) for the fresh run. Startup must clear it.
    #[test]
    #[serial_test::serial(server_startup_teardown)]
    fn startup_clears_a_stale_draining_gauge() {
        crate::metrics::prometheus::set_draining(true);
        reset_startup_gauges();
        assert_eq!(
            crate::metrics::prometheus::DRAINING.get(),
            0,
            "startup must clear the previous serve's draining gauge"
        );
    }

    /// The event that starts teardown is graceful; only a repeat event while
    /// teardown is already running force-quits. Driving the helper through a
    /// channel keeps the test off `process::exit`.
    #[tokio::test]
    async fn first_shutdown_event_is_graceful_and_the_second_forces_quit() {
        use std::future::Future;
        use std::pin::Pin;
        use tokio::sync::watch;

        type Events = Vec<Pin<Box<dyn Future<Output = ()> + Send>>>;
        fn once(rx: &watch::Receiver<u64>) -> Events {
            let mut rx = rx.clone();
            vec![Box::pin(async move {
                let _ = rx.changed().await;
            })]
        }

        let (tx, mut rx) = watch::channel(0_u64);

        let mut first = tokio::spawn(force_quit_decision(once(&rx), false));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut first)
                .await
                .is_err(),
            "no decision before a shutdown event arrives"
        );
        tx.send(1).unwrap();
        assert!(
            !first.await.unwrap(),
            "the first event starts graceful teardown, never a force-quit"
        );

        // Advance the test's own view past the first event so the second
        // receiver waits for the next one instead of the stored value.
        rx.changed().await.unwrap();
        let mut second = tokio::spawn(force_quit_decision(once(&rx), true));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut second)
                .await
                .is_err(),
            "the repeat decision waits for a second event"
        );
        tx.send(2).unwrap();
        assert!(
            second.await.unwrap(),
            "a repeat event during teardown must force exit"
        );
    }

    // The platform event sets (signal::unix / signal::windows) exist only on
    // their own OS, so the Windows runtime path is not executed by these
    // host tests; what is shared — and tested here — is the fan-in.

    #[tokio::test]
    async fn first_event_resolves_when_a_later_future_completes() {
        let never = std::future::pending::<()>();
        let done = std::future::ready(());
        first_event(vec![Box::pin(never), Box::pin(done)]).await;
    }

    #[tokio::test(start_paused = true)]
    async fn first_event_resolves_on_the_earliest_completion() {
        let slow = async { tokio::time::sleep(Duration::from_secs(60)).await };
        let fast = async { tokio::time::sleep(Duration::from_millis(1)).await };
        first_event(vec![Box::pin(slow), Box::pin(fast)]).await;
    }

    #[tokio::test]
    async fn first_event_stays_pending_while_no_event_fires() {
        let all_pending = first_event(vec![Box::pin(std::future::pending::<()>())]);
        assert!(tokio::time::timeout(Duration::from_millis(20), all_pending)
            .await
            .is_err());
    }

    /// A model-load error must be classified as a startup error (which drives
    /// the shared teardown), never as a completed load that proceeds to serve.
    #[test]
    fn initial_load_failure_is_routed_to_the_startup_error_path() {
        let failed = StartupLoad::<()>::from_result(Err(crate::error::AppError::Validation(
            "identifier cannot be empty".to_string(),
        )));
        match failed {
            StartupLoad::Failed(e) => assert!(e.to_string().contains("identifier")),
            StartupLoad::Done(()) => panic!("a load failure must not look like a completed load"),
        }
        assert!(matches!(
            StartupLoad::from_result(Ok(7_u32)),
            StartupLoad::Done(7)
        ));
    }

    /// Unique temp dir removed on drop (including on panic).
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "lite-server-rt-{tag}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> String {
            self.0.to_string_lossy().into_owned()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Regression: an initial model-load failure must run the shared teardown.
    /// `run` sets the draining flag in that teardown; the old early `?` returned
    /// before it. (The deeper effect — reaping ZMQ worker actors so the Python
    /// runtime can drop — is only observable with live workers; this test
    /// covers the entry into the teardown path.)
    #[tokio::test]
    #[serial_test::serial(server_startup_teardown)]
    async fn initial_load_failure_runs_the_shared_teardown() {
        let dir = TempDir::new("startup-fail");
        let mut config = crate::config::Config::default();
        config.server.host = "127.0.0.1".to_string();
        config.server.http_port = 0;
        config.grpc.enabled = false;
        config.metrics.enabled = false;
        config.model_repository.path = dir.path();
        // An empty model name fails identifier validation inside
        // `load_initial_models` after the listeners are bound.
        config.orchestration.models = vec![crate::config::ModelStrategyConfig {
            name: String::new(),
            ..Default::default()
        }];

        crate::metrics::prometheus::set_draining(false);
        let server = LiteServer::new(config);
        let error = server
            .run(None)
            .await
            .expect_err("a bad initial model load must fail startup");
        assert!(error.to_string().contains("identifier"), "{error}");
        assert_eq!(
            crate::metrics::prometheus::DRAINING.get(),
            1,
            "the startup failure must enter the shared teardown (draining is set there)"
        );
    }

    /// Pre-serving failures must not drain (no listener ever ran), while a
    /// listener that failed or finished AFTER serving started must not be
    /// awaited again but must not stop the surviving listener from draining.
    #[test]
    fn drain_plan_separates_pre_serving_failures_from_serving_listener_exits() {
        assert_eq!(
            drain_plan(false, true, true),
            DrainPlan {
                drain: false,
                await_http: false,
                await_grpc: false,
            },
            "a pre-serving failure has no listener to drain"
        );
        assert_eq!(
            drain_plan(true, false, false),
            DrainPlan {
                drain: true,
                await_http: true,
                await_grpc: true,
            },
            "a normal shutdown drains both listeners"
        );
        assert_eq!(
            drain_plan(true, true, false),
            DrainPlan {
                drain: true,
                await_http: false,
                await_grpc: true,
            },
            "an HTTP runtime error must not re-await HTTP; gRPC still drains"
        );
        assert_eq!(
            drain_plan(true, false, true),
            DrainPlan {
                drain: true,
                await_http: true,
                await_grpc: false,
            },
            "a gRPC runtime error (or disabled gRPC) leaves only HTTP to drain"
        );
    }

    /// Invalid TLS material fails after telemetry init but before serving.
    /// That early return used to bypass the cleanup the bind-failure path
    /// runs (force-quit watcher + telemetry flush + worker reap).
    #[tokio::test]
    #[serial_test::serial(server_startup_teardown)]
    async fn invalid_tls_pem_runs_the_early_startup_cleanup() {
        let dir = TempDir::new("tls-fail");
        let cert = dir.0.join("cert.pem");
        let key = dir.0.join("key.pem");
        std::fs::write(&cert, b"not a certificate").unwrap();
        std::fs::write(&key, b"not a private key").unwrap();

        let mut config = crate::config::Config::default();
        config.server.host = "127.0.0.1".to_string();
        config.server.http_port = 0;
        config.grpc.enabled = false;
        config.metrics.enabled = false;
        config.model_repository.path = dir.path();
        config.server.tls_cert_path = Some(cert.to_string_lossy().into_owned());
        config.server.tls_key_path = Some(key.to_string_lossy().into_owned());

        let before = EARLY_STARTUP_ABORTS.load(Ordering::SeqCst);
        let server = LiteServer::new(config);
        let error = server
            .run(None)
            .await
            .expect_err("invalid TLS material must fail startup");
        assert!(error.to_string().contains("TLS"), "{error}");
        assert!(
            EARLY_STARTUP_ABORTS.load(Ordering::SeqCst) > before,
            "the early-startup cleanup must run before the TLS error returns"
        );
    }
}
