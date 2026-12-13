// Inline tests drive real processes and signals; production FFI sites carry
// their own `#[allow(unsafe_code)]` with a safety argument.
#![cfg_attr(test, allow(unsafe_code))]

pub use engine::access_control;
pub use transport_http::admission;
pub mod app;
pub use engine::application;
pub use engine::audit;
pub use engine::callback;
pub use engine::client_ip;
pub use engine::config;
pub use engine::deadline;
pub use engine::domain;
pub use ids;
/// Ensemble orchestration plus the gRPC metadata adapters that lived here
/// before the workspace split.
pub mod ensemble {
    pub use engine::ensemble::*;
    pub use transport_grpc::grpc::ensemble_meta::{dag_selector_from_grpc, header_pool_from_grpc};
}
/// Application errors plus the protocol-aware boundary type that moved to the
/// HTTP adapter in the workspace split.
pub mod error {
    pub use engine::error::*;
    pub use transport_http::http::api_error::ProtocolError;
}
/// Crate-root alias for the application error type; `lite_server::error::AppError`
/// stays the canonical path.
pub use engine::error::AppError;
pub use engine::inference_queue;
pub use engine::metrics;
pub use transport_grpc::grpc;
pub use transport_http::http;
pub mod logging;
pub use engine::net;
pub mod preflight;
/// Python interpreter resolution moved to `engine::worker::interpreter`; the
/// module remains so pre-split `lite_server::python` imports keep compiling.
pub mod python {}
pub use engine::registry;
/// Request-context types plus the HTTP middleware that moved to the HTTP
/// adapter in the workspace split.
pub mod request_context {
    pub use engine::request_context::*;
    pub use transport_http::http::context::context_middleware;
}
pub use engine::sequence;
pub use transport_common::log_control;
pub use transport_common::rate_limit;
pub use transport_grpc::proto;
pub use transport_http::protocol;
pub mod server;
pub use engine::streaming;
/// Telemetry helpers plus the gRPC metadata extraction entry point that moved
/// to the gRPC adapter in the workspace split.
pub mod telemetry {
    pub use engine::telemetry::*;
    pub use transport_grpc::grpc::metadata::extract_grpc;
}
#[cfg(feature = "python")]
pub mod test_support;
pub use engine::transport;
pub mod tls;
pub use engine::validation;
pub use engine::worker;

#[cfg(feature = "python")]
use pyo3::prelude::*;
use std::sync::{Mutex, OnceLock};
use tokio::sync::oneshot;
use tracing::info;

/// Process-lifetime owner of the logging writer guards.
///
/// `logging::init` installs the global tracing subscriber once and returns
/// `WorkerGuard`s that own its non-blocking file-writer threads. A second
/// in-process `serve()` reuses that subscriber (`logging::init` returns a noop
/// guard), so letting the first serve's guard drop when `run_server` returns
/// leaves the live subscriber writing to closed writers — every log line of
/// the second run silently vanishes. Keep the first real guard for the process;
/// a re-serve's noop guard must never replace it.
static SERVE_LOG_GUARD: OnceLock<Mutex<Option<logging::LogGuard>>> = OnceLock::new();

/// Store `guard` unless a guard is already held, returning whether this call
/// installed it. The first serve stores the real writer guards; later calls
/// see the slot occupied and leave them untouched.
fn retain_log_guard(guard: logging::LogGuard) -> bool {
    let slot = SERVE_LOG_GUARD.get_or_init(|| Mutex::new(None));
    store_once(slot, guard)
}

/// Single-writer store used by [`retain_log_guard`]; generic so the
/// first-call-wins policy is unit-testable without a live subscriber.
fn store_once<T>(slot: &Mutex<Option<T>>, value: T) -> bool {
    let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
    if slot.is_some() {
        return false;
    }
    *slot = Some(value);
    true
}

/// CLI overrides grouped to keep `run_server`'s signature readable
/// (clippy::too_many_arguments). Mirrors the `serve()` pyo3 kwargs.
pub struct ServerOptions {
    pub config: Option<String>,
    pub port: Option<u16>,
    pub host: Option<String>,
    pub model_repo: Option<String>,
    pub threads: Option<usize>,
    pub timeout: Option<f32>,
    pub log_level: Option<String>,
    pub log_format: Option<String>,
    pub log_info_output: Option<String>,
    pub log_error_output: Option<String>,
    pub log_rotation: Option<String>,
    pub metrics_port: Option<u16>,
    pub no_metrics: Option<bool>,
    pub grpc_port: Option<u16>,
    pub no_grpc: Option<bool>,
    pub no_streaming_metrics: Option<bool>,
    pub max_queue_size: Option<usize>,
    pub max_requests: Option<usize>,
    pub max_requests_jitter: Option<usize>,
    pub request_timeout: Option<f32>,
    pub health_check_interval: Option<f32>,
    pub graceful_timeout: Option<f32>,
    pub keepalive_timeout: Option<f32>,
    pub shutdown_stream_grace_ms: Option<u32>,
    pub ejection_error_threshold: Option<usize>,
    pub ejection_timeout: Option<f32>,
    pub ejection_max_percent: Option<usize>,
    pub ejection_max_timeout: Option<f32>,
    pub max_retries: Option<usize>,
    pub startup_timeout: Option<f32>,
    pub health_check_timeout: Option<f32>,
    pub health_check_kill_threshold: Option<usize>,
    pub worker_kill_timeout: Option<f32>,
    pub respawn_max_retries: Option<usize>,
    pub hook_http_timeout: Option<f32>,
}

/// Run the server to completion on a dedicated tokio runtime.
///
/// Returns the concrete [`error::AppError`]: configuration failures arrive as
/// `AppError::Config`, runtime failures keep the `Server error: ...` message
/// the Python CLI surfaces. `anyhow`/boxed errors are a CLI-boundary choice,
/// not part of this library signature.
///
/// # Errors
/// Returns `AppError::Config` when the merged configuration is invalid,
/// `AppError::Io` when a listener cannot bind, and the startup/serve errors
/// of the HTTP, gRPC, and metrics servers (see [`server::LiteServer::run`]).
pub fn run_server(
    opts: ServerOptions,
    shutdown_rx: Option<oneshot::Receiver<()>>,
) -> Result<(), error::AppError> {
    let ServerOptions {
        config,
        port,
        host,
        model_repo,
        threads,
        timeout,
        log_level,
        log_format,
        log_info_output,
        log_error_output,
        log_rotation,
        metrics_port,
        no_metrics,
        grpc_port,
        no_grpc,
        no_streaming_metrics,
        max_queue_size,
        max_requests,
        max_requests_jitter,
        request_timeout,
        health_check_interval,
        graceful_timeout,
        keepalive_timeout,
        shutdown_stream_grace_ms,
        ejection_error_threshold,
        ejection_timeout,
        ejection_max_percent,
        ejection_max_timeout,
        max_retries,
        startup_timeout,
        health_check_timeout,
        health_check_kill_threshold,
        worker_kill_timeout,
        respawn_max_retries,
        hook_http_timeout,
    } = opts;
    let cli_overrides = config::CliOverrides {
        port,
        host,
        model_repo,
        threads,
        timeout,
        log_level,
        log_format,
        log_info_output,
        log_error_output,
        log_rotation,
        grpc_port,
        metrics_port,
        no_grpc: no_grpc == Some(true),
        no_metrics: no_metrics == Some(true),
        no_streaming_metrics: no_streaming_metrics == Some(true),
        graceful_timeout,
        keepalive_timeout,
        shutdown_stream_grace_ms,
        tunables: config::ModelTunables {
            max_queue_size,
            max_requests,
            max_requests_jitter,
            // No CLI flag: tunable via config file / model_defaults only.
            recycle_max_percent: None,
            count_streams_toward_max_requests: None,
            recycle_stream_drain_timeout_secs: None,
            max_concurrent_streams: None,
            recycle_stream_grace_ms: None,
            request_timeout,
            health_check_interval,
            ejection_error_threshold,
            ejection_timeout,
            ejection_max_percent,
            ejection_max_timeout,
            max_retries,
            startup_timeout,
            health_check_timeout,
            health_check_kill_threshold,
            worker_kill_timeout,
            respawn_max_retries,
            hook_http_timeout,
            // Resilience knobs without CLI flags (config.yaml/model_defaults).
            ..Default::default()
        },
    };
    // One resolver owns precedence and validation; a bad float tunable fails
    // here instead of panicking at Duration::from_secs_f* during model load.
    let resolved = config::ResolvedConfig::load(config.as_deref(), &cli_overrides)
        .map_err(|error| error::AppError::Startup(error.to_string()))?;
    let cfg = resolved.config();

    // Build the OTel layer (if enabled + feature) BEFORE logging::init so
    // it is attached in the same subscriber. A re-serve reuses the subscriber
    // installed by the first serve(): building a second OTel layer would be
    // discarded by `logging::init` (its early return) while `telemetry::init`
    // replaced the provider the installed layer is bound to. `telemetry::init`
    // builds its exporters on a process-lifetime runtime, so the reused
    // provider keeps exporting after the first serve's runtime is dropped.
    let rt = build_runtime(cfg.server.threads);
    let otel_layer = if logging::installed() {
        None
    } else {
        telemetry::init(&cfg.telemetry)
    };
    let (log_guard, log_control) = logging::init(
        &cfg.logging.level,
        cfg.logging.format,
        cfg.logging.info_output.as_deref(),
        cfg.logging.error_output.as_deref(),
        &cfg.logging.rotation,
        cfg.logging.max_size,
        cfg.logging.backup_count,
        cfg.logging.hostname_in_log_name,
        otel_layer,
    );
    // Keep the first serve's writer threads alive across a re-serve.
    let _ = retain_log_guard(log_guard);
    // The Python-embedded CLI (`lite-server serve`) reaches this path instead
    // of main.rs; report the same legacy config shapes it does.
    preflight::warn_startup_preflight(cfg);
    info!("Starting lite-server v{}", env!("CARGO_PKG_VERSION"));
    info!("HTTP port: {}", cfg.server.http_port);
    if cfg.metrics.enabled {
        info!("Metrics port: {}", cfg.server.metrics_port);
    } else {
        info!("Metrics: disabled");
    }
    info!("Model repo: {}", cfg.model_repository.path);

    let server = server::LiteServer::from_resolved(resolved)
        .with_cli_overrides(cli_overrides)
        .with_log_control(log_control);

    rt.block_on(async {
        server.run(shutdown_rx).await.map_err(|e| {
            // Keep the "Server error:" prefix the Python CLI surfaces verbatim
            // on startup failure (asserted by the serve lifecycle tests).
            error::AppError::Startup(format!("Server error: {}", e))
        })
    })
}

// Runtime construction happens once at startup; an OS thread/IO-driver failure
// means the process cannot serve and must abort rather than return half-built.
#[allow(clippy::expect_used)]
fn build_runtime(threads: Option<usize>) -> tokio::runtime::Runtime {
    match threads {
        Some(1) => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("failed to build single-threaded tokio runtime"),
        n => {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.enable_all();
            if let Some(t) = n {
                builder.worker_threads(t);
            }
            builder
                .build()
                .expect("failed to build multi-threaded tokio runtime")
        }
    }
}

// ---------------------------------------------------------------------------
// Process-global slot tracking the running serve() instance.
//
// The slot holds the Sender half of a oneshot channel that `stop_server()`
// signals to trigger graceful shutdown, and doubles as the re-entrancy guard:
// an occupied slot means a serve() is running, so a second serve() fails fast
// (before it can race on the bind and wedge the tokio runtime drop on the
// Python CLI path). The slot stays occupied until the serve() thread exits —
// including the drain window after stop_server() — so a stop-then-serve
// sequence cannot overlap two listeners on the same ports.
//
// Each claim carries a unique token; the guard clears only its own token, so
// a stale guard from a finished serve can never clear a newer serve's claim.
// ---------------------------------------------------------------------------
#[cfg_attr(not(feature = "python"), allow(dead_code))]
mod serve_slot {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};
    use tokio::sync::oneshot;

    pub(super) struct Claim {
        token: u64,
        shutdown: Option<oneshot::Sender<()>>,
    }

    static SLOT: OnceLock<Mutex<Option<Claim>>> = OnceLock::new();
    // Monotonic claim identity; wraps only after 2^64 serves.
    static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);

    pub(super) fn slot() -> &'static Mutex<Option<Claim>> {
        SLOT.get_or_init(|| Mutex::new(None))
    }

    /// Guard for one serve() claim. Clears the slot on drop only when the slot
    /// still carries this claim, so a stale guard cannot clear a newer serve.
    pub(crate) struct ServeSlotGuard {
        token: u64,
    }

    impl ServeSlotGuard {
        /// Claim the slot, or return None when another serve() (including one
        /// that is draining after stop_server()) still owns it.
        pub(crate) fn claim(shutdown: oneshot::Sender<()>) -> Option<Self> {
            let mut slot = slot().lock().unwrap_or_else(|e| e.into_inner());
            if slot.is_some() {
                return None;
            }
            let token = NEXT_TOKEN.fetch_add(1, Ordering::Relaxed);
            *slot = Some(Claim {
                token,
                shutdown: Some(shutdown),
            });
            Some(Self { token })
        }
    }

    impl Drop for ServeSlotGuard {
        fn drop(&mut self) {
            // Recover from a poisoned mutex (mirrors ShutdownState) so a panic
            // while the slot was held does not wedge every later serve()
            // behind a claim that can never be cleared.
            let mut slot = slot().lock().unwrap_or_else(|e| e.into_inner());
            if slot.as_ref().is_some_and(|claim| claim.token == self.token) {
                *slot = None;
            }
        }
    }

    /// Signal the live serve() without releasing its claim: the slot stays
    /// occupied through the drain window so a second serve() cannot overlap
    /// the first on the same ports. Returns whether a live sender existed.
    pub(crate) fn signal() -> bool {
        let mut slot = slot().lock().unwrap_or_else(|e| e.into_inner());
        let Some(claim) = slot.as_mut() else {
            return false;
        };
        match claim.shutdown.take() {
            Some(tx) => {
                let _ = tx.send(());
                true
            }
            None => false,
        }
    }
}

#[cfg(test)]
mod serve_slot_tests {
    use super::serve_slot::{signal, ServeSlotGuard};
    use tokio::sync::oneshot;

    /// Reset between tests; these exercise one process-global slot.
    fn reset() {
        let mut slot = super::serve_slot::slot()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *slot = None;
        drop(slot);
        // A test deliberately poisons the mutex; clear the flag so it cannot
        // leak into the next test in this group.
        super::serve_slot::slot().clear_poison();
    }

    #[test]
    #[serial_test::serial(serve_slot)]
    fn drop_recovers_a_poisoned_slot_and_clears_the_claim() {
        reset();
        let (tx, _rx) = oneshot::channel();
        let guard = ServeSlotGuard::claim(tx).expect("claim");

        // Poison the process-global slot mutex: the helper thread panics
        // while holding the lock, exactly the failure Drop must survive.
        let poisoned = std::thread::spawn(|| {
            let _held = super::serve_slot::slot().lock().expect("lock");
            panic!("poison the serve slot");
        })
        .join();
        assert!(poisoned.is_err(), "the helper thread must panic");
        assert!(
            super::serve_slot::slot().is_poisoned(),
            "precondition: the slot mutex is poisoned"
        );

        // Dropping the guard must recover the poisoned lock and clear the
        // matching claim, or every later serve() reports "already running".
        drop(guard);
        let (after, _rx_after) = oneshot::channel();
        assert!(
            ServeSlotGuard::claim(after).is_some(),
            "a guard dropped after poisoning must release the slot"
        );
    }

    #[test]
    #[serial_test::serial(serve_slot)]
    fn claim_rejects_a_second_serve_while_held() {
        reset();
        let (tx, _rx) = oneshot::channel();
        let guard = ServeSlotGuard::claim(tx).expect("first claim succeeds");
        let (tx2, _rx2) = oneshot::channel();
        assert!(
            ServeSlotGuard::claim(tx2).is_none(),
            "a second serve must be rejected while the first holds the slot"
        );
        drop(guard);
        let (tx3, _rx3) = oneshot::channel();
        assert!(
            ServeSlotGuard::claim(tx3).is_some(),
            "a finished serve must release the slot"
        );
    }

    #[test]
    #[serial_test::serial(serve_slot)]
    fn signal_keeps_the_slot_claimed_until_the_serve_guard_drops() {
        reset();
        let (tx, mut rx) = oneshot::channel();
        let guard = ServeSlotGuard::claim(tx).expect("claim");
        assert!(signal(), "a live claim must be signalled");
        assert!(rx.try_recv().is_ok(), "the stop trigger must fire");
        assert!(!signal(), "a second stop must report no live claim");

        // While the first serve drains, a second serve must not be admitted.
        let (tx2, _rx2) = oneshot::channel();
        assert!(
            ServeSlotGuard::claim(tx2).is_none(),
            "the slot must stay occupied through the drain window"
        );

        drop(guard);
        let (tx3, _rx3) = oneshot::channel();
        assert!(
            ServeSlotGuard::claim(tx3).is_some(),
            "the slot frees only after the serving thread exits"
        );
    }

    #[test]
    #[serial_test::serial(serve_slot)]
    fn stale_guard_does_not_clear_a_newer_claim() {
        reset();
        let (tx, _rx) = oneshot::channel();
        let stale = ServeSlotGuard::claim(tx).expect("claim");

        // Simulate the slot being released out from under the first serve and
        // a newer serve claiming its own token.
        reset();
        let (tx2, _rx2) = oneshot::channel();
        let newer = ServeSlotGuard::claim(tx2).expect("second claim");

        drop(stale);
        let (tx3, _rx3) = oneshot::channel();
        assert!(
            ServeSlotGuard::claim(tx3).is_none(),
            "a stale guard must not clear a newer serve's claim"
        );
        assert!(
            signal(),
            "the newer serve must still be stoppable after a stale guard drops"
        );
        drop(newer);
    }
}

#[cfg(test)]
mod log_guard_tests {
    use super::store_once;
    use std::sync::Mutex;

    /// A serve/stop/serve cycle reaches the storage helper twice. The first
    /// call holds the real writer guards (they own the non-blocking file
    /// sinks); the re-serve call must never replace them, or the installed
    /// subscriber is left writing to a closed writer.
    #[test]
    #[serial_test::serial(serve_log_guard)]
    fn a_second_retain_does_not_replace_the_first_guard() {
        let slot = Mutex::new(None);
        assert!(
            store_once(&slot, 7_u32),
            "the first serve must install its guard"
        );
        assert!(
            !store_once(&slot, 8_u32),
            "a re-serve must not replace the live guard"
        );
        assert_eq!(
            *slot.lock().unwrap(),
            Some(7),
            "the original guard must stay in the slot"
        );
    }
}

/// Run the server, blocking the calling thread until shutdown.
///
/// The server runs on a dedicated OS thread (`lite-server-main`) with the GIL
/// released via `py.allow_threads`, so other Python threads progress while the
/// embedding application is blocked here. The tokio runtime lives entirely on
/// that thread, never on the CPython main thread; the inference hot path never
/// touches the GIL (inference runs in separate Python worker processes over
/// ZMQ).
///
/// Shutdown:
///   * A signal (SIGINT/SIGTERM) drives graceful shutdown, after which `serve`
///     returns and a `KeyboardInterrupt` propagates — embedders should wrap the
///     call in `try/except KeyboardInterrupt` (the CLI already does).
///   * For programmatic stop from another thread, call `stop_server()`.
///
/// Re-entrant calls (a second `serve` while one is running) fail fast with
/// `RuntimeError("...already running...")`.
#[cfg(feature = "python")]
#[pyfunction]
#[pyo3(signature = (
    config=None,
    port=None,
    host=None,
    model_repo=None,
    threads=None,
    timeout=None,
    log_level=None,
    log_format=None,
    log_info_output=None,
    log_error_output=None,
    log_rotation=None,
    metrics_port=None,
    no_metrics=None,
    grpc_port=None,
    no_grpc=None,
    no_streaming_metrics=None,
    max_queue_size=None,
    max_requests=None,
    max_requests_jitter=None,
    request_timeout=None,
    health_check_interval=None,
    graceful_timeout=None,
    keepalive_timeout=None,
    shutdown_stream_grace_ms=None,
    ejection_error_threshold=None,
    ejection_timeout=None,
    ejection_max_percent=None,
    ejection_max_timeout=None,
    max_retries=None,
    startup_timeout=None,
    health_check_timeout=None,
    health_check_kill_threshold=None,
    worker_kill_timeout=None,
    respawn_max_retries=None,
    hook_http_timeout=None,
))]
#[allow(clippy::too_many_arguments)] // CLI-arg bundle; a struct would only rewrap the pyfunction signature
fn serve(
    config: Option<String>,
    port: Option<u16>,
    host: Option<String>,
    model_repo: Option<String>,
    threads: Option<usize>,
    timeout: Option<f32>,
    log_level: Option<String>,
    log_format: Option<String>,
    log_info_output: Option<String>,
    log_error_output: Option<String>,
    log_rotation: Option<String>,
    metrics_port: Option<u16>,
    no_metrics: Option<bool>,
    grpc_port: Option<u16>,
    no_grpc: Option<bool>,
    no_streaming_metrics: Option<bool>,
    max_queue_size: Option<usize>,
    max_requests: Option<usize>,
    max_requests_jitter: Option<usize>,
    request_timeout: Option<f32>,
    health_check_interval: Option<f32>,
    graceful_timeout: Option<f32>,
    keepalive_timeout: Option<f32>,
    shutdown_stream_grace_ms: Option<u32>,
    ejection_error_threshold: Option<usize>,
    ejection_timeout: Option<f32>,
    ejection_max_percent: Option<usize>,
    ejection_max_timeout: Option<f32>,
    max_retries: Option<usize>,
    startup_timeout: Option<f32>,
    health_check_timeout: Option<f32>,
    health_check_kill_threshold: Option<usize>,
    worker_kill_timeout: Option<f32>,
    respawn_max_retries: Option<usize>,
    hook_http_timeout: Option<f32>,
) -> PyResult<()> {
    // Re-entrancy guard + stop trigger. Claim the process-global slot before
    // anything that could wedge: a second serve() racing on the bind deadlocks
    // the tokio runtime drop on this Python CLI path. The slot stays claimed
    // through the drain window; the guard releases it when this serve() exits.
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let Some(_guard) = serve_slot::ServeSlotGuard::claim(shutdown_tx) else {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "lite-server is already running; call stop_server() or wait for the running instance to finish",
        ));
    };

    // The tokio runtime runs on a dedicated OS thread; the calling (Python)
    // thread blocks here in join() with the GIL released.
    pyo3::Python::attach(|py| {
        py.detach(|| {
            std::thread::Builder::new()
                .name("lite-server-main".into())
                .spawn(move || {
                    run_server(
                        ServerOptions {
                            config,
                            port,
                            host,
                            model_repo,
                            threads,
                            timeout,
                            log_level,
                            log_format,
                            log_info_output,
                            log_error_output,
                            log_rotation,
                            metrics_port,
                            no_metrics,
                            grpc_port,
                            no_grpc,
                            no_streaming_metrics,
                            max_queue_size,
                            max_requests,
                            max_requests_jitter,
                            request_timeout,
                            health_check_interval,
                            graceful_timeout,
                            keepalive_timeout,
                            shutdown_stream_grace_ms,
                            ejection_error_threshold,
                            ejection_timeout,
                            ejection_max_percent,
                            ejection_max_timeout,
                            max_retries,
                            startup_timeout,
                            health_check_timeout,
                            health_check_kill_threshold,
                            worker_kill_timeout,
                            respawn_max_retries,
                            hook_http_timeout,
                        },
                        Some(shutdown_rx),
                    )
                })
                .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?
                .join()
                .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("server thread panicked"))?
                .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))
        })
    })
}

/// Trigger graceful shutdown of the running `serve()` and return immediately
/// (non-blocking). Returns `True` if a running server was signaled, `False` if
/// no `serve()` is currently running (idempotent — does not raise).
///
/// Must be called from a DIFFERENT thread than the one blocked in `serve()`;
/// the caller is responsible for joining the `serve` thread. Typical embed:
/// `t = threading.Thread(target=serve, ...); t.start(); ...; stop_server();
/// t.join()`.
#[cfg(feature = "python")]
#[pyfunction]
fn stop_server() -> bool {
    serve_slot::signal()
}

/// Validate a server config file with the same serde path used at startup,
/// so `config-check` rejects anything `serve --config` would reject.
#[cfg(feature = "python")]
#[pyfunction]
fn validate_server_config(path: &str) -> PyResult<()> {
    crate::config::load_config(path)
        .map(|_| ())
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}

/// Validate a per-model config file (model repo `config.yaml`) with the same
/// serde path used when the server loads a model.
#[cfg(feature = "python")]
#[pyfunction]
fn validate_model_config(path: &str) -> PyResult<()> {
    crate::config::load_model_config(std::path::Path::new(path))
        .map(|_| ())
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}

#[cfg(feature = "python")]
#[pymodule]
fn _lite_server(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(serve, m)?)?;
    m.add_function(wrap_pyfunction!(stop_server, m)?)?;
    m.add_function(wrap_pyfunction!(validate_server_config, m)?)?;
    m.add_function(wrap_pyfunction!(validate_model_config, m)?)?;
    m.add_function(wrap_pyfunction!(test_support::validate_identifier, m)?)?;
    m.add_class::<test_support::PyModelRegistry>()?;
    Ok(())
}
