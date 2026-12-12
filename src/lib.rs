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
#[cfg(feature = "python")]
use std::sync::{Mutex, OnceLock};
use tokio::sync::oneshot;
use tracing::info;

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
    // it is attached in the same subscriber. No runtime context needed — the 0.30
    // BatchSpanProcessor runs on its own dedicated thread (opentelemetry-rust #2715
    // decoupled). Returns None (zero overhead) when telemetry is off.
    // The OTLP exporter is built with tonic connect_lazy, which spawns a
    // background task on the current reactor: build the runtime first and call
    // init inside its context (enter, not block_on).
    let rt = build_runtime(cfg.server.threads);
    let otel_layer = {
        let _rt_guard = rt.enter();
        telemetry::init(&cfg.telemetry)
    };
    let (_log_guard, log_control) = logging::init(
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
// Holds the Sender half of a oneshot channel that `stop_server()` signals to
// trigger graceful shutdown, and doubles as the re-entrancy guard: Some(tx)
// means a serve() is running, so a second serve() fails fast (before it can
// race on the bind and wedge the tokio runtime drop on the Python CLI path).
// ---------------------------------------------------------------------------
#[cfg(feature = "python")]
static SERVE_SLOT: OnceLock<Mutex<Option<oneshot::Sender<()>>>> = OnceLock::new();

#[cfg(feature = "python")]
fn serve_slot() -> &'static Mutex<Option<oneshot::Sender<()>>> {
    SERVE_SLOT.get_or_init(|| Mutex::new(None))
}

/// Clears the serve slot when serve() unwinds through any path (Ok, `?`-Err, or
/// a server-thread panic propagating through join). Recovers from a poisoned
/// mutex (mirrors ShutdownState at server/mod.rs:42) so a panic does not wedge
/// the slot permanently and a later serve() can still run.
#[cfg(feature = "python")]
struct ServeSlotGuard;

#[cfg(feature = "python")]
impl Drop for ServeSlotGuard {
    fn drop(&mut self) {
        if let Ok(mut s) = serve_slot().lock() {
            *s = None;
        }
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
    // the tokio runtime drop on this Python CLI path. The slot holds the Sender
    // stop_server() signals; ServeSlotGuard clears it on every exit path.
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    {
        let mut slot = serve_slot().lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_some() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "lite-server is already running; call stop_server() or wait for the running instance to finish",
            ));
        }
        *slot = Some(shutdown_tx);
    }
    let _guard = ServeSlotGuard;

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
    match serve_slot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
    {
        Some(tx) => {
            let _ = tx.send(());
            true
        }
        None => false,
    }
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
