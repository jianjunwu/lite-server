use clap::{Parser, Subcommand};
use lite_server::config::CliOverrides;
use lite_server::server::LiteServer;
use tracing::{debug, error, info};

#[derive(Parser)]
#[command(name = "lite-server")]
#[command(about = "High-performance inference server (Rust core + Python workers)")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)] // clap subcommand enums are intentionally flat arg structs
enum Commands {
    /// Start the inference server
    Serve {
        /// Path to YAML configuration file
        #[arg(short, long)]
        config: Option<String>,

        /// HTTP server port
        #[arg(long)]
        port: Option<u16>,

        /// Bind address
        #[arg(long)]
        host: Option<String>,

        /// Model repository path
        #[arg(long)]
        model_repo: Option<String>,

        /// Number of Tokio worker threads (null = auto = CPU cores)
        #[arg(long)]
        threads: Option<usize>,

        /// Request timeout in seconds
        #[arg(long)]
        timeout: Option<f32>,

        /// Log level
        #[arg(long)]
        log_level: Option<String>,

        /// Log output format: text, json
        #[arg(long, value_parser = ["text", "json"])]
        log_format: Option<String>,

        /// Info log file path
        #[arg(long)]
        log_info_output: Option<String>,

        /// Error log file path
        #[arg(long)]
        log_error_output: Option<String>,

        /// Log rotation strategy: none, size, daily, hourly
        #[arg(long)]
        log_rotation: Option<String>,

        /// Metrics server port
        #[arg(long)]
        metrics_port: Option<u16>,

        /// Disable metrics
        #[arg(long)]
        no_metrics: bool,

        /// gRPC server port
        #[arg(long)]
        grpc_port: Option<u16>,

        /// Disable gRPC server
        #[arg(long)]
        no_grpc: bool,

        /// Disable streaming metrics collection
        #[arg(long)]
        no_streaming_metrics: bool,

        /// Max queue size per model (overrides model config)
        #[arg(long)]
        max_queue_size: Option<usize>,

        /// Auto-restart worker after N requests (0 = disabled, overrides model config)
        #[arg(long)]
        max_requests: Option<usize>,

        /// Jitter range for max_requests to prevent thundering herd (overrides model config)
        #[arg(long)]
        max_requests_jitter: Option<usize>,

        /// Seconds a rolling recycle waits for in-flight streams before the
        /// negotiated close (overrides model config)
        #[arg(long)]
        recycle_stream_drain_timeout_secs: Option<f32>,

        /// Grace window in milliseconds for the negotiated stream close after
        /// the recycle drain times out (0 = evict immediately, overrides model config)
        #[arg(long)]
        recycle_stream_grace_ms: Option<u32>,

        /// Per-request hard timeout in seconds (0 = disabled, overrides model config)
        #[arg(long)]
        request_timeout: Option<f32>,

        /// Active health check interval in seconds (0 = disabled, overrides model config)
        #[arg(long)]
        health_check_interval: Option<f32>,

        /// Consecutive errors before a worker is ejected (0 = disable, overrides model config)
        #[arg(long)]
        ejection_error_threshold: Option<usize>,

        /// Seconds a worker stays ejected before auto-recovery (overrides model config)
        #[arg(long)]
        ejection_timeout: Option<f32>,

        /// Max % of workers ejectable at once (1-100, overrides model config)
        #[arg(long)]
        ejection_max_percent: Option<usize>,

        /// Circuit-breaker backoff cap in seconds (overrides model config)
        #[arg(long)]
        ejection_max_timeout: Option<f32>,

        /// Retry a failed batch on a different worker up to N times (0 = disable, overrides model config)
        #[arg(long)]
        max_retries: Option<usize>,

        /// Max seconds to wait for a worker ready handshake (overrides model config)
        #[arg(long)]
        startup_timeout: Option<f32>,

        /// Seconds per health-check probe before timeout (overrides model config)
        #[arg(long)]
        health_check_timeout: Option<f32>,

        /// Consecutive health-probe failures before killing + respawning the worker (overrides model config)
        #[arg(long)]
        health_check_kill_threshold: Option<usize>,

        /// Graceful-stop budget: seconds a worker may take to finish teardown
        /// and exit after the stop message before SIGKILL; also the OS reap
        /// wait after the kill (overrides model config)
        #[arg(long)]
        worker_kill_timeout: Option<f32>,

        /// Retries after a failed worker respawn before the slot is left out (0 = disable, overrides model config)
        #[arg(long)]
        respawn_max_retries: Option<usize>,

        /// Seconds for a worker lifecycle HTTP hook request (overrides model config)
        #[arg(long)]
        hook_http_timeout: Option<f32>,

        /// Graceful shutdown timeout in seconds (max time to wait for in-flight requests)
        #[arg(long)]
        graceful_timeout: Option<f32>,

        /// Milliseconds a stream may finish its wrap-up after the shutdown cancel;
        /// must fit inside graceful_timeout with 500ms margin (overrides server config)
        #[arg(long)]
        shutdown_stream_grace_ms: Option<u32>,

        /// HTTP keep-alive timeout in seconds. 0 = disable keep-alive
        #[arg(long)]
        keepalive_timeout: Option<f32>,
    },

    /// Validate configuration file
    ConfigCheck {
        /// Path to YAML configuration file
        config: String,
    },
}

fn main() {
    let cli = Cli::parse();

    match cli.command {
        Commands::Serve {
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
            recycle_stream_drain_timeout_secs,
            recycle_stream_grace_ms,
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
            graceful_timeout,
            keepalive_timeout,
            shutdown_stream_grace_ms,
        } => {
            // CLI overrides
            let cli_overrides = CliOverrides {
                port,
                host,
                model_repo,
                threads,
                timeout,
                log_level: log_level.clone(),
                log_format,
                log_info_output,
                log_error_output,
                log_rotation,
                grpc_port,
                metrics_port,
                no_grpc,
                no_metrics,
                no_streaming_metrics,
                graceful_timeout,
                keepalive_timeout,
                shutdown_stream_grace_ms,
                tunables: lite_server::config::ModelTunables {
                    max_queue_size,
                    max_requests,
                    max_requests_jitter,
                    recycle_stream_drain_timeout_secs,
                    recycle_stream_grace_ms,
                    // No CLI flag: tunable via config file / model_defaults only.
                    recycle_max_percent: None,
                    count_streams_toward_max_requests: None,
                    max_concurrent_streams: None,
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
            // One resolver owns precedence and validation: a negative
            // --<tunable> fails fast with a clear message instead of
            // panicking at model load.
            let resolved = match lite_server::config::ResolvedConfig::load(
                config.as_deref(),
                &cli_overrides,
            ) {
                Ok(resolved) => resolved,
                Err(e) => {
                    eprintln!("Invalid configuration: {}", e);
                    std::process::exit(1);
                }
            };
            let cfg = resolved.config();

            // Initialize logging (level from config, overridable via --log-level CLI).
            // Build the OTel layer first (no-op unless telemetry.enabled +
            // feature) so it rides the same subscriber; the 0.30 BatchSpanProcessor
            // uses its own dedicated thread (no runtime context required).
            // Reconciliation fix: constructing the OTLP exporter spawns
            // background tasks on the current reactor via tonic connect_lazy —
            // init must run inside the runtime context (enter, not block_on;
            // spawned tasks are later pumped by block_on).
            let rt = build_runtime(cfg.server.threads);
            let otel_layer = {
                let _rt_guard = rt.enter();
                lite_server::telemetry::init(&cfg.telemetry)
            };
            let (log_guard, log_control) = lite_server::logging::init(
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
            // Warn about legacy config shapes, naming the migration.md
            // entry for each. The Python-embedded `run_server` path calls the
            // same helper, so both entry points report identical warnings.
            lite_server::preflight::warn_startup_preflight(cfg);
            debug!("Configuration loaded, log level: {}", cfg.logging.level);
            debug!("Server config: {:?}", cfg.server);
            info!("HTTP port: {}", cfg.server.http_port);
            if cfg.metrics.enabled {
                info!("Metrics port: {}", cfg.server.metrics_port);
            } else {
                info!("Metrics: disabled");
            }
            info!("Model repo: {}", cfg.model_repository.path);

            // The runtime is built before telemetry init above because OTLP
            // exporter construction needs a reactor context.
            let server = LiteServer::from_resolved(resolved)
                .with_cli_overrides(cli_overrides)
                .with_log_control(log_control);
            if let Err(e) = rt.block_on(server.run(None)) {
                exit_on_serve_error(log_guard, e, |code| std::process::exit(code));
            }
        }

        Commands::ConfigCheck { config } => {
            match lite_server::config::load_config(&config) {
                Ok(cfg) => {
                    println!("Configuration OK: {}", config);
                    println!("  HTTP port: {}", cfg.server.http_port);
                    println!("  gRPC port: {}", cfg.server.grpc_port);
                    println!("  Metrics port: {}", cfg.server.metrics_port);
                    println!("  Model repo: {}", cfg.model_repository.path);
                    // config-check also reports migration preflight warnings,
                    // naming the migration.md entry.
                    for w in lite_server::preflight::startup_preflight(&cfg) {
                        println!("  preflight warning: {w}");
                    }
                }
                Err(e) => {
                    eprintln!("Configuration error: {}", e);
                    std::process::exit(1);
                }
            }
        }
    }
}

// Runtime construction happens once at startup; failure means the CLI cannot
// serve and must exit rather than continue.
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

/// Report a terminal serve error and exit after flushing the log sinks.
///
/// `std::process::exit` runs no destructors, so without the explicit drop the
/// non-blocking file writers owned by the log guard may never flush their
/// buffered lines — the final `Server error:` line (and anything just before
/// it) could vanish from the file outputs. `exit` is injected so the drop
/// ordering is unit-testable without terminating the test process.
fn exit_on_serve_error<G, E, F>(log_guard: G, error: E, exit: F) -> !
where
    E: std::fmt::Display,
    F: FnOnce(i32),
{
    error!("Server error: {}", error);
    drop(log_guard);
    exit(1);
    // Reachable only when a test injects a returning exit callback; the real
    // `std::process::exit` never returns.
    unreachable!("the exit callback must not return")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serve_parses_recycle_stream_flags() {
        let cli = Cli::try_parse_from([
            "lite-server",
            "serve",
            "--recycle-stream-drain-timeout-secs",
            "120.5",
            "--recycle-stream-grace-ms",
            "3000",
        ])
        .expect("recycle stream knobs must be CLI-overridable");
        let Commands::Serve {
            recycle_stream_drain_timeout_secs,
            recycle_stream_grace_ms,
            ..
        } = cli.command
        else {
            panic!("expected serve command");
        };
        assert_eq!(recycle_stream_drain_timeout_secs, Some(120.5));
        assert_eq!(recycle_stream_grace_ms, Some(3000));
    }

    /// A serve error must flush the log sinks (drop the guard) before the
    /// process exits; `process::exit` runs no destructors, so the buffered
    /// final line could otherwise be lost. `exit` is injected to observe the
    /// ordering without terminating the test process.
    #[test]
    fn serve_error_path_drops_the_log_guard_before_exiting() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        struct DropProbe(Arc<AtomicBool>);
        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let flushed = Arc::new(AtomicBool::new(false));
        let flushed_at_exit = flushed.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            exit_on_serve_error(DropProbe(flushed.clone()), "boom", move |code| {
                assert_eq!(code, 1, "a serve error exits non-zero");
                assert!(
                    flushed_at_exit.load(Ordering::SeqCst),
                    "the log guard must drop (flush) before exit"
                );
                panic!("injected exit");
            })
        }));
        assert!(result.is_err(), "the injected exit must be reached");
        assert!(
            flushed.load(Ordering::SeqCst),
            "the guard must have been dropped"
        );
    }
}
