use engine::config::LogFormat;
use std::fs::{rename, File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tracing_appender::non_blocking::{NonBlocking, WorkerGuard};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer};

pub mod control;

pub use control::RuntimeLogControl;
use transport_common::log_control::LogLevel;

/// Guard that must be held to keep background log flush threads alive.
#[derive(Debug)]
pub struct LogGuard {
    _info_guard: Option<WorkerGuard>,
    _error_guard: Option<WorkerGuard>,
}

impl LogGuard {
    pub fn noop() -> Self {
        Self {
            _info_guard: None,
            _error_guard: None,
        }
    }
}

/// Normalize a CLI/config log level to the vocabulary tracing's EnvFilter accepts.
///
/// The benchmark harness and Python users spell the level `warning` (the
/// Python `logging` name); tracing only accepts `warn`, so an un-normalized
/// `lite_server=warning` directive is dropped with an "error parsing level
/// filter" line and the server's own WARN logs go silent. Map the alias; leave
/// every other token untouched so we never rewrite a value we don't own.
fn normalize_log_level(level: &str) -> String {
    if level.eq_ignore_ascii_case("warning") {
        "warn".to_string()
    } else {
        level.to_string()
    }
}

/// The audit target, pinned to `info` in every filter this module builds.
///
/// The control-plane audit trail rides its own target (`lite_server::audit`, see
/// [`crate::audit`]) precisely so it can be filtered on its own — but nothing
/// ever pinned it, so it was subject to whatever level won. `logging.level:
/// warn`, or any `RUST_LOG` above info, silently dropped every control-plane
/// audit record while the server reported nothing wrong. An audit trail that
/// disappears according to a logging setting is not an audit trail, and
/// docs/observability.md promises records appear "with no extra configuration".
const AUDIT_DIRECTIVE: &str = "lite_server::audit=info";

/// Server-side workspace crates whose spans and events must follow the
/// configured log level.
///
/// The workspace split moved the gRPC inference span (`transport_grpc::grpc`)
/// and the engine spans (e.g. `engine::telemetry`) out of the `lite_server`
/// crate; enabling only `lite_server` hard-disabled them, so `telemetry::inject`
/// found no active span and gRPC workers received no traceparent. Keep this
/// list aligned with the root crate's workspace dependencies — worker-only
/// crates (worker-sdk, worker-backend, worker-runtime, ...) are not linked
/// into the server binary and stay out, and there is deliberately no global
/// default directive so unrelated dependencies keep their pinned levels.
const SERVER_TARGETS: &[&str] = &[
    "lite_server",
    "engine",
    "transport_common",
    "transport_http",
    "transport_grpc",
    "codec_native",
    "codec_kserve",
    "codec_openai",
    "worker_protocol",
    "client_protocol",
    "liteserver_proto",
    "ids",
];

/// The default directive string: the configured `level` for every server
/// target, with noisy dependencies pinned and the audit target pinned to info.
fn default_directives(level: &str) -> String {
    let server = SERVER_TARGETS
        .iter()
        .map(|target| format!("{target}={level}"))
        .collect::<Vec<_>>()
        .join(",");
    format!("{server},tokio=warn,hyper=warn,{AUDIT_DIRECTIVE}")
}

/// Build the `EnvFilter` [`init`] installs, and report whether a VALID
/// `RUST_LOG` supplied it.
///
/// `rust_log` is the value of `EnvFilter::DEFAULT_ENV` when set (`None` when
/// unset). `RUST_LOG` wins over the configured `level` — pre-existing
/// behaviour — but the override is announced rather than silent, because an
/// operator setting `logging.level: debug` in config.yaml and `RUST_LOG=warn`
/// in the environment previously had no way to see which one took effect.
///
/// The returned bool is the runtime-control lock: only a valid `RUST_LOG`
/// makes the environment the authority (`/v2/logging` then answers 409); an
/// invalid `RUST_LOG` falls back to the configured level, which stays
/// adjustable.
///
/// `eprintln!` rather than a `warn!`: no subscriber is installed yet here.
fn build_filter(level: &str, rust_log: Option<&str>) -> (EnvFilter, bool) {
    match rust_log {
        Some(env) => {
            eprintln!(
                "logging: RUST_LOG is set, so the configured logging.level ('{level}') is \
                 ignored — RUST_LOG takes precedence. (effective filter: {env},{AUDIT_DIRECTIVE})"
            );
            // `EnvFilter::new` is parse_lossy: a typo'd RUST_LOG would drop
            // the invalid directive and, with no valid global level left,
            // silently log the whole server at ERROR. Reject the override
            // wholesale and keep the configured level instead (fail loud,
            // not quiet).
            match EnvFilter::try_new(format!("{env},{AUDIT_DIRECTIVE}")) {
                Ok(filter) => (filter, true),
                Err(e) => {
                    eprintln!(
                        "logging: RUST_LOG is invalid ({e}); ignoring it and using the \
                         configured logging.level ('{level}') instead"
                    );
                    (EnvFilter::new(default_directives(level)), false)
                }
            }
        }
        None => (EnvFilter::new(default_directives(level)), false),
    }
}

/// Whether `init` already installed this process's subscriber.
///
/// A re-serve makes `init` return early (and hand out a noop guard); callers
/// that attach process-global state to the subscriber — notably the OTel
/// layer/provider — must use this to skip rebuilding what the first serve
/// already installed.
pub fn installed() -> bool {
    control::installed().is_some()
}

// allow: one-shot startup initialization; the parameters are every logging
// config field (level/output/rotation/OTel layer); both call sites (lib/main)
// assemble directly from config, so this is not a catch-all helper.
#[allow(clippy::too_many_arguments)]
pub fn init(
    level: &str,
    format: LogFormat,
    info_output: Option<&str>,
    error_output: Option<&str>,
    rotation: &str,
    max_size: usize,
    backup_count: usize,
    include_hostname: bool,
    // Optional OTel layer (`telemetry.enabled` + feature). Attached in the
    // same `.init()` so tracing spans bridge to OTel spans when telemetry is on.
    otel_layer: Option<crate::telemetry::BoxedLayer>,
) -> (LogGuard, Option<Arc<RuntimeLogControl>>) {
    // Re-serve: the first init already installed the process subscriber and
    // its filters are still live. Hand out the SAME control — a freshly
    // built one would hold reload handles into a subscriber that was never
    // installed and report updates that do nothing. The returned guard is a
    // noop for the same reason: the first call's writers are the installed
    // ones.
    if let Some(existing) = control::installed() {
        return (LogGuard::noop(), Some(existing));
    }

    // Normalize the level alias before building the filter (see helper).
    let level = normalize_log_level(level);

    let (filter, env_locked) = build_filter(
        &level,
        std::env::var(EnvFilter::DEFAULT_ENV).ok().as_deref(),
    );

    // The text and JSON encoders have different concrete layer types, so the
    // whole composition is expanded once per encoding. Everything else —
    // filters, reload handles, writers, guards — is identical.
    macro_rules! install {
        ($make_layer:expr) => {{
            let stdout_layer = ($make_layer)().with_target(true).with_thread_ids(true);

            // The main filter is reloadable so `/v2/logging` can adjust
            // verbosity at runtime; the reload handle is erased into the
            // control's closure.
            let (main_filter_layer, main_handle) =
                tracing_subscriber::reload::Layer::new(filter.clone());
            let main_reload: Box<dyn Fn(EnvFilter) -> Result<(), String> + Send + Sync> =
                Box::new(move |new_filter| {
                    main_handle.reload(new_filter).map_err(|e| e.to_string())
                });

            let mut info_guard = None;
            // The info-file sink rides its own reloadable copy of the filter,
            // mutated in place per update; `RuntimeLogControl` moves it
            // together with the main filter.
            let (info_layer, info_reload) = if let Some(path) = info_output {
                match create_writer(path, rotation, max_size, backup_count, include_hostname) {
                    Ok((writer, guard)) => {
                        info_guard = Some(guard);
                        let (layer, handle) = tracing_subscriber::reload::Layer::new(
                            ($make_layer)()
                                .with_writer(writer)
                                .with_ansi(false)
                                .with_filter(filter),
                        );
                        // `Handle::reload` cannot swap a `Filtered` layer
                        // wholesale — the replacement would carry no registered
                        // FilterId and panic on first use (tracing#1629).
                        // Mutate the filter in place instead, which keeps the
                        // registration.
                        let reload: Box<dyn Fn(EnvFilter) -> Result<(), String> + Send + Sync> =
                            Box::new(move |new_filter| {
                                handle
                                    .modify(|layer| *layer.filter_mut() = new_filter)
                                    .map_err(|e| e.to_string())
                            });
                        (Some(layer), Some(reload))
                    }
                    Err(e) => {
                        eprintln!("Failed to create info log file '{}': {}", path, e);
                        (None, None)
                    }
                }
            } else {
                (None, None)
            };

            let mut error_guard = None;
            // The error file is NOT reloadable: it stays error-only whatever
            // the runtime level becomes.
            let error_filter = EnvFilter::new("error");
            let error_layer = if let Some(path) = error_output {
                match create_writer(path, rotation, max_size, backup_count, include_hostname) {
                    Ok((writer, guard)) => {
                        error_guard = Some(guard);
                        Some(
                            ($make_layer)()
                                .with_writer(writer)
                                .with_ansi(false)
                                .with_filter(error_filter),
                        )
                    }
                    Err(e) => {
                        eprintln!("Failed to create error log file '{}': {}", path, e);
                        None
                    }
                }
            } else {
                None
            };

            // The OTel layer is `Layer<Registry>` (a boxed trait object), so
            // it rides INNERMOST — applied to the bare registry before the fmt
            // layers. When telemetry is off, a no-op `Identity` layer keeps the
            // subscriber type uniform.
            use tracing_subscriber::layer::Identity;
            let otel: crate::telemetry::BoxedLayer =
                otel_layer.unwrap_or_else(|| Box::new(Identity::new()));
            // Idempotent: the tracing global subscriber is a process
            // singleton. `.init()` panics on a second call, which would crash a
            // process that calls serve() again (re-serve, or an embedder
            // re-entering serve after a graceful stop). A failed try_init means
            // the global subscriber was already taken — by our own first
            // install (handled above) or by an embedder's external subscriber.
            let installed = tracing_subscriber::registry()
                .with(otel)
                .with(main_filter_layer)
                .with(stdout_layer)
                .with(info_layer)
                .with(error_layer)
                .try_init()
                .is_ok();
            (installed, main_reload, info_reload, info_guard, error_guard)
        }};
    }

    let (installed, main_reload, info_reload, info_guard, error_guard) = match format {
        LogFormat::Text => install!(fmt::layer),
        LogFormat::Json => install!(|| fmt::layer()
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .with_span_list(true)),
    };

    // The control reports the configured level when it is a plain level
    // token; an exotic configured value (one EnvFilter accepted lossily)
    // leaves the filter untouched and only the REPORTED level falls back.
    let initial_level = LogLevel::parse(&level).unwrap_or(LogLevel::Info);
    let log_file = info_output.map(str::to_string);
    let control = control::resolve_installed(installed, || {
        RuntimeLogControl::new(
            initial_level,
            env_locked,
            log_file,
            main_reload,
            info_reload,
        )
    });

    (
        LogGuard {
            _info_guard: info_guard,
            _error_guard: error_guard,
        },
        control,
    )
}

/// Sanitize a hostname into filename-safe characters: keep `[A-Za-z0-9._-]`,
/// replace anything else (spaces, slashes, colons, ...) with `-`.
/// Dots are preserved so a FQDN like `node01.example.com` stays intact.
fn sanitize_hostname(host: &str) -> String {
    host.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect()
}

/// Insert `hostname` into a filename as `{stem}-{hostname}.{ext}`, keeping the
/// extension. Returns the original name unchanged when `hostname` is empty.
fn with_hostname(file_name: &str, hostname: &str) -> String {
    if hostname.is_empty() {
        return file_name.to_string();
    }
    let p = std::path::Path::new(file_name);
    let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or(file_name);
    match p.extension().and_then(|e| e.to_str()) {
        Some(ext) if !ext.is_empty() => format!("{}-{}.{}", stem, hostname, ext),
        _ => format!("{}-{}", stem, hostname),
    }
}

/// Best-effort system hostname, sanitized for use in a filename.
/// Returns `None` if the hostname cannot be read (never panics).
fn current_hostname() -> Option<String> {
    gethostname::gethostname()
        .into_string()
        .ok()
        .map(|h| sanitize_hostname(&h))
        .filter(|h| !h.is_empty())
}

fn create_writer(
    path: &str,
    rotation: &str,
    max_size: usize,
    backup_count: usize,
    include_hostname: bool,
) -> Result<(NonBlocking, WorkerGuard), std::io::Error> {
    let path = std::path::Path::new(path);
    let parent = path.parent().unwrap_or(std::path::Path::new("."));
    std::fs::create_dir_all(parent)?;

    let original = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("lite-server.log");

    // Optionally inject the system hostname into the basename, e.g. server.log -> server-<host>.log.
    // `file_name` is the (possibly rewritten) basename used by daily/hourly appenders; `final_path`
    // is the full path carrying that basename, used by size/none appenders.
    let (file_name, final_path) = match (include_hostname, current_hostname()) {
        (true, Some(host)) => {
            let new_name = with_hostname(original, &host);
            let new_path = parent.join(&new_name);
            (new_name, new_path)
        }
        (true, None) => {
            eprintln!("hostname unavailable, log filename left unchanged");
            (original.to_string(), path.to_path_buf())
        }
        (false, _) => (original.to_string(), path.to_path_buf()),
    };

    match rotation {
        "daily" => {
            cleanup_old_logs(parent, &file_name, backup_count);
            spawn_log_cleanup(
                parent.to_path_buf(),
                file_name.clone(),
                backup_count,
                std::time::Duration::from_secs(24 * 3600),
            );
            let appender = tracing_appender::rolling::daily(parent, &file_name);
            let (writer, guard) = tracing_appender::non_blocking(appender);
            Ok((writer, guard))
        }
        "hourly" => {
            cleanup_old_logs(parent, &file_name, backup_count);
            spawn_log_cleanup(
                parent.to_path_buf(),
                file_name.clone(),
                backup_count,
                std::time::Duration::from_secs(3600),
            );
            let appender = tracing_appender::rolling::hourly(parent, &file_name);
            let (writer, guard) = tracing_appender::non_blocking(appender);
            Ok((writer, guard))
        }
        "size" => {
            let max_bytes = max_size.checked_mul(1024 * 1024).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("max_size {} MB overflows byte conversion", max_size),
                )
            })?;
            let appender = SizeRotatingAppender::new(final_path, max_bytes, backup_count)?;
            let (writer, guard) = tracing_appender::non_blocking(appender);
            Ok((writer, guard))
        }
        _ => {
            if rotation != "none" {
                eprintln!(
                    "unknown log rotation '{}', falling back to 'none'",
                    rotation
                );
            }
            let file = OpenOptions::new()
                .append(true)
                .create(true)
                .open(&final_path)?;
            let (writer, guard) = tracing_appender::non_blocking(file);
            Ok((writer, guard))
        }
    }
}

/// Remove old rotated log files exceeding backup_count.
/// Matches files like `<name>.2024-01-01` or `<name>.2024-01-01-12`.
fn cleanup_old_logs(parent: &std::path::Path, file_name: &str, backup_count: usize) {
    let Ok(entries) = std::fs::read_dir(parent) else {
        return;
    };
    let prefix = format!("{}.", file_name);
    let mut matches: Vec<std::path::PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.starts_with(&prefix))
                .unwrap_or(false)
        })
        .collect();

    if matches.len() <= backup_count {
        return;
    }

    matches.sort();
    let to_remove = matches.len() - backup_count;
    for path in &matches[..to_remove] {
        let _ = std::fs::remove_file(path);
    }
}

/// Spawn a detached thread that periodically removes rotated log files
/// exceeding backup_count. A plain std thread is used because logging is
/// initialized before the tokio runtime exists; the thread is detached and
/// exits with the process.
///
/// Idempotent per (dir, file_name, interval) —
/// logging::init is idempotent via try_init, but this side effect ran
/// unconditionally, so every serve()/stop/serve() cycle leaked one immortal
/// thread per file output. Returns true when THIS call spawned the thread.
fn spawn_log_cleanup(
    dir: PathBuf,
    file_name: String,
    backup_count: usize,
    interval: std::time::Duration,
) -> bool {
    static SPAWNED: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashSet<(PathBuf, String, std::time::Duration)>>,
    > = std::sync::OnceLock::new();
    let spawned = SPAWNED.get_or_init(Default::default);
    if !spawned.lock().unwrap_or_else(|e| e.into_inner()).insert((
        dir.clone(),
        file_name.clone(),
        interval,
    )) {
        return false;
    }
    let result = std::thread::Builder::new()
        .name("log-cleanup".to_string())
        .spawn(move || loop {
            std::thread::sleep(interval);
            cleanup_old_logs(&dir, &file_name, backup_count);
        });
    if let Err(e) = result {
        eprintln!("failed to spawn log cleanup thread: {}", e);
        return false;
    }
    true
}

// ===== SizeRotatingAppender =====

#[derive(Clone)]
struct SizeRotatingAppender {
    inner: Arc<Mutex<SizeRotatingAppenderInner>>,
}

struct SizeRotatingAppenderInner {
    path: PathBuf,
    max_size: usize,
    backup_count: usize,
    file: File,
}

impl SizeRotatingAppender {
    fn new(path: PathBuf, max_size: usize, backup_count: usize) -> std::io::Result<Self> {
        if max_size == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "max_size must be > 0 (0 would rotate on every write)",
            ));
        }
        if backup_count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "backup_count must be > 0 (0 would delete the log on every rotation)",
            ));
        }
        let file = OpenOptions::new().append(true).create(true).open(&path)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(SizeRotatingAppenderInner {
                path,
                max_size,
                backup_count,
                file,
            })),
        })
    }

    fn rotate(&self) -> std::io::Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let ext = inner
            .path
            .extension()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        let stem = inner
            .path
            .file_stem()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        let parent = inner.path.parent().unwrap_or(std::path::Path::new("."));

        // Shift existing backups: .N -> .N+1, delete those beyond backup_count
        for i in (1..inner.backup_count).rev() {
            let from = parent.join(format!("{}.{}.{}", stem, i, ext));
            let to = parent.join(format!("{}.{}.{}", stem, i + 1, ext));
            if from.exists() {
                let _ = rename(&from, &to);
            }
        }
        // Current -> .1
        let backup = parent.join(format!("{}.1.{}", stem, ext));
        let _ = rename(&inner.path, &backup);

        // Remove files beyond backup_count
        for i in (inner.backup_count + 1).. {
            let old = parent.join(format!("{}.{}.{}", stem, i, ext));
            if old.exists() {
                let _ = std::fs::remove_file(&old);
            } else {
                break;
            }
        }

        inner.file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(&inner.path)?;
        Ok(())
    }
}

impl Write for SizeRotatingAppender {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let current_size = inner.file.metadata()?.len() as usize;
        if current_size + buf.len() > inner.max_size {
            drop(inner);
            self.rotate()?;
            inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        }
        inner.file.write_all(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .file
            .flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::layer::{Layer, SubscriberExt};

    #[derive(Clone, Default)]
    struct Targets(Arc<Mutex<Vec<String>>>);
    impl<S: tracing::Subscriber> Layer<S> for Targets {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.0
                .lock()
                .unwrap()
                .push(event.metadata().target().to_string());
        }
    }

    /// Run `emit` on a fresh thread with `filter` installed as the default
    /// subscriber and return every event target captured while it ran.
    pub(super) fn capture_targets(
        filter: EnvFilter,
        emit: impl FnOnce() + Send + 'static,
    ) -> Vec<String> {
        let seen = Targets::default();
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry().with(seen.clone().with_filter(filter)),
        );
        testkit::test_tracing::ensure_always_on_subscriber();
        let recorder = seen.clone();
        std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            tracing::callsite::rebuild_interest_cache();
            emit();
        })
        .join()
        .unwrap();
        let targets = recorder.0.lock().unwrap().clone();
        targets
    }

    /// An audit record must survive a filter that excludes `info`, or the control-plane
    /// control-plane trail silently vanishes whenever an operator sets
    /// `logging.level: warn` or a restrictive `RUST_LOG` — the case
    /// docs/observability.md explicitly promises will not happen ("no extra
    /// configuration"). Covers both ways the filter is built.
    #[test]
    fn audit_target_is_enabled_even_when_the_filter_excludes_info() {
        for (label, filter) in [
            (
                "the configured level excludes info",
                build_filter("warn", None).0,
            ),
            (
                "RUST_LOG excludes info",
                build_filter("info", Some("warn")).0,
            ),
        ] {
            let targets = capture_targets(filter, || {
                crate::audit::control_plane(
                    None,
                    &crate::access_control::AccessControl::default(),
                    crate::callback::Protocol::Http,
                    "load",
                    "m",
                    None,
                    "details",
                );
            });

            assert!(
                targets.iter().any(|t| t == "lite_server::audit"),
                "the control-plane audit record must be emitted when {label}; \
                 captured targets: {targets:?}"
            );
        }
    }

    /// The workspace split moved the gRPC inference span and the engine spans
    /// (e.g. `engine::telemetry`) out of the `lite_server` crate. A filter that
    /// enables only `lite_server` hard-disables those spans, so
    /// `telemetry::inject` finds no active span and gRPC workers receive no
    /// traceparent. Both filters this module builds when no valid RUST_LOG
    /// overrides them must enable the server workspace targets; third-party
    /// dependencies (here `tonic`) must stay at their pinned levels.
    #[test]
    fn server_workspace_targets_are_enabled_at_the_configured_level() {
        for (label, filter) in [
            ("the default filter", build_filter("info", None).0),
            (
                "the invalid-RUST_LOG fallback filter",
                build_filter("info", Some("lite_server=debu")).0,
            ),
        ] {
            let targets = capture_targets(filter, || {
                tracing::info!(target: "transport_grpc::grpc", "probe");
                tracing::info!(target: "engine::telemetry", "probe");
                tracing::info!(target: "tonic::transport", "probe");
            });

            for expected in ["transport_grpc::grpc", "engine::telemetry"] {
                assert!(
                    targets.iter().any(|t| t == expected),
                    "INFO events for {expected} must be enabled when {label}; \
                     captured targets: {targets:?}"
                );
            }
            assert!(
                !targets.iter().any(|t| t == "tonic::transport"),
                "third-party tonic::transport must stay disabled when {label}; \
                 captured targets: {targets:?}"
            );
        }
    }

    /// `EnvFilter::new` is parse_lossy: a typo'd RUST_LOG (`lite_server=debu`)
    /// drops the invalid directive, and when no valid global level survives
    /// the whole server silently logs at ERROR — startup goes near-silent and
    /// the operator's configured `logging.level` is lost. The filter this
    /// module used before the audit-directive change rejected an invalid
    /// RUST_LOG wholesale and fell back to the configured level; restore that.
    #[test]
    fn invalid_rust_log_falls_back_to_the_configured_level() {
        let (filter, env_locked) = build_filter("debug", Some("lite_server=debu"));
        assert_eq!(
            filter.max_level_hint(),
            Some(tracing::level_filters::LevelFilter::DEBUG),
            "an invalid RUST_LOG must fall back to the configured level, not ERROR"
        );
        assert!(
            !env_locked,
            "the fallback filter comes from config, so runtime control stays writable"
        );
    }

    #[test]
    fn valid_rust_log_still_takes_precedence_over_the_configured_level() {
        let (filter, env_locked) = build_filter("warn", Some("debug"));
        assert_eq!(
            filter.max_level_hint(),
            Some(tracing::level_filters::LevelFilter::DEBUG),
            "a valid RUST_LOG must keep overriding the configured level"
        );
        assert!(
            env_locked,
            "a valid RUST_LOG is the operator's authority — runtime control locks"
        );
    }

    #[test]
    fn no_rust_log_builds_the_configured_filter_unlocked() {
        let (filter, env_locked) = build_filter("warn", None);
        assert!(!env_locked);
        let targets = capture_targets(filter, || {
            tracing::warn!(target: "engine::probe", "probe");
            tracing::info!(target: "engine::probe", "probe");
        });
        assert!(
            targets.iter().any(|t| t == "engine::probe"),
            "warn passes the configured warn filter: {targets:?}"
        );
        assert_eq!(
            targets.iter().filter(|t| *t == "engine::probe").count(),
            1,
            "info is filtered out at the configured warn level: {targets:?}"
        );
    }

    /// The lib test process already has a global subscriber (the testkit
    /// always-on one — installed here explicitly so this test does not
    /// depend on which test ran first), so `init` must report the process as
    /// externally owned: no control, never a fake-success handle. Serialized
    /// against any future test that drives `init`, since both touch the
    /// process-global subscriber state.
    #[test]
    #[serial_test::serial(logging_init)]
    fn init_under_an_external_subscriber_yields_no_control() {
        testkit::test_tracing::ensure_always_on_subscriber();
        let (_guard, control) = init(
            "info",
            LogFormat::Text,
            None,
            None,
            "none",
            1,
            1,
            false,
            None,
        );
        assert!(
            control.is_none(),
            "an externally owned global subscriber must yield no control"
        );
    }

    /// After a panic inside the mutex, SizeRotatingAppender must still work.
    /// Without poisoning recovery, this test panics on the second .lock().unwrap().
    #[test]
    fn size_rotating_appender_survives_mutex_poisoning() {
        let dir = TestLogDir::new("poison");
        let path = dir.join("test.log");

        let appender = SizeRotatingAppender::new(path.clone(), 1024 * 1024, 7).unwrap();

        // Poison the mutex: panic while holding the lock
        let inner_clone = appender.inner.clone();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = inner_clone.lock().unwrap();
            panic!("intentional poison");
        }));
        // Mutex is now poisoned

        // Write must still succeed after poisoning
        let mut a = appender.clone();
        let result = a.write(b"after poison\n");
        assert!(result.is_ok(), "write should succeed after mutex poisoning");

        // Flush must still succeed after poisoning
        let result = a.flush();
        assert!(result.is_ok(), "flush should succeed after mutex poisoning");
    }

    #[test]
    fn with_hostname_inserts_host_before_extension() {
        assert_eq!(with_hostname("server.log", "node01"), "server-node01.log");
    }

    #[test]
    fn with_hostname_appends_when_no_extension() {
        assert_eq!(with_hostname("server", "node01"), "server-node01");
    }

    #[test]
    fn with_hostname_preserves_dots_in_fqdn_host() {
        assert_eq!(
            with_hostname("server.log", "node01.example.com"),
            "server-node01.example.com.log"
        );
    }

    #[test]
    fn with_hostname_returns_original_when_host_empty() {
        assert_eq!(with_hostname("server.log", ""), "server.log");
    }

    #[test]
    fn with_hostname_preserves_dashes_in_stem() {
        assert_eq!(
            with_hostname("lite-server.log", "node01"),
            "lite-server-node01.log"
        );
    }

    #[test]
    fn sanitize_hostname_replaces_unsafe_chars_with_dash() {
        assert_eq!(sanitize_hostname("node 01/ex"), "node-01-ex");
    }

    #[test]
    fn sanitize_hostname_keeps_alnum_dot_dash_underscore() {
        assert_eq!(sanitize_hostname("node_01.example-2"), "node_01.example-2");
    }

    /// A trailing dot parses as an EMPTY extension; the guard must not emit a
    /// dangling separator (`server-node01.`). The name keeps its stem only.
    #[test]
    fn with_hostname_drops_empty_extension_from_trailing_dot() {
        assert_eq!(with_hostname("server.", "node01"), "server-node01");
    }

    #[test]
    fn with_hostname_keeps_multi_part_stem_before_extension() {
        assert_eq!(
            with_hostname("archive.tar.gz", "node01"),
            "archive.tar-node01.gz"
        );
    }

    // ===== normalize_log_level =====

    /// The Python/benchmark `warning` alias must map to tracing's `warn` at
    /// any casing; an un-normalized directive is dropped by EnvFilter and the
    /// server's own WARN logs go silent.
    #[test]
    fn normalize_log_level_maps_warning_case_insensitively() {
        for input in ["warning", "WARNING", "Warning", "wArNiNg"] {
            assert_eq!(
                normalize_log_level(input),
                "warn",
                "{input} must map to warn"
            );
        }
    }

    /// Everything that is not the exact `warning` alias passes through
    /// untouched — including directives that merely CONTAIN the word — so we
    /// never rewrite a value we don't own.
    #[test]
    fn normalize_log_level_leaves_everything_else_unchanged() {
        for input in [
            "warn",
            "info",
            "debug",
            "error",
            "trace",
            "off",
            "lite_server=warning",
            "lite_server=debug,engine=warn",
        ] {
            assert_eq!(normalize_log_level(input), input);
        }
    }

    // ===== SizeRotatingAppender behaviour =====

    /// Unique temp dir per invocation so parallel test runs never share files.
    fn unique_log_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lite-server-sra-{tag}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Temp dir removed on drop so a panicking test cannot leave log files
    /// behind under a reused PID.
    struct TestLogDir(PathBuf);

    impl TestLogDir {
        fn new(tag: &str) -> Self {
            Self(unique_log_dir(tag))
        }
    }

    impl std::ops::Deref for TestLogDir {
        type Target = std::path::Path;

        fn deref(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TestLogDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// `write` must report the FULL buffer length, even when a single call is
    /// larger than max_size or lands right after a rotation.
    #[test]
    fn size_appender_write_returns_full_buffer_length() {
        let dir = unique_log_dir("wlen");
        let path = dir.join("test.log");
        let mut appender = SizeRotatingAppender::new(path, 8, 2).unwrap();

        let buf = b"hello world"; // 11 bytes > max_size: still one write call
        assert_eq!(appender.write(buf).unwrap(), buf.len());

        // The oversized write left the file above max_size, so this call
        // rotates first; the reported length contract must still hold.
        assert_eq!(appender.write(b"xy").unwrap(), 2);
        assert_eq!(appender.write(b"abc").unwrap(), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rotation triggers only when a write would EXCEED max_size: a write
    /// landing exactly at max_size does not rotate, and the next non-empty
    /// write shifts the current log to `.1`.
    #[test]
    fn size_appender_rotates_only_when_exceeding_max_size() {
        let dir = unique_log_dir("threshold");
        let path = dir.join("test.log");
        let mut appender = SizeRotatingAppender::new(path.clone(), 10, 2).unwrap();

        appender.write_all(b"0123456789").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "0123456789");
        assert!(
            !dir.join("test.1.log").exists(),
            "a file at exactly max_size must not rotate"
        );

        appender.write_all(b"X").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "X");
        assert_eq!(
            std::fs::read_to_string(dir.join("test.1.log")).unwrap(),
            "0123456789"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Across repeated rotations backups shift `.1 -> .2` and the content of
    /// the current log and every surviving backup must be exactly the bytes
    /// written in that generation; generations older than backup_count are gone.
    #[test]
    fn size_appender_backup_chain_contents_across_rotations() {
        let dir = unique_log_dir("chain");
        let path = dir.join("app.log");
        let mut appender = SizeRotatingAppender::new(path.clone(), 5, 2).unwrap();

        for entry in ["gen1-", "gen2", "gen3", "gen4"] {
            appender.write_all(entry.as_bytes()).unwrap();
        }
        appender.flush().unwrap();

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "gen4");
        assert_eq!(
            std::fs::read_to_string(dir.join("app.1.log")).unwrap(),
            "gen3"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("app.2.log")).unwrap(),
            "gen2"
        );
        assert!(
            !dir.join("app.3.log").exists(),
            "backup_count=2 keeps at most two backups"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `backup_count` caps the backup chain: with backup_count=1 only `.1`
    /// exists no matter how many rotations happened.
    #[test]
    fn size_appender_honors_backup_count_one() {
        let dir = unique_log_dir("bc1");
        let path = dir.join("app.log");
        let mut appender = SizeRotatingAppender::new(path.clone(), 4, 1).unwrap();

        for entry in ["aaa", "bbb", "ccc"] {
            appender.write_all(entry.as_bytes()).unwrap();
        }
        appender.flush().unwrap();

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "ccc");
        assert_eq!(
            std::fs::read_to_string(dir.join("app.1.log")).unwrap(),
            "bbb"
        );
        assert!(
            !dir.join("app.2.log").exists(),
            "backup_count=1 must not keep a second backup"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ===== defect reproduction tests =====
    //
    // Each test asserts CORRECT behaviour that the current code violates.
    // When the underlying defect is fixed, the test turns green.

    /// `max_size=0` causes every `write()` to trigger a rotation (because
    /// `current_size + buf.len() > 0` is always true).  A zero-sized limit is
    /// a misconfiguration — it should be rejected at construction time.
    #[test]
    fn test_data_max_size_zero_should_be_rejected() {
        let dir = TestLogDir::new("maxsize-zero");
        let path = dir.join("test.log");

        let result = SizeRotatingAppender::new(path, 0, 3);
        assert!(
            result.is_err(),
            "max_size=0 is a misconfiguration and must be rejected at construction"
        );
    }

    /// `backup_count=0` combined with rotation renames the current log to
    /// `<stem>.1.<ext>`, then the cleanup loop (starting at `backup_count+1`)
    /// immediately deletes it — all previous log content is lost.  Zero backups
    /// is a misconfiguration and should be rejected at construction time.
    #[test]
    fn test_data_backup_count_zero_should_be_rejected() {
        let dir = TestLogDir::new("backup-zero");
        let path = dir.join("test.log");

        let result = SizeRotatingAppender::new(path, 10, 0);
        assert!(
            result.is_err(),
            "backup_count=0 is a misconfiguration and must be rejected at construction"
        );
    }

    /// Overflow: `max_size` is multiplied by 1024*1024 in create_writer — a
    /// huge value must be rejected with Err, not panic (debug) or wrap
    /// (release).
    #[test]
    fn test_data_max_size_overflow_should_be_rejected() {
        let dir = TestLogDir::new("maxsize-overflow");
        let path = dir.join("test.log");

        let result = create_writer(path.to_str().unwrap(), "size", usize::MAX, 3, false);
        assert!(
            result.is_err(),
            "max_size that overflows MB->bytes conversion must be rejected"
        );
    }

    #[test]
    fn cleanup_old_logs_removes_oldest_beyond_backup_count() {
        let dir = TestLogDir::new("cleanup");
        for day in 1..=5 {
            std::fs::write(dir.join(format!("app.log.2024-01-0{}", day)), b"x").unwrap();
        }

        cleanup_old_logs(&dir, "app.log", 2);

        assert!(!dir.join("app.log.2024-01-01").exists());
        assert!(!dir.join("app.log.2024-01-02").exists());
        assert!(!dir.join("app.log.2024-01-03").exists());
        assert!(dir.join("app.log.2024-01-04").exists());
        assert!(dir.join("app.log.2024-01-05").exists());
    }

    #[test]
    fn cleanup_old_logs_keeps_all_when_within_backup_count() {
        let dir = TestLogDir::new("cleanup-keep");
        for day in 1..=3 {
            std::fs::write(dir.join(format!("app.log.2024-01-0{}", day)), b"x").unwrap();
        }

        cleanup_old_logs(&dir, "app.log", 7);

        assert!(dir.join("app.log.2024-01-01").exists());
        assert!(dir.join("app.log.2024-01-02").exists());
        assert!(dir.join("app.log.2024-01-03").exists());
    }

    #[test]
    fn create_writer_includes_hostname_when_enabled() {
        let dir = TestLogDir::new("hostname");
        let path = dir.join("server.log");

        let (_writer, _guard) = create_writer(path.to_str().unwrap(), "none", 1, 1, true).unwrap();

        match current_hostname() {
            Some(host) => {
                let expected = dir.join(format!("server-{}.log", host));
                assert!(
                    expected.exists(),
                    "expected hostname-injected log file at {}",
                    expected.display()
                );
                assert!(
                    !path.exists(),
                    "original filename must not be used when hostname is injected"
                );
            }
            None => {
                assert!(
                    path.exists(),
                    "should fall back to original filename when hostname is unavailable"
                );
            }
        }
    }

    /// The cleanup thread spawns at most once per
    /// (dir, file_name, interval) — repeated logging::init calls across
    /// serve()/stop/serve() cycles must not accumulate immortal threads.
    #[test]
    fn spawn_log_cleanup_is_idempotent_per_output() {
        let dir = TestLogDir::new("logcleanup");
        let interval = std::time::Duration::from_secs(24 * 3600);
        assert!(
            spawn_log_cleanup(dir.to_path_buf(), "info.log".to_string(), 3, interval),
            "the first call spawns the thread"
        );
        assert!(
            !spawn_log_cleanup(dir.to_path_buf(), "info.log".to_string(), 3, interval),
            "a serve()-restart repeat must NOT spawn a second thread"
        );
        assert!(
            spawn_log_cleanup(dir.to_path_buf(), "error.log".to_string(), 3, interval),
            "a different file output is a different registration"
        );
    }
}
