use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tracing::warn;

/// A configuration load or validation failure.
///
/// Library callers get a concrete error type with the file path and, where
/// the check knows it, the offending field. CLI entry points may still wrap
/// it in `anyhow` for reporting; it never crosses an application port.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The configuration file could not be read.
    #[error("failed to read config file {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// The configuration content was not valid YAML for its schema.
    #[error("failed to parse config {path}: {source}")]
    Parse {
        path: String,
        #[source]
        source: serde_yaml::Error,
    },
    /// A value failed a structural or range check.
    ///
    /// The variant is non-exhaustive so more structured context (line, value)
    /// can be added without breaking downstream constructors; use
    /// [`ConfigError::invalid`] / [`ConfigError::invalid_field`].
    #[non_exhaustive]
    #[error("{message}")]
    Invalid {
        /// Dot-path of the offending field when the check knows it.
        field: Option<String>,
        message: String,
    },
}

impl ConfigError {
    /// Build an invalid-value error whose message already names the field.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid {
            field: None,
            message: message.into(),
        }
    }

    /// Build an invalid-value error carrying the offending dot-path.
    pub fn invalid_field(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Invalid {
            field: Some(field.into()),
            message: message.into(),
        }
    }

    /// Dot-path of the offending field, when known.
    pub fn field(&self) -> Option<&str> {
        match self {
            Self::Invalid { field, .. } => field.as_deref(),
            Self::Read { .. } | Self::Parse { .. } => None,
        }
    }
}

/// Result of a configuration load or validation.
pub type ConfigResult<T> = Result<T, ConfigError>;

/// Where the raw configuration came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigSource {
    /// No config file was supplied; built-in defaults were used.
    Defaults,
    /// The configuration was loaded from this path.
    File(PathBuf),
}

/// Configuration resolved once at composition.
///
/// The resolver owns the single precedence path: file (or defaults) → CLI
/// overrides → validation. Use cases receive the resolved [`Config`] through
/// [`Self::config`]; nothing downstream re-applies overrides or re-validates.
#[derive(Debug, Clone)]
pub struct ResolvedConfig {
    config: Config,
    source: ConfigSource,
    cli_overridden: BTreeSet<String>,
}

impl ResolvedConfig {
    /// Apply CLI overrides to an in-memory config and validate the result.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] when the merged configuration fails
    /// [`Config::validate`].
    pub fn resolve(config: Config, cli: &CliOverrides) -> ConfigResult<Self> {
        Self::resolve_with_source(config, cli, ConfigSource::Defaults)
    }

    /// Load (or default) the configuration, apply CLI overrides, and validate.
    ///
    /// # Errors
    ///
    /// Returns a read/parse error from [`load_config`], or
    /// [`ConfigError::Invalid`] when the merged configuration fails
    /// validation.
    pub fn load(path: Option<&str>, cli: &CliOverrides) -> ConfigResult<Self> {
        match path {
            Some(path) => {
                let config = load_config(path)?;
                Self::resolve_with_source(config, cli, ConfigSource::File(path.into()))
            }
            None => Self::resolve_with_source(Config::default(), cli, ConfigSource::Defaults),
        }
    }

    fn resolve_with_source(
        mut config: Config,
        cli: &CliOverrides,
        source: ConfigSource,
    ) -> ConfigResult<Self> {
        config.apply_overrides(cli);
        config.validate()?;
        Ok(Self {
            config,
            source,
            cli_overridden: cli.overridden_paths(),
        })
    }

    /// The validated configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Consume the resolution and return the validated configuration.
    pub fn into_config(self) -> Config {
        self.config
    }

    /// Where the raw configuration came from.
    pub fn source(&self) -> &ConfigSource {
        &self.source
    }

    /// Dot-paths forced by CLI overrides, for source attribution.
    pub fn cli_overridden(&self) -> &BTreeSet<String> {
        &self.cli_overridden
    }
}

macro_rules! config_error {
    ($($arg:tt)*) => {
        ConfigError::invalid(format!($($arg)*))
    };
}

macro_rules! config_bail {
    ($($arg:tt)*) => {
        return Err(config_error!($($arg)*))
    };
}

/// Default global cap on concurrent inference requests. High enough that
/// normal traffic never sees it, low enough that a runaway client cannot grow
/// in-flight work (and its memory) without bound.
pub const DEFAULT_MAX_INFLIGHT: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub grpc: GrpcConfig,
    pub metrics: MetricsConfig,
    pub rate_limit: RateLimitConfig,
    pub logging: LoggingConfig,
    pub model_repository: ModelRepositoryConfig,
    pub features: FeaturesConfig,
    pub orchestration: OrchestrationConfig,
    /// CLI-provided defaults that override per-model config when set.
    pub model_defaults: ModelTunables,
    /// Server-level knobs (reconcile loop, file watcher, worker diagnostics).
    pub tunables: ServerTunables,
    /// P7-1 endpoint-class access control (admin/inference/health × http/grpc).
    /// Default (unconfigured) = admin loopback fail-closed, inference/health
    /// public. Per-model `policies.auth` (enforce_auth) is a separate, finer
    /// gate that stacks on top of this coarse class gate.
    pub access_control: AccessControlConfig,
    /// Settings specific to the openai-compact (/v1) surface: the auth gate
    /// covers only the five /v1 endpoints and leaves every other protocol
    /// untouched.
    pub openai_compact: OpenaiCompactConfig,
    /// P-TRACE: full OTel configuration — traces plus the metrics SDK
    /// (exemplars) exported over OTLP/gRPC. Opt-in via `enabled=false` by
    /// default (zero cost); the SDK/exporter is also gated behind the cargo
    /// `telemetry` feature.
    pub telemetry: TelemetryConfig,
    /// C1 (resource-leak-plan): model-callback dispatch bounds.
    pub callbacks: CallbacksConfig,
    /// Round2 B5: /alerts evaluation thresholds. `features.alerts` stays the
    /// on/off switch; defaults preserve the legacy hardcoded values.
    pub alerts: AlertsConfig,
}

/// C1 (resource-leak-plan): bounds for model-callback dispatch. Dispatch is
/// fire-and-forget (spawned per request) so a slow callback never blocks
/// inference; these knobs bound the resulting task pile-up.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CallbacksConfig {
    /// Per-callback execution timeout in seconds. Default 30 — bounded so a
    /// hung callback (e.g. a blackholed audit webhook) is abandoned instead
    /// of wedging unload/shutdown (B4). Explicit 0 = off (dispatch
    /// concurrency is still bounded: fixed cap of 64 in-flight dispatches;
    /// over-cap fires are dropped and counted).
    pub timeout_secs: f32,
}

impl Default for CallbacksConfig {
    fn default() -> Self {
        Self { timeout_secs: 30.0 }
    }
}

/// Round2 B5: /alerts evaluation thresholds (queue depth + p99 latency).
/// `features.alerts` remains the on/off switch — this section only tunes the
/// values. Defaults = the legacy hardcoded AlertThresholds.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertsConfig {
    pub queue_depth_warning: i64,
    pub queue_depth_critical: i64,
    pub p99_ms_warning: f64,
    pub p99_ms_critical: f64,
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self {
            queue_depth_warning: 100,
            queue_depth_critical: 500,
            p99_ms_warning: 500.0,
            p99_ms_critical: 2000.0,
        }
    }
}

/// P7-1 access-control config. Three endpoint classes; admin and
/// inference carry per-protocol controls, health carries a single control that
/// applies to both protocols (`health: { mode: public }`). An unset cell falls
/// back to its class default (admin → loopback fail-closed; inference/health →
/// public).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AccessControlConfig {
    pub admin: ProtocolControl,
    pub inference: ProtocolControl,
    pub health: HealthControl,
}

/// Per-protocol controls for one class (admin/inference).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProtocolControl {
    #[serde(default)]
    pub http: Option<EndpointControl>,
    #[serde(default)]
    pub grpc: Option<EndpointControl>,
}

/// Health is a single control applied to both protocols (`{ mode: public }`).
/// None = class default (health public).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, transparent)]
pub struct HealthControl(pub Option<EndpointControl>);

/// One endpoint-class × protocol cell. The explicit `mode` tag avoids serde's
/// untagged-representation pitfalls.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "mode")]
pub enum EndpointControl {
    /// Explicitly open (admin escape hatch).
    #[serde(rename = "public")]
    Public,
    /// Require an API key: `key` is the header name, the secret comes from
    /// `value` / `value_env` / `value_file` (first present wins; resolved at
    /// startup so a missing env/file fails fast).
    #[serde(rename = "key")]
    Key {
        key: String,
        #[serde(default)]
        value: Option<String>,
        #[serde(default)]
        value_env: Option<String>,
        #[serde(default)]
        value_file: Option<String>,
    },
}

/// openai-compact (/v1) config (server.yaml `openai_compact:` section).
/// Uses the same EndpointControl shape as access-control: unset `auth` keeps
/// /v1 public as today, `{mode: public}` is explicitly public, and
/// `{mode: key}` requires a header key (default `authorization`, accepting
/// the OpenAI `Bearer <key>` form) with no loopback exemption. The gate is
/// mounted only on the five /v1 endpoints — v2, gRPC, custom routes, and
/// admin are unaffected.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenaiCompactConfig {
    pub auth: Option<EndpointControl>,
}

/// Server-level tunables (server.yaml `tunables:` section). Defaults preserve
/// the values that were hardcoded before these became configurable (H1-H7).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerTunables {
    /// Window to coalesce a burst of filesystem events into one reconcile run.
    pub reconcile_coalesce_secs: f32,
    /// Per-model/version cooldown between hot reloads.
    pub hot_reload_cooldown_secs: f32,
    /// File watcher debounce window.
    pub watcher_debounce_secs: f32,
    /// Timeout for one worker's FILE_CHANGED hook round-trip.
    pub file_changed_timeout_secs: f32,
    /// Max bytes of a dying worker's stderr retained for crash diagnostics.
    pub worker_stderr_tail_bytes: usize,
    /// How long to wait for an exited worker to flush its stderr.
    pub worker_stderr_drain_secs: f32,
    /// Upper bound for one `python -m lite_server unpack` invocation.
    pub unpack_timeout_secs: f32,
}

impl Default for ServerTunables {
    fn default() -> Self {
        Self {
            reconcile_coalesce_secs: 2.0,
            hot_reload_cooldown_secs: 3.0,
            watcher_debounce_secs: 2.5,
            file_changed_timeout_secs: 60.0,
            worker_stderr_tail_bytes: 64 * 1024,
            worker_stderr_drain_secs: 5.0,
            unpack_timeout_secs: 120.0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub http_port: u16,
    pub grpc_port: u16,
    pub metrics_port: u16,
    pub host: String,
    pub timeout: f32,
    pub threads: Option<usize>,
    pub cache_registry: bool,
    /// Max seconds to wait for in-flight requests during graceful shutdown.
    pub graceful_timeout: f32,
    /// Grace window (milliseconds) for the negotiated close of in-flight
    /// streams during graceful shutdown: near the end of the drain window the
    /// server asks every open stream to wrap up (same protocol as the
    /// rolling-recycle grace cancel), so cooperative clients see a normal
    /// stream end instead of a dropped connection at the backstop. 0
    /// disables the negotiated close (legacy hard-cut).
    pub shutdown_stream_grace_ms: u32,
    /// HTTP keep-alive timeout in seconds. 0 = disable keep-alive.
    pub keepalive_timeout: f32,
    /// K3/K4 (resource-leak-plan): interval in seconds between server-initiated
    /// liveness frames on streaming connections — WebSocket Ping control
    /// frames and SSE `: keepalive` comment lines. These give stalled streams
    /// a periodic send so a dead peer is detected at the next send failure,
    /// and keep intermediaries (NAT/load balancers) from dropping silent
    /// streams. 0 disables keepalive frames. This is stream-liveness, NOT the
    /// h1 idle-connection reaper — that is `keepalive_timeout`.
    pub stream_keepalive_interval_secs: f32,
    /// RN-14 (resource-leak-plan): depth of every per-stream chunk channel
    /// (worker→server ZMQ route, SSE event channel, gRPC response channel).
    /// A consumer that lags the producer by more than this truncates the
    /// stream with a synthetic Error frame. Raise it for burst-tolerant
    /// streaming (memory cost ≈ size × chunk size × concurrent streams).
    /// Default 64 (behavior unchanged). Values < 1 clamp to 1.
    pub stream_channel_size: usize,
    /// L2 (resource-leak-plan): idle timeout in seconds for reading the
    /// request BODY (slowloris-body guard). Idle = no body frame within the
    /// window (the timer resets as bytes flow), so large uploads are
    /// unaffected while they make progress. Streaming request bodies
    /// (h2 `/bidi`) are exempt — their idle gaps are legal. 0 disables
    /// (default; behavior unchanged). A stalled body is cut with a 4xx-class
    /// error and the connection is reusable/closed per h1 rules.
    pub request_body_timeout_secs: f32,
    /// K6 (resource-leak-plan, D5): HTTP/2 keepalive PING interval in seconds
    /// for the HTTP server (TLS ALPN / h2c). None (default) = off. hyper h2
    /// has no idle reaper — PING only detects DEAD peers (a lost ack within
    /// `http2_keepalive_timeout_secs` closes the connection); live-but-idle
    /// h2 connections are the client's pool, by design. Distinct from
    /// `grpc.http2_keepalive_*` (tonic endpoint, different surface).
    pub http2_keepalive_interval_secs: Option<f32>,
    /// K6: how long the server waits for a h2 PING ack before closing the
    /// connection. Only meaningful with `http2_keepalive_interval_secs` set
    /// (a timeout without an interval logs a startup warning and is ignored).
    pub http2_keepalive_timeout_secs: Option<f32>,
    /// P4-1/P7-2: filesystem mode (chmod) applied to a UDS `server.host`
    /// (`unix:/path`). The HTTP UDS serves health/inference AND admin on one
    /// socket, so the default 0o666 lets any local process reach admin
    /// endpoints when admin is unconfigured (a UDS peer is treated as
    /// loopback). On multi-tenant hosts set 0o600 (owner-only), or front admin
    /// via a separate `grpc.admin_bind` UDS (P7-2 forces that one to 0o600).
    pub socket_mode: u32,
    /// gzip response compression (P1-4). Default false. SSE responses are
    /// excluded (per-event flush semantics); WS upgrades are unaffected.
    pub compression: bool,
    /// gzip request-body decompression. Default false. Applies to ALL HTTP
    /// routes (inference AND admin) except `/bidi`, which stays 415 (frame
    /// timeliness). Decompressed bytes count against `max_request_body_bytes`
    /// (zip-bomb guard). Side effect when enabled: gzipped admin uploads
    /// (e.g. .lma) are transparently decoded instead of stored compressed.
    pub request_decompression: bool,
    /// TLS server certificate chain PEM path (P5-1). Must be set together with
    /// `tls_key_path`; setting only one is a startup error. Mutually exclusive
    /// with a UDS `server.host`.
    pub tls_cert_path: Option<String>,
    /// TLS private key PEM path (P5-1). See `tls_cert_path`.
    pub tls_key_path: Option<String>,
    /// Client CA bundle PEM path (P5-1): when set, client certificates are
    /// REQUIRED (mTLS). Requires cert+key (setting it alone is an error).
    pub mtls_ca_path: Option<String>,
    /// Minimum TLS version (P5-1): "1.2" (default) or "1.3".
    pub tls_min_version: Option<String>,
    /// Extra Origin allowlist for the admin CSRF guard, for reverse-proxy
    /// deployments: the proxy relays the browser's `Origin` but rewrites
    /// `Host`, so the guard's Host comparison can never match the operator's
    /// UI origin. Entries are exact normalized origins
    /// (`scheme://host[:port]`, default-port and case-insensitive), e.g.
    /// `https://console.example`. Empty (default) = no extra trust.
    pub trusted_origins: Vec<String>,
    /// P8-1: how long a `sequence_id → worker` affinity mapping is kept after
    /// its last use before the 60s cleanup sweep evicts it.
    pub sequence_ttl_secs: f32,
    /// P8-1: upper bound on tracked `sequence_id` entries (approximate LRU once
    /// exceeded). Bounds memory for unauthenticated sequence hints.
    pub max_sequences: usize,
    /// P8-1 (B2): when an affinity worker's in-flight count exceeds the
    /// least-loaded worker's by more than this absolute amount, fall back to
    /// power-of-two selection (SGLang `--balance-abs-threshold` semantics).
    /// 0 disables the absolute check.
    pub balance_abs_threshold: u32,
    /// P8-1 (B2): relative load-threshold complement to `balance_abs_threshold`
    /// (SGLang `--balance-rel-threshold`, as a multiplier, e.g. 1.5 = +50%).
    /// 0.0 disables the relative check.
    pub balance_rel_threshold: f32,
    /// P9-1 DecoupledInfer: server-side idle timeout (seconds) for a decoupled
    /// stream — if no chunk arrives within this window, the server closes the
    /// stream and cancels the worker (reclaims a channel the model left open).
    /// 0 disables the idle timeout (stream lives until model close / cancel).
    pub decoupled_idle_timeout_secs: f32,
    /// P10 (D40): global cap on concurrent streaming ensemble DAGs. Streaming
    /// bypasses the queue (no backpressure), so an ensemble fan-out has no
    /// global memory bound — this semaphore is the knob (§6.3.1: default 128
    /// bounds worst-case streaming residency ≈ 128 × 64 × c_max). Exceeding
    /// it rejects immediately with 429/ResourceExhausted (no queueing — the
    /// pre-layers already waited in the queue once). 0 = unlimited.
    pub max_concurrent_streaming_dags: usize,
    /// P-FLOW (§4.0.9): global in-flight admission cap for *inference*
    /// requests. When > 0, inference requests beyond this concurrent count are
    /// rejected with 503 / gRPC Unavailable (+ Retry-After). Health/admin
    /// endpoints are exempt (probes must stay reachable under load). Defaults
    /// to [`DEFAULT_MAX_INFLIGHT`] so concurrency is bounded out of the box;
    /// 0 = unlimited.
    pub max_inflight: usize,
    /// D7 (resource-leak-plan): hard cap on open HTTP connections (TCP + TLS;
    /// UDS is loopback-only and exempt). max_inflight bounds REQUESTS; this
    /// bounds CONNECTIONS — a flood of idle or slow connections cannot exhaust
    /// fds. Over-cap connections are closed at accept (no response is possible
    /// before the connection exists). 0 = unlimited (default; unchanged).
    pub max_connections: usize,
    /// P-FLOW (§4.0.9): per-request body size cap in bytes. HTTP bodies
    /// exceeding it return 413 and gRPC messages return ResourceExhausted.
    /// Default 64 MiB (67_108_864). Memory budget: peak ≈ this × concurrent
    /// in-flight requests; size your instance accordingly or lower this limit
    /// when concurrency is high.
    pub max_request_body_bytes: Option<usize>,
    /// F11b: per-request cap on the total bytes accepted by the model
    /// repository upload endpoints. None (default) = unlimited — any
    /// numeric default would reject legitimate multi-GB artifacts, and
    /// this differs from `max_request_body_bytes` (inference request-body
    /// semantics, enforced by the body limit layer). Exceeding it is a
    /// 413; the streaming count is enforced per multipart field.
    pub max_upload_bytes: Option<u64>,
    /// P-XFF: trusted-proxy CIDRs (or bare IPs) whose `X-Forwarded-For` /
    /// `X-Real-IP` headers are honored for client-IP cleansing. Empty
    /// (default) = fail-safe: the direct TCP peer is always used and client
    /// proxy headers are ignored (prevents forged-IP rate-limit bypass). A
    /// fronting gateway/proxy must be listed here for its forwarded client
    /// IPs to reach rate-limiting. Invalid entries fail at startup.
    #[serde(default)]
    pub trusted_proxies: Vec<String>,
    /// P-CORS: global CORS policy (applied when no per-model `policies.cors`
    /// override matches, and to non-model routes). None (default) = CORS
    /// pass-through (no headers attached). See `CorsPolicy`.
    #[serde(default)]
    pub cors: Option<CorsPolicy>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_port: 8000,
            grpc_port: 8001,
            metrics_port: 8002,
            host: "0.0.0.0".to_string(),
            timeout: 30.0,
            threads: None,
            cache_registry: false,
            graceful_timeout: 30.0,
            shutdown_stream_grace_ms: 2000,
            keepalive_timeout: 5.0,
            stream_keepalive_interval_secs: 30.0,
            stream_channel_size: 64,
            request_body_timeout_secs: 0.0,
            http2_keepalive_interval_secs: None,
            http2_keepalive_timeout_secs: None,
            socket_mode: 0o666,
            compression: false,
            request_decompression: false,
            tls_cert_path: None,
            tls_key_path: None,
            mtls_ca_path: None,
            tls_min_version: None,
            sequence_ttl_secs: 3600.0,
            max_sequences: 65536,
            balance_abs_threshold: 2,
            balance_rel_threshold: 1.5,
            decoupled_idle_timeout_secs: 300.0,
            max_inflight: DEFAULT_MAX_INFLIGHT,
            max_connections: 0,
            max_concurrent_streaming_dags: 128,
            max_request_body_bytes: Some(64 * 1024 * 1024), // 64 MiB
            max_upload_bytes: None,
            trusted_origins: Vec::new(),
            trusted_proxies: Vec::new(),
            cors: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GrpcConfig {
    pub enabled: bool,
    /// gRPC bind target (P4-1). None = follow `server.host`, falling back to
    /// TCP `127.0.0.1` when `server.host` is a Unix socket — gRPC stays on TCP
    /// unless this is explicitly set to `unix:/path` to bind a UDS. See
    /// `grpc::resolve_grpc_host`.
    pub host: Option<String>,
    /// P7-2: separate admin bind target (`host:port` or `unix:/path`). When set,
    /// a SECOND tonic server is spawned: Admin + health bind here, the main port
    /// keeps LiteServer + health (Admin is removed from the main port). Gives
    /// transport isolation on top of P7-1's logical (class) isolation. A `unix:`
    /// admin_bind defaults to owner-only 0o600 (a world-writable admin socket
    /// would let any local user bypass fail-closed — rejected at startup).
    pub admin_bind: Option<String>,
    /// Unix socket file permission for the gRPC UDS (P4-1), as a decimal mode
    /// (e.g. 438 = 0o666). Default 0o666 for the inference socket — admin UDS
    /// uses a stricter 0o600 (P7-2). Applied via chmod on cfg(unix) only.
    pub socket_mode: u32,
    /// HTTP/2 keepalive ping interval in seconds (P1-2). None = disabled.
    pub http2_keepalive_interval_secs: Option<u64>,
    /// HTTP/2 keepalive ping-ack timeout in seconds (P1-2). Effective default
    /// is 20s when the interval is set; configuring it without an interval
    /// never takes effect (startup warns).
    pub http2_keepalive_timeout_secs: Option<u64>,
    /// HTTP/2 adaptive flow-control window (P1-2): grows the window with BDP.
    /// Default false (tonic/hyper fixed 64KB connection window).
    pub http2_adaptive_window: bool,
    /// HTTP/2 max frame size in bytes (P1-2). None = tonic default (16KB);
    /// 256KB–1MB avoids frame-splitting overhead for large/streaming payloads.
    pub http2_max_frame_size: Option<u32>,
    /// gzip response compression on the LiteServer service (P1-3).
    /// Default false; Admin/health services are never compressed.
    pub response_compression: bool,
    /// TLS server certificate chain PEM path (P5-1). Must be set together with
    /// `tls_key_path`; setting only one is a startup error. Mutually exclusive
    /// with a UDS `grpc.host`.
    pub tls_cert_path: Option<String>,
    /// TLS private key PEM path (P5-1). See `tls_cert_path`.
    pub tls_key_path: Option<String>,
    /// Client CA bundle PEM path (P5-1): when set, client certificates are
    /// REQUIRED (mTLS). Requires cert+key (setting it alone is an error).
    pub mtls_ca_path: Option<String>,
    /// Minimum TLS version (P5-1): "1.2" (default) or "1.3".
    pub tls_min_version: Option<String>,
    /// gRPC server reflection (opt-in). Default false. When true, the
    /// v1 reflection service is mounted (main router, and the admin router when
    /// `admin_bind` is set) so grpcurl/grpcui can discover LiteServer/Admin/
    /// health without a local proto copy. Carries the Admin access class
    /// (schema metadata is admin-plane information): fail-closed to loopback
    /// unless `access_control` admin credentials are configured.
    pub reflection: bool,
}

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            host: None,
            admin_bind: None,
            socket_mode: 0o666,
            http2_keepalive_interval_secs: None,
            http2_keepalive_timeout_secs: None,
            http2_adaptive_window: false,
            http2_max_frame_size: None,
            response_compression: false,
            tls_cert_path: None,
            tls_key_path: None,
            mtls_ca_path: None,
            tls_min_version: None,
            reflection: false,
        }
    }
}

/// Resolved TLS file group for one side (HTTP or gRPC), P5-1. Produced by
/// `tls_settings()` only when cert+key are both set (pair consistency is
/// enforced by `Config::validate`, which runs before this is consulted).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsSettings {
    pub cert_path: String,
    pub key_path: String,
    pub mtls_ca_path: Option<String>,
    /// "1.2" (default) or "1.3" — validated values only.
    pub min_version: String,
}

impl ServerConfig {
    /// TLS is enabled iff cert+key are both set.
    pub fn tls_settings(&self) -> Option<TlsSettings> {
        tls_settings_from(
            self.tls_cert_path.as_deref(),
            self.tls_key_path.as_deref(),
            self.mtls_ca_path.as_deref(),
            self.tls_min_version.as_deref(),
        )
    }

    /// P-XFF: parse `trusted_proxies` into CIDR networks, fail-fast on any
    /// unparseable entry (names the offending value in the error). Empty →
    /// empty vec (fail-safe: client proxy headers ignored, peer used).
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] naming the entry when it is neither a
    /// CIDR network nor an IP address.
    pub fn trusted_networks(&self) -> ConfigResult<Vec<ipnet::IpNet>> {
        self.trusted_proxies
            .iter()
            .map(|entry| {
                crate::client_ip::parse_network(entry).ok_or_else(|| {
                    config_error!(
                        "server.trusted_proxies entry \"{entry}\" is not a valid CIDR or IP address"
                    )
                })
            })
            .collect()
    }
}

impl GrpcConfig {
    /// TLS is enabled iff cert+key are both set.
    pub fn tls_settings(&self) -> Option<TlsSettings> {
        tls_settings_from(
            self.tls_cert_path.as_deref(),
            self.tls_key_path.as_deref(),
            self.mtls_ca_path.as_deref(),
            self.tls_min_version.as_deref(),
        )
    }
}

fn tls_settings_from(
    cert: Option<&str>,
    key: Option<&str>,
    ca: Option<&str>,
    min_version: Option<&str>,
) -> Option<TlsSettings> {
    match (cert, key) {
        (Some(c), Some(k)) => Some(TlsSettings {
            cert_path: c.to_string(),
            key_path: k.to_string(),
            mtls_ca_path: ca.map(String::from),
            min_version: min_version.unwrap_or("1.2").to_string(),
        }),
        _ => None,
    }
}

/// Shared per-side TLS structural checks (P5-1). `side` is "server" or "grpc"
/// for error messages that name the exact YAML path.
fn validate_tls_side(
    side: &str,
    cert: Option<&str>,
    key: Option<&str>,
    ca: Option<&str>,
    min_version: Option<&str>,
    is_uds: bool,
) -> ConfigResult<()> {
    match (cert, key) {
        (Some(_), None) => config_bail!(
            "{side}.tls_cert_path is set but {side}.tls_key_path is not — TLS requires both"
        ),
        (None, Some(_)) => config_bail!(
            "{side}.tls_key_path is set but {side}.tls_cert_path is not — TLS requires both"
        ),
        _ => {}
    }
    let tls_enabled = cert.is_some() && key.is_some();
    if ca.is_some() && !tls_enabled {
        config_bail!(
            "{side}.mtls_ca_path requires {side}.tls_cert_path and {side}.tls_key_path (mTLS without a server certificate is meaningless)"
        );
    }
    if tls_enabled && is_uds {
        config_bail!(
            "{side} TLS is mutually exclusive with a UDS bind — a Unix socket is already peer-credentialed; remove the unix: host or the TLS settings"
        );
    }
    if let Some(v) = min_version {
        if v != "1.2" && v != "1.3" {
            config_bail!("{side}.tls_min_version must be \"1.2\" or \"1.3\", got \"{v}\"");
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MetricsConfig {
    pub enabled: bool,
    /// Bind address for the dedicated metrics listener. `None` follows
    /// `server.host` (the historical behaviour), which defaults to `0.0.0.0`.
    /// The listener serves `/metrics` with NO authentication, so a non-loopback
    /// value exposes every metric to anyone who can route to the port; set a
    /// loopback address (and scrape through a proxy) when that is not intended.
    pub host: Option<String>,
    /// GIE/EPP metric namespace (P2-1 extension, D32):
    /// `{namespace}:total_queued_requests` / `{namespace}:kv_cache_utilization`
    /// are exposed on /metrics for vLLM-style scrapers. An invalid namespace
    /// fails fast at startup (checked by register_gie_metrics).
    pub metric_namespace: String,
    /// Round2 B6: timeline ring capacity (points per model/version).
    pub timeline_max_points: usize,
    /// Round2 B6: timeline sampling interval in seconds (sampler loop clamped
    /// to >= 1; the aggregator throttle treats 0 as "no throttle").
    pub timeline_sample_interval_secs: u64,
    /// Round2 B6: p99 sliding-window sample cap per model/version.
    pub p99_window_max_samples: usize,
    /// Round2 B6: p99 sliding-window age bound in seconds. 0 (default) = off
    /// (legacy behavior: count-bounded only).
    pub p99_window_max_age_secs: f64,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            host: None,
            metric_namespace: "liteserver".to_string(),
            timeline_max_points: 30,
            timeline_sample_interval_secs: 10,
            p99_window_max_samples: 1000,
            p99_window_max_age_secs: 0.0,
        }
    }
}

/// OTLP transport protocol (P-TRACE).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TelemetryProtocol {
    #[default]
    Grpc,
    Http,
}

/// P-TRACE: full OpenTelemetry configuration.
///
/// Two opt-in levels: (1) the cargo `telemetry` feature (compile-time, gates
/// the SDK/exporter); (2) the runtime `enabled` flag (false by default, zero
/// cost). `metrics_enabled` separately gates the OTel metrics SDK plus
/// exemplars (layered over the existing prometheus pipeline, defaults
/// unchanged).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TelemetryConfig {
    /// Master switch. False means no OTel layer/propagator is registered (zero
    /// cost) and behavior matches a build without OTel.
    pub enabled: bool,
    /// OTLP collector endpoint (gRPC default 4317, HTTP default 4318).
    pub otlp_endpoint: String,
    /// OTLP transport protocol. gRPC (tonic 0.13) this period; http reserved.
    pub protocol: TelemetryProtocol,
    /// General sample ratio: `ParentBased(TraceIdRatioBased(sample_ratio))`.
    pub sample_ratio: f64,
    /// Health/admin probes are frequent and sampled separately; 0 disables
    /// probe spans.
    pub health_admin_sample_ratio: f64,
    /// `service.name` resource attribute.
    pub service_name: String,
    /// Additional resource attributes (merged with `OTEL_RESOURCE_ATTRIBUTES`).
    pub resource_attributes: std::collections::HashMap<String, String>,
    /// OTLP exporter auth headers/tokens, e.g. `{"Authorization":"Bearer ..."}`.
    pub otlp_headers: std::collections::HashMap<String, String>,
    /// BatchSpanProcessor / PeriodicReader export interval (milliseconds).
    pub export_interval_millis: u64,
    /// BatchSpanProcessor maximum queue length.
    pub max_queue_size: usize,
    /// OTel metrics SDK (C4 exemplars) switch: additionally records a
    /// request-duration histogram (observed in the active span so exemplars
    /// carry trace_id) exported over OTLP/metrics. The prometheus pipeline is
    /// unchanged.
    pub metrics_enabled: bool,
    /// Metrics exemplar filter (`trace_based`): only sampled spans' observations
    /// carry an exemplar.
    pub exemplars_enabled: bool,
    /// Inbound baggage key allowlist (W3C keys are lowercase and matched
    /// exactly). Empty by default means reject all, so baggage is not forwarded
    /// to workers.
    pub baggage_allowlist: Vec<String>,
    /// Maximum inbound baggage entries kept (truncated in order after the
    /// allowlist match).
    pub baggage_max_entries: usize,
    /// Byte cap for one inbound baggage entry (key+value); oversized entries
    /// are dropped.
    pub baggage_max_entry_bytes: usize,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            otlp_endpoint: "http://localhost:4317".to_string(),
            protocol: TelemetryProtocol::Grpc,
            sample_ratio: 1.0,
            health_admin_sample_ratio: 0.0,
            service_name: "lite-server".to_string(),
            resource_attributes: std::collections::HashMap::new(),
            otlp_headers: std::collections::HashMap::new(),
            export_interval_millis: 5000,
            max_queue_size: 2048,
            metrics_enabled: false,
            exemplars_enabled: false,
            baggage_allowlist: Vec::new(),
            baggage_max_entries: 16,
            baggage_max_entry_bytes: 128,
        }
    }
}

/// Server-wide rate-limiter tuning.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimitConfig {
    /// Hard cap on the number of distinct rate-limit buckets (per IP / route
    /// key). Bounds memory under spoofed-source floods where every request
    /// carries a new source IP. 0 = unbounded.
    pub max_buckets: usize,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            max_buckets: 65_536,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    pub info_output: Option<String>,
    pub error_output: Option<String>,
    /// Rotation strategy: "none", "size", "daily", "hourly"
    pub rotation: String,
    /// Max log file size in MB (when rotation=size)
    pub max_size: usize,
    /// Number of rotated log files to keep
    pub backup_count: usize,
    /// Inject the system hostname into log filenames (server.log -> `server-<host>.log`)
    pub hostname_in_log_name: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            info_output: None,
            error_output: None,
            rotation: "none".to_string(),
            max_size: 100,
            backup_count: 7,
            hostname_in_log_name: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ModelRepositoryConfig {
    pub path: String,
}

impl Default for ModelRepositoryConfig {
    fn default() -> Self {
        Self {
            path: "./model_repo".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct FeaturesConfig {
    pub timeline: bool,
    pub custom_metrics: bool,
    pub alerts: bool,
    pub version_compare: bool,
    pub streaming: bool,
    pub grpc_streaming: bool,
    pub sse: bool,
    pub websocket_streaming: bool,
    /// HTTP/2 bidirectional streaming endpoint (D3).
    /// Default true — gated on `streaming && http_bidi` for route mounting.
    pub http_bidi: bool,
    /// HTTP decoupled streaming (SSE + WebSocket). When true, the decoupled
    /// endpoints are mounted alongside the coupled ones (gated on the
    /// transport's own toggle: `streaming && sse && decoupled` for SSE,
    /// `streaming && websocket_streaming && decoupled` for WS). Default true.
    pub decoupled: bool,
    pub streaming_metrics: bool,
    /// M4: vendor-neutral accelerator metrics — mount GET /metrics/accelerator
    /// and record worker-reported readings into the
    /// `lite_server_accelerator_*` families. Default true: the families are
    /// server-fixed with cardinality-capped labels (unlike the worker-named
    /// custom_metrics, which stays opt-in) and there is no background sampler
    /// (unlike timeline) — zero cost until a model reports.
    pub accelerator_metrics: bool,
    /// P5-2 (D16): allow an `x-lite-version` pin to bypass weighted routing
    /// with the same gate on HTTP and gRPC. False by default because a pin can
    /// bypass canary weights in production; enable only in canary/debug setups.
    pub canary_override: bool,
}

impl Default for FeaturesConfig {
    fn default() -> Self {
        Self {
            timeline: false,
            custom_metrics: false,
            alerts: true,
            version_compare: false,
            streaming: true,
            grpc_streaming: true,
            sse: true,
            websocket_streaming: true,
            http_bidi: true,
            decoupled: true,
            streaming_metrics: true,
            accelerator_metrics: true,
            canary_override: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OrchestrationConfig {
    pub control_mode: String,
    pub poll_interval: u64,
    pub load_models: Vec<String>,
    pub models: Vec<ModelStrategyConfig>,
}

impl Default for OrchestrationConfig {
    fn default() -> Self {
        Self {
            control_mode: "explicit".to_string(),
            // Resync backstop for the reconcile task; directory events
            // trigger near-real-time reconciles in between (§P2).
            poll_interval: 30,
            load_models: vec![],
            models: vec![],
        }
    }
}

/// Single field list for every `ModelTunables` overlay rule.
///
/// Adding a tunable touches the struct field and this list; `apply_to`,
/// `merge_from`, and the CLI source-label map are generated from it instead of
/// being three hand-maintained copies.
macro_rules! for_each_tunable {
    ($m:ident $(, $arg:ident)*) => {
        $m!($($arg,)* max_queue_size, usize);
        $m!($($arg,)* max_requests, usize);
        $m!($($arg,)* max_requests_jitter, usize);
        $m!($($arg,)* recycle_max_percent, usize);
        $m!($($arg,)* count_streams_toward_max_requests, bool);
        $m!($($arg,)* recycle_stream_drain_timeout_secs, f32);
        $m!($($arg,)* max_concurrent_streams, usize);
        $m!($($arg,)* recycle_stream_grace_ms, u32);
        $m!($($arg,)* request_timeout, f32);
        $m!($($arg,)* health_check_interval, f32);
        $m!($($arg,)* ejection_error_threshold, usize);
        $m!($($arg,)* ejection_timeout, f32);
        $m!($($arg,)* ejection_max_percent, usize);
        $m!($($arg,)* ejection_max_timeout, f32);
        $m!($($arg,)* max_retries, usize);
        $m!($($arg,)* startup_timeout, f32);
        $m!($($arg,)* health_check_timeout, f32);
        $m!($($arg,)* health_check_kill_threshold, usize);
        $m!($($arg,)* worker_kill_timeout, f32);
    };
}

macro_rules! tunable_apply {
    ($self:ident, $model:ident, $field:ident, $ty:ty) => {
        if let Some(v) = $self.$field {
            $model.$field = v;
        }
    };
}

macro_rules! tunable_merge {
    ($self:ident, $other:ident, $field:ident, $ty:ty) => {
        if $other.$field.is_some() {
            $self.$field = $other.$field;
        }
    };
}

macro_rules! tunable_path {
    ($out:ident, $tunables:ident, $field:ident, $ty:ty) => {
        if $tunables.$field.is_some() {
            $out.insert(concat!("model_defaults.", stringify!($field)).to_string());
        }
    };
}

/// Per-model tunables as optional overrides — the single definition shared by
/// `Config::model_defaults` (config.yaml) and `CliOverrides::tunables` (CLI).
/// Adding a tunable touches: one field here, one line in apply_to, one line
/// in merge_from, plus the resolved field in ModelConfig.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ModelTunables {
    pub max_queue_size: Option<usize>,
    pub max_requests: Option<usize>,
    /// Jitter range for max_requests to prevent thundering herd on worker recycle.
    pub max_requests_jitter: Option<usize>,
    /// Max % of workers that may roll-recycle at once (1-100).
    pub recycle_max_percent: Option<usize>,
    /// Count streaming requests toward the max_requests budget (see ModelConfig).
    pub count_streams_toward_max_requests: Option<bool>,
    /// Stream drain bound (seconds) for rolling recycle (see ModelConfig).
    pub recycle_stream_drain_timeout_secs: Option<f32>,
    /// Per-version stream concurrency cap (see ModelConfig).
    pub max_concurrent_streams: Option<usize>,
    /// Recycle eviction grace window in ms (see ModelConfig).
    pub recycle_stream_grace_ms: Option<u32>,
    pub request_timeout: Option<f32>,
    pub health_check_interval: Option<f32>,
    // Worker resilience (§3).
    pub ejection_error_threshold: Option<usize>,
    pub ejection_timeout: Option<f32>,
    pub ejection_max_percent: Option<usize>,
    pub ejection_max_timeout: Option<f32>,
    pub max_retries: Option<usize>,
    pub startup_timeout: Option<f32>,
    pub health_check_timeout: Option<f32>,
    /// Consecutive health-probe failures before killing + respawning the worker.
    pub health_check_kill_threshold: Option<usize>,
    pub worker_kill_timeout: Option<f32>,
    pub hook_http_timeout: Option<f32>,
}

impl ModelTunables {
    /// Apply these defaults to a ModelConfig (per-model at load time).
    pub fn apply_to(&self, model: &mut ModelConfig) {
        for_each_tunable!(tunable_apply, self, model);
        if let Some(v) = self.hook_http_timeout {
            model.hooks.hook_http_timeout = v;
        }
    }

    /// Overlay fields set in `other` on top of `self` (CLI overrides win over
    /// config.yaml model_defaults).
    pub fn merge_from(&mut self, other: &ModelTunables) {
        for_each_tunable!(tunable_merge, self, other);
        if other.hook_http_timeout.is_some() {
            self.hook_http_timeout = other.hook_http_timeout;
        }
    }

    /// Add the CLI source labels for every set tunable.
    pub(crate) fn insert_overridden_paths(&self, out: &mut std::collections::BTreeSet<String>) {
        for_each_tunable!(tunable_path, out, self);
        if self.hook_http_timeout.is_some() {
            out.insert("model_defaults.hook_http_timeout".to_string());
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ModelStrategyConfig {
    pub name: String,
    pub load_policy: String,
    pub versions_to_load: Vec<String>,
    pub default_version: Option<String>,
    pub max_loaded_versions: Option<usize>,
    /// Initial traffic weights per version (§4.3 canary). Applied to
    /// `ModelEntry.weights`; versions not listed get weight 0.
    pub weights: Option<std::collections::HashMap<String, u32>>,
}

impl Default for ModelStrategyConfig {
    fn default() -> Self {
        Self {
            name: "".to_string(),
            load_policy: "explicit".to_string(),
            versions_to_load: vec![],
            default_version: None,
            max_loaded_versions: None,
            weights: None,
        }
    }
}

/// HTTP hook configuration for worker lifecycle events.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpHookConfig {
    pub url: String,
    #[serde(default = "default_http_method")]
    pub method: String,
    pub body_template: Option<String>,
}

fn default_http_method() -> String {
    "POST".to_string()
}

/// Worker lifecycle hook configuration.
/// Shell commands and HTTP hooks are both fire-and-forget, non-blocking.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerHooksConfig {
    pub on_ready: Option<String>,
    pub on_exit: Option<String>,
    pub on_error: Option<String>,
    pub on_ready_http: Option<HttpHookConfig>,
    pub on_exit_http: Option<HttpHookConfig>,
    pub on_error_http: Option<HttpHookConfig>,
    /// Seconds before a lifecycle hook times out (§3). Bounds HTTP hook
    /// requests AND shell hook commands (B2: a hung `sh -c` hook is killed
    /// and reaped instead of parking forever).
    pub hook_http_timeout: f32,
}

impl Default for WorkerHooksConfig {
    fn default() -> Self {
        Self {
            on_ready: None,
            on_exit: None,
            on_error: None,
            on_ready_http: None,
            on_exit_http: None,
            on_error_http: None,
            hook_http_timeout: 5.0,
        }
    }
}

// ===== Per-model policies (declared in model config.yaml, enforced by Rust) =====

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitPolicy {
    pub requests_per_minute: f64,
    #[serde(default = "default_rl_key")]
    pub key: String, // "route" | "ip"
    #[serde(default)]
    pub burst: Option<f64>, // None → 1.5× rpm
}

fn default_rl_key() -> String {
    "route".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CorsPolicy {
    pub allow_origins: Vec<String>,
    pub allow_methods: Vec<String>,
    pub allow_headers: Vec<String>,
    /// P-CORS: response headers exposed to the browser (e.g. x-request-id,
    /// x-processing-time-ms). Empty = none exposed.
    pub expose_headers: Vec<String>,
    /// P-CORS: send `Access-Control-Allow-Credentials: true`. Default false.
    /// When true, `allow_origins` must NOT include `*` (a wildcard is inert
    /// under exact Origin matching, but a real browser never sends Origin `*`
    /// — configure explicit origins instead).
    pub allow_credentials: bool,
    /// P-CORS: preflight cache duration in seconds. Default 7200 (Chrome's
    /// cap; values above it are clamped by the browser).
    pub max_age_secs: u32,
}

impl Default for CorsPolicy {
    fn default() -> Self {
        Self {
            allow_origins: Vec::new(),
            allow_methods: Vec::new(),
            allow_headers: Vec::new(),
            expose_headers: Vec::new(),
            allow_credentials: false,
            max_age_secs: 7200,
        }
    }
}

fn default_auth_header() -> String {
    "X-API-Key".into()
}

/// `deny_unknown_fields` is load-bearing, not tidiness: without it a typo'd
/// field name is silently dropped by serde, and `keys` then defaults to `[]`,
/// whose documented meaning is "any non-empty value passes"
/// (`http/handlers/mod.rs::enforce_auth`). So `keys: [...]` mis-spelled as
/// `key: [...]` turns a declared API-key allowlist into an open gate with no
/// warning anywhere — the model still loads and serves. Failing the parse
/// instead makes the mistake immediately visible.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthPolicy {
    /// Header carrying the API key.
    #[serde(default = "default_auth_header")]
    pub header: String,
    /// Allowed keys. Empty = any non-empty value passes. Entries of the form
    /// `${VAR}` are expanded from the environment at config load; an unset
    /// variable fails the load (fail-closed).
    #[serde(default)]
    pub keys: Vec<String>,
}

/// Presence enables per-request access logging for the model.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestLogPolicy {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ModelPolicies {
    pub rate_limit: Option<RateLimitPolicy>,
    pub cors: Option<CorsPolicy>,
    pub auth: Option<AuthPolicy>,
    pub request_log: Option<RequestLogPolicy>,
    /// P-WARM (§4.3): model warmup before serving. Default None = disabled
    /// (no behavior change). When enabled, the version stays `WarmingUp`
    /// (NOT_SERVING) until N dummy inferences complete; failure marks it
    /// `Failed` (D33).
    pub warmup: Option<WarmupPolicy>,
}

impl ModelPolicies {
    /// True when no policy is configured at all.
    pub fn is_empty(&self) -> bool {
        self.rate_limit.is_none()
            && self.cors.is_none()
            && self.auth.is_none()
            && self.request_log.is_none()
            && self.warmup.is_none()
    }
}

/// P-WARM (§4.3): warm a freshly loaded model with dummy inference before it
/// becomes `Ready` (D33: warmup blocks readiness). Each sample is the raw
/// `/predict` request body stored in a file — the same JSON a real request
/// carries — so it exercises the engine's lazy init (CUDA graph capture /
/// torch.compile / allocator pools) at load time, not on the first user
/// request. Disabled by default.
///
/// **M7 (major hard switch):** the legacy single-sample
/// `dummy_input_ref`/`iterations` form was removed and replaced by the
/// `samples` list (covering production input shapes/batches, following the
/// Triton ModelWarmup model). The old fields survive only as a migration
/// sentinel: their presence fails fast and points at
/// `docs/migration.md#M7`, never silently ignored (silently skipping warmup
/// would quietly restore the first-request spike).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WarmupPolicy {
    /// Master switch. False = warmup skipped (version goes straight to Ready).
    pub enabled: bool,
    /// G1: coverage scope. `worker` (default) runs the full sample set on
    /// EVERY worker process — each process owns separate engine state (CUDA
    /// graph capture / torch.compile / allocator pools), so a version-wide
    /// pass would leave N-1 of N workers cold. `version` keeps the configured
    /// total (Σ samples×iterations) and round-robins units across workers.
    pub scope: WarmupScope,
    /// G2: re-warm a replacement worker after respawn (pinned to its slot,
    /// full sample set). Default true — a respawned process is cold, so
    /// skipping the re-warm would re-admit the first-request spike exactly
    /// at crash-recovery time. Only meaningful when `enabled` is true.
    pub respawn: bool,
    /// Warmup samples, consumed in order. Each = one dummy request-body file +
    /// its iteration count. Must be non-empty when `enabled` is true.
    pub samples: Vec<WarmupSample>,
    /// Per-ITERATION budget in seconds (each dummy inference is bounded
    /// individually). 0 = fall back to the model's `request_timeout`
    /// (0 there = no bound).
    pub timeout_secs: f32,
    /// G4: budget for the WHOLE warmup run in seconds (all samples x
    /// iterations x worker shares combined). 0 = no total budget (default,
    /// pre-G4 behavior). Independent of `timeout_secs` — whichever fires
    /// first fails the run (status=timeout).
    pub total_timeout_secs: f32,
    /// G5: dummy inferences in flight per worker group. 1 (default) = serial,
    /// the pre-G5 behavior. 0 is normalized to 1.
    pub concurrency: u32,
    /// G7: retries per failed unit (same worker, fixed 500ms interval).
    /// 0 (default) = fail-fast (D33).
    pub retries: u32,
    /// M7 migration sentinel — removed config shape, never consumed.
    pub dummy_input_ref: Option<String>,
    /// M7 migration sentinel — removed config shape, never consumed.
    pub iterations: Option<u32>,
}

/// G1: warmup coverage scope (see `WarmupPolicy::scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WarmupScope {
    /// Keep the configured total, round-robin units across workers.
    Version,
    /// Run the full sample set on every worker process.
    #[default]
    Worker,
}

/// One warmup sample: a dummy `/predict` request-body file run `iterations`
/// times. Distinct samples cover distinct production input shapes/batches.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WarmupSample {
    /// Path to the dummy request-body JSON file, relative to the model
    /// directory (e.g. `warmup/batch1.json`). Sent verbatim as the payload.
    pub input_ref: String,
    /// Number of dummy inferences for this sample (default 1).
    pub iterations: u32,
    /// G3a: target route. Default `/predict` = the inference pipeline via the
    /// queue; any other absolute path is dispatched as a RouteCall directly
    /// to the pinned worker (custom `@route` handlers).
    pub route: String,
    /// G3a: extra request headers carried on the sample's RequestMeta.
    pub headers: std::collections::HashMap<String, String>,
    /// G3b: execution mode. `unary` (default) = queue inference / RouteCall;
    /// `stream` = uni-stream via StreamOpen to the pinned worker, judged by
    /// the first frame (see `completion`).
    pub mode: WarmupSampleMode,
    /// G3b: when a streaming unit counts as done. Only meaningful with
    /// `mode: stream` — `None` resolves to `first_chunk` at the point of use.
    pub completion: Option<WarmupStreamCompletion>,
}

/// G3b: sample execution mode (see `WarmupSample::mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WarmupSampleMode {
    #[default]
    Unary,
    Stream,
}

/// G3b: streaming completion semantics (see `WarmupSample::completion`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WarmupStreamCompletion {
    /// First chunk (or an empty Done) — the TTFT path is warm; the stream is
    /// then cancelled, not drained, so cost stays bounded.
    #[default]
    FirstChunk,
    /// Consume the stream to Done/Error — a full streaming pass, cost scales
    /// with stream length.
    Drain,
}

impl Default for WarmupSample {
    fn default() -> Self {
        Self {
            input_ref: String::new(),
            iterations: 1,
            route: "/predict".to_string(),
            headers: std::collections::HashMap::new(),
            mode: WarmupSampleMode::default(),
            completion: None,
        }
    }
}

impl Default for WarmupPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            scope: WarmupScope::default(),
            respawn: true,
            samples: Vec::new(),
            timeout_secs: 0.0,
            total_timeout_secs: 0.0,
            concurrency: 1,
            retries: 0,
            dummy_input_ref: None,
            iterations: None,
        }
    }
}

impl WarmupPolicy {
    /// Structural validation (M7 + sanity), invoked at model-config load.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] when a removed field is still present,
    /// warmup is enabled without samples, a sample path/route is malformed, or
    /// a header key is not an HTTP token.
    pub fn validate(&self) -> ConfigResult<()> {
        if self.dummy_input_ref.is_some() || self.iterations.is_some() {
            config_bail!(
                "policies.warmup: `dummy_input_ref`/`iterations` were removed in this major \
                 (M7) — migrate to `samples: [{{input_ref: warmup/input.json, iterations: N}}]`; \
                 see docs/migration.md#M7"
            );
        }
        if self.enabled && self.samples.is_empty() {
            config_bail!(
                "policies.warmup.enabled is true but `samples` is empty — add at least one \
                 {{input_ref}} sample or disable warmup"
            );
        }
        for (i, s) in self.samples.iter().enumerate() {
            if s.input_ref.trim().is_empty() {
                config_bail!("policies.warmup.samples[{i}].input_ref must not be empty");
            }
            // G3a: route must be an absolute path; header keys must be HTTP
            // token chars (RFC 9110 tchar) — they ride RequestMeta verbatim.
            if !s.route.starts_with('/') {
                config_bail!(
                    "policies.warmup.samples[{i}].route must be an absolute path starting with '/'"
                );
            }
            // G3b: stream mode drives the inference stream (StreamOpen on
            // /predict); combining it with a custom route is unsupported —
            // reject loudly rather than silently warming the wrong thing.
            if s.mode == WarmupSampleMode::Stream && s.route != "/predict" {
                config_bail!(
                    "policies.warmup.samples[{i}]: mode 'stream' cannot be combined with \
                     a custom route ({}) — streaming route warmup is not supported",
                    s.route
                );
            }
            if s.completion.is_some() && s.mode != WarmupSampleMode::Stream {
                config_bail!(
                    "policies.warmup.samples[{i}]: 'completion' is only meaningful with mode: stream"
                );
            }
            for k in s.headers.keys() {
                let valid = !k.is_empty()
                    && k.bytes().all(|b| {
                        matches!(b,
                            b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z'
                            | b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*'
                            | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~')
                    });
                if !valid {
                    config_bail!(
                        "policies.warmup.samples[{i}].headers key {k:?} is not a valid HTTP header name"
                    );
                }
            }
        }
        Ok(())
    }

    /// Effective per-iteration timeout: own `timeout_secs`, else the model's
    /// `request_timeout` (0 = unbounded).
    pub fn effective_timeout(&self, model_request_timeout: f32) -> Option<Duration> {
        let secs = if self.timeout_secs > 0.0 {
            self.timeout_secs
        } else {
            model_request_timeout
        };
        if secs > 0.0 {
            Some(Duration::from_secs_f32(secs))
        } else {
            None
        }
    }
}

/// P-FLOW B1 (§4.0.9): action when a request waits longer than
/// `queue_timeout_secs` (Triton `QueuePolicy.timeout_action`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum QueueTimeoutAction {
    /// Let `request_timeout` govern (no proactive rejection) — the default.
    #[default]
    Delay,
    /// Return 503 / gRPC Unavailable once the queue delay elapses.
    Reject,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ModelConfig {
    pub name: String,
    /// Runtime that executes this model version. Orthogonal to
    /// [`ModelType`](crate::registry::types::ModelType), which describes model
    /// shape (model vs ensemble).
    pub backend: crate::domain::BackendKind,
    /// Backend manifest path, relative to the version directory. Required for
    /// non-Python backends; ignored for Python.
    pub backend_manifest: Option<String>,
    /// Worker executable path, relative to the version directory. Required for
    /// the Rust backend; ignored for Python.
    pub backend_executable: Option<String>,
    pub max_batch_size: usize,
    pub batch_timeout: f32,
    pub stream: bool,
    pub continuous_batching: bool,
    pub accelerator: Option<String>,
    pub devices: Option<serde_json::Value>,
    pub workers_per_device: Option<usize>,
    /// Max number of workers spawned+handshaken concurrently at load time.
    /// None/1 = serial (legacy). >1 overlaps weight loading across workers —
    /// same-device workers then load concurrently, so size it against GPU
    /// memory headroom.
    pub startup_concurrency: Option<usize>,
    pub max_queue_size: usize,
    pub hot_reload: bool,
    pub hot_reload_patterns: Vec<String>,
    pub adaptive_batching: bool,
    pub min_batch_timeout: f32,
    pub adaptive_queue_threshold: usize,
    /// Per-request hard timeout in seconds. 0 = disabled.
    pub request_timeout: f32,
    /// Auto-restart worker after this many requests. 0 = disabled.
    pub max_requests: usize,
    /// Random jitter added to max_requests to prevent thundering herd. 0 = disabled.
    pub max_requests_jitter: usize,
    /// Max % of workers that may roll-recycle at once (1-100); crossed
    /// workers beyond the cap keep serving and relay in as tickets free up.
    pub recycle_max_percent: usize,
    /// Count streaming requests (SSE/WS/gRPC/bidi/decoupled, per ensemble
    /// DAG node) toward the max_requests budget at stream open. true =
    /// pure-streaming workers roll-recycle like batch workers; false =
    /// legacy behavior (streams never trigger a recycle).
    pub count_streams_toward_max_requests: bool,
    /// Seconds the rolling-recycle drain waits for in-flight STREAMS on the
    /// slot before force-evicting them (client-visible terminal error frame)
    /// and stopping the worker. Independent from the batch drain bound,
    /// which stays on request_timeout / worker_kill_timeout.
    pub recycle_stream_drain_timeout_secs: f32,
    /// Max concurrent streams (SSE/WS/gRPC/bidi/decoupled/custom-route,
    /// per ensemble DAG node) per version. Streams bypass the queue, so
    /// without this cap a stream flood has no memory bound. 0 = unlimited
    /// (default). Over-cap opens are rejected 429 / ResourceExhausted.
    pub max_concurrent_streams: usize,
    /// Grace window (milliseconds) after the recycle stream-drain timeout:
    /// in-flight streams get a cancel(reason=recycle, grace_ms) asking the
    /// model to wrap up and close itself — the client then sees a normal
    /// Done instead of an eviction error. Whatever survives the window is
    /// force-evicted. 0 = evict immediately (no grace).
    pub recycle_stream_grace_ms: u32,
    /// Active health check interval in seconds. 0 = disabled.
    pub health_check_interval: f32,
    /// Worker lifecycle hooks (shell commands and HTTP callbacks).
    pub hooks: WorkerHooksConfig,
    /// Per-model policies (rate limit / CORS / auth / request log), enforced
    /// by the Rust HTTP/gRPC layer.
    pub policies: ModelPolicies,
    // ===== Worker resilience (§3 — configurable, defaults preserve prior behavior) =====
    /// Consecutive errors before a worker is ejected. 0 = never eject.
    pub ejection_error_threshold: usize,
    /// Seconds a worker stays ejected before auto-recovery.
    pub ejection_timeout: f32,
    /// Max % of workers that may be ejected at once (1-100).
    pub ejection_max_percent: usize,
    /// Cap (seconds) for the per-worker circuit-breaker backoff (B1): ejection
    /// duration = min(ejection_timeout × 2^(series−1), ejection_max_timeout);
    /// after it elapses the worker is half-open — one probe success closes
    /// (series reset), one probe failure re-opens with a longer backoff.
    pub ejection_max_timeout: f32,
    /// Max retry attempts on a different worker for a failed batch. 0 = no retry.
    pub max_retries: usize,
    /// Max seconds to wait for a worker's "ready" handshake.
    pub startup_timeout: f32,
    /// Seconds per health-check probe before timing out.
    pub health_check_timeout: f32,
    /// Consecutive health-probe failures before killing + respawning the
    /// worker. 0 = never kill (ejection-only). Requires health_check_interval > 0.
    pub health_check_kill_threshold: usize,
    /// Graceful-stop budget: seconds a worker may take to finish teardown and
    /// exit after the stop message before SIGKILL; also the OS reap wait after
    /// the kill.
    pub worker_kill_timeout: f32,
    /// P-FLOW B1 (§4.0.9): max seconds a request may wait in the queue before
    /// `queue_timeout_action` applies. 0 = disabled (default).
    pub queue_timeout_secs: f32,
    /// P-FLOW B1: action when `queue_timeout_secs` elapses (default `delay`).
    pub queue_timeout_action: QueueTimeoutAction,
}

impl Default for ModelConfig {
    fn default() -> Self {
        Self {
            name: "".to_string(),
            backend: crate::domain::BackendKind::Python,
            backend_manifest: None,
            backend_executable: None,
            max_batch_size: 1,
            batch_timeout: 0.0,
            stream: false,
            continuous_batching: false,
            accelerator: None,
            devices: None,
            workers_per_device: None,
            startup_concurrency: None,
            max_queue_size: 1000,
            hot_reload: false,
            hot_reload_patterns: vec!["*.py".to_string()],
            adaptive_batching: false,
            min_batch_timeout: 0.001,
            adaptive_queue_threshold: 10,
            request_timeout: 0.0,
            max_requests: 0,
            max_requests_jitter: 0,
            recycle_max_percent: 10,
            count_streams_toward_max_requests: true,
            recycle_stream_drain_timeout_secs: 60.0,
            max_concurrent_streams: 0,
            recycle_stream_grace_ms: 2000,
            health_check_interval: 15.0,
            hooks: WorkerHooksConfig::default(),
            policies: ModelPolicies::default(),
            ejection_error_threshold: 3,
            ejection_timeout: 30.0,
            ejection_max_percent: 50,
            ejection_max_timeout: 300.0,
            max_retries: 3,
            startup_timeout: 60.0,
            health_check_timeout: 5.0,
            health_check_kill_threshold: 0,
            worker_kill_timeout: 10.0,
            queue_timeout_secs: 0.0,
            queue_timeout_action: QueueTimeoutAction::default(),
        }
    }
}

/// Reject float values that would later panic at `Duration::from_secs_f*`.
/// A duration-like config field must be finite and non-negative (0 = disabled).
fn check_duration_secs(name: &str, v: f32) -> ConfigResult<()> {
    if !v.is_finite() {
        return Err(ConfigError::invalid_field(
            name,
            format!("config field `{name}` must be a finite number of seconds, got {v}"),
        ));
    }
    if v < 0.0 {
        return Err(ConfigError::invalid_field(
            name,
            format!("config field `{name}` must be >= 0 seconds, got {v}"),
        ));
    }
    Ok(())
}

impl ModelConfig {
    /// Validate duration-like float fields so a YAML typo or negative CLI
    /// override fails fast here instead of panicking later at
    /// `Duration::from_secs_f*` when the inference queue / worker is built.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] naming the first offending field: a
    /// non-finite/negative duration, an out-of-range percentage, an unsupported
    /// backend combination, an invalid device plan, or a bad warmup policy.
    pub fn validate(&self) -> ConfigResult<()> {
        self.validate_backend()?;
        check_duration_secs("batch_timeout", self.batch_timeout)?;
        check_duration_secs("min_batch_timeout", self.min_batch_timeout)?;
        check_duration_secs("request_timeout", self.request_timeout)?;
        check_duration_secs(
            "recycle_stream_drain_timeout_secs",
            self.recycle_stream_drain_timeout_secs,
        )?;
        check_duration_secs("health_check_interval", self.health_check_interval)?;
        check_duration_secs("ejection_timeout", self.ejection_timeout)?;
        check_duration_secs("startup_timeout", self.startup_timeout)?;
        check_duration_secs("health_check_timeout", self.health_check_timeout)?;
        check_duration_secs("worker_kill_timeout", self.worker_kill_timeout)?;
        check_duration_secs("hook_http_timeout", self.hooks.hook_http_timeout)?;
        // 0 would silently floor to one concurrent recycle via .max(1); >100
        // could claim every slot at once (the herd the cap exists to prevent).
        if !(1..=100).contains(&self.recycle_max_percent) {
            config_bail!(
                "config field `recycle_max_percent` must be within 1-100, got {}",
                self.recycle_max_percent
            );
        }
        // devices: must resolve to a non-empty worker_id → device plan.
        // Invalid values (0 / negative / float, empty list or map, duplicate
        // or non-integer entries, non-"auto" strings, map form combined with
        // workers_per_device > 1) are rejected here so no load path can hit
        // them later — before resolve_device_plan existed, `0` panicked on
        // `worker_id % devices` in the spawn loop and unrecognized values
        // silently resolved to 1 device.
        self.resolve_device_plan()?;
        // M7 migration sentinel (same gate as load_model_config).
        if let Some(w) = &self.policies.warmup {
            w.validate()?;
        }
        Ok(())
    }

    /// Reject backend combinations the core cannot honor: the external runtime
    /// is reserved, and a Rust backend must name both a manifest and an
    /// executable inside the version directory.
    fn validate_backend(&self) -> ConfigResult<()> {
        match self.backend {
            crate::domain::BackendKind::Python => Ok(()),
            crate::domain::BackendKind::External => config_bail!(
                "config field `backend` = \"external\" is reserved and not supported; \
                 use \"python\" or \"rust\""
            ),
            crate::domain::BackendKind::Rust => {
                check_backend_relative_path("backend_manifest", self.backend_manifest.as_deref())?;
                check_backend_relative_path(
                    "backend_executable",
                    self.backend_executable.as_deref(),
                )?;
                Ok(())
            }
        }
    }

    /// Normalize `devices` + `workers_per_device` (+ `continuous_batching`)
    /// into an explicit worker_id → device-index table (`plan[worker_id]`).
    ///
    /// Backward compatible: None / "auto" / integer N expand exactly as the
    /// legacy `worker_id % devices` round-robin did. New forms: a list of
    /// device indices (`[1, 3]`, round-robined `workers_per_device` times in
    /// written order) or a map of per-device worker counts
    /// (`{ "1": 2, "3": 1 }`, grouped by ascending index; incompatible with
    /// workers_per_device > 1). Under `continuous_batching` each unique
    /// device gets exactly one worker, mirroring the workers_per_device=1
    /// force. Every spawn path (initial load and respawn) uses this single
    /// resolver so a recycled/respawned worker lands on its original device.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] when `workers_per_device` is zero, the
    /// `devices` value is not one of the supported forms, a device index is
    /// invalid or duplicated, or the map form is combined with
    /// `workers_per_device > 1`.
    pub fn resolve_device_plan(&self) -> ConfigResult<Vec<usize>> {
        use serde_json::Value;
        let wpd = self.workers_per_device.unwrap_or(1);
        if wpd == 0 {
            config_bail!(
                "config field `workers_per_device` must be >= 1 (0 would produce zero workers)"
            );
        }
        let round_robin = |devices: &[usize]| -> Vec<usize> {
            (0..wpd).flat_map(|_| devices.iter().copied()).collect()
        };
        let plan: Vec<usize> = match &self.devices {
            None => round_robin(&[0]),
            Some(Value::Number(n)) => {
                let Some(n) = n.as_u64().filter(|d| *d >= 1) else {
                    config_bail!(
                        "config field `devices` must be a positive integer >= 1 \
                         (or \"auto\", a list of device indices, or a map of \
                         device index → worker count), got {n}"
                    );
                };
                round_robin(&(0..n as usize).collect::<Vec<_>>())
            }
            Some(Value::String(s)) if s == "auto" => round_robin(&[0]),
            Some(Value::String(s)) => {
                config_bail!(
                    "config field `devices` only supports the string \"auto\", got \"{s}\""
                );
            }
            Some(Value::Array(items)) => {
                if items.is_empty() {
                    config_bail!("config field `devices` must not be an empty list");
                }
                let mut devices = Vec::with_capacity(items.len());
                for item in items {
                    let Some(d) = item.as_u64() else {
                        config_bail!(
                            "config field `devices` list entries must be a device index \
                             (non-negative integer), got {item}"
                        );
                    };
                    if devices.contains(&(d as usize)) {
                        config_bail!(
                            "config field `devices` list has duplicate device index {d}; \
                             for multiple workers on one device use the map form \
                             (e.g. devices: {{ \"{d}\": 2 }})"
                        );
                    }
                    devices.push(d as usize);
                }
                round_robin(&devices)
            }
            Some(Value::Object(map)) => {
                if map.is_empty() {
                    config_bail!("config field `devices` must not be an empty map");
                }
                if wpd != 1 {
                    config_bail!(
                        "config field `devices` map form carries explicit per-device \
                         worker counts and cannot be combined with \
                         workers_per_device > 1"
                    );
                }
                let mut slots: Vec<(usize, usize)> = Vec::with_capacity(map.len());
                for (key, count) in map {
                    let d: usize = key.parse().map_err(|_| {
                        config_error!(
                            "config field `devices` map keys must be a device index \
                             (non-negative integer), got \"{key}\""
                        )
                    })?;
                    let Some(c) = count.as_u64().filter(|c| *c >= 1) else {
                        config_bail!(
                            "config field `devices` map values must be a positive integer \
                             worker count, got {count} for device \"{key}\""
                        );
                    };
                    slots.push((d, c as usize));
                }
                // Expand grouped by ascending device index, independent of the
                // map's iteration/insertion order.
                slots.sort_unstable_by_key(|(d, _)| *d);
                slots
                    .iter()
                    .flat_map(|(d, c)| std::iter::repeat_n(*d, *c))
                    .collect()
            }
            Some(other) => {
                config_bail!(
                    "config field `devices` has unsupported value {other}; expected a \
                     positive integer, \"auto\", a list of device indices, or a map \
                     of device index → worker count"
                );
            }
        };
        if self.continuous_batching {
            // One worker per unique device (written/ascending order preserved).
            let mut seen = std::collections::HashSet::new();
            Ok(plan.into_iter().filter(|d| seen.insert(*d)).collect())
        } else {
            Ok(plan)
        }
    }
}

/// Returns the Unix socket path if `host` starts with `unix:`, otherwise `None`.
pub fn unix_socket_path(host: &str) -> Option<&str> {
    host.strip_prefix("unix:")
}

/// Resolve the model repository root to its canonical form, once, so every
/// subsystem keys on the same spelling.
///
/// The repo path is used as an *identity* in several keyed structures: the H3
/// control-plane write ledger (`WorkerManager::note_config_write` /
/// `take_config_write`) and the `.lma` dedup set (`seen_lma`). `AppState` and
/// `WorkerManager` used to take `config.model_repository.path` verbatim — a
/// RELATIVE path by default (`./model_repo`) — while only the watcher
/// canonicalized it, and `PathBuf` equality is literal and component-wise. The
/// same file therefore had two identities, so the suppression ledger never
/// matched its own entries (a `mode=write_only` PATCH still triggered a
/// reload, the exact outcome H3 exists to prevent) and every `.lma` was
/// re-processed on each reconcile tick.
///
/// Falls back to the raw path when it cannot be canonicalized (it does not
/// exist yet) — the same fallback the watcher uses, so the two ends still
/// agree on that spelling.
pub fn resolve_repo_path(raw: impl AsRef<std::path::Path>) -> std::path::PathBuf {
    let raw = raw.as_ref();
    raw.canonicalize().unwrap_or_else(|_| raw.to_path_buf())
}

impl Config {
    /// The address the dedicated metrics listener binds: `metrics.host` when
    /// configured, otherwise the HTTP TCP host (which itself follows
    /// `server.host`).
    ///
    /// Single source for both the bind and the startup exposure check, so the
    /// warning can never describe an address other than the one actually bound.
    pub fn metrics_bind_host(&self, http_tcp_host: &str) -> String {
        self.metrics
            .host
            .clone()
            .unwrap_or_else(|| http_tcp_host.to_string())
    }
}

/// Deserialize while reporting unknown keys once per (source, key).
///
/// Unknown keys are ignored (not fatal) through 0.9 so an older config or a
/// typo still boots; the warning names the file and key, and strict rejection
/// starts in 1.0.
fn deserialize_with_unknown_key_warnings<T: serde::de::DeserializeOwned>(
    source: &str,
    content: &str,
) -> ConfigResult<T> {
    let mut unknown = Vec::new();
    let value = serde_ignored::deserialize(serde_yaml::Deserializer::from_str(content), |path| {
        unknown.push(path.to_string());
    })
    .map_err(|error| ConfigError::Parse {
        path: source.to_string(),
        source: error,
    })?;
    for path in unknown {
        warn_unknown_key_once(source, &path);
    }
    Ok(value)
}

fn warn_unknown_key_once(source: &str, path: &str) {
    static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let key = format!("{source}:{path}");
    let first = WARNED
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key);
    if first {
        warn!(
            file = source,
            key = path,
            "unknown configuration key is ignored; strict rejection starts in 1.0"
        );
    }
}

fn read_config_file(path: &Path) -> ConfigResult<String> {
    std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })
}

/// # Errors
///
/// Returns an error when the file cannot be read, the YAML does not parse, or
/// the resulting configuration fails validation.
pub fn load_config(path: &str) -> ConfigResult<Config> {
    let content = read_config_file(Path::new(path))?;
    let config: Config = deserialize_with_unknown_key_warnings(path, &content)?;
    config.validate()?;
    Ok(config)
}

/// # Errors
///
/// Returns an error when the file cannot be read or parsed, an auth key names
/// an unset environment variable, or the warmup policy is invalid.
pub fn load_model_config(path: &Path) -> ConfigResult<ModelConfig> {
    if !path.exists() {
        return Ok(ModelConfig::default());
    }
    let content = read_config_file(path)?;
    let mut config: ModelConfig =
        deserialize_with_unknown_key_warnings(&path.display().to_string(), &content)?;
    expand_policy_env_vars(&mut config)?;
    // M7 migration sentinel: the legacy warmup shape fails fast here. Callers
    // must surface the error; reconcile/ensemble no longer swallow it with
    // unwrap_or_default.
    if let Some(w) = &config.policies.warmup {
        w.validate()?;
    }
    Ok(config)
}

/// Validate a would-be config.yaml without touching the filesystem (M2 PATCH
/// dry-run / pre-write gate): the same serde parse, env expansion and warmup
/// sentinel as [`load_model_config`], plus the duration/range gate the reload
/// chain applies after model_defaults.
/// # Errors
///
/// Returns an error when the YAML cannot be parsed, an auth key names an unset
/// environment variable, or the warmup/range validation fails.
pub fn validate_model_config_yaml(content: &str) -> ConfigResult<ModelConfig> {
    let mut config: ModelConfig =
        deserialize_with_unknown_key_warnings("config.yaml (validation)", content)?;
    expand_policy_env_vars(&mut config)?;
    if let Some(w) = &config.policies.warmup {
        w.validate()?;
    }
    config.validate()?;
    Ok(config)
}

/// Expand `${VAR}` entries in `policies.auth.keys` from the environment.
/// Fail-closed: an unset variable is a load error, never an empty key.
fn expand_policy_env_vars(config: &mut ModelConfig) -> ConfigResult<()> {
    let Some(auth) = config.policies.auth.as_mut() else {
        return Ok(());
    };
    for key in auth.keys.iter_mut() {
        if let Some(var) = key.strip_prefix("${").and_then(|s| s.strip_suffix('}')) {
            let value = std::env::var(var).map_err(|_| {
                config_error!(
                    "policies.auth.keys references ${{{var}}} but the variable is not set"
                )
            })?;
            // A variable that is SET BUT EMPTY is the normal shape of an
            // unpopulated deployment (`docker run -e API_KEY`, `export
            // API_KEY=`, an empty secret mount), and `std::env::var` reports it
            // as `Ok("")`. Accepting that would install an empty API key: the
            // load succeeds, and the gate then rejects EVERY request with
            // "invalid API key" while no configuration error explains why. So
            // empty is treated exactly like unset — fail closed. The
            // server-level secret resolution already does this
            // (`access_control.rs`, `resolve_secret`).
            if value.is_empty() {
                config_bail!("policies.auth.keys references ${{{var}}} but the variable is empty");
            }
            *key = value;
        }
    }
    Ok(())
}

/// Structural ensemble detection: true only when the config.yaml content has a
/// top-level `ensemble` key. A string-contains check would false-positive on
/// YAML comments or description strings mentioning "ensemble:".
pub fn config_content_is_ensemble(content: &str) -> bool {
    serde_yaml::from_str::<serde_yaml::Value>(content)
        .ok()
        .and_then(|v| v.get("ensemble").map(|_| ()))
        .is_some()
}

/// The backend fields discovery needs before the full model config is loaded.
///
/// `model.py` is a Python-adapter detail: a version whose config declares a
/// non-Python backend is discoverable from its manifest/executable instead.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct ModelBackendProbe {
    pub backend: crate::domain::BackendKind,
    pub backend_executable: Option<String>,
}

/// Parse only the backend declaration out of a `config.yaml`. Unreadable or
/// malformed content degrades to the Python default, matching the discovery
/// behavior for a config the loader will later reject.
pub fn probe_model_backend(content: &str) -> ModelBackendProbe {
    serde_yaml::from_str(content).unwrap_or_default()
}

/// Require a backend path to stay inside the version directory. Absolute paths
/// and `..` traversal would escape the repository root that the model loader
/// is allowed to read.
fn check_backend_relative_path(field: &str, value: Option<&str>) -> ConfigResult<()> {
    let value = value.unwrap_or("").trim();
    if value.is_empty() {
        return Err(ConfigError::invalid_field(
            field,
            format!("config field `{field}` is required when `backend` is \"rust\""),
        ));
    }
    let path = Path::new(value);
    if path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(ConfigError::invalid_field(
            field,
            format!(
                "config field `{field}` must be a relative path inside the version \
                 directory, got \"{value}\""
            ),
        ));
    }
    Ok(())
}

/// CLI overrides. A None/bool default means "do not override" (keep the YAML
/// or built-in default).
#[derive(Debug, Clone, Default)]
pub struct CliOverrides {
    pub port: Option<u16>,
    pub host: Option<String>,
    pub model_repo: Option<String>,
    pub threads: Option<usize>,
    pub timeout: Option<f32>,
    pub log_level: Option<String>,
    pub log_info_output: Option<String>,
    pub log_error_output: Option<String>,
    pub log_rotation: Option<String>,
    pub grpc_port: Option<u16>,
    pub metrics_port: Option<u16>,
    pub no_grpc: bool,
    pub no_metrics: bool,
    pub no_streaming_metrics: bool,
    pub graceful_timeout: Option<f32>,
    pub keepalive_timeout: Option<f32>,
    pub shutdown_stream_grace_ms: Option<u32>,
    /// Per-model tunables overridden via CLI flags.
    pub tunables: ModelTunables,
}

impl CliOverrides {
    /// Dot-paths (into the serialized `Config` tree) that this override set
    /// explicitly forces. Drives the M5 `/v2/server/config` source labels:
    /// these paths read as "cli" regardless of file/default content.
    pub fn overridden_paths(&self) -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        if self.port.is_some() {
            out.insert("server.http_port".to_string());
        }
        if self.host.is_some() {
            out.insert("server.host".to_string());
        }
        if self.model_repo.is_some() {
            out.insert("model_repository.path".to_string());
        }
        if self.threads.is_some() {
            out.insert("server.threads".to_string());
        }
        if self.timeout.is_some() {
            out.insert("server.timeout".to_string());
        }
        if self.log_level.is_some() {
            out.insert("logging.level".to_string());
        }
        if self.log_info_output.is_some() {
            out.insert("logging.info_output".to_string());
        }
        if self.log_error_output.is_some() {
            out.insert("logging.error_output".to_string());
        }
        if self.log_rotation.is_some() {
            out.insert("logging.rotation".to_string());
        }
        if self.grpc_port.is_some() {
            out.insert("server.grpc_port".to_string());
        }
        if self.metrics_port.is_some() {
            out.insert("server.metrics_port".to_string());
        }
        if self.no_grpc {
            out.insert("grpc.enabled".to_string());
        }
        if self.no_metrics {
            out.insert("metrics.enabled".to_string());
        }
        if self.no_streaming_metrics {
            out.insert("features.streaming_metrics".to_string());
        }
        if self.graceful_timeout.is_some() {
            out.insert("server.graceful_timeout".to_string());
        }
        if self.keepalive_timeout.is_some() {
            out.insert("server.keepalive_timeout".to_string());
        }
        if self.shutdown_stream_grace_ms.is_some() {
            out.insert("server.shutdown_stream_grace_ms".to_string());
        }
        self.tunables.insert_overridden_paths(&mut out);
        out
    }
}

impl Config {
    /// Apply CLI overrides to this config; unspecified fields are unchanged.
    pub fn apply_overrides(&mut self, cli: &CliOverrides) {
        if let Some(p) = cli.port {
            self.server.http_port = p;
        }
        if let Some(ref h) = cli.host {
            self.server.host = h.clone();
        }
        if let Some(ref r) = cli.model_repo {
            self.model_repository.path = r.clone();
        }
        if let Some(t) = cli.threads {
            self.server.threads = Some(t);
        }
        if let Some(t) = cli.timeout {
            self.server.timeout = t;
        }
        if let Some(ref l) = cli.log_level {
            self.logging.level = l.clone();
        }
        if let Some(ref p) = cli.log_info_output {
            self.logging.info_output = Some(p.clone());
        }
        if let Some(ref p) = cli.log_error_output {
            self.logging.error_output = Some(p.clone());
        }
        if let Some(ref r) = cli.log_rotation {
            self.logging.rotation = r.clone();
        }
        if let Some(gp) = cli.grpc_port {
            self.server.grpc_port = gp;
        }
        if let Some(mp) = cli.metrics_port {
            self.server.metrics_port = mp;
        }
        if cli.no_grpc {
            self.grpc.enabled = false;
        }
        if cli.no_metrics {
            self.metrics.enabled = false;
        }
        if cli.no_streaming_metrics {
            self.features.streaming_metrics = false;
        }
        self.model_defaults.merge_from(&cli.tunables);
        if let Some(t) = cli.graceful_timeout {
            self.server.graceful_timeout = t;
        }
        if let Some(t) = cli.keepalive_timeout {
            self.server.keepalive_timeout = t;
        }
        if let Some(ms) = cli.shutdown_stream_grace_ms {
            self.server.shutdown_stream_grace_ms = ms;
        }
    }

    /// Apply CLI model defaults to a ModelConfig (called per-model at load time).
    pub fn apply_model_defaults(&self, model: &mut ModelConfig) {
        self.model_defaults.apply_to(model);
    }

    /// Validate server-level duration-like fields (ServerConfig + ServerTunables).
    /// Per-model fields are validated on `ModelConfig::validate` at load time;
    /// `model_defaults` reach a `ModelConfig` only through `apply_to`, so they are
    /// checked there rather than enumerated here.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] naming the first offending server or
    /// tunable field, or a TLS/access-control structural violation.
    pub fn validate(&self) -> ConfigResult<()> {
        check_duration_secs("server.timeout", self.server.timeout)?;
        check_duration_secs("server.graceful_timeout", self.server.graceful_timeout)?;
        // The shutdown stream closer fires its wrap-up cancel
        // `grace + 500ms` before the drain backstop (server/mod.rs
        // close_streams_for_shutdown); a grace that does not fit inside the
        // drain window saturates fire_after to 0 (streams cancelled the
        // moment shutdown starts) and the closer is aborted before its
        // eviction pass runs — no terminal error frame, no evicted/closed
        // metrics. Fail fast at config-check instead.
        if self.server.shutdown_stream_grace_ms > 0
            && (self.server.shutdown_stream_grace_ms as f32 + 500.0)
                >= self.server.graceful_timeout * 1000.0
        {
            config_bail!(
                "config field `server.shutdown_stream_grace_ms` ({} ms) must leave room inside \
                 `server.graceful_timeout` ({} s): grace + 500ms margin >= window means the \
                 negotiated stream close can never run",
                self.server.shutdown_stream_grace_ms,
                self.server.graceful_timeout
            );
        }
        check_duration_secs("server.keepalive_timeout", self.server.keepalive_timeout)?;
        check_duration_secs(
            "server.stream_keepalive_interval_secs",
            self.server.stream_keepalive_interval_secs,
        )?;
        check_duration_secs(
            "server.request_body_timeout_secs",
            self.server.request_body_timeout_secs,
        )?;
        // K6: a PING-ack timeout without an interval never fires (no PINGs
        // are sent) — warn, don't fail (the interval is the master switch).
        if self.server.http2_keepalive_interval_secs.is_none()
            && self.server.http2_keepalive_timeout_secs.is_some()
        {
            tracing::warn!(
                "server.http2_keepalive_timeout_secs is set but http2_keepalive_interval_secs \
                 is not — no h2 PINGs are sent, so the timeout never fires"
            );
        }
        check_duration_secs("server.sequence_ttl_secs", self.server.sequence_ttl_secs)?;
        // F-19: 0 would reject EVERY request body (HTTP 413 on anything
        // non-empty, gRPC decode-fails every message) — almost certainly an
        // operator typo. Omit the field for the 64 MiB default.
        if self.server.max_request_body_bytes == Some(0) {
            config_bail!(
                "config field `server.max_request_body_bytes` must be >= 1 \
                 (0 rejects every request body); omit it for the 64 MiB default"
            );
        }
        if self.server.balance_rel_threshold < 0.0 || !self.server.balance_rel_threshold.is_finite()
        {
            config_bail!(
                "config field `server.balance_rel_threshold` must be a finite non-negative multiplier, got {}",
                self.server.balance_rel_threshold
            );
        }
        check_duration_secs(
            "tunables.reconcile_coalesce_secs",
            self.tunables.reconcile_coalesce_secs,
        )?;
        check_duration_secs(
            "tunables.hot_reload_cooldown_secs",
            self.tunables.hot_reload_cooldown_secs,
        )?;
        check_duration_secs(
            "tunables.watcher_debounce_secs",
            self.tunables.watcher_debounce_secs,
        )?;
        check_duration_secs(
            "tunables.file_changed_timeout_secs",
            self.tunables.file_changed_timeout_secs,
        )?;
        check_duration_secs(
            "tunables.worker_stderr_drain_secs",
            self.tunables.worker_stderr_drain_secs,
        )?;
        check_duration_secs(
            "tunables.unpack_timeout_secs",
            self.tunables.unpack_timeout_secs,
        )?;
        // F-12: h2's legal max-frame-size range is [2^14, 2^24-1]; the h2
        // crate hard-asserts it per new connection (a plain assert!, active
        // in release), so an out-of-range value must fail startup validation
        // instead of panicking per connection.
        if let Some(size) = self.grpc.http2_max_frame_size {
            if !(16_384..=16_777_215).contains(&size) {
                config_bail!(
                    "config field `grpc.http2_max_frame_size` must be in [16384, 16777215], got {size}"
                );
            }
        }
        self.validate_tls()?;
        // Serve-time-only checks belong in the pre-deployment gate too —
        // config-check / validate_server_config run only this function:
        // - namespace: register_gie_metrics rejects it at server boot
        // - trusted_proxies: the CIDR parse fails when the HTTP server
        //   builds its extractor
        // - sample_ratio: handed unchecked to Sampler::TraceIdRatioBased
        //   (out-of-range silently never-samples)
        // - control_mode: a free-form string compared == "auto" at boot, so
        //   a typo silently disables the reconcile loop
        if !crate::metrics::prometheus::is_valid_metric_namespace(&self.metrics.metric_namespace) {
            config_bail!(
                "config field `metrics.metric_namespace` '{}' is not a valid Prometheus name segment",
                self.metrics.metric_namespace
            );
        }
        self.server.trusted_networks()?;
        for (field, ratio) in [
            ("telemetry.sample_ratio", self.telemetry.sample_ratio),
            (
                "telemetry.health_admin_sample_ratio",
                self.telemetry.health_admin_sample_ratio,
            ),
        ] {
            if !(0.0..=1.0).contains(&ratio) {
                config_bail!("config field `{field}` must be in [0, 1], got {ratio}");
            }
        }
        match self.orchestration.control_mode.as_str() {
            "explicit" | "auto" | "all" => {}
            other => config_bail!(
                "config field `orchestration.control_mode` must be \"explicit\", \"auto\" or \"all\", got \"{other}\""
            ),
        }
        // B6: serde accepts protocol=http but it is not implemented this
        // period (gRPC only). Fail fast at startup instead of warning and
        // silently disabling telemetry entirely; the docs mark it reserved.
        if self.telemetry.enabled && self.telemetry.protocol == TelemetryProtocol::Http {
            config_bail!(
                "config field `telemetry.protocol`: `http` is not implemented this period \
                 (reserved); use `grpc` (default) or set telemetry.enabled=false"
            );
        }
        Ok(())
    }

    /// P5-1 TLS/mTLS structural validation (both sides, same rules):
    /// cert/key must be set as a pair; `mtls_ca_path` requires the pair;
    /// TLS is mutually exclusive with a UDS bind; `tls_min_version` is
    /// "1.2" or "1.3" only. File contents are checked later at TLS store load.
    fn validate_tls(&self) -> ConfigResult<()> {
        validate_tls_side(
            "server",
            self.server.tls_cert_path.as_deref(),
            self.server.tls_key_path.as_deref(),
            self.server.mtls_ca_path.as_deref(),
            self.server.tls_min_version.as_deref(),
            unix_socket_path(&self.server.host).is_some(),
        )?;
        let grpc_is_uds = unix_socket_path(&crate::grpc::resolve_grpc_host(
            self.grpc.host.as_deref(),
            &self.server.host,
        ))
        .is_some();
        validate_tls_side(
            "grpc",
            self.grpc.tls_cert_path.as_deref(),
            self.grpc.tls_key_path.as_deref(),
            self.grpc.mtls_ca_path.as_deref(),
            self.grpc.tls_min_version.as_deref(),
            grpc_is_uds,
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
