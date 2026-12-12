//! Endpoint-class access control.
//!
//! Coarse gate in front of every HTTP route and gRPC RPC, keyed by endpoint
//! CLASS (`Admin` / `Inference` / `Health`) × protocol (`http` / `grpc`).
//! Default (unconfigured) is **fail-closed for admin** (loopback only) and
//! **public for inference/health**. This is independent of, and stacks in front
//! of, the per-model `policies.auth` gate (`enforce_auth`).
//!
//! loopback is decided from the transport peer address, NEVER from `X-Forwarded-
//! For` (XFF is client-forgable). UDS has no peer address → treated as loopback.

use crate::callback::Protocol;
use crate::config::{AccessControlConfig, EndpointControl};
use crate::error::AppError;
use std::sync::Arc;
use subtle::{Choice, ConstantTimeEq};

mod route;
pub use route::route_template;

/// Endpoint class for access-control decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndpointClass {
    Admin,
    Inference,
    Health,
}

impl EndpointClass {
    /// Value of the OTel span attribute `endpoint.class` (the per-class sampler
    /// uses it to choose the sampling rate).
    pub fn as_str(&self) -> &'static str {
        match self {
            EndpointClass::Admin => "admin",
            EndpointClass::Inference => "inference",
            EndpointClass::Health => "health",
        }
    }
}

/// Map a wire-protocol to the access-control protocol axis. SSE/WebSocket ride
/// the HTTP stack (same middleware), so they share the `http` cell.
fn protocol_axis(protocol: Protocol) -> ProtocolAxis {
    match protocol {
        Protocol::Grpc => ProtocolAxis::Grpc,
        Protocol::Http | Protocol::Sse | Protocol::WebSocket | Protocol::Http2 => {
            ProtocolAxis::Http
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProtocolAxis {
    Http,
    Grpc,
}

/// One resolved cell (class × protocol) after env/file/value resolution.
#[derive(Debug, Clone, Default)]
enum ResolvedControl {
    /// Unset → fall back to the class default (admin=loopback, else public).
    #[default]
    Unconfigured,
    Public,
    /// Require a key: compare the named header to `secret` in constant time.
    /// `fingerprint` = 12-char SHA-256 hex prefix of `secret` for audit
    /// attribution; the secret itself never reaches logs.
    Key {
        header: String,
        secret: Vec<u8>,
        fingerprint: String,
    },
}

#[derive(Debug, Clone, Default)]
struct CellPolicy {
    http: ResolvedControl,
    grpc: ResolvedControl,
}

/// Normalized Origin used for exact allowlist matching (lowercase scheme/host,
/// default port stripped). Lives here rather than in the HTTP CORS middleware:
/// the access-control policy consumes it for `server.trusted_origins`, and the
/// engine must not depend on the HTTP adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedOrigin {
    pub scheme: String,
    pub host: String,
    pub port: Option<u16>,
}

impl NormalizedOrigin {
    pub fn canonical(&self) -> String {
        match self.port {
            Some(p) => format!("{}://{}:{}", self.scheme, self.host, p),
            None => format!("{}://{}", self.scheme, self.host),
        }
    }
}

/// Normalize an Origin string: `https://Example.com:443/` → `https://example.com`.
/// Scheme/host are matched case-insensitively, the scheme's default port
/// (http:80 / https:443) is stripped, and trailing slash/path/query are
/// dropped. Returns `None` for an opaque (`null`) or unparseable origin.
pub fn normalize_origin(raw: &str) -> Option<NormalizedOrigin> {
    let raw = raw.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("null") {
        return None; // reject null origins
    }
    let (scheme, rest) = raw.split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme.is_empty()
        || !scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.')
    {
        return None;
    }
    // Origin should not carry a path/query; take the authority defensively.
    let authority = rest.split(['/', '?', '#']).next()?;
    let (host, port) = split_host_port(authority)?;
    if host.is_empty() {
        return None;
    }
    let host = host.to_ascii_lowercase();
    let port = port.filter(|p| Some(*p) != default_port(&scheme));
    Some(NormalizedOrigin { scheme, host, port })
}

/// The port a browser omits from `Origin` for `scheme` (`None` for schemes
/// with no default). Single source for the normalization above and for the
/// wildcard port comparison — they must agree, or an allowlist entry written
/// with an explicit default port silently stops matching.
pub fn default_port(scheme: &str) -> Option<u16> {
    match scheme {
        "https" => Some(443),
        "http" => Some(80),
        _ => None,
    }
}

/// True when `announced` — an `Origin` header value, or a `Referer` whose
/// authority stands in for one — names the same authority as the request's
/// `Host`. Used by the admin CSRF guard (see `http::admin_request_is_cross_site`).
///
/// An opaque origin (`Origin: null`, e.g. a sandboxed iframe) and anything
/// unparseable never match, so they count as cross-site.
///
/// Comparison is authority-only: the `Host` header carries no scheme, so
/// `http://h` and `https://h` are indistinguishable here and both match
/// `Host: h`. That is the right granularity for a CSRF guard — an attacker who
/// already controls the other scheme of the same authority is not the threat
/// model — and it is deliberately not a general-purpose same-origin check.
pub fn origin_matches_host(announced: &str, host: &str) -> bool {
    let Some(origin) = normalize_origin(announced) else {
        return false;
    };
    let Some((host_name, host_port)) = split_host_port(host.trim()) else {
        return false;
    };
    if !origin.host.eq_ignore_ascii_case(&host_name) {
        return false;
    }
    match (origin.port, host_port) {
        (None, None) => true,
        (Some(a), Some(b)) => a == b,
        // One side spelled the scheme's default port and the other omitted it
        // (`Origin: https://h` vs `Host: h:443`): the same authority.
        (None, Some(p)) => default_port(&origin.scheme) == Some(p),
        (Some(p), None) => default_port(&origin.scheme) == Some(p),
    }
}

/// `host` / `host:port` / `[ipv6]:port` → `(host, Option<port>)`.
pub fn split_host_port(authority: &str) -> Option<(String, Option<u16>)> {
    if let Some(close) = authority.find(']') {
        // `[ipv6]` or `[ipv6]:port`
        if !authority.starts_with('[') {
            return None;
        }
        let host = authority[..=close].to_string();
        let port = authority[close + 1..]
            .strip_prefix(':')
            .and_then(|p| p.parse::<u16>().ok());
        return Some((host, port));
    }
    match authority.rsplit_once(':') {
        Some((host, port_str)) if !host.is_empty() => match port_str.parse::<u16>() {
            Ok(p) => Some((host.to_string(), Some(p))),
            Err(_) => Some((authority.to_string(), None)),
        },
        _ => Some((authority.to_string(), None)),
    }
}

/// Resolved access-control policy. Cheap to clone (small); shared via `Arc`.
#[derive(Debug, Clone, Default)]
pub struct AccessControl {
    admin: CellPolicy,
    inference: CellPolicy,
    health: CellPolicy,
    /// Extra Origin allowlist for the admin CSRF guard. Empty by default;
    /// populated from `server.trusted_origins` at the HTTP build site. Covers
    /// reverse-proxy deployments where the proxy relays the browser's Origin
    /// but rewrites Host, so the guard's Host comparison can never match.
    trusted_origins: Vec<NormalizedOrigin>,
}

impl AccessControl {
    /// Resolve a config into a runtime policy: reads `value_env` / `value_file`
    /// eagerly so a missing env var or unreadable file fails fast at startup.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Config`] when a `key` control has an empty header
    /// name, no secret source, or a secret source that cannot be resolved
    /// (missing env var, unreadable file).
    pub fn build(cfg: &AccessControlConfig) -> Result<Self, AppError> {
        let health = resolve_one(cfg.health.0.as_ref())?;
        Ok(Self {
            admin: resolve_cell(cfg.admin.http.as_ref(), cfg.admin.grpc.as_ref())?,
            inference: resolve_cell(cfg.inference.http.as_ref(), cfg.inference.grpc.as_ref())?,
            health: CellPolicy {
                http: health.clone(),
                grpc: health,
            },
            trusted_origins: Vec::new(),
        })
    }

    fn cell(&self, class: EndpointClass, axis: ProtocolAxis) -> &ResolvedControl {
        let cp = match class {
            EndpointClass::Admin => &self.admin,
            EndpointClass::Inference => &self.inference,
            EndpointClass::Health => &self.health,
        };
        match axis {
            ProtocolAxis::Http => &cp.http,
            ProtocolAxis::Grpc => &cp.grpc,
        }
    }

    /// Authorize an (class, protocol) request given the presented headers and
    /// whether the transport peer is loopback.
    pub fn check(
        &self,
        class: EndpointClass,
        protocol: Protocol,
        headers: impl Fn(&str) -> Option<String>,
        is_loopback: bool,
    ) -> bool {
        let axis = protocol_axis(protocol);
        match self.cell(class, axis) {
            ResolvedControl::Public => true,
            ResolvedControl::Key { header, secret, .. } => match headers(header) {
                Some(presented) => ct_eq(presented.as_bytes(), secret),
                None => false,
            },
            // Unconfigured admin → loopback fail-closed; inference/health → public.
            ResolvedControl::Unconfigured => match class {
                EndpointClass::Admin => is_loopback,
                EndpointClass::Inference | EndpointClass::Health => true,
            },
        }
    }

    /// True when this (class, protocol) pair is admitted by the
    /// unconfigured-loopback exemption rather than by a configured credential.
    ///
    /// Callers use it to tell "authenticated" apart from "trusted because the
    /// peer address looked local". The latter is forgeable by any browser — the
    /// connection genuinely does originate from loopback — so it must not carry
    /// authority by itself for a state-changing request. See the admin CSRF
    /// guard, `http::admin_request_is_cross_site`.
    pub fn uses_loopback_exemption(&self, class: EndpointClass, protocol: Protocol) -> bool {
        matches!(
            self.cell(class, protocol_axis(protocol)),
            ResolvedControl::Unconfigured
        )
    }

    /// Install the `server.trusted_origins` allowlist (startup only, so a
    /// malformed entry fails fast instead of silently never matching).
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] when an entry cannot be normalized
    /// as an origin (`scheme://host[:port]`).
    pub fn set_trusted_origins(&mut self, origins: &[String]) -> Result<(), AppError> {
        let mut parsed = Vec::with_capacity(origins.len());
        for raw in origins {
            let origin = normalize_origin(raw).ok_or_else(|| {
                AppError::Validation(format!("invalid trusted_origin entry: {raw}"))
            })?;
            parsed.push(origin);
        }
        self.trusted_origins = parsed;
        Ok(())
    }

    /// True if the announced Origin exactly matches a configured
    /// `server.trusted_origins` entry (normalized: default ports and scheme
    /// case do not affect the comparison).
    pub fn origin_is_trusted(&self, announced: &str) -> bool {
        let Some(origin) = normalize_origin(announced) else {
            return false;
        };
        self.trusted_origins.contains(&origin)
    }

    /// True if the admin class would deny a non-loopback peer under the current
    /// policy — used by startup pre-checks to warn operators who relied on the
    /// legacy "bind = open" admin behavior.
    pub fn admin_denies_non_loopback(&self) -> bool {
        matches!(
            self.cell(EndpointClass::Admin, ProtocolAxis::Http),
            ResolvedControl::Unconfigured
        ) && matches!(
            self.cell(EndpointClass::Admin, ProtocolAxis::Grpc),
            ResolvedControl::Unconfigured
        )
    }

    /// 12-char SHA-256 hex fingerprint of the configured key for (class,
    /// protocol) — audit attribution: identifies which key was used
    /// (distinguishable across rotations) without logging the secret. None in
    /// non-key modes (public/unconfigured).
    pub fn key_fingerprint(&self, class: EndpointClass, protocol: Protocol) -> Option<&str> {
        match self.cell(class, protocol_axis(protocol)) {
            ResolvedControl::Key { fingerprint, .. } => Some(fingerprint),
            _ => None,
        }
    }
}

fn resolve_cell(
    http: Option<&EndpointControl>,
    grpc: Option<&EndpointControl>,
) -> Result<CellPolicy, AppError> {
    Ok(CellPolicy {
        http: resolve_one(http)?,
        grpc: resolve_one(grpc)?,
    })
}

fn resolve_one(ctrl: Option<&EndpointControl>) -> Result<ResolvedControl, AppError> {
    Ok(match ctrl {
        None => ResolvedControl::Unconfigured,
        Some(EndpointControl::Public) => ResolvedControl::Public,
        Some(EndpointControl::Key {
            key,
            value,
            value_env,
            value_file,
        }) => {
            if key.trim().is_empty() {
                return Err(AppError::Config(
                    "access_control key mode requires a non-empty header name (`key`)".into(),
                ));
            }
            let secret = resolve_secret(
                value.as_deref(),
                value_env.as_deref(),
                value_file.as_deref(),
            )?;
            ResolvedControl::Key {
                fingerprint: secret_fingerprint(&secret),
                header: key.clone(),
                secret,
            }
        }
    })
}

/// Resolve the secret from the first present source (value > value_env >
/// value_file). An empty/unset/empty-file source is an error — Key mode with no
/// usable secret would silently deny everyone, so fail fast at startup.
fn resolve_secret(
    value: Option<&str>,
    value_env: Option<&str>,
    value_file: Option<&str>,
) -> Result<Vec<u8>, AppError> {
    if let Some(v) = value {
        if !v.is_empty() {
            return Ok(v.as_bytes().to_vec());
        }
    }
    if let Some(env) = value_env {
        return match std::env::var(env) {
            Ok(v) if !v.is_empty() => Ok(v.into_bytes()),
            _ => Err(AppError::Config(format!(
                "access_control value_env '{env}' is unset or empty"
            ))),
        };
    }
    if let Some(path) = value_file {
        let bytes = std::fs::read(path).map_err(|e| {
            AppError::Config(format!(
                "access_control value_file '{path}' unreadable: {e}"
            ))
        })?;
        let v = String::from_utf8_lossy(&bytes).trim().to_string();
        if v.is_empty() {
            return Err(AppError::Config(format!(
                "access_control value_file '{path}' is empty"
            )));
        }
        return Ok(v.into_bytes());
    }
    Err(AppError::Config(
        "access_control key mode requires one of value / value_env / value_file".into(),
    ))
}

/// Worker loopback allowlist: the only method/path pairs a worker-token request
/// may reach. Everything else (admin mutations included) keeps the normal
/// access-control decision even when the token is valid.
///
/// At most one trailing slash is tolerated. The model and version segments
/// must be non-empty; path shapes beyond these exact forms (extra segments,
/// `versions` without a version, other methods) are rejected.
pub fn worker_token_allows(method: &str, path: &str) -> bool {
    let path = path.strip_suffix('/').unwrap_or(path);
    match method {
        "GET" => matches!(path, "/v2/models" | "/metrics"),
        "POST" => {
            let Some(rest) = path.strip_prefix("/v2/models/") else {
                return false;
            };
            match rest.split('/').collect::<Vec<_>>().as_slice() {
                [model, "infer"] => !model.is_empty(),
                [model, "versions", version, "infer"] => !model.is_empty() && !version.is_empty(),
                _ => false,
            }
        }
        _ => false,
    }
}

/// Constant-time byte comparison (timing side-channel on the secret). Length
/// inequality short-circuits — the header NAME and presence are already
/// observable on the wire; the value bytes are compared without data-dependent
/// branching.
pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut acc = Choice::from(1);
    for (x, y) in a.iter().zip(b.iter()) {
        acc &= x.ct_eq(y);
    }
    bool::from(acc)
}

/// Constant-time "is `value` one of `keys`" for the per-model API-key list.
/// Unlike `keys.iter().any(|k| k == value)`, this compares EVERY key in full
/// regardless of an early hit — a plain `==`/`any` short-circuits at the first
/// matching byte and at the first matching key, so a correct key returns
/// faster than a wrong one and leaks via timing. `ct_eq` is constant-time per
/// byte; folding with `|=` (not `||`) never short-circuits across keys.
pub fn ct_contains(keys: &[String], value: &str) -> bool {
    let v = value.as_bytes();
    let mut found = false;
    for k in keys {
        found |= ct_eq(k.as_bytes(), v);
    }
    found
}

/// OpenAI-compact-only auth gate: locks only the /v1 endpoints, leaving other
/// protocols unaffected. Shares the EndpointControl shape and constant-time
/// comparison with access-control Key mode; the difference is that an
/// `authorization` header accepts `Bearer <key>` (prefix stripped per RFC 6750,
/// the standard form used by the official OpenAI SDK), with no loopback
/// exemption (configured means a key is required; local development can omit
/// it). Consumed exclusively by check_openai_gate at the /v1 route handler
/// entry; parsing completes at startup (fail-fast on a missing secret source).
///
/// Constant-time property: a missing header or scheme presence is already
/// visible on the wire, so early returns leak no secret; secret bytes always go
/// through a full `ct_eq` comparison.
#[derive(Debug, Clone)]
pub struct OpenaiAuthGate {
    header: String,
    secret: Vec<u8>,
}

impl OpenaiAuthGate {
    /// Resolve the /v1 gate from config. `None`/`Public` → no gate (explicitly
    /// open); `Key` → fail-fast resolution of the secret source.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Config`] when `key` mode has an empty header
    /// name or its secret source cannot be resolved (missing env var,
    /// unreadable file).
    pub fn build(ctrl: Option<&EndpointControl>) -> Result<Option<Self>, AppError> {
        match ctrl {
            None | Some(EndpointControl::Public) => Ok(None),
            Some(EndpointControl::Key {
                key,
                value,
                value_env,
                value_file,
            }) => {
                if key.trim().is_empty() {
                    return Err(AppError::Config(
                        "openai_compact.auth key mode requires a non-empty header name (`key`)"
                            .into(),
                    ));
                }
                let secret = resolve_secret(
                    value.as_deref(),
                    value_env.as_deref(),
                    value_file.as_deref(),
                )?;
                Ok(Some(Self {
                    header: key.clone(),
                    secret,
                }))
            }
        }
    }

    /// Authorize a /v1 request: `authorization` header → accept `Bearer <key>`
    /// (scheme case-insensitive) or the bare value; any other configured header
    /// → full-value comparison (access-control semantics).
    pub fn check(&self, headers: impl Fn(&str) -> Option<String>) -> bool {
        let Some(presented) = headers(&self.header) else {
            return false;
        };
        if self.header.eq_ignore_ascii_case("authorization") {
            if let Some(token) = strip_bearer(&presented) {
                if ct_eq(token.as_bytes(), &self.secret) {
                    return true;
                }
            }
        }
        ct_eq(presented.as_bytes(), &self.secret)
    }

    /// Used in the 401 attribution message (never logs the secret).
    pub fn header_name(&self) -> &str {
        &self.header
    }
}

/// Strip an RFC 6750 `Bearer ` prefix (scheme is case-insensitive); any other
/// form → None (falls through to the full-value comparison).
fn strip_bearer(value: &str) -> Option<&str> {
    // The scheme name is case-insensitive (RFC 6750 §2.1), which the doc above
    // always claimed — but only the two spellings happened to be handled
    // literally, so an RFC-conformant client sending `BEARER sk-x` (or any other
    // casing) fell through to comparing the whole `BEARER sk-x` value against
    // the secret and was rejected.
    let (scheme, rest) = value.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("Bearer") {
        return Some(rest);
    }
    None
}

/// Resolve the (model, version) an inference-path request targets, or None
/// for non-model paths and model-scoped admin leaves (ready/health/routing/
/// activate/compare/reload/versions CRUD). Custom @route tails resolve to the
/// active version — the fallback handler does the real matching.
///
/// Lives here rather than in the HTTP router because access-control classifies
/// paths before routing, and the engine must not depend on the HTTP adapter.
pub fn access_log_target(path: &str) -> Option<(&str, Option<&str>)> {
    let rest = path.strip_prefix("/v2/models/")?;
    let mut segs = rest.split('/');
    let model = segs.next()?;
    if model.is_empty() {
        return None;
    }
    let segs: Vec<&str> = segs.collect();
    match segs.as_slice() {
        [] => None,
        ["infer" | "events" | "stream" | "bidi" | "decoupled" | "decoupled-stream" | "generate"
        | "generate_stream"] => Some((model, None)),
        ["versions", v, "infer" | "events" | "stream" | "bidi" | "decoupled" | "decoupled-stream" | "generate"
        | "generate_stream"]
            if !v.is_empty() =>
        {
            Some((model, Some(v)))
        }
        ["versions", ..] => None,
        // Bare `reload` is a registered state-changing ADMIN route
        // (POST /v2/models/:m/reload → reload_model_handler, no enforce_auth).
        // It MUST be in this exclusion list, else it falls to the custom-@route
        // `_` arm → Some → classify_http_path returns Inference → unconfigured
        // inference is public → remote unauthenticated reload (DoS). The
        // versioned form is already Admin via the `["versions", ..]` arm.
        // `stats` (GET /v2/models/:m/stats, Triton model statistics) is the
        // same shape: a read-only ADMIN leaf that must never fall into the
        // public inference class. So is `config` (GET /v2/models/:m/config,
        // the active version's redacted config.yaml) — it exposes the model's
        // configuration and must stay behind the admin fail-closed default.
        // `logs` is the read-only worker-log tail: operator-facing output that
        // must never fall into the public inference class.
        ["ready" | "health" | "routing" | "activate" | "compare" | "reload" | "stats" | "config"
        | "logs"] => None,
        // Anything else under /v2/models/{m}/ is a custom @route tail.
        _ => Some((model, None)),
    }
}

/// Classify an HTTP request path into an endpoint class. Health
/// probes are an exact allowlist; inference = anything `access_log_target`
/// treats as a model inference/custom-route path; everything else is admin.
pub fn classify_http_path(path: &str) -> EndpointClass {
    // /v2/health/live|ready are alias routes for livez/readyz — k8s probes
    // and KServe SDK remote liveness target them, so they share the originals'
    // class.
    if matches!(
        path,
        "/health" | "/livez" | "/readyz" | "/startupz" | "/v2/health/live" | "/v2/health/ready"
    ) {
        return EndpointClass::Health;
    }
    if access_log_target(path).is_some() {
        return EndpointClass::Inference;
    }
    // /v1/* belongs to the inference family — otherwise the fail-closed
    // default would treat /v1 as Admin and reject public access.
    if path.starts_with("/v1/") {
        return EndpointClass::Inference;
    }
    EndpointClass::Admin
}

/// Convenience alias used by callers that already hold the shared policy.
pub type SharedAccessControl = Arc<AccessControl>;

/// 12-char SHA-256 hex prefix of a secret. A truncated hash of a high-entropy
/// API key is safe to log for attribution; same family as the TLS certificate
/// fingerprints in tls.rs (sha2 direct dependency).
fn secret_fingerprint(secret: &[u8]) -> String {
    use sha2::Digest;
    use std::fmt::Write as _;
    let digest = sha2::Sha256::digest(secret);
    let mut out = String::with_capacity(12);
    for b in &digest[..6] {
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::Protocol;
    use crate::config::{AccessControlConfig, EndpointControl, HealthControl, ProtocolControl};
    use std::collections::HashMap;

    /// Adapt a test map to the header-lookup closure the policy takes.
    fn lookup(m: &HashMap<String, String>) -> impl Fn(&str) -> Option<String> + '_ {
        |name| m.get(name).cloned()
    }

    fn hdrs(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn key_ctrl(header: &str, secret: &str) -> EndpointControl {
        EndpointControl::Key {
            key: header.to_string(),
            value: Some(secret.to_string()),
            value_env: None,
            value_file: None,
        }
    }

    // ===== Default semantics (fail-closed admin) =====

    #[test]
    fn classify_http_path_v1_is_inference() {
        // /v1/* belongs to the inference family — otherwise the fail-closed
        // default would treat /v1 as Admin and reject public access.
        assert_eq!(
            classify_http_path("/v1/chat/completions"),
            EndpointClass::Inference
        );
        assert_eq!(classify_http_path("/v1/models"), EndpointClass::Inference);
        assert_eq!(
            classify_http_path("/v1/models/foo"),
            EndpointClass::Inference
        );
        assert_eq!(classify_http_path("/health"), EndpointClass::Health);
        assert_eq!(
            classify_http_path("/v2/models/m/infer"),
            EndpointClass::Inference
        );
    }

    /// Protocol-compat evidence: /v2/health/live|ready are alias routes
    /// for livez/readyz (routes.rs:117-118, added for k8s probes/KServe
    /// ecosystem), but they used to classify as Admin — under the default
    /// fail-closed policy a non-loopback probe got 401, and the draining gate's
    /// probe exemption table (http/mod.rs draining_gate) did not include these
    /// two paths either, so a draining-period liveness alias 503 could trigger
    /// a k8s false kill. Aliases must share the originals' class (Health).
    #[test]
    fn test_audit_v2_health_aliases_classify_as_health() {
        assert_eq!(classify_http_path("/v2/health/live"), EndpointClass::Health);
        assert_eq!(
            classify_http_path("/v2/health/ready"),
            EndpointClass::Health
        );
    }

    #[test]
    fn default_admin_loopback_passes_non_loopback_denies() {
        let ac = AccessControl::default();
        let h: HashMap<String, String> = HashMap::new();
        assert!(
            ac.check(EndpointClass::Admin, Protocol::Http, lookup(&h), true),
            "loopback admin passes"
        );
        assert!(
            !ac.check(EndpointClass::Admin, Protocol::Http, lookup(&h), false),
            "non-loopback admin denied (fail-closed)"
        );
    }

    #[test]
    fn default_inference_and_health_public() {
        let ac = AccessControl::default();
        let h: HashMap<String, String> = HashMap::new();
        assert!(ac.check(EndpointClass::Inference, Protocol::Http, lookup(&h), false));
        assert!(ac.check(EndpointClass::Health, Protocol::Http, lookup(&h), false));
        assert!(ac.check(EndpointClass::Inference, Protocol::Grpc, lookup(&h), false));
    }

    // ===== key mode =====

    #[test]
    fn key_correct_value_passes_wrong_denies() {
        let ac = AccessControl::build(&AccessControlConfig {
            admin: ProtocolControl {
                http: Some(key_ctrl("x-api-key", "s3cr3t")),
                grpc: Some(key_ctrl("api-key", "s3cr3t")),
            },
            ..Default::default()
        })
        .unwrap();
        assert!(ac.check(
            EndpointClass::Admin,
            Protocol::Http,
            lookup(&hdrs(&[("x-api-key", "s3cr3t")])),
            false
        ));
        assert!(!ac.check(
            EndpointClass::Admin,
            Protocol::Http,
            lookup(&hdrs(&[("x-api-key", "wrong")])),
            false
        ));
        assert!(
            !ac.check(
                EndpointClass::Admin,
                Protocol::Http,
                lookup(&HashMap::<String, String>::new()),
                false
            ),
            "missing key denied"
        );
        // gRPC uses its own header name.
        assert!(ac.check(
            EndpointClass::Admin,
            Protocol::Grpc,
            lookup(&hdrs(&[("api-key", "s3cr3t")])),
            false
        ));
        assert!(!ac.check(
            EndpointClass::Admin,
            Protocol::Grpc,
            lookup(&hdrs(&[("api-key", "nope")])),
            false
        ));
    }

    #[test]
    fn key_mode_denies_loopback_without_key() {
        // Key mode requires the key regardless of loopback.
        let ac = AccessControl::build(&AccessControlConfig {
            inference: ProtocolControl {
                http: Some(key_ctrl("x-api-key", "k")),
                grpc: None,
            },
            ..Default::default()
        })
        .unwrap();
        assert!(!ac.check(
            EndpointClass::Inference,
            Protocol::Http,
            lookup(&HashMap::<String, String>::new()),
            true
        ));
    }

    #[test]
    fn public_explicit_escape_hatch() {
        let ac = AccessControl::build(&AccessControlConfig {
            admin: ProtocolControl {
                http: Some(EndpointControl::Public),
                grpc: Some(EndpointControl::Public),
            },
            ..Default::default()
        })
        .unwrap();
        assert!(
            ac.check(
                EndpointClass::Admin,
                Protocol::Http,
                lookup(&HashMap::<String, String>::new()),
                false
            ),
            "public admin open to non-loopback"
        );
    }

    // ===== health shorthand applies to both protocols =====

    #[test]
    fn health_shorthand_applies_to_both_protocols() {
        let ac = AccessControl::build(&AccessControlConfig {
            health: HealthControl(Some(key_ctrl("x-api-key", "h"))),
            ..Default::default()
        })
        .unwrap();
        assert!(ac.check(
            EndpointClass::Health,
            Protocol::Http,
            lookup(&hdrs(&[("x-api-key", "h")])),
            false
        ));
        assert!(ac.check(
            EndpointClass::Health,
            Protocol::Grpc,
            lookup(&hdrs(&[("x-api-key", "h")])),
            false
        ));
        assert!(!ac.check(
            EndpointClass::Health,
            Protocol::Http,
            lookup(&HashMap::<String, String>::new()),
            false
        ));
    }

    // ===== build-time resolution / fail-fast =====

    #[test]
    fn key_mode_without_secret_source_fails_build() {
        let ac = AccessControlConfig {
            admin: ProtocolControl {
                http: Some(EndpointControl::Key {
                    key: "x-api-key".to_string(),
                    value: None,
                    value_env: None,
                    value_file: None,
                }),
                grpc: None,
            },
            ..Default::default()
        };
        assert!(
            AccessControl::build(&ac).is_err(),
            "Key mode with no secret source must fail fast"
        );
    }

    #[test]
    fn key_mode_unset_env_fails_build() {
        let ac = AccessControlConfig {
            admin: ProtocolControl {
                http: Some(EndpointControl::Key {
                    key: "x-api-key".to_string(),
                    value: None,
                    value_env: Some("P71_DEFINITELY_UNSET_VAR".to_string()),
                    value_file: None,
                }),
                grpc: None,
            },
            ..Default::default()
        };
        assert!(
            AccessControl::build(&ac).is_err(),
            "unset value_env must fail fast"
        );
    }

    // ===== constant-time compare sanity =====

    /// RFC 6750 makes the auth scheme case-insensitive, so every casing of
    /// `Bearer` must strip. Only two literal spellings used to be handled, which
    /// rejected a conformant client outright.
    #[test]
    fn strip_bearer_is_case_insensitive_on_the_scheme() {
        for value in ["Bearer sk-x", "bearer sk-x", "BEARER sk-x", "BeArEr sk-x"] {
            assert_eq!(
                strip_bearer(value),
                Some("sk-x"),
                "{value:?} must have its scheme stripped"
            );
        }
        // Not the Bearer scheme → None, so the full value is compared instead.
        assert_eq!(strip_bearer("Basic zzz"), None);
        assert_eq!(strip_bearer("Bearer"), None, "a bare scheme is not a token");
        assert_eq!(strip_bearer("BearerX sk-x"), None);
    }

    #[test]
    fn ct_eq_matches_and_rejects() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
        assert!(ct_eq(b"", b""));
    }

    include!("access_control_worker_token_tests.rs");

    // ===== HTTP path classification =====

    #[test]
    fn classify_health_inference_admin() {
        use crate::access_control::classify_http_path;
        assert_eq!(classify_http_path("/health"), EndpointClass::Health);
        assert_eq!(classify_http_path("/readyz"), EndpointClass::Health);
        assert_eq!(
            classify_http_path("/v2/models/m/infer"),
            EndpointClass::Inference
        );
        assert_eq!(
            classify_http_path("/v2/models/m/versions/2/events"),
            EndpointClass::Inference
        );
        assert_eq!(
            classify_http_path("/v2/models/m/summarize"),
            EndpointClass::Inference,
            "custom @route → inference"
        );
        assert_eq!(
            classify_http_path("/v2/repository/models/m/versions/1/load"),
            EndpointClass::Admin
        );
        assert_eq!(classify_http_path("/metrics"), EndpointClass::Admin);
        assert_eq!(classify_http_path("/info"), EndpointClass::Admin);
        assert_eq!(
            classify_http_path("/v2/models/m/ready"),
            EndpointClass::Admin
        );
        // Instance config read — admin class (fail-closed when unconfigured).
        assert_eq!(
            classify_http_path("/v2/server/config"),
            EndpointClass::Admin
        );
    }

    // Bare `POST /v2/models/:m/reload` is a registered state-changing
    // ADMIN route (routes.rs:133) → reload_model_handler (admin.rs:353), which has
    // NO enforce_auth/secondary gate. It MUST classify as Admin so that the
    // default fail-closed policy (admin unconfigured → loopback-only) protects
    // it. `reload` is missing from access_log_target's admin-leaf exclusion list
    // (routes.rs:31: only ready|health|routing|activate|compare), so the bare form
    // falls to the custom-@route `_` arm → Some → **Inference** → unconfigured
    // inference is PUBLIC (check() line 141) → a remote, unauthenticated caller can
    // trigger a model reload (reinit storm / DoS). The versioned form is already
    // Admin via the `["versions", ..]` arm. This test asserts the correct class and
    // FAILS on the current code (returns Inference).
    #[test]
    fn classify_bare_reload_is_admin_not_inference() {
        use crate::access_control::classify_http_path;
        assert_eq!(
            classify_http_path("/v2/models/m/reload"),
            EndpointClass::Admin,
            "bare /reload is an admin route; Inference classification lets a remote \
             unauthenticated caller bypass admin fail-closed"
        );
        // Regression guard: the versioned form is already correct.
        assert_eq!(
            classify_http_path("/v2/models/m/versions/1/reload"),
            EndpointClass::Admin
        );
    }

    // The Triton model-statistics endpoints are admin leaves: classified as
    // Inference they would be public under the unconfigured default and leak
    // per-model traffic counters to any caller. Both the bare and the
    // versioned form must classify as Admin (fail-closed to loopback when
    // access_control is unconfigured).
    #[test]
    fn classify_stats_is_admin_not_inference() {
        use crate::access_control::classify_http_path;
        assert_eq!(
            classify_http_path("/v2/models/m/stats"),
            EndpointClass::Admin,
            "bare /stats must not fall into the public inference class"
        );
        assert_eq!(
            classify_http_path("/v2/models/m/versions/1/stats"),
            EndpointClass::Admin
        );
        assert_eq!(access_log_target("/v2/models/m/stats"), None);
        assert_eq!(access_log_target("/v2/models/m/versions/1/stats"), None);
    }

    // The model config endpoints are admin leaves like stats: classified as
    // Inference they would be public under the unconfigured default and leak
    // the model's (redacted) config.yaml to any caller. The bare form
    // resolves the active version; the versioned form was already Admin via
    // the `["versions", ..]` arm — both are pinned here.
    #[test]
    fn classify_config_is_admin_not_inference() {
        use crate::access_control::classify_http_path;
        assert_eq!(
            classify_http_path("/v2/models/m/config"),
            EndpointClass::Admin,
            "bare /config must not fall into the public inference class"
        );
        assert_eq!(
            classify_http_path("/v2/models/m/versions/1/config"),
            EndpointClass::Admin
        );
        assert_eq!(access_log_target("/v2/models/m/config"), None);
        assert_eq!(access_log_target("/v2/models/m/versions/1/config"), None);
    }

    // The worker-log tail is an admin leaf. A bare `/logs` path must not fall
    // through to the public custom-@route class, and the versioned form is
    // already Admin via the `["versions", ..]` arm — both are pinned here.
    #[test]
    fn classify_logs_is_admin_not_inference() {
        use crate::access_control::classify_http_path;
        assert_eq!(
            classify_http_path("/v2/models/m/logs"),
            EndpointClass::Admin,
            "bare /logs must not fall into the public inference class"
        );
        assert_eq!(
            classify_http_path("/v2/models/m/versions/1/logs"),
            EndpointClass::Admin
        );
        assert_eq!(access_log_target("/v2/models/m/logs"), None);
        assert_eq!(access_log_target("/v2/models/m/versions/1/logs"), None);
    }

    // ===== admin_denies_non_loopback helper =====

    #[test]
    fn admin_denies_non_loopback_helper() {
        assert!(AccessControl::default().admin_denies_non_loopback());
        let ac = AccessControl::build(&AccessControlConfig {
            admin: ProtocolControl {
                http: Some(EndpointControl::Public),
                grpc: Some(EndpointControl::Public),
            },
            ..Default::default()
        })
        .unwrap();
        assert!(!ac.admin_denies_non_loopback());
    }

    // ===== Key fingerprint (audit attribution) =====

    #[test]
    fn key_fingerprint_is_sha256_prefix_of_configured_secret() {
        let ac = AccessControl::build(&AccessControlConfig {
            admin: ProtocolControl {
                http: Some(key_ctrl("x-admin-key", "secret-token-123")),
                grpc: None,
            },
            ..Default::default()
        })
        .unwrap();
        let fp = ac
            .key_fingerprint(EndpointClass::Admin, Protocol::Http)
            .expect("key 模式必须有指纹");
        assert_eq!(fp.len(), 12);
        assert!(fp.chars().all(|c| c.is_ascii_hexdigit()));
        // Matches the SHA-256 prefix of the secret (recomputed independently,
        // so the implementation does not prove itself)
        use sha2::Digest;
        let digest = sha2::Sha256::digest(b"secret-token-123");
        let expected: String = digest[..6].iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(fp, expected);
        // No plaintext
        assert!(!fp.contains("secret"));
    }

    #[test]
    fn trusted_origin_matching_is_exact_and_normalized() {
        let mut ac = AccessControl::default();
        ac.set_trusted_origins(&[
            "https://console.example".to_string(),
            "http://127.0.0.1:3000".to_string(),
        ])
        .unwrap();

        assert!(ac.origin_is_trusted("https://console.example"));
        // Scheme/host case and the scheme's default port do not affect matching.
        assert!(ac.origin_is_trusted("HTTPS://Console.Example"));
        // An origin not on the list — even a parent domain — is not trusted.
        assert!(!ac.origin_is_trusted("https://example"));
        assert!(!ac.origin_is_trusted("https://console.example.evil.tld"));
        assert!(!ac.origin_is_trusted("null"));
        assert!(!ac.origin_is_trusted("not a url"));

        // Malformed entries fail fast at install time.
        let mut bad = AccessControl::default();
        assert!(bad.set_trusted_origins(&["not a url".to_string()]).is_err());
    }

    #[test]
    fn key_fingerprint_none_for_public_and_unconfigured() {
        // public → None
        let ac = AccessControl::build(&AccessControlConfig {
            admin: ProtocolControl {
                http: Some(EndpointControl::Public),
                grpc: None,
            },
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            ac.key_fingerprint(EndpointClass::Admin, Protocol::Http),
            None
        );
        // Unconfigured → None
        let ac = AccessControl::default();
        assert_eq!(
            ac.key_fingerprint(EndpointClass::Admin, Protocol::Http),
            None
        );
        // Key configured only on the http axis → grpc axis returns None
        let ac = AccessControl::build(&AccessControlConfig {
            admin: ProtocolControl {
                http: Some(key_ctrl("x-admin-key", "tok")),
                grpc: None,
            },
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            ac.key_fingerprint(EndpointClass::Admin, Protocol::Grpc),
            None
        );
    }

    #[test]
    fn key_fingerprint_distinguishes_rotated_keys() {
        let build = |secret: &str| {
            AccessControl::build(&AccessControlConfig {
                admin: ProtocolControl {
                    http: Some(key_ctrl("x-admin-key", secret)),
                    grpc: None,
                },
                ..Default::default()
            })
            .unwrap()
        };
        let old = build("old-token");
        let new = build("new-token");
        assert_ne!(
            old.key_fingerprint(EndpointClass::Admin, Protocol::Http),
            new.key_fingerprint(EndpointClass::Admin, Protocol::Http),
            "轮换前后指纹必须可区分"
        );
    }

    // ===== OpenaiAuthGate (locks only the /v1 endpoints) =====
    //
    // Shares the EndpointControl shape and constant-time comparison with
    // access-control Key mode; the difference is that an `authorization` header
    // accepts `Bearer <key>` (RFC 6750 prefix stripped), with no loopback
    // exemption (configured means a key is required). Consumed exclusively by
    // check_openai_gate at the /v1 route handler entry.

    fn gate_ctrl(header: &str, secret: &str) -> EndpointControl {
        EndpointControl::Key {
            key: header.to_string(),
            value: Some(secret.to_string()),
            value_env: None,
            value_file: None,
        }
    }

    #[test]
    fn openai_gate_unconfigured_and_public_build_to_none() {
        assert!(OpenaiAuthGate::build(None).unwrap().is_none());
        assert!(OpenaiAuthGate::build(Some(&EndpointControl::Public))
            .unwrap()
            .is_none());
    }

    #[test]
    fn openai_gate_bearer_prefix_stripped_accepts() {
        let gate = OpenaiAuthGate::build(Some(&gate_ctrl("authorization", "sk-secret")))
            .unwrap()
            .expect("key 模式必须产出 gate");
        // Official OpenAI SDK form: Authorization: Bearer <key>.
        assert!(gate.check(lookup(&hdrs(&[("authorization", "Bearer sk-secret")]))));
        // The RFC 6750 scheme is case-insensitive.
        assert!(gate.check(lookup(&hdrs(&[("authorization", "bearer sk-secret")]))));
        // A raw value matches verbatim (compatibility with configuring the full
        // "Bearer xxx").
        assert!(gate.check(lookup(&hdrs(&[("authorization", "sk-secret")]))));
    }

    #[test]
    fn openai_gate_bearer_rejects_wrong_missing_empty() {
        let gate = OpenaiAuthGate::build(Some(&gate_ctrl("authorization", "sk-secret")))
            .unwrap()
            .unwrap();
        assert!(!gate.check(lookup(&hdrs(&[("authorization", "Bearer wrong")]))));
        assert!(!gate.check(lookup(&hdrs(&[("authorization", "Bearer ")]))));
        assert!(!gate.check(lookup(&hdrs(&[]))), "缺 header 必须拒绝");
        assert!(!gate.check(lookup(&hdrs(&[("authorization", "")]))));
    }

    #[test]
    fn openai_gate_non_authorization_header_raw_only() {
        // A custom header (e.g. x-api-key) keeps access-control semantics:
        // full-value comparison, no Bearer stripping.
        let gate = OpenaiAuthGate::build(Some(&gate_ctrl("x-api-key", "k")))
            .unwrap()
            .unwrap();
        assert!(gate.check(lookup(&hdrs(&[("x-api-key", "k")]))));
        assert!(!gate.check(lookup(&hdrs(&[("x-api-key", "Bearer k")]))));
    }

    #[test]
    fn openai_gate_configured_header_case_insensitive_for_scheme() {
        // Configuring "Authorization" also enables Bearer semantics
        // (eq_ignore_ascii_case). Header lookup case-insensitivity itself comes
        // from the production HeaderMap (the HashMap test impl is
        // case-sensitive); this only verifies the scheme check.
        let gate = OpenaiAuthGate::build(Some(&gate_ctrl("Authorization", "sk-x")))
            .unwrap()
            .unwrap();
        assert!(gate.check(lookup(&hdrs(&[("Authorization", "Bearer sk-x")]))));
        assert!(gate.check(lookup(&hdrs(&[("Authorization", "bearer sk-x")]))));
    }

    #[test]
    fn openai_gate_fail_fast_on_missing_secret() {
        let ctrl = EndpointControl::Key {
            key: "authorization".to_string(),
            value: None,
            value_env: None,
            value_file: None,
        };
        assert!(
            OpenaiAuthGate::build(Some(&ctrl)).is_err(),
            "无 secret 源必须 fail-fast"
        );
    }

    #[test]
    fn openai_gate_fail_fast_on_unset_env() {
        let ctrl = EndpointControl::Key {
            key: "authorization".to_string(),
            value: None,
            value_env: Some("OAI_GATE_DEFINITELY_UNSET".to_string()),
            value_file: None,
        };
        assert!(
            OpenaiAuthGate::build(Some(&ctrl)).is_err(),
            "value_env 未设必须 fail-fast"
        );
    }

    #[test]
    fn openai_gate_fail_fast_on_empty_header_name() {
        let ctrl = EndpointControl::Key {
            key: String::new(),
            value: Some("sk-x".to_string()),
            value_env: None,
            value_file: None,
        };
        assert!(
            OpenaiAuthGate::build(Some(&ctrl)).is_err(),
            "空 header 名必须 fail-fast"
        );
    }
}
