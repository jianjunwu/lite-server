use crate::domain::{BackendKind, CapabilitySet};
use liteserver_proto::liteserver as pb;
use serde::Deserialize;

/// The wire crate owns the handshake schema, protocol versions, and
/// capability types. Re-exported here so every worker path keeps importing
/// through one module.
pub use worker_protocol::{
    supports_unary_cancel, supports_worker_protocol_version, MetricSpec, RouteDecl, TensorMetadata,
    WorkerHandshakeV2, WorkerMetadata, MAX_SUPPORTED_WORKER_PROTOCOL_VERSION,
    MIN_SUPPORTED_WORKER_PROTOCOL_VERSION, WORKER_PROTOCOL_VERSION_V1, WORKER_PROTOCOL_VERSION_V2,
    WORKER_PROTOCOL_VERSION_V3,
};

/// Legacy v1 handshake payload (the only JSON shape from before the v2 wire).
#[derive(Debug, Clone, Deserialize)]
pub struct WorkerStartup {
    pub status: String,
    pub worker_id: u32,
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metric_specs: Option<Vec<MetricSpec>>,
    /// Custom `@route` declarations emitted by the Python worker at handshake.
    /// Empty when the model declares no routes.
    #[serde(default)]
    pub custom_routes: Vec<RouteDecl>,
}

/// Parsed worker execution status (`pb::Status.code`).
///
/// The wire keeps a string for compatibility; this type is the one place that
/// interprets it, so consumers compare states instead of literals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerResponseStatus {
    Ok,
    Error,
    Streaming,
    FinishStreaming,
    Unknown,
}

impl WorkerResponseStatus {
    #[must_use]
    pub fn from_code(code: &str) -> Self {
        match code {
            "Ok" => Self::Ok,
            "Error" => Self::Error,
            "Streaming" => Self::Streaming,
            "FinishStreaming" => Self::FinishStreaming,
            _ => Self::Unknown,
        }
    }

    /// Parse a response's status; a missing status is a successful pipeline
    /// (the historical default).
    #[must_use]
    pub fn from_status(status: Option<&pb::Status>) -> Self {
        status.map_or(Self::Ok, |s| Self::from_code(&s.code))
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "Ok",
            Self::Error => "Error",
            Self::Streaming => "Streaming",
            Self::FinishStreaming => "FinishStreaming",
            Self::Unknown => "Unknown",
        }
    }

    #[must_use]
    pub fn is_ok(self) -> bool {
        matches!(self, Self::Ok)
    }

    #[must_use]
    pub fn is_error(self) -> bool {
        matches!(self, Self::Error)
    }
}

/// Whether a response status names the error state.
#[must_use]
pub fn status_is_error(status: Option<&pb::Status>) -> bool {
    WorkerResponseStatus::from_status(status).is_error()
}

/// Whether a unary response frame carries an error status.
#[must_use]
pub fn is_error_response(response: &pb::Response) -> bool {
    status_is_error(match response.payload.as_ref() {
        Some(pb::response::Payload::Single(single)) => single.status.as_ref(),
        _ => None,
    })
}

/// Empty the legacy `RequestMeta.payload` field on a meta that is about to
/// cross the worker wire.
///
/// No worker implementation reads it — Python drops it in `_meta_from_proto`
/// ("nothing in the framework reads it"), and the Rust projection
/// (`worker_sdk::wire::RequestMeta`) has no such field — while the body
/// already rides the payload-variant data field (`Single.data`,
/// `BatchItem.data`, `StreamOpen.data`). Sending the field would carry the
/// body two to three times per request (unary duplicates `Single.data`; a
/// stream open duplicates `StreamOpen.data` in both meta copies). The proto
/// field stays on the schema for wire compatibility, so older cores and
/// workers interoperate either way.
///
/// Builders keep accepting the payload as a local carrier between the
/// transport and the queue (e.g. `QueueItem.data` is seeded from it); every
/// final `pb::Request` construction site strips it through this helper.
pub fn strip_meta_payload(meta: &mut pb::RequestMeta) {
    meta.payload = bytes::Bytes::new();
}

/// Parsed worker startup status from the handshake line.
///
/// The wire keeps a free-form string for compatibility; this type is the single
/// place the core interprets it, so callers compare states instead of literals.
/// Unknown values are preserved for diagnostics and never count as ready.
///
/// `From<String>`/`From<&str>` are allowed here, unlike the boundary ID types,
/// because this is a parsed diagnostic view of a value the wire already carries,
/// not a validated identifier: the wire can produce any string, and the enum
/// must not reject one during handshake parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerHandshakeStatus {
    Ready,
    Error,
    /// Any other wire value, preserved so logs can show what the worker sent.
    Other(String),
}

impl WorkerHandshakeStatus {
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Ready => "ready",
            Self::Error => "error",
            Self::Other(raw) => raw,
        }
    }

    #[must_use]
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
}

impl From<String> for WorkerHandshakeStatus {
    fn from(raw: String) -> Self {
        match raw.as_str() {
            "ready" => Self::Ready,
            "error" => Self::Error,
            _ => Self::Other(raw),
        }
    }
}

impl From<&str> for WorkerHandshakeStatus {
    fn from(raw: &str) -> Self {
        match raw {
            "ready" => Self::Ready,
            "error" => Self::Error,
            _ => Self::Other(raw.to_owned()),
        }
    }
}

impl std::fmt::Display for WorkerHandshakeStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One ready/failure handshake normalized across protocol versions.
///
/// The core consumes this type and never branches on the wire version again.
#[derive(Debug, Clone)]
pub struct WorkerHandshake {
    pub protocol_version: u32,
    pub backend_kind: BackendKind,
    pub status: WorkerHandshakeStatus,
    pub worker_id: u32,
    pub message: Option<String>,
    pub capabilities: CapabilitySet,
    pub metadata: WorkerMetadata,
    pub metric_specs: Option<Vec<MetricSpec>>,
    pub custom_routes: Vec<RouteDecl>,
}

impl WorkerHandshake {
    pub fn is_ready(&self) -> bool {
        self.status.is_ready()
    }

    /// True for a handshake normalized from the legacy v1 shape.
    ///
    /// `parse` records [`WORKER_PROTOCOL_VERSION_V1`] only on the legacy path,
    /// so the version alone identifies the shape; a separate boolean would
    /// duplicate a fact the parser already encodes.
    #[must_use]
    pub fn is_legacy(&self) -> bool {
        self.protocol_version == WORKER_PROTOCOL_VERSION_V1
    }

    /// Parse a ready/failure line, accepting v2 and the legacy v1 shape.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeParseError::UnsupportedVersion`] when the worker
    /// declares an out-of-range protocol version,
    /// [`HandshakeParseError::MissingVersion`] when it emits versioned-schema
    /// fields without a usable `protocol_version`, and
    /// [`HandshakeParseError::Json`] when the line is not a handshake.
    pub fn parse(line: &str) -> Result<Self, HandshakeParseError> {
        let value: serde_json::Value =
            serde_json::from_str(line).map_err(|source| HandshakeParseError::Json { source })?;
        let protocol_version = match value.get("protocol_version") {
            // An explicit null is not the same as an absent key: the worker
            // declared a versioned schema but left the version empty.
            Some(serde_json::Value::Null) => return Err(HandshakeParseError::MissingVersion),
            Some(raw) => Some(
                serde_json::from_value::<u32>(raw.clone())
                    .map_err(|source| HandshakeParseError::Json { source })?,
            ),
            None => {
                if has_v2_marker(&value) {
                    return Err(HandshakeParseError::MissingVersion);
                }
                None
            }
        };
        match protocol_version {
            Some(version) if version != WORKER_PROTOCOL_VERSION_V1 => {
                if !supports_worker_protocol_version(version) {
                    return Err(HandshakeParseError::UnsupportedVersion(version));
                }
                let v2: WorkerHandshakeV2 = serde_json::from_value(value)
                    .map_err(|source| HandshakeParseError::Json { source })?;
                Ok(Self::from_v2(v2))
            }
            _ => {
                let v1: WorkerStartup = serde_json::from_value(value)
                    .map_err(|source| HandshakeParseError::Json { source })?;
                Ok(Self::from_legacy(v1))
            }
        }
    }

    fn from_v2(v2: WorkerHandshakeV2) -> Self {
        Self {
            protocol_version: v2.protocol_version,
            backend_kind: v2.backend_kind,
            status: v2.status.into(),
            worker_id: v2.worker_id,
            message: v2.message,
            capabilities: v2.capabilities,
            metadata: v2.metadata,
            metric_specs: v2.metric_specs,
            custom_routes: v2.custom_routes,
        }
    }

    fn from_legacy(v1: WorkerStartup) -> Self {
        let mut capabilities = CapabilitySet::python_legacy();
        capabilities.custom_routes = !v1.custom_routes.is_empty();
        capabilities.custom_metrics = v1
            .metric_specs
            .as_ref()
            .is_some_and(|specs| !specs.is_empty());
        Self {
            protocol_version: WORKER_PROTOCOL_VERSION_V1,
            backend_kind: BackendKind::Python,
            status: v1.status.into(),
            worker_id: v1.worker_id,
            message: v1.message,
            capabilities,
            metadata: WorkerMetadata::default(),
            metric_specs: v1.metric_specs,
            custom_routes: v1.custom_routes,
        }
    }
}

/// Why a handshake line could not be parsed.
///
/// `#[non_exhaustive]`: new failure classes may be added, so downstream
/// `match`es need a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HandshakeParseError {
    /// The worker declared a protocol version outside the supported range.
    #[error(
        "unsupported worker protocol version {0} \
         (core supports {min}..={max})",
        min = MIN_SUPPORTED_WORKER_PROTOCOL_VERSION,
        max = MAX_SUPPORTED_WORKER_PROTOCOL_VERSION,
    )]
    UnsupportedVersion(u32),
    /// The line is not a handshake the core can parse.
    #[error("worker handshake JSON parse error: {source}")]
    Json {
        #[source]
        source: serde_json::Error,
    },
    /// The line carries versioned-schema fields but no usable
    /// `protocol_version`. Falling back to the legacy parser would silently
    /// grant the worker the full legacy capability set, so fail fast.
    #[error(
        "worker handshake carries v2+ fields but no usable protocol_version; \
         refusing to parse it as a legacy v1 worker"
    )]
    MissingVersion,
}

/// Keys that only the versioned (v2+) schema carries.
///
/// `metric_specs` and `custom_routes` are deliberately absent: they predate
/// v2, so a genuine legacy line may still carry them and they cannot
/// discriminate between the two schemas.
const V2_MARKER_KEYS: &[&str] = &["backend_kind", "capabilities", "metadata"];

fn has_v2_marker(value: &serde_json::Value) -> bool {
    value
        .as_object()
        .is_some_and(|object| V2_MARKER_KEYS.iter().any(|key| object.contains_key(*key)))
}

// ===== Route declarations =====
// Route declaration shared between the Rust HTTP layer and the Python
// model-worker route integration.

/// Reserved first-segment leaves under `/v2/models/:model_name/` — registered
/// as exact axum routes (see `crates/transport-http/src/http/routes.rs`). A `@route` whose tail
/// starts with one of these would shadow a system route, so `is_reserved_route`
/// gates ingestion (warn + skip). Source of truth: the `.route(...)` calls in
/// `create_routes`.
pub const SYSTEM_ROUTE_LEAVES: &[&str] = &[
    "compare", "versions", "ready", "health", "reload", "infer", "events", "stream",
];

/// True if a declared route tail (e.g. "/status", "/infer", "/pets/{id}")
/// collides with a system-reserved leaf. Matches on the first path segment.
pub fn is_reserved_route(route: &str) -> bool {
    let first = route
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or("");
    !first.is_empty() && SYSTEM_ROUTE_LEAVES.contains(&first)
}

/// Convert Python `{param}` placeholders (from route decorators) to axum
/// `:param` route syntax. Shared by route registration and route-policy
/// keying so both sides agree on the same route string.
pub fn convert_path_params(route: &str) -> String {
    let mut result = String::with_capacity(route.len());
    let mut chars = route.chars();
    while let Some(c) = chars.next() {
        if c == '{' {
            result.push(':');
            for c2 in chars.by_ref() {
                if c2 == '}' {
                    break;
                }
                result.push(c2);
            }
        } else {
            result.push(c);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_response_status_parses_wire_codes() {
        assert_eq!(
            WorkerResponseStatus::from_code("Ok"),
            WorkerResponseStatus::Ok
        );
        assert_eq!(
            WorkerResponseStatus::from_code("Error"),
            WorkerResponseStatus::Error
        );
        assert_eq!(
            WorkerResponseStatus::from_code("Streaming"),
            WorkerResponseStatus::Streaming
        );
        assert_eq!(
            WorkerResponseStatus::from_code("FinishStreaming"),
            WorkerResponseStatus::FinishStreaming
        );
        assert_eq!(
            WorkerResponseStatus::from_code("future-state"),
            WorkerResponseStatus::Unknown
        );
        assert_eq!(WorkerResponseStatus::Ok.as_str(), "Ok");
    }

    #[test]
    fn missing_response_status_is_ok_but_error_is_typed() {
        assert!(WorkerResponseStatus::from_status(None).is_ok());
        let error = pb::Status {
            code: "Error".to_string(),
            message: "boom".to_string(),
        };
        assert!(WorkerResponseStatus::from_status(Some(&error)).is_error());
        // An empty wire code is not Ok — only a missing status defaults to Ok.
        assert_eq!(
            WorkerResponseStatus::from_status(Some(&pb::Status::default())),
            WorkerResponseStatus::Unknown
        );
    }

    #[test]
    fn test_worker_startup_with_metric_specs() {
        let json = r#"{
            "status": "ready",
            "worker_id": 0,
            "metric_specs": [
                {"name": "cache_hit_rate", "metric_type": "gauge"},
                {"name": "errors", "metric_type": "counter"}
            ]
        }"#;
        let startup: WorkerStartup = serde_json::from_str(json).unwrap();
        assert_eq!(startup.status, "ready");
        assert_eq!(startup.worker_id, 0);
        let specs = startup.metric_specs.unwrap();
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].name, "cache_hit_rate");
        assert_eq!(specs[0].metric_type, "gauge");
        assert_eq!(specs[1].name, "errors");
        assert_eq!(specs[1].metric_type, "counter");
    }

    #[test]
    fn test_worker_startup_without_metric_specs() {
        let json = r#"{"status": "ready", "worker_id": 1}"#;
        let startup: WorkerStartup = serde_json::from_str(json).unwrap();
        assert_eq!(startup.status, "ready");
        assert_eq!(startup.worker_id, 1);
        assert!(startup.metric_specs.is_none());
    }

    // ===== convert_path_params =====

    #[test]
    fn test_convert_path_params() {
        assert_eq!(convert_path_params("/pets"), "/pets");
        assert_eq!(convert_path_params("/pets/{id}"), "/pets/:id");
        assert_eq!(
            convert_path_params("/pets/{id}/owner/{oid}"),
            "/pets/:id/owner/:oid"
        );
    }

    // ===== system-route guard + custom_routes handshake =====

    #[test]
    fn test_is_reserved_route_reserved_leaves() {
        for leaf in [
            "infer", "events", "stream", "versions", "ready", "health", "reload", "compare",
        ] {
            assert!(
                is_reserved_route(&format!("/{leaf}")),
                "{leaf} should be reserved"
            );
            assert!(
                is_reserved_route(leaf),
                "{leaf} (no slash) should be reserved"
            );
        }
        // server-level health probes live at root, not under the model
        // namespace, so they are NOT reserved here
        for leaf in ["livez", "readyz", "startupz"] {
            assert!(
                !is_reserved_route(&format!("/{leaf}")),
                "{leaf} should not be reserved"
            );
        }
        // a reserved first segment with deeper tail is still reserved
        assert!(is_reserved_route("/versions/v2/status"));
        assert!(is_reserved_route("/infer/sub"));
    }

    #[test]
    fn test_is_reserved_route_custom_routes_pass() {
        assert!(!is_reserved_route("/status"));
        assert!(!is_reserved_route("/pets/{id}"));
        assert!(!is_reserved_route("/pets/123"));
        assert!(!is_reserved_route("/custom-infer"));
        assert!(!is_reserved_route("")); // empty → not reserved (no first segment)
    }

    #[test]
    fn test_worker_startup_custom_routes_roundtrip() {
        let json = r#"{
            "status": "ready",
            "worker_id": 0,
            "custom_routes": [
                {"route": "/status", "methods": ["GET"]},
                {"route": "/pets/{id}", "methods": ["GET", "POST"]}
            ]
        }"#;
        let startup: WorkerStartup = serde_json::from_str(json).unwrap();
        assert_eq!(startup.custom_routes.len(), 2);
        assert_eq!(startup.custom_routes[0].route, "/status");
        assert_eq!(startup.custom_routes[0].methods, vec!["GET".to_string()]);
        assert_eq!(
            startup.custom_routes[1].methods,
            vec!["GET".to_string(), "POST".to_string()]
        );
    }

    #[test]
    fn test_worker_startup_custom_routes_default_empty() {
        let json = r#"{"status": "ready", "worker_id": 0}"#;
        let startup: WorkerStartup = serde_json::from_str(json).unwrap();
        assert!(startup.custom_routes.is_empty());
    }

    #[test]
    fn test_route_decl_ignores_unknown_fields() {
        // Slimmed RouteDecl has no rate_limit/cors; serde ignores unknown
        // fields (no deny_unknown_fields), so a stale emitter that still adds
        // them will not break the handshake.
        let json = r#"{"route":"/x","methods":["GET"],"rate_limit":{"requests_per_minute":10}}"#;
        let decl: RouteDecl = serde_json::from_str(json).unwrap();
        assert_eq!(decl.route, "/x");
        assert_eq!(decl.methods, vec!["GET".to_string()]);
    }

    // ===== SYSTEM_ROUTE_LEAVES must not over-guard root-level probes =====

    /// Regression: `livez`, `readyz`, `startupz` are root-level HTTP
    /// probes (`/livez`, ...). A `@route.get("/livez")` declaration creates
    /// a route at `/v2/models/:m/livez` — a different path that does not
    /// shadow the root probe, so it must be allowed.
    ///
    /// `infer` / `events` / `stream` ARE exact routes under
    /// `/v2/models/:m/`, so they stay reserved.
    #[test]
    fn root_probes_are_not_reserved_in_model_namespace() {
        for probe in &["livez", "readyz", "startupz"] {
            assert!(
                !SYSTEM_ROUTE_LEAVES.contains(probe),
                "{probe} lives at root /{probe}, not under /v2/models/:m/{probe}"
            );
            assert!(
                !is_reserved_route(probe),
                "@route.get(\"/{probe}\") must be allowed at /v2/models/:m/{probe}"
            );
        }

        // SANITY: "infer" / "events" / "stream" ARE model-namespace leaves
        // and MUST stay reserved.
        for leaf in &["infer", "events", "stream"] {
            assert!(
                SYSTEM_ROUTE_LEAVES.contains(leaf),
                "{leaf} must be reserved (it is a model-namespace leaf)"
            );
        }
    }

    // ===== Version-dispatching handshake parser =====

    #[test]
    fn parses_v2_handshake_with_capabilities() {
        let line = r#"{
            "protocol_version": 2,
            "backend_kind": "rust",
            "status": "ready",
            "worker_id": 3,
            "capabilities": {"unary": true, "stream": true},
            "metadata": {"inputs": [{"name": "input", "datatype": "FP32", "shape": [-1, 4]}]},
            "metric_specs": [{"name": "requests", "metric_type": "counter"}],
            "custom_routes": [{"route": "/status", "methods": ["GET"]}]
        }"#;
        let handshake = WorkerHandshake::parse(line).unwrap();

        assert!(!handshake.is_legacy());
        assert_eq!(handshake.status, WorkerHandshakeStatus::Ready);
        assert_eq!(handshake.protocol_version, WORKER_PROTOCOL_VERSION_V2);
        assert_eq!(handshake.backend_kind, BackendKind::Rust);
        assert_eq!(
            handshake.capabilities,
            CapabilitySet {
                unary: true,
                stream: true,
                ..CapabilitySet::none()
            }
        );
        assert_eq!(handshake.metadata.inputs.len(), 1);
        assert_eq!(handshake.custom_routes.len(), 1);
        assert!(handshake.is_ready());
    }

    #[test]
    fn legacy_handshake_infers_python_capabilities() {
        let line = r#"{
            "status": "ready",
            "worker_id": 4,
            "metric_specs": [{"name": "hits", "metric_type": "counter"}],
            "custom_routes": [{"route": "/status", "methods": ["GET"]}]
        }"#;
        let handshake = WorkerHandshake::parse(line).unwrap();

        assert!(handshake.is_legacy());
        assert_eq!(handshake.status, WorkerHandshakeStatus::Ready);
        assert_eq!(handshake.protocol_version, WORKER_PROTOCOL_VERSION_V1);
        assert_eq!(handshake.backend_kind, BackendKind::Python);
        assert!(handshake.capabilities.unary);
        assert!(handshake.capabilities.stream);
        assert!(handshake.capabilities.custom_routes);
        assert!(handshake.capabilities.custom_metrics);
        assert!(handshake.capabilities.protocols.kserve);
        assert!(handshake.metadata.inputs.is_empty());
    }

    #[test]
    fn legacy_handshake_without_routes_or_metrics_is_narrower() {
        let handshake = WorkerHandshake::parse(r#"{"status":"ready","worker_id":0}"#).unwrap();
        assert!(handshake.is_legacy());
        assert!(!handshake.capabilities.custom_routes);
        assert!(!handshake.capabilities.custom_metrics);
    }

    #[test]
    fn handshake_status_maps_wire_strings_to_states() {
        assert_eq!(
            WorkerHandshakeStatus::from("ready"),
            WorkerHandshakeStatus::Ready
        );
        assert_eq!(
            WorkerHandshakeStatus::from(String::from("error")),
            WorkerHandshakeStatus::Error
        );
        assert_eq!(
            WorkerHandshakeStatus::from("starting"),
            WorkerHandshakeStatus::Other("starting".to_string())
        );

        assert!(WorkerHandshakeStatus::Ready.is_ready());
        assert!(!WorkerHandshakeStatus::Error.is_ready());
        assert!(!WorkerHandshakeStatus::Other("ready ".to_string()).is_ready());

        assert_eq!(WorkerHandshakeStatus::Ready.as_str(), "ready");
        assert_eq!(WorkerHandshakeStatus::Error.as_str(), "error");
        assert_eq!(
            WorkerHandshakeStatus::Other("starting".to_string()).as_str(),
            "starting"
        );
        assert_eq!(WorkerHandshakeStatus::Ready.to_string(), "ready");
        assert_eq!(
            WorkerHandshakeStatus::Other("starting".to_string()).to_string(),
            "starting"
        );
    }

    #[test]
    fn error_and_unknown_statuses_are_not_ready() {
        let error =
            WorkerHandshake::parse(r#"{"status":"error","worker_id":0,"message":"boom"}"#).unwrap();
        assert_eq!(error.status, WorkerHandshakeStatus::Error);
        assert!(!error.is_ready());

        let v2 = WorkerHandshake::parse(
            r#"{"protocol_version":2,"backend_kind":"rust","status":"starting","worker_id":0}"#,
        )
        .unwrap();
        assert_eq!(
            v2.status,
            WorkerHandshakeStatus::Other("starting".to_string())
        );
        assert!(!v2.is_ready());
        assert!(!v2.is_legacy());
    }

    #[test]
    fn handshake_with_v2_fields_but_no_version_fails_fast() {
        // A third-party worker that emits the v2 schema but forgets
        // `protocol_version` used to fall through to the legacy v1 parser and
        // silently inherit the full legacy capability set.
        let line = r#"{
            "backend_kind": "rust",
            "status": "ready",
            "worker_id": 0,
            "capabilities": {"unary": true, "stream": true},
            "metadata": {"inputs": []}
        }"#;
        let err = WorkerHandshake::parse(line).unwrap_err();
        assert!(
            err.to_string().contains("protocol_version"),
            "error must name the missing version: {err}"
        );
    }

    #[test]
    fn handshake_with_null_version_and_v2_fields_fails_fast() {
        let line = r#"{
            "protocol_version": null,
            "backend_kind": "rust",
            "status": "ready",
            "worker_id": 0,
            "capabilities": {"unary": true}
        }"#;
        let err = WorkerHandshake::parse(line).unwrap_err();
        assert!(
            err.to_string().contains("protocol_version"),
            "error must name the missing version: {err}"
        );
    }

    #[test]
    fn exact_legacy_shape_still_parses_as_python_legacy() {
        let handshake =
            WorkerHandshake::parse(r#"{"worker_id":7,"status":"ready","message":"hi"}"#).unwrap();
        assert!(handshake.is_legacy());
        assert_eq!(handshake.protocol_version, WORKER_PROTOCOL_VERSION_V1);
        assert_eq!(handshake.backend_kind, BackendKind::Python);
        assert_eq!(handshake.worker_id, 7);
        assert_eq!(handshake.message.as_deref(), Some("hi"));
        assert_eq!(handshake.capabilities, CapabilitySet::python_legacy());
    }

    #[test]
    fn unsupported_version_is_an_actionable_error() {
        let line =
            r#"{"protocol_version": 4, "backend_kind": "rust", "status": "ready", "worker_id": 0}"#;
        let err = WorkerHandshake::parse(line).unwrap_err();
        assert!(matches!(err, HandshakeParseError::UnsupportedVersion(4)));
        assert_eq!(
            err.to_string(),
            "unsupported worker protocol version 4 (core supports 1..=3)"
        );
    }

    #[test]
    fn v3_handshake_parses_and_reports_the_cancel_capability() {
        let line =
            r#"{"protocol_version": 3, "backend_kind": "rust", "status": "ready", "worker_id": 0}"#;
        let handshake = WorkerHandshake::parse(line).expect("v3 must parse");
        assert_eq!(handshake.protocol_version, WORKER_PROTOCOL_VERSION_V3);
        assert!(handshake.is_ready());
        assert!(supports_unary_cancel(handshake.protocol_version));
    }

    #[test]
    fn malformed_handshake_is_a_parse_error() {
        let err = WorkerHandshake::parse("not json").unwrap_err();
        assert!(matches!(err, HandshakeParseError::Json { .. }));
        assert!(
            err.to_string()
                .starts_with("worker handshake JSON parse error: "),
            "{err}"
        );
        assert!(
            std::error::Error::source(&err).is_some(),
            "the serde_json cause must be exposed as the error source"
        );
        let line = r#"{"protocol_version": 2, "backend_kind": "python", "status": "ready", "worker_id": 0, "capabilities": {"vision": true}}"#;
        assert!(matches!(
            WorkerHandshake::parse(line),
            Err(HandshakeParseError::Json { .. })
        ));
    }

    #[test]
    fn strip_meta_payload_empties_only_the_payload() {
        let mut meta = pb::RequestMeta {
            route: "/predict".to_string(),
            request_id: "rid-1".to_string(),
            client_ip: "10.0.0.7".to_string(),
            headers: [("x-a".to_string(), "b".to_string())].into_iter().collect(),
            sequence_id: Some("seq-1".to_string()),
            deadline_unix_ns: Some(1234),
            operation: Some("chat".to_string()),
            payload: bytes::Bytes::from_static(b"the body"),
            ..Default::default()
        };
        strip_meta_payload(&mut meta);
        assert!(meta.payload.is_empty());
        assert_eq!(meta.route, "/predict");
        assert_eq!(meta.request_id, "rid-1");
        assert_eq!(meta.client_ip, "10.0.0.7");
        assert_eq!(meta.headers.get("x-a").map(String::as_str), Some("b"));
        assert_eq!(meta.sequence_id.as_deref(), Some("seq-1"));
        assert_eq!(meta.deadline_unix_ns, Some(1234));
        assert_eq!(meta.operation.as_deref(), Some("chat"));
    }
}
