use crate::domain::{BackendKind, CapabilitySet};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// The wire crate owns the handshake schema, protocol versions, and
/// capability types. Re-exported here so every worker path keeps importing
/// through one module.
pub use lite_server_worker_protocol::{
    supports_worker_protocol_version, MetricSpec, RouteDecl, TensorMetadata, WorkerHandshakeV2,
    WorkerMetadata, MAX_SUPPORTED_WORKER_PROTOCOL_VERSION, MIN_SUPPORTED_WORKER_PROTOCOL_VERSION,
    WORKER_PROTOCOL_VERSION_V1, WORKER_PROTOCOL_VERSION_V2,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InferenceRequest {
    pub uid: String,
    pub payload: RequestPayload,
}

/// A metric reported by a Python worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerMetric {
    pub name: String,
    pub value: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub labels: Option<HashMap<String, String>>,
    #[serde(rename = "type")]
    pub metric_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchItem {
    pub uid: String,
    pub data: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum RequestPayload {
    #[serde(rename = "INFER")]
    Infer { data: serde_json::Value },
    #[serde(rename = "BATCH_INFER")]
    BatchInfer { items: Vec<BatchItem> },
    #[serde(rename = "STREAM_OPEN")]
    StreamOpen { stream_id: String },
    #[serde(rename = "STREAM_CHUNK")]
    StreamChunk {
        stream_id: String,
        chunk: serde_json::Value,
    },
    #[serde(rename = "STREAM_CLOSE")]
    StreamClose { stream_id: String },
    #[serde(rename = "STREAM_CANCEL")]
    StreamCancel { stream_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InferenceResponse {
    pub uid: String,
    pub data: Option<serde_json::Value>,
    pub status: ResponseStatus,
    pub worker_id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Vec<WorkerMetric>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResponseStatus {
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl ResponseStatus {
    pub fn ok() -> Self {
        Self {
            code: "Ok".to_string(),
            message: None,
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        Self {
            code: "Error".to_string(),
            message: Some(message.into()),
        }
    }

    pub fn streaming() -> Self {
        Self {
            code: "Streaming".to_string(),
            message: None,
        }
    }

    pub fn finish_streaming() -> Self {
        Self {
            code: "FinishStreaming".to_string(),
            message: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchInferenceResponse {
    #[serde(rename = "type")]
    pub response_type: String,
    pub items: Vec<BatchResponseItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Vec<WorkerMetric>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchResponseItem {
    pub uid: String,
    pub data: Option<serde_json::Value>,
    pub status: ResponseStatus,
    pub worker_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerStartup {
    pub status: String,
    pub worker_id: u32,
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metric_specs: Option<Vec<MetricSpec>>,
    /// Custom `@route` declarations emitted by the Python worker at handshake
    /// (phase 2). Empty list when the model declares no routes.
    #[serde(default)]
    pub custom_routes: Vec<RouteDecl>,
}

/// One ready/failure handshake normalized across protocol versions.
///
/// The core consumes this type and never branches on the wire version again.
/// `legacy` is true for a v1 worker that declared no version or capabilities.
#[derive(Debug, Clone)]
pub struct WorkerHandshake {
    pub protocol_version: u32,
    pub backend_kind: BackendKind,
    pub status: String,
    pub worker_id: u32,
    pub message: Option<String>,
    pub capabilities: CapabilitySet,
    pub metadata: WorkerMetadata,
    pub metric_specs: Option<Vec<MetricSpec>>,
    pub custom_routes: Vec<RouteDecl>,
    pub legacy: bool,
}

impl WorkerHandshake {
    pub fn is_ready(&self) -> bool {
        self.status == "ready"
    }

    /// Parse a ready/failure line, accepting v2 and the legacy v1 shape.
    pub fn parse(line: &str) -> Result<Self, HandshakeParseError> {
        let probe: HandshakeVersionProbe =
            serde_json::from_str(line).map_err(|e| HandshakeParseError::Json(e.to_string()))?;
        match probe.protocol_version {
            Some(version) if version != WORKER_PROTOCOL_VERSION_V1 => {
                if !supports_worker_protocol_version(version) {
                    return Err(HandshakeParseError::UnsupportedVersion(version));
                }
                let v2: WorkerHandshakeV2 = serde_json::from_str(line)
                    .map_err(|e| HandshakeParseError::Json(e.to_string()))?;
                Ok(Self::from_v2(v2))
            }
            _ => {
                let v1: WorkerStartup = serde_json::from_str(line)
                    .map_err(|e| HandshakeParseError::Json(e.to_string()))?;
                Ok(Self::from_legacy(v1))
            }
        }
    }

    fn from_v2(v2: WorkerHandshakeV2) -> Self {
        Self {
            protocol_version: v2.protocol_version,
            backend_kind: v2.backend_kind,
            status: v2.status,
            worker_id: v2.worker_id,
            message: v2.message,
            capabilities: v2.capabilities,
            metadata: v2.metadata,
            metric_specs: v2.metric_specs,
            custom_routes: v2.custom_routes,
            legacy: false,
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
            status: v1.status,
            worker_id: v1.worker_id,
            message: v1.message,
            capabilities,
            metadata: WorkerMetadata::default(),
            metric_specs: v1.metric_specs,
            custom_routes: v1.custom_routes,
            legacy: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandshakeParseError {
    /// The worker declared a protocol version outside the supported range.
    UnsupportedVersion(u32),
    /// The line is not a handshake the core can parse.
    Json(String),
}

impl std::fmt::Display for HandshakeParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsupportedVersion(version) => write!(
                f,
                "unsupported worker protocol version {version} \
                 (core supports {MIN_SUPPORTED_WORKER_PROTOCOL_VERSION}..={MAX_SUPPORTED_WORKER_PROTOCOL_VERSION})"
            ),
            Self::Json(message) => write!(f, "worker handshake JSON parse error: {message}"),
        }
    }
}

impl std::error::Error for HandshakeParseError {}

/// Minimal probe used to select the handshake schema before full parsing.
#[derive(Deserialize)]
struct HandshakeVersionProbe {
    #[serde(default)]
    protocol_version: Option<u32>,
}

// ===== Route declarations =====
// Route declaration shared between the Rust HTTP layer and the Python
// model-worker route integration (phase 2).

/// Reserved first-segment leaves under `/v2/models/:model_name/` — registered
/// as exact axum routes (see `src/http/routes.rs`). A `@route` whose tail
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
/// keying so both sides agree on the same route string (C10 dedup).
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
    use serde_json::json;

    #[test]
    fn test_batch_infer_serde() {
        let req = InferenceRequest {
            uid: "batch-1".to_string(),
            payload: RequestPayload::BatchInfer {
                items: vec![
                    BatchItem {
                        uid: "u1".to_string(),
                        data: json!({"input": 5}),
                    },
                    BatchItem {
                        uid: "u2".to_string(),
                        data: json!({"input": 7}),
                    },
                ],
            },
        };
        let json_str = serde_json::to_string(&req).unwrap();
        assert!(json_str.contains("BATCH_INFER"));
        assert!(json_str.contains("u1"));
        assert!(json_str.contains("u2"));

        let decoded: InferenceRequest = serde_json::from_str(&json_str).unwrap();
        match decoded.payload {
            RequestPayload::BatchInfer { items } => {
                assert_eq!(items.len(), 2);
                assert_eq!(items[0].uid, "u1");
            }
            _ => panic!("expected BatchInfer"),
        }
    }

    #[test]
    fn test_batch_response_serde() {
        let resp = BatchInferenceResponse {
            response_type: "BATCH_RESPONSE".to_string(),
            items: vec![
                BatchResponseItem {
                    uid: "u1".to_string(),
                    data: Some(json!({"output": 10})),
                    status: ResponseStatus::ok(),
                    worker_id: 0,
                },
                BatchResponseItem {
                    uid: "u2".to_string(),
                    data: None,
                    status: ResponseStatus::error("boom"),
                    worker_id: 1,
                },
            ],
            metrics: None,
        };
        let json_str = serde_json::to_string(&resp).unwrap();
        assert!(json_str.contains("BATCH_RESPONSE"));

        let decoded: BatchInferenceResponse = serde_json::from_str(&json_str).unwrap();
        assert_eq!(decoded.items.len(), 2);
        assert_eq!(decoded.items[0].status.code, "Ok");
        assert_eq!(decoded.items[1].status.code, "Error");
    }

    #[test]
    fn test_infer_payload_serde() {
        let req = InferenceRequest {
            uid: "req-1".to_string(),
            payload: RequestPayload::Infer {
                data: json!({"input": 3}),
            },
        };
        let json_str = serde_json::to_string(&req).unwrap();
        let decoded: InferenceRequest = serde_json::from_str(&json_str).unwrap();
        match decoded.payload {
            RequestPayload::Infer { data } => {
                assert_eq!(data, json!({"input": 3}));
            }
            _ => panic!("expected Infer"),
        }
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

    // ===== convert_path_params (C10) =====

    #[test]
    fn test_convert_path_params() {
        assert_eq!(convert_path_params("/pets"), "/pets");
        assert_eq!(convert_path_params("/pets/{id}"), "/pets/:id");
        assert_eq!(
            convert_path_params("/pets/{id}/owner/{oid}"),
            "/pets/:id/owner/:oid"
        );
    }

    // ===== system-route guard + custom_routes handshake (phase 2) =====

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
        // namespace, so they are NOT reserved here (B3)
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

    // ===== B3: SYSTEM_ROUTE_LEAVES must not over-guard root-level probes =====

    /// Regression for B3: `livez`, `readyz`, `startupz` are root-level HTTP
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

        assert!(!handshake.legacy);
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

        assert!(handshake.legacy);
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
        assert!(handshake.legacy);
        assert!(!handshake.capabilities.custom_routes);
        assert!(!handshake.capabilities.custom_metrics);
    }

    #[test]
    fn unsupported_version_is_an_actionable_error() {
        let line =
            r#"{"protocol_version": 3, "backend_kind": "rust", "status": "ready", "worker_id": 0}"#;
        let err = WorkerHandshake::parse(line).unwrap_err();
        assert_eq!(err, HandshakeParseError::UnsupportedVersion(3));
        assert!(err.to_string().contains("supports 1..=2"));
    }

    #[test]
    fn malformed_handshake_is_a_parse_error() {
        assert!(matches!(
            WorkerHandshake::parse("not json"),
            Err(HandshakeParseError::Json(_))
        ));
        let line = r#"{"protocol_version": 2, "backend_kind": "python", "status": "ready", "worker_id": 0, "capabilities": {"vision": true}}"#;
        assert!(matches!(
            WorkerHandshake::parse(line),
            Err(HandshakeParseError::Json(_))
        ));
    }
}
