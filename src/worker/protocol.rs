use crate::domain::{BackendKind, CapabilitySet};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Worker-protocol versions understood by the core.
///
/// 0.9.0 accepts v1 (the legacy bare ready line) for one release as a
/// compatibility window; 0.10.0 requires v2. See the
/// [worker backend contract](../../.agents/notes/proposed/architecture/2026-11-10-pluggable-worker-backend-contract.md).
pub const WORKER_PROTOCOL_VERSION_V1: u32 = 1;
pub const WORKER_PROTOCOL_VERSION_V2: u32 = 2;

pub const MIN_SUPPORTED_WORKER_PROTOCOL_VERSION: u32 = WORKER_PROTOCOL_VERSION_V1;
pub const MAX_SUPPORTED_WORKER_PROTOCOL_VERSION: u32 = WORKER_PROTOCOL_VERSION_V2;

/// Whether the core may speak `version` to a worker.
pub const fn supports_worker_protocol_version(version: u32) -> bool {
    version >= MIN_SUPPORTED_WORKER_PROTOCOL_VERSION
        && version <= MAX_SUPPORTED_WORKER_PROTOCOL_VERSION
}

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
pub struct MetricSpec {
    pub name: String,
    pub metric_type: String,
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

// ===== Handshake v2 =====

/// One declared model input/output tensor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TensorMetadata {
    pub name: String,
    pub datatype: String,
    pub shape: Vec<i64>,
}

/// Input/output metadata advertised at handshake and reused by the `/v2` and
/// `/v1/models` projections.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerMetadata {
    pub inputs: Vec<TensorMetadata>,
    pub outputs: Vec<TensorMetadata>,
}

/// Versioned ready handshake emitted on stdout before the worker enters its
/// receive loop.
///
/// The closed v2 schema is intentionally strict (`deny_unknown_fields`): schema
/// drift requires a new protocol version rather than being silently ignored.
/// The core validates `protocol_version` before using any other field.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerHandshakeV2 {
    pub protocol_version: u32,
    pub backend_kind: BackendKind,
    pub status: String,
    pub worker_id: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default)]
    pub capabilities: CapabilitySet,
    #[serde(default)]
    pub metadata: WorkerMetadata,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_specs: Option<Vec<MetricSpec>>,
    #[serde(default)]
    pub custom_routes: Vec<RouteDecl>,
}

impl WorkerHandshakeV2 {
    /// True when this handshake declares the only version this schema models.
    pub fn is_current(&self) -> bool {
        self.protocol_version == WORKER_PROTOCOL_VERSION_V2
    }
}

// ===== Route declarations =====
// Route declaration shared between the Rust HTTP layer and the Python
// model-worker route integration (phase 2).

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteDecl {
    pub route: String,
    pub methods: Vec<String>,
}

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

    // ===== Handshake v2 (W3) =====

    #[test]
    fn supported_protocol_version_range() {
        assert!(supports_worker_protocol_version(WORKER_PROTOCOL_VERSION_V1));
        assert!(supports_worker_protocol_version(WORKER_PROTOCOL_VERSION_V2));
        assert!(!supports_worker_protocol_version(0));
        assert!(!supports_worker_protocol_version(3));
    }

    fn sample_handshake() -> WorkerHandshakeV2 {
        WorkerHandshakeV2 {
            protocol_version: WORKER_PROTOCOL_VERSION_V2,
            backend_kind: BackendKind::Rust,
            status: "ready".to_string(),
            worker_id: 3,
            message: None,
            capabilities: CapabilitySet {
                unary: true,
                stream: true,
                ..CapabilitySet::none()
            },
            metadata: WorkerMetadata {
                inputs: vec![TensorMetadata {
                    name: "input".to_string(),
                    datatype: "FP32".to_string(),
                    shape: vec![-1, 4],
                }],
                outputs: Vec::new(),
            },
            metric_specs: Some(vec![MetricSpec {
                name: "requests".to_string(),
                metric_type: "counter".to_string(),
            }]),
            custom_routes: vec![RouteDecl {
                route: "/status".to_string(),
                methods: vec!["GET".to_string()],
            }],
        }
    }

    #[test]
    fn handshake_v2_roundtrip() {
        let handshake = sample_handshake();
        let encoded = serde_json::to_string(&handshake).unwrap();
        let decoded: WorkerHandshakeV2 = serde_json::from_str(&encoded).unwrap();

        assert!(decoded.is_current());
        assert_eq!(decoded.backend_kind, BackendKind::Rust);
        assert_eq!(decoded.capabilities, handshake.capabilities);
        assert_eq!(decoded.metadata, handshake.metadata);
        assert_eq!(decoded.custom_routes.len(), 1);
        assert_eq!(decoded.metric_specs.unwrap()[0].name, "requests");
    }

    #[test]
    fn handshake_v2_defaults_optional_sections() {
        let json = r#"{
            "protocol_version": 2,
            "backend_kind": "python",
            "status": "ready",
            "worker_id": 0
        }"#;
        let decoded: WorkerHandshakeV2 = serde_json::from_str(json).unwrap();
        assert!(decoded.capabilities.is_empty());
        assert!(decoded.metadata.inputs.is_empty());
        assert!(decoded.metric_specs.is_none());
        assert!(decoded.custom_routes.is_empty());
        assert!(decoded.message.is_none());
    }

    #[test]
    fn handshake_v2_rejects_unknown_fields() {
        // A closed versioned schema turns drift into a load error naming the
        // worker, instead of silently ignoring a capability the core cannot
        // enforce.
        let json = r#"{
            "protocol_version": 2,
            "backend_kind": "python",
            "status": "ready",
            "worker_id": 0,
            "capabilities": {"unary": true, "vision": true}
        }"#;
        assert!(serde_json::from_str::<WorkerHandshakeV2>(json).is_err());

        let json = r#"{
            "protocol_version": 2,
            "backend_kind": "python",
            "status": "ready",
            "worker_id": 0,
            "surprise": true
        }"#;
        assert!(serde_json::from_str::<WorkerHandshakeV2>(json).is_err());
    }

    #[test]
    fn handshake_v2_protocol_version_is_not_inferred() {
        let mut handshake = sample_handshake();
        handshake.protocol_version = WORKER_PROTOCOL_VERSION_V1;
        assert!(!handshake.is_current());
    }
}
