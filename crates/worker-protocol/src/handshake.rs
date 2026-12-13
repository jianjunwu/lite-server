//! Versioned worker handshake.
//!
//! The worker emits one JSON line on stdout before entering its receive loop.
//! v2 carries a protocol version, the backend identity, a closed capability
//! set, and model metadata. v3 keeps the v2 schema and adds the unary cancel
//! control frame on the wire. The core also accepts the legacy v1 line (status
//! and worker id only) for one release.

use crate::backend::BackendKind;
use crate::capability::CapabilitySet;
use serde::{Deserialize, Serialize};

/// Worker-protocol versions understood by the core.
///
/// 0.9.0 accepts v1 (the legacy bare ready line) for one release as a
/// compatibility window; 0.10.0 requires v2. v3 adds the unary cancel frame
/// and still uses the v2 handshake schema.
pub const WORKER_PROTOCOL_VERSION_V1: u32 = 1;
pub const WORKER_PROTOCOL_VERSION_V2: u32 = 2;
pub const WORKER_PROTOCOL_VERSION_V3: u32 = 3;

pub const MIN_SUPPORTED_WORKER_PROTOCOL_VERSION: u32 = WORKER_PROTOCOL_VERSION_V1;
pub const MAX_SUPPORTED_WORKER_PROTOCOL_VERSION: u32 = WORKER_PROTOCOL_VERSION_V3;

/// Whether the core may speak `version` to a worker.
#[must_use]
pub const fn supports_worker_protocol_version(version: u32) -> bool {
    version >= MIN_SUPPORTED_WORKER_PROTOCOL_VERSION
        && version <= MAX_SUPPORTED_WORKER_PROTOCOL_VERSION
}

/// Whether a worker advertising `version` handles the unary cancel frame.
#[must_use]
pub const fn supports_unary_cancel(version: u32) -> bool {
    version >= WORKER_PROTOCOL_VERSION_V3
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricSpec {
    pub name: String,
    pub metric_type: String,
}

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

/// Custom `@route` declaration emitted at handshake.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteDecl {
    pub route: String,
    pub methods: Vec<String>,
}

/// Versioned ready handshake emitted on stdout before the worker enters its
/// receive loop.
///
/// The closed v2 schema is intentionally strict (`deny_unknown_fields`): schema
/// drift requires a new protocol version rather than being silently ignored.
/// The core validates `protocol_version` before using any other field. v3
/// reuses this exact schema; only the wire contract gains the cancel frame.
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
    /// True when this handshake declares the current v2 schema (v2 or v3).
    #[must_use]
    pub fn is_current(&self) -> bool {
        self.protocol_version >= WORKER_PROTOCOL_VERSION_V2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn supported_protocol_version_range() {
        assert!(supports_worker_protocol_version(WORKER_PROTOCOL_VERSION_V1));
        assert!(supports_worker_protocol_version(WORKER_PROTOCOL_VERSION_V2));
        assert!(supports_worker_protocol_version(WORKER_PROTOCOL_VERSION_V3));
        assert!(!supports_worker_protocol_version(0));
        assert!(!supports_worker_protocol_version(4));
    }

    #[test]
    fn unary_cancel_requires_v3_or_later() {
        assert!(!supports_unary_cancel(WORKER_PROTOCOL_VERSION_V1));
        assert!(!supports_unary_cancel(WORKER_PROTOCOL_VERSION_V2));
        assert!(supports_unary_cancel(WORKER_PROTOCOL_VERSION_V3));
        assert!(supports_unary_cancel(4));
    }

    #[test]
    fn is_current_accepts_v2_and_v3() {
        let mut handshake = sample_handshake();
        assert!(handshake.is_current());
        handshake.protocol_version = WORKER_PROTOCOL_VERSION_V3;
        assert!(handshake.is_current());
        handshake.protocol_version = WORKER_PROTOCOL_VERSION_V1;
        assert!(!handshake.is_current());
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
