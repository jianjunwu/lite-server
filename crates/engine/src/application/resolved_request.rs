//! T2: the resolved request.
//!
//! Built once by the request resolver after the inbound protocol is known and
//! model/version resolution, authentication, rate limiting, and capability
//! gating have run. It is immutable from then on: later stages read it and
//! never patch its fields.

use crate::application::ir::{ClientProtocol, InferEnvelope};
use crate::config::ModelConfig;
use crate::domain::{CapabilitySet, RequestHints};
use crate::request_context::RequestId;
use ids::{ModelId, RouteId, VersionId};

/// A fully resolved inference request (T2).
#[derive(Debug, Clone)]
pub struct ResolvedRequest {
    /// Transport identity carried forward from T1.
    pub request_id: RequestId,
    /// Client IP carried forward from T1 (worker meta / callbacks).
    pub client_ip: String,
    /// Semantic client protocol selected for this request.
    pub protocol: ClientProtocol,
    pub model: ModelId,
    pub version: VersionId,
    /// Logical route the request maps to (`/predict`, a custom route tail, ...).
    pub route: RouteId,
    /// True for an ensemble version: it has no workers of its own and its
    /// steps are gated when they execute.
    pub ensemble: bool,
    /// Per-version config resolved at load time.
    pub config: ModelConfig,
    /// Capabilities advertised by the version's workers.
    pub capabilities: CapabilitySet,
    /// Unauthenticated scheduling hints attached by the client.
    pub hints: RequestHints,
    /// Codec-decoded request payload.
    pub envelope: InferEnvelope,
}

/// Inputs gathered by the transport adapter before T2 is built.
#[derive(Debug)]
pub struct ResolvedRequestParts {
    pub request_id: RequestId,
    pub client_ip: String,
    pub protocol: ClientProtocol,
    pub model: ModelId,
    pub version: VersionId,
    pub route: RouteId,
    pub ensemble: bool,
    pub config: ModelConfig,
    pub capabilities: CapabilitySet,
    pub hints: RequestHints,
    pub envelope: InferEnvelope,
}

impl ResolvedRequest {
    /// The single construction point for T2.
    pub fn resolve(parts: ResolvedRequestParts) -> Self {
        Self {
            request_id: parts.request_id,
            client_ip: parts.client_ip,
            protocol: parts.protocol,
            model: parts.model,
            version: parts.version,
            route: parts.route,
            ensemble: parts.ensemble,
            config: parts.config,
            capabilities: parts.capabilities,
            hints: parts.hints,
            envelope: parts.envelope,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::ir::{EnvelopeMeta, EnvelopePayload, InferEnvelope, NativeEnvelope};
    use bytes::Bytes;

    fn parts() -> ResolvedRequestParts {
        ResolvedRequestParts {
            request_id: RequestId::try_new("rid").unwrap(),
            client_ip: "10.0.0.1".to_string(),
            protocol: ClientProtocol::Native,
            model: ModelId::try_new("m").unwrap(),
            version: VersionId::try_new("1").unwrap(),
            route: RouteId::try_new("/predict").unwrap(),
            ensemble: false,
            config: ModelConfig::default(),
            capabilities: CapabilitySet::all(),
            hints: RequestHints::default(),
            envelope: InferEnvelope::new(
                EnvelopeMeta {
                    path: "/v2/models/m/infer".to_string(),
                    protocol: ClientProtocol::Native,
                    model: Some("m".to_string()),
                    version: Some("1".to_string()),
                    ..EnvelopeMeta::default()
                },
                EnvelopePayload::Native(NativeEnvelope {
                    payload: Bytes::from_static(b"{}"),
                    content_type: None,
                }),
            ),
        }
    }

    #[test]
    fn resolve_carries_every_layer() {
        let resolved = ResolvedRequest::resolve(parts());
        assert_eq!(resolved.model.as_str(), "m");
        assert_eq!(resolved.version.as_str(), "1");
        assert_eq!(resolved.protocol, ClientProtocol::Native);
        assert!(resolved.capabilities.unary);
        assert_eq!(resolved.envelope.meta.model.as_deref(), Some("m"));
    }
}
