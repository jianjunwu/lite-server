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

/// Builder for [`ResolvedRequestParts`].
///
/// The mandatory identity and payload fields are constructor arguments (the
/// typed IDs already carry their validation, so `build` is infallible); the
/// scheduling fields `ensemble`, `capabilities`, and `hints` default and are
/// set through the methods below.
#[derive(Debug)]
#[must_use]
pub struct ResolvedRequestPartsBuilder {
    parts: ResolvedRequestParts,
}

impl ResolvedRequestParts {
    /// Start a builder from the mandatory identity and payload fields.
    // The constructor mirrors the mandatory field set of the parts struct;
    // grouping them into a parameter object would just rename the struct.
    #[allow(clippy::too_many_arguments)]
    pub fn builder(
        request_id: RequestId,
        client_ip: String,
        protocol: ClientProtocol,
        model: ModelId,
        version: VersionId,
        route: RouteId,
        config: ModelConfig,
        envelope: InferEnvelope,
    ) -> ResolvedRequestPartsBuilder {
        ResolvedRequestPartsBuilder {
            parts: ResolvedRequestParts {
                request_id,
                client_ip,
                protocol,
                model,
                version,
                route,
                ensemble: false,
                config,
                capabilities: CapabilitySet::default(),
                hints: RequestHints::default(),
                envelope,
            },
        }
    }
}

impl ResolvedRequestPartsBuilder {
    /// Mark the resolved version as an ensemble (no workers of its own).
    #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
    pub fn ensemble(mut self, ensemble: bool) -> Self {
        self.parts.ensemble = ensemble;
        self
    }

    /// Set the capabilities advertised by the version's workers.
    #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
    pub fn capabilities(mut self, capabilities: CapabilitySet) -> Self {
        self.parts.capabilities = capabilities;
        self
    }

    /// Attach the unauthenticated scheduling hints sent by the client.
    #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
    pub fn hints(mut self, hints: RequestHints) -> Self {
        self.parts.hints = hints;
        self
    }

    /// Produce the parts. Infallible: every field is either a validated type
    /// or carries a default.
    pub fn build(self) -> ResolvedRequestParts {
        self.parts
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

    #[test]
    fn builder_defaults_match_the_literal_defaults() {
        let envelope = InferEnvelope::new(
            EnvelopeMeta::default(),
            EnvelopePayload::Native(NativeEnvelope {
                payload: Bytes::from_static(b"{}"),
                content_type: None,
            }),
        );
        let built = ResolvedRequestParts::builder(
            RequestId::try_new("rid").unwrap(),
            "10.0.0.1".to_string(),
            ClientProtocol::Native,
            ModelId::try_new("m").unwrap(),
            VersionId::try_new("1").unwrap(),
            RouteId::try_new("/predict").unwrap(),
            ModelConfig::default(),
            envelope,
        )
        .build();

        assert!(!built.ensemble);
        assert_eq!(built.capabilities, CapabilitySet::default());
        assert_eq!(built.hints, RequestHints::default());
        assert_eq!(built.client_ip, "10.0.0.1");
        assert_eq!(built.model.as_str(), "m");
    }

    #[test]
    fn builder_setters_override_the_defaults() {
        let envelope = InferEnvelope::new(
            EnvelopeMeta::default(),
            EnvelopePayload::Native(NativeEnvelope {
                payload: Bytes::from_static(b"{}"),
                content_type: None,
            }),
        );
        let hints = RequestHints {
            priority: Some(7),
            ..RequestHints::default()
        };
        let built = ResolvedRequestParts::builder(
            RequestId::try_new("rid").unwrap(),
            "10.0.0.1".to_string(),
            ClientProtocol::Native,
            ModelId::try_new("m").unwrap(),
            VersionId::try_new("1").unwrap(),
            RouteId::try_new("/predict").unwrap(),
            ModelConfig::default(),
            envelope,
        )
        .ensemble(true)
        .capabilities(CapabilitySet::all())
        .hints(hints)
        .build();

        assert!(built.ensemble);
        assert!(built.capabilities.unary);
        assert_eq!(built.hints.priority, Some(7));
    }
}
