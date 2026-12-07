//! The single capability declaration shared by the worker handshake, the
//! client-protocol registry, `/v2` advertisement, and `/v1/models`.
//!
//! The set is a closed struct rather than open-ended strings: every flag is a
//! boolean the core can validate at load time, and a request for an
//! unadvertised capability is rejected explicitly instead of failing as a
//! runtime 500. New capabilities require a protocol-version bump.

use serde::{Deserialize, Serialize};

/// Client protocols a backend can serve.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProtocolCapabilities {
    pub native: bool,
    pub kserve: bool,
    pub openai: bool,
}

impl ProtocolCapabilities {
    #[must_use]
    pub const fn none() -> Self {
        Self {
            native: false,
            kserve: false,
            openai: false,
        }
    }

    #[must_use]
    pub const fn all() -> Self {
        Self {
            native: true,
            kserve: true,
            openai: true,
        }
    }

    #[must_use]
    pub const fn contains(&self, other: &Self) -> bool {
        (!other.native || self.native)
            && (!other.kserve || self.kserve)
            && (!other.openai || self.openai)
    }

    #[must_use]
    pub const fn union(&self, other: &Self) -> Self {
        Self {
            native: self.native || other.native,
            kserve: self.kserve || other.kserve,
            openai: self.openai || other.openai,
        }
    }

    #[must_use]
    pub const fn intersection(&self, other: &Self) -> Self {
        Self {
            native: self.native && other.native,
            kserve: self.kserve && other.kserve,
            openai: self.openai && other.openai,
        }
    }
}

/// OpenAI sub-capabilities. `chat` implies `usage_reporting`; load-time
/// validation rejects the combination otherwise.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OpenAiCapabilities {
    pub chat: bool,
    pub completions: bool,
    pub embeddings: bool,
    pub stream: bool,
    pub tools: bool,
    pub structured_outputs: bool,
    pub logprobs: bool,
    pub usage_reporting: bool,
}

impl OpenAiCapabilities {
    #[must_use]
    pub const fn none() -> Self {
        Self {
            chat: false,
            completions: false,
            embeddings: false,
            stream: false,
            tools: false,
            structured_outputs: false,
            logprobs: false,
            usage_reporting: false,
        }
    }

    #[must_use]
    pub const fn all() -> Self {
        Self {
            chat: true,
            completions: true,
            embeddings: true,
            stream: true,
            tools: true,
            structured_outputs: true,
            logprobs: true,
            usage_reporting: true,
        }
    }

    #[must_use]
    pub const fn contains(&self, other: &Self) -> bool {
        (!other.chat || self.chat)
            && (!other.completions || self.completions)
            && (!other.embeddings || self.embeddings)
            && (!other.stream || self.stream)
            && (!other.tools || self.tools)
            && (!other.structured_outputs || self.structured_outputs)
            && (!other.logprobs || self.logprobs)
            && (!other.usage_reporting || self.usage_reporting)
    }

    #[must_use]
    pub const fn intersection(&self, other: &Self) -> Self {
        Self {
            chat: self.chat && other.chat,
            completions: self.completions && other.completions,
            embeddings: self.embeddings && other.embeddings,
            stream: self.stream && other.stream,
            tools: self.tools && other.tools,
            structured_outputs: self.structured_outputs && other.structured_outputs,
            logprobs: self.logprobs && other.logprobs,
            usage_reporting: self.usage_reporting && other.usage_reporting,
        }
    }

    #[must_use]
    pub const fn union(&self, other: &Self) -> Self {
        Self {
            chat: self.chat || other.chat,
            completions: self.completions || other.completions,
            embeddings: self.embeddings || other.embeddings,
            stream: self.stream || other.stream,
            tools: self.tools || other.tools,
            structured_outputs: self.structured_outputs || other.structured_outputs,
            logprobs: self.logprobs || other.logprobs,
            usage_reporting: self.usage_reporting || other.usage_reporting,
        }
    }
}

/// Capabilities advertised by one backend process.
///
/// Input/output metadata is advertised separately in the handshake; this type
/// answers "what can the backend do", not "what does the model accept".
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CapabilitySet {
    pub unary: bool,
    pub batch: bool,
    pub stream: bool,
    pub bidi: bool,
    pub decoupled: bool,
    pub continuous_batching: bool,
    pub custom_routes: bool,
    /// Data and lifecycle callbacks (`before/after_*`, `on_error`,
    /// `on_stream_close`).
    pub callbacks: bool,
    pub custom_metrics: bool,
    pub accelerator_metrics: bool,
    /// Weight/config hot-swap via `on_file_changed`. Source reload is
    /// restart-only for the Rust backend and is not implied by this flag.
    pub file_changed: bool,
    pub protocols: ProtocolCapabilities,
    pub openai: OpenAiCapabilities,
}

impl CapabilitySet {
    #[must_use]
    pub const fn none() -> Self {
        Self {
            unary: false,
            batch: false,
            stream: false,
            bidi: false,
            decoupled: false,
            continuous_batching: false,
            custom_routes: false,
            callbacks: false,
            custom_metrics: false,
            accelerator_metrics: false,
            file_changed: false,
            protocols: ProtocolCapabilities::none(),
            openai: OpenAiCapabilities::none(),
        }
    }

    #[must_use]
    pub const fn all() -> Self {
        Self {
            unary: true,
            batch: true,
            stream: true,
            bidi: true,
            decoupled: true,
            continuous_batching: true,
            custom_routes: true,
            callbacks: true,
            custom_metrics: true,
            accelerator_metrics: true,
            file_changed: true,
            protocols: ProtocolCapabilities::all(),
            openai: OpenAiCapabilities::all(),
        }
    }

    /// Set-inclusion: every capability declared by `other` is also declared
    /// by `self`.
    #[must_use]
    pub const fn contains(&self, other: &Self) -> bool {
        (!other.unary || self.unary)
            && (!other.batch || self.batch)
            && (!other.stream || self.stream)
            && (!other.bidi || self.bidi)
            && (!other.decoupled || self.decoupled)
            && (!other.continuous_batching || self.continuous_batching)
            && (!other.custom_routes || self.custom_routes)
            && (!other.callbacks || self.callbacks)
            && (!other.custom_metrics || self.custom_metrics)
            && (!other.accelerator_metrics || self.accelerator_metrics)
            && (!other.file_changed || self.file_changed)
            && self.protocols.contains(&other.protocols)
            && self.openai.contains(&other.openai)
    }

    #[must_use]
    pub const fn union(&self, other: &Self) -> Self {
        Self {
            unary: self.unary || other.unary,
            batch: self.batch || other.batch,
            stream: self.stream || other.stream,
            bidi: self.bidi || other.bidi,
            decoupled: self.decoupled || other.decoupled,
            continuous_batching: self.continuous_batching || other.continuous_batching,
            custom_routes: self.custom_routes || other.custom_routes,
            callbacks: self.callbacks || other.callbacks,
            custom_metrics: self.custom_metrics || other.custom_metrics,
            accelerator_metrics: self.accelerator_metrics || other.accelerator_metrics,
            file_changed: self.file_changed || other.file_changed,
            protocols: self.protocols.union(&other.protocols),
            openai: self.openai.union(&other.openai),
        }
    }

    /// Set-intersection used to fold per-worker declarations into one version
    /// capability: a capability is available only when every worker of the
    /// version advertises it.
    #[must_use]
    pub const fn intersection(&self, other: &Self) -> Self {
        Self {
            unary: self.unary && other.unary,
            batch: self.batch && other.batch,
            stream: self.stream && other.stream,
            bidi: self.bidi && other.bidi,
            decoupled: self.decoupled && other.decoupled,
            continuous_batching: self.continuous_batching && other.continuous_batching,
            custom_routes: self.custom_routes && other.custom_routes,
            callbacks: self.callbacks && other.callbacks,
            custom_metrics: self.custom_metrics && other.custom_metrics,
            accelerator_metrics: self.accelerator_metrics && other.accelerator_metrics,
            file_changed: self.file_changed && other.file_changed,
            protocols: self.protocols.intersection(&other.protocols),
            openai: self.openai.intersection(&other.openai),
        }
    }

    /// Capabilities inferred for a legacy (v1) Python worker, which cannot
    /// declare them. Per-model flags are narrowed by the handshake payload
    /// (declared routes and metric specs); the runtime itself supports the
    /// full Python surface.
    #[must_use]
    pub const fn python_legacy() -> Self {
        Self {
            unary: true,
            batch: true,
            stream: true,
            bidi: true,
            decoupled: true,
            continuous_batching: true,
            custom_routes: false,
            callbacks: true,
            custom_metrics: false,
            accelerator_metrics: true,
            file_changed: true,
            protocols: ProtocolCapabilities::all(),
            openai: OpenAiCapabilities::all(),
        }
    }

    /// The set a runtime advertises for this declaration when it implements
    /// the unary fallbacks: a backend that serves unary requests also serves
    /// batch requests (per-item predict) and streaming requests (predict
    /// once, one final chunk), so the runtime advertises those two flags on
    /// its behalf — Python worker parity, where the full surface is
    /// advertised and the worker falls back internally. Every other flag
    /// stays as declared: an advertised-but-unimplemented capability is a
    /// defect the runtime must surface, never a fallback trigger.
    #[must_use]
    pub const fn with_unary_fallbacks(&self) -> Self {
        let mut set = *self;
        if set.unary {
            set.batch = true;
            set.stream = true;
        }
        set
    }

    pub fn is_empty(&self) -> bool {
        *self == Self::none()
    }

    /// Parse the uppercase flag spelling used by `worker-parity.toml` and
    /// fixtures into a one-flag set.
    pub fn from_flag(flag: &str) -> Option<Self> {
        let mut set = Self::none();
        match flag {
            "UNARY" => set.unary = true,
            "BATCH" => set.batch = true,
            "STREAM" => set.stream = true,
            "BIDI" => set.bidi = true,
            "DECOUPLED" => set.decoupled = true,
            "CONTINUOUS_BATCHING" => set.continuous_batching = true,
            "CUSTOM_ROUTES" => set.custom_routes = true,
            "CALLBACKS" => set.callbacks = true,
            "CUSTOM_METRICS" => set.custom_metrics = true,
            "ACCELERATOR_METRICS" => set.accelerator_metrics = true,
            "FILE_CHANGED" => set.file_changed = true,
            _ => return None,
        }
        Some(set)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn default_serializes_every_flag_as_false() {
        let value = serde_json::to_value(CapabilitySet::default()).unwrap();
        assert_eq!(
            value,
            json!({
                "unary": false,
                "batch": false,
                "stream": false,
                "bidi": false,
                "decoupled": false,
                "continuous_batching": false,
                "custom_routes": false,
                "callbacks": false,
                "custom_metrics": false,
                "accelerator_metrics": false,
                "file_changed": false,
                "protocols": {"native": false, "kserve": false, "openai": false},
                "openai": {
                    "chat": false,
                    "completions": false,
                    "embeddings": false,
                    "stream": false,
                    "tools": false,
                    "structured_outputs": false,
                    "logprobs": false,
                    "usage_reporting": false
                }
            })
        );
    }

    #[test]
    fn all_roundtrips() {
        let caps = CapabilitySet::all();
        let encoded = serde_json::to_string(&caps).unwrap();
        let decoded: CapabilitySet = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, caps);
        assert!(!caps.is_empty());
    }

    #[test]
    fn missing_and_unknown_flags() {
        // Missing flags default to false; unknown flags are a schema error so
        // drift cannot be silently ignored.
        let decoded: CapabilitySet =
            serde_json::from_value(json!({"unary": true})).expect("defaults apply");
        assert!(decoded.unary);
        assert!(!decoded.batch);

        assert!(
            serde_json::from_value::<CapabilitySet>(json!({"unary": true, "tool": true})).is_err()
        );
        assert!(serde_json::from_value::<CapabilitySet>(json!({
            "protocols": {"native": true, "grpc": true}
        }))
        .is_err());
        assert!(serde_json::from_value::<CapabilitySet>(json!({
            "openai": {"chat": true, "vision": true}
        }))
        .is_err());
    }

    #[test]
    fn containment_is_set_inclusion() {
        let unary = CapabilitySet::from_flag("UNARY").unwrap();
        let unary_stream = unary.union(&CapabilitySet::from_flag("STREAM").unwrap());
        assert!(unary_stream.contains(&unary));
        assert!(!unary.contains(&unary_stream));
        assert!(unary_stream.contains(&CapabilitySet::none()));

        let openai_chat = CapabilitySet {
            openai: OpenAiCapabilities {
                chat: true,
                usage_reporting: true,
                ..OpenAiCapabilities::none()
            },
            ..CapabilitySet::none()
        };
        assert!(!unary_stream.contains(&openai_chat));
    }

    #[test]
    fn intersection_keeps_only_shared_capabilities() {
        let unary = CapabilitySet::from_flag("UNARY").unwrap();
        let batch = CapabilitySet::from_flag("BATCH").unwrap();
        let both = unary.union(&batch);

        assert_eq!(unary.intersection(&batch), CapabilitySet::none());
        assert_eq!(both.intersection(&unary), unary);
        assert!(CapabilitySet::python_legacy().contains(&both));
    }

    #[test]
    fn parity_flag_spelling() {
        assert_eq!(
            CapabilitySet::from_flag("CONTINUOUS_BATCHING"),
            Some(CapabilitySet {
                continuous_batching: true,
                ..CapabilitySet::none()
            })
        );
        assert_eq!(CapabilitySet::from_flag("NOT_A_FLAG"), None);
    }

    #[test]
    fn unary_fallbacks_upgrade_only_batch_and_stream() {
        let unary = CapabilitySet::from_flag("UNARY").unwrap();
        let advertised = unary.with_unary_fallbacks();
        assert!(advertised.unary);
        assert!(advertised.batch, "per-item predict serves batch requests");
        assert!(advertised.stream, "predict-once serves streaming requests");
        assert!(!advertised.bidi);
        assert!(!advertised.decoupled);
        assert!(!advertised.continuous_batching);
        assert!(!advertised.custom_routes);

        // Without unary there is nothing to fall back to.
        assert_eq!(
            CapabilitySet::none().with_unary_fallbacks(),
            CapabilitySet::none()
        );

        // Declared flags are never narrowed.
        let declared = CapabilitySet {
            unary: true,
            batch: true,
            bidi: true,
            ..CapabilitySet::none()
        };
        assert_eq!(
            declared.with_unary_fallbacks(),
            CapabilitySet {
                stream: true,
                ..declared
            }
        );
    }
}
