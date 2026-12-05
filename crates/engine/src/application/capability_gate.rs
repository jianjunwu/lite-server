//! Backend capability gates.
//!
//! The worker handshake is the single declaration of what a backend can do.
//! Requests are checked against it before dispatch so an unsupported feature
//! returns an explicit `501` / gRPC `Unimplemented` instead of hanging or
//! failing as an opaque runtime error.

use crate::config::ModelConfig;
use crate::domain::CapabilitySet;
use crate::error::AppError;

/// A feature a request can require from the resolved backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestCapability {
    Unary,
    Batch,
    Stream,
    Bidi,
    Decoupled,
    CustomRoutes,
    NativeProtocol,
    KserveProtocol,
    OpenAiProtocol,
    OpenAiChat,
    OpenAiStream,
    OpenAiTools,
    OpenAiStructuredOutputs,
    OpenAiLogprobs,
    OpenAiCompletions,
    OpenAiEmbeddings,
}

impl RequestCapability {
    /// One-flag capability set this requirement maps to.
    pub const fn requirement(self) -> CapabilitySet {
        let mut set = CapabilitySet::none();
        match self {
            Self::Unary => set.unary = true,
            Self::Batch => set.batch = true,
            Self::Stream => set.stream = true,
            Self::Bidi => set.bidi = true,
            Self::Decoupled => set.decoupled = true,
            Self::CustomRoutes => set.custom_routes = true,
            Self::NativeProtocol => set.protocols.native = true,
            Self::KserveProtocol => set.protocols.kserve = true,
            Self::OpenAiProtocol => set.protocols.openai = true,
            Self::OpenAiChat => set.openai.chat = true,
            Self::OpenAiStream => set.openai.stream = true,
            Self::OpenAiTools => set.openai.tools = true,
            Self::OpenAiStructuredOutputs => set.openai.structured_outputs = true,
            Self::OpenAiLogprobs => set.openai.logprobs = true,
            Self::OpenAiCompletions => set.openai.completions = true,
            Self::OpenAiEmbeddings => set.openai.embeddings = true,
        }
        set
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Unary => "unary inference",
            Self::Batch => "batch inference",
            Self::Stream => "streaming",
            Self::Bidi => "bidirectional streaming",
            Self::Decoupled => "decoupled streaming",
            Self::CustomRoutes => "custom routes",
            Self::NativeProtocol => "the native protocol",
            Self::KserveProtocol => "the KServe protocol",
            Self::OpenAiProtocol => "the OpenAI protocol",
            Self::OpenAiChat => "OpenAI chat completions",
            Self::OpenAiStream => "OpenAI streaming chat",
            Self::OpenAiTools => "OpenAI tool calling",
            Self::OpenAiStructuredOutputs => "OpenAI structured outputs",
            Self::OpenAiLogprobs => "OpenAI logprobs",
            Self::OpenAiCompletions => "OpenAI text completions",
            Self::OpenAiEmbeddings => "OpenAI embeddings",
        }
    }
}

/// Reject a request the resolved version's backend cannot serve.
///
/// `advertised` is the version-level capability set folded from the worker
/// handshakes, so the gate and the handshake cannot disagree.
///
/// # Errors
///
/// Returns [`AppError::NotImplemented`] when the backend does not advertise
/// the capability the request requires.
pub fn ensure_capability(
    model_name: &str,
    version: &str,
    advertised: &CapabilitySet,
    required: RequestCapability,
) -> Result<(), AppError> {
    if advertised.contains(&required.requirement()) {
        return Ok(());
    }
    Err(AppError::NotImplemented(format!(
        "backend for model {} version {} does not support {}",
        model_name,
        version,
        required.label()
    )))
}

/// Capabilities one typed chat request actually exercises.
///
/// The surface itself (`openai.chat`) plus every requested sub-feature; a
/// backend that declares chat without tools must reject a tools request with
/// an explicit `501` rather than ignoring the tools.
#[must_use]
pub fn chat_request_requirements(
    request: &crate::application::ir::ChatRequest,
) -> Vec<RequestCapability> {
    let mut required = vec![RequestCapability::OpenAiChat];
    if request.stream {
        required.push(RequestCapability::OpenAiStream);
    }
    let has_tools = request
        .extra
        .get("tools")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|tools| !tools.is_empty());
    let tool_choice = request
        .extra
        .get("tool_choice")
        .filter(|choice| choice.as_str() != Some("none"));
    if has_tools || tool_choice.is_some_and(|choice| !choice.is_null()) {
        required.push(RequestCapability::OpenAiTools);
    }
    let structured = request
        .extra
        .get("response_format")
        .and_then(|format| format.get("type"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|kind| kind == "json_object" || kind == "json_schema");
    if structured {
        required.push(RequestCapability::OpenAiStructuredOutputs);
    }
    if request
        .extra
        .get("logprobs")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
    {
        required.push(RequestCapability::OpenAiLogprobs);
    }
    required
}

/// Load-time matrix: reject model configurations the advertised backend
/// cannot honor, so an operator sees the mismatch at load instead of on the
/// first request.
///
/// # Errors
///
/// Returns [`AppError::Config`] when the config enables a feature
/// (streaming, and the other gated capabilities) the backend does not
/// advertise.
pub fn validate_load_capabilities(
    model_name: &str,
    version: &str,
    config: &ModelConfig,
    advertised: &CapabilitySet,
) -> Result<(), AppError> {
    if config.stream && !advertised.stream {
        return Err(AppError::Config(format!(
            "model {} version {} sets `stream: true`, but backend {:?} does not advertise streaming",
            model_name, version, config.backend
        )));
    }
    if config.continuous_batching && !advertised.continuous_batching {
        return Err(AppError::Config(format!(
            "model {} version {} enables continuous batching, but backend {:?} does not advertise it",
            model_name, version, config.backend
        )));
    }
    if advertised.openai.chat && !advertised.openai.usage_reporting {
        return Err(AppError::Config(format!(
            "backend for model {} version {} advertises OpenAI chat without usage reporting",
            model_name, version
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requirement_maps_to_one_flag() {
        assert!(RequestCapability::Unary.requirement().unary);
        assert!(
            RequestCapability::KserveProtocol
                .requirement()
                .protocols
                .kserve
        );
        assert_eq!(
            RequestCapability::Batch.requirement(),
            CapabilitySet::from_flag("BATCH").unwrap()
        );
    }

    #[test]
    fn gate_rejects_unadvertised_capability() {
        let unary = CapabilitySet::from_flag("UNARY").unwrap();
        assert!(ensure_capability("m", "1", &unary, RequestCapability::Unary).is_ok());

        let err = ensure_capability("m", "1", &unary, RequestCapability::Stream).unwrap_err();
        assert_eq!(err.http_status(), http::StatusCode::NOT_IMPLEMENTED);
        assert!(err.error_code() == "not_implemented");
        assert!(err.client_message().contains("streaming"), "{err}");
    }

    #[test]
    fn load_matrix_rejects_config_the_backend_cannot_honor() {
        let caps = CapabilitySet::all();

        let cfg = ModelConfig::default();
        assert!(validate_load_capabilities("m", "1", &cfg, &caps).is_ok());

        let cfg = ModelConfig {
            stream: true,
            ..Default::default()
        };
        let unary = CapabilitySet::from_flag("UNARY").unwrap();
        assert!(validate_load_capabilities("m", "1", &cfg, &unary).is_err());

        let cfg = ModelConfig {
            continuous_batching: true,
            ..Default::default()
        };
        assert!(validate_load_capabilities("m", "1", &cfg, &unary).is_err());
    }

    #[test]
    fn openai_chat_requirement_maps_to_the_chat_flag() {
        let requirement = RequestCapability::OpenAiChat.requirement();
        assert!(requirement.openai.chat);
        assert!(!requirement.openai.stream);
        assert_eq!(
            requirement,
            CapabilitySet {
                openai: crate::domain::OpenAiCapabilities {
                    chat: true,
                    ..crate::domain::OpenAiCapabilities::none()
                },
                ..CapabilitySet::none()
            }
        );
    }

    #[test]
    fn openai_stream_requirement_maps_to_the_stream_flag() {
        let requirement = RequestCapability::OpenAiStream.requirement();
        assert!(requirement.openai.stream);
        assert!(!requirement.openai.chat);
    }

    #[test]
    fn chat_requirements_track_the_requested_sub_features() {
        let mut request = crate::application::ir::ChatRequest {
            stream: true,
            ..Default::default()
        };
        assert_eq!(
            chat_request_requirements(&request),
            vec![
                RequestCapability::OpenAiChat,
                RequestCapability::OpenAiStream
            ]
        );

        request.extra.insert(
            "tools".to_string(),
            serde_json::json!([{"type": "function"}]),
        );
        request.extra.insert(
            "response_format".to_string(),
            serde_json::json!({"type": "json_schema"}),
        );
        request
            .extra
            .insert("logprobs".to_string(), serde_json::json!(true));
        let requirements = chat_request_requirements(&request);
        for required in [
            RequestCapability::OpenAiTools,
            RequestCapability::OpenAiStructuredOutputs,
            RequestCapability::OpenAiLogprobs,
        ] {
            assert!(requirements.contains(&required), "{required:?} missing");
        }
    }

    #[test]
    fn openai_chat_requires_usage_reporting() {
        let caps = CapabilitySet {
            openai: crate::domain::OpenAiCapabilities {
                chat: true,
                usage_reporting: false,
                ..crate::domain::OpenAiCapabilities::none()
            },
            ..CapabilitySet::none()
        };
        let err = validate_load_capabilities("m", "1", &ModelConfig::default(), &caps).unwrap_err();
        assert!(err.to_string().contains("usage reporting"), "{err}");
    }
}
