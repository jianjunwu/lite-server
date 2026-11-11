//! OpenAI-compatible `/v1` client-protocol codec.
//!
//! The server owns the OpenAI wire semantics: request validation, response
//! shape, usage formatting, finish-reason mapping, error envelopes, and SSE
//! framing. A backend receives the typed [`ChatRequest`], [`CompletionRequest`],
//! or [`EmbeddingRequest`] and returns the matching response; it never builds
//! the wire response itself.
//!
//! The codec is pure: transport handlers decide when the first-class path
//! applies (the `openai.chat` capability) and render the neutral values this
//! codec returns.

// `CanonicalError` is the single protocol-neutral error value. Boxing it only
// to satisfy the lint would add noise to every validation helper on a path
// that is cold by definition.
#![allow(clippy::result_large_err)]

use crate::application::ir::{
    ChatRequest, ChatResponse, ClientProtocol, CompletionRequest, CompletionResponse,
    EmbeddingRequest, EnvelopeMeta, EnvelopePayload, InferEnvelope, InferOutput, OutputPayload,
    ProtocolBody, ProtocolCodec, ProtocolErrorResponse, ProtocolFrame, ProtocolHeaders,
    ProtocolResponse, ProtocolStart, RouteSpec, StreamCodec,
};
use crate::domain::CapabilitySet;
use crate::protocol::CanonicalError;
use bytes::Bytes;
use serde_json::{Map, Value};

/// The single OpenAI codec instance; it is stateless.
pub(crate) static OPENAI_CODEC: OpenAiCodec = OpenAiCodec;

/// OpenAI-compatible codec for the `/v1` surface.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct OpenAiCodec;

impl ProtocolCodec for OpenAiCodec {
    fn protocol(&self) -> ClientProtocol {
        ClientProtocol::OpenAi
    }

    fn detect(
        &self,
        path: &str,
        _headers: &ProtocolHeaders,
        _body: &[u8],
    ) -> Option<ClientProtocol> {
        path.starts_with("/v1/").then_some(ClientProtocol::OpenAi)
    }

    fn routes(&self) -> Vec<RouteSpec> {
        // The `/v1` routes are mounted by the transport handler until the
        // app-owned route mount can express per-endpoint request validation.
        Vec::new()
    }

    fn decode(&self, body: Bytes, meta: EnvelopeMeta) -> Result<InferEnvelope, CanonicalError> {
        let payload = if meta.path.ends_with("chat/completions") {
            EnvelopePayload::OpenAiChat(parse_chat_request(&body)?)
        } else if meta.path.ends_with("/completions") {
            EnvelopePayload::OpenAiCompletion(parse_completion_request(&body)?)
        } else if meta.path.ends_with("/embeddings") {
            EnvelopePayload::OpenAiEmbedding(parse_embedding_request(&body)?)
        } else {
            return Err(invalid_param(
                None,
                format!("unsupported OpenAI endpoint {}", meta.path),
            ));
        };
        Ok(InferEnvelope::new(meta, payload))
    }

    fn encode(&self, output: InferOutput) -> ProtocolResponse {
        let value = match output.payload {
            OutputPayload::OpenAiChat(mut response) => {
                normalize_chat_response(&mut response);
                serde_json::to_value(&response).unwrap_or(Value::Null)
            }
            OutputPayload::OpenAiCompletion(mut response) => {
                normalize_completion_response(&mut response);
                serde_json::to_value(&response).unwrap_or(Value::Null)
            }
            OutputPayload::OpenAiEmbedding(response) => {
                serde_json::to_value(&response).unwrap_or(Value::Null)
            }
            // A protocol mismatch is a programming error; render an empty
            // response rather than panicking on the request path.
            OutputPayload::Native(_) | OutputPayload::Kserve(_) => {
                return ProtocolResponse {
                    status: output.status,
                    headers: output.headers,
                    media_type: output.media_type,
                    body: ProtocolBody::Empty,
                }
            }
        };
        ProtocolResponse {
            status: output.status,
            headers: output.headers,
            media_type: Some("application/json".to_string()),
            body: ProtocolBody::Json(value),
        }
    }

    fn encode_error(&self, error: CanonicalError) -> ProtocolErrorResponse {
        let headers = error
            .headers
            .as_ref()
            .map(|headers| {
                ProtocolHeaders::new(
                    headers
                        .iter()
                        .map(|(name, value)| (name.clone(), value.clone())),
                )
            })
            .unwrap_or_default();
        ProtocolErrorResponse {
            status: error.status.as_u16(),
            headers,
            body: ProtocolBody::Json(crate::protocol::openai::render_value(&error)),
        }
    }

    fn stream_frames(&self) -> &dyn StreamCodec {
        &OPENAI_STREAM_CODEC
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            unary: true,
            stream: true,
            protocols: crate::domain::ProtocolCapabilities {
                native: false,
                kserve: false,
                openai: true,
            },
            ..CapabilitySet::none()
        }
    }
}

/// Parse and validate one `/v1/chat/completions` body.
///
/// Validation is structural (the backend owns chat-template and schema
/// semantics). Every rejection is an OpenAI `invalid_request_error` with the
/// offending `param` so SDK clients surface a usable message.
pub(crate) fn parse_chat_request(body: &[u8]) -> Result<ChatRequest, CanonicalError> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|error| invalid_param(None, format!("request body is not valid JSON: {error}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_param(None, "request body must be a JSON object".to_string()))?;
    validate_request(object)?;
    // `max_completion_tokens` is the current spelling; the typed IR keeps the
    // older field name. Prefer the newer one when both are present.
    let max_completion_tokens = object
        .get("max_completion_tokens")
        .and_then(Value::as_u64)
        .and_then(|tokens| u32::try_from(tokens).ok());
    let mut request: ChatRequest = serde_json::from_value(value)
        .map_err(|error| invalid_param(None, format!("invalid chat request: {error}")))?;
    if max_completion_tokens.is_some() {
        request.max_tokens = max_completion_tokens;
    }
    Ok(request)
}

/// Parse and validate one `/v1/completions` body.
pub(crate) fn parse_completion_request(body: &[u8]) -> Result<CompletionRequest, CanonicalError> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|error| invalid_param(None, format!("request body is not valid JSON: {error}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_param(None, "request body must be a JSON object".to_string()))?;
    validate_model(object)?;
    let prompt = object
        .get("prompt")
        .ok_or_else(|| invalid_param(Some("prompt"), "prompt is required".into()))?;
    match prompt {
        Value::String(_) | Value::Array(_) => {}
        _ => {
            return Err(invalid_param(
                Some("prompt"),
                "prompt must be a string or an array".into(),
            ))
        }
    }
    if let Some(stream) = object.get("stream") {
        if !stream.is_boolean() {
            return Err(invalid_param(
                Some("stream"),
                "stream must be a boolean".into(),
            ));
        }
    }
    if let Some(n) = object.get("n") {
        if n.as_u64() != Some(1) {
            return Err(invalid_param(
                Some("n"),
                "n > 1 is not supported; request one completion per call".into(),
            ));
        }
    }
    if let Some(tokens) = object.get("max_tokens") {
        if tokens
            .as_u64()
            .and_then(|tokens| u32::try_from(tokens).ok())
            .is_none()
        {
            return Err(invalid_param(
                Some("max_tokens"),
                "max_tokens must be a non-negative integer".into(),
            ));
        }
    }
    for field in ["temperature", "top_p"] {
        if let Some(value) = object.get(field) {
            if !value.is_number() {
                return Err(invalid_param(
                    Some(field),
                    format!("{field} must be a number"),
                ));
            }
        }
    }
    if let Some(stop) = object.get("stop") {
        validate_string_or_string_array("stop", stop, Some(4))?;
    }
    serde_json::from_value(value)
        .map_err(|error| invalid_param(None, format!("invalid completion request: {error}")))
}

/// Parse and validate one `/v1/embeddings` body.
pub(crate) fn parse_embedding_request(body: &[u8]) -> Result<EmbeddingRequest, CanonicalError> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|error| invalid_param(None, format!("request body is not valid JSON: {error}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid_param(None, "request body must be a JSON object".to_string()))?;
    validate_model(object)?;
    match object.get("input") {
        Some(Value::String(_)) => {}
        Some(Value::Array(items)) if !items.is_empty() => {}
        Some(Value::Array(_)) => {
            return Err(invalid_param(
                Some("input"),
                "input must not be empty".into(),
            ))
        }
        Some(_) => {
            return Err(invalid_param(
                Some("input"),
                "input must be a string or an array".into(),
            ))
        }
        None => return Err(invalid_param(Some("input"), "input is required".into())),
    }
    if let Some(format) = object.get("encoding_format") {
        if !matches!(format.as_str(), Some("float" | "base64")) {
            return Err(invalid_param(
                Some("encoding_format"),
                "encoding_format must be \"float\" or \"base64\"".into(),
            ));
        }
    }
    if let Some(dimensions) = object.get("dimensions") {
        if dimensions
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .filter(|value| *value > 0)
            .is_none()
        {
            return Err(invalid_param(
                Some("dimensions"),
                "dimensions must be a positive integer".into(),
            ));
        }
    }
    serde_json::from_value(value)
        .map_err(|error| invalid_param(None, format!("invalid embedding request: {error}")))
}

fn validate_model(object: &Map<String, Value>) -> Result<(), CanonicalError> {
    match object.get("model") {
        Some(Value::String(model)) if !model.trim().is_empty() => Ok(()),
        Some(_) => Err(invalid_param(
            Some("model"),
            "model must be a string".into(),
        )),
        None => Err(invalid_param(Some("model"), "model is required".into())),
    }
}

fn validate_request(object: &Map<String, Value>) -> Result<(), CanonicalError> {
    match object.get("model") {
        Some(Value::String(model)) if !model.trim().is_empty() => {}
        Some(_) => {
            return Err(invalid_param(
                Some("model"),
                "model must be a string".into(),
            ))
        }
        None => return Err(invalid_param(Some("model"), "model is required".into())),
    }

    let messages = match object.get("messages") {
        Some(Value::Array(messages)) if !messages.is_empty() => messages,
        Some(Value::Array(_)) => {
            return Err(invalid_param(
                Some("messages"),
                "messages must contain at least one message".into(),
            ))
        }
        Some(_) => {
            return Err(invalid_param(
                Some("messages"),
                "messages must be an array".into(),
            ))
        }
        None => {
            return Err(invalid_param(
                Some("messages"),
                "messages is required".into(),
            ))
        }
    };
    for (index, message) in messages.iter().enumerate() {
        validate_message(index, message)?;
    }

    if let Some(stream) = object.get("stream") {
        if !stream.is_boolean() {
            return Err(invalid_param(
                Some("stream"),
                "stream must be a boolean".into(),
            ));
        }
    }

    if let Some(n) = object.get("n") {
        match n.as_u64() {
            Some(1) => {}
            Some(_) => {
                return Err(invalid_param(
                    Some("n"),
                    "n > 1 is not supported; request one choice per call".into(),
                ))
            }
            None => return Err(invalid_param(Some("n"), "n must be an integer".into())),
        }
    }

    for field in ["max_tokens", "max_completion_tokens"] {
        if let Some(tokens) = object.get(field) {
            match tokens
                .as_u64()
                .and_then(|tokens| u32::try_from(tokens).ok())
            {
                Some(_) => {}
                None => {
                    return Err(invalid_param(
                        Some(field),
                        format!("{field} must be a non-negative integer"),
                    ))
                }
            }
        }
    }

    for field in ["temperature", "top_p"] {
        if let Some(value) = object.get(field) {
            if !value.is_number() {
                return Err(invalid_param(
                    Some(field),
                    format!("{field} must be a number"),
                ));
            }
        }
    }

    if let Some(seed) = object.get("seed") {
        if seed.as_i64().is_none() {
            return Err(invalid_param(
                Some("seed"),
                "seed must be an integer".into(),
            ));
        }
    }

    if let Some(stop) = object.get("stop") {
        validate_string_or_string_array("stop", stop, Some(4))?;
    }

    if let Some(tools) = object.get("tools") {
        validate_tools(tools)?;
    }
    if let Some(choice) = object.get("tool_choice") {
        validate_tool_choice(choice)?;
        let model_may_call = !choice.is_null() && choice.as_str() != Some("none");
        let has_tools = object
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| !tools.is_empty());
        if model_may_call && !has_tools {
            return Err(invalid_param(
                Some("tool_choice"),
                "tool_choice requires at least one tool".into(),
            ));
        }
    }
    if let Some(parallel) = object.get("parallel_tool_calls") {
        if !parallel.is_boolean() {
            return Err(invalid_param(
                Some("parallel_tool_calls"),
                "parallel_tool_calls must be a boolean".into(),
            ));
        }
    }

    if let Some(format) = object.get("response_format") {
        validate_response_format(format)?;
    }

    if let Some(logprobs) = object.get("logprobs") {
        if !logprobs.is_boolean() {
            return Err(invalid_param(
                Some("logprobs"),
                "logprobs must be a boolean".into(),
            ));
        }
    }
    if let Some(top_logprobs) = object.get("top_logprobs") {
        let valid = top_logprobs.as_u64().is_some_and(|value| value <= 20);
        if !valid {
            return Err(invalid_param(
                Some("top_logprobs"),
                "top_logprobs must be an integer between 0 and 20".into(),
            ));
        }
        if object.get("logprobs").and_then(Value::as_bool) != Some(true) {
            return Err(invalid_param(
                Some("top_logprobs"),
                "top_logprobs requires logprobs to be true".into(),
            ));
        }
    }

    if let Some(options) = object.get("stream_options") {
        let options = options.as_object().ok_or_else(|| {
            invalid_param(
                Some("stream_options"),
                "stream_options must be an object".into(),
            )
        })?;
        if let Some(include_usage) = options.get("include_usage") {
            if !include_usage.is_boolean() {
                return Err(invalid_param(
                    Some("stream_options.include_usage"),
                    "include_usage must be a boolean".into(),
                ));
            }
        }
    }

    Ok(())
}

fn validate_message(index: usize, message: &Value) -> Result<(), CanonicalError> {
    let param = |suffix: &str| format!("messages[{index}].{suffix}");
    let object = message.as_object().ok_or_else(|| {
        invalid_param(
            Some(&format!("messages[{index}]")),
            "message must be an object".into(),
        )
    })?;
    let role = object
        .get("role")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_param(Some(&param("role")), "role must be a string".into()))?;
    const ROLES: &[&str] = &[
        "system",
        "developer",
        "user",
        "assistant",
        "tool",
        "function",
    ];
    if !ROLES.contains(&role) {
        return Err(invalid_param(
            Some(&param("role")),
            format!("unknown role {role:?}"),
        ));
    }
    if let Some(content) = object.get("content") {
        let valid = content.is_string() || content.is_array() || content.is_null();
        if !valid {
            return Err(invalid_param(
                Some(&param("content")),
                "content must be a string, an array of content parts, or null".into(),
            ));
        }
    }
    if let Some(tool_calls) = object.get("tool_calls") {
        if !tool_calls.is_array() {
            return Err(invalid_param(
                Some(&param("tool_calls")),
                "tool_calls must be an array".into(),
            ));
        }
    }
    if role == "tool" {
        match object.get("tool_call_id").and_then(Value::as_str) {
            Some(id) if !id.is_empty() => {}
            _ => {
                return Err(invalid_param(
                    Some(&param("tool_call_id")),
                    "tool messages require tool_call_id".into(),
                ))
            }
        }
    }
    if let Some(name) = object.get("name") {
        if !name.is_string() {
            return Err(invalid_param(
                Some(&param("name")),
                "name must be a string".into(),
            ));
        }
    }
    Ok(())
}

fn validate_tools(tools: &Value) -> Result<(), CanonicalError> {
    let tools = tools
        .as_array()
        .ok_or_else(|| invalid_param(Some("tools"), "tools must be an array".into()))?;
    for (index, tool) in tools.iter().enumerate() {
        let param = format!("tools[{index}]");
        let object = tool
            .as_object()
            .ok_or_else(|| invalid_param(Some(&param), "tool must be an object".into()))?;
        match object.get("type").and_then(Value::as_str) {
            Some("function") => {}
            Some(other) => {
                return Err(invalid_param(
                    Some(&param),
                    format!("unsupported tool type {other:?}; only function tools are supported"),
                ))
            }
            None => return Err(invalid_param(Some(&param), "tool.type is required".into())),
        }
        let function = object
            .get("function")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                invalid_param(
                    Some(&format!("{param}.function")),
                    "function is required".into(),
                )
            })?;
        match function.get("name").and_then(Value::as_str) {
            Some(name) if !name.is_empty() => {}
            _ => {
                return Err(invalid_param(
                    Some(&format!("{param}.function.name")),
                    "function.name is required".into(),
                ))
            }
        }
        if let Some(parameters) = function.get("parameters") {
            if !parameters.is_object() {
                return Err(invalid_param(
                    Some(&format!("{param}.function.parameters")),
                    "function.parameters must be an object".into(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_tool_choice(choice: &Value) -> Result<(), CanonicalError> {
    if let Some(choice) = choice.as_str() {
        if ["none", "auto", "required"].contains(&choice) {
            return Ok(());
        }
        return Err(invalid_param(
            Some("tool_choice"),
            format!("unsupported tool_choice {choice:?}"),
        ));
    }
    let object = choice.as_object().ok_or_else(|| {
        invalid_param(
            Some("tool_choice"),
            "tool_choice must be a string or an object".into(),
        )
    })?;
    if object.get("type").and_then(Value::as_str) != Some("function") {
        return Err(invalid_param(
            Some("tool_choice.type"),
            "tool_choice.type must be \"function\"".into(),
        ));
    }
    let name = object
        .get("function")
        .and_then(Value::as_object)
        .and_then(|function| function.get("name"))
        .and_then(Value::as_str);
    if name.is_none_or(str::is_empty) {
        return Err(invalid_param(
            Some("tool_choice.function.name"),
            "tool_choice.function.name is required".into(),
        ));
    }
    Ok(())
}

fn validate_response_format(format: &Value) -> Result<(), CanonicalError> {
    let object = format.as_object().ok_or_else(|| {
        invalid_param(
            Some("response_format"),
            "response_format must be an object".into(),
        )
    })?;
    match object.get("type").and_then(Value::as_str) {
        Some("text" | "json_object") => Ok(()),
        Some("json_schema") => {
            let schema = object
                .get("json_schema")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    invalid_param(
                        Some("response_format.json_schema"),
                        "json_schema response_format requires a json_schema object".into(),
                    )
                })?;
            match schema.get("name").and_then(Value::as_str) {
                Some(name) if !name.is_empty() => Ok(()),
                _ => Err(invalid_param(
                    Some("response_format.json_schema.name"),
                    "json_schema.name is required".into(),
                )),
            }
        }
        Some(other) => Err(invalid_param(
            Some("response_format.type"),
            format!("unsupported response_format type {other:?}"),
        )),
        None => Err(invalid_param(
            Some("response_format.type"),
            "response_format.type is required".into(),
        )),
    }
}

fn validate_string_or_string_array(
    field: &str,
    value: &Value,
    max_items: Option<usize>,
) -> Result<(), CanonicalError> {
    match value {
        Value::String(_) => Ok(()),
        Value::Array(items) => {
            if items.iter().all(Value::is_string)
                && max_items.is_none_or(|max_items| items.len() <= max_items)
            {
                Ok(())
            } else {
                Err(invalid_param(
                    Some(field),
                    format!(
                        "{field} must be a string or an array of at most {} strings",
                        max_items.unwrap_or(usize::MAX)
                    ),
                ))
            }
        }
        _ => Err(invalid_param(
            Some(field),
            format!("{field} must be a string or an array of strings"),
        )),
    }
}

/// Normalize the response the server owns: object name and the closed
/// `finish_reason` mapping. Unknown backend values become `stop` and are
/// logged; the wire never carries an unmapped reason.
pub(crate) fn normalize_chat_response(response: &mut ChatResponse) {
    if response.object.is_empty() {
        response.object = "chat.completion".to_string();
    }
    for choice in &mut response.choices {
        choice.finish_reason = normalize_finish_reason(choice.finish_reason.take());
    }
}

/// Normalize the response the server owns for `/v1/completions`.
pub(crate) fn normalize_completion_response(response: &mut CompletionResponse) {
    if response.object.is_empty() {
        response.object = "text_completion".to_string();
    }
    for choice in &mut response.choices {
        choice.finish_reason = normalize_finish_reason(choice.finish_reason.take());
    }
}

/// Closed `finish_reason` mapping shared by unary and streamed responses.
pub(crate) fn normalize_finish_reason(reason: Option<String>) -> Option<String> {
    match reason.as_deref() {
        Some("stop") => Some("stop".to_string()),
        Some("length") => Some("length".to_string()),
        Some("tool_calls") => Some("tool_calls".to_string()),
        Some("content_filter") => Some("content_filter".to_string()),
        Some(other) => {
            tracing::warn!(
                finish_reason = %other,
                "backend returned an unknown finish_reason; mapping to stop"
            );
            Some("stop".to_string())
        }
        None => None,
    }
}

fn invalid_param(param: Option<&str>, message: String) -> CanonicalError {
    CanonicalError {
        status: axum::http::StatusCode::BAD_REQUEST,
        error_type: "invalid_request_error".to_string(),
        code: Some("invalid_request".to_string()),
        message: message.clone(),
        param: param.map(str::to_string),
        extra: None,
        headers: None,
        from_model: false,
        log_detail: message,
    }
}

/// OpenAI SSE framing: `data: <json>` chunks and a terminal `[DONE]`.
pub(crate) static OPENAI_STREAM_CODEC: OpenAiStreamCodec = OpenAiStreamCodec;

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct OpenAiStreamCodec;

impl StreamCodec for OpenAiStreamCodec {
    fn start(&self, _meta: &EnvelopeMeta) -> ProtocolFrame {
        ProtocolFrame::Start(ProtocolStart {
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: Some("text/event-stream".to_string()),
        })
    }

    fn chunk(&self, data: Bytes) -> ProtocolFrame {
        ProtocolFrame::Chunk(data)
    }

    fn end(&self) -> ProtocolFrame {
        ProtocolFrame::End
    }

    fn error(&self, error: CanonicalError) -> ProtocolFrame {
        ProtocolFrame::Error(ProtocolErrorResponse {
            status: error.status.as_u16(),
            headers: ProtocolHeaders::default(),
            body: ProtocolBody::Json(crate::protocol::openai::render_value(&error)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(body: Value) -> Result<ChatRequest, CanonicalError> {
        parse_chat_request(&serde_json::to_vec(&body).unwrap())
    }

    fn valid_body() -> Value {
        json!({
            "model": "echo",
            "messages": [{"role": "user", "content": "hi"}]
        })
    }

    fn assert_invalid(body: Value, param: &str, needle: &str) {
        let error = parse(body).expect_err("request must be rejected");
        assert_eq!(error.status, axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(error.error_type, "invalid_request_error");
        assert_eq!(error.param.as_deref(), Some(param));
        assert!(
            error.message.contains(needle),
            "message {:?} must contain {needle:?}",
            error.message
        );
    }

    #[test]
    fn decodes_a_minimal_chat_request() {
        let request = parse(valid_body()).unwrap();
        assert_eq!(request.model.as_deref(), Some("echo"));
        assert_eq!(request.messages.len(), 1);
        assert!(!request.stream);
    }

    #[test]
    fn rejects_missing_or_empty_model() {
        let mut body = valid_body();
        body.as_object_mut().unwrap().remove("model");
        assert_invalid(body, "model", "required");
        let mut body = valid_body();
        body["model"] = json!("");
        assert_invalid(body, "model", "must be a string");
    }

    #[test]
    fn rejects_missing_or_empty_messages() {
        for messages in [Value::Null, json!([]), json!("hi")] {
            let mut body = valid_body();
            if messages.is_null() {
                body.as_object_mut().unwrap().remove("messages");
            } else {
                body["messages"] = messages;
            }
            assert_invalid(body, "messages", "messages");
        }
    }

    #[test]
    fn rejects_malformed_messages() {
        let mut body = valid_body();
        body["messages"] = json!(["not-an-object"]);
        assert_invalid(body, "messages[0]", "object");

        let mut body = valid_body();
        body["messages"] = json!([{"content": "hi"}]);
        assert_invalid(body, "messages[0].role", "role");

        let mut body = valid_body();
        body["messages"] = json!([{"role": "wizard", "content": "hi"}]);
        assert_invalid(body, "messages[0].role", "unknown role");

        let mut body = valid_body();
        body["messages"] = json!([{"role": "user", "content": 1}]);
        assert_invalid(body, "messages[0].content", "content");

        let mut body = valid_body();
        body["messages"] = json!([{"role": "tool", "content": "x"}]);
        assert_invalid(body, "messages[0].tool_call_id", "tool_call_id");
    }

    #[test]
    fn rejects_non_boolean_stream() {
        for stream in [json!("yes"), json!(1), json!({})] {
            let mut body = valid_body();
            body["stream"] = stream;
            assert_invalid(body, "stream", "boolean");
        }
    }

    #[test]
    fn rejects_unsupported_n() {
        let mut body = valid_body();
        body["n"] = json!(2);
        assert_invalid(body, "n", "n > 1");
    }

    #[test]
    fn rejects_invalid_tools_and_choices() {
        let mut body = valid_body();
        body["tools"] = json!([{"type": "web_search"}]);
        assert_invalid(body, "tools[0]", "unsupported tool type");

        let mut body = valid_body();
        body["tools"] = json!([{"type": "function"}]);
        assert_invalid(body, "tools[0].function", "function is required");

        let mut body = valid_body();
        body["tool_choice"] = json!("always");
        assert_invalid(body, "tool_choice", "unsupported tool_choice");

        let mut body = valid_body();
        body["tool_choice"] = json!({"type": "function", "function": {}});
        assert_invalid(body, "tool_choice.function.name", "name is required");

        // A choice that lets the model call a function requires tools.
        let mut body = valid_body();
        body["tool_choice"] = json!("auto");
        assert_invalid(body, "tool_choice", "at least one tool");
    }

    #[test]
    fn rejects_invalid_response_format_and_logprobs() {
        let mut body = valid_body();
        body["response_format"] = json!({"type": "xml"});
        assert_invalid(body, "response_format.type", "unsupported");

        let mut body = valid_body();
        body["response_format"] = json!({"type": "json_schema", "json_schema": {}});
        assert_invalid(body, "response_format.json_schema.name", "name is required");

        let mut body = valid_body();
        body["top_logprobs"] = json!(21);
        assert_invalid(body, "top_logprobs", "between 0 and 20");

        let mut body = valid_body();
        body["top_logprobs"] = json!(3);
        assert_invalid(body, "top_logprobs", "requires logprobs");
    }

    #[test]
    fn accepts_stream_options_and_tools() {
        let mut body = valid_body();
        body["stream"] = json!(true);
        body["stream_options"] = json!({"include_usage": true});
        body["tools"] = json!([{
            "type": "function",
            "function": {"name": "lookup", "parameters": {"type": "object"}}
        }]);
        body["tool_choice"] = json!("auto");
        body["logprobs"] = json!(true);
        body["top_logprobs"] = json!(2);
        body["response_format"] = json!({"type": "json_object"});
        let request = parse(body).unwrap();
        assert!(request.stream);
        assert!(request.stream_options.unwrap().include_usage);
        // Non-semantic fields ride `extra` unchanged.
        assert!(request.extra.contains_key("tools"));
        assert!(request.extra.contains_key("response_format"));
    }

    #[test]
    fn max_completion_tokens_wins_over_max_tokens() {
        let mut body = valid_body();
        body["max_tokens"] = json!(10);
        body["max_completion_tokens"] = json!(20);
        assert_eq!(parse(body).unwrap().max_tokens, Some(20));
    }

    #[test]
    fn encode_is_openai_shaped_and_normalizes_finish_reason() {
        let mut response = ChatResponse {
            id: "chatcmpl-1".to_string(),
            object: String::new(),
            created: 1,
            model: "echo".to_string(),
            choices: vec![crate::application::ir::ChatChoice {
                index: 0,
                message: crate::application::ir::ChatMessage {
                    role: "assistant".to_string(),
                    content: json!("hi"),
                    name: None,
                    tool_calls: None,
                    tool_call_id: None,
                    extra: Map::new(),
                },
                finish_reason: Some("mystery".to_string()),
                logprobs: None,
            }],
            usage: Some(crate::application::ir::ChatUsage::new(3, 5)),
            extra: Map::new(),
        };
        let output = InferOutput {
            meta: EnvelopeMeta::default(),
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: None,
            payload: OutputPayload::OpenAiChat(response.clone()),
        };
        let encoded = OpenAiCodec.encode(output);
        let ProtocolBody::Json(value) = encoded.body else {
            panic!("expected a JSON body");
        };
        assert_eq!(value["object"], "chat.completion");
        assert_eq!(value["choices"][0]["finish_reason"], "stop");
        assert_eq!(value["usage"]["total_tokens"], 8);

        // normalize is idempotent and does not invent usage.
        response.usage = None;
        normalize_chat_response(&mut response);
        assert!(response.usage.is_none());
    }

    #[test]
    fn error_body_is_the_openai_envelope() {
        let error = invalid_param(Some("messages"), "messages is required".to_string());
        let response = OpenAiCodec.encode_error(error);
        assert_eq!(response.status, 400);
        let ProtocolBody::Json(value) = response.body else {
            panic!("expected a JSON error body");
        };
        assert_eq!(value["error"]["type"], "invalid_request_error");
        assert_eq!(value["error"]["param"], "messages");
        assert_eq!(value["error"]["code"], "invalid_request");
    }

    #[test]
    fn decodes_by_endpoint_path() {
        let meta = |path: &str| EnvelopeMeta {
            path: path.to_string(),
            protocol: ClientProtocol::OpenAi,
            ..EnvelopeMeta::default()
        };

        let envelope = OpenAiCodec
            .decode(
                Bytes::from_static(br#"{"model":"m","prompt":"hi"}"#),
                meta("/v1/completions"),
            )
            .unwrap();
        assert!(matches!(
            envelope.payload,
            EnvelopePayload::OpenAiCompletion(_)
        ));

        let envelope = OpenAiCodec
            .decode(
                Bytes::from_static(br#"{"model":"m","input":["a"]}"#),
                meta("/v1/embeddings"),
            )
            .unwrap();
        assert!(matches!(
            envelope.payload,
            EnvelopePayload::OpenAiEmbedding(_)
        ));

        let envelope = OpenAiCodec
            .decode(
                Bytes::from_static(br#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#),
                meta("/v1/chat/completions"),
            )
            .unwrap();
        assert!(matches!(envelope.payload, EnvelopePayload::OpenAiChat(_)));

        let error = OpenAiCodec
            .decode(Bytes::from_static(b"{}"), meta("/v1/audio"))
            .unwrap_err();
        assert_eq!(error.status, axum::http::StatusCode::BAD_REQUEST);
    }

    #[test]
    fn completion_and_embedding_validation() {
        let error = parse_completion_request(br#"{"model":"m"}"#).unwrap_err();
        assert_eq!(error.param.as_deref(), Some("prompt"));

        let error = parse_completion_request(br#"{"model":"m","prompt":"hi","n":2}"#).unwrap_err();
        assert_eq!(error.param.as_deref(), Some("n"));

        let error = parse_embedding_request(br#"{"model":"m","input":[]}"#).unwrap_err();
        assert_eq!(error.param.as_deref(), Some("input"));

        let error =
            parse_embedding_request(br#"{"model":"m","input":"a","encoding_format":"hex"}"#)
                .unwrap_err();
        assert_eq!(error.param.as_deref(), Some("encoding_format"));

        let request = parse_embedding_request(br#"{"model":"m","input":["a","b"]}"#).unwrap();
        assert_eq!(request.input, json!(["a", "b"]));
    }

    #[test]
    fn parser_never_panics_on_truncated_or_mutated_input() {
        let bodies: &[&[u8]] = &[
            br#"{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true,"tools":[{"type":"function","function":{"name":"f"}}]}"#,
            br#"{"model":"m","prompt":"hi","max_tokens":8}"#,
            br#"{"model":"m","input":["a","b"],"encoding_format":"float"}"#,
        ];
        for body in bodies {
            for length in 0..=body.len() {
                let _ = parse_chat_request(&body[..length]);
                let _ = parse_completion_request(&body[..length]);
                let _ = parse_embedding_request(&body[..length]);
            }
            for index in 0..body.len() {
                for byte in [0_u8, b'{', b'}', b'"', b'0', 0xff] {
                    let mut mutated = body.to_vec();
                    mutated[index] = byte;
                    let _ = parse_chat_request(&mutated);
                    let _ = parse_completion_request(&mutated);
                    let _ = parse_embedding_request(&mutated);
                }
            }
        }
    }

    #[test]
    fn parity_fixtures_decode_into_the_typed_contract() {
        let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("parity")
            .join("fixtures");
        let mut checked = 0;
        for entry in std::fs::read_dir(&directory).expect("fixtures directory") {
            let path = entry.unwrap().path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            let fixture: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            let capability = fixture["capability"].as_str().unwrap_or_default();
            if !matches!(
                capability,
                "OPENAI.CHAT" | "OPENAI.STREAM" | "OPENAI.COMPLETIONS" | "OPENAI.EMBEDDINGS"
            ) {
                continue;
            }
            let request = &fixture["request"];
            let request_path = request["path"].as_str().unwrap_or_default();
            let body = serde_json::to_vec(&request["body"]).unwrap();
            let envelope = OpenAiCodec
                .decode(
                    Bytes::from(body),
                    EnvelopeMeta {
                        path: request_path.to_string(),
                        protocol: ClientProtocol::OpenAi,
                        ..EnvelopeMeta::default()
                    },
                )
                .unwrap_or_else(|error| panic!("{}: {error:?}", path.display()));

            match capability {
                "OPENAI.CHAT" | "OPENAI.STREAM" => assert!(
                    matches!(envelope.payload, EnvelopePayload::OpenAiChat(_)),
                    "{}",
                    path.display()
                ),
                "OPENAI.COMPLETIONS" => assert!(
                    matches!(envelope.payload, EnvelopePayload::OpenAiCompletion(_)),
                    "{}",
                    path.display()
                ),
                "OPENAI.EMBEDDINGS" => assert!(
                    matches!(envelope.payload, EnvelopePayload::OpenAiEmbedding(_)),
                    "{}",
                    path.display()
                ),
                _ => continue,
            }
            checked += 1;
        }
        assert!(
            checked >= 3,
            "expected the OpenAI parity fixtures to be covered"
        );
    }

    #[test]
    fn scripted_backend_wire_matches_the_fixture() {
        let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("parity")
            .join("fixtures");
        for fixture in lite_server_testkit::load_dir(directory).unwrap() {
            let backend = lite_server_testkit::ScriptedOpenAiBackend::new(fixture.clone());
            let payload = match fixture.capability.as_str() {
                "OPENAI.CHAT" => OutputPayload::OpenAiChat(backend.expected_chat().unwrap()),
                "OPENAI.COMPLETIONS" => {
                    OutputPayload::OpenAiCompletion(backend.expected_completion().unwrap())
                }
                "OPENAI.EMBEDDINGS" => {
                    OutputPayload::OpenAiEmbedding(backend.expected_embeddings().unwrap())
                }
                _ => continue,
            };
            let encoded = OpenAiCodec.encode(InferOutput {
                meta: EnvelopeMeta::default(),
                status: 200,
                headers: ProtocolHeaders::default(),
                media_type: None,
                payload,
            });
            let ProtocolBody::Json(value) = encoded.body else {
                panic!("{}: expected a JSON body", fixture.id);
            };
            assert_eq!(
                fixture.normalize_value(value),
                fixture.normalize_value(fixture.expect["body"].clone()),
                "{}",
                fixture.id
            );
        }
    }

    #[test]
    fn detects_the_v1_surface_only() {
        let headers = ProtocolHeaders::default();
        assert_eq!(
            OpenAiCodec.detect("/v1/chat/completions", &headers, b"{}"),
            Some(ClientProtocol::OpenAi)
        );
        assert_eq!(
            OpenAiCodec.detect("/v2/models/m/infer", &headers, b"{}"),
            None
        );
        assert_eq!(
            OpenAiStreamCodec.end(),
            ProtocolFrame::End,
            "the HTTP adapter renders [DONE] for OpenAI"
        );
    }
}
