//! OpenAI chat endpoint parsing and validation.

use super::*;

/// Parse and validate one `/v1/chat/completions` body.
///
/// Validation is structural (the backend owns chat-template and schema
/// semantics). Every rejection is an OpenAI `invalid_request_error` with the
/// offending `param` so SDK clients surface a usable message.
///
/// # Errors
///
/// Returns `CanonicalError` (an OpenAI `invalid_request_error` carrying the
/// offending `param`) when the body is not valid JSON, is not an object, or
/// fails structural validation (missing/invalid `model`, `messages`,
/// `stream`, `n`, token limits, sampling fields, `stop`, tools,
/// `tool_choice`, `response_format`, logprobs, or `stream_options`).
pub fn parse_chat_request(body: &[u8]) -> Result<ChatRequest, CanonicalError> {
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
