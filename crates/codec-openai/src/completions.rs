//! OpenAI completions endpoint parsing and validation.

use super::*;

/// Parse and validate one `/v1/completions` body.
///
/// # Errors
///
/// Returns `CanonicalError` (an OpenAI `invalid_request_error` carrying the
/// offending `param`) when the body is not valid JSON, is not an object, or
/// fails structural validation (missing/invalid `model` or `prompt`, and
/// invalid `stream`, `n`, `max_tokens`, `temperature`/`top_p`, or `stop`).
pub fn parse_completion_request(body: &[u8]) -> Result<CompletionRequest, CanonicalError> {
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
        // Null is the explicit "no limit" form and means the same as absent;
        // chat and completions must agree on it.
        if !tokens.is_null()
            && tokens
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
