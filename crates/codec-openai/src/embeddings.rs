//! OpenAI embeddings endpoint parsing and validation.

use super::*;

/// Parse and validate one `/v1/embeddings` body.
///
/// # Errors
///
/// Returns `CanonicalError` (an OpenAI `invalid_request_error` carrying the
/// offending `param`) when the body is not valid JSON, is not an object, or
/// fails structural validation (missing/invalid `model` or `input`, and
/// invalid `encoding_format` or `dimensions`).
pub fn parse_embedding_request(body: &[u8]) -> Result<EmbeddingRequest, CanonicalError> {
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
        // Null mirrors the omitted field (the documented default), matching
        // the optional-field handling on the other OpenAI endpoints.
        if !format.is_null() && !matches!(format.as_str(), Some("float" | "base64")) {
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
