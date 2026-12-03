//! Protocol-specific error-body shapes.
//!
//! These are pure serde values; transport adapters serialize and attach the
//! status and headers.

use crate::CanonicalError;
use serde_json::{json, Map, Value};

/// The KServe flat error body `{"error": "<message>"}`.
///
/// `extra` (for example `max_size`/`actual_size`) is dropped by design: a
/// KServe error body carries only the message string.
pub fn kserve_error_value(err: &CanonicalError) -> Value {
    json!({ "error": err.message() })
}

/// The OpenAI wire shape `{"error": {type, message, code, param[, extra…]}}`.
///
/// Key order and null placeholders are frozen by the byte snapshots. `extra`
/// is carried only by `PayloadTooLarge` (`max_size`/`actual_size`) and merged
/// into the error object.
pub fn openai_error_value(err: &CanonicalError) -> Value {
    let mut error_obj = Map::new();
    error_obj.insert("type".into(), Value::String(err.error_type().to_string()));
    error_obj.insert("message".into(), Value::String(err.message().to_string()));
    error_obj.insert(
        "code".into(),
        err.code()
            .map(|code| Value::String(code.to_string()))
            .unwrap_or(Value::Null),
    );
    error_obj.insert(
        "param".into(),
        err.param()
            .map(|param| Value::String(param.to_string()))
            .unwrap_or(Value::Null),
    );
    if let Some(Value::Object(extra)) = err.extra() {
        for (key, value) in extra {
            error_obj.insert(key.clone(), value.clone());
        }
    }
    json!({ "error": error_obj })
}
