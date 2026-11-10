//! OpenAI-style error-body renderer shared by the native and `/v1` codecs.
//!
//! The wire shape is frozen by byte snapshots.

use super::CanonicalError;
use serde_json::{json, Map, Value};

/// The OpenAI wire shape `{"error": {type, message, code, param[, extra…]}}`.
///
/// Key order and null placeholders are frozen by the byte snapshots. `extra`
/// is carried only by `PayloadTooLarge` (`max_size`/`actual_size`) and merged
/// into the error object.
pub(crate) fn render_value(err: &CanonicalError) -> Value {
    let mut error_obj = Map::new();
    error_obj.insert("type".into(), Value::String(err.error_type.clone()));
    error_obj.insert("message".into(), Value::String(err.message.clone()));
    error_obj.insert(
        "code".into(),
        err.code.clone().map(Value::String).unwrap_or(Value::Null),
    );
    error_obj.insert(
        "param".into(),
        err.param.clone().map(Value::String).unwrap_or(Value::Null),
    );
    if let Some(Value::Object(extra)) = &err.extra {
        for (k, v) in extra {
            error_obj.insert(k.clone(), v.clone());
        }
    }
    json!({ "error": error_obj })
}
