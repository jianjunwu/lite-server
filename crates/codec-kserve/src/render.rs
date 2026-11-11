//! KServe V2 dataplane error body: the flat `{"error": "<message>"}` shape.
//!
//! `extra` (for example `max_size`/`actual_size`) is dropped by design: a
//! KServe error body carries only the message string.

use super::CanonicalError;
use serde_json::{json, Value};

/// Transport-neutral error value used by the codec layer.
pub(crate) fn render_value(err: &CanonicalError) -> Value {
    json!({ "error": err.message })
}
