use crate::error::AppError;
use serde_json::{json, Value};

use super::*;

// ===== Bidi upstream aggregation =====

/// Bidi upstream aggregation for ensemble DAGs: all-Binary frames →
/// byte concat (content-type from the first frame); all-Json frames → JSON
/// array (a single frame = the value itself, historical single-frame
/// semantics); mixed kinds → 400 (no clean boundary/Content-Type semantics).
/// The cumulative byte cap is `max_request_body_bytes` — exceeded →
/// PayloadTooLarge (413/ResourceExhausted).
pub struct BidiAggregator {
    max_bytes: usize,
    total_bytes: usize,
    state: BidiAggState,
}

enum BidiAggState {
    Empty,
    Binary {
        parts: Vec<bytes::Bytes>,
        content_type: String,
    },
    Json {
        items: Vec<serde_json::Value>,
    },
}

impl BidiAggregator {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            total_bytes: 0,
            state: BidiAggState::Empty,
        }
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Push one data frame. `is_json` is the frame's declared kind (WS frame
    /// type / content-type header). The first frame fixes the kind; any
    /// later frame of the other kind → 400. Cap enforcement happens
    /// here so the aggregation can never exceed `max_request_body_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::PayloadTooLarge`] when the accumulated frames
    /// exceed `max_bytes`, [`AppError::InvalidRequestBody`] when a JSON
    /// frame fails to parse or a frame's kind differs from the first
    /// frame's kind.
    pub fn push(
        &mut self,
        data: bytes::Bytes,
        is_json: bool,
        content_type: Option<&str>,
    ) -> Result<(), AppError> {
        self.total_bytes += data.len();
        if self.total_bytes > self.max_bytes {
            return Err(AppError::PayloadTooLarge {
                max_size: self.max_bytes,
                actual_size: Some(self.total_bytes as u64),
            });
        }
        match &mut self.state {
            BidiAggState::Empty => {
                if is_json {
                    let v: Value = serde_json::from_slice(&data).map_err(|e| {
                        AppError::InvalidRequestBody(format!(
                            "bidi JSON frame is not valid JSON: {e}"
                        ))
                    })?;
                    self.state = BidiAggState::Json { items: vec![v] };
                } else {
                    self.state = BidiAggState::Binary {
                        parts: vec![data],
                        content_type: content_type
                            .unwrap_or("application/octet-stream")
                            .to_string(),
                    };
                }
            }
            BidiAggState::Json { items } => {
                if !is_json {
                    return Err(AppError::InvalidRequestBody(
                        "bidi stream mixes JSON and binary frames; \
                         aggregation requires a single kind"
                            .to_string(),
                    ));
                }
                let v: Value = serde_json::from_slice(&data).map_err(|e| {
                    AppError::InvalidRequestBody(format!("bidi JSON frame is not valid JSON: {e}"))
                })?;
                items.push(v);
            }
            BidiAggState::Binary { parts, .. } => {
                if is_json {
                    return Err(AppError::InvalidRequestBody(
                        "bidi stream mixes JSON and binary frames; \
                         aggregation requires a single kind"
                            .to_string(),
                    ));
                }
                parts.push(data);
            }
        }
        Ok(())
    }

    /// The aggregated root as `(value, bytes)` — the bytes being exactly
    /// what a `passthrough` step forwards. A multi-frame transport has no
    /// as-received body, so "verbatim" is defined against this synthesized
    /// root: the Binary arm hands back the buffer it already concatenated
    /// (refcount clone), the Json arm serializes the value it just built.
    ///
    /// # Errors
    ///
    /// Returns any error from [`Self::finish`], or
    /// [`AppError::Internal`] when re-serializing the aggregated JSON value
    /// fails.
    pub fn finish_with_root_bytes(self) -> Result<(EnsembleValue, bytes::Bytes), AppError> {
        let value = self.finish()?;
        let bytes = match &value {
            EnsembleValue::Binary(b, ..) => b.clone(),
            EnsembleValue::Json(v) => bytes::Bytes::from(serde_json::to_vec(v).map_err(|e| {
                AppError::Internal(format!("bidi aggregate re-serialization failed: {e}"))
            })?),
            // finish() only ever yields Json or Binary — type-level backstop.
            other => {
                return Err(AppError::Internal(format!(
                    "bidi aggregation produced an unexpected value: {other:?}"
                )))
            }
        };
        Ok((value, bytes))
    }

    /// Trigger time: produce the aggregated root input. Single Json
    /// frame → the value itself (not wrapped); multiple → `[f0, f1, ...]`;
    /// Binary → concatenated bytes with the first frame's content-type.
    ///
    /// # Errors
    ///
    /// Infallible as written — the `Result` keeps room for aggregation-time
    /// validation without a signature change.
    pub fn finish(self) -> Result<EnsembleValue, AppError> {
        match self.state {
            BidiAggState::Empty => Ok(EnsembleValue::Json(json!({}))),
            BidiAggState::Json { items } => match <[Value; 1]>::try_from(items) {
                Ok([single]) => Ok(EnsembleValue::Json(single)),
                Err(items) => Ok(EnsembleValue::Json(Value::Array(items))),
            },
            BidiAggState::Binary {
                parts,
                content_type,
            } => {
                let total: usize = parts.iter().map(|p| p.len()).sum();
                let mut buf = Vec::with_capacity(total);
                for p in parts {
                    buf.extend_from_slice(&p);
                }
                Ok(EnsembleValue::Binary(
                    bytes::Bytes::from(buf),
                    content_type,
                    None,
                    None,
                ))
            }
        }
    }
}
