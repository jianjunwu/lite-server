//! SDK-owned wire projections.
//!
//! These are deliberately not `http`/`axum` types: the worker SDK must not
//! depend on the core's transport crates. The real `RequestMeta` projection is
//! produced by `lite-server-worker-protocol`; this is the spike shape.

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// HTTP method as carried across the worker protocol.
///
/// Stored as an enum, not `http::Method`, for the same reason as the other
/// types in this module.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Method {
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Head,
    Options,
}

/// Ordered header map.
///
/// `BTreeMap` keeps serialization deterministic in the spike. The production
/// type preserves insertion order because duplicate/ordering-sensitive headers
/// (for example `set-cookie`) must not be reordered on the wire.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Headers(BTreeMap<String, String>);

impl Headers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.insert(name.into(), value.into());
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Worker-protocol projection of request metadata.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RequestMeta {
    pub request_id: String,
    pub model: String,
    pub version: Option<String>,
    #[serde(default)]
    pub headers: Headers,
    pub deadline_unix_ms: Option<u64>,
    pub sequence_id: Option<u64>,
    pub traceparent: Option<String>,
    pub priority: i32,
}

/// Request body as seen after transport decoding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InboundPayload {
    Json(serde_json::Value),
    Raw {
        bytes: Bytes,
        content_type: String,
    },
    TritonBinary {
        head: serde_json::Value,
        inputs: BTreeMap<String, Bytes>,
    },
}

/// One inbound inference request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboundRequest {
    pub payload: InboundPayload,
    pub meta: RequestMeta,
}

/// Encoded response returned by `Backend::encode_response`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerResponse {
    pub data: Bytes,
    pub status_code: u16,
    pub headers: Headers,
    pub media_type: Option<String>,
}

impl WorkerResponse {
    pub fn json<T: Serialize>(value: &T) -> Result<Self, serde_json::Error> {
        Ok(Self {
            data: Bytes::from(serde_json::to_vec(value)?),
            status_code: 200,
            headers: Headers::default(),
            media_type: Some("application/json".to_string()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_roundtrip() {
        let mut headers = Headers::new();
        headers.insert("content-type", "application/json");
        let encoded = serde_json::to_string(&headers).unwrap();
        let decoded: Headers = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.get("content-type"), Some("application/json"));
    }

    #[test]
    fn worker_response_json() {
        let response = WorkerResponse::json(&serde_json::json!({"output": 42})).unwrap();
        assert_eq!(response.status_code, 200);
        assert_eq!(response.media_type.as_deref(), Some("application/json"));
        let body: serde_json::Value = serde_json::from_slice(&response.data).unwrap();
        assert_eq!(body, serde_json::json!({"output": 42}));
    }
}
