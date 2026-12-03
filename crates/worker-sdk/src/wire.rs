//! SDK-owned wire projections.
//!
//! These are deliberately not `http`/`axum` types: the worker SDK must not
//! depend on the core's transport crates. `Headers` preserves insertion order
//! and duplicates because order-sensitive headers (`set-cookie`) must not be
//! reordered or deduplicated on the wire.

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// HTTP method as carried across the worker protocol.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Method {
    Get,
    #[default]
    Post,
    Put,
    Patch,
    Delete,
    Head,
    Options,
}

impl Method {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
            Self::Head => "HEAD",
            Self::Options => "OPTIONS",
        }
    }

    /// Parse an HTTP method name; `None` for anything the SDK does not model.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value.to_ascii_uppercase().as_str() {
            "GET" => Self::Get,
            "POST" => Self::Post,
            "PUT" => Self::Put,
            "PATCH" => Self::Patch,
            "DELETE" => Self::Delete,
            "HEAD" => Self::Head,
            "OPTIONS" => Self::Options,
            _ => return None,
        })
    }
}

/// Ordered, duplicate-preserving header list.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Headers(Vec<(String, String)>);

impl Headers {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Self {
        Self(pairs.into_iter().collect())
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.push((name.into(), value.into()));
    }

    /// First value for `name`, compared case-insensitively.
    ///
    /// The `get` name deliberately mirrors `http::HeaderMap::get`.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// All values for `name`, compared case-insensitively.
    ///
    /// The `get_all` name deliberately mirrors `http::HeaderMap::get_all`; it
    /// is the one sanctioned exception to the no-`get_`-prefix convention.
    pub fn get_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.0
            .iter()
            .filter(move |(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

/// Worker-protocol projection of request metadata.
///
/// Mirrors the fields the core sends in `liteserver.RequestMeta`; it is a
/// borrowed-in-value the runtime builds once per request.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RequestMeta {
    pub request_id: String,
    pub model: String,
    pub version: Option<String>,
    #[serde(default)]
    pub route: String,
    #[serde(default)]
    pub headers: Headers,
    pub client_ip: String,
    pub timestamp_ns: i64,
    pub method: Method,
    pub query: BTreeMap<String, String>,
    pub path_params: BTreeMap<String, String>,
    pub deadline_unix_ns: Option<i64>,
    pub sequence_id: Option<String>,
    /// Typed dispatch selector (`chat`, `completions`, `embeddings`); absent
    /// means the ordinary inference pipeline.
    #[serde(default)]
    pub operation: Option<String>,
}

impl RequestMeta {
    pub fn is_health_probe(&self) -> bool {
        self.headers.get(HEALTH_PROBE_HEADER) == Some(HEALTH_PROBE_VALUE)
    }
}

/// Explicit health-probe marker sent by the core; an empty body alone is
/// a real request, not a probe.
pub const HEALTH_PROBE_HEADER: &str = "x-lite-probe";
pub const HEALTH_PROBE_VALUE: &str = "health-check";

/// Request body as seen after transport decoding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InboundPayload {
    Json(serde_json::Value),
    Raw {
        bytes: Bytes,
        content_type: Option<String>,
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
    #[must_use]
    pub fn new(data: impl Into<Bytes>, status_code: u16) -> Self {
        Self {
            data: data.into(),
            status_code,
            headers: Headers::default(),
            media_type: None,
        }
    }

    /// Build a 200 response with a JSON body and `application/json` media type.
    ///
    /// # Errors
    ///
    /// Returns the `serde_json` serialization error when `value` cannot be
    /// encoded as JSON.
    pub fn json<T: Serialize>(value: &T) -> Result<Self, serde_json::Error> {
        Ok(Self {
            data: Bytes::from(serde_json::to_vec(value)?),
            status_code: 200,
            headers: Headers::default(),
            media_type: Some("application/json".to_string()),
        })
    }

    #[must_use]
    pub fn with_media_type(mut self, media_type: impl Into<String>) -> Self {
        self.media_type = Some(media_type.into());
        self
    }

    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name, value);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_preserve_order_and_duplicates() {
        let mut headers = Headers::new();
        headers.insert("Set-Cookie", "a=1");
        headers.insert("content-type", "application/json");
        headers.insert("set-cookie", "b=2");

        assert_eq!(headers.get("SET-COOKIE"), Some("a=1"));
        assert_eq!(
            headers.get_all("set-cookie").collect::<Vec<_>>(),
            vec!["a=1", "b=2"]
        );
        assert_eq!(headers.len(), 3);
    }

    #[test]
    fn worker_response_json() {
        let response = WorkerResponse::json(&serde_json::json!({"output": 42})).unwrap();
        assert_eq!(response.status_code, 200);
        assert_eq!(response.media_type.as_deref(), Some("application/json"));
        let body: serde_json::Value = serde_json::from_slice(&response.data).unwrap();
        assert_eq!(body, serde_json::json!({"output": 42}));
    }

    #[test]
    fn method_parses_case_insensitively() {
        assert_eq!(Method::parse("post"), Some(Method::Post));
        assert_eq!(Method::parse("TRACE"), None);
    }
}
