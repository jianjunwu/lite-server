//! SDK-owned wire projections.
//!
//! These are deliberately not `http`/`axum` types: the worker SDK must not
//! depend on the core's transport crates. `Headers` preserves insertion order
//! and duplicates because order-sensitive headers (`set-cookie`) must not be
//! reordered or deduplicated on the wire.

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::error::BackendError;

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
    /// Python parity: `Headers.getlist`. It is the one sanctioned exception
    /// to the no-`get_`-prefix convention.
    pub fn getlist<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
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
    /// Triton sequence-lifecycle markers from `liteserver.RequestMeta`;
    /// absent = not a sequence boundary. The runtime maps them onto the
    /// backend's sequence handling.
    #[serde(default)]
    pub sequence_start: Option<bool>,
    #[serde(default)]
    pub sequence_end: Option<bool>,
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
    pub content: Bytes,
    pub status_code: u16,
    pub headers: Headers,
    pub media_type: Option<String>,
}

impl WorkerResponse {
    #[must_use]
    pub fn new(content: impl Into<Bytes>, status_code: u16) -> Self {
        Self {
            content: content.into(),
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
            content: Bytes::from(serde_json::to_vec(value)?),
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
    pub fn with_status(mut self, status_code: u16) -> Self {
        self.status_code = status_code;
        self
    }

    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name, value);
        self
    }

    /// Build a 200 response with a plain-text body (`text/plain`).
    ///
    /// Mirrors Python's `PlainTextResponse`; the body goes out verbatim.
    #[must_use]
    pub fn text(content: impl Into<Bytes>) -> Self {
        Self::new(content, 200).with_media_type("text/plain")
    }

    /// Build a 200 response with an HTML body (`text/html`).
    ///
    /// Mirrors Python's `HTMLResponse`; the body goes out verbatim.
    #[must_use]
    pub fn html(content: impl Into<Bytes>) -> Self {
        Self::new(content, 200).with_media_type("text/html")
    }

    /// Build a 302 redirect with a `location` header and an empty body.
    ///
    /// Mirrors Python's `RedirectResponse` (media type `text/plain`); use
    /// [`WorkerResponse::with_status`] for 301/307/308.
    #[must_use]
    pub fn redirect(url: impl Into<String>) -> Self {
        Self::new(Bytes::new(), 302)
            .with_media_type("text/plain")
            .with_header("location", url)
    }
}

/// Header carrying the numpy-style dtype string of a raw tensor response.
pub const TENSOR_DTYPE_HEADER: &str = "x-tensor-dtype";
/// Header carrying the comma-separated shape of a raw tensor response.
pub const TENSOR_SHAPE_HEADER: &str = "x-tensor-shape";

/// Encode raw tensor bytes as a binary response, the Rust counterpart of
/// Python's `encode_tensor`.
///
/// The worker wire carries one opaque bytes payload, so a tensor goes out as
/// its raw (contiguous) bytes with shape/dtype riding in headers:
/// `application/octet-stream` media type, `x-tensor-dtype` (e.g. `"<f4"`),
/// and `x-tensor-shape` (e.g. `"2,3"`). This is the unary binary passthrough
/// convention, not a KServe `TensorOutput` envelope. `dtype` is the numpy
/// dtype string expected by Python clients (for example `"<f4"` or `"|u1"`);
/// the SDK stays free of any array dependency and never inspects `data`.
///
/// # Errors
///
/// Returns an internal `BackendError` for an empty shape: the comma-separated
/// shape header cannot express 0-d, so reshape to `[1]` first (Python raises
/// `ValueError` with the same guidance).
pub fn encode_tensor(
    data: impl Into<Bytes>,
    dtype: &str,
    shape: &[usize],
) -> Result<WorkerResponse, BackendError> {
    if shape.is_empty() {
        return Err(BackendError::internal(
            "encode_tensor: 0-d tensors (shape ()) have no dims to carry in \
             the x-tensor-shape header; reshape to (1,) before encoding",
        ));
    }
    let shape = shape
        .iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(",");
    Ok(WorkerResponse::new(data, 200)
        .with_media_type("application/octet-stream")
        .with_header(TENSOR_DTYPE_HEADER, dtype)
        .with_header(TENSOR_SHAPE_HEADER, shape))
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
            headers.getlist("set-cookie").collect::<Vec<_>>(),
            vec!["a=1", "b=2"]
        );
        assert_eq!(headers.len(), 3);
    }

    #[test]
    fn worker_response_json() {
        let response = WorkerResponse::json(&serde_json::json!({"output": 42})).unwrap();
        assert_eq!(response.status_code, 200);
        assert_eq!(response.media_type.as_deref(), Some("application/json"));
        let body: serde_json::Value = serde_json::from_slice(&response.content).unwrap();
        assert_eq!(body, serde_json::json!({"output": 42}));
    }

    #[test]
    fn method_parses_case_insensitively() {
        assert_eq!(Method::parse("post"), Some(Method::Post));
        assert_eq!(Method::parse("TRACE"), None);
    }

    #[test]
    fn request_meta_sequence_flags_default_to_absent() {
        // Old JSON without the fields (pre-sequence runtimes) must decode.
        let meta: RequestMeta = serde_json::from_str(
            r#"{"request_id":"r1","model":"m","client_ip":"ip","timestamp_ns":0,"method":"POST","query":{},"path_params":{}}"#,
        )
        .expect("missing sequence fields must deserialize");
        assert_eq!(meta.sequence_start, None);
        assert_eq!(meta.sequence_end, None);

        let meta: RequestMeta = serde_json::from_str(
            r#"{"request_id":"r1","model":"m","client_ip":"ip","timestamp_ns":0,"method":"POST","query":{},"path_params":{},"sequence_start":false,"sequence_end":true}"#,
        )
        .expect("explicit flags must deserialize");
        assert_eq!(meta.sequence_start, Some(false));
        assert_eq!(meta.sequence_end, Some(true));
    }

    #[test]
    fn text_response_is_200_plain_text_verbatim() {
        let response = WorkerResponse::text("hello parity");
        assert_eq!(response.status_code, 200);
        assert_eq!(response.media_type.as_deref(), Some("text/plain"));
        assert_eq!(response.content, Bytes::from_static(b"hello parity"));
        assert!(response.headers.is_empty());
    }

    #[test]
    fn html_response_is_200_html_verbatim() {
        let response = WorkerResponse::html("<h1>parity</h1>");
        assert_eq!(response.status_code, 200);
        assert_eq!(response.media_type.as_deref(), Some("text/html"));
        assert_eq!(response.content, Bytes::from_static(b"<h1>parity</h1>"));
    }

    #[test]
    fn empty_text_response_has_an_empty_body() {
        let response = WorkerResponse::text("");
        assert_eq!(response.status_code, 200);
        assert_eq!(response.media_type.as_deref(), Some("text/plain"));
        assert!(response.content.is_empty());
    }

    #[test]
    fn redirect_defaults_to_302_with_location_and_empty_body() {
        let response = WorkerResponse::redirect("/login");
        assert_eq!(response.status_code, 302);
        assert_eq!(response.media_type.as_deref(), Some("text/plain"));
        assert_eq!(response.headers.get("location"), Some("/login"));
        assert!(response.content.is_empty());
    }

    #[test]
    fn redirect_status_can_be_overridden() {
        let response = WorkerResponse::redirect("/new").with_status(307);
        assert_eq!(response.status_code, 307);
        assert_eq!(response.headers.get("location"), Some("/new"));
    }

    #[test]
    fn helpers_do_not_clobber_custom_or_duplicate_headers() {
        let response = WorkerResponse::redirect("/target")
            .with_header("x-custom", "val")
            .with_header("set-cookie", "a=1")
            .with_header("set-cookie", "b=2");
        assert_eq!(response.headers.get("location"), Some("/target"));
        assert_eq!(response.headers.get("x-custom"), Some("val"));
        assert_eq!(
            response.headers.getlist("set-cookie").collect::<Vec<_>>(),
            vec!["a=1", "b=2"]
        );

        let response = WorkerResponse::text("body").with_header("x-custom", "val");
        assert_eq!(response.media_type.as_deref(), Some("text/plain"));
        assert_eq!(response.headers.get("x-custom"), Some("val"));
    }

    #[test]
    fn encode_tensor_carries_dtype_and_shape_headers() {
        let bytes: Vec<u8> = (0u8..24).collect();
        let response = encode_tensor(bytes.clone(), "<f4", &[2, 3]).unwrap();
        assert_eq!(response.status_code, 200);
        assert_eq!(
            response.media_type.as_deref(),
            Some("application/octet-stream")
        );
        assert_eq!(response.headers.get(TENSOR_DTYPE_HEADER), Some("<f4"));
        assert_eq!(response.headers.get(TENSOR_SHAPE_HEADER), Some("2,3"));
        assert_eq!(response.content, Bytes::from(bytes));
    }

    #[test]
    fn encode_tensor_preserves_non_utf8_bytes() {
        let bytes = vec![0u8, 159, 255, 128];
        let response = encode_tensor(bytes.clone(), "|u1", &[4]).unwrap();
        assert_eq!(response.content, Bytes::from(bytes));
        assert_eq!(response.headers.get(TENSOR_SHAPE_HEADER), Some("4"));
    }

    #[test]
    fn encode_tensor_supports_multi_dimensional_and_empty_shapes() {
        let response = encode_tensor(Vec::new(), "<i8", &[1, 2, 2]).unwrap();
        assert_eq!(response.headers.get(TENSOR_SHAPE_HEADER), Some("1,2,2"));

        // A zero-length dimension is a valid (empty) tensor, not a 0-d one.
        let response = encode_tensor(Bytes::new(), "<f4", &[0]).unwrap();
        assert_eq!(response.headers.get(TENSOR_SHAPE_HEADER), Some("0"));
        assert!(response.content.is_empty());
    }

    #[test]
    fn encode_tensor_rejects_a_zero_dimensional_shape() {
        let error = encode_tensor(vec![0u8; 4], "<f4", &[]).unwrap_err();
        assert!(error.to_string().contains("0-d"), "{error}");
        assert!(error.to_string().contains("reshape"), "{error}");
    }
}
