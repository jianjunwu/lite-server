//! Boundary IR and the client-protocol codec contract.
//!
//! See `.agents/notes/proposed/architecture/2026-11-10-protocol-adapter-ir.md`.
//! The IR is a typed view over the bytes the transport received: Native and
//! KServe payloads stay `Bytes` (no JSON round-trip, no copy); OpenAI is the
//! one protocol the server canonicalizes because it owns that wire shape.
//!
//! Codecs are pure: they never see `axum`, `tonic`, or a transport response.
//! They return neutral [`ProtocolResponse`]/[`ProtocolFrame`] values and a
//! transport adapter renders them.

use crate::domain::CapabilitySet;
use crate::protocol::CanonicalError;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Version stamped on an [`InferEnvelope`]. Bumped only when the IR shape
/// changes in a way an adapter or worker must detect.
pub const IR_SCHEMA_VERSION: u16 = 1;

/// Semantic client protocol carried by a request.
///
/// This is the 0.9.0 vocabulary; the 0.8 `protocol::ApiProtocol` remains the
/// error-renderer selector until P3-P5 migrate the codecs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum ClientProtocol {
    /// LiteServer's original JSON/raw surface.
    #[default]
    Native,
    /// KServe V2 / Triton HTTP dataplane.
    Kserve,
    /// OpenAI-compatible `/v1/*`.
    OpenAi,
}

impl ClientProtocol {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Kserve => "kserve",
            Self::OpenAi => "openai",
        }
    }
}

/// Ordered, duplicate-preserving request headers.
///
/// `http::HeaderMap` would drag the transport crate into the codec layer;
/// `BTreeMap` would reorder duplicate-sensitive headers (`set-cookie`). This
/// keeps insertion order and every occurrence.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProtocolHeaders {
    entries: Vec<(String, String)>,
}

impl ProtocolHeaders {
    pub fn new(entries: impl IntoIterator<Item = (String, String)>) -> Self {
        Self {
            entries: entries.into_iter().collect(),
        }
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.entries.push((name.into(), value.into()));
    }

    /// First value for `name`, compared case-insensitively.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// Every value for `name`, in wire order.
    pub fn get_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.entries
            .iter()
            .filter(move |(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Transport-decoded request facts attached to an envelope.
///
/// Model/version may be empty here: the codec decodes before T2 resolution,
/// and the resolver combines this meta, the path, and policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EnvelopeMeta {
    pub path: String,
    pub protocol: ClientProtocol,
    pub model: Option<String>,
    pub version: Option<String>,
    pub stream: bool,
    pub deadline_unix_ns: Option<i64>,
    pub headers: ProtocolHeaders,
}

/// Native request payload: original bytes plus the classified media type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeEnvelope {
    pub payload: Bytes,
    pub content_type: Option<String>,
}

/// KServe request payload: the JSON head and, for the Triton binary
/// extension, the untouched tensor tail. Splitting borrows; it does not copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KserveEnvelope {
    pub head: Bytes,
    pub tail: Option<Bytes>,
}

/// Typed OpenAI chat completion request.
///
/// The top-level fields the server validates are typed; everything else is
/// passed through in `extra` so a backend still receives non-semantic fields
/// (temperature, tools, response_format, ...). O2-O3 own the full schema and
/// the Python adapter.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ChatRequest {
    pub model: Option<String>,
    #[serde(default)]
    pub messages: Vec<ChatMessage>,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    pub stream_options: Option<StreamOptions>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    #[serde(default)]
    pub content: Value,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamOptions {
    #[serde(default)]
    pub include_usage: bool,
}

/// Typed OpenAI chat completion response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatResponse {
    pub id: String,
    pub object: String,
    pub created: u64,
    pub model: String,
    #[serde(default)]
    pub choices: Vec<ChatChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ChatUsage>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatChoice {
    pub index: u32,
    pub message: ChatMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logprobs: Option<Value>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatUsage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub total_tokens: u32,
}

/// Protocol-specific request payload.
#[derive(Debug, Clone, PartialEq)]
pub enum EnvelopePayload {
    Native(NativeEnvelope),
    Kserve(KserveEnvelope),
    OpenAiChat(ChatRequest),
}

/// Transport-decoded inference request.
#[derive(Debug, Clone, PartialEq)]
pub struct InferEnvelope {
    pub schema_version: u16,
    pub meta: EnvelopeMeta,
    pub payload: EnvelopePayload,
}

impl InferEnvelope {
    pub fn new(meta: EnvelopeMeta, payload: EnvelopePayload) -> Self {
        Self {
            schema_version: IR_SCHEMA_VERSION,
            meta,
            payload,
        }
    }
}

/// Payload of a unary inference result.
#[derive(Debug, Clone, PartialEq)]
pub enum OutputPayload {
    Native(OutputBody),
    Kserve(KserveOutput),
    OpenAiChat(ChatResponse),
}

/// Native/KServe output body: raw bytes or an already-parsed JSON value.
#[derive(Debug, Clone, PartialEq)]
pub enum OutputBody {
    Bytes {
        bytes: Bytes,
        content_type: Option<String>,
    },
    Json(Value),
}

#[derive(Debug, Clone, PartialEq)]
pub struct KserveOutput {
    pub head: Bytes,
    pub tail: Option<Bytes>,
}

/// Unary inference result handed to a codec for encoding.
///
/// `status`, `headers`, and `media_type` are the T4 response facts a codec
/// needs to render the transport-neutral response; they are produced by the
/// worker response path, never patched by the codec.
#[derive(Debug, Clone, PartialEq)]
pub struct InferOutput {
    pub meta: EnvelopeMeta,
    pub status: u16,
    pub headers: ProtocolHeaders,
    pub media_type: Option<String>,
    pub payload: OutputPayload,
}

impl InferOutput {
    pub fn new(meta: EnvelopeMeta, payload: OutputPayload) -> Self {
        Self {
            meta,
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: None,
            payload,
        }
    }
}

/// Transport-neutral response body.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ProtocolBody {
    #[default]
    Empty,
    Bytes {
        bytes: Bytes,
        media_type: Option<String>,
    },
    Json(Value),
}

/// Transport-neutral response returned by a codec.
#[derive(Debug, Clone, PartialEq)]
pub struct ProtocolResponse {
    pub status: u16,
    pub headers: ProtocolHeaders,
    /// Content type for the body. Transport adapters set it directly rather
    /// than routing it through `headers` (worker-authored `content-type` is
    /// a reserved hop-by-hop header).
    pub media_type: Option<String>,
    pub body: ProtocolBody,
}

impl ProtocolResponse {
    pub fn new(status: u16, body: ProtocolBody) -> Self {
        Self {
            status,
            headers: ProtocolHeaders::default(),
            media_type: None,
            body,
        }
    }
}

/// Transport-neutral error response.
#[derive(Debug, Clone, PartialEq)]
pub struct ProtocolErrorResponse {
    pub status: u16,
    pub headers: ProtocolHeaders,
    pub body: ProtocolBody,
}

impl ProtocolErrorResponse {
    pub fn new(status: u16, body: ProtocolBody) -> Self {
        Self {
            status,
            headers: ProtocolHeaders::default(),
            body,
        }
    }
}

/// Beginning of a streaming response (status line + headers + media type).
#[derive(Debug, Clone, PartialEq)]
pub struct ProtocolStart {
    pub status: u16,
    pub headers: ProtocolHeaders,
    pub media_type: Option<String>,
}

/// One neutral streaming frame. Transport adapters render these to SSE, WS,
/// h2, or gRPC bytes; the codec never writes wire framing.
#[derive(Debug, Clone, PartialEq)]
pub enum ProtocolFrame {
    Start(ProtocolStart),
    Chunk(Bytes),
    End,
    Error(ProtocolErrorResponse),
}

/// One declared protocol route. The app-owned registry returns these and the
/// transport adapters mount them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum RouteMethod {
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Head,
    Options,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteSpec {
    pub path: String,
    pub methods: Vec<RouteMethod>,
}

/// Stream framing supplied by a codec.
pub trait StreamCodec: Send + Sync {
    fn start(&self, meta: &EnvelopeMeta) -> ProtocolFrame;
    fn chunk(&self, data: Bytes) -> ProtocolFrame;
    fn end(&self) -> ProtocolFrame;
    fn error(&self, error: CanonicalError) -> ProtocolFrame;
}

/// Pure inbound codec for one [`ClientProtocol`].
///
/// Implementations live in `client-protocol` (today `src/protocol`) and may
/// not depend on `axum` or `tonic`; transport adapters render the neutral
/// values they return.
pub trait ProtocolCodec: Send + Sync {
    fn protocol(&self) -> ClientProtocol;

    /// Whether this codec owns `path`/`headers`/`body`. Detection precedence
    /// (strong header, path prefix, envelope probe) is the codec's concern;
    /// the registry preserves registration order across codecs.
    fn detect(&self, path: &str, headers: &ProtocolHeaders, body: &[u8]) -> Option<ClientProtocol>;

    fn routes(&self) -> Vec<RouteSpec>;

    // Takes `Bytes` (not `&[u8]`) so the native/KServe codecs keep the
    // request body zero-copy; a slice would force a copy into the envelope.
    // CanonicalError is the single protocol-neutral error value; boxing it
    // only to satisfy the lint would add noise to every codec and transport
    // adapter on a path that is cold by definition.
    #[allow(clippy::result_large_err)]
    fn decode(&self, body: Bytes, meta: EnvelopeMeta) -> Result<InferEnvelope, CanonicalError>;

    fn encode(&self, output: InferOutput) -> ProtocolResponse;

    fn encode_error(&self, error: CanonicalError) -> ProtocolErrorResponse;

    fn stream_frames(&self) -> &dyn StreamCodec;

    /// Projection of the backend capability set for this protocol. The set
    /// itself is the single source of truth; this does not define a second
    /// capability schema.
    fn capabilities(&self) -> CapabilitySet;
}

/// Closed, app-owned codec registry.
///
/// There is no global mutable registry: the composition root builds this and
/// transport adapters mount the `RouteSpec`s it returns. Registration order is
/// the detection precedence across codecs.
#[derive(Default)]
pub struct CodecRegistry {
    codecs: Vec<Box<dyn ProtocolCodec>>,
}

impl CodecRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register one codec. Returns false when a codec for the same protocol is
    /// already registered (the registry is closed; the first one wins).
    pub fn register(&mut self, codec: Box<dyn ProtocolCodec>) -> bool {
        if self.get(codec.protocol()).is_some() {
            return false;
        }
        self.codecs.push(codec);
        true
    }

    pub fn get(&self, protocol: ClientProtocol) -> Option<&dyn ProtocolCodec> {
        self.codecs
            .iter()
            .find(|codec| codec.protocol() == protocol)
            .map(Box::as_ref)
    }

    pub fn detect(
        &self,
        path: &str,
        headers: &ProtocolHeaders,
        body: &[u8],
    ) -> Option<&dyn ProtocolCodec> {
        self.codecs
            .iter()
            .find(|codec| codec.detect(path, headers, body).is_some())
            .map(Box::as_ref)
    }

    pub fn iter(&self) -> impl Iterator<Item = &dyn ProtocolCodec> + '_ {
        self.codecs.iter().map(Box::as_ref)
    }

    pub fn is_empty(&self) -> bool {
        self.codecs.is_empty()
    }

    pub fn len(&self) -> usize {
        self.codecs.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    fn canonical(message: &str) -> CanonicalError {
        CanonicalError {
            status: StatusCode::BAD_REQUEST,
            error_type: "invalid_request_error".to_string(),
            code: Some("invalid_request".to_string()),
            message: message.to_string(),
            param: None,
            extra: None,
            headers: None,
            from_model: false,
            log_detail: message.to_string(),
        }
    }

    fn meta(protocol: ClientProtocol) -> EnvelopeMeta {
        EnvelopeMeta {
            path: "/v2/models/echo/infer".to_string(),
            protocol,
            model: Some("echo".to_string()),
            version: Some("1".to_string()),
            stream: false,
            deadline_unix_ns: None,
            headers: ProtocolHeaders::default(),
        }
    }

    struct NativeStream;

    impl StreamCodec for NativeStream {
        fn start(&self, _meta: &EnvelopeMeta) -> ProtocolFrame {
            ProtocolFrame::Start(ProtocolStart {
                status: 200,
                headers: ProtocolHeaders::default(),
                media_type: Some("text/event-stream".to_string()),
            })
        }

        fn chunk(&self, data: Bytes) -> ProtocolFrame {
            ProtocolFrame::Chunk(data)
        }

        fn end(&self) -> ProtocolFrame {
            ProtocolFrame::End
        }

        fn error(&self, error: CanonicalError) -> ProtocolFrame {
            ProtocolFrame::Error(ProtocolErrorResponse::new(
                error.status.as_u16(),
                ProtocolBody::Json(Value::String(error.message)),
            ))
        }
    }

    static NATIVE_STREAM: NativeStream = NativeStream;

    struct NativeCodec;

    impl ProtocolCodec for NativeCodec {
        fn protocol(&self) -> ClientProtocol {
            ClientProtocol::Native
        }

        fn detect(
            &self,
            path: &str,
            _headers: &ProtocolHeaders,
            _body: &[u8],
        ) -> Option<ClientProtocol> {
            path.starts_with("/v2/").then_some(ClientProtocol::Native)
        }

        fn routes(&self) -> Vec<RouteSpec> {
            vec![RouteSpec {
                path: "/v2/models/:model/infer".to_string(),
                methods: vec![RouteMethod::Post],
            }]
        }

        fn decode(&self, body: Bytes, meta: EnvelopeMeta) -> Result<InferEnvelope, CanonicalError> {
            Ok(InferEnvelope::new(
                meta,
                EnvelopePayload::Native(NativeEnvelope {
                    payload: body,
                    content_type: Some("application/json".to_string()),
                }),
            ))
        }

        fn encode(&self, output: InferOutput) -> ProtocolResponse {
            let body = match output.payload {
                OutputPayload::Native(OutputBody::Bytes { bytes, .. }) => ProtocolBody::Bytes {
                    bytes,
                    media_type: Some("application/json".to_string()),
                },
                _ => ProtocolBody::Empty,
            };
            ProtocolResponse::new(200, body)
        }

        fn encode_error(&self, error: CanonicalError) -> ProtocolErrorResponse {
            ProtocolErrorResponse::new(
                error.status.as_u16(),
                ProtocolBody::Json(Value::String(error.message)),
            )
        }

        fn stream_frames(&self) -> &dyn StreamCodec {
            &NATIVE_STREAM
        }

        fn capabilities(&self) -> CapabilitySet {
            CapabilitySet::default()
        }
    }

    #[test]
    fn protocol_names_are_stable() {
        assert_eq!(ClientProtocol::Native.as_str(), "native");
        assert_eq!(ClientProtocol::Kserve.as_str(), "kserve");
        assert_eq!(ClientProtocol::OpenAi.as_str(), "openai");
    }

    #[test]
    fn headers_preserve_order_and_duplicates() {
        let mut headers = ProtocolHeaders::default();
        headers.insert("Set-Cookie", "a=1");
        headers.insert("content-type", "application/json");
        headers.insert("set-cookie", "b=2");

        assert_eq!(headers.get("SET-COOKIE"), Some("a=1"));
        assert_eq!(
            headers.get_all("set-cookie").collect::<Vec<_>>(),
            vec!["a=1", "b=2"]
        );
        assert_eq!(
            headers.iter().collect::<Vec<_>>(),
            vec![
                ("Set-Cookie", "a=1"),
                ("content-type", "application/json"),
                ("set-cookie", "b=2"),
            ]
        );
    }

    #[test]
    fn envelope_stamps_schema_version() {
        let envelope = InferEnvelope::new(
            meta(ClientProtocol::Native),
            EnvelopePayload::Native(NativeEnvelope {
                payload: Bytes::from_static(b"{}"),
                content_type: None,
            }),
        );
        assert_eq!(envelope.schema_version, IR_SCHEMA_VERSION);
        assert_eq!(envelope.meta.protocol, ClientProtocol::Native);
    }

    #[test]
    fn native_payload_is_zero_copy() {
        let payload = Bytes::from_static(br#"{"input": 21}"#);
        let envelope = InferEnvelope::new(
            meta(ClientProtocol::Native),
            EnvelopePayload::Native(NativeEnvelope {
                payload: payload.clone(),
                content_type: None,
            }),
        );
        let EnvelopePayload::Native(native) = envelope.payload else {
            panic!("expected native payload");
        };
        assert_eq!(native.payload.as_ptr(), payload.as_ptr());
    }

    #[test]
    fn chat_request_preserves_passthrough_fields() {
        let body = serde_json::json!({
            "model": "echo",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}],
            "temperature": 0.2,
            "tools": [{"type": "function"}]
        });
        let request: ChatRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(request.model.as_deref(), Some("echo"));
        assert!(request.stream);
        assert_eq!(request.messages[0].role, "user");
        assert_eq!(request.extra["temperature"], 0.2);

        let roundtrip = serde_json::to_value(&request).unwrap();
        assert_eq!(roundtrip["tools"], body["tools"]);
        assert_eq!(roundtrip["messages"][0]["content"], "hi");
    }

    #[test]
    fn registry_is_closed_and_detects_in_order() {
        let mut registry = CodecRegistry::new();
        assert!(registry.register(Box::new(NativeCodec)));
        assert!(!registry.register(Box::new(NativeCodec)));
        assert_eq!(registry.len(), 1);
        assert!(!registry.is_empty());

        let headers = ProtocolHeaders::default();
        let detected = registry
            .detect("/v2/models/echo/infer", &headers, b"{}")
            .expect("native codec detects /v2");
        assert_eq!(detected.protocol(), ClientProtocol::Native);
        assert!(registry.detect("/health", &headers, b"").is_none());

        let codec = registry.get(ClientProtocol::Native).expect("registered");
        let envelope = codec
            .decode(Bytes::from_static(b"{}"), meta(ClientProtocol::Native))
            .unwrap();
        assert_eq!(envelope.schema_version, IR_SCHEMA_VERSION);
        assert_eq!(codec.routes()[0].path, "/v2/models/:model/infer");

        let error = codec.encode_error(canonical("bad body"));
        assert_eq!(error.status, 400);
        assert!(matches!(codec.stream_frames().end(), ProtocolFrame::End));
    }
}
