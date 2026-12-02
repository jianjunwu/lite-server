//! Native client-protocol codec (LiteServer JSON/raw surface).
//!
//! Native keeps the request payload as `Bytes`; it never parses or copies the
//! body on the ingress side. Detection is the registry fallback: KServe claims
//! its header/envelope shapes and OpenAI claims `/v1/*`, everything else is
//! native.

use bytes::Bytes;
use client_protocol::CanonicalError;
use client_protocol::CapabilitySet;
use client_protocol::ProtocolCodec;
use client_protocol::{
    ClientProtocol, EnvelopeMeta, EnvelopePayload, InferEnvelope, InferOutput, NativeEnvelope,
    OutputBody, OutputPayload, ProtocolBody, ProtocolErrorResponse, ProtocolFrame, ProtocolHeaders,
    ProtocolResponse, ProtocolStart, RouteSpec, StreamCodec,
};

/// The single native codec instance; it is stateless.
pub static NATIVE_CODEC: NativeCodec = NativeCodec;

/// Native JSON/raw codec.
#[derive(Debug, Default, Clone, Copy)]
pub struct NativeCodec;

impl ProtocolCodec for NativeCodec {
    fn protocol(&self) -> ClientProtocol {
        ClientProtocol::Native
    }

    fn detect(&self, path: &str, headers: &ProtocolHeaders, body: &[u8]) -> Option<ClientProtocol> {
        // Stronger signals belong to the KServe/OpenAI codecs registered
        // before this one; the native codec is the fallback for everything
        // else.
        if path.starts_with("/v1/") {
            return None;
        }
        if headers.get("inference-header-content-length").is_some() {
            return None;
        }
        // Keep the standalone fallback honest even though the registry checks
        // the KServe codec first: this probe lets the native codec decline a
        // KServe envelope when used on its own.
        if looks_like_kserve(body) {
            return None;
        }
        Some(ClientProtocol::Native)
    }

    fn routes(&self) -> Vec<RouteSpec> {
        // LiteServer-native streaming surfaces (SSE events, WebSocket stream,
        // decoupled variants, h2 bidi). The KServe V2 dataplane paths
        // (infer/generate) are declared by the KServe codec; native requests
        // reach them through detection. Feature gates (streaming/sse/ws/bidi/
        // decoupled) are resolved by the transport's handler table.
        use client_protocol::{RouteHandler, RouteMethod};
        let route = |path: &str, method: RouteMethod, handler: RouteHandler| RouteSpec {
            path: path.to_string(),
            methods: vec![method],
            handler,
        };
        vec![
            route(
                "/v2/models/{model_name}/events",
                RouteMethod::Post,
                RouteHandler::SseInfer,
            ),
            route(
                "/v2/models/{model_name}/versions/{version}/events",
                RouteMethod::Post,
                RouteHandler::SseInferVersion,
            ),
            route(
                "/v2/models/{model_name}/decoupled",
                RouteMethod::Post,
                RouteHandler::SseDecoupled,
            ),
            route(
                "/v2/models/{model_name}/versions/{version}/decoupled",
                RouteMethod::Post,
                RouteHandler::SseDecoupledVersion,
            ),
            route(
                "/v2/models/{model_name}/stream",
                RouteMethod::Get,
                RouteHandler::WsStream,
            ),
            route(
                "/v2/models/{model_name}/versions/{version}/stream",
                RouteMethod::Get,
                RouteHandler::WsStreamVersion,
            ),
            route(
                "/v2/models/{model_name}/decoupled-stream",
                RouteMethod::Get,
                RouteHandler::WsDecoupled,
            ),
            route(
                "/v2/models/{model_name}/versions/{version}/decoupled-stream",
                RouteMethod::Get,
                RouteHandler::WsDecoupledVersion,
            ),
            route(
                "/v2/models/{model_name}/bidi",
                RouteMethod::Post,
                RouteHandler::H2Bidi,
            ),
            route(
                "/v2/models/{model_name}/versions/{version}/bidi",
                RouteMethod::Post,
                RouteHandler::H2BidiVersion,
            ),
        ]
    }

    fn decode(&self, body: Bytes, meta: EnvelopeMeta) -> Result<InferEnvelope, CanonicalError> {
        // A JSON (or missing) content type carries no explicit media type —
        // matching `RequestBody::content_type()`. Non-JSON bodies keep the
        // declared type for a worker-side raw path.
        let content_type = meta
            .headers
            .get("content-type")
            .filter(|value| !is_json_content_type(value))
            .map(str::to_string);
        Ok(InferEnvelope::new(
            meta,
            EnvelopePayload::Native(NativeEnvelope {
                payload: body,
                content_type,
            }),
        ))
    }

    fn encode(&self, output: InferOutput) -> ProtocolResponse {
        let (body, payload_media_type) = match output.payload {
            OutputPayload::Native(OutputBody::Bytes {
                bytes,
                content_type,
            }) => (
                ProtocolBody::Bytes {
                    bytes,
                    media_type: content_type.clone(),
                },
                content_type,
            ),
            OutputPayload::Native(OutputBody::Json(value)) => (ProtocolBody::Json(value), None),
            // A protocol mismatch is a programming error; render an empty
            // response rather than panicking on the request path.
            OutputPayload::Kserve(_)
            | OutputPayload::OpenAiChat(_)
            | OutputPayload::OpenAiCompletion(_)
            | OutputPayload::OpenAiEmbedding(_) => (ProtocolBody::Empty, None),
        };
        ProtocolResponse {
            status: output.status,
            headers: output.headers,
            media_type: output.media_type.or(payload_media_type),
            body,
        }
    }

    fn encode_error(&self, error: CanonicalError) -> ProtocolErrorResponse {
        let headers = error
            .headers
            .as_ref()
            .map(|headers| {
                ProtocolHeaders::new(
                    headers
                        .iter()
                        .map(|(name, value)| (name.clone(), value.clone())),
                )
            })
            .unwrap_or_default();
        ProtocolErrorResponse {
            status: error.status.as_u16(),
            headers,
            body: ProtocolBody::Json(client_protocol::openai_error_value(&error)),
        }
    }

    fn stream_frames(&self) -> &dyn StreamCodec {
        &NATIVE_STREAM_CODEC
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            unary: true,
            batch: true,
            stream: true,
            protocols: client_protocol::ProtocolCapabilities {
                native: true,
                kserve: false,
                openai: false,
            },
            ..CapabilitySet::none()
        }
    }
}

/// KServe envelope probe: a non-empty `inputs` array whose elements all carry
/// `name`/`shape`/`datatype`.
///
/// This is a local copy of the KServe codec's structural probe so the native
/// codec stays independent of the KServe crate; the registry still gives the
/// KServe codec detection precedence.
fn looks_like_kserve(body: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct EnvelopeProbe<'a> {
        #[serde(borrow, default)]
        inputs: Vec<EnvelopeInputProbe<'a>>,
    }

    #[derive(serde::Deserialize)]
    struct EnvelopeInputProbe<'a> {
        #[serde(borrow, default)]
        name: Option<&'a serde_json::value::RawValue>,
        #[serde(default)]
        shape: Option<&'a serde_json::value::RawValue>,
        #[serde(default)]
        datatype: Option<&'a serde_json::value::RawValue>,
    }

    impl EnvelopeInputProbe<'_> {
        fn is_complete(&self) -> bool {
            self.name.is_some() && self.shape.is_some() && self.datatype.is_some()
        }
    }

    let Ok(head) = serde_json::from_slice::<EnvelopeProbe>(body) else {
        return false;
    };
    !head.inputs.is_empty() && head.inputs.iter().all(EnvelopeInputProbe::is_complete)
}

/// Mirror of the core's JSON content-type rule: `application/json` and
/// `application/*+json`, case-insensitive, parameters ignored.
pub(crate) fn is_json_content_type(value: &str) -> bool {
    value
        .parse::<mime::Mime>()
        .map(|mime| {
            mime.type_() == mime::APPLICATION
                && (mime.subtype() == mime::JSON || mime.suffix() == Some(mime::JSON))
        })
        .unwrap_or(false)
}

/// Neutral native SSE framing: `data: <chunk>` with a terminal `[DONE]`.
pub static NATIVE_STREAM_CODEC: NativeStreamCodec = NativeStreamCodec;

#[derive(Debug, Default, Clone, Copy)]
pub struct NativeStreamCodec;

impl StreamCodec for NativeStreamCodec {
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
        ProtocolFrame::Error(ProtocolErrorResponse {
            status: error.status.as_u16(),
            headers: ProtocolHeaders::default(),
            body: ProtocolBody::Json(client_protocol::openai_error_value(&error)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use client_protocol::ErrorStatus;
    use client_protocol::OutputBody;

    fn canonical(status: u16, code: &str, message: &str) -> CanonicalError {
        CanonicalError {
            status: ErrorStatus::from_u16(status),
            error_type: "invalid_request_error".to_string(),
            code: Some(code.to_string()),
            message: message.to_string(),
            param: None,
            extra: None,
            headers: None,
            from_model: false,
            log_detail: message.to_string(),
        }
    }

    fn meta(headers: ProtocolHeaders) -> EnvelopeMeta {
        EnvelopeMeta {
            path: "/v2/models/echo/infer".to_string(),
            protocol: ClientProtocol::Native,
            model: Some("echo".to_string()),
            version: Some("1".to_string()),
            headers,
            ..EnvelopeMeta::default()
        }
    }

    #[test]
    fn decode_borrows_bytes_and_keeps_raw_media_type() {
        let mut headers = ProtocolHeaders::default();
        headers.insert("content-type", "application/octet-stream");
        let payload = Bytes::from_static(b"\x00\x01");
        let envelope = NativeCodec.decode(payload.clone(), meta(headers)).unwrap();
        let EnvelopePayload::Native(native) = envelope.payload else {
            panic!("expected native payload");
        };
        assert_eq!(
            native.content_type.as_deref(),
            Some("application/octet-stream")
        );
        // The codec takes `Bytes`, so the envelope is a view, not a copy.
        assert_eq!(native.payload.as_ptr(), payload.as_ptr());
    }

    #[test]
    fn decode_maps_json_content_type_to_none() {
        for header in [
            None,
            Some("application/json"),
            Some("application/vnd.x+json"),
        ] {
            let mut headers = ProtocolHeaders::default();
            if let Some(value) = header {
                headers.insert("content-type", value);
            }
            let envelope = NativeCodec
                .decode(Bytes::from_static(b"{}"), meta(headers))
                .unwrap();
            let EnvelopePayload::Native(native) = envelope.payload else {
                panic!("expected native payload");
            };
            assert_eq!(native.content_type, None, "header {header:?}");
        }
    }

    #[test]
    fn detect_is_the_fallback_but_yields_strong_signals() {
        assert_eq!(
            NativeCodec.detect("/v2/models/m/infer", &ProtocolHeaders::default(), b"{}"),
            Some(ClientProtocol::Native)
        );
        assert_eq!(
            NativeCodec.detect("/v1/chat/completions", &ProtocolHeaders::default(), b"{}"),
            None
        );

        let mut headers = ProtocolHeaders::default();
        headers.insert("inference-header-content-length", "2");
        assert_eq!(
            NativeCodec.detect("/v2/models/m/infer", &headers, b"{}"),
            None
        );

        let kserve_body = br#"{"inputs":[{"name":"x","shape":[1],"datatype":"FP32"}]}"#;
        assert_eq!(
            NativeCodec.detect(
                "/v2/models/m/infer",
                &ProtocolHeaders::default(),
                kserve_body
            ),
            None
        );
    }

    #[test]
    fn encode_json_is_byte_identical() {
        let output = InferOutput {
            meta: meta(ProtocolHeaders::default()),
            status: 201,
            headers: ProtocolHeaders::new([("x-worker".to_string(), "1".to_string())]),
            media_type: Some("application/json; charset=utf-8".to_string()),
            payload: OutputPayload::Native(OutputBody::Json(serde_json::json!({
                "output": 42,
                "input": 21
            }))),
        };
        let response = NativeCodec.encode(output);
        assert_eq!(response.status, 201);
        assert_eq!(
            response.media_type.as_deref(),
            Some("application/json; charset=utf-8")
        );
        assert_eq!(response.headers.get("x-worker"), Some("1"));
        let ProtocolBody::Json(value) = response.body else {
            panic!("expected JSON body");
        };
        // Sorted-key compact serialization, byte-identical to the legacy path.
        assert_eq!(
            serde_json::to_vec(&value).unwrap(),
            br#"{"input":21,"output":42}"#
        );
    }

    #[test]
    fn encode_raw_forwards_bytes_verbatim() {
        let bytes = Bytes::from_static(&[0xff, 0x00, 0x01]);
        let output = InferOutput {
            meta: meta(ProtocolHeaders::default()),
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: None,
            payload: OutputPayload::Native(OutputBody::Bytes {
                bytes: bytes.clone(),
                content_type: Some("application/octet-stream".to_string()),
            }),
        };
        let response = NativeCodec.encode(output);
        assert_eq!(
            response.media_type.as_deref(),
            Some("application/octet-stream")
        );
        let ProtocolBody::Bytes { bytes: encoded, .. } = response.body else {
            panic!("expected bytes body");
        };
        assert_eq!(encoded, bytes);
    }

    #[test]
    fn encode_error_matches_the_legacy_wire_body() {
        let error = canonical(400, "invalid_input", "input must not be null");
        let response = NativeCodec.encode_error(error);
        assert_eq!(response.status, 400);
        let ProtocolBody::Json(value) = response.body else {
            panic!("expected JSON error body");
        };
        assert_eq!(
            serde_json::to_vec(&value).unwrap(),
            br#"{"error":{"code":"invalid_input","message":"input must not be null","param":null,"type":"invalid_request_error"}}"#
        );
    }
}
