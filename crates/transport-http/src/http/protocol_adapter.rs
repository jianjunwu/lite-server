//! HTTP transport adapter for neutral codec responses.
//!
//! Codecs never see `axum`: they return [`ProtocolResponse`],
//! [`ProtocolErrorResponse`], and [`ProtocolFrame`] values. This module is the
//! only place that turns those into HTTP responses, so protocol code stays
//! transport-free and one codec can serve several transports.
//!
//! Header handling mirrors the legacy response path: worker-authored headers
//! are injected except for hop-by-hop / library-managed names, and the content
//! type is set explicitly from the codec's `media_type`.

use axum::body::Body;
use axum::extract::ws::Message;
use axum::http::{header, HeaderName, HeaderValue, StatusCode};
use axum::response::sse::Event;
use axum::response::{IntoResponse, Response};
use serde_json::{json, Value};

use crate::application::ir::{
    ClientProtocol, ProtocolBody, ProtocolErrorResponse, ProtocolFrame, ProtocolHeaders,
    ProtocolResponse,
};
use crate::proto::liteserver as pb;
use crate::streaming::lpm;
use bytes::Bytes;

/// Render a neutral codec response as an HTTP response.
pub(crate) fn render_protocol_response(response: ProtocolResponse) -> Response {
    let status = StatusCode::from_u16(response.status).unwrap_or_else(|_| {
        tracing::error!(
            status = response.status,
            "worker response carried an unrepresentable status; rendering 500"
        );
        StatusCode::INTERNAL_SERVER_ERROR
    });
    // The content type is authoritative in one place: a single `content-type`
    // header here means JSON and raw bodies cannot end up with duplicates.
    // An invalid worker-authored media type is dropped rather than poisoning
    // the response builder; the body's own media type is the fallback.
    let body_media_type: Option<&str> = match &response.body {
        ProtocolBody::Bytes { media_type, .. } => media_type.as_deref(),
        ProtocolBody::Json(_) => Some("application/json"),
        ProtocolBody::Empty => None,
    };
    let content_type = validated_media_type(response.media_type.as_deref())
        .or_else(|| validated_media_type(body_media_type));
    let builder = apply_headers(Response::builder().status(status), &response.headers);
    let builder = match content_type {
        Some(media_type) => builder.header(header::CONTENT_TYPE, media_type),
        None => builder,
    };
    finish(builder, response.body)
}

/// Validate a media type into a header value. Worker-authored media types are
/// untrusted: an invalid one is logged and dropped instead of arming the
/// response builder's sticky error.
fn validated_media_type(media_type: Option<&str>) -> Option<HeaderValue> {
    let media_type = media_type?;
    match HeaderValue::from_str(media_type) {
        Ok(value) => Some(value),
        Err(error) => {
            tracing::warn!(%error, media_type, "dropping invalid response media type");
            None
        }
    }
}

/// Render one codec stream frame as an SSE event.
///
/// Native and OpenAI end with `data: [DONE]`; KServe/Triton generate closes
/// the connection with no terminal marker. Start frames carry response
/// metadata and are consumed by the transport before the body begins.
pub(crate) fn render_sse_frame(protocol: ClientProtocol, frame: ProtocolFrame) -> Option<Event> {
    match frame {
        ProtocolFrame::Start(_) => None,
        ProtocolFrame::Chunk(bytes) => Some(Event::default().data(String::from_utf8_lossy(&bytes))),
        ProtocolFrame::End => match protocol {
            ClientProtocol::Kserve => None,
            ClientProtocol::Native | ClientProtocol::OpenAi => {
                Some(Event::default().data("[DONE]"))
            }
        },
        ProtocolFrame::Error(error) => match error.body {
            ProtocolBody::Json(value) => Some(Event::default().data(value.to_string())),
            ProtocolBody::Bytes { bytes, .. } => {
                Some(Event::default().data(String::from_utf8_lossy(&bytes)))
            }
            ProtocolBody::Empty => None,
        },
    }
}

/// Build an SSE in-band error event in the protocol's shape.
///
/// `structured` is the worker's already-structured error object (OpenAI/legacy
/// `HTTPException`); otherwise the message is wrapped. OpenAI nests the
/// message under `error.message`; native/KServe use a flat error value.
pub(crate) fn sse_error_value(
    protocol: ClientProtocol,
    structured: Option<Value>,
    message: &str,
) -> Value {
    match structured {
        Some(error) => json!({ "error": error }),
        None => match protocol {
            ClientProtocol::OpenAi => json!({ "error": { "message": message } }),
            ClientProtocol::Native | ClientProtocol::Kserve => json!({ "error": message }),
        },
    }
}

/// Build the in-band SSE error event from [`sse_error_value`].
// The codec's render signature is fallible for the transport's benefit; this
// frame carries static JSON and always renders.
#[allow(clippy::expect_used)]
pub(crate) fn sse_error_event(
    protocol: ClientProtocol,
    structured: Option<Value>,
    message: &str,
) -> Event {
    let frame = ProtocolFrame::Error(ProtocolErrorResponse {
        status: 200,
        headers: ProtocolHeaders::default(),
        body: ProtocolBody::Json(sse_error_value(protocol, structured, message)),
    });
    render_sse_frame(protocol, frame).expect("error frames always render")
}

/// Render one codec stream frame as a WebSocket message.
///
/// The codec owns the neutral frame (chunk/end/error); this adapter only
/// chooses the WS wire representation. Worker chunks are opaque bytes, so a
/// chunk frame goes out as a Binary message (no UTF-8 validation on the hot
/// path); WS has no `[DONE]` sentinel, so the native end contract is one
/// `{"done":true}` text frame.
pub(crate) fn render_ws_frame(_protocol: ClientProtocol, frame: ProtocolFrame) -> Option<Message> {
    match frame {
        ProtocolFrame::Start(_) => None,
        ProtocolFrame::Chunk(bytes) => Some(Message::Binary(bytes)),
        ProtocolFrame::End => Some(Message::text(json!({"done": true}).to_string())),
        ProtocolFrame::Error(error) => match error.body {
            ProtocolBody::Json(value) => Some(Message::text(value.to_string())),
            ProtocolBody::Bytes { bytes, .. } => {
                Some(Message::text(String::from_utf8_lossy(&bytes).into_owned()))
            }
            ProtocolBody::Empty => None,
        },
    }
}

/// Build an in-band WS error message in the protocol's shape.
#[allow(clippy::expect_used)]
pub(crate) fn ws_error_frame(
    protocol: ClientProtocol,
    structured: Option<Value>,
    message: &str,
) -> Message {
    let frame = ProtocolFrame::Error(ProtocolErrorResponse {
        status: 200,
        headers: ProtocolHeaders::default(),
        body: ProtocolBody::Json(sse_error_value(protocol, structured, message)),
    });
    render_ws_frame(protocol, frame).expect("error frames always render")
}

/// Build the coded WS error frame (`{"error":{"code","message"}}`) used when
/// the transport closes the connection with a close code.
pub(crate) fn ws_coded_error_frame(code: &str, message: &str) -> Message {
    Message::text(json!({"error": {"code": code, "message": message}}).to_string())
}

/// Render one codec stream frame as an LPM/BidiChunk response frame.
///
/// The h2 bidi transport carries the native protocol. The codec still owns
/// the neutral chunk/end frames; this adapter only writes the LPM envelope
/// (stream id + protobuf payload) the client decodes.
pub(crate) fn render_h2_frame(
    _protocol: ClientProtocol,
    stream_id: &str,
    frame: ProtocolFrame,
) -> Option<Bytes> {
    match frame {
        ProtocolFrame::Start(_) => None,
        ProtocolFrame::Chunk(bytes) => Some(lpm::encode_frame(&pb::BidiChunk {
            stream_id: stream_id.to_string(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData { data: bytes })),
        })),
        ProtocolFrame::End => Some(lpm::encode_frame(&pb::BidiChunk {
            stream_id: stream_id.to_string(),
            payload: Some(pb::bidi_chunk::Payload::Close(pb::BidiClose {})),
        })),
        // Codec error frames carry the already-rendered protocol body; the
        // h2 bidi contract has its own message/error_type fields, so callers
        // build those through [`h2_error_frame`] instead.
        ProtocolFrame::Error(_) => None,
    }
}

/// Build the terminal in-band h2 bidi error frame.
pub(crate) fn h2_error_frame(stream_id: &str, message: &str, error_type: &str) -> Bytes {
    lpm::encode_frame(&pb::BidiChunk {
        stream_id: stream_id.to_string(),
        payload: Some(pb::bidi_chunk::Payload::Error(pb::BidiError {
            message: message.to_string(),
            error_type: error_type.to_string(),
        })),
    })
}

fn apply_headers(
    mut builder: axum::http::response::Builder,
    headers: &ProtocolHeaders,
) -> axum::http::response::Builder {
    for (name, value) in headers.iter() {
        if crate::protocol::BLOCKED_RESPONSE_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            continue;
        }
        // Worker header names/values are untrusted input. Validating here keeps
        // one bad entry from turning a valid success into a builder error.
        let header_name = match HeaderName::from_bytes(name.as_bytes()) {
            Ok(name) => name,
            Err(error) => {
                tracing::warn!(%error, header = name, "dropping invalid response header name");
                continue;
            }
        };
        let header_value = match HeaderValue::from_str(value) {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(
                    %error,
                    header = %header_name,
                    "dropping invalid response header value"
                );
                continue;
            }
        };
        builder = builder.header(header_name, header_value);
    }
    builder
}

fn finish(builder: axum::http::response::Builder, body: ProtocolBody) -> Response {
    // Content type is resolved by the caller; never add it here.
    let (builder, body) = match body {
        ProtocolBody::Empty => (builder, Body::empty()),
        ProtocolBody::Bytes { bytes, .. } => (builder, Body::from(bytes)),
        ProtocolBody::Json(value) => (
            builder,
            Body::from(serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec())),
        ),
    };
    builder.body(body).unwrap_or_else(|error| {
        // Residual builder failures are server-side: report 500 rather than
        // masking them behind a 200 "internal error" body.
        tracing::error!(%error, "failed to build worker response; rendering 500");
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::ir::ProtocolBody;
    use axum::body::to_bytes;
    use bytes::Bytes;

    async fn body_bytes(response: Response) -> Vec<u8> {
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec()
    }

    #[tokio::test]
    async fn json_body_is_compact_and_sorted() {
        let mut response = ProtocolResponse::new(
            201,
            ProtocolBody::Json(serde_json::json!({"output": 42, "input": 21})),
        );
        response.media_type = Some("application/json; charset=utf-8".to_string());
        let rendered = render_protocol_response(response);

        assert_eq!(rendered.status(), StatusCode::CREATED);
        assert_eq!(
            rendered.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json; charset=utf-8"
        );
        assert_eq!(body_bytes(rendered).await, br#"{"input":21,"output":42}"#);
    }

    #[tokio::test]
    async fn raw_body_is_forwarded_verbatim() {
        let response = ProtocolResponse {
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: None,
            body: ProtocolBody::Bytes {
                bytes: Bytes::from_static(&[0xff, 0x00]),
                media_type: Some("application/octet-stream".to_string()),
            },
        };
        let rendered = render_protocol_response(response);
        assert_eq!(
            rendered.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/octet-stream"
        );
        assert_eq!(body_bytes(rendered).await, vec![0xff, 0x00]);
    }

    #[test]
    fn sse_terminal_marker_depends_on_protocol() {
        assert!(render_sse_frame(ClientProtocol::Native, ProtocolFrame::End).is_some());
        assert!(render_sse_frame(ClientProtocol::OpenAi, ProtocolFrame::End).is_some());
        assert!(render_sse_frame(ClientProtocol::Kserve, ProtocolFrame::End).is_none());

        let chunk = ProtocolFrame::Chunk(bytes::Bytes::from_static(b"{\"x\":1}"));
        assert!(render_sse_frame(ClientProtocol::Kserve, chunk).is_some());
    }

    #[test]
    fn sse_error_shape_depends_on_protocol() {
        // The Event is opaque here; the shape is asserted through the same
        // JSON builder the handler uses.
        let native = sse_error_value(ClientProtocol::Native, None, "boom");
        assert_eq!(native, serde_json::json!({"error": "boom"}));
        let kserve = sse_error_value(ClientProtocol::Kserve, None, "boom");
        assert_eq!(kserve, serde_json::json!({"error": "boom"}));
        let openai = sse_error_value(ClientProtocol::OpenAi, None, "boom");
        assert_eq!(openai, serde_json::json!({"error": {"message": "boom"}}));

        let structured = serde_json::json!({"type": "invalid_request_error", "message": "bad"});
        assert_eq!(
            sse_error_value(ClientProtocol::OpenAi, Some(structured.clone()), "ignored"),
            serde_json::json!({"error": structured})
        );
    }

    #[tokio::test]
    async fn response_media_type_is_written_once() {
        let mut response =
            ProtocolResponse::new(200, ProtocolBody::Json(serde_json::json!({"output": 1})));
        response.media_type = Some("application/json; charset=utf-8".to_string());
        let rendered = render_protocol_response(response);

        let values: Vec<_> = rendered
            .headers()
            .get_all(header::CONTENT_TYPE)
            .iter()
            .collect();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0], "application/json; charset=utf-8");
    }

    #[tokio::test]
    async fn body_media_type_is_written_once_without_response_media_type() {
        let response = ProtocolResponse {
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: None,
            body: ProtocolBody::Bytes {
                bytes: Bytes::from_static(b"raw"),
                media_type: Some("application/octet-stream".to_string()),
            },
        };
        let rendered = render_protocol_response(response);

        let values: Vec<_> = rendered
            .headers()
            .get_all(header::CONTENT_TYPE)
            .iter()
            .collect();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0], "application/octet-stream");
    }

    #[tokio::test]
    async fn json_defaults_to_one_application_json_header() {
        let response =
            ProtocolResponse::new(200, ProtocolBody::Json(serde_json::json!({"output": 1})));
        let rendered = render_protocol_response(response);

        let values: Vec<_> = rendered
            .headers()
            .get_all(header::CONTENT_TYPE)
            .iter()
            .collect();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0], "application/json");
    }

    #[tokio::test]
    async fn response_media_type_wins_over_body_media_type_without_duplicating() {
        let mut response = ProtocolResponse::new(
            200,
            ProtocolBody::Bytes {
                bytes: Bytes::from_static(b"raw"),
                media_type: Some("application/octet-stream".to_string()),
            },
        );
        response.media_type = Some("application/octet-stream".to_string());
        let rendered = render_protocol_response(response);

        let values: Vec<_> = rendered
            .headers()
            .get_all(header::CONTENT_TYPE)
            .iter()
            .collect();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0], "application/octet-stream");
    }

    #[tokio::test]
    async fn invalid_worker_headers_are_dropped_and_the_body_survives() {
        let mut headers = ProtocolHeaders::default();
        headers.insert("x-bad-value", "value\r\nx-injected: evil");
        headers.insert("bad header name", "x");
        headers.insert("x-good", "kept");
        let response = ProtocolResponse {
            status: 200,
            headers,
            media_type: None,
            body: ProtocolBody::Json(serde_json::json!({"output": 1})),
        };
        let rendered = render_protocol_response(response);

        assert_eq!(rendered.status(), StatusCode::OK);
        assert!(rendered.headers().get("x-bad-value").is_none());
        assert!(rendered.headers().get("bad header name").is_none());
        assert_eq!(rendered.headers().get("x-good").unwrap(), "kept");
        assert_eq!(body_bytes(rendered).await, br#"{"output":1}"#);
    }

    #[tokio::test]
    async fn invalid_media_type_does_not_poison_a_valid_response() {
        let mut response =
            ProtocolResponse::new(200, ProtocolBody::Json(serde_json::json!({"output": 1})));
        response.media_type = Some("application/json\r\nx-injected: evil".to_string());
        let rendered = render_protocol_response(response);

        assert_eq!(rendered.status(), StatusCode::OK);
        // The invalid response media type is dropped in favor of the body's
        // own valid default, and the body renders intact.
        assert_eq!(
            rendered.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        assert_eq!(body_bytes(rendered).await, br#"{"output":1}"#);
    }

    #[tokio::test]
    async fn unrepresentable_status_maps_to_internal_server_error() {
        // `http::StatusCode` accepts 100..=999, so go outside that window to
        // represent a worker status that cannot be rendered.
        let response =
            ProtocolResponse::new(1000, ProtocolBody::Json(serde_json::json!({"error": true})));
        let rendered = render_protocol_response(response);

        assert_eq!(rendered.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn blocked_headers_are_not_injected() {
        let mut headers = ProtocolHeaders::default();
        headers.insert("content-type", "text/plain");
        headers.insert("x-worker", "1");
        let response = ProtocolResponse {
            status: 200,
            headers,
            media_type: Some("application/json".to_string()),
            body: ProtocolBody::Empty,
        };
        let rendered = render_protocol_response(response);
        assert_eq!(
            rendered.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        assert_eq!(rendered.headers().get("x-worker").unwrap(), "1");
    }

    fn ws_text(message: Message) -> String {
        match message {
            Message::Text(text) => text.to_string(),
            other => panic!("expected a text frame, got {other:?}"),
        }
    }

    #[test]
    fn ws_chunk_is_opaque_binary() {
        let frame = ProtocolFrame::Chunk(Bytes::from_static(b"\xff\x00"));
        match render_ws_frame(ClientProtocol::Native, frame) {
            Some(Message::Binary(bytes)) => assert_eq!(bytes, vec![0xff, 0x00]),
            other => panic!("expected a binary frame, got {other:?}"),
        }
        assert!(render_ws_frame(
            ClientProtocol::Native,
            ProtocolFrame::Start(crate::application::ir::ProtocolStart {
                status: 200,
                headers: ProtocolHeaders::default(),
                media_type: None,
            })
        )
        .is_none());
    }

    #[test]
    fn ws_end_uses_the_done_sentinel() {
        let message = render_ws_frame(ClientProtocol::Native, ProtocolFrame::End).unwrap();
        assert_eq!(ws_text(message), r#"{"done":true}"#);
    }

    #[test]
    fn ws_error_shape_depends_on_protocol() {
        let native = ws_error_frame(ClientProtocol::Native, None, "boom");
        assert_eq!(ws_text(native), r#"{"error":"boom"}"#);

        let structured = serde_json::json!({"type": "invalid_request_error", "message": "bad"});
        let native = ws_error_frame(ClientProtocol::Native, Some(structured.clone()), "ignored");
        assert_eq!(ws_text(native), format!(r#"{{"error":{structured}}}"#));

        let openai = ws_error_frame(ClientProtocol::OpenAi, None, "boom");
        assert_eq!(ws_text(openai), r#"{"error":{"message":"boom"}}"#);
    }

    #[test]
    fn ws_coded_error_is_stable() {
        let message = ws_coded_error_frame("model_not_found", "no such model");
        assert_eq!(
            ws_text(message),
            r#"{"error":{"code":"model_not_found","message":"no such model"}}"#
        );
    }

    fn decode_h2(frame: Bytes) -> pb::BidiChunk {
        let mut buf = bytes::BytesMut::from(frame.as_ref());
        lpm::try_decode_frame(&mut buf)
            .expect("frame decodes")
            .expect("one complete frame")
    }

    #[test]
    fn h2_chunk_is_a_data_frame() {
        let frame = render_h2_frame(
            ClientProtocol::Native,
            "s1",
            ProtocolFrame::Chunk(Bytes::from_static(b"hi")),
        )
        .expect("chunk renders");
        let chunk = decode_h2(frame);
        assert_eq!(chunk.stream_id, "s1");
        match chunk.payload {
            Some(pb::bidi_chunk::Payload::Data(data)) => {
                assert_eq!(data.data, Bytes::from_static(b"hi"));
            }
            other => panic!("expected a data frame, got {other:?}"),
        }
        assert!(render_h2_frame(
            ClientProtocol::Native,
            "s1",
            ProtocolFrame::Start(crate::application::ir::ProtocolStart {
                status: 200,
                headers: ProtocolHeaders::default(),
                media_type: None,
            })
        )
        .is_none());
    }

    #[test]
    fn h2_end_is_a_close_frame() {
        let frame =
            render_h2_frame(ClientProtocol::Native, "s1", ProtocolFrame::End).expect("end renders");
        let chunk = decode_h2(frame);
        assert_eq!(chunk.stream_id, "s1");
        assert!(matches!(
            chunk.payload,
            Some(pb::bidi_chunk::Payload::Close(_))
        ));
    }

    #[test]
    fn h2_error_carries_message_and_type() {
        let chunk = decode_h2(h2_error_frame("s1", "boom", "server_error"));
        assert_eq!(chunk.stream_id, "s1");
        match chunk.payload {
            Some(pb::bidi_chunk::Payload::Error(error)) => {
                assert_eq!(error.message, "boom");
                assert_eq!(error.error_type, "server_error");
            }
            other => panic!("expected an error frame, got {other:?}"),
        }
    }
}
