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
use axum::http::{header, StatusCode};
use axum::response::sse::Event;
use axum::response::{IntoResponse, Response};
use serde_json::{json, Value};

use crate::application::ir::{
    ClientProtocol, ProtocolBody, ProtocolErrorResponse, ProtocolFrame, ProtocolHeaders,
    ProtocolResponse,
};

/// Render a neutral codec response as an HTTP response.
pub(crate) fn render_protocol_response(response: ProtocolResponse) -> Response {
    let status = StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK);
    let builder = apply_headers(Response::builder().status(status), &response.headers);
    let builder = match &response.media_type {
        Some(media_type) => builder.header(header::CONTENT_TYPE, media_type),
        None => builder,
    };
    finish(builder, response.body, StatusCode::OK)
}

/// Render one codec stream frame as an SSE event.
///
/// Native and OpenAI end with `data: [DONE]`; KServe/Triton generate closes
/// the connection with no terminal marker (D9). Start frames carry response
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

fn apply_headers(
    mut builder: axum::http::response::Builder,
    headers: &ProtocolHeaders,
) -> axum::http::response::Builder {
    for (name, value) in headers.iter() {
        if crate::protocol::BLOCKED_RESPONSE_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            continue;
        }
        builder = builder.header(name, value);
    }
    builder
}

fn finish(
    builder: axum::http::response::Builder,
    body: ProtocolBody,
    fallback_status: StatusCode,
) -> Response {
    let (builder, body) = match body {
        ProtocolBody::Empty => (builder, Body::empty()),
        ProtocolBody::Bytes { bytes, media_type } => {
            let builder = match media_type {
                Some(media_type) => builder.header(header::CONTENT_TYPE, media_type),
                None => builder,
            };
            (builder, Body::from(bytes))
        }
        ProtocolBody::Json(value) => (
            builder.header(header::CONTENT_TYPE, "application/json"),
            Body::from(serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec())),
        ),
    };
    builder
        .body(body)
        .unwrap_or_else(|_| (fallback_status, "internal error").into_response())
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
}
