//! gRPC transport adapter for neutral codec values.
//!
//! Codecs never see `tonic`: they return [`ProtocolResponse`] and
//! [`ProtocolFrame`] values. This module is the one place that turns them into
//! the custom LiteServer protobuf surface (`InferResponse`, `StreamChunk`,
//! `BidiChunk`), so one codec serves both HTTP and gRPC.
//!
//! Error mapping deliberately stays in [`crate::grpc::error`]: 0.9.0 freezes
//! the 0.8 status/code mapping, and a worker stream error is mapped from its
//! structured body (model errors), not from a neutral HTTP status.

use crate::application::ir::{ProtocolBody, ProtocolFrame, ProtocolResponse};
use crate::proto::liteserver as pb;
use bytes::Bytes;
use std::collections::HashMap;

/// Convert a neutral codec response into a unary `InferResponse`.
///
/// `status`, `metrics`, and `status_code` are response-envelope facts the IR
/// does not model (they only exist on the custom service); the caller passes
/// them through unchanged so the gRPC wire stays byte-identical.
pub(crate) fn infer_response(
    response: ProtocolResponse,
    status: Option<pb::Status>,
    metrics: Option<pb::Metrics>,
    status_code: i32,
) -> pb::InferResponse {
    let headers: HashMap<String, String> = response
        .headers
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    pb::InferResponse {
        data: body_bytes(response.body),
        status,
        metrics,
        // The custom service applies the same hop-by-hop filter as HTTP; the
        // adapter owns it so codecs never see transport header rules.
        headers: super::metadata::response_headers_for_grpc(&headers),
        status_code,
    }
}

/// Serialize a neutral response body into the bytes a proto message carries.
pub(crate) fn body_bytes(body: ProtocolBody) -> Bytes {
    match body {
        ProtocolBody::Empty => Bytes::new(),
        ProtocolBody::Bytes { bytes, .. } => bytes,
        ProtocolBody::Json(value) => Bytes::from(serde_json::to_vec(&value).unwrap_or_default()),
    }
}

/// Convert one codec stream frame into a `StreamChunk` item.
///
/// `Start`/`End`/`Error` return `None`: the custom service has no frame for
/// them (a clean end closes the tonic stream, and errors are mapped by
/// `grpc::error`).
pub(crate) fn stream_chunk(frame: ProtocolFrame) -> Option<pb::StreamChunk> {
    match frame {
        ProtocolFrame::Chunk(bytes) => Some(pb::StreamChunk { data: bytes }),
        _ => None,
    }
}

/// Convert one codec stream frame into a bidirectional `BidiChunk`.
pub(crate) fn bidi_chunk(stream_id: &str, frame: ProtocolFrame) -> Option<pb::BidiChunk> {
    let chunk = match frame {
        ProtocolFrame::Chunk(bytes) => pb::BidiChunk {
            stream_id: stream_id.to_string(),
            payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData { data: bytes })),
        },
        ProtocolFrame::End => pb::BidiChunk {
            stream_id: stream_id.to_string(),
            payload: Some(pb::bidi_chunk::Payload::Close(pb::BidiClose {})),
        },
        ProtocolFrame::Start(_) | ProtocolFrame::Error(_) => return None,
    };
    Some(chunk)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::ir::{ProtocolHeaders, ProtocolStart};

    fn response(body: ProtocolBody) -> ProtocolResponse {
        ProtocolResponse {
            status: 201,
            headers: ProtocolHeaders::new([
                ("x-worker".to_string(), "1".to_string()),
                ("content-type".to_string(), "text/plain".to_string()),
            ]),
            media_type: None,
            body,
        }
    }

    #[test]
    fn bytes_body_is_forwarded_verbatim() {
        let mut response = response(ProtocolBody::Bytes {
            bytes: Bytes::from_static(b"\xff\x00"),
            media_type: None,
        });
        response.status = 201;
        let reply = infer_response(response, None, None, 201);
        assert_eq!(reply.data, Bytes::from_static(b"\xff\x00"));
        assert_eq!(reply.status_code, 201);
        // The hop-by-hop filter drops content-type but keeps worker headers.
        assert_eq!(reply.headers.get("x-worker").map(String::as_str), Some("1"));
        assert!(!reply.headers.contains_key("content-type"));
    }

    #[test]
    fn json_body_is_serialized_compactly() {
        let reply = infer_response(
            response(ProtocolBody::Json(serde_json::json!({"b": 2, "a": 1}))),
            None,
            None,
            0,
        );
        assert_eq!(reply.data, Bytes::from_static(br#"{"a":1,"b":2}"#));
        // status_code is an envelope fact: 0 must survive untouched.
        assert_eq!(reply.status_code, 0);
    }

    #[test]
    fn stream_chunk_only_renders_data_frames() {
        let chunk = stream_chunk(ProtocolFrame::Chunk(Bytes::from_static(b"hi")))
            .expect("chunk frame renders");
        assert_eq!(chunk.data, Bytes::from_static(b"hi"));
        assert!(stream_chunk(ProtocolFrame::End).is_none());
        assert!(stream_chunk(ProtocolFrame::Start(ProtocolStart {
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: None,
        }))
        .is_none());
    }

    #[test]
    fn bidi_chunk_renders_data_and_close() {
        let data = bidi_chunk("s1", ProtocolFrame::Chunk(Bytes::from_static(b"hi")))
            .expect("chunk frame renders");
        assert_eq!(data.stream_id, "s1");
        assert!(matches!(
            data.payload,
            Some(pb::bidi_chunk::Payload::Data(_))
        ));

        let close = bidi_chunk("s1", ProtocolFrame::End).expect("end renders");
        assert_eq!(close.stream_id, "s1");
        assert!(matches!(
            close.payload,
            Some(pb::bidi_chunk::Payload::Close(_))
        ));
    }
}
