//! Scripted worker handshakes and response frames.
//!
//! Contract tests can drive the core's worker-facing types without spawning a
//! process or opening a socket: build the handshake JSON and the protobuf
//! frames the worker would emit.

use lite_server_worker::pb::liteserver as pb;
use serde_json::Value;
use worker_protocol::{
    BackendKind, CapabilitySet, MetricSpec, RouteDecl, WorkerHandshakeV2, WorkerMetadata,
};

/// Builder for a v2 worker handshake line.
#[derive(Debug, Clone)]
pub struct ScriptedHandshake {
    pub status: String,
    pub worker_id: u32,
    pub message: Option<String>,
    pub capabilities: CapabilitySet,
    pub metadata: WorkerMetadata,
    pub metric_specs: Option<Vec<MetricSpec>>,
    pub custom_routes: Vec<RouteDecl>,
}

impl Default for ScriptedHandshake {
    fn default() -> Self {
        Self {
            status: "ready".to_string(),
            worker_id: 0,
            message: None,
            capabilities: CapabilitySet::none(),
            metadata: WorkerMetadata::default(),
            metric_specs: None,
            custom_routes: Vec::new(),
        }
    }
}

impl ScriptedHandshake {
    /// A ready handshake with unary + native protocol capabilities.
    #[must_use]
    pub fn ready(worker_id: u32) -> Self {
        let mut capabilities = CapabilitySet::none();
        capabilities.unary = true;
        capabilities.protocols.native = true;
        Self {
            worker_id,
            capabilities,
            ..Self::default()
        }
    }

    /// A failure handshake.
    #[must_use]
    pub fn failed(worker_id: u32, message: impl Into<String>) -> Self {
        Self {
            status: "error".to_string(),
            worker_id,
            message: Some(message.into()),
            ..Self::default()
        }
    }

    #[must_use]
    pub fn with_capabilities(mut self, capabilities: CapabilitySet) -> Self {
        self.capabilities = capabilities;
        self
    }

    #[must_use]
    pub fn with_routes(mut self, routes: Vec<RouteDecl>) -> Self {
        self.custom_routes = routes;
        self
    }

    /// The JSON line the worker writes before serving.
    ///
    /// # Errors
    ///
    /// Returns a serialization error if a field cannot be encoded; every field
    /// here is plain data, so this only fails on a broken custom type.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&WorkerHandshakeV2 {
            protocol_version: worker_protocol::WORKER_PROTOCOL_VERSION_V3,
            backend_kind: BackendKind::Rust,
            status: self.status.clone(),
            worker_id: self.worker_id,
            message: self.message.clone(),
            capabilities: self.capabilities,
            metadata: self.metadata.clone(),
            metric_specs: self.metric_specs.clone(),
            custom_routes: self.custom_routes.clone(),
        })
    }
}

/// A unary response with an `Ok` status and JSON body.
#[must_use]
pub fn unary_json(uid: &str, body: &Value) -> pb::Response {
    pb::Response {
        uid: uid.to_string(),
        payload: Some(pb::response::Payload::Single(pb::SingleResponse {
            error_origin: None,
            data: serde_json::to_vec(body)
                .map(bytes::Bytes::from)
                .unwrap_or_default(),
            status_code: 200,
            media_type: "application/json".to_string(),
            headers: std::collections::HashMap::new(),
            status: Some(pb::Status {
                code: "Ok".to_string(),
                message: String::new(),
            }),
        })),
        ..Default::default()
    }
}

/// A unary response carrying an error status and HTTP code.
#[must_use]
pub fn unary_error(uid: &str, http_status: u16, message: &str) -> pb::Response {
    pb::Response {
        uid: uid.to_string(),
        payload: Some(pb::response::Payload::Single(pb::SingleResponse {
            error_origin: None,
            data: bytes::Bytes::from(
                serde_json::to_vec(&serde_json::json!({
                    "error": {"message": message}
                }))
                .unwrap_or_default(),
            ),
            status_code: i32::from(http_status),
            media_type: "application/json".to_string(),
            headers: std::collections::HashMap::new(),
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: http_status.to_string(),
            }),
        })),
        ..Default::default()
    }
}

/// The `Start` frame of a streaming response.
#[must_use]
pub fn stream_start(stream_id: &str, media_type: &str) -> pb::StreamResponse {
    pb::StreamResponse {
        stream_id: stream_id.to_string(),
        payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
            status_code: 200,
            media_type: media_type.to_string(),
            headers: std::collections::HashMap::new(),
        })),
    }
}

/// One `Chunk` frame of a streaming response.
#[must_use]
pub fn stream_chunk(stream_id: &str, bytes: impl Into<bytes::Bytes>) -> pb::StreamResponse {
    pb::StreamResponse {
        stream_id: stream_id.to_string(),
        payload: Some(pb::stream_response::Payload::Chunk(
            pb::StreamChunkResponse {
                data: bytes.into(),
                is_final: false,
            },
        )),
    }
}

/// The terminal `Done` frame of a streaming response.
#[must_use]
pub fn stream_done(stream_id: &str) -> pb::StreamResponse {
    pb::StreamResponse {
        stream_id: stream_id.to_string(),
        payload: Some(pb::stream_response::Payload::Done(pb::StreamDone::default())),
    }
}

/// A terminal `Error` frame of a streaming response.
#[must_use]
pub fn stream_error(stream_id: &str, message: &str) -> pb::StreamResponse {
    pb::StreamResponse {
        stream_id: stream_id.to_string(),
        payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
            message: message.to_string(),
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_handshake_advertises_unary_and_native() {
        let line = ScriptedHandshake::ready(3).to_json().expect("json");
        let value: Value = serde_json::from_str(&line).expect("parse");
        assert_eq!(value["worker_id"], 3);
        assert_eq!(value["status"], "ready");
        assert_eq!(value["capabilities"]["unary"], true);
        assert_eq!(value["capabilities"]["protocols"]["native"], true);
    }

    #[test]
    fn failed_handshake_carries_the_message() {
        let line = ScriptedHandshake::failed(1, "boom")
            .to_json()
            .expect("json");
        let value: Value = serde_json::from_str(&line).expect("parse");
        assert_eq!(value["status"], "error");
        assert_eq!(value["message"], "boom");
    }

    #[test]
    fn unary_and_stream_frames_have_the_expected_shapes() {
        let response = unary_json("u1", &serde_json::json!({"output": 1}));
        match response.payload {
            Some(pb::response::Payload::Single(single)) => {
                assert_eq!(single.status_code, 200);
                assert_eq!(single.status.expect("status").code, "Ok");
            }
            other => panic!("expected Single, got {other:?}"),
        }

        let start = stream_start("s1", "text/event-stream");
        assert!(matches!(
            start.payload,
            Some(pb::stream_response::Payload::Start(_))
        ));
        let chunk = stream_chunk("s1", "hello");
        assert!(matches!(
            chunk.payload,
            Some(pb::stream_response::Payload::Chunk(_))
        ));
        let done = stream_done("s1");
        assert!(matches!(
            done.payload,
            Some(pb::stream_response::Payload::Done(_))
        ));
        let error = stream_error("s1", "boom");
        assert!(matches!(
            error.payload,
            Some(pb::stream_response::Payload::Error(_))
        ));
    }
}
