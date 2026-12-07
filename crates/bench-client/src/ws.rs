//! WebSocket streaming target for unidirectional stream endpoints.
//!
//! The client sends one JSON text frame, then treats Binary frames as chunks
//! and Text frames as control messages: `{"done": true}` ends the stream and
//! `{"error": ...}` reports a stream error. A per-read idle timeout bounds
//! stalls, and a clean close before the terminal frame is tolerated as EOF.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokenizers::Tokenizer;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::Message;

use crate::runner::{now_ns, RequestError};
use crate::spec::{StreamModelType, StreamOptions, Target};
use crate::stream::{StreamRecord, StreamTarget};
use crate::targets::TargetError;

/// Control message decoded from a Text frame.
pub(crate) enum Control {
    /// Terminal `{"done": true}` frame.
    Done,
    /// Terminal `{"error": ...}` frame.
    Error(String),
}

/// Sends one JSON text frame per request and measures the Binary reply stream.
pub struct WsTarget {
    url: String,
    headers: Vec<(HeaderName, HeaderValue)>,
    connect_timeout_ms: u64,
    cancel_after: Option<u64>,
    read_delay_ms: Option<u64>,
    read_timeout_ms: u64,
    tokenizer: Option<Tokenizer>,
    text_field: Option<String>,
    capture_request_meta: bool,
}

impl WsTarget {
    /// Build a WebSocket target from the shared target and stream options.
    ///
    /// # Errors
    ///
    /// Returns [`TargetError::Build`] when a header is invalid or the
    /// configured tokenizer cannot be loaded.
    pub fn new(target: &Target, stream: &StreamOptions) -> Result<Self, TargetError> {
        let tokenizer = match &stream.tokenizer_path {
            Some(path) => Some(Tokenizer::from_file(path).map_err(|error| {
                TargetError::Build(format!(
                    "failed to load tokenizer {}: {error}",
                    path.display()
                ))
            })?),
            None => None,
        };

        let mut headers = Vec::with_capacity(target.headers.len());
        for (name, value) in &target.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                TargetError::Build(format!("invalid header name {name:?}: {error}"))
            })?;
            let value = HeaderValue::from_str(value).map_err(|error| {
                TargetError::Build(format!("invalid header value {value:?}: {error}"))
            })?;
            headers.push((name, value));
        }

        Ok(Self {
            url: target.url.clone(),
            headers,
            connect_timeout_ms: target.connect_timeout_ms,
            cancel_after: stream.cancel_after,
            read_delay_ms: stream.read_delay_ms,
            read_timeout_ms: target.read_timeout_ms,
            tokenizer,
            text_field: stream.text_field.clone(),
            capture_request_meta: stream.model_type == StreamModelType::Stt,
        })
    }

    /// Sum numeric metadata values for one chunk.
    fn accumulate_meta(&self, record: &mut StreamRecord, meta: &serde_json::Map<String, Value>) {
        for (key, value) in meta {
            if let Some(number) = value.as_f64() {
                *record.meta_totals.entry(key.clone()).or_insert(0.0) += number;
            }
        }
    }

    /// Count tokens for one chunk when the server did not report a count.
    fn count_tokens(
        &self,
        record: &mut StreamRecord,
        meta: &serde_json::Map<String, Value>,
    ) -> Result<(), RequestError> {
        let Some(tokenizer) = &self.tokenizer else {
            return Ok(());
        };
        // A server-reported count (even a non-numeric one) wins.
        if meta
            .get("token_count")
            .is_some_and(|value| !value.is_null())
        {
            return Ok(());
        }

        let text = match &self.text_field {
            Some(field) => meta.get(field).and_then(Value::as_str),
            None => match meta.get("text").and_then(Value::as_str) {
                Some(text) => Some(text),
                None => meta.get("token").and_then(Value::as_str),
            },
        };

        let count = match text {
            Some(text) if !text.is_empty() => tokenizer
                .encode(text, true)
                .map_err(|error| {
                    RequestError::Stream(format!("failed to encode chunk text: {error}"))
                })?
                .len(),
            // Missing or empty text counts zero tokens but still marks an
            // exact count, matching the Python counter.
            _ => 0,
        };
        *record
            .meta_totals
            .entry(String::from("token_count"))
            .or_insert(0.0) += count as f64;
        Ok(())
    }

    /// Apply a chunk's metadata to the accumulating totals.
    fn apply_meta(
        &self,
        record: &mut StreamRecord,
        meta: &serde_json::Map<String, Value>,
    ) -> Result<(), RequestError> {
        self.accumulate_meta(record, meta);
        self.count_tokens(record, meta)
    }
}

#[async_trait]
impl StreamTarget for WsTarget {
    async fn stream(&self, payload: &Value) -> Result<StreamRecord, RequestError> {
        let start_ns = now_ns();
        let mut record = StreamRecord::default();
        if self.capture_request_meta {
            if let Some(audio) = payload.get("audio_duration_ms").and_then(Value::as_f64) {
                let mut meta = BTreeMap::new();
                meta.insert(String::from("audio_duration_ms"), audio);
                record.request_meta = Some(meta);
            }
        }

        let mut request = self
            .url
            .as_str()
            .into_client_request()
            .map_err(|_error| RequestError::Connect)?;
        for (name, value) in &self.headers {
            request.headers_mut().insert(name.clone(), value.clone());
        }

        let connect = connect_async(request);
        let connect_timeout = Duration::from_millis(self.connect_timeout_ms);
        let mut socket = match tokio::time::timeout(connect_timeout, connect).await {
            Err(_) => return Err(RequestError::Timeout),
            Ok(Err(error)) => return Err(map_connect_error(error)),
            Ok(Ok((socket, _response))) => socket,
        };

        let text = serde_json::to_string(payload).map_err(|error| {
            RequestError::Unknown(format!("failed to serialize payload: {error}"))
        })?;
        socket
            .send(Message::Text(text))
            .await
            .map_err(|_error| RequestError::Transport)?;

        let idle = Duration::from_millis(self.read_timeout_ms);
        let mut previous_ns: Option<u64> = None;

        loop {
            let frame = match tokio::time::timeout(idle, socket.next()).await {
                Err(_) => return Err(RequestError::Timeout),
                Ok(None) => break,
                Ok(Some(Err(error))) => return Err(map_read_error(error)),
                Ok(Some(Ok(frame))) => frame,
            };

            match frame {
                Message::Binary(bytes) => {
                    // The Python adapter filters zero-length chunks from
                    // chunk_count, TTFT, and ITL; keep the same view.
                    if bytes.is_empty() {
                        continue;
                    }
                    let timestamp_ns = now_ns();
                    record.chunk_count += 1;
                    if record.ttft_ms.is_none() {
                        record.ttft_ms = Some(timestamp_ns.saturating_sub(start_ns) as f64 / 1e6);
                    }
                    if let Some(previous) = previous_ns {
                        record
                            .inter_chunk_ms
                            .push(timestamp_ns.saturating_sub(previous) as f64 / 1e6);
                    }
                    previous_ns = Some(timestamp_ns);
                    record.total_bytes += bytes.len() as u64;

                    // Binary metadata never carries an error: an "error" key
                    // here is just an ordinary metadata field.
                    if let Some(meta) = decode_binary_meta(&bytes) {
                        self.apply_meta(&mut record, &meta)?;
                    }

                    if self
                        .cancel_after
                        .is_some_and(|limit| record.chunk_count >= limit)
                    {
                        break;
                    }
                    if let Some(delay) = self.read_delay_ms {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                }
                Message::Text(text) => match parse_control(&text) {
                    Some(Control::Error(message)) => return Err(RequestError::Stream(message)),
                    Some(Control::Done) => break,
                    None => {}
                },
                Message::Close(_) => break,
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
            }
        }

        if record.chunk_count > 0 {
            record.total_ms = Some(now_ns().saturating_sub(start_ns) as f64 / 1e6);
        }
        Ok(record)
    }
}

/// Decode a Binary frame's UTF-8 JSON object metadata, if parseable.
fn decode_binary_meta(payload: &[u8]) -> Option<serde_json::Map<String, Value>> {
    let text = std::str::from_utf8(payload).ok()?;
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(object)) => Some(object),
        _ => None,
    }
}

/// Parse a Text control frame; non-JSON or unrecognized frames are ignored.
pub(crate) fn parse_control(text: &str) -> Option<Control> {
    let Ok(Value::Object(object)) = serde_json::from_str::<Value>(text) else {
        return None;
    };
    if let Some(error) = object.get("error") {
        let message = match error {
            Value::String(message) => message.clone(),
            other => other.to_string(),
        };
        return Some(Control::Error(message));
    }
    if object.get("done") == Some(&Value::Bool(true)) {
        return Some(Control::Done);
    }
    None
}

/// Map a handshake failure, keeping HTTP rejections in the status bucket.
pub(crate) fn map_connect_error(error: tokio_tungstenite::tungstenite::Error) -> RequestError {
    match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            RequestError::Status(response.status().as_u16())
        }
        _ => RequestError::Connect,
    }
}

/// Map a read failure after the handshake completed.
pub(crate) fn map_read_error(error: tokio_tungstenite::tungstenite::Error) -> RequestError {
    match error {
        tokio_tungstenite::tungstenite::Error::ConnectionClosed
        | tokio_tungstenite::tungstenite::Error::AlreadyClosed => {
            RequestError::Stream(String::from("websocket closed before the done frame"))
        }
        _ => RequestError::Transport,
    }
}
