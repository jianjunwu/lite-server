//! Server-sent-events streaming target.
//!
//! Consumes a JSON-POST SSE endpoint, measuring first-chunk latency, total
//! stream latency, inter-chunk gaps, byte counts, and numeric metadata. The
//! client has a connect timeout but no total request timeout, since a stream
//! is long-lived; idleness is bounded per read instead.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use eventsource_stream::{EventStreamError, Eventsource};
use futures::StreamExt;
use serde_json::Value;
use tokenizers::Tokenizer;

use crate::runner::{now_ns, RequestError};
use crate::spec::{StreamModelType, StreamOptions, Target};
use crate::stream::{StreamRecord, StreamTarget};
use crate::targets::http::{build_client, map_reqwest_error};
use crate::targets::TargetError;

/// Sends each payload as a JSON POST and measures the SSE response.
pub struct SseTarget {
    client: reqwest::Client,
    url: String,
    done_marker: String,
    cancel_after: Option<u64>,
    read_delay_ms: Option<u64>,
    read_timeout_ms: u64,
    tokenizer: Option<Tokenizer>,
    text_field: Option<String>,
    capture_request_meta: bool,
}

impl SseTarget {
    /// Build an SSE target from the shared target and stream options.
    ///
    /// # Errors
    ///
    /// Returns [`TargetError::Build`] when the header map, HTTP client, or
    /// configured tokenizer cannot be constructed.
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

        Ok(Self {
            client: build_client(target, false)?,
            url: target.url.clone(),
            done_marker: target.sse.done_marker.clone(),
            cancel_after: stream.cancel_after,
            read_delay_ms: stream.read_delay_ms,
            read_timeout_ms: target.read_timeout_ms,
            tokenizer,
            text_field: stream.text_field.clone(),
            capture_request_meta: stream.model_type == StreamModelType::Stt,
        })
    }

    /// Resolve metadata and any error frame from an event's data payload.
    fn parse_data(data: &str) -> Result<Option<serde_json::Map<String, Value>>, RequestError> {
        match serde_json::from_str::<Value>(data) {
            Ok(Value::Object(object)) => {
                if let Some(error) = object.get("error") {
                    let message = match error {
                        Value::String(message) => message.clone(),
                        other => other.to_string(),
                    };
                    return Err(RequestError::Stream(message));
                }
                Ok(Some(object))
            }
            _ => Ok(None),
        }
    }

    /// Sum numeric metadata values for one non-empty chunk.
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
        // A server-reported count (even a non-numeric one) wins, matching
        // the Python TokenizerCounter.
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
            // Python counts a missing/empty text field as zero tokens while
            // still marking the request as having an exact count.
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
impl StreamTarget for SseTarget {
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

        let response = self
            .client
            .post(&self.url)
            .json(payload)
            .send()
            .await
            .map_err(map_reqwest_error)?;

        let status = response.status();
        if status.as_u16() != 200 {
            return Err(RequestError::Status(status.as_u16()));
        }

        let idle = Duration::from_millis(self.read_timeout_ms);
        let mut events = response.bytes_stream().eventsource();
        let mut previous_ns: Option<u64> = None;

        loop {
            let event = match tokio::time::timeout(idle, events.next()).await {
                Err(_) => return Err(RequestError::Timeout),
                Ok(None) => break,
                Ok(Some(Err(error))) => return Err(map_event_error(error)),
                Ok(Some(Ok(event))) => event,
            };

            let data = event.data;
            if data == self.done_marker {
                break;
            }
            if data.is_empty() {
                continue;
            }

            let timestamp_ns = now_ns();
            let meta = Self::parse_data(&data)?;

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
            record.total_bytes += data.chars().count() as u64;

            if let Some(meta) = &meta {
                self.apply_meta(&mut record, meta)?;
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

        if record.chunk_count > 0 {
            record.total_ms = Some(now_ns().saturating_sub(start_ns) as f64 / 1e6);
        }
        Ok(record)
    }
}

fn map_event_error(error: EventStreamError<reqwest::Error>) -> RequestError {
    match error {
        EventStreamError::Transport(error) => map_reqwest_error(error),
        other => RequestError::Stream(other.to_string()),
    }
}
