//! Bidi echo session shared with the worker protocol parity suite.
//!
//! Echoes the open payload, every client chunk, and a final marker on close;
//! the magic chunks drive model-initiated close and error paths.

use serde_json::{json, Value};
use worker_sdk::{
    BackendError, BidiChunk, BidiOpen, BidiSender, BidiStreamHandler, InboundPayload,
};

/// Bidi session used by the e2e tests: echoes the open payload, every client
/// chunk, and a final marker on close.
#[derive(Default)]
pub(super) struct EchoBidi {
    /// Set by the `__hold__` magic chunk: a sender clone the session keeps
    /// without ever sending through it. Contract tests use it to prove a
    /// cancel/close still reaps the session — the runtime's drain must not
    /// wait for this clone.
    held: Option<BidiSender<Value>>,
}

#[async_trait::async_trait]
impl BidiStreamHandler<Value> for EchoBidi {
    async fn on_open(
        &mut self,
        initial_data: BidiOpen,
        sender: &BidiSender<Value>,
    ) -> Result<(), BackendError> {
        let value = match initial_data.payload {
            InboundPayload::Json(value) => value,
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned())),
            InboundPayload::TritonBinary { head, .. } => head,
        };
        sender.send(json!({ "open": value })).await
    }

    async fn on_chunk(
        &mut self,
        chunk: BidiChunk,
        sender: &BidiSender<Value>,
    ) -> Result<(), BackendError> {
        let value: Value = serde_json::from_slice(&chunk.data)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&chunk.data).into_owned()));
        let text = value.get("text").cloned().unwrap_or(value);
        // Magic payloads let the protocol contract tests drive the
        // model-initiated close/error paths.
        if text == json!("__close__") {
            return sender.close().await;
        }
        if text == json!("__error__") {
            return sender
                .error(BackendError::bad_request("bidi failed by model"))
                .await;
        }
        if text == json!("__close_error__") {
            // Back-to-back terminal signals: the second one races the session
            // loop still consuming the first.
            sender.close().await?;
            return sender
                .error(BackendError::bad_request("bidi failed by model"))
                .await;
        }
        if text == json!("__hold__") {
            // Keep a sender clone without sending: the session outlives its
            // last chunk, so only the runtime's cancellation/close teardown
            // can release the output channel.
            self.held = Some(sender.clone());
            return Ok(());
        }
        sender.send(json!({ "chunk": text })).await
    }

    async fn on_close(&mut self, sender: &BidiSender<Value>) -> Result<(), BackendError> {
        sender.send(json!({ "closed": true })).await
    }
}
