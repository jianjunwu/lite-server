//! Typed OpenAI chat backend contract.
//!
//! A backend that implements this trait receives the validated
//! [`ChatRequest`] and returns a [`ChatResponse`] or a stream of
//! [`ChatChunk`]s. The server owns the OpenAI wire shape, usage formatting,
//! `[DONE]`, and stream error convention; the backend owns the chat template,
//! tokenization, tool parsing, and generation.
//!
//! Chat is an opt-in capability declared through `CapabilitySet::openai`; the
//! handshake validation rejects a chat advertisement without usage reporting.

use std::future::Future;

use futures::stream::BoxStream;
use lite_server_worker_protocol::{ChatChunk, ChatRequest, ChatResponse};

use crate::context::RequestContext;
use crate::error::BackendError;

/// The first-class OpenAI chat surface.
pub trait ChatBackend: Send + Sync + 'static {
    /// One complete chat completion.
    fn chat(
        &self,
        request: ChatRequest,
        ctx: &RequestContext,
    ) -> impl Future<Output = Result<ChatResponse, BackendError>> + Send;

    /// Streamed completion. Implementations push content deltas and finish
    /// reasons; the server adds `[DONE]` and the usage-only chunk.
    fn chat_stream<'a>(
        &'a self,
        _request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<ChatChunk, BackendError>> {
        Box::pin(futures::stream::once(async {
            Err(BackendError::unsupported("chat_stream"))
        }))
    }
}
