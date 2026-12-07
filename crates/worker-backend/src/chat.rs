//! Typed OpenAI backend contract.
//!
//! A backend that implements this trait receives the validated typed request
//! and returns the typed response or a stream of chunks. The server owns the
//! OpenAI wire shape, usage formatting, `[DONE]`, and stream error convention;
//! the backend owns the chat template, tokenization, tool parsing, and
//! generation.
//!
//! The trait is object-safe so `WorkerBuilder::openai` can register it next to
//! the ordinary [`Backend`](crate::backend::Backend). The
//! advertised capabilities must match the methods that return real data — the
//! core gates requests on the handshake.

use std::future::Future;
use std::pin::Pin;

use futures::stream::BoxStream;
use futures::FutureExt;
use worker_protocol::{
    ChatChunk, ChatRequest, ChatResponse, CompletionChunk, CompletionRequest, CompletionResponse,
    EmbeddingRequest, EmbeddingResponse, OpenAiCapabilities,
};

use worker_sdk::context::RequestContext;
use worker_sdk::error::BackendError;

/// Boxed future returned by the OpenAI surface.
pub type OpenAiFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, BackendError>> + Send + 'a>>;

/// The first-class OpenAI surface.
///
/// This trait intentionally stays open: model authors implement it, so it is
/// not sealed like the engine's internal ports. New methods must ship with a
/// default implementation or be gated on a declared capability, so existing
/// backends keep compiling unchanged.
pub trait ChatBackend: Send + Sync + 'static {
    /// Capabilities this adapter actually implements.
    ///
    /// The runtime merges this set into the handshake; a flag that is not
    /// implemented must stay off so the core rejects the request explicitly.
    fn chat_capabilities(&self) -> OpenAiCapabilities {
        OpenAiCapabilities::none()
    }

    /// One complete chat completion.
    fn chat<'a>(
        &'a self,
        request: ChatRequest,
        ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, ChatResponse>;

    /// Streamed chat completion.
    fn chat_stream<'a>(
        &'a self,
        _request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<ChatChunk, BackendError>> {
        Box::pin(futures::stream::once(async {
            Err(BackendError::not_implemented("chat_stream"))
        }))
    }

    /// One complete text completion.
    fn completion<'a>(
        &'a self,
        _request: CompletionRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, CompletionResponse> {
        async { Err(BackendError::not_implemented("completion")) }.boxed()
    }

    /// Streamed text completion.
    fn completion_stream<'a>(
        &'a self,
        _request: CompletionRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<CompletionChunk, BackendError>> {
        Box::pin(futures::stream::once(async {
            Err(BackendError::not_implemented("completion_stream"))
        }))
    }

    /// One embedding response.
    fn embeddings<'a>(
        &'a self,
        _request: EmbeddingRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, EmbeddingResponse> {
        async { Err(BackendError::not_implemented("embeddings")) }.boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Adapter;

    impl ChatBackend for Adapter {
        fn chat_capabilities(&self) -> OpenAiCapabilities {
            OpenAiCapabilities {
                chat: true,
                usage_reporting: true,
                ..OpenAiCapabilities::none()
            }
        }

        fn chat<'a>(
            &'a self,
            _request: ChatRequest,
            _ctx: &'a RequestContext,
        ) -> OpenAiFuture<'a, ChatResponse> {
            async { Err(BackendError::not_implemented("test")) }.boxed()
        }
    }

    #[test]
    fn the_contract_is_object_safe() {
        let adapter: Box<dyn ChatBackend> = Box::new(Adapter);
        assert!(adapter.chat_capabilities().chat);
        assert!(!adapter.chat_capabilities().embeddings);
    }
}
