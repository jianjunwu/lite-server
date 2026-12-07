//! Compile-time guard for the Python-shaped module layout.
//!
//! Every documented Python module resolves to a Rust module that exports the
//! same names, and the crate root plus the prelude expose the same concepts.
//! Most assertions are type references: if a path or a name drifts, this test
//! stops compiling.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use lite_server_worker::{
    api, callbacks, context, exceptions, prelude, response, route, server_proxy,
};

// Trait paths cannot be named as `Option<...>` values, so bind them as bounds.

fn _api_backend<T: api::Backend>() {}
fn _api_bidi_stream_handler<T: api::BidiStreamHandler<()>>() {}
fn _callbacks_callback<B: lite_server_worker::Backend, C: callbacks::Callback<B>>() {}
fn _prelude_backend<T: prelude::Backend>() {}
fn _prelude_batch_ops<T: prelude::BatchOps>() {}
fn _prelude_callback<B: prelude::Backend, C: prelude::Callback<B>>() {}
fn _prelude_chat_backend<T: prelude::ChatBackend>() {}
fn _prelude_bidi_stream_handler<T: prelude::BidiStreamHandler<()>>() {}
fn _prelude_run<B: prelude::Backend>() {
    let _ = prelude::run::<B>;
}
fn _prelude_worker_builder<B: prelude::Backend>() -> Option<prelude::WorkerBuilder<B>> {
    None
}

fn _openai_future<T>() -> Option<prelude::OpenAiFuture<'static, T>> {
    None
}

#[test]
fn python_named_modules_export_their_names() {
    // lite_server.api
    let _: Option<api::ResponseSender<()>> = None;
    let _: Option<Box<dyn api::BidiStreamHandler<()>>> = None;

    // lite_server.callbacks
    let _: Option<callbacks::CallbackFlow> = None;
    let _: Option<callbacks::StreamCloseReason> = None;

    // lite_server.context
    let _: Option<context::CBSequence<()>> = None;
    let _: Option<context::Headers> = None;
    let _: Option<context::RequestContext> = None;
    let _: Option<context::RequestMeta> = None;
    let _: Option<context::SetupContext<'_>> = None;

    // lite_server.exceptions
    let _: Option<exceptions::BackendError> = None;
    let _: Option<exceptions::ErrorKind> = None;
    let _: Option<exceptions::RetryClass> = None;

    // lite_server.response
    let _: Option<response::WorkerResponse> = None;
    let _ = response::encode_tensor(vec![0u8; 4], "<f4", &[1]);

    // lite_server.route
    let _: Option<route::RouteDef> = None;
    let _: Option<route::RouteRequest> = None;
    let _: Option<route::RouteResponse> = None;
    let _: Option<route::RouteContext> = None;

    // lite_server.server_proxy
    let _: Option<server_proxy::ModelInfo> = None;
    let _: Option<server_proxy::ServerProxy> = None;
    let _: Option<server_proxy::RegistryProxy<'static>> = None;
    let _: Option<server_proxy::MetricsProxy<'static>> = None;
    let _: Option<server_proxy::InferenceProxy<'static>> = None;

    // lite_server.chat (the OpenAI trait stays object-safe).
    let _: Option<Box<dyn lite_server_worker::chat::ChatBackend>> = None;
    let _: Option<lite_server_worker::chat::OpenAiFuture<'static, ()>> = _openai_future::<()>();

    // The generic helpers at the top of this file prove the trait paths
    // resolve; they are intentionally not instantiated with a concrete type.
}

#[test]
fn crate_root_and_prelude_mirror_the_modules() {
    // Root exports are the canonical import path.
    let _: Option<lite_server_worker::CBSequence<()>> = None;
    let _: Option<lite_server_worker::ResponseSender<()>> = None;
    let _: Option<lite_server_worker::RouteDef> = None;
    let _: Option<lite_server_worker::RouteRequest> = None;
    let _: Option<lite_server_worker::RouteResponse> = None;
    let _: Option<lite_server_worker::RouteContext> = None;
    let _: Option<lite_server_worker::ModelInfo> = None;
    let _: Option<lite_server_worker::ServerProxy> = None;
    let _: Option<lite_server_worker::RegistryProxy<'static>> = None;
    let _: Option<lite_server_worker::MetricsProxy<'static>> = None;
    let _: Option<lite_server_worker::InferenceProxy<'static>> = None;
    let _: Option<lite_server_worker::WorkerResponse> = None;
    let _: Option<lite_server_worker::BackendError> = None;
    let _: Option<lite_server_worker::ErrorKind> = None;
    let _: Option<lite_server_worker::RetryClass> = None;
    let _: Option<lite_server_worker::MetricsHandle> = None;
    let _: Option<lite_server_worker::CapabilitySet> = None;
    let _: Option<lite_server_worker::ProtocolCapabilities> = None;
    let _: Option<lite_server_worker::OpenAiFuture<'static, ()>> = _openai_future::<()>();

    // The prelude mirrors `from lite_server import ...`.
    let _: Option<prelude::WorkerResponse> = None;
    let _: Option<prelude::CBSequence<()>> = None;
    let _: Option<prelude::ResponseSender<()>> = None;
    let _: Option<Box<dyn prelude::BidiStreamHandler<()>>> = None;
    let _: Option<prelude::RouteDef> = None;
    let _: Option<prelude::RouteRequest> = None;
    let _: Option<prelude::RouteResponse> = None;
    let _: Option<prelude::RouteContext> = None;
    let _: Option<prelude::ModelInfo> = None;
    let _: Option<prelude::ServerProxy> = None;
    let _: Option<prelude::RegistryProxy<'static>> = None;
    let _: Option<prelude::MetricsProxy<'static>> = None;
    let _: Option<prelude::InferenceProxy<'static>> = None;
    let _: Option<prelude::BackendError> = None;
    let _: Option<prelude::ErrorKind> = None;
    let _: Option<prelude::RetryClass> = None;
    let _: Option<prelude::MetricsHandle> = None;
    let _: Option<prelude::MetricId> = None;
    let _: Option<prelude::MetricKind> = None;
    let _: Option<prelude::AcceleratorReading> = None;
    let _: Option<prelude::MetricsSnapshot> = None;
    let _: Option<prelude::RequestContext> = None;
    let _: Option<prelude::RequestMeta> = None;
    let _: Option<prelude::RequestMode> = None;
    let _: Option<prelude::PipelineStage> = None;
    let _: Option<prelude::RequestState> = None;
    let _: Option<prelude::SetupContext<'_>> = None;
    let _: Option<prelude::TeardownContext<'_>> = None;
    let _: Option<prelude::BatchContext<'_>> = None;
    let _: Option<prelude::ChangeContext<'_>> = None;
    let _: Option<prelude::ChangeOutcome> = None;
    let _: Option<prelude::Cancellation> = None;
    let _: Option<prelude::StreamStats> = None;
    let _: Option<prelude::StreamStatsSnapshot> = None;
    let _: Option<prelude::ModelConfig> = None;
    let _: Option<prelude::WorkerConfig> = None;
    let _: Option<prelude::Headers> = None;
    let _: Option<prelude::InboundRequest> = None;
    let _: Option<prelude::InboundPayload> = None;
    let _: Option<Box<dyn prelude::ChatBackend>> = None;
    let _: Option<prelude::ChatRequest> = None;
    let _: Option<prelude::ChatResponse> = None;
    let _: Option<prelude::CompletionRequest> = None;
    let _: Option<prelude::CompletionResponse> = None;
    let _: Option<prelude::EmbeddingRequest> = None;
    let _: Option<prelude::EmbeddingResponse> = None;
    let _: Option<prelude::CapabilitySet> = None;
    let _: Option<prelude::ProtocolCapabilities> = None;
    let _: Option<prelude::WorkerError> = None;
    let _ = prelude::tracing::Level::INFO;
}
