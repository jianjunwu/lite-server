//! Rust worker SDK and runtime for lite-server backends.
//!
//! A backend implements [`Backend`] and is launched by [`run`]:
//!
//! ```no_run
//! use lite_server_worker::prelude::*;
//! # use lite_server_worker::{InboundPayload, InboundRequest};
//!
//! # struct Echo;
//! # impl Backend for Echo {
//! #     type Input = serde_json::Value;
//! #     type Output = serde_json::Value;
//! #     type BatchedInput = ();
//! #     type BatchedOutput = ();
//! #     const CAPABILITIES: CapabilitySet = CapabilitySet {
//! #         unary: true,
//! #         ..CapabilitySet::none()
//! #     };
//! #     async fn decode_request(
//! #         &self,
//! #         request: InboundRequest,
//! #         _ctx: &RequestContext,
//! #     ) -> Result<StageOutcome<Self::Input>, BackendError> {
//! #         Ok(StageOutcome::Value(match request.payload {
//! #             InboundPayload::Json(value) => value,
//! #             InboundPayload::TritonBinary { head, .. } => head,
//! #             InboundPayload::Raw { bytes, .. } => serde_json::Value::String(
//! #                 String::from_utf8_lossy(&bytes).into_owned(),
//! #             ),
//! #         }))
//! #     }
//! #     async fn predict(
//! #         &self,
//! #         input: Self::Input,
//! #         _ctx: &RequestContext,
//! #     ) -> Result<StageOutcome<Self::Output>, BackendError> {
//! #         Ok(StageOutcome::Value(input))
//! #     }
//! #     async fn encode_response(
//! #         &self,
//! #         output: Self::Output,
//! #         _ctx: &RequestContext,
//! #     ) -> Result<WorkerResponse, BackendError> {
//! #         WorkerResponse::json(&output).map_err(|error| {
//! #             BackendError::internal(format!("encode response: {error}"))
//! #         })
//! #     }
//! # }
//! fn main() -> Result<(), WorkerError> {
//!     WorkerBuilder::new(Echo).run()?;
//!     Ok(())
//! }
//! ```
//!
//! The runtime speaks the same `liteserver` protobuf over the same ZMQ PAIR
//! endpoint as the Python worker and emits the v2 handshake.
//!
//! The public modules mirror the Python authoring package: `api`, `callbacks`,
//! `context`, `exceptions`, `response`, `route`, `server_proxy`, and `chat`.
//! The implementation is split into the internal `worker-sdk`,
//! `worker-backend`, and `worker-runtime` crates; this crate is the public
//! facade that keeps the `lite_server_worker::...` paths stable.

/// Python `lite_server.api`: the backend trait and stream senders.
pub mod api {
    pub use worker_backend::{Backend, StageOutcome};
    pub use worker_sdk::{BidiStreamHandler, ResponseSender};
}

/// Python `lite_server.callbacks`: the typed callback chain.
pub mod callbacks {
    pub use worker_backend::{Callback, CallbackFlow, StreamCloseReason};
}

/// Python `lite_server.context`: typed request, setup, and batch contexts.
pub mod context {
    pub use worker_sdk::context::*;
    pub use worker_sdk::sender::CBSequence;
    pub use worker_sdk::wire::{Headers, RequestMeta};
}

/// Python `lite_server.exceptions`: the worker error vocabulary.
pub mod exceptions {
    pub use worker_sdk::{BackendError, ErrorKind, RetryClass};
}

/// Python `lite_server.response`: worker responses and tensor encoding.
pub mod response {
    pub use worker_sdk::{encode_tensor, WorkerResponse};
}

/// Python `lite_server.route`: custom route declarations.
pub use worker_sdk::route;

/// Python `lite_server.server_proxy`: the loopback client for route handlers.
pub use worker_sdk::server_proxy;

/// Python `lite_server.chat`: the typed OpenAI backend contract.
pub use worker_backend::chat;

/// Rust-only extension modules with no Python module counterpart.
pub use worker_backend::{backend, batch};
pub use worker_runtime::{pb, runtime};
pub use worker_sdk::{kserve, metrics, scrape, sender, wire};

pub use worker_backend::chat::OpenAiFuture;
pub use worker_backend::{
    Backend, BatchOps, Callback, CallbackFlow, ChatBackend, StageOutcome, StreamCloseReason,
};
#[cfg(feature = "json-schema")]
pub use worker_backend::{JsonSchemaError, JsonSchemaValidator};
// Re-exported so downstream `BatchOps` impls pin the same ndarray version
// the `ndarray` feature was built with.
#[cfg(feature = "ndarray")]
pub use worker_backend::ndarray;
pub use worker_protocol::{
    CapabilitySet, ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage, ChatRequest,
    ChatResponse, ChatUsage, CompletionChoice, CompletionChunk, CompletionRequest,
    CompletionResponse, EmbeddingObject, EmbeddingRequest, EmbeddingResponse, EmbeddingUsage,
    ProtocolCapabilities, StopSequences, StreamOptions,
};
pub use worker_runtime::{run, WorkerBuilder, WorkerError};
pub use worker_sdk::{build_response, encode_tensor, parse_inputs, parse_payload};
pub use worker_sdk::{
    parse_prometheus_text, AcceleratorReading, BackendError, BatchContext, BidiChunk, BidiOpen,
    BidiSender, BidiStreamHandler, CBSequence, Cancellation, ChangeContext, ChangeOutcome,
    ErrorKind, Headers, InboundPayload, InboundRequest, InferenceProxy, Method, MetricId,
    MetricKind, MetricSample, MetricsHandle, MetricsProxy, MetricsSnapshot, ModelConfig, ModelInfo,
    PipelineStage, RegistryProxy, RequestContext, RequestMeta, RequestMode, RequestState,
    ResponseSender, RetryClass, RouteContext, RouteDef, RouteRequest, RouteResponse, SequenceId,
    ServerProxy, SetupContext, StreamStats, StreamStatsSnapshot, TeardownContext, TensorDatatype,
    TensorElement, TensorIter, TensorOutput, TensorOutputElement, TensorView, WorkerConfig,
    WorkerResponse, INVALID_ENVELOPE, INVALID_TRITON_BINARY_HEAD, TENSOR_DTYPE_HEADER,
    TENSOR_SHAPE_HEADER,
};

/// The common authoring set, mirroring Python's `from lite_server import ...`.
///
/// Import every name a backend usually needs with one `use` line:
///
/// ```
/// use lite_server_worker::prelude::*;
/// ```
///
/// A model that wants a tight namespace can import from the crate root or a
/// Python-named module instead; both resolve to the same types.
pub mod prelude {
    pub use tracing;

    pub use worker_backend::chat::OpenAiFuture;
    pub use worker_backend::{
        Backend, BatchOps, Callback, CallbackFlow, ChatBackend, StageOutcome, StreamCloseReason,
    };
    pub use worker_protocol::{
        CapabilitySet, ChatChunk, ChatRequest, ChatResponse, CompletionChunk, CompletionRequest,
        CompletionResponse, EmbeddingRequest, EmbeddingResponse, ProtocolCapabilities,
    };
    pub use worker_runtime::{run, WorkerBuilder, WorkerError};
    pub use worker_sdk::{
        encode_tensor, AcceleratorReading, BackendError, BatchContext, BidiChunk, BidiOpen,
        BidiSender, BidiStreamHandler, CBSequence, Cancellation, ChangeContext, ChangeOutcome,
        ErrorKind, Headers, InboundPayload, InboundRequest, InferenceProxy, MetricId, MetricKind,
        MetricsHandle, MetricsProxy, MetricsSnapshot, ModelConfig, ModelInfo, PipelineStage,
        RegistryProxy, RequestContext, RequestMeta, RequestMode, RequestState, ResponseSender,
        RetryClass, RouteContext, RouteDef, RouteRequest, RouteResponse, ServerProxy, SetupContext,
        StreamStats, StreamStatsSnapshot, TeardownContext, WorkerConfig, WorkerResponse,
    };
}
