//! Rust worker SDK and runtime for lite-server backends.
//!
//! A backend implements [`Backend`] and is launched by [`run`]:
//!
//! ```no_run
//! use lite_server_worker::{Backend, WorkerBuilder};
//!
//! # struct Echo;
//! # impl Backend for Echo {
//! #     type Input = serde_json::Value;
//! #     type Output = serde_json::Value;
//! #     type BatchedInput = ();
//! #     type BatchedOutput = ();
//! #     const CAPABILITIES: lite_server_worker::CapabilitySet =
//! #         lite_server_worker::CapabilitySet {
//! #             unary: true,
//! #             ..lite_server_worker::CapabilitySet::none()
//! #         };
//! #     async fn decode_request(
//! #         &self,
//! #         request: lite_server_worker::InboundRequest,
//! #         _ctx: &lite_server_worker::RequestContext,
//! #     ) -> Result<Self::Input, lite_server_worker::BackendError> {
//! #         match request.payload {
//! #             lite_server_worker::InboundPayload::Json(value) => Ok(value),
//! #             lite_server_worker::InboundPayload::TritonBinary { head, .. } => Ok(head),
//! #             lite_server_worker::InboundPayload::Raw { bytes, .. } => Ok(
//! #                 serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned()),
//! #             ),
//! #         }
//! #     }
//! #     async fn predict(
//! #         &self,
//! #         input: Self::Input,
//! #         _ctx: &lite_server_worker::RequestContext,
//! #     ) -> Result<Self::Output, lite_server_worker::BackendError> {
//! #         Ok(input)
//! #     }
//! #     async fn encode_response(
//! #         &self,
//! #         output: Self::Output,
//! #         _ctx: &lite_server_worker::RequestContext,
//! #     ) -> Result<lite_server_worker::WorkerResponse, lite_server_worker::BackendError> {
//! #         lite_server_worker::WorkerResponse::json(&output).map_err(|error| {
//! #             lite_server_worker::BackendError::internal(format!("encode response: {error}"))
//! #         })
//! #     }
//! # }
//! fn main() -> Result<(), lite_server_worker::WorkerError> {
//!     WorkerBuilder::new(Echo).run()?;
//!     Ok(())
//! }
//! ```
//!
//! The runtime speaks the same `liteserver` protobuf over the same ZMQ PAIR
//! endpoint as the Python worker and emits the v2 handshake.
//!
//! The implementation is split into the internal `worker-sdk`,
//! `worker-backend`, and `worker-runtime` crates; this crate is the public
//! facade that keeps the `lite_server_worker::...` paths stable.

pub use worker_backend::{backend, batch, callback, chat};
pub use worker_runtime::{pb, runtime};
pub use worker_sdk::{context, error, kserve, metrics, routes, scrape, sender, wire};

pub use worker_backend::{
    Backend, BatchOps, Callback, CallbackFlow, ChatBackend, StreamCloseReason,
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
    ErrorKind, Headers, InboundPayload, InboundRequest, Method, MetricId, MetricKind, MetricSample,
    MetricsHandle, MetricsSnapshot, ModelConfig, ModelInfo, PipelineStage, RequestContext,
    RequestMeta, RequestMode, RequestState, ResponseSender, RetryClass, RouteContext, RouteDef,
    RouteRequest, RouteResponse, SequenceId, ServerProxy, SetupContext, StreamStats,
    StreamStatsSnapshot, TeardownContext, TensorDatatype, TensorElement, TensorIter, TensorOutput,
    TensorOutputElement, TensorView, WorkerConfig, WorkerResponse, INVALID_ENVELOPE,
    INVALID_TRITON_BINARY_HEAD, TENSOR_DTYPE_HEADER, TENSOR_SHAPE_HEADER,
};
