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
//! #     const CAPABILITIES: worker_protocol::CapabilitySet =
//! #         worker_protocol::CapabilitySet {
//! #             unary: true,
//! #             ..worker_protocol::CapabilitySet::none()
//! #         };
//! #     async fn decode_request(
//! #         &self,
//! #         _request: lite_server_worker::InboundRequest,
//! #         _ctx: &lite_server_worker::RequestContext,
//! #     ) -> Result<Self::Input, lite_server_worker::BackendError> { unimplemented!() }
//! #     async fn predict(
//! #         &self,
//! #         _input: Self::Input,
//! #         _ctx: &lite_server_worker::RequestContext,
//! #     ) -> Result<Self::Output, lite_server_worker::BackendError> { unimplemented!() }
//! #     async fn encode_response(
//! #         &self,
//! #         _output: Self::Output,
//! #         _ctx: &lite_server_worker::RequestContext,
//! #     ) -> Result<lite_server_worker::WorkerResponse, lite_server_worker::BackendError> { unimplemented!() }
//! # }
//! fn main() {
//!     lite_server_worker::run(Echo).expect("worker");
//! }
//! ```
//!
//! The runtime speaks the same `liteserver` protobuf over the same ZMQ PAIR
//! endpoint as the Python worker and emits the v2 handshake.
//!
//! The implementation is split into the internal `worker-sdk`,
//! `worker-backend`, and `worker-runtime` crates; this crate is the public
//! facade that keeps the `lite_server_worker::...` paths stable.

pub use worker_backend::{backend, callback, chat};
pub use worker_runtime::{pb, runtime};
pub use worker_sdk::{context, error, metrics, routes, sender, wire};

pub use worker_backend::{Backend, Callback, CallbackFlow, ChatBackend, StreamCloseReason};
pub use worker_protocol::{
    CapabilitySet, ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage, ChatRequest,
    ChatResponse, ChatUsage, CompletionChoice, CompletionChunk, CompletionRequest,
    CompletionResponse, EmbeddingObject, EmbeddingRequest, EmbeddingResponse, EmbeddingUsage,
    ProtocolCapabilities, StreamOptions,
};
pub use worker_runtime::{run, WorkerBuilder, WorkerError};
pub use worker_sdk::{
    AcceleratorReading, ActiveSequence, BackendError, BatchContext, BidiChunk, BidiOpen,
    BidiSender, BidiSession, Cancellation, ChangeContext, ChangeOutcome, DecoupledSender,
    ErrorKind, Headers, InboundPayload, InboundRequest, Method, MetricId, MetricKind,
    MetricsHandle, MetricsSnapshot, ModelInfo, RequestContext, RequestMeta, RetryClass,
    RouteContext, RouteRequest, RouteResponse, RouteSpec, SequenceId, ServerProxy, SetupContext,
    TeardownContext, WorkerConfig, WorkerResponse,
};
