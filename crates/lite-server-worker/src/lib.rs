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
//! #     const CAPABILITIES: lite_server_worker_protocol::CapabilitySet =
//! #         lite_server_worker_protocol::CapabilitySet {
//! #             unary: true,
//! #             ..lite_server_worker_protocol::CapabilitySet::none()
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

pub mod backend;
pub mod callback;
pub mod chat;
pub mod context;
pub mod error;
pub mod metrics;
pub mod pb;
pub mod routes;
pub mod runtime;
pub mod sender;
pub mod wire;

pub use backend::Backend;
pub use callback::{Callback, CallbackFlow, StreamCloseReason};
pub use chat::ChatBackend;
pub use context::{
    BatchContext, Cancellation, ChangeContext, ChangeOutcome, RequestContext, SetupContext,
    TeardownContext, WorkerConfig,
};
pub use error::{BackendError, ErrorKind};
pub use lite_server_worker_protocol::{
    ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage, ChatRequest, ChatResponse,
    ChatUsage, CompletionChoice, CompletionChunk, CompletionRequest, CompletionResponse,
    EmbeddingObject, EmbeddingRequest, EmbeddingResponse, EmbeddingUsage, StreamOptions,
};
pub use metrics::{AcceleratorReading, MetricId, MetricKind, MetricsHandle, MetricsSnapshot};
pub use routes::{ModelInfo, RouteContext, RouteRequest, RouteResponse, RouteSpec, ServerProxy};
pub use runtime::{run, WorkerBuilder, WorkerError};
pub use sender::{
    ActiveSequence, BidiChunk, BidiOpen, BidiSender, BidiSession, DecoupledSender, SequenceId,
};
pub use wire::{Headers, InboundPayload, InboundRequest, Method, RequestMeta, WorkerResponse};
