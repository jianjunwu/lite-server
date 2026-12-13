//! Worker wire contract shared by the core and worker runtimes.
//!
//! This crate is the single definition of the worker handshake, the capability
//! declaration, and the backend identity. The core and the Rust worker SDK
//! depend on it instead of keeping parallel schemas. It deliberately has no
//! transport dependency: wire types are pure serde values.

pub mod backend;
pub mod capability;
pub mod chat;
pub mod completion;
pub mod embedding;
pub mod handshake;

pub use backend::BackendKind;
pub use capability::{CapabilitySet, OpenAiCapabilities, ProtocolCapabilities};
pub use chat::{
    ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage, ChatRequest, ChatResponse,
    ChatUsage, StopSequences, StreamOptions,
};
pub use completion::{CompletionChoice, CompletionChunk, CompletionRequest, CompletionResponse};
pub use embedding::{EmbeddingObject, EmbeddingRequest, EmbeddingResponse, EmbeddingUsage};
pub use handshake::{
    supports_unary_cancel, supports_worker_protocol_version, MetricSpec, RouteDecl, TensorMetadata,
    WorkerHandshakeV2, WorkerMetadata, MAX_SUPPORTED_WORKER_PROTOCOL_VERSION,
    MIN_SUPPORTED_WORKER_PROTOCOL_VERSION, WORKER_PROTOCOL_VERSION_V1, WORKER_PROTOCOL_VERSION_V2,
    WORKER_PROTOCOL_VERSION_V3,
};
