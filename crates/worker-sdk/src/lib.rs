//! Transport-independent worker SDK.
//!
//! Contexts, wire projections, metric handles, model-controlled senders, and
//! the loopback `ServerProxy`. The SDK has no ZMQ or runtime dependency; the
//! runtime crate composes these types.

pub mod context;
pub mod error;
pub mod kserve;
pub mod metrics;
pub mod routes;
pub mod scrape;
pub mod sender;
pub mod wire;

pub use context::{
    BatchContext, Cancellation, ChangeContext, ChangeOutcome, ModelConfig, PipelineStage,
    RequestContext, RequestMode, RequestState, SetupContext, StreamStats, StreamStatsSnapshot,
    TeardownContext, WorkerConfig,
};
pub use error::{BackendError, ErrorKind, RetryClass};
pub use kserve::{
    build_response, parse_inputs, parse_payload, TensorDatatype, TensorElement, TensorIter,
    TensorOutput, TensorOutputElement, TensorView, INVALID_ENVELOPE, INVALID_TRITON_BINARY_HEAD,
};
pub use metrics::{AcceleratorReading, MetricId, MetricKind, MetricsHandle, MetricsSnapshot};
pub use routes::{ModelInfo, RouteContext, RouteDef, RouteRequest, RouteResponse, ServerProxy};
pub use scrape::{parse_prometheus_text, MetricSample};
pub use sender::{
    BidiChunk, BidiOpen, BidiSender, BidiStreamHandler, CBSequence, ResponseSender, SequenceId,
};
pub use wire::{
    encode_tensor, Headers, InboundPayload, InboundRequest, Method, RequestMeta, WorkerResponse,
    TENSOR_DTYPE_HEADER, TENSOR_SHAPE_HEADER,
};
