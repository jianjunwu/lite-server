//! Transport-independent worker SDK.
//!
//! Contexts, wire projections, metric handles, model-controlled senders, and
//! the loopback `ServerProxy`. The SDK has no ZMQ or runtime dependency; the
//! runtime crate composes these types.
//!
//! Route declarations live in [`route`] and the loopback client in
//! [`server_proxy`], matching Python's `route.py` / `server_proxy.py` boundary.

pub mod context;
pub mod error;
pub mod kserve;
pub mod metrics;
pub mod route;
pub mod scrape;
pub mod sender;
pub mod server_proxy;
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
pub use route::{RouteContext, RouteDef, RouteRequest, RouteResponse};
pub use scrape::{parse_prometheus_text, MetricSample};
pub use sender::{
    BidiChunk, BidiOpen, BidiSender, BidiStreamHandler, CBSequence, ResponseSender, SequenceId,
};
pub use server_proxy::{InferenceProxy, MetricsProxy, ModelInfo, RegistryProxy, ServerProxy};
pub use wire::{
    encode_tensor, Headers, InboundPayload, InboundRequest, Method, RequestMeta, WorkerResponse,
    TENSOR_DTYPE_HEADER, TENSOR_SHAPE_HEADER,
};
