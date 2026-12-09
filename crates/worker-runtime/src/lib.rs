//! ZMQ worker runtime for lite-server backends.
//!
//! The runtime speaks the `liteserver` protobuf data plane over the same PAIR
//! endpoint as the Python worker and emits the v2 handshake.
//!
//! ```no_run
//! use worker_backend::{Backend, StageOutcome};
//! use worker_runtime::WorkerBuilder;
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
//! #         request: worker_sdk::InboundRequest,
//! #         _ctx: &worker_sdk::RequestContext,
//! #     ) -> Result<StageOutcome<Self::Input>, worker_sdk::BackendError> {
//! #         Ok(StageOutcome::Value(match request.payload {
//! #             worker_sdk::InboundPayload::Json(value) => value,
//! #             worker_sdk::InboundPayload::TritonBinary { head, .. } => head,
//! #             worker_sdk::InboundPayload::Raw { bytes, .. } => serde_json::Value::String(
//! #                 String::from_utf8_lossy(&bytes).into_owned(),
//! #             ),
//! #         }))
//! #     }
//! #     async fn predict(
//! #         &self,
//! #         input: Self::Input,
//! #         _ctx: &worker_sdk::RequestContext,
//! #     ) -> Result<StageOutcome<Self::Output>, worker_sdk::BackendError> {
//! #         Ok(StageOutcome::Value(input))
//! #     }
//! #     async fn encode_response(
//! #         &self,
//! #         output: Self::Output,
//! #         _ctx: &worker_sdk::RequestContext,
//! #     ) -> Result<worker_sdk::WorkerResponse, worker_sdk::BackendError> {
//! #         worker_sdk::WorkerResponse::json(&output).map_err(|error| {
//! #             worker_sdk::BackendError::internal(format!("encode response: {error}"))
//! #         })
//! #     }
//! # }
//! fn main() -> Result<(), worker_runtime::WorkerError> {
//!     WorkerBuilder::new(Echo).run()?;
//!     Ok(())
//! }
//! ```

pub mod pb;
pub mod runtime;

pub use runtime::{run, WorkerBuilder, WorkerError};
