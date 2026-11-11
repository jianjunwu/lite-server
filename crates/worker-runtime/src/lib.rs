//! ZMQ worker runtime for lite-server backends.
//!
//! The runtime speaks the `liteserver` protobuf data plane over the same PAIR
//! endpoint as the Python worker and emits the v2 handshake.
//!
//! ```no_run
//! use worker_backend::Backend;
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
//! #         _request: worker_sdk::InboundRequest,
//! #         _ctx: &worker_sdk::RequestContext,
//! #     ) -> Result<Self::Input, worker_sdk::BackendError> { unimplemented!() }
//! #     async fn predict(
//! #         &self,
//! #         _input: Self::Input,
//! #         _ctx: &worker_sdk::RequestContext,
//! #     ) -> Result<Self::Output, worker_sdk::BackendError> { unimplemented!() }
//! #     async fn encode_response(
//! #         &self,
//! #         _output: Self::Output,
//! #         _ctx: &worker_sdk::RequestContext,
//! #     ) -> Result<worker_sdk::WorkerResponse, worker_sdk::BackendError> { unimplemented!() }
//! # }
//! fn main() {
//!     worker_runtime::run(Echo).expect("worker");
//! }
//! ```

pub mod pb;
pub mod runtime;

pub use runtime::{run, WorkerBuilder, WorkerError};
