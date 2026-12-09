//! Backend and callback traits for lite-server worker authors.
//!
//! A backend implements [`Backend`] and is launched by the runtime; optional
//! typed OpenAI adapters implement [`ChatBackend`].

pub mod backend;
pub mod batch;
pub mod callbacks;
pub mod chat;
#[cfg(feature = "json-schema")]
mod json_schema;

pub use backend::{Backend, StageOutcome};
pub use batch::BatchOps;
pub use callbacks::{Callback, CallbackFlow, StreamCloseReason};
pub use chat::ChatBackend;
#[cfg(feature = "json-schema")]
pub use json_schema::{JsonSchemaError, JsonSchemaValidator};
// Re-exported so downstream `BatchOps` impls and call sites pin the same
// ndarray version the feature was built with.
#[cfg(feature = "ndarray")]
pub use ndarray;
