//! Backend and callback traits for lite-server worker authors.
//!
//! A backend implements [`Backend`] and is launched by the runtime; optional
//! typed OpenAI adapters implement [`ChatBackend`].

pub mod backend;
pub mod callback;
pub mod chat;
#[cfg(feature = "json-schema")]
mod json_schema;

pub use backend::Backend;
pub use callback::{Callback, CallbackFlow, StreamCloseReason};
pub use chat::ChatBackend;
#[cfg(feature = "json-schema")]
pub use json_schema::{JsonSchemaError, JsonSchemaValidator};
