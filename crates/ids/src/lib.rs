//! Shared scalar boundary vocabulary for the lite-server core and worker
//! boundaries: typed identifiers plus the `RetryClass` retry vocabulary.
//!
//! The crate is a dependency-free leaf so the engine, transport, and worker
//! crates can name the same types without introducing an inverted dependency
//! edge.

mod error;
mod model;
mod request;
mod retry;
mod route;
mod sequence;
mod stream;
mod version;
mod worker;

pub use error::IdError;
pub use model::ModelId;
pub use request::RequestId;
pub use retry::RetryClass;
pub use route::RouteId;
pub use sequence::SequenceId;
pub use stream::StreamId;
pub use version::VersionId;
pub use worker::WorkerId;
