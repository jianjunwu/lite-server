//! Shared typed identifiers for the lite-server core and worker boundaries.
//!
//! The crate is a dependency-free leaf so both the engine and the worker crates
//! can name the same ID types without introducing an inverted dependency edge.

mod error;
mod model;
mod request;
mod sequence;
mod version;

pub use error::IdError;
pub use model::ModelId;
pub use request::RequestId;
pub use sequence::SequenceId;
pub use version::VersionId;
