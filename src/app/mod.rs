//! Composition root.
//!
//! `app` assembles concrete adapters (registry, queue, worker supervisor,
//! transports) into the shared state the HTTP/gRPC adapters receive. Domain
//! and application code must not depend on this module; the dependency gate
//! keeps the transport adapters free of domain logic, and H3 narrows the
//! inference path to `application::InferenceDeps`.

pub mod state;

pub use state::AppState;
