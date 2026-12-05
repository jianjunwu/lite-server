//! Public facade for the worker wire contract.
//!
//! The definitions live in the short-named internal crate `worker-protocol`;
//! this facade keeps the published `lite_server_worker_protocol::...` paths
//! source-compatible.

pub use worker_protocol::*;
