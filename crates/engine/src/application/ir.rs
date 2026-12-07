//! Boundary IR facade.
//!
//! The IR, codec contract, registry, and canonical errors live in the leaf
//! `client-protocol` crate. This module keeps the existing
//! `crate::application::ir::...` paths source-compatible inside the core.

pub use client_protocol::*;
