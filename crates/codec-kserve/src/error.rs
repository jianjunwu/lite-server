//! Errors from the KServe binary/output encoding helpers.
//!
//! The codec crate cannot name the core `AppError`; the HTTP adapter maps this
//! type onto it at the boundary. The type lives in `client-protocol` so the
//! engine does not need a concrete codec dependency.

pub use client_protocol::error::CodecError;
