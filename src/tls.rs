//! Compatibility surface for TLS.
//!
//! The certificate store lives in `transport-common::tls`, the axum-server
//! acceptors in `transport-http::tls`, and the tonic incoming stream in
//! `transport-grpc::tls`. This module keeps `lite_server::tls` working.

pub use crate::request_context::TlsClientPrincipal;
pub use transport_common::tls::{
    principal_from_cert, spawn_cert_reloader, TlsConfigStore, TlsProtocol,
};
pub use transport_grpc::tls::tls_incoming;
pub use transport_http::tls::{CountedTlsStream, InjectPrincipal, RotatingTlsAcceptor};
