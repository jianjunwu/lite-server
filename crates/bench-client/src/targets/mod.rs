//! Transport adapters that drive the unary runner.
//!
//! [`build_unary_target`] selects an adapter from a [`BenchSpec`]. Only unary
//! transports are supported: streaming targets (SSE, WebSocket, HTTP/2 bidi,
//! and the gRPC streaming RPCs) report [`TargetError::Unsupported`].

pub mod grpc;
pub mod http;

use thiserror::Error;

use crate::runner::UnaryTarget;
use crate::spec::{BenchSpec, GrpcMethod, TargetKind};

pub use grpc::GrpcTarget;
pub use http::HttpTarget;

/// Failure that prevents a transport target from being constructed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TargetError {
    /// The client for the selected transport could not be built or connected.
    #[error("failed to build target: {0}")]
    Build(String),
    /// The selected target is not a unary transport this client executes.
    #[error("unsupported target: {0}")]
    Unsupported(String),
}

/// Build the unary transport selected by `spec`.
///
/// # Errors
///
/// Returns [`TargetError::Unsupported`] for streaming target kinds and
/// streaming gRPC methods, and [`TargetError::Build`] when the HTTP client or
/// gRPC channel cannot be constructed.
pub async fn build_unary_target(spec: &BenchSpec) -> Result<Box<dyn UnaryTarget>, TargetError> {
    match spec.target.kind {
        TargetKind::Http => Ok(Box::new(HttpTarget::new(&spec.target)?)),
        TargetKind::Grpc => match spec.target.grpc.method {
            GrpcMethod::Infer => Ok(Box::new(GrpcTarget::new(&spec.target).await?)),
            GrpcMethod::StreamInfer => Err(TargetError::Unsupported(String::from(
                "grpc StreamInfer is a streaming RPC; only unary Infer is supported",
            ))),
            GrpcMethod::BidiStream => Err(TargetError::Unsupported(String::from(
                "grpc BidiStream is a streaming RPC; only unary Infer is supported",
            ))),
        },
        TargetKind::Sse => Err(TargetError::Unsupported(String::from(
            "sse is a streaming target; only unary http and grpc targets are supported",
        ))),
        TargetKind::Ws => Err(TargetError::Unsupported(String::from(
            "websocket is a streaming target; only unary http and grpc targets are supported",
        ))),
        TargetKind::H2Bidi => Err(TargetError::Unsupported(String::from(
            "h2_bidi is a streaming target; only unary http and grpc targets are supported",
        ))),
    }
}
