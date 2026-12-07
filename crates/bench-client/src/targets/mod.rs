//! Transport adapters that drive the unary, streaming, and bidi runners.
//!
//! [`build_unary_target`] selects a unary adapter from a [`BenchSpec`];
//! [`build_stream_target`] selects a streaming one; [`build_bidi_target`]
//! selects a session-oriented bidi transport. HTTP/2 bidi targets still report
//! [`TargetError::Unsupported`] until that transport lands.

pub mod grpc;
pub mod http;

use thiserror::Error;

use crate::bidi::BidiTransport;
use crate::bidi_grpc::BidiGrpcTransport;
use crate::bidi_ws::BidiWsTransport;
use crate::runner::UnaryTarget;
use crate::spec::{BenchSpec, GrpcMethod, TargetKind};
use crate::sse::SseTarget;
use crate::stream::StreamTarget;
use crate::ws::WsTarget;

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

/// Build the streaming transport selected by `spec`.
///
/// # Errors
///
/// Returns [`TargetError::Unsupported`] for unary target kinds, and
/// [`TargetError::Build`] when the HTTP client or tokenizer cannot be built.
pub fn build_stream_target(spec: &BenchSpec) -> Result<Box<dyn StreamTarget>, TargetError> {
    match spec.target.kind {
        TargetKind::Sse => Ok(Box::new(SseTarget::new(&spec.target, &spec.stream)?)),
        TargetKind::Ws => Ok(Box::new(WsTarget::new(&spec.target, &spec.stream)?)),
        TargetKind::Http => Err(TargetError::Unsupported(String::from(
            "http is a unary target; use the unary runner",
        ))),
        TargetKind::Grpc => Err(TargetError::Unsupported(String::from(
            "grpc is a unary target; use the unary runner",
        ))),
        TargetKind::H2Bidi => Err(TargetError::Unsupported(String::from(
            "h2_bidi is not yet supported by the Rust client",
        ))),
    }
}

/// Build the bidi transport selected by `spec`.
///
/// A WS target always yields a WebSocket transport; a gRPC target only when
/// its method is `BidiStream`.
///
/// # Errors
///
/// Returns [`TargetError::Unsupported`] for non-bidi target kinds and gRPC
/// methods, and [`TargetError::Build`] when the transport cannot be built or
/// its channel cannot connect.
pub async fn build_bidi_target(spec: &BenchSpec) -> Result<Box<dyn BidiTransport>, TargetError> {
    match spec.target.kind {
        TargetKind::Ws => Ok(Box::new(BidiWsTransport::new(
            &spec.target,
            &spec.target.bidi,
        )?)),
        TargetKind::Grpc => match spec.target.grpc.method {
            GrpcMethod::BidiStream => Ok(Box::new(BidiGrpcTransport::new(&spec.target).await?)),
            GrpcMethod::Infer | GrpcMethod::StreamInfer => Err(TargetError::Unsupported(
                String::from("grpc bidi requires grpc.method = bidi_stream"),
            )),
        },
        TargetKind::H2Bidi => Err(TargetError::Unsupported(String::from(
            "h2_bidi is not yet supported by the Rust client",
        ))),
        TargetKind::Http | TargetKind::Sse => Err(TargetError::Unsupported(String::from(
            "target kind does not support bidi sessions",
        ))),
    }
}
