//! Unary gRPC target backed by the generated `LiteServer` client.

use std::time::Duration;

use bytes::Bytes;
use liteserver_proto::liteserver::InferRequest;
use serde_json::Value;
use tonic::transport::{Channel, Endpoint};

use crate::runner::{RequestError, UnaryTarget};
use crate::spec::Target;
use crate::targets::TargetError;

/// Generated tonic stubs for the liteserver service.
///
/// The binary uses the client half; integration tests use the server half to
/// stand up an in-process service. Every generated RPC returns `Status`, so
/// the generated methods opt out of the missing-errors-doc lint.
#[allow(dead_code, clippy::missing_errors_doc)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/liteserver.rs"));
}

use proto::lite_server_client::LiteServerClient;

/// Sends each payload as a serialized unary `Infer` request.
///
/// Each request builds a client over a clone of the shared channel. Tonic
/// clients require `&mut self`, but the channel multiplexes concurrent calls,
/// so per-request clients preserve concurrency without a lock.
pub struct GrpcTarget {
    channel: Channel,
    model_name: String,
    version: String,
}

impl GrpcTarget {
    /// Connect a channel using the target's connect and read timeouts.
    ///
    /// The channel is connected eagerly so configuration and reachability
    /// failures surface here rather than on the first measured request.
    ///
    /// # Errors
    ///
    /// Returns [`TargetError::Build`] when the endpoint URL is invalid or the
    /// connection cannot be established.
    pub async fn new(target: &Target) -> Result<Self, TargetError> {
        let endpoint = Endpoint::from_shared(target.url.clone())
            .map_err(|error| {
                TargetError::Build(format!("invalid gRPC endpoint {:?}: {error}", target.url))
            })?
            .connect_timeout(Duration::from_millis(target.connect_timeout_ms))
            .timeout(Duration::from_millis(target.read_timeout_ms));

        let channel = endpoint.connect().await.map_err(|error| {
            TargetError::Build(format!(
                "failed to connect to gRPC endpoint {:?}: {error}",
                target.url
            ))
        })?;

        Ok(Self {
            channel,
            model_name: target.grpc.model_name.clone(),
            version: target.grpc.version.clone(),
        })
    }
}

#[async_trait::async_trait]
impl UnaryTarget for GrpcTarget {
    async fn send(&self, payload: &Value) -> Result<(), RequestError> {
        let data = serde_json::to_vec(payload)
            .map_err(|error| RequestError::Unknown(format!("serialize payload: {error}")))?;
        let request = InferRequest {
            model_name: self.model_name.clone(),
            version: self.version.clone(),
            data: Bytes::from(data),
            headers: Default::default(),
            sequence_id: None,
        };

        let mut client = LiteServerClient::new(self.channel.clone());
        client
            .infer(request)
            .await
            .map(|_| ())
            .map_err(|status| RequestError::Grpc(status.message().to_string()))
    }
}
