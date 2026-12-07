//! gRPC bidi transport over the `BidiStream` RPC.
//!
//! Maps the `BidiChunk{open,data,close,error}` wire protocol onto the split
//! [`BidiTransport`] IO contract. Outbound frames ride a bounded mpsc channel
//! consumed by the tonic client; inbound frames are read from the response
//! stream. An RPC that ends without a close frame is an abnormal session end.

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use liteserver_proto::liteserver::{bidi_chunk::Payload, BidiChunk, BidiClose, BidiData, BidiOpen};
use tokio::sync::mpsc::{self, Sender};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};

use crate::bidi::{BidiFrame, BidiReader, BidiTransport, BidiWriter};
use crate::runner::RequestError;
use crate::spec::Target;
use crate::targets::grpc::proto::lite_server_client::LiteServerClient;
use crate::targets::TargetError;

/// Opens one `BidiStream` RPC per bidi session.
pub struct BidiGrpcTransport {
    channel: Channel,
    model_name: String,
    version: String,
}

impl BidiGrpcTransport {
    /// Connect a channel using the target's connect timeout.
    ///
    /// Unlike the unary target, no overall per-RPC timeout is applied: a bidi
    /// session's stall budget is the orchestrator's per-frame idle timeout, so
    /// a channel-level deadline would truncate long but healthy sessions.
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
            .connect_timeout(Duration::from_millis(target.connect_timeout_ms));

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

#[async_trait]
impl BidiTransport for BidiGrpcTransport {
    async fn open(&self) -> Result<(Box<dyn BidiWriter>, Box<dyn BidiReader>), RequestError> {
        let (sender, receiver) = mpsc::channel::<BidiChunk>(64);
        // Start the RPC but do not await its headers: the server handler waits
        // for the first request frame before it can respond, and the producer
        // only sends the opening frame after open() returns. The writer's
        // send_open queues the real BidiOpen; the reader awaits the response
        // future on its first recv, after that frame is in the channel.
        let mut client = LiteServerClient::new(self.channel.clone());
        let response =
            tokio::spawn(async move { client.bidi_stream(ReceiverStream::new(receiver)).await });

        Ok((
            Box::new(BidiGrpcWriter {
                sender: Some(sender),
                model_name: self.model_name.clone(),
                version: self.version.clone(),
            }),
            Box::new(BidiGrpcReader {
                response: Some(response),
                inner: None,
            }),
        ))
    }
}

fn open_chunk(model_name: &str, version: &str, initial_data: Bytes) -> BidiChunk {
    BidiChunk {
        stream_id: String::new(),
        payload: Some(Payload::Open(BidiOpen {
            model_name: model_name.to_owned(),
            version: version.to_owned(),
            initial_data,
            sequence_id: None,
            headers: Default::default(),
        })),
    }
}

struct BidiGrpcWriter {
    sender: Option<Sender<BidiChunk>>,
    model_name: String,
    version: String,
}

impl BidiGrpcWriter {
    async fn write(&self, chunk: BidiChunk) -> Result<(), RequestError> {
        match &self.sender {
            Some(sender) => sender
                .send(chunk)
                .await
                .map_err(|_| RequestError::Stream(String::from("RPC request stream closed"))),
            None => Err(RequestError::Stream(String::from(
                "RPC request stream closed",
            ))),
        }
    }
}

#[async_trait]
impl BidiWriter for BidiGrpcWriter {
    async fn send_open(&mut self, payload: &[u8]) -> Result<(), RequestError> {
        self.write(open_chunk(
            &self.model_name,
            &self.version,
            Bytes::copy_from_slice(payload),
        ))
        .await
    }

    async fn send_chunk(&mut self, payload: &[u8]) -> Result<(), RequestError> {
        self.write(BidiChunk {
            stream_id: String::new(),
            payload: Some(Payload::Data(BidiData {
                data: Bytes::copy_from_slice(payload),
            })),
        })
        .await
    }

    async fn send_close(&mut self) -> Result<(), RequestError> {
        let chunk = BidiChunk {
            stream_id: String::new(),
            payload: Some(Payload::Close(BidiClose {})),
        };
        // Taking the sender drops it at the end of this call (or on an early
        // send error), closing the request stream so the server sees half-close.
        match self.sender.take() {
            Some(sender) => sender
                .send(chunk)
                .await
                .map_err(|_| RequestError::Stream(String::from("RPC request stream closed"))),
            None => Err(RequestError::Stream(String::from(
                "RPC request stream closed",
            ))),
        }
    }
}

struct BidiGrpcReader {
    response: Option<
        tokio::task::JoinHandle<
            Result<tonic::Response<tonic::Streaming<BidiChunk>>, tonic::Status>,
        >,
    >,
    inner: Option<tonic::Streaming<BidiChunk>>,
}

#[async_trait]
impl BidiReader for BidiGrpcReader {
    async fn recv(&mut self) -> Result<BidiFrame, RequestError> {
        if self.inner.is_none() {
            let handle = self
                .response
                .take()
                .ok_or_else(|| RequestError::Stream(String::from("bidi RPC already closed")))?;
            let response = handle
                .await
                .map_err(|error| RequestError::Grpc(error.to_string()))?
                .map_err(|status| RequestError::Grpc(status.message().to_string()))?;
            self.inner = Some(response.into_inner());
        }
        let inner = self
            .inner
            .as_mut()
            .ok_or_else(|| RequestError::Stream(String::from("bidi RPC already closed")))?;
        loop {
            match inner.message().await {
                Ok(Some(chunk)) => match chunk.payload {
                    Some(Payload::Data(data)) => return Ok(BidiFrame::Data(data.data)),
                    Some(Payload::Close(_)) => return Ok(BidiFrame::Done),
                    Some(Payload::Error(error)) => return Ok(BidiFrame::Error(error.message)),
                    // An "open" (or empty) frame from the server is not
                    // expected; tolerate it like the Python target.
                    Some(Payload::Open(_)) | None => {}
                },
                Ok(None) => {
                    return Err(RequestError::Stream(String::from(
                        "RPC ended without close frame",
                    )))
                }
                Err(status) => return Err(RequestError::Grpc(status.message().to_string())),
            }
        }
    }
}
