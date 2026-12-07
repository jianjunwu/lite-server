//! WebSocket bidi transport.
//!
//! Maps the WS bidi frame protocol (docs/streaming.md) onto the split
//! [`BidiTransport`] IO contract: open = Text JSON first frame, chunks =
//! Binary frames, close = Text `{"type": "close"}`; server-to-client Binary is
//! [`BidiFrame::Data`], Text `{"done": true}` is [`BidiFrame::Done`], and
//! `{"error": ...}` is [`BidiFrame::Error`]. Unknown Text frames are tolerated.

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use serde_json::json;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

use crate::bidi::{BidiFrame, BidiReader, BidiTransport, BidiWriter};
use crate::runner::RequestError;
use crate::spec::{BidiOptions, Target};
use crate::targets::TargetError;
use crate::ws::{map_connect_error, map_read_error, parse_control, Control};

type WsSocket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Opens one WebSocket connection per bidi session.
pub struct BidiWsTransport {
    url: String,
    headers: Vec<(HeaderName, HeaderValue)>,
    connect_timeout_ms: u64,
}

impl BidiWsTransport {
    /// Build a WS bidi transport from the shared target and bidi options.
    ///
    /// # Errors
    ///
    /// Returns [`TargetError::Build`] when a configured header is invalid.
    pub fn new(target: &Target, _options: &BidiOptions) -> Result<Self, TargetError> {
        let mut headers = Vec::with_capacity(target.headers.len());
        for (name, value) in &target.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                TargetError::Build(format!("invalid header name {name:?}: {error}"))
            })?;
            let value = HeaderValue::from_str(value).map_err(|error| {
                TargetError::Build(format!("invalid header value {value:?}: {error}"))
            })?;
            headers.push((name, value));
        }
        Ok(Self {
            url: target.url.clone(),
            headers,
            connect_timeout_ms: target.connect_timeout_ms,
        })
    }
}

#[async_trait]
impl BidiTransport for BidiWsTransport {
    async fn open(&self) -> Result<(Box<dyn BidiWriter>, Box<dyn BidiReader>), RequestError> {
        let mut request = self
            .url
            .as_str()
            .into_client_request()
            .map_err(|_error| RequestError::Connect)?;
        for (name, value) in &self.headers {
            request.headers_mut().insert(name.clone(), value.clone());
        }

        let connect = connect_async(request);
        let connect_timeout = Duration::from_millis(self.connect_timeout_ms);
        let socket = match tokio::time::timeout(connect_timeout, connect).await {
            Err(_) => return Err(RequestError::Timeout),
            Ok(Err(error)) => return Err(map_connect_error(error)),
            Ok(Ok((socket, _response))) => socket,
        };

        let (sink, stream) = socket.split();
        Ok((
            Box::new(BidiWsWriter { sink }),
            Box::new(BidiWsReader { stream }),
        ))
    }
}

struct BidiWsWriter {
    sink: SplitSink<WsSocket, Message>,
}

#[async_trait]
impl BidiWriter for BidiWsWriter {
    async fn send_open(&mut self, payload: &[u8]) -> Result<(), RequestError> {
        let text = std::str::from_utf8(payload).map_err(|error| {
            RequestError::Unknown(format!("bidi open payload must be UTF-8: {error}"))
        })?;
        self.sink
            .send(Message::Text(text.to_owned()))
            .await
            .map_err(|_error| RequestError::Transport)
    }

    async fn send_chunk(&mut self, payload: &[u8]) -> Result<(), RequestError> {
        self.sink
            .send(Message::Binary(payload.to_vec()))
            .await
            .map_err(|_error| RequestError::Transport)
    }

    async fn send_close(&mut self) -> Result<(), RequestError> {
        self.sink
            .send(Message::Text(json!({"type": "close"}).to_string()))
            .await
            .map_err(|_error| RequestError::Transport)
    }
}

struct BidiWsReader {
    stream: SplitStream<WsSocket>,
}

#[async_trait]
impl BidiReader for BidiWsReader {
    async fn recv(&mut self) -> Result<BidiFrame, RequestError> {
        loop {
            match self.stream.next().await {
                None => {
                    return Ok(BidiFrame::Error(String::from(
                        "websocket closed before done",
                    )))
                }
                Some(Err(error)) => return Err(map_read_error(error)),
                Some(Ok(Message::Binary(bytes))) => return Ok(BidiFrame::Data(Bytes::from(bytes))),
                Some(Ok(Message::Text(text))) => match parse_control(&text) {
                    Some(Control::Error(message)) => return Ok(BidiFrame::Error(message)),
                    Some(Control::Done) => return Ok(BidiFrame::Done),
                    None => {}
                },
                Some(Ok(Message::Close(_))) => {
                    return Ok(BidiFrame::Error(String::from(
                        "websocket closed before done",
                    )))
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
            }
        }
    }
}
