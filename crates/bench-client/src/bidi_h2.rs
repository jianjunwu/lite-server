//! HTTP/2 cleartext bidi transport.
//!
//! Maps the h2 `/bidi` endpoint onto the split [`BidiTransport`] IO contract.
//! One TCP connection carries one prior-knowledge h2c session; outbound and
//! inbound DATA payloads are LPM frames around `BidiChunk` protobuf messages.
//! An h2 stream that ends before a close frame is an abnormal session end.

use std::collections::VecDeque;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use h2::client::ResponseFuture;
use h2::SendStream;
use http::header::{HeaderName, HeaderValue, CONTENT_TYPE};
use http::Request;
use liteserver_proto::liteserver::bidi_chunk::Payload;
use liteserver_proto::liteserver::{BidiChunk, BidiClose, BidiData, BidiOpen};
use prost::Message;
use thiserror::Error;
use url::Url;

use crate::bidi::{BidiFrame, BidiReader, BidiTransport, BidiWriter};
use crate::runner::RequestError;
use crate::spec::Target;
use crate::targets::TargetError;

/// Largest accepted LPM payload, matching the streaming protocol cap.
pub const MAX_LPM_FRAME: usize = 16 * 1024 * 1024;

/// Malformed inbound LPM framing.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LpmError {
    /// Only unflagged (flag byte zero) frames are valid on this protocol.
    #[error("LPM flag must be 0, got {0}")]
    NonZeroFlag(u8),
    /// The declared payload length exceeds [`MAX_LPM_FRAME`].
    #[error("LPM frame too large: {0}")]
    FrameTooLarge(u32),
}

/// Encode one LPM frame: 1-byte flag (zero) + 4-byte big-endian length.
#[must_use]
pub fn encode_lpm(payload: &[u8]) -> Bytes {
    let mut frame = BytesMut::with_capacity(5 + payload.len());
    frame.put_u8(0);
    frame.put_u32(payload.len() as u32);
    frame.put_slice(payload);
    frame.freeze()
}

/// Stateful LPM frame decoder.
///
/// Bytes accumulate across [`LpmDecoder::feed`] calls, so an h2 DATA frame may
/// split or join protocol frames. Completed payloads are copied out and the
/// consumed prefix is compacted once per feed, avoiding a drain per frame.
#[derive(Debug, Default)]
pub struct LpmDecoder {
    buffer: Vec<u8>,
    read: usize,
}

impl LpmDecoder {
    /// Create an empty decoder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Append bytes and return every complete payload they finish.
    ///
    /// # Errors
    ///
    /// Returns [`LpmError`] for a nonzero flag byte or a declared length above
    /// [`MAX_LPM_FRAME`].
    pub fn feed(&mut self, data: &[u8]) -> Result<Vec<Bytes>, LpmError> {
        if self.read > 0 {
            self.buffer.drain(..self.read);
            self.read = 0;
        }
        self.buffer.extend_from_slice(data);

        let mut frames = Vec::new();
        loop {
            let available = self.buffer.len() - self.read;
            if available < 5 {
                break;
            }
            let flag = self.buffer[self.read];
            if flag != 0 {
                return Err(LpmError::NonZeroFlag(flag));
            }
            let length = u32::from_be_bytes([
                self.buffer[self.read + 1],
                self.buffer[self.read + 2],
                self.buffer[self.read + 3],
                self.buffer[self.read + 4],
            ]);
            if length as usize > MAX_LPM_FRAME {
                return Err(LpmError::FrameTooLarge(length));
            }
            let total = 5 + length as usize;
            if available < total {
                break;
            }
            let start = self.read + 5;
            let end = self.read + total;
            frames.push(Bytes::copy_from_slice(&self.buffer[start..end]));
            self.read = end;
        }

        if self.read > 0 {
            self.buffer.drain(..self.read);
            self.read = 0;
        }
        Ok(frames)
    }
}

/// Opens one prior-knowledge h2c connection per bidi session.
pub struct BidiH2Transport {
    host: String,
    port: u16,
    authority: String,
    path: String,
    headers: Vec<(HeaderName, HeaderValue)>,
    connect_timeout_ms: u64,
}

impl BidiH2Transport {
    /// Build an h2c transport from the target URL and configured headers.
    ///
    /// The URL scheme must be `http` (no TLS or upgrade negotiation), and it
    /// must carry a host. Header names are lowercased because HTTP/2 requires
    /// lowercase field names.
    ///
    /// # Errors
    ///
    /// Returns [`TargetError::Build`] when the URL is not a valid absolute
    /// `http` URL with a host, or when a configured header is invalid.
    pub fn new(target: &Target) -> Result<Self, TargetError> {
        let url = Url::parse(&target.url).map_err(|error| {
            TargetError::Build(format!("invalid h2 bidi URL {:?}: {error}", target.url))
        })?;
        if url.scheme() != "http" {
            return Err(TargetError::Build(format!(
                "h2 bidi requires an http URL, got scheme {:?}",
                url.scheme()
            )));
        }
        let host = url.host_str().ok_or_else(|| {
            TargetError::Build(format!("h2 bidi URL {:?} has no host", target.url))
        })?;
        let port = url.port_or_known_default().ok_or_else(|| {
            TargetError::Build(format!("h2 bidi URL {:?} has no port", target.url))
        })?;
        let authority = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let mut path = url.path().to_owned();
        if let Some(query) = url.query() {
            path.push('?');
            path.push_str(query);
        }

        let mut headers = Vec::with_capacity(target.headers.len());
        for (name, value) in &target.headers {
            let lower = name.to_ascii_lowercase();
            let header_name = HeaderName::from_bytes(lower.as_bytes()).map_err(|error| {
                TargetError::Build(format!("invalid header name {name:?}: {error}"))
            })?;
            let header_value = HeaderValue::from_str(value).map_err(|error| {
                TargetError::Build(format!("invalid header value {value:?}: {error}"))
            })?;
            headers.push((header_name, header_value));
        }

        Ok(Self {
            host: host.to_owned(),
            port,
            authority,
            path,
            headers,
            connect_timeout_ms: target.connect_timeout_ms,
        })
    }
}

#[async_trait]
impl BidiTransport for BidiH2Transport {
    async fn open(&self) -> Result<(Box<dyn BidiWriter>, Box<dyn BidiReader>), RequestError> {
        let connect = tokio::net::TcpStream::connect((self.host.as_str(), self.port));
        let tcp =
            match tokio::time::timeout(Duration::from_millis(self.connect_timeout_ms), connect)
                .await
            {
                Err(_) => return Err(RequestError::Timeout),
                Ok(Err(_)) => return Err(RequestError::Connect),
                Ok(Ok(tcp)) => tcp,
            };

        let (mut send_request, connection) = h2::client::handshake(tcp)
            .await
            .map_err(|_| RequestError::Transport)?;
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::debug!(%error, "h2 bidi connection closed");
            }
        });

        let mut request = Request::builder()
            .method(http::Method::POST)
            .uri(format!("http://{}{}", self.authority, self.path))
            .header(CONTENT_TYPE, "application/x-lite-bidi");
        for (name, value) in &self.headers {
            request = request.header(name, value);
        }
        let request = request.body(()).map_err(|_| RequestError::Transport)?;

        let (response, send) = send_request
            .send_request(request, false)
            .map_err(|_| RequestError::Transport)?;

        Ok((
            Box::new(H2Writer { send }),
            Box::new(H2Reader {
                response: Some(response),
                body: None,
                decoder: LpmDecoder::new(),
                pending: VecDeque::new(),
            }),
        ))
    }
}

struct H2Writer {
    send: SendStream<Bytes>,
}

impl H2Writer {
    async fn send_frame(&mut self, chunk: BidiChunk, end_stream: bool) -> Result<(), RequestError> {
        let payload = chunk.encode_to_vec();
        let frame = encode_lpm(&payload);
        let len = frame.len();
        if len == 0 {
            return self
                .send
                .send_data(Bytes::new(), end_stream)
                .map_err(|_| RequestError::Transport);
        }

        // Reserve the whole LPM frame, but emit it in whatever capacity the
        // peer window allows. A frame larger than the initial window would
        // otherwise wait for capacity that can never arrive until we send
        // something for the peer to acknowledge.
        self.send.reserve_capacity(len);
        let mut offset = 0;
        while offset < len {
            while self.send.capacity() == 0 {
                match std::future::poll_fn(|cx| self.send.poll_capacity(cx)).await {
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => return Err(RequestError::Transport),
                }
            }
            let available = self.send.capacity().min(len - offset);
            let is_last = offset + available == len;
            self.send
                .send_data(
                    frame.slice(offset..offset + available),
                    end_stream && is_last,
                )
                .map_err(|_| RequestError::Transport)?;
            offset += available;
        }
        Ok(())
    }
}

#[async_trait]
impl BidiWriter for H2Writer {
    async fn send_open(&mut self, payload: &[u8]) -> Result<(), RequestError> {
        // The URL carries model and version; only initial_data is meaningful.
        let chunk = BidiChunk {
            stream_id: String::new(),
            payload: Some(Payload::Open(BidiOpen {
                model_name: String::new(),
                version: String::new(),
                initial_data: Bytes::copy_from_slice(payload),
                sequence_id: None,
                headers: Default::default(),
            })),
        };
        self.send_frame(chunk, false).await
    }

    async fn send_chunk(&mut self, payload: &[u8]) -> Result<(), RequestError> {
        let chunk = BidiChunk {
            stream_id: String::new(),
            payload: Some(Payload::Data(BidiData {
                data: Bytes::copy_from_slice(payload),
            })),
        };
        self.send_frame(chunk, false).await
    }

    async fn send_close(&mut self) -> Result<(), RequestError> {
        let chunk = BidiChunk {
            stream_id: String::new(),
            payload: Some(Payload::Close(BidiClose {})),
        };
        self.send_frame(chunk, true).await
    }
}

struct H2Reader {
    response: Option<ResponseFuture>,
    body: Option<h2::RecvStream>,
    decoder: LpmDecoder,
    pending: VecDeque<BidiFrame>,
}

#[async_trait]
impl BidiReader for H2Reader {
    async fn recv(&mut self) -> Result<BidiFrame, RequestError> {
        if let Some(frame) = self.pending.pop_front() {
            return Ok(frame);
        }

        if self.body.is_none() {
            let response = self
                .response
                .take()
                .ok_or_else(|| RequestError::Stream(String::from("h2 response already consumed")))?
                .await
                .map_err(|_| RequestError::Transport)?;
            if response.status().as_u16() != 200 {
                return Err(RequestError::Status(response.status().as_u16()));
            }
            self.body = Some(response.into_body());
        }
        let body = self
            .body
            .as_mut()
            .ok_or_else(|| RequestError::Stream(String::from("h2 response already consumed")))?;

        loop {
            match body.data().await {
                Some(Ok(chunk)) => {
                    // h2 only advances its receive window when the caller
                    // releases consumed capacity, so a stream with more than
                    // one window of DATA would stall without this.
                    body.flow_control()
                        .release_capacity(chunk.len())
                        .map_err(|_| RequestError::Transport)?;
                    let payloads = self
                        .decoder
                        .feed(&chunk)
                        .map_err(|error| RequestError::Stream(format!("LPM decode: {error}")))?;
                    for payload in payloads {
                        let chunk = BidiChunk::decode(payload.as_ref()).map_err(|error| {
                            RequestError::Stream(format!("invalid BidiChunk: {error}"))
                        })?;
                        match chunk.payload {
                            Some(Payload::Data(data)) => {
                                self.pending.push_back(BidiFrame::Data(data.data));
                            }
                            Some(Payload::Close(_)) => {
                                self.pending.push_back(BidiFrame::Done);
                            }
                            Some(Payload::Error(error)) => {
                                self.pending.push_back(BidiFrame::Error(error.message));
                            }
                            // Server opens are not part of the response shape;
                            // tolerate them like the gRPC target.
                            Some(Payload::Open(_)) | None => {}
                        }
                    }
                    if let Some(frame) = self.pending.pop_front() {
                        return Ok(frame);
                    }
                }
                Some(Err(_)) => return Err(RequestError::Transport),
                None => {
                    return Err(RequestError::Stream(String::from(
                        "h2 stream ended without close frame",
                    )))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lpm_roundtrip_handles_multiple_frames() {
        let raw = [encode_lpm(b"hello"), encode_lpm(b"world")].concat();

        let frames = LpmDecoder::new().feed(&raw).unwrap();

        assert_eq!(
            frames,
            vec![Bytes::from_static(b"hello"), Bytes::from_static(b"world")]
        );
    }

    #[test]
    fn lpm_decoder_buffers_partial_frames_and_empty_payloads() {
        let mut decoder = LpmDecoder::new();
        let raw = encode_lpm(b"0123456789");
        assert!(decoder.feed(&raw[..7]).unwrap().is_empty());
        assert_eq!(
            decoder.feed(&raw[7..]).unwrap(),
            vec![Bytes::from_static(b"0123456789")]
        );
        assert_eq!(
            decoder.feed(&encode_lpm(b"")).unwrap(),
            vec![Bytes::from_static(b"")]
        );
    }

    #[test]
    fn lpm_decoder_rejects_nonzero_flags() {
        let mut decoder = LpmDecoder::new();
        assert_eq!(
            decoder.feed(b"\x01\x00\x00\x00\x02ab"),
            Err(LpmError::NonZeroFlag(1))
        );
    }

    #[test]
    fn lpm_decoder_rejects_oversize_frames() {
        let mut decoder = LpmDecoder::new();
        let header = {
            let mut header = BytesMut::new();
            header.put_u8(0);
            header.put_u32(MAX_LPM_FRAME as u32 + 1);
            header
        };
        assert_eq!(
            decoder.feed(&header),
            Err(LpmError::FrameTooLarge(MAX_LPM_FRAME as u32 + 1))
        );
    }
}
