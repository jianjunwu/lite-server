//! Narrow worker-stream port consumed by the streaming use case.
//!
//! The application layer orchestrates stream lifetime but must not name the
//! ZMQ client, the worker supervisor, or a transport type. This port exposes
//! exactly what the direct worker path needs: open a stream, receive worker
//! frames, and cancel it. The ensemble path keeps its own executor (it opens
//! several streams through the DAG) and does not go through this port.
//!
//! The port is consumer-defined and deliberately small: a fake in an
//! application test implements only these methods.

use crate::error::AppError;
use bytes::Bytes;
use ids::StreamId;
use liteserver_proto::liteserver as pb;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Direct worker-stream open request.
pub struct WorkerStreamOpen {
    pub model: String,
    pub version: String,
    pub payload: Bytes,
    pub meta: pb::RequestMeta,
    /// `true` for a decoupled stream (`predict_decoupled` lifetime).
    pub decoupled: bool,
}

/// Bidirectional worker-stream open request (h2 bidi).
///
/// Two differences from [`WorkerStreamOpen`]: the open frame sets
/// `StreamOpen.bidi` so the worker routes to its bidi backend, and the
/// transport owns the stream id — the h2 `http-bidi-<uuid>` form is
/// documented on the wire (`docs/streaming.md`), so the caller generates it.
pub struct BidiStreamOpen {
    pub model: String,
    pub version: String,
    pub payload: Bytes,
    pub meta: pb::RequestMeta,
    pub stream_id: StreamId,
}

/// Why a receive call stopped waiting instead of yielding a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamRecvElapsed {
    /// The overall request deadline elapsed.
    Deadline,
    /// The chunk-idle budget elapsed.
    Idle,
    /// The time-to-first-chunk bound elapsed before any chunk arrived.
    FirstChunk,
}

/// A live worker stream. Dropping it releases the worker slot's in-flight
/// guard, so the forward task must own it for the stream's lifetime.
///
/// This trait is sealed: only the engine crate may implement it.
#[async_trait::async_trait]
pub trait WorkerStreamSession: crate::sealed::Sealed + Send {
    fn stream_id(&self) -> &StreamId;

    /// Receive the next worker frame.
    ///
    /// `Ok(None)` is a worker EOF; `Err` reports which budget elapsed.
    async fn recv(
        &mut self,
        deadline: Option<Instant>,
        idle: Option<Duration>,
        first_chunk_deadline: Option<Instant>,
    ) -> Result<Option<pb::StreamResponse>, StreamRecvElapsed>;

    /// Cloneable cancel handle that outlives the session (teardown / panic).
    fn handle(&self) -> Arc<dyn WorkerStreamHandle>;
}

/// Cancellation handle for one opened stream.
///
/// This trait is sealed: only the engine crate may implement it.
#[async_trait::async_trait]
pub trait WorkerStreamHandle: crate::sealed::Sealed + Send + Sync {
    fn stream_id(&self) -> &StreamId;

    /// Forward one client chunk to the worker (WS bidirectional input).
    ///
    /// # Errors
    ///
    /// Returns the transport error when the command queue is closed/full or
    /// the worker actor rejects the send. A failed chunk delivery truncates
    /// the client's input, so the caller must terminate the session with a
    /// terminal error instead of continuing.
    async fn send_chunk(&self, data: Bytes) -> Result<(), AppError>;

    /// Gracefully end the worker's input side (WS app-level close).
    ///
    /// # Errors
    ///
    /// As [`Self::send_chunk`]. A lost half-close leaves the worker waiting
    /// for input it will never receive, so the caller must surface it.
    async fn close(&self) -> Result<(), AppError>;

    /// Cancel on the worker that owns the stream (targeted).
    async fn cancel(&self);

    /// Cancel on every worker of the model/version (best effort).
    ///
    /// Coupled SSE uses this legacy broadcast: workers that do not own the
    /// stream ignore it, and it reaches a stream whose owning worker was
    /// recycled between open and teardown.
    async fn cancel_all(&self);
}

/// Result of opening a direct worker stream.
pub struct OpenedWorkerStream {
    pub session: Box<dyn WorkerStreamSession>,
    /// Index of the worker that owns the stream, so the transport can record
    /// it on the request span.
    pub worker_id: u32,
}

/// Opens direct worker streams. Implemented by the worker outbound adapter.
///
/// This trait is sealed: only the engine crate may implement it.
#[async_trait::async_trait]
pub trait WorkerStreamPort: crate::sealed::Sealed + Send + Sync {
    /// Open one direct worker stream.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] for an invalid model/version name,
    /// [`AppError::ModelNotFound`] when the version is not loaded,
    /// [`AppError::ModelNotReady`] when no worker can accept the stream,
    /// [`AppError::WorkerRecycling`] while the target is draining, and
    /// [`AppError::WorkerCrashed`] / transport errors when the open frame
    /// cannot be delivered.
    async fn open(&self, request: WorkerStreamOpen) -> Result<OpenedWorkerStream, AppError>;

    /// Open one bidirectional worker stream. Selection, permits, and guard
    /// semantics are identical to [`Self::open`]; only the open frame
    /// (`StreamOpen.bidi = true`) and the stream-id ownership differ.
    ///
    /// # Errors
    ///
    /// Identical to [`Self::open`].
    async fn open_bidi(&self, request: BidiStreamOpen) -> Result<OpenedWorkerStream, AppError>;
}
