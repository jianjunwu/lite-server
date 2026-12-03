pub mod zmq;

use crate::error::AppError;
use liteserver_proto::liteserver as pb;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

/// Derive a deterministic localhost port from a path string (Windows only).
/// Used as a fallback when Unix Domain Sockets are not available.
/// Uses FNV-1a for cross-language consistency.
#[cfg(windows)]
pub fn derive_port_from_path(path: &str) -> u16 {
    let mut hash: u32 = 0x811c9dc5;
    for b in path.bytes() {
        hash ^= b as u32;
        hash = hash.wrapping_mul(0x01000193);
    }
    30000 + (hash % 30000) as u16
}

/// Outbound transport to one worker process.
///
/// The queue and the worker supervisor depend on this port, not on the ZMQ
/// client. It is object-safe so a slot can hold any transport implementation;
/// the concrete adapter lives in [`zmq`] (or a future external-backend
/// connector) and is erased at the composition boundary with
/// [`into_transport`].
///
/// This trait is sealed: only the engine crate may implement it.
#[async_trait::async_trait]
pub trait WorkerTransport: crate::sealed::Sealed + Send + Sync {
    /// Send a unary/batch request and wait for one response.
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError>;

    /// Like [`Self::send`], but the response wait is bounded by `timeout`
    /// instead of the transport's own backstop.
    async fn send_with_timeout(
        &self,
        request: pb::Request,
        timeout: Duration,
    ) -> Result<pb::Response, AppError>;

    /// Send a streaming request and receive chunks on the returned channel.
    async fn send_stream(
        &self,
        request: pb::Request,
        stream_id: ids::StreamId,
    ) -> Result<mpsc::Receiver<pb::StreamResponse>, AppError>;

    /// Fail every in-flight request immediately (the worker process is gone).
    fn fail_all(&self, reason: &str);

    /// Grace-cancel every in-flight stream, keeping routes for wrap-up output.
    fn graceful_cancel_all(&self, reason: &str, grace_ms: u32);
}

/// Erase the concrete ZMQ client at the queue boundary.
#[must_use]
pub fn into_transport(client: Arc<zmq::WorkerZmqClient>) -> Arc<dyn WorkerTransport> {
    client
}

/// Erase a concrete client list at the queue boundary.
#[must_use]
pub fn into_transports(clients: Vec<Arc<zmq::WorkerZmqClient>>) -> Vec<Arc<dyn WorkerTransport>> {
    clients.into_iter().map(into_transport).collect()
}
