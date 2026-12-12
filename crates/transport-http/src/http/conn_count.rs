//! Connection-lifetime accounting for plaintext sockets.
//!
//! The TLS path already ties its open-connection gauge to
//! `CountedTlsStream`'s Drop. Plaintext connections need the same ownership:
//! hyper completes the HTTP connection future at a 101 response and hands the
//! IO to the WebSocket `on_upgrade` task, so counting at the connection-task
//! boundary released the slot while the upgraded session was still alive. A
//! wrapper around the IO fixes this for both cases — drop happens when hyper
//! (or the upgrade task) actually releases the stream.
//!
//! The wrapper is pure delegation otherwise; `TcpStream`/`UnixStream` are
//! `Unpin`, so no pin-projection is needed (and a `Drop` impl forbids it).

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

/// Wraps a plaintext connection's IO so the `liteserver_http_connections`
/// gauge and (where a cap exists) the `max_connections` counter follow the IO,
/// not the HTTP connection task. The UDS path passes no counter because it has
/// no connection cap, but still needs the gauge tied to the IO lifetime.
pub(crate) struct CountedIo<S> {
    inner: S,
    transport: &'static str,
    open_connections: Option<Arc<AtomicUsize>>,
}

impl<S> CountedIo<S> {
    /// Record the open gauge (and increment the cap counter when present). The
    /// caller must have already enforced any connection cap.
    pub(crate) fn new(
        inner: S,
        transport: &'static str,
        open_connections: Option<Arc<AtomicUsize>>,
    ) -> Self {
        if let Some(counter) = &open_connections {
            counter.fetch_add(1, Ordering::AcqRel);
        }
        crate::metrics::prometheus::record_http_connection_open(transport);
        Self {
            inner,
            transport,
            open_connections,
        }
    }
}

impl<S> Drop for CountedIo<S> {
    fn drop(&mut self) {
        // Release the cap slot before the gauge: an observer that sees the
        // gauge drop must never find the counter still holding the slot.
        if let Some(counter) = &self.open_connections {
            counter.fetch_sub(1, Ordering::AcqRel);
        }
        crate::metrics::prometheus::record_http_connection_close(self.transport);
    }
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for CountedIo<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for CountedIo<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Dropping the wrapper releases the slot exactly once, even after the
    /// wrapped IO is gone. This is the contract that keeps an upgraded
    /// WebSocket counted while its `on_upgrade` task holds the IO.
    #[tokio::test]
    async fn drop_releases_the_counter() {
        let open = Arc::new(AtomicUsize::new(0));
        let counted = CountedIo::new((), "test", Some(Arc::clone(&open)));
        assert_eq!(open.load(Ordering::Acquire), 1);
        drop(counted);
        assert_eq!(open.load(Ordering::Acquire), 0);
    }

    /// The UDS path has no cap, so it passes no counter; the wrapper must
    /// still be droppable and keep the gauge paired with the IO lifetime.
    #[tokio::test]
    async fn drop_without_a_counter_succeeds() {
        let counted = CountedIo::new((), "uds", None);
        drop(counted);
    }
}
