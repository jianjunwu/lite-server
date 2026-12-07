//! In-flight request tracking for graceful shutdown.
//!
//! Shared by the HTTP and gRPC adapters: both hold one `Arc<ShutdownState>`
//! and count their in-flight work so the composition root can drain before
//! exiting.

use engine::metrics::prometheus;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// Tracks in-flight requests during graceful shutdown.
#[derive(Clone)]
pub struct ShutdownState {
    pub pending_count: Arc<AtomicUsize>,
    pub start_time: Arc<std::sync::Mutex<Option<Instant>>>,
}

impl ShutdownState {
    pub fn new() -> Self {
        Self {
            pending_count: Arc::new(AtomicUsize::new(0)),
            start_time: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    pub fn mark_start(&self) {
        // Deliberate Mutex poison recovery: even if the lock-holding thread
        // panics, we still record the shutdown time. This is not the forbidden
        // unwrap path (it cannot panic).
        *self.start_time.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
    }

    pub fn elapsed(&self) -> Option<Duration> {
        // Same as above: poison recovery, not a panic path.
        self.start_time
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|t| t.elapsed())
    }

    pub fn inc_pending(&self) {
        self.pending_count.fetch_add(1, Ordering::Relaxed);
        prometheus::SHUTDOWN_PENDING_REQUESTS.inc();
    }

    pub fn dec_pending(&self) {
        self.pending_count.fetch_sub(1, Ordering::Relaxed);
        prometheus::SHUTDOWN_PENDING_REQUESTS.dec();
    }

    /// RAII pending guard. A handler panic unwinds
    /// through the middleware (axum/hyper do not catch_unwind), so a manual
    /// inc/dec pair would leak the count and graceful shutdown would stall on
    /// the backstop timeout. The guard decrements on drop, panic or not.
    pub fn pending_guard(self: &Arc<Self>) -> PendingGuard {
        self.inc_pending();
        PendingGuard {
            state: Arc::clone(self),
        }
    }

    pub fn pending(&self) -> usize {
        self.pending_count.load(Ordering::Relaxed)
    }
}

/// See `ShutdownState::pending_guard`.
pub struct PendingGuard {
    state: Arc<ShutdownState>,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.state.dec_pending();
    }
}

impl Default for ShutdownState {
    fn default() -> Self {
        Self::new()
    }
}
