//! Stop-time reclamation of streams and deferred tasks.

use super::*;
use worker_sdk::context::TeardownContext;

/// Run the lifecycle teardown sequence while the builder still owns `B`.
pub(crate) async fn teardown<B: Backend>(
    backend: &mut B,
    callbacks: &[Arc<dyn Callback<B>>],
    config: &worker_sdk::context::WorkerConfig,
    metrics: &MetricsHandle,
) {
    for callback in callbacks {
        callback.before_teardown(backend).await;
    }
    let mut ctx = TeardownContext {
        config: &config.settings,
        worker: config,
        metrics,
    };
    if let Err(error) = backend.teardown(&mut ctx).await {
        tracing::warn!(%error, "backend teardown failed");
    }
    for callback in callbacks {
        callback.after_teardown(backend).await;
    }
}

impl<B: Backend> RuntimeState<B> {
    /// Cancel every stream still registered at stop.
    ///
    /// Detached session drivers (decoupled and bidi) outlive the frame task
    /// that opened them, so aborting the receive loop's tasks alone cannot
    /// reclaim them. Flipping each token lets every driver run its normal
    /// cancellation tail and drop its `RuntimeState` clone before teardown.
    pub(crate) fn cancel_all_streams(&self) {
        let stream_ids: Vec<String> = {
            let streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            streams.keys().cloned().collect()
        };
        for stream_id in stream_ids {
            self.cancel_stream(&stream_id);
        }
        let opening_ids: Vec<String> = {
            let opening = self.opening.lock().unwrap_or_else(|e| e.into_inner());
            opening.keys().cloned().collect()
        };
        for stream_id in opening_ids {
            // A still-pending non-bidi open is marked cancelled and abandons
            // at registration; an id already gone is a no-op.
            self.cancel_stream(&stream_id);
        }
    }

    /// Abort and join every deferred grace-cancel task.
    ///
    /// Called on the dedicated socket thread after the receive loop exits, so
    /// blocking on the runtime handle is safe here.
    pub(crate) fn abort_grace_tasks(&self, handle: &tokio::runtime::Handle) {
        let tasks =
            std::mem::take(&mut *self.grace_tasks.lock().unwrap_or_else(|e| e.into_inner()));
        for task in tasks {
            task.abort();
            let _ = handle.block_on(task);
        }
    }
}
