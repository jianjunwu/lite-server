//! Unary inference use case.
//!
//! The transport adapter resolves the model/version, authenticates, applies
//! policy, and builds T2/T3; this use case owns what happens next: assemble
//! the worker metadata, submit to the inference queue, and wait for the
//! worker's response under the attempt's deadline and cancellation token.
//!
//! It is a strangler seam (H8a): the handler no longer reaches the queue or
//! worker meta construction directly, so a later slice can substitute a fake
//! queue in application-level tests.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::application::deps::InferenceDeps;
use crate::application::execution_context::ExecutionContext;
use crate::application::request_meta::build_request_meta_resolved;
use crate::application::resolved_request::ResolvedRequest;
use crate::error::AppError;
use crate::inference_queue::{QueueError, QueueItem};
use crate::request_context::RequestContext;
use bytes::Bytes;
use liteserver_proto::liteserver as pb;

/// Unary inference orchestration.
pub struct InferUseCase {
    deps: Arc<InferenceDeps>,
}

impl InferUseCase {
    pub fn new(deps: Arc<InferenceDeps>) -> Self {
        Self { deps }
    }

    /// Submit one resolved request and await the worker's unary response.
    ///
    /// Failure paths record their own request-end metric exactly as the
    /// previous handler code did; success returns the protobuf response for
    /// the transport adapter to render.
    ///
    /// # Cancel Safety
    ///
    /// Dropping the future cancels the attempt token and abandons the queue
    /// wait. An item still queued when its waiter disappears or the token
    /// fires is skipped before dispatch; an already-dispatched worker call
    /// runs to completion and its response is dropped.
    pub async fn execute(
        &self,
        t1: &RequestContext,
        t2: &ResolvedRequest,
        t3: &ExecutionContext,
        payload: Bytes,
        started_at: Instant,
    ) -> Result<pb::Response, AppError> {
        self.execute_inner(t1, t2, t3, payload, started_at, None)
            .await
    }

    /// Submit one typed OpenAI request under an explicit operation selector.
    ///
    /// The worker receives the serialized typed request and answers through
    /// the same unary response frame; scheduling, deadline, and cancellation
    /// behavior are identical to the native path.
    ///
    /// # Cancel Safety
    ///
    /// Same contract as [`Self::execute`].
    pub async fn execute_operation(
        &self,
        t1: &RequestContext,
        t2: &ResolvedRequest,
        t3: &ExecutionContext,
        operation: &str,
        payload: Bytes,
        started_at: Instant,
    ) -> Result<pb::Response, AppError> {
        self.execute_inner(t1, t2, t3, payload, started_at, Some(operation))
            .await
    }

    async fn execute_inner(
        &self,
        t1: &RequestContext,
        t2: &ResolvedRequest,
        t3: &ExecutionContext,
        payload: Bytes,
        started_at: Instant,
        operation: Option<&str>,
    ) -> Result<pb::Response, AppError> {
        // Dropping this future (client disconnect, task abort) must cancel the
        // attempt, not just drop the response receiver: the queue observes the
        // token and skips an item nobody can receive.
        let _cancel_on_drop = t3.cancellation().clone().drop_guard();
        let uid = format!(
            "{}_{}-{}-{}",
            t2.model,
            t2.version,
            uuid::Uuid::new_v4(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let meta = build_request_meta_resolved(t1, t2, t3, payload, operation);
        let (response_tx, response_rx) = oneshot::channel();
        let item = QueueItem {
            uid,
            data: meta.payload.clone(),
            meta: Some(Arc::new(meta)),
            response_tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: Some(tracing::Span::current()),
            cancellation: Some(t3.cancellation().clone()),
        };

        match self
            .deps
            .inference_queue
            .try_submit(&t2.model, &t2.version, item)
        {
            Ok(()) => {}
            Err(error) => {
                let error = match error {
                    QueueError::Full => {
                        AppError::QueueFull(format!("Queue full for {} {}", t2.model, t2.version))
                    }
                    // B3 direct-mode: an unknown/ejected worker id is a client
                    // error, not a queue outage.
                    QueueError::InvalidWorker(message) => AppError::Validation(message),
                    // Crash-death gate: every worker process exited → fail
                    // fast with 503 instead of hanging to the request timeout.
                    QueueError::NoLiveWorkers(message) => AppError::ModelNotReady(message),
                    _ => AppError::ModelNotReady(format!(
                        "Queue not available for {} {}",
                        t2.model, t2.version
                    )),
                };
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
        }

        // P-DEADLINE: bound the wait by the attempt deadline; no deadline
        // means unbounded. The T3 token races the wait so a cancelled attempt
        // stops promptly.
        let remaining = crate::deadline::remaining(t3.deadline_unix_ns());
        let wait = async {
            match remaining {
                Some(timeout) => tokio::time::timeout(timeout, response_rx).await,
                None => Ok(response_rx.await),
            }
        };
        tokio::pin!(wait);
        let response = tokio::select! {
            biased;
            _ = t3.cancellation().cancelled() => {
                tracing::error!("Inference request cancelled");
                let error = AppError::InferenceTimeout("request cancelled".to_string());
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
            result = &mut wait => result,
        };
        let response = match response {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => {
                // F-18: a closed response channel (worker crash/recycle) is
                // "upstream unavailable" — 502, matching gRPC Unavailable.
                tracing::error!("Response channel closed");
                let error = AppError::BadGateway("response channel closed".to_string());
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
            Err(_) => {
                tracing::error!(
                    timeout_secs = %remaining.unwrap_or_default().as_secs(),
                    elapsed_ms = %started_at.elapsed().as_millis(),
                    "Inference request timed out"
                );
                let error = AppError::InferenceTimeout("request timeout".to_string());
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
        };

        self.deps
            .metrics
            .record_worker_metrics(&t2.model, &t2.version, response.metrics.as_ref());
        Ok(response)
    }

    fn record_failure(&self, t2: &ResolvedRequest, started_at: Instant, error: &AppError) {
        let (model, version) =
            crate::metrics::prometheus::reject_labels(true, &t2.model, &t2.version);
        self.deps.metrics.record_request_end(
            model,
            version,
            status_family(error.http_status().as_u16()),
            started_at.elapsed().as_secs_f64(),
        );
    }
}

fn status_family(status: u16) -> &'static str {
    match status / 100 {
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        _ => "5xx",
    }
}
