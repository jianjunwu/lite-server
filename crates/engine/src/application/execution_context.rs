//! T3: per-attempt execution context.
//!
//! T2 describes the resolved request; T3 describes one attempt or stream
//! against it. The cancellation token is deliberately the only shared mutable
//! handle — queue state, worker selection, and deadline are values captured
//! when the attempt starts.

use ids::{StreamId, WorkerId};
use tokio_util::sync::CancellationToken;

/// Inputs captured when a dispatch attempt starts.
#[derive(Debug)]
pub struct ExecutionContextParts {
    pub deadline_unix_ns: Option<i64>,
    pub deadline_client_specified: bool,
    pub attempt: u32,
    pub worker_id: Option<WorkerId>,
    pub stream_id: Option<StreamId>,
}

/// One attempt (or one open stream) of a resolved request.
#[derive(Debug)]
pub struct ExecutionContext {
    deadline_unix_ns: Option<i64>,
    deadline_client_specified: bool,
    cancellation: CancellationToken,
    attempt: u32,
    worker_id: Option<WorkerId>,
    stream_id: Option<StreamId>,
}

impl ExecutionContext {
    pub fn new(parts: ExecutionContextParts) -> Self {
        Self {
            deadline_unix_ns: parts.deadline_unix_ns,
            deadline_client_specified: parts.deadline_client_specified,
            cancellation: CancellationToken::new(),
            attempt: parts.attempt,
            worker_id: parts.worker_id,
            stream_id: parts.stream_id,
        }
    }

    #[must_use]
    pub fn deadline_unix_ns(&self) -> Option<i64> {
        self.deadline_unix_ns
    }

    #[must_use]
    pub fn deadline_client_specified(&self) -> bool {
        self.deadline_client_specified
    }

    /// Shared cancellation handle. Callers clone it to observe cancellation;
    /// cancelling it aborts the attempt's in-flight wait.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Zero-based retry attempt for this request.
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    #[must_use]
    pub fn worker_id(&self) -> Option<WorkerId> {
        self.worker_id
    }

    #[must_use]
    pub fn stream_id(&self) -> Option<&StreamId> {
        self.stream_id.as_ref()
    }

    /// Derive the next attempt's context, carrying deadline and identity.
    #[must_use]
    pub fn next_attempt(&self) -> Self {
        Self {
            deadline_unix_ns: self.deadline_unix_ns,
            deadline_client_specified: self.deadline_client_specified,
            cancellation: self.cancellation.clone(),
            attempt: self.attempt.saturating_add(1),
            worker_id: self.worker_id,
            stream_id: self.stream_id.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts() -> ExecutionContextParts {
        ExecutionContextParts {
            deadline_unix_ns: Some(42),
            deadline_client_specified: true,
            attempt: 0,
            worker_id: Some(WorkerId::new(3)),
            stream_id: Some(StreamId::try_new("s-1").unwrap()),
        }
    }

    #[test]
    fn context_carries_attempt_values() {
        let exec = ExecutionContext::new(parts());
        assert_eq!(exec.deadline_unix_ns(), Some(42));
        assert!(exec.deadline_client_specified());
        assert_eq!(exec.attempt(), 0);
        assert_eq!(exec.worker_id(), Some(WorkerId::new(3)));
        assert_eq!(exec.stream_id().map(StreamId::as_str), Some("s-1"));
    }

    #[test]
    fn next_attempt_shares_cancellation_and_increments() {
        let exec = ExecutionContext::new(parts());
        let next = exec.next_attempt();
        assert_eq!(next.attempt(), 1);
        assert_eq!(next.deadline_unix_ns(), exec.deadline_unix_ns());
        exec.cancellation().cancel();
        assert!(next.cancellation().is_cancelled());
    }
}
