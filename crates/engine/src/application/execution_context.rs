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

impl ExecutionContextParts {
    /// Start a builder at the attempt-start defaults: no deadline, attempt 0,
    /// no worker, no stream.
    pub fn builder() -> ExecutionContextPartsBuilder {
        ExecutionContextPartsBuilder {
            parts: ExecutionContextParts {
                deadline_unix_ns: None,
                deadline_client_specified: false,
                attempt: 0,
                worker_id: None,
                stream_id: None,
            },
        }
    }
}

/// Builder for [`ExecutionContextParts`]. `build` is infallible: every field
/// is either optional or carries a meaningful attempt-start default.
#[derive(Debug)]
#[must_use]
pub struct ExecutionContextPartsBuilder {
    parts: ExecutionContextParts,
}

impl ExecutionContextPartsBuilder {
    /// Set the request deadline (unix nanoseconds) and whether the client
    /// specified it (vs. derived from the server timeout).
    #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
    pub fn deadline(mut self, unix_ns: Option<i64>, client_specified: bool) -> Self {
        self.parts.deadline_unix_ns = unix_ns;
        self.parts.deadline_client_specified = client_specified;
        self
    }

    /// Set the zero-based retry attempt.
    #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
    pub fn attempt(mut self, attempt: u32) -> Self {
        self.parts.attempt = attempt;
        self
    }

    /// Pin the attempt to a worker.
    #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
    pub fn worker(mut self, worker_id: WorkerId) -> Self {
        self.parts.worker_id = Some(worker_id);
        self
    }

    /// Attach the stream identity for streaming attempts.
    #[must_use = "builder setters consume and return the builder; dropping it discards the configured value"]
    pub fn stream(mut self, stream_id: StreamId) -> Self {
        self.parts.stream_id = Some(stream_id);
        self
    }

    /// Produce the parts.
    pub fn build(self) -> ExecutionContextParts {
        self.parts
    }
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

    #[test]
    fn builder_defaults_match_a_fresh_attempt() {
        let built = ExecutionContextParts::builder().build();
        assert_eq!(built.deadline_unix_ns, None);
        assert!(!built.deadline_client_specified);
        assert_eq!(built.attempt, 0);
        assert_eq!(built.worker_id, None);
        assert_eq!(built.stream_id, None);
    }

    #[test]
    fn builder_matches_the_equivalent_literal() {
        let built = ExecutionContextParts::builder()
            .deadline(Some(42), true)
            .attempt(2)
            .worker(WorkerId::new(3))
            .stream(StreamId::try_new("s-1").unwrap())
            .build();
        let literal = parts();
        let literal = ExecutionContextParts {
            attempt: 2,
            ..literal
        };

        assert_eq!(built.deadline_unix_ns, literal.deadline_unix_ns);
        assert_eq!(
            built.deadline_client_specified,
            literal.deadline_client_specified
        );
        assert_eq!(built.attempt, literal.attempt);
        assert_eq!(built.worker_id, literal.worker_id);
        assert_eq!(built.stream_id, literal.stream_id);

        let exec = ExecutionContext::new(built);
        assert_eq!(exec.attempt(), 2);
        assert_eq!(exec.next_attempt().attempt(), 3);
    }
}
