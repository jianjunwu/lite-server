//! Bound handling for the coupled-ensemble WebSocket aggregation loop.
//!
//! The idle/deadline bound is enforced before awaiting the next frame. WS
//! control frames (Ping/Pong) are transport liveness, not aggregation
//! activity, so a client that keeps pinging must not be able to hold the
//! aggregation buffer or the admission slot past the budget.

use crate::error::AppError;
use axum::extract::ws::Message;
use futures::StreamExt;

/// Why the coupled-ensemble aggregation receive budget is exhausted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AggregationExpiry {
    /// No data frame arrived within the chunk-idle budget.
    Idle,
    /// The overall (client-specified) deadline passed.
    Deadline,
}

/// One step of the coupled-ensemble aggregation receive loop.
#[derive(Debug)]
pub(super) enum AggregationRecv {
    Frame(Message),
    /// Transport close or error mid-aggregation.
    TransportClosed,
    /// The idle budget or the overall deadline is exhausted.
    Expired(AggregationExpiry),
}

/// Remaining time before the aggregation must give up: the minimum of the
/// overall deadline and the always-on chunk-idle budget.
fn aggregation_recv_bound(
    now: std::time::Instant,
    last_data_activity: std::time::Instant,
    idle: Option<std::time::Duration>,
    deadline: Option<std::time::Instant>,
) -> Option<std::time::Duration> {
    let idle_remaining =
        idle.map(|i| i.saturating_sub(now.saturating_duration_since(last_data_activity)));
    match (
        deadline.map(|d| d.saturating_duration_since(now)),
        idle_remaining,
    ) {
        (Some(d), Some(i)) => Some(d.min(i)),
        (Some(d), None) => Some(d),
        (None, i) => i,
    }
}

/// Whether the aggregation budget is exhausted at `now`.
///
/// The overall deadline wins when both are exhausted so the terminal error
/// names the more specific budget.
pub(super) fn aggregation_expiry(
    now: std::time::Instant,
    last_data_activity: std::time::Instant,
    idle: Option<std::time::Duration>,
    deadline: Option<std::time::Instant>,
) -> Option<AggregationExpiry> {
    if deadline.is_some_and(|d| now >= d) {
        return Some(AggregationExpiry::Deadline);
    }
    if idle.is_some_and(|i| now.saturating_duration_since(last_data_activity) >= i) {
        return Some(AggregationExpiry::Idle);
    }
    None
}

/// The terminal error for an exhausted aggregation budget. Idle constructs
/// `IdleTimeout` so the wire error_code (`idle_timeout`) stays distinguishable
/// from the overall deadline.
pub(super) fn aggregation_error(expiry: AggregationExpiry) -> AppError {
    match expiry {
        AggregationExpiry::Deadline => {
            AppError::InferenceTimeout("bidi aggregation exceeded the overall deadline".to_string())
        }
        AggregationExpiry::Idle => {
            AppError::IdleTimeout("bidi aggregation idle timeout".to_string())
        }
    }
}

/// Receive one frame of the coupled-ensemble aggregation loop under the
/// two-stage bound (chunk-idle always on, overall deadline since the first
/// frame).
pub(super) async fn recv_aggregation_frame<S>(
    stream: &mut S,
    now: std::time::Instant,
    last_data_activity: std::time::Instant,
    idle: Option<std::time::Duration>,
    deadline: Option<std::time::Instant>,
) -> AggregationRecv
where
    S: futures::Stream<Item = Result<Message, axum::Error>> + Unpin,
{
    // Enforce the bound before awaiting the next frame. `timeout` polls its
    // inner future first, so a ready Ping/Pong at a zero bound would return Ok
    // and let a keep-pinging client re-enter the loop forever, pinning the
    // aggregation buffer and admission slot.
    if let Some(expiry) = aggregation_expiry(now, last_data_activity, idle, deadline) {
        return AggregationRecv::Expired(expiry);
    }
    let bound = aggregation_recv_bound(now, last_data_activity, idle, deadline);
    let next = match bound {
        Some(b) => tokio::time::timeout(b, stream.next()).await,
        None => Ok(stream.next().await),
    };
    match next {
        Ok(Some(Ok(message))) => AggregationRecv::Frame(message),
        Ok(Some(Err(_))) | Ok(None) => AggregationRecv::TransportClosed,
        Err(_) => AggregationRecv::Expired(
            aggregation_expiry(
                std::time::Instant::now(),
                last_data_activity,
                idle,
                deadline,
            )
            .unwrap_or(AggregationExpiry::Idle),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    /// The aggregation budget decision is taken at the loop top, before
    /// awaiting the next frame: once the idle budget is spent, a control frame
    /// that is already readable must not extend the session.
    #[test]
    fn aggregation_expiry_is_terminal_at_the_idle_boundary() {
        let start = Instant::now();
        let idle = Duration::from_millis(100);

        assert_eq!(
            aggregation_expiry(start, start, Some(idle), None),
            None,
            "a fresh session is inside its budget"
        );
        assert_eq!(
            aggregation_expiry(
                start + idle - Duration::from_millis(1),
                start,
                Some(idle),
                None
            ),
            None,
            "one tick before the boundary is still inside the budget"
        );
        assert_eq!(
            aggregation_expiry(start + idle, start, Some(idle), None),
            Some(AggregationExpiry::Idle),
            "the idle boundary is terminal even with a frame ready"
        );

        let deadline = start + Duration::from_millis(40);
        assert_eq!(
            aggregation_expiry(start + idle, start, Some(idle), Some(deadline)),
            Some(AggregationExpiry::Deadline),
            "the overall deadline wins when both are exhausted"
        );
        assert_eq!(
            aggregation_expiry(deadline, start, None, Some(deadline)),
            Some(AggregationExpiry::Deadline),
            "the deadline alone is terminal"
        );
    }

    /// An always-ready control frame stream is the steady state of a ping
    /// flood: every `next()` resolves immediately. The aggregation receive step
    /// must stop at the idle boundary instead of consuming the ping and
    /// re-arming the timeout, which pins the aggregation buffer and admission
    /// slot forever.
    #[tokio::test]
    async fn aggregation_recv_cannot_be_pinned_by_ready_control_frames() {
        let idle = Duration::from_millis(20);
        let start = Instant::now();
        // An infinite iterator models a socket that always has another Ping
        // buffered. (`axum::Error` is not `Clone`, so `stream::repeat` cannot
        // express this item type.)
        let mut stream = futures::stream::iter(std::iter::repeat_with(|| {
            Ok::<_, axum::Error>(Message::Ping(bytes::Bytes::new()))
        }));
        let mut seen = 0u32;

        loop {
            assert!(
                seen < 16,
                "ready Ping frames kept the aggregation receive loop alive past the idle budget"
            );
            let step =
                recv_aggregation_frame(&mut stream, Instant::now(), start, Some(idle), None).await;
            match step {
                AggregationRecv::Expired(AggregationExpiry::Idle) => break,
                AggregationRecv::Frame(Message::Ping(_)) => {
                    seen += 1;
                    // The mock stream is always ready, so advance wall time
                    // explicitly; the real loop's `Instant::now()` advances on
                    // its own between socket reads.
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                other => panic!("unexpected aggregation receive step: {other:?}"),
            }
        }
        assert!(
            seen > 0,
            "the receive loop must run before the budget expires"
        );
    }
}
