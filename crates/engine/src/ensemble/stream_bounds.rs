//! Per-hop stream forwarding and the time bounds that cap each hop.
//!
//! Each hop owns its own deadline, idle budget, and first-chunk clock so a slow
//! upstream node cannot leak its bounds into a downstream node's stream.

use std::sync::Arc;
use std::time::{Duration, Instant};

use liteserver_proto::liteserver as pb;
use tokio::sync::mpsc;

/// How a chain hop's forward ended — the consumer's next
/// action differs per outcome (stop the chain on error, continue with the
/// next chunk on done, unwind immediately on downstream close).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForwardOutcome {
    /// An Error frame terminated the chain (node failure or hop bound).
    Error,
    /// The sub-stream finished cleanly (Done frame / upstream channel close).
    Done,
    /// The downstream receiver is gone — the hop's worker was already
    /// cancelled inside forward_stream; the consumer unwinds immediately
    /// instead of opening a new sub-stream per remaining chunk.
    DownstreamClosed,
}

/// Time bounds for one ensemble hop. Each hop owns its own bounds so a slow
/// upstream node cannot leak its deadline into a downstream node's stream.
#[derive(Debug, Clone, Copy)]
pub(super) struct HopBounds {
    /// This hop's wall-clock cap.
    pub(super) deadline: Option<Instant>,
    /// Always-on chunk idle budget.
    pub(super) idle: Option<Duration>,
    /// One-shot bound on the time to this hop's first frame.
    pub(super) first_chunk_deadline: Option<Instant>,
}

/// Forward a worker stream into a downstream channel. Only Chunk
/// frames pass through — a per-chunk sub-stream's Done is an intermediate
/// milestone, NOT the chain's end (the tail hop synthesizes the final Done);
/// an Error frame passes through and terminates the whole chain (a node
/// failure cancels its worker and propagates upstream). When the
/// downstream closes (adapter disconnect / next hop exiting), send
/// StreamCancel to THIS worker and end.
/// BOTH directions carry the two-stage bound — recv
/// via [`crate::streaming::recv_chunk`], send via [`crate::streaming::send_bounded`] —
/// with `deadline` = this hop's wall-clock cap (min(client overall, open +
/// timeout_secs)) and `idle` = the always-on chunk idle budget. A
/// stalled hop (silent upstream OR backpressured downstream) is reclaimed by
/// THIS hop inside min(deadline, idle): an Error frame is try_send'd
/// downstream (best-effort — a full channel means the peer already stalled;
/// dropping matches the overflow-truncation philosophy) and the hop's worker
/// is cancelled. No send blocks unbounded (permits / inflight counts /
/// the chain task tree all release along the error-terminated path).
pub(super) async fn forward_stream(
    mut rx: mpsc::Receiver<pb::StreamResponse>,
    tx: mpsc::Sender<pb::StreamResponse>,
    cancel_client: Arc<crate::transport::zmq::WorkerZmqClient>,
    stream_id: String,
    bounds: HopBounds,
    step_name: &str,
) -> ForwardOutcome {
    // Cumulative time this hop's downstream channel was FULL (the 64-slot
    // bound is backpressure, not a drop — saturation measures how long it held).
    let mut saturation_secs: f64 = 0.0;
    // Each hop gets its own first-chunk clock; it stops applying after this
    // hop's first frame arrives.
    let mut first_chunk_deadline = bounds.first_chunk_deadline;
    // Locally-generated terminal Error frame — best-effort try_send (a
    // full channel means the peer stalled; never block a dying hop on it).
    let try_send_hop_error = |tx: &mpsc::Sender<pb::StreamResponse>, msg: String| {
        let _ = tx.try_send(pb::StreamResponse {
            payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                message: msg,
            })),
            ..Default::default()
        });
    };
    loop {
        let next = match crate::streaming::recv_chunk(
            &mut rx,
            bounds.deadline,
            bounds.idle,
            first_chunk_deadline,
        )
        .await
        {
            Ok(v) => v,
            Err(elapsed) => {
                // Hop bound expired mid-stream — Error frame downstream
                // + cancel this hop's worker (every mid-stream failure
                // reaches the client as an Error frame).
                let msg = match elapsed {
                    crate::streaming::RecvElapsed::Deadline => {
                        format!("pipeline step '{step_name}' exceeded its timeout")
                    }
                    crate::streaming::RecvElapsed::Idle => {
                        format!("pipeline step '{step_name}' idle timeout")
                    }
                    crate::streaming::RecvElapsed::FirstChunk => {
                        format!("pipeline step '{step_name}' first chunk timeout")
                    }
                };
                try_send_hop_error(&tx, msg);
                let _ = cancel_client
                    .send_raw(crate::streaming::build_stream_cancel(stream_id))
                    .await;
                crate::metrics::prometheus::record_ensemble_pipeline_channel_saturation_seconds(
                    saturation_secs,
                );
                return ForwardOutcome::Error;
            }
        };
        let Some(chunk) = next else { break };
        // The first frame arrived; the first-chunk bound no longer applies.
        first_chunk_deadline = None;
        match chunk.payload {
            Some(pb::stream_response::Payload::Chunk(_)) => {
                let send_start = Instant::now();
                let outcome =
                    crate::streaming::send_bounded(bounds.deadline, bounds.idle, tx.send(chunk))
                        .await;
                saturation_secs += send_start.elapsed().as_secs_f64();
                match outcome {
                    crate::streaming::SendOutcome::Sent(Ok(())) => {}
                    crate::streaming::SendOutcome::Sent(Err(_)) => {
                        let _ = cancel_client
                            .send_raw(crate::streaming::build_stream_cancel(stream_id))
                            .await;
                        crate::metrics::prometheus::record_ensemble_pipeline_channel_saturation_seconds(
                            saturation_secs,
                        );
                        return ForwardOutcome::DownstreamClosed;
                    }
                    crate::streaming::SendOutcome::Deadline => {
                        // The send must not escape the hop bound — a
                        // backpressured downstream previously parked the hop
                        // in an unbounded send, defeating the deadline.
                        try_send_hop_error(
                            &tx,
                            format!("pipeline step '{step_name}' exceeded its timeout"),
                        );
                        let _ = cancel_client
                            .send_raw(crate::streaming::build_stream_cancel(stream_id))
                            .await;
                        crate::metrics::prometheus::record_ensemble_pipeline_channel_saturation_seconds(
                            saturation_secs,
                        );
                        return ForwardOutcome::Error;
                    }
                    crate::streaming::SendOutcome::Idle => {
                        try_send_hop_error(
                            &tx,
                            format!("pipeline step '{step_name}' idle timeout"),
                        );
                        let _ = cancel_client
                            .send_raw(crate::streaming::build_stream_cancel(stream_id))
                            .await;
                        crate::metrics::prometheus::record_ensemble_pipeline_channel_saturation_seconds(
                            saturation_secs,
                        );
                        return ForwardOutcome::Error;
                    }
                }
            }
            Some(pb::stream_response::Payload::Error(_)) => {
                // Propagate the failure downstream, then stop the chain.
                // Bounded like the chunk path: a stalled downstream
                // must not pin a dying hop either.
                let send_start = Instant::now();
                let _ =
                    crate::streaming::send_bounded(bounds.deadline, bounds.idle, tx.send(chunk))
                        .await;
                saturation_secs += send_start.elapsed().as_secs_f64();
                crate::metrics::prometheus::record_ensemble_pipeline_channel_saturation_seconds(
                    saturation_secs,
                );
                return ForwardOutcome::Error;
            }
            Some(pb::stream_response::Payload::Done(_)) => {
                crate::metrics::prometheus::record_ensemble_pipeline_channel_saturation_seconds(
                    saturation_secs,
                );
                return ForwardOutcome::Done;
            }
            _ => {}
        }
    }
    crate::metrics::prometheus::record_ensemble_pipeline_channel_saturation_seconds(
        saturation_secs,
    );
    ForwardOutcome::Done
}
