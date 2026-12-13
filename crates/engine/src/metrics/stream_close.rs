//! Stream-close reasons and their status-family / error-kind mappings.
//!
//! Every silent-break point only sets a reason; the close funnel in the parent
//! module consumes it, so this enum and its mappings stay the single source.

/// Stream-close reason enum: each "silent break" point only **sets the
/// reason**, and the close funnel consumes it centrally. The family mapping
/// plus cancelled/errors/duration/bytes all come from this single source, and
/// the close log uses the same reason. On the HTTP path the family is derived
/// from [`StreamCloseReason::status_family`]; gRPC Error frames override it
/// with their grpc code mapping (existing semantics, not covered by this enum).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamCloseReason {
    /// Completed normally with a Done frame.
    Done,
    /// Error frame / worker-reported error.
    Error,
    /// Client interruption (downstream send failure / disconnect / decoupled
    /// cancel frame).
    Cancel,
    /// Overall deadline timeout (RecvElapsed::Deadline).
    Deadline,
    /// Chunk idle timeout (RecvElapsed::Idle).
    Idle,
    /// Time-to-first-chunk timeout (RecvElapsed::FirstChunk).
    FirstChunk,
    /// Worker EOF without a Done frame.
    WorkerEof,
    /// WS protocol violation (decoupled data frame / unknown control frame).
    Protocol,
    /// Writer task panic (reachable only over WS).
    Panic,
    /// Ensemble streaming step produced a binary chunk on a text
    /// endpoint (SSE/OpenAI) after the stream opened — closed with an Error
    /// frame; the static binary-flag 400 was not set for this model.
    TypeMismatch,
}

impl StreamCloseReason {
    /// Family mapping: done/cancel→2xx; error/deadline/idle/panic/worker_eof
    /// →5xx; protocol→4xx. gRPC Error frames are the exception (mapped by
    /// their grpc code). worker_eof moved from 2xx to 5xx — a worker dying
    /// mid-stream (recycle/health kill/unload) is a server-side failure and
    /// must not be conflated with a normal end (Done) in the metrics.
    pub fn status_family(self) -> &'static str {
        match self {
            StreamCloseReason::Done | StreamCloseReason::Cancel => "2xx",
            StreamCloseReason::Error
            | StreamCloseReason::Deadline
            | StreamCloseReason::Idle
            | StreamCloseReason::FirstChunk
            | StreamCloseReason::Panic
            | StreamCloseReason::WorkerEof
            | StreamCloseReason::TypeMismatch => "5xx",
            StreamCloseReason::Protocol => "4xx",
        }
    }

    /// Error-kind mapping: error→worker_error, deadline→deadline,
    /// idle→idle, protocol→protocol, panic→panic (reachable only over WS),
    /// worker_eof→worker_eof; cancel/done do not enter errors (None).
    pub fn error_kind(self) -> Option<&'static str> {
        match self {
            StreamCloseReason::Error => Some("worker_error"),
            StreamCloseReason::Deadline => Some("deadline"),
            StreamCloseReason::Idle => Some("idle"),
            StreamCloseReason::FirstChunk => Some("first_chunk_timeout"),
            StreamCloseReason::Protocol => Some("protocol"),
            StreamCloseReason::Panic => Some("panic"),
            StreamCloseReason::TypeMismatch => Some("type_mismatch"),
            StreamCloseReason::WorkerEof => Some("worker_eof"),
            _ => None,
        }
    }
}
