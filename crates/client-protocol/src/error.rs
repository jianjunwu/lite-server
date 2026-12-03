//! Protocol-neutral error values and the semantic protocol selector.

use std::collections::HashMap;

/// HTTP status carried by [`CanonicalError`].
///
/// A plain `u16` newtype keeps the client-protocol crate free of `http`,
/// `axum`, and `tonic`; transport adapters convert it to their own status
/// type at the response boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ErrorStatus(u16);

impl ErrorStatus {
    pub const BAD_REQUEST: Self = Self(400);
    pub const NOT_FOUND: Self = Self(404);
    pub const CONFLICT: Self = Self(409);
    pub const PAYLOAD_TOO_LARGE: Self = Self(413);
    pub const RANGE_NOT_SATISFIABLE: Self = Self(416);
    pub const TOO_MANY_REQUESTS: Self = Self(429);
    pub const INTERNAL_SERVER_ERROR: Self = Self(500);
    pub const SERVICE_UNAVAILABLE: Self = Self(503);
    pub const GATEWAY_TIMEOUT: Self = Self(504);

    pub const fn from_u16(code: u16) -> Self {
        Self(code)
    }

    pub const fn as_u16(self) -> u16 {
        self.0
    }

    pub const fn is_server_error(self) -> bool {
        self.0 >= 500 && self.0 <= 599
    }
}

/// Retryability classification for a canonical error: whether retrying the
/// identical request can succeed, and the server's backoff hint when one
/// exists. The engine's error-mapping table assigns one class per error
/// variant; both transports render from it (HTTP `Retry-After` / gRPC
/// `retry-after` metadata appear exactly when the class carries a hint).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
    /// The request must not be retried as-is — validation, auth, not-found,
    /// conflicts, and opaque internal failures fail identically on retry.
    NotRetryable,
    /// A transient condition (queue full, overload, worker unavailable,
    /// deadline exceeded): the identical request may succeed later. No
    /// server backoff hint; the client picks its own backoff.
    Retryable,
    /// Transient, with a server backoff hint in seconds (rendered as HTTP
    /// `Retry-After` / gRPC `retry-after` metadata).
    RetryAfter(u64),
}

impl RetryClass {
    /// The server backoff hint in seconds, if one was supplied.
    pub const fn retry_after_secs(self) -> Option<u64> {
        match self {
            Self::RetryAfter(secs) => Some(secs),
            Self::NotRetryable | Self::Retryable => None,
        }
    }

    /// Whether retrying the identical request can succeed.
    pub const fn is_retryable(self) -> bool {
        !matches!(self, Self::NotRetryable)
    }
}

/// Semantic protocol: selects the HTTP error body shape.
///
/// Distinct from `RequestContext.protocol`, which is the transport protocol
/// (HTTP/gRPC/SSE).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiProtocol {
    /// The original OpenAI-style error body (the byte-identical baseline).
    Legacy,
    /// KServe V2 dataplane flat error body `{"error": "<message>"}`.
    Kserve,
    /// `/v1` semantic protocol. The error body shares the Legacy shape.
    OpenaiCompact,
}

/// Protocol-neutral error values: the single source for wire output.
#[derive(Debug)]
pub struct CanonicalError {
    pub status: ErrorStatus,
    /// OpenAI-style `type` (for example `not_found_error`); unused by KServe.
    pub error_type: String,
    /// Machine code (for example `model_not_found`). `None` when a
    /// `ModelError` supplies none; the wire then carries `"code": null`.
    pub code: Option<String>,
    /// Client-visible message (sanitized, except for an explicit model-author
    /// message on `ModelError`).
    pub message: String,
    pub param: Option<String>,
    /// Protocol-neutral extra fields (today only `PayloadTooLarge`'s
    /// `max_size`/`actual_size`); each renderer decides whether to include
    /// them.
    pub extra: Option<serde_json::Value>,
    /// Response headers forwarded verbatim (model headers / retry-after).
    pub headers: Option<HashMap<String, String>>,
    /// `ModelError`: logged at info (a deliberate model rejection, not a
    /// server failure); the message is not sanitized.
    pub from_model: bool,
    /// Internal log detail (may contain internal state; never on the wire).
    pub log_detail: String,
}

/// Failure while encoding a protocol response.
///
/// Lives here rather than in a codec crate so the engine can convert it into
/// its application error without depending on a concrete codec.
#[derive(Debug)]
pub enum CodecError {
    /// The request or worker output violates the protocol shape.
    Invalid(String),
    /// JSON serialization failed while building the response head.
    Serialization(serde_json::Error),
}

impl CodecError {
    /// A client-visible invalid-request error.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }
}

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::Serialization(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for CodecError {}
