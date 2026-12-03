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
#[non_exhaustive]
pub enum ApiProtocol {
    /// The original OpenAI-style error body (the byte-identical baseline).
    Legacy,
    /// KServe V2 dataplane flat error body `{"error": "<message>"}`.
    Kserve,
    /// `/v1` semantic protocol. The error body shares the Legacy shape.
    OpenaiCompact,
}

/// Protocol-neutral error values: the single source for wire output.
///
/// Fields are private: construct with [`CanonicalError::new`] and the chainable
/// `with_*` setters, and read through the accessors. The struct is
/// `#[non_exhaustive]` so a new field stays source-compatible.
#[derive(Debug)]
#[non_exhaustive]
pub struct CanonicalError {
    status: ErrorStatus,
    /// OpenAI-style `type` (for example `not_found_error`); unused by KServe.
    error_type: String,
    /// Machine code (for example `model_not_found`). `None` when a
    /// `ModelError` supplies none; the wire then carries `"code": null`.
    code: Option<String>,
    /// Client-visible message (sanitized, except for an explicit model-author
    /// message on `ModelError`).
    message: String,
    param: Option<String>,
    /// Protocol-neutral extra fields (today only `PayloadTooLarge`'s
    /// `max_size`/`actual_size`); each renderer decides whether to include
    /// them.
    extra: Option<serde_json::Value>,
    /// Response headers forwarded verbatim (model headers / retry-after).
    headers: Option<HashMap<String, String>>,
    /// `ModelError`: logged at info (a deliberate model rejection, not a
    /// server failure); the message is not sanitized.
    from_model: bool,
    /// Internal log detail (may contain internal state; never on the wire).
    log_detail: String,
}

impl CanonicalError {
    /// Build an error with the mandatory status, type, and message; the
    /// optional fields default to absent and `from_model` to `false`.
    #[must_use]
    pub fn new(
        status: ErrorStatus,
        error_type: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status,
            error_type: error_type.into(),
            code: None,
            message: message.into(),
            param: None,
            extra: None,
            headers: None,
            from_model: false,
            log_detail: String::new(),
        }
    }

    /// Set the machine-readable code rendered as `"code"` (or `null` when
    /// absent).
    #[must_use]
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into());
        self
    }

    /// Set the offending parameter rendered as `"param"` (or `null` when
    /// absent).
    #[must_use]
    pub fn with_param(mut self, param: impl Into<String>) -> Self {
        self.param = Some(param.into());
        self
    }

    /// Merge protocol-neutral extra fields into the error object.
    #[must_use]
    pub fn with_extra(mut self, extra: serde_json::Value) -> Self {
        self.extra = Some(extra);
        self
    }

    /// Attach response headers forwarded verbatim to the client.
    #[must_use]
    pub fn with_headers(mut self, headers: HashMap<String, String>) -> Self {
        self.headers = Some(headers);
        self
    }

    /// Mark the error as a deliberate model rejection (logged at info).
    #[must_use]
    pub fn with_from_model(mut self) -> Self {
        self.from_model = true;
        self
    }

    /// Set internal log detail (may contain internal state; never rendered on
    /// the wire).
    #[must_use]
    pub fn with_log_detail(mut self, detail: impl Into<String>) -> Self {
        self.log_detail = detail.into();
        self
    }

    /// The HTTP status carried by this error.
    pub const fn status(&self) -> ErrorStatus {
        self.status
    }

    /// OpenAI-style error type (for example `not_found_error`).
    pub fn error_type(&self) -> &str {
        &self.error_type
    }

    /// Machine code rendered as `"code"`, if any.
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    /// The client-visible message.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Offending parameter rendered as `"param"`, if any.
    pub fn param(&self) -> Option<&str> {
        self.param.as_deref()
    }

    /// Protocol-neutral extra fields, if any.
    pub fn extra(&self) -> Option<&serde_json::Value> {
        self.extra.as_ref()
    }

    /// Response headers forwarded verbatim, if any.
    pub fn headers(&self) -> Option<&HashMap<String, String>> {
        self.headers.as_ref()
    }

    /// Whether this is a deliberate model rejection logged at info.
    pub const fn from_model(&self) -> bool {
        self.from_model
    }

    /// Internal log detail (never on the wire).
    pub fn log_detail(&self) -> &str {
        &self.log_detail
    }
}

/// Failure while encoding a protocol response.
///
/// Lives here rather than in a codec crate so the engine can convert it into
/// its application error without depending on a concrete codec.
/// `#[non_exhaustive]`: new failure classes may be added, so downstream
/// `match`es need a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CodecError {
    /// The request or worker output violates the protocol shape. The payload
    /// is the opaque client-visible message; kept as a tuple variant because
    /// the engine's `From<CodecError>` bridge destructures it positionally.
    #[error("{0}")]
    Invalid(String),
    /// JSON serialization failed while building the response head.
    #[error("{0}")]
    Serialization(#[from] serde_json::Error),
}

impl CodecError {
    /// A client-visible invalid-request error.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_displays_the_message_verbatim() {
        let err = CodecError::invalid("bad tensor shape");
        assert_eq!(err.to_string(), "bad tensor shape");
        assert!(std::error::Error::source(&err).is_none());
    }

    #[test]
    fn serialization_displays_and_exposes_the_serde_cause() {
        let cause = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        let expected = cause.to_string();
        let err = CodecError::from(cause);
        assert_eq!(err.to_string(), expected);
        assert!(std::error::Error::source(&err).is_some());
    }
}
