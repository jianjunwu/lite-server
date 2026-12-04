//! Typed backend error.
//!
//! The runtime maps this type to a worker-protocol error frame. The SDK never
//! depends on an HTTP framework, so the mapping is expressed as plain fields.

use crate::wire::Headers;

// The shared retry vocabulary lives in the dependency-free `ids` leaf and is
// re-exported here so worker authors name one type across both axes.
pub use ids::RetryClass;

/// Stable error class carried into the structured wire body.
///
/// `#[non_exhaustive]`: new classes may be added, so downstream `match`es
/// need a wildcard arm. The wire rendering of unknown future classes is
/// decided here, not by callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    InvalidRequest,
    NotFound,
    Unavailable,
    Internal,
    Unsupported,
    ModelError,
}

impl ErrorKind {
    pub const fn wire_type(self) -> &'static str {
        match self {
            Self::InvalidRequest | Self::NotFound => "invalid_request_error",
            Self::Unavailable | Self::Internal => "server_error",
            Self::Unsupported => "not_implemented_error",
            Self::ModelError => "model_error",
        }
    }
}

/// Error returned by every `Backend` method.
///
/// Deliberate exception to the thiserror convention used by the other public
/// error types: `BackendError` is a `Clone`/`PartialEq`/`Eq` value type with
/// private fields and no underlying source error, so a manual `Display` impl
/// keeps it a plain comparable data carrier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendError {
    kind: ErrorKind,
    status_code: Option<u16>,
    code: Option<String>,
    message: String,
    param: Option<String>,
    headers: Headers,
    retryable: bool,
}

impl BackendError {
    /// The request is malformed; maps to `400` / `INVALID_ARGUMENT`.
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidRequest, Some(400), None, message)
    }

    /// The requested model/route does not exist; maps to `404` / `NOT_FOUND`.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotFound, Some(404), None, message)
    }

    /// Transient failure; maps to `503` / `UNAVAILABLE` and is retryable.
    pub fn unavailable(message: impl Into<String>) -> Self {
        let mut error = Self::new(ErrorKind::Unavailable, Some(503), None, message);
        error.retryable = true;
        error
    }

    /// Unexpected failure; maps to `500` / `INTERNAL`.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, Some(500), None, message)
    }

    /// The request deadline elapsed before the backend could run; maps to
    /// `504` / `DEADLINE_EXCEEDED`. Not retryable: the caller's budget is gone.
    pub fn deadline_exceeded(message: impl Into<String>) -> Self {
        Self::new(
            ErrorKind::Unavailable,
            Some(504),
            Some("deadline_exceeded".to_string()),
            message,
        )
    }

    /// The backend does not implement the advertised surface; maps to `501` /
    /// `UNIMPLEMENTED`.
    pub fn unsupported(capability: &str) -> Self {
        Self::new(
            ErrorKind::Unsupported,
            Some(501),
            None,
            format!("{capability} is not implemented by this backend"),
        )
    }

    /// Model-defined error with an explicit status, code, and headers.
    pub fn model_error(
        status_code: u16,
        code: impl Into<String>,
        message: impl Into<String>,
        headers: Headers,
    ) -> Self {
        Self {
            kind: ErrorKind::ModelError,
            status_code: Some(status_code),
            code: Some(code.into()),
            message: message.into(),
            param: None,
            headers,
            retryable: false,
        }
    }

    fn new(
        kind: ErrorKind,
        status_code: Option<u16>,
        code: Option<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            status_code,
            code,
            message: message.into(),
            param: None,
            headers: Headers::default(),
            retryable: false,
        }
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn status_code(&self) -> Option<u16> {
        self.status_code
    }

    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// The request parameter that caused the error, rendered as `"param"` in
    /// the structured error body (or `null` when absent) — Python
    /// `HTTPException.param` parity.
    pub fn param(&self) -> Option<&str> {
        self.param.as_deref()
    }

    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// Retryability classification in the shared [`RetryClass`] vocabulary.
    ///
    /// A retryable error carrying a parseable `Retry-After` header yields
    /// [`RetryClass::RetryAfter`] with the hint in seconds; any other
    /// retryable error yields [`RetryClass::Retryable`]; a non-retryable
    /// error yields [`RetryClass::NotRetryable`]. The stored flag,
    /// constructors, and wire rendering are unchanged.
    pub fn retry_class(&self) -> RetryClass {
        if !self.retryable {
            return RetryClass::NotRetryable;
        }
        match self
            .headers
            .get("retry-after")
            .and_then(|value| value.trim().parse::<u64>().ok())
        {
            Some(secs) => RetryClass::RetryAfter(secs),
            None => RetryClass::Retryable,
        }
    }

    /// Whether retrying the identical request can succeed — a compatibility
    /// shim over [`BackendError::retry_class`].
    pub fn retryable(&self) -> bool {
        self.retry_class().is_retryable()
    }

    /// Attach response headers to the error (for example `Retry-After`).
    #[must_use]
    pub fn with_headers(mut self, headers: Headers) -> Self {
        self.headers = headers;
        self
    }

    /// Name the offending request parameter, rendered as `"param"` in the
    /// structured error body.
    #[must_use]
    pub fn with_param(mut self, param: impl Into<String>) -> Self {
        self.param = Some(param.into());
        self
    }

    /// Attach a stable machine-readable code, rendered as `"code"` in the
    /// structured error body (for example `invalid_triton_binary_head`).
    #[must_use]
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into());
        self
    }
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: {}",
            self.code().unwrap_or(self.kind.wire_type()),
            self.message
        )
    }
}

impl std::error::Error for BackendError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn param_defaults_to_none_and_with_param_sets_it() {
        assert_eq!(BackendError::invalid_request("bad shape").param(), None);
        assert_eq!(BackendError::not_found("no such model").param(), None);
        assert_eq!(BackendError::unavailable("worker restarting").param(), None);
        assert_eq!(BackendError::internal("boom").param(), None);
        assert_eq!(
            BackendError::deadline_exceeded("deadline elapsed").param(),
            None
        );
        assert_eq!(BackendError::unsupported("bidi").param(), None);
        assert_eq!(
            BackendError::model_error(422, "too_long", "input too long", Headers::new()).param(),
            None
        );

        let err = BackendError::invalid_request("bad shape").with_param("inputs[0].shape");
        assert_eq!(err.param(), Some("inputs[0].shape"));

        // The builder composes with the other builders in any order.
        let mut headers = Headers::new();
        headers.insert("Retry-After", "5");
        let err = BackendError::unavailable("overloaded")
            .with_param("model")
            .with_headers(headers);
        assert_eq!(err.param(), Some("model"));
        assert_eq!(err.retry_class(), RetryClass::RetryAfter(5));
    }

    #[test]
    fn with_code_sets_a_stable_machine_readable_code() {
        let err = BackendError::invalid_request("bad head").with_code("invalid_triton_binary_head");
        assert_eq!(err.code(), Some("invalid_triton_binary_head"));
        assert_eq!(err.status_code(), Some(400));
        assert_eq!(err.kind(), ErrorKind::InvalidRequest);

        // The builder composes with the other builders in any order.
        let err = BackendError::invalid_request("bad head")
            .with_param("inputs[0]")
            .with_code("invalid_triton_binary_head");
        assert_eq!(err.code(), Some("invalid_triton_binary_head"));
        assert_eq!(err.param(), Some("inputs[0]"));
    }

    #[test]
    fn unsupported_maps_to_501() {
        let err = BackendError::unsupported("bidi");
        assert_eq!(err.status_code(), Some(501));
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert!(!err.retryable());
    }

    #[test]
    fn unavailable_is_retryable() {
        assert!(BackendError::unavailable("worker restarting").retryable());
    }

    #[test]
    fn deadline_exceeded_is_504_and_not_retryable() {
        let err = BackendError::deadline_exceeded("deadline elapsed");
        assert_eq!(err.status_code(), Some(504));
        assert_eq!(err.code(), Some("deadline_exceeded"));
        assert!(!err.retryable(), "a spent deadline must not be retried");
    }

    #[test]
    fn model_error_carries_status_and_code() {
        let err = BackendError::model_error(422, "too_long", "input too long", Headers::new());
        assert_eq!(err.status_code(), Some(422));
        assert_eq!(err.code(), Some("too_long"));
        assert_eq!(err.kind(), ErrorKind::ModelError);
    }

    #[test]
    fn retry_class_follows_the_stored_flag() {
        assert_eq!(
            BackendError::unavailable("worker restarting").retry_class(),
            RetryClass::Retryable
        );
        for err in [
            BackendError::invalid_request("bad shape"),
            BackendError::not_found("no such model"),
            BackendError::internal("boom"),
            BackendError::deadline_exceeded("deadline elapsed"),
            BackendError::unsupported("bidi"),
            BackendError::model_error(503, "overloaded", "try later", Headers::new()),
        ] {
            assert_eq!(err.retry_class(), RetryClass::NotRetryable, "{err}");
            assert!(!err.retryable(), "the shim agrees: {err}");
        }
    }

    #[test]
    fn retry_class_reads_a_parseable_retry_after_header() {
        let mut headers = Headers::new();
        headers.insert("Retry-After", "5");
        let err = BackendError::unavailable("overloaded").with_headers(headers);
        assert_eq!(err.retry_class(), RetryClass::RetryAfter(5));
        assert!(err.retryable(), "the shim agrees with retry_class");

        // An unparseable hint keeps the plain retryable class.
        let mut headers = Headers::new();
        headers.insert("retry-after", "soon");
        let err = BackendError::unavailable("overloaded").with_headers(headers);
        assert_eq!(err.retry_class(), RetryClass::Retryable);

        // A hint on a non-retryable error does not make it retryable.
        let mut headers = Headers::new();
        headers.insert("retry-after", "5");
        let err = BackendError::internal("boom").with_headers(headers);
        assert_eq!(err.retry_class(), RetryClass::NotRetryable);
    }
}
