//! Typed backend error.
//!
//! The protocol edge maps this type to HTTP status / gRPC code. The SDK never
//! depends on an HTTP framework, so the mapping is expressed as plain fields.

use crate::wire::Headers;

/// Error returned by every `Backend` method.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendError {
    status_code: Option<u16>,
    code: &'static str,
    message: String,
    headers: Headers,
    retryable: bool,
}

impl BackendError {
    /// The request is malformed; maps to `400` / `INVALID_ARGUMENT`.
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(Some(400), "INVALID_REQUEST", message)
    }

    /// The requested model/route does not exist; maps to `404` / `NOT_FOUND`.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(Some(404), "NOT_FOUND", message)
    }

    /// Transient failure; maps to `503` / `UNAVAILABLE` and is retryable.
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self {
            retryable: true,
            ..Self::new(Some(503), "UNAVAILABLE", message)
        }
    }

    /// Unexpected failure; maps to `500` / `INTERNAL`.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(Some(500), "INTERNAL", message)
    }

    /// The backend does not implement the advertised surface; maps to `501` /
    /// `UNIMPLEMENTED`.
    pub fn unsupported(capability: &str) -> Self {
        Self::new(
            Some(501),
            "UNSUPPORTED",
            format!("{capability} is not implemented by this backend"),
        )
    }

    /// Model-defined error with an explicit status, code, and headers.
    pub fn model_error(
        status_code: u16,
        code: &'static str,
        message: impl Into<String>,
        headers: Headers,
    ) -> Self {
        Self {
            status_code: Some(status_code),
            code,
            message: message.into(),
            headers,
            retryable: false,
        }
    }

    fn new(status_code: Option<u16>, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status_code,
            code,
            message: message.into(),
            headers: Headers::default(),
            retryable: false,
        }
    }

    pub fn status_code(&self) -> Option<u16> {
        self.status_code
    }

    pub fn code(&self) -> &'static str {
        self.code
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    pub fn retryable(&self) -> bool {
        self.retryable
    }
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for BackendError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_maps_to_501() {
        let err = BackendError::unsupported("bidi");
        assert_eq!(err.status_code(), Some(501));
        assert_eq!(err.code(), "UNSUPPORTED");
        assert!(!err.retryable());
    }

    #[test]
    fn unavailable_is_retryable() {
        assert!(BackendError::unavailable("worker restarting").retryable());
    }
}
