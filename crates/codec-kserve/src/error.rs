//! Errors from the KServe binary/output encoding helpers.
//!
//! The codec crate cannot name the core `AppError`; the HTTP adapter maps this
//! type onto it at the boundary.

/// Failure while encoding a KServe response.
#[derive(Debug)]
pub enum CodecError {
    /// The request or worker output violates the KServe shape.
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
