//! Client-supplied request identifiers.

use crate::error::IdError;
use std::fmt;
use std::ops::Deref;

const MAX_LEN: usize = 512;
const KIND: &str = "request";

/// A validated request identifier.
///
/// The value is echoed into logs, traces, and response headers, so the rule is
/// deliberately narrow: non-empty, at most 512 bytes, ASCII only. Construction
/// always goes through [`RequestId::try_new`]; the field is private to keep that
/// invariant.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RequestId(String);

impl RequestId {
    /// Validate `value` as a request identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdError::Empty`] when `value` is empty, [`IdError::TooLong`]
    /// when it exceeds 512 bytes, and [`IdError::InvalidCharacters`] when it
    /// contains non-ASCII bytes.
    pub fn try_new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        if value.is_empty() {
            return Err(IdError::Empty { kind: KIND });
        }
        if value.len() > MAX_LEN {
            return Err(IdError::TooLong {
                kind: KIND,
                max: MAX_LEN,
                actual: value.len(),
            });
        }
        if !value.is_ascii() {
            return Err(IdError::InvalidCharacters { kind: KIND });
        }
        Ok(Self(value))
    }

    /// Borrow the validated value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for RequestId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Deref for RequestId {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl TryFrom<&str> for RequestId {
    type Error = IdError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for RequestId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_non_empty_ascii_within_bound() {
        assert_eq!(
            RequestId::try_new("my-trace-123").unwrap().as_str(),
            "my-trace-123"
        );
        assert!(RequestId::try_new("x".repeat(512)).is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(
            RequestId::try_new(""),
            Err(IdError::Empty { kind: "request" })
        );
    }

    #[test]
    fn rejects_too_long() {
        assert_eq!(
            RequestId::try_new("x".repeat(513)),
            Err(IdError::TooLong {
                kind: "request",
                max: 512,
                actual: 513,
            })
        );
    }

    #[test]
    fn rejects_non_ascii() {
        assert_eq!(
            RequestId::try_new("trace-id-中文"),
            Err(IdError::InvalidCharacters { kind: "request" })
        );
    }

    #[test]
    fn try_from_str_and_string() {
        let from_str = RequestId::try_from("rid").unwrap();
        let from_string = RequestId::try_from(String::from("rid")).unwrap();
        assert_eq!(from_str, from_string);
        assert!(RequestId::try_from("").is_err());
    }

    #[test]
    fn deref_as_ref_and_display() {
        let id = RequestId::try_new("rid").unwrap();
        assert_eq!(&*id, "rid");
        assert_eq!(id.as_ref(), "rid");
        assert_eq!(id.to_string(), "rid");
    }
}
