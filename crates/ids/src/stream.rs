//! Worker stream identifiers.

use crate::error::IdError;
use std::fmt;
use std::ops::Deref;

const MAX_LEN: usize = 128;
const KIND: &str = "stream";

/// A validated stream identifier.
///
/// The value is forwarded to the worker and echoed in logs and spans, so the
/// rule is deliberately narrow: non-empty, at most 128 bytes, ASCII only, and
/// no control characters. Construction always goes through
/// [`StreamId::try_new`]; the field is private to keep that invariant.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StreamId(String);

impl StreamId {
    /// Validate `value` as a stream identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdError::Empty`] when `value` is empty, [`IdError::TooLong`]
    /// when it exceeds 128 bytes, and [`IdError::InvalidCharacters`] when it
    /// contains non-ASCII bytes or control characters.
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
        if !value.is_ascii() || value.bytes().any(|b| b < 0x20 || b == 0x7f) {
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

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for StreamId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Deref for StreamId {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl TryFrom<&str> for StreamId {
    type Error = IdError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for StreamId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<StreamId> for String {
    fn from(id: StreamId) -> Self {
        id.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_generated_stream_ids() {
        for value in ["stream-1", "http-bidi-2b6c", "grpc-decoupled-abc", "s"] {
            assert_eq!(StreamId::try_new(value).unwrap().as_str(), value);
        }
        assert!(StreamId::try_new("x".repeat(128)).is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(
            StreamId::try_new(""),
            Err(IdError::Empty { kind: "stream" })
        );
    }

    #[test]
    fn rejects_length_boundary() {
        assert_eq!(
            StreamId::try_new("x".repeat(129)),
            Err(IdError::TooLong {
                kind: "stream",
                max: 128,
                actual: 129,
            })
        );
    }

    #[test]
    fn rejects_non_ascii_and_control_characters() {
        for value in [
            "stream-中文",
            "stream\n1",
            "stream\r",
            "stream\x00",
            "stream\x7f",
        ] {
            assert_eq!(
                StreamId::try_new(value),
                Err(IdError::InvalidCharacters { kind: "stream" }),
                "value {value:?} must be rejected"
            );
        }
    }

    #[test]
    fn try_from_str_and_string() {
        let from_str = StreamId::try_from("sid").unwrap();
        let from_string = StreamId::try_from(String::from("sid")).unwrap();
        assert_eq!(from_str, from_string);
        assert!(StreamId::try_from("").is_err());
        assert_eq!(String::from(from_str), "sid");
    }

    #[test]
    fn deref_as_ref_and_display() {
        let id = StreamId::try_new("stream-1").unwrap();
        assert_eq!(&*id, "stream-1");
        assert_eq!(id.as_ref(), "stream-1");
        assert_eq!(id.to_string(), "stream-1");
    }
}
