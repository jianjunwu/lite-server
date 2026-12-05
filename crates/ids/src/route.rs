//! Inference route identifiers.

use crate::error::IdError;
use std::fmt;
use std::ops::Deref;

const MAX_LEN: usize = 512;
const KIND: &str = "route";

/// A validated inference route.
///
/// Routes are paths such as `/predict` and custom-route tails. A leading slash
/// is not required because the wire may carry a bare tail. The rule is
/// non-empty, at most 512 bytes, ASCII only, and no control characters.
/// Construction always goes through [`RouteId::try_new`]; the field is private
/// to keep that invariant.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RouteId(String);

impl RouteId {
    /// Validate `value` as a route identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdError::Empty`] when `value` is empty, [`IdError::TooLong`]
    /// when it exceeds 512 bytes, and [`IdError::InvalidCharacters`] when it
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

impl fmt::Display for RouteId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for RouteId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Deref for RouteId {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl TryFrom<&str> for RouteId {
    type Error = IdError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for RouteId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<RouteId> for String {
    fn from(id: RouteId) -> Self {
        id.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_leading_slash_and_bare_tails() {
        for value in ["/predict", "/v2/models/m/infer", "tail", "/custom/stream"] {
            assert_eq!(RouteId::try_new(value).unwrap().as_str(), value);
        }
        assert!(RouteId::try_new("x".repeat(512)).is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(RouteId::try_new(""), Err(IdError::Empty { kind: "route" }));
    }

    #[test]
    fn rejects_length_boundary() {
        assert_eq!(
            RouteId::try_new("x".repeat(513)),
            Err(IdError::TooLong {
                kind: "route",
                max: 512,
                actual: 513,
            })
        );
    }

    #[test]
    fn rejects_non_ascii_and_control_characters() {
        for value in [
            "/预测",
            "/predict\n",
            "/predict\r",
            "/predict\x00",
            "/predict\x7f",
        ] {
            assert_eq!(
                RouteId::try_new(value),
                Err(IdError::InvalidCharacters { kind: "route" }),
                "value {value:?} must be rejected"
            );
        }
    }

    #[test]
    fn try_from_str_and_string() {
        let from_str = RouteId::try_from("/predict").unwrap();
        let from_string = RouteId::try_from(String::from("/predict")).unwrap();
        assert_eq!(from_str, from_string);
        assert!(RouteId::try_from("").is_err());
        assert_eq!(String::from(from_str), "/predict");
    }

    #[test]
    fn deref_as_ref_and_display() {
        let id = RouteId::try_new("/predict").unwrap();
        assert_eq!(&*id, "/predict");
        assert_eq!(id.as_ref(), "/predict");
        assert_eq!(id.to_string(), "/predict");
    }
}
