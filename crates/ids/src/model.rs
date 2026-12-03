//! Validated model identifiers.

use crate::error::IdError;
use std::fmt;
use std::ops::Deref;

const MAX_LEN: usize = 64;
const KIND: &str = "model";

/// A validated model name.
///
/// The rule mirrors the historical `engine::validation::validate_identifier`:
/// non-empty, at most 64 bytes, and only ASCII letters, digits, `_`, and `-`.
/// Construction always goes through [`ModelId::try_new`]; the field is private
/// so an invalid name cannot be built by struct literal.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ModelId(String);

impl ModelId {
    /// Validate `value` as a model identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdError::Empty`] when `value` is empty, [`IdError::TooLong`]
    /// when it exceeds 64 bytes, and [`IdError::InvalidCharacters`] when it
    /// contains a byte outside `[A-Za-z0-9_-]`.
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
        if !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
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

impl fmt::Display for ModelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for ModelId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Deref for ModelId {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl TryFrom<&str> for ModelId {
    type Error = IdError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for ModelId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_names() {
        for value in ["bert", "model-v1", "bert_base", "MyModel_123", "a"] {
            assert_eq!(ModelId::try_new(value).unwrap().as_str(), value);
        }
        assert!(ModelId::try_new("x".repeat(64)).is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(ModelId::try_new(""), Err(IdError::Empty { kind: "model" }));
    }

    #[test]
    fn rejects_too_long() {
        assert_eq!(
            ModelId::try_new("x".repeat(65)),
            Err(IdError::TooLong {
                kind: "model",
                max: 64,
                actual: 65,
            })
        );
    }

    #[test]
    fn rejects_bad_characters() {
        for value in [
            "../../etc/passwd",
            "..",
            "model/name",
            "model\\name",
            "model name",
            "model@name",
            "model.name",
            "model%20name",
            "model\x00name",
            "模型",
        ] {
            assert_eq!(
                ModelId::try_new(value),
                Err(IdError::InvalidCharacters { kind: "model" }),
                "value {value:?} must be rejected"
            );
        }
    }

    #[test]
    fn try_from_str_and_string() {
        let from_str = ModelId::try_from("m").unwrap();
        let from_string = ModelId::try_from(String::from("m")).unwrap();
        assert_eq!(from_str, from_string);
        assert!(ModelId::try_from("").is_err());
    }

    #[test]
    fn deref_as_ref_and_display() {
        let id = ModelId::try_new("m1").unwrap();
        assert_eq!(&*id, "m1");
        assert_eq!(id.as_ref(), "m1");
        assert_eq!(id.to_string(), "m1");
    }
}
