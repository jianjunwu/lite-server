//! Validated model version identifiers.

use crate::error::IdError;
use std::fmt;
use std::ops::Deref;

const MAX_LEN: usize = 64;
const KIND: &str = "version";

/// A validated model version.
///
/// The rule mirrors the historical `engine::validation::validate_version`:
/// non-empty, at most 64 bytes, no `..` (path traversal), no leading or
/// trailing `.`, and every byte in `[A-Za-z0-9._-]` with an alphanumeric first
/// character. Construction always goes through [`VersionId::try_new`]; the
/// field is private so an invalid version cannot be built by struct literal.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct VersionId(String);

impl VersionId {
    /// Validate `value` as a model version identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdError::Empty`] when `value` is empty, [`IdError::TooLong`]
    /// when it exceeds 64 bytes, and [`IdError::InvalidCharacters`] when it
    /// contains `..`, a leading/trailing `.`, or a byte outside the accepted
    /// set (a leading byte must still be alphanumeric).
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
        if value.contains("..") || value.starts_with('.') || value.ends_with('.') {
            return Err(IdError::InvalidCharacters { kind: KIND });
        }
        let mut bytes = value.bytes();
        // `value` is non-empty, so the first byte exists; the historical regex
        // requires it to be alphanumeric.
        let valid = bytes.next().is_some_and(|b| b.is_ascii_alphanumeric())
            && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.');
        if !valid {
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

impl fmt::Display for VersionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for VersionId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Deref for VersionId {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl TryFrom<&str> for VersionId {
    type Error = IdError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for VersionId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_versions() {
        for value in [
            "1",
            "1.0",
            "1.0.0",
            "v1",
            "v1.0.0",
            "my_version_test",
            "1.0.0.0",
            "v1.0.0-rc1",
        ] {
            assert_eq!(VersionId::try_new(value).unwrap().as_str(), value);
        }
        assert!(VersionId::try_new("x".repeat(64)).is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(
            VersionId::try_new(""),
            Err(IdError::Empty { kind: "version" })
        );
    }

    #[test]
    fn rejects_too_long() {
        assert_eq!(
            VersionId::try_new("x".repeat(65)),
            Err(IdError::TooLong {
                kind: "version",
                max: 64,
                actual: 65,
            })
        );
    }

    #[test]
    fn rejects_traversal_and_edge_dots() {
        for value in ["..", "../etc", "a..b", ".1", "1.", "."] {
            assert_eq!(
                VersionId::try_new(value),
                Err(IdError::InvalidCharacters { kind: "version" }),
                "value {value:?} must be rejected"
            );
        }
    }

    #[test]
    fn rejects_bad_characters_and_bad_first_byte() {
        for value in ["version/name", "model name", "v@1", "_1", "-1", "模型"] {
            assert_eq!(
                VersionId::try_new(value),
                Err(IdError::InvalidCharacters { kind: "version" }),
                "value {value:?} must be rejected"
            );
        }
    }

    #[test]
    fn try_from_str_and_string() {
        let from_str = VersionId::try_from("1.0.0").unwrap();
        let from_string = VersionId::try_from(String::from("1.0.0")).unwrap();
        assert_eq!(from_str, from_string);
        assert!(VersionId::try_from("").is_err());
    }

    #[test]
    fn deref_as_ref_and_display() {
        let id = VersionId::try_new("1.0").unwrap();
        assert_eq!(&*id, "1.0");
        assert_eq!(id.as_ref(), "1.0");
        assert_eq!(id.to_string(), "1.0");
    }
}
