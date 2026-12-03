//! Validation errors for the identifier newtypes.

use std::fmt;

/// Why an identifier value was rejected.
///
/// `kind` names the identifier family (for example `"request"`), so a caller
/// can report the problem without parsing the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdError {
    /// The value was empty.
    Empty { kind: &'static str },
    /// The value exceeded the family's byte-length bound.
    TooLong {
        kind: &'static str,
        max: usize,
        actual: usize,
    },
    /// The value contained a byte outside the family's accepted set.
    InvalidCharacters { kind: &'static str },
}

impl fmt::Display for IdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty { kind } => write!(f, "{kind} identifier cannot be empty"),
            Self::TooLong { kind, max, actual } => write!(
                f,
                "{kind} identifier is {actual} bytes, maximum is {max} bytes"
            ),
            Self::InvalidCharacters { kind } => {
                write!(f, "{kind} identifier contains invalid characters")
            }
        }
    }
}

impl std::error::Error for IdError {}
