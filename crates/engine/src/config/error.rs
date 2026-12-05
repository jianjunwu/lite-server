//! Configuration load and validation errors.

use std::path::PathBuf;

/// A configuration load or validation failure.
///
/// Library callers get a concrete error type with the file path and, where
/// the check knows it, the offending field. CLI entry points may still wrap
/// it in `anyhow` for reporting; it never crosses an application port.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The configuration file could not be read.
    #[error("failed to read config file {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// The configuration content was not valid YAML for its schema.
    #[error("failed to parse config {path}: {source}")]
    Parse {
        path: String,
        #[source]
        source: serde_yaml::Error,
    },
    /// A value failed a structural or range check.
    ///
    /// The variant is non-exhaustive so more structured context (line, value)
    /// can be added without breaking downstream constructors; use
    /// [`ConfigError::invalid`] / [`ConfigError::invalid_field`].
    #[non_exhaustive]
    #[error("{message}")]
    Invalid {
        /// Dot-path of the offending field when the check knows it.
        field: Option<String>,
        message: String,
    },
}

impl ConfigError {
    /// Build an invalid-value error whose message already names the field.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid {
            field: None,
            message: message.into(),
        }
    }

    /// Build an invalid-value error carrying the offending dot-path.
    pub fn invalid_field(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Invalid {
            field: Some(field.into()),
            message: message.into(),
        }
    }

    /// Dot-path of the offending field, when known.
    pub fn field(&self) -> Option<&str> {
        match self {
            Self::Invalid { field, .. } => field.as_deref(),
            Self::Read { .. } | Self::Parse { .. } => None,
        }
    }
}

/// Result of a configuration load or validation.
pub type ConfigResult<T> = Result<T, ConfigError>;
