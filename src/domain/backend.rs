//! Backend runtime identity.
//!
//! `ModelType` describes model shape (`Model` vs `Ensemble`); this enum is the
//! orthogonal runtime axis used by config, discovery, and the worker
//! handshake.

use serde::{Deserialize, Serialize};

/// Runtime that executes a model version.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackendKind {
    #[default]
    Python,
    Rust,
    /// Reserved for the deferred external HTTP/gRPC backend; not selectable in
    /// 0.9.0 config.
    External,
}

impl BackendKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Python => "python",
            Self::Rust => "rust",
            Self::External => "external",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_names_are_snake_case() {
        for (kind, name) in [
            (BackendKind::Python, "\"python\""),
            (BackendKind::Rust, "\"rust\""),
            (BackendKind::External, "\"external\""),
        ] {
            assert_eq!(serde_json::to_string(&kind).unwrap(), name);
            assert_eq!(serde_json::from_str::<BackendKind>(name).unwrap(), kind);
            assert_eq!(kind.as_str(), name.trim_matches('"'));
        }
    }

    #[test]
    fn default_is_python() {
        assert_eq!(BackendKind::default(), BackendKind::Python);
    }
}
