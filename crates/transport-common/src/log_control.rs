//! Runtime log-level control seam for the transport layer.
//!
//! The composition root owns the tracing subscriber and its reloadable
//! filters; the HTTP adapter only needs a narrow, transport-shaped view of
//! that ownership. Defining the trait here — with no tracing-subscriber
//! types in any signature — keeps the root crate's subscriber generics from
//! leaking across the crate boundary (the same layering rule `AppState`
//! follows).

/// The leveled vocabulary both the Triton logging fields and the Rust core
/// filters can express.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Off,
}

impl LogLevel {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            LogLevel::Trace => "trace",
            LogLevel::Debug => "debug",
            LogLevel::Info => "info",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
            LogLevel::Off => "off",
        }
    }

    /// Parse a configured or requested level. Accepts the Python `logging`
    /// spelling `warning` for `warn` (the alias the startup filter
    /// normalization already maps); anything else is an error so a typo
    /// never silently becomes a different level.
    ///
    /// # Errors
    /// Returns a human-readable message naming the rejected value.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.to_ascii_lowercase().as_str() {
            "trace" => Ok(LogLevel::Trace),
            "debug" => Ok(LogLevel::Debug),
            "info" => Ok(LogLevel::Info),
            "warn" | "warning" => Ok(LogLevel::Warn),
            "error" => Ok(LogLevel::Error),
            "off" => Ok(LogLevel::Off),
            other => Err(format!(
                "invalid log level '{other}': expected trace, debug, info, warn, error, or off"
            )),
        }
    }
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Runtime control over the Rust core's log filtering.
///
/// Implemented by the composition root on top of its reloadable subscriber
/// layers and consumed by the HTTP `/v2/logging` handlers through
/// `AppState`. `Send + Sync` because the handle is shared process-wide.
pub trait LogLevelControl: Send + Sync {
    /// The level the core filters currently apply.
    fn current_level(&self) -> LogLevel;

    /// Apply a new level to every reloadable filter as one logical update.
    /// Implementations must treat the filter set atomically: roll back or
    /// fail loudly rather than leave two filters disagreeing.
    ///
    /// # Errors
    /// Returns a human-readable message when the update could not be applied
    /// (or rolled back) consistently.
    fn set_level(&self, level: LogLevel) -> Result<(), String>;

    /// True when a valid `RUST_LOG` supplied the effective filter: the
    /// environment variable is the operator's explicit authority and network
    /// writes must not silently rewrite it.
    fn env_locked(&self) -> bool;

    /// The configured info-level log file destination; `None` when the
    /// server logs to stdout only. Read-only: log destinations are
    /// startup-only configuration.
    fn log_file(&self) -> Option<String>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_accepts_the_full_vocabulary() {
        for (input, expected) in [
            ("trace", LogLevel::Trace),
            ("debug", LogLevel::Debug),
            ("info", LogLevel::Info),
            ("warn", LogLevel::Warn),
            ("error", LogLevel::Error),
            ("off", LogLevel::Off),
        ] {
            assert_eq!(LogLevel::parse(input), Ok(expected), "{input}");
            assert_eq!(expected.as_str(), input, "as_str round-trips {input}");
        }
    }

    /// The Python `logging` spelling must keep working (the benchmark
    /// harness and Python users write `warning`); the parse is also
    /// case-insensitive so `WARN` from a shell export is not a typo.
    #[test]
    fn parse_accepts_the_warning_alias_and_case() {
        assert_eq!(LogLevel::parse("warning"), Ok(LogLevel::Warn));
        assert_eq!(LogLevel::parse("WARN"), Ok(LogLevel::Warn));
        assert_eq!(LogLevel::parse("Info"), Ok(LogLevel::Info));
    }

    /// A typo must be an error, never a silent fallback — a level filter
    /// built from a dropped directive would log at the wrong verbosity.
    #[test]
    fn parse_rejects_unknown_levels() {
        let err = LogLevel::parse("debu").unwrap_err();
        assert!(err.contains("debu"), "the message names the value: {err}");
        assert!(LogLevel::parse("").is_err());
        assert!(LogLevel::parse("all").is_err());
    }
}
