//! Retry classification: the shared retry vocabulary for the client and
//! worker boundaries.

/// Retryability classification for an error: whether retrying the identical
/// request can succeed, and the server's backoff hint when one exists. The
/// engine's error-mapping table assigns one class per error variant; both
/// transports render from it (HTTP `Retry-After` / gRPC `retry-after`
/// metadata appear exactly when the class carries a hint).
///
/// Lives in the dependency-free `ids` leaf so the client axis
/// (`client-protocol`, which re-exports it at its historical path) and the
/// worker axis (`worker-sdk`) share one vocabulary without an inverted
/// dependency edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
    /// The request must not be retried as-is — validation, auth, not-found,
    /// conflicts, and opaque internal failures fail identically on retry.
    NotRetryable,
    /// A transient condition (queue full, overload, worker unavailable,
    /// deadline exceeded): the identical request may succeed later. No
    /// server backoff hint; the client picks its own backoff.
    Retryable,
    /// Transient, with a server backoff hint in seconds (rendered as HTTP
    /// `Retry-After` / gRPC `retry-after` metadata).
    RetryAfter(u64),
}

impl RetryClass {
    /// The server backoff hint in seconds, if one was supplied.
    pub const fn retry_after_secs(self) -> Option<u64> {
        match self {
            Self::RetryAfter(secs) => Some(secs),
            Self::NotRetryable | Self::Retryable => None,
        }
    }

    /// Whether retrying the identical request can succeed.
    pub const fn is_retryable(self) -> bool {
        !matches!(self, Self::NotRetryable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_variant_classifies_retryability() {
        assert!(!RetryClass::NotRetryable.is_retryable());
        assert!(RetryClass::Retryable.is_retryable());
        assert!(RetryClass::RetryAfter(1).is_retryable());
        assert!(RetryClass::RetryAfter(0).is_retryable());
    }

    #[test]
    fn retry_after_secs_exists_only_with_a_hint() {
        assert_eq!(RetryClass::NotRetryable.retry_after_secs(), None);
        assert_eq!(RetryClass::Retryable.retry_after_secs(), None);
        assert_eq!(RetryClass::RetryAfter(7).retry_after_secs(), Some(7));
        assert_eq!(RetryClass::RetryAfter(0).retry_after_secs(), Some(0));
    }

    #[test]
    fn variants_compare_by_value() {
        assert_eq!(RetryClass::RetryAfter(3), RetryClass::RetryAfter(3));
        assert_ne!(RetryClass::RetryAfter(3), RetryClass::RetryAfter(4));
        assert_ne!(RetryClass::RetryAfter(0), RetryClass::Retryable);
        assert_ne!(RetryClass::Retryable, RetryClass::NotRetryable);
    }
}
