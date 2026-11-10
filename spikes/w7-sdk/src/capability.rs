//! Capability declaration shared with the core.
//!
//! The production type lives in `lite-server-worker-protocol`; this stub keeps
//! the same bit-set shape so the trait signature and the validation tests can be
//! exercised without pulling in the wire crate.

use std::ops::{BitOr, BitOrAssign};

/// Bit set of worker capabilities.
///
/// A backend advertises exactly the paths it implements through
/// [`crate::backend::Backend::CAPABILITIES`]. The runtime validates the set
/// against config and the parity contract suite proves it against behavior.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CapabilitySet(u32);

impl CapabilitySet {
    pub const UNARY: Self = Self(1 << 0);
    pub const BATCH: Self = Self(1 << 1);
    pub const STREAM: Self = Self(1 << 2);
    pub const DECOUPLED: Self = Self(1 << 3);
    pub const BIDI: Self = Self(1 << 4);
    pub const CONTINUOUS_BATCHING: Self = Self(1 << 5);
    pub const CUSTOM_ROUTES: Self = Self(1 << 6);
    pub const CALLBACKS: Self = Self(1 << 7);
    pub const CUSTOM_METRICS: Self = Self(1 << 8);
    pub const ACCELERATOR_METRICS: Self = Self(1 << 9);
    pub const FILE_CHANGED: Self = Self(1 << 10);

    pub const fn empty() -> Self {
        Self(0)
    }

    pub const fn bits(self) -> u32 {
        self.0
    }

    pub const fn from_bits(bits: u32) -> Self {
        Self(bits)
    }

    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Parse the `flag` spelling used by `worker-parity.toml` and fixtures.
    pub fn from_flag(flag: &str) -> Option<Self> {
        Some(match flag {
            "UNARY" => Self::UNARY,
            "BATCH" => Self::BATCH,
            "STREAM" => Self::STREAM,
            "DECOUPLED" => Self::DECOUPLED,
            "BIDI" => Self::BIDI,
            "CONTINUOUS_BATCHING" => Self::CONTINUOUS_BATCHING,
            "CUSTOM_ROUTES" => Self::CUSTOM_ROUTES,
            "CALLBACKS" => Self::CALLBACKS,
            "CUSTOM_METRICS" => Self::CUSTOM_METRICS,
            "ACCELERATOR_METRICS" => Self::ACCELERATOR_METRICS,
            "FILE_CHANGED" => Self::FILE_CHANGED,
            _ => return None,
        })
    }
}

impl BitOr for CapabilitySet {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        self.union(rhs)
    }
}

impl BitOrAssign for CapabilitySet {
    fn bitor_assign(&mut self, rhs: Self) {
        *self = self.union(rhs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_operations() {
        let caps = CapabilitySet::UNARY | CapabilitySet::STREAM;
        assert!(caps.contains(CapabilitySet::UNARY));
        assert!(caps.contains(CapabilitySet::UNARY | CapabilitySet::STREAM));
        assert!(!caps.contains(CapabilitySet::BATCH));
        assert!(CapabilitySet::empty().is_empty());
    }

    #[test]
    fn parity_flags_parse() {
        assert_eq!(
            CapabilitySet::from_flag("CONTINUOUS_BATCHING"),
            Some(CapabilitySet::CONTINUOUS_BATCHING)
        );
        assert_eq!(CapabilitySet::from_flag("NOT_A_FLAG"), None);
    }
}
