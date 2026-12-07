/// Stable sequence identity for continuous batching.
///
/// The field is private so the wire value stays a plain `u64` while the domain
/// type can gain validation or construction rules without changing callers.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct SequenceId(u64);

impl SequenceId {
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl From<u64> for SequenceId {
    fn from(value: u64) -> Self {
        Self::new(value)
    }
}

impl From<SequenceId> for u64 {
    fn from(id: SequenceId) -> Self {
        id.as_u64()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_and_as_u64_round_trip() {
        assert_eq!(SequenceId::new(42).as_u64(), 42);
        assert_eq!(SequenceId::new(0).as_u64(), 0);
        assert_eq!(SequenceId::new(u64::MAX).as_u64(), u64::MAX);
    }

    #[test]
    fn from_conversions_round_trip() {
        let id = SequenceId::from(7_u64);
        assert_eq!(u64::from(id), 7);
    }

    #[test]
    fn default_is_zero() {
        assert_eq!(SequenceId::default().as_u64(), 0);
    }
}
