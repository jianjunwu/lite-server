//! Worker slot identifiers.

/// A zero-based worker slot identity.
///
/// Every `u32` names a valid slot; the bound is the version's worker count,
/// which the registry and scheduler validate. The newtype keeps the wire value
/// a plain `u32` while giving engine and transport APIs one identity type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WorkerId(u32);

impl WorkerId {
    #[must_use]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

impl From<u32> for WorkerId {
    fn from(value: u32) -> Self {
        Self::new(value)
    }
}

impl From<WorkerId> for u32 {
    fn from(id: WorkerId) -> Self {
        id.as_u32()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_and_as_u32_round_trip() {
        assert_eq!(WorkerId::new(0).as_u32(), 0);
        assert_eq!(WorkerId::new(7).as_u32(), 7);
        assert_eq!(WorkerId::new(u32::MAX).as_u32(), u32::MAX);
    }

    #[test]
    fn from_conversions_round_trip() {
        assert_eq!(u32::from(WorkerId::from(9_u32)), 9);
        assert_eq!(WorkerId::from(0_u32), WorkerId::new(0));
    }
}
