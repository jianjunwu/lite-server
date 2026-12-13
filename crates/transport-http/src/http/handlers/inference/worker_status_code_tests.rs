//! Worker-supplied HTTP status validation.

use super::validated_worker_status;

#[test]
fn out_of_range_worker_status_is_dropped_not_truncated() {
    // `65940 as u16` wraps to 404; the validator must reject the raw i32.
    assert_eq!(validated_worker_status(65_940), None);
    // Outside the HTTP status range.
    assert_eq!(validated_worker_status(1_000), None);
    // Unset / non-positive values keep the handler default.
    assert_eq!(validated_worker_status(0), None);
    assert_eq!(validated_worker_status(-1), None);
    // Valid codes pass through unchanged.
    assert_eq!(
        validated_worker_status(503).map(|status| status.as_u16()),
        Some(503)
    );
}
