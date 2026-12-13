//! Duration/range validation for float tunables that reach
//! `Duration::from_secs_f*` on the load and queue paths.

use super::super::*;

#[test]
fn ejection_max_timeout_is_validated_before_duration_conversion() {
    // `ejection_max_timeout` reaches `Duration::from_secs_f32` when the
    // outlier config is built (worker/lifecycle.rs); non-finite, negative and
    // overflow values must be rejected at the config boundary.
    for bad in [-1.0_f32, f32::NAN, f32::INFINITY, 1e20] {
        let cfg = ModelConfig {
            ejection_max_timeout: bad,
            ..Default::default()
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("ejection_max_timeout"),
            "validation should name the offending field for {bad}; got: {err}"
        );
    }
    assert!(ModelConfig::default().validate().is_ok());
}

#[test]
fn queue_timeout_secs_is_validated_before_duration_conversion() {
    // `queue_timeout_secs` reaches `Duration::from_secs_f32` when the queue
    // registers the version; reject inf/NaN/negative/overflow up front.
    for bad in [-1.0_f32, f32::NAN, f32::INFINITY, 1e20] {
        let cfg = ModelConfig {
            queue_timeout_secs: bad,
            ..Default::default()
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("queue_timeout_secs"),
            "validation should name the offending field for {bad}; got: {err}"
        );
    }
    assert!(ModelConfig::default().validate().is_ok());
}

#[test]
fn warmup_timeouts_are_validated_before_duration_conversion() {
    // Both warmup budgets are converted with `Duration::from_secs_f32` on the
    // load/warmup path; a NaN/negative/overflow value must fail validation
    // instead of panicking later.
    for field in ["timeout_secs", "total_timeout_secs"] {
        for bad in [-1.0_f32, f32::NAN, f32::INFINITY, 1e20] {
            let mut policy = WarmupPolicy::default();
            match field {
                "timeout_secs" => policy.timeout_secs = bad,
                _ => policy.total_timeout_secs = bad,
            }
            let cfg = ModelConfig {
                policies: ModelPolicies {
                    warmup: Some(policy),
                    ..Default::default()
                },
                ..Default::default()
            };
            let err = cfg.validate().unwrap_err().to_string();
            assert!(
                err.contains(field),
                "validation should name the offending warmup field {field} for {bad}; got: {err}"
            );
        }
    }
    assert!(ModelConfig::default().validate().is_ok());
}

#[test]
fn ejection_max_percent_validate_range() {
    // Documented range is 1-100; 0 floors to one ejected slot via .max(1) and
    // >100 claims every slot at once, mirroring recycle_max_percent.
    let validate = |ejection_max_percent| {
        ModelConfig {
            ejection_max_percent,
            ..Default::default()
        }
        .validate()
    };
    assert!(
        validate(0).is_err(),
        "0% is outside the documented 1-100 range"
    );
    assert!(validate(101).is_err(), "101% exceeds the documented range");
    assert!(validate(1).is_ok());
    assert!(validate(50).is_ok());
    assert!(validate(100).is_ok());
}
