// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Snapshot gate for the protocol-neutral error renderers.
//!
//! The wire shapes are frozen: a shape change shows up as a snapshot diff and
//! must be accepted deliberately. CI runs with `INSTA_UPDATE=no` (the default
//! in the snapshot harness), so stale snapshots fail.

use client_protocol::{kserve_error_value, openai_error_value, CanonicalError, ErrorStatus};

fn canonical() -> CanonicalError {
    CanonicalError {
        status: ErrorStatus::BAD_REQUEST,
        error_type: "invalid_request_error".to_string(),
        code: Some("invalid_request".to_string()),
        message: "bad request".to_string(),
        param: Some("messages".to_string()),
        extra: None,
        headers: None,
        from_model: false,
        log_detail: "bad request".to_string(),
    }
}

fn pretty(value: serde_json::Value) -> String {
    serde_json::to_string_pretty(&value).expect("error body is serializable")
}

#[test]
fn openai_error_body_is_stable() {
    insta::assert_snapshot!(
        "openai_error_body",
        pretty(openai_error_value(&canonical()))
    );
}

#[test]
fn kserve_error_body_is_stable() {
    insta::assert_snapshot!(
        "kserve_error_body",
        pretty(kserve_error_value(&canonical()))
    );
}

#[test]
fn payload_too_large_extra_is_merged() {
    let mut error = canonical();
    error.status = ErrorStatus::PAYLOAD_TOO_LARGE;
    error.code = Some("payload_too_large".to_string());
    error.param = None;
    error.extra = Some(serde_json::json!({
        "max_size": 1024,
        "actual_size": 2048
    }));
    insta::assert_snapshot!(
        "payload_too_large_extra",
        pretty(openai_error_value(&error))
    );
    insta::assert_snapshot!(
        "payload_too_large_kserve_drops_extra",
        pretty(kserve_error_value(&error))
    );
}
