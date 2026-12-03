// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Snapshot gate for the protocol-neutral error renderers.
//!
//! The wire shapes are frozen: a shape change shows up as a snapshot diff and
//! must be accepted deliberately. CI runs with `INSTA_UPDATE=no` (the default
//! in the snapshot harness), so stale snapshots fail.

use client_protocol::{kserve_error_value, openai_error_value, CanonicalError, ErrorStatus};

fn canonical() -> CanonicalError {
    CanonicalError::new(
        ErrorStatus::BAD_REQUEST,
        "invalid_request_error",
        "bad request",
    )
    .with_code("invalid_request")
    .with_param("messages")
    .with_log_detail("bad request")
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
    let error = CanonicalError::new(
        ErrorStatus::PAYLOAD_TOO_LARGE,
        "invalid_request_error",
        "bad request",
    )
    .with_code("payload_too_large")
    .with_extra(serde_json::json!({
        "max_size": 1024,
        "actual_size": 2048
    }))
    .with_log_detail("bad request");
    insta::assert_snapshot!(
        "payload_too_large_extra",
        pretty(openai_error_value(&error))
    );
    insta::assert_snapshot!(
        "payload_too_large_kserve_drops_extra",
        pretty(kserve_error_value(&error))
    );
}

#[test]
fn builder_render_matches_golden() {
    let error = canonical();
    assert_eq!(error.status(), ErrorStatus::BAD_REQUEST);
    assert_eq!(error.error_type(), "invalid_request_error");
    assert_eq!(error.code(), Some("invalid_request"));
    assert_eq!(error.message(), "bad request");
    assert_eq!(error.param(), Some("messages"));
    assert_eq!(error.extra(), None);
    assert_eq!(error.headers(), None);
    assert!(!error.from_model());
    assert_eq!(error.log_detail(), "bad request");
    assert_eq!(
        openai_error_value(&error),
        serde_json::json!({
            "error": {
                "type": "invalid_request_error",
                "message": "bad request",
                "code": "invalid_request",
                "param": "messages"
            }
        })
    );
    assert_eq!(
        kserve_error_value(&error),
        serde_json::json!({ "error": "bad request" })
    );
}
