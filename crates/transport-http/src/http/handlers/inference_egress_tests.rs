use super::*;

/// The ensemble egress injects the output step's status and headers,
/// reusing the same `BLOCKED_RESPONSE_HEADERS` policy as the direct unary
/// path — a worker may add headers but never override `content-type`.
#[test]
fn step_metadata_injects_status_and_filters_blocked_headers() {
    let mut resp = Json(json!({"ok": true})).into_response();
    let meta = crate::ensemble::StepResponseMeta {
        status_code: 201,
        headers: [
            ("x-tenant-id".to_string(), "acme".to_string()),
            // Server-owned: must be dropped, not overwritten.
            ("content-type".to_string(), "text/evil".to_string()),
        ]
        .into(),
    };
    apply_step_meta(&mut resp, Some(&meta));

    assert_eq!(resp.status().as_u16(), 201);
    assert_eq!(
        resp.headers().get("x-tenant-id").unwrap(),
        "acme",
        "a worker-supplied header must reach the client"
    );
    assert_eq!(
        resp.headers().get("content-type").unwrap(),
        "application/json",
        "content-type is server-owned (BLOCKED_RESPONSE_HEADERS)"
    );
}

/// `status_code: 0` means "the worker supplied none" — the transport
/// keeps its own status. `None` metadata is a complete no-op.
#[test]
fn absent_metadata_leaves_the_response_untouched() {
    let mut resp = Json(json!({"ok": true})).into_response();
    apply_step_meta(
        &mut resp,
        Some(&crate::ensemble::StepResponseMeta::default()),
    );
    assert_eq!(resp.status().as_u16(), 200);

    let mut resp = Json(json!({"ok": true})).into_response();
    apply_step_meta(&mut resp, None);
    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers().get("content-type").unwrap(),
        "application/json"
    );
}
