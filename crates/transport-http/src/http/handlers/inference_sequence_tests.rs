// Sequence-lifecycle envelope flag tests, split out of inference.rs to
// hold the file-size ratchet. Included by the `sequence_flag_tests` mod.
use super::*;

/// The Triton sequence lifecycle markers populate the envelope meta ONLY
/// on the KServe protocol path; native and OpenAI envelopes must stay
/// `None` even when a caller passes flags (defense in depth — only the
/// KServe preparation produces non-None values).
#[test]
fn build_infer_envelope_sets_sequence_flags_only_for_kserve() {
    let registry = crate::application::ir::CodecRegistry::new();
    let headers = HeaderMap::new();
    let body = RequestBody::Json(bytes::Bytes::from_static(br#"{"inputs":[]}"#));

    let kserve = build_infer_envelope(
        &registry,
        crate::protocol::ApiProtocol::Kserve,
        &body,
        &headers,
        "/v2/models/m/infer",
        "m",
        "1",
        Some(true),
        Some(false),
    )
    .expect("empty registry uses the transport fallback");
    assert_eq!(kserve.meta.sequence_start, Some(true));
    assert_eq!(kserve.meta.sequence_end, Some(false));

    for protocol in [
        crate::protocol::ApiProtocol::Legacy,
        crate::protocol::ApiProtocol::OpenaiCompact,
    ] {
        let envelope = build_infer_envelope(
            &registry,
            protocol,
            &body,
            &headers,
            "/predict",
            "m",
            "1",
            Some(true),
            Some(false),
        )
        .expect("empty registry uses the transport fallback");
        assert_eq!(
            envelope.meta.sequence_start, None,
            "{protocol:?} envelopes never carry sequence flags"
        );
        assert_eq!(envelope.meta.sequence_end, None);
    }
}

/// A registered codec's decode rejection must propagate instead of yielding a
/// fallback (default) envelope. The HTTP extractor normally rejects the same
/// body earlier; this exercises the builder's own contract.
#[test]
fn build_infer_envelope_propagates_a_registered_codec_error() {
    let mut registry = crate::application::ir::CodecRegistry::new();
    registry.register(Box::new(crate::protocol::kserve_codec::KSERVE_CODEC));

    let head = br#"{"inputs":[{"name":"a","parameters":{"binary_data_size":2}}]}"#;
    let mut headers = HeaderMap::new();
    headers.insert(
        crate::http::handlers::INFERENCE_HEADER_CONTENT_LENGTH,
        axum::http::HeaderValue::from_str(&head.len().to_string()).unwrap(),
    );
    // Declares a 2-byte tail but carries none: the codec rejects the body.
    let body = RequestBody::Json(bytes::Bytes::from_static(head));

    let error = build_infer_envelope(
        &registry,
        crate::protocol::ApiProtocol::Kserve,
        &body,
        &headers,
        "/v2/models/m/infer",
        "m",
        "1",
        None,
        None,
    )
    .expect_err("decode rejection must surface");
    assert_eq!(error.status().as_u16(), 400);
    assert!(error.message().contains("binary_data_size"));
}


fn meta(
    sequence_start: Option<bool>,
    sequence_end: Option<bool>,
) -> crate::application::ir::EnvelopeMeta {
    crate::application::ir::EnvelopeMeta {
        sequence_start,
        sequence_end,
        ..Default::default()
    }
}

/// An explicit boundary marker on the ensemble envelope is a client error
/// before any DAG step executes; false/absent markers and a plain
/// sequence_id are untouched.
#[test]
fn ensemble_rejects_explicit_sequence_boundary_only() {
    for (start, end) in [(Some(true), None), (None, Some(true)), (Some(true), Some(false))] {
        let err = reject_ensemble_sequence_boundary(&meta(start, end)).unwrap_err();
        assert!(
            matches!(err, AppError::Validation(_)),
            "start={start:?} end={end:?} must be rejected, got {err:?}"
        );
    }
    for (start, end) in [
        (None, None),
        (Some(false), None),
        (None, Some(false)),
        (Some(false), Some(false)),
    ] {
        assert!(
            reject_ensemble_sequence_boundary(&meta(start, end)).is_ok(),
            "start={start:?} end={end:?} must keep the historical behavior"
        );
    }
}
