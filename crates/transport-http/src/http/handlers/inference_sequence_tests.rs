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
    );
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
        );
        assert_eq!(
            envelope.meta.sequence_start, None,
            "{protocol:?} envelopes never carry sequence flags"
        );
        assert_eq!(envelope.meta.sequence_end, None);
    }
}
