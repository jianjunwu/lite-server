//! Unit tests for the KServe codec, split out for the file-size ratchet.

use super::*;
use client_protocol::ProtocolCodec;

#[test]
fn envelope_probe_requires_complete_inputs() {
    assert!(KSERVE_CODEC.detect_body(br#"{"inputs":[{"name":"x","shape":[1],"datatype":"FP32"}]}"#));
    assert!(!KSERVE_CODEC.detect_body(br#"{"inputs":[]}"#));
    assert!(!KSERVE_CODEC.detect_body(br#"{"inputs":[{"name":"x","shape":[1]}]}"#));
    assert!(!KSERVE_CODEC.detect_body(br#"{"input":21}"#));
    assert!(!KSERVE_CODEC.detect_body(b"not-json"));
}

#[test]
fn value_envelope_probe_matches_the_byte_probe() {
    for head in [
        &br#"{"inputs":[{"name":"x","shape":[1],"datatype":"FP32"}]}"#[..],
        &br#"{"inputs":[]}"#[..],
        &br#"{"inputs":[{"name":"x","shape":[1]}]}"#[..],
        &br#"{"inputs":[{"name":null,"shape":[1],"datatype":"FP32"}]}"#[..],
        &br#"{"inputs":[{"name":"x","shape":null,"datatype":"FP32"}]}"#[..],
        &br#"{"input":21}"#[..],
    ] {
        let value: Value = serde_json::from_slice(head).unwrap();
        assert_eq!(
            is_kserve_envelope(&value),
            KSERVE_CODEC.detect_body(head),
            "value probe must match byte probe for {head:?}"
        );
    }
}

#[test]
fn triton_head_validation_matches_the_extractor_contract() {
    let ok = br#"{"inputs":[
        {"name":"a","parameters":{"binary_data_size":2}},
        {"name":"b","data":[1]},
        {"name":"c","parameters":{"binary_data_size":3}}
    ]}"#;
    assert_eq!(triton_binary_tail_sum(ok).unwrap(), 5);

    let no_data = br#"{"inputs":[{"name":"a"}]}"#;
    assert_eq!(
        triton_binary_tail_sum(no_data).unwrap_err(),
        "input must declare data or binary_data_size"
    );

    let unnamed = br#"{"inputs":[{"parameters":{"binary_data_size":2}}]}"#;
    assert_eq!(
        triton_binary_tail_sum(unnamed).unwrap_err(),
        "input with binary_data_size must declare name"
    );

    let duplicate = br#"{"inputs":[
        {"name":"a","parameters":{"binary_data_size":1}},
        {"name":"a","parameters":{"binary_data_size":1}}
    ]}"#;
    assert!(triton_binary_tail_sum(duplicate)
        .unwrap_err()
        .contains("duplicate"));
}

#[test]
fn triton_head_dedupes_every_named_input_and_rejects_ambiguous_entries() {
    // Data-only inputs bypassed the binary-size check and slipped through
    // duplicates; the name set now spans every input.
    let duplicate_data_only = br#"{"inputs":[
        {"name":"a","data":[1]},
        {"name":"a","data":[2]}
    ]}"#;
    assert!(triton_binary_tail_sum(duplicate_data_only)
        .unwrap_err()
        .contains("duplicate"));

    // A sized input and a data-only input may not share a name either.
    let duplicate_mixed = br#"{"inputs":[
        {"name":"a","parameters":{"binary_data_size":1}},
        {"name":"a","data":[1]}
    ]}"#;
    assert!(triton_binary_tail_sum(duplicate_mixed)
        .unwrap_err()
        .contains("duplicate"));

    // `data` and `binary_data_size` on one input are mutually exclusive.
    let both = br#"{"inputs":[
        {"name":"a","data":[1],"parameters":{"binary_data_size":1}}
    ]}"#;
    assert!(triton_binary_tail_sum(both).unwrap_err().contains("both"));
}

#[test]
fn decode_splits_the_binary_tail_without_copying() {
    let head = br#"{"inputs":[{"name":"a","parameters":{"binary_data_size":2}}]}"#;
    let mut headers = ProtocolHeaders::default();
    headers.insert(INFERENCE_HEADER_CONTENT_LENGTH, head.len().to_string());
    let mut body = head.to_vec();
    body.extend_from_slice(b"hi");
    let body = Bytes::from(body);

    let envelope = KSERVE_CODEC
        .decode(
            body.clone(),
            EnvelopeMeta {
                headers,
                ..EnvelopeMeta::default()
            },
        )
        .unwrap();
    let EnvelopePayload::Kserve(kserve) = envelope.payload else {
        panic!("expected kserve payload");
    };
    assert_eq!(kserve.head, Bytes::from_static(head));
    assert_eq!(kserve.tail.as_deref(), Some(b"hi".as_slice()));
}

#[test]
fn checked_u32_len_accepts_the_maximum_and_rejects_overflow() {
    assert_eq!(checked_u32_len(u32::MAX as usize).unwrap(), u32::MAX);
    let err = checked_u32_len(u32::MAX as usize + 1).unwrap_err();
    match err {
        CodecError::Invalid(message) => {
            assert!(message.contains("u32"), "unexpected message: {message}");
        }
        other => panic!("expected an invalid error, got {other:?}"),
    }
}

#[test]
fn bytes_encoding_keeps_the_little_endian_length_prefix() {
    assert_eq!(
        encode_value("BYTES", &json!("hi")).unwrap(),
        vec![2, 0, 0, 0, b'h', b'i']
    );
}

#[test]
fn binary_output_encodes_head_and_tail() {
    let req = BinaryOutputRequest {
        id: Some("r1".to_string()),
        model_name: "m".to_string(),
        model_version: Some("1".to_string()),
        binary_outputs: None,
        force_json_outputs: Vec::new(),
    };
    let value = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [
            {"name": "y", "shape": [2], "datatype": "INT32", "data": [1, 2]}
        ]
    });
    let response = encode_binary_output(&value, &req, 200, ProtocolHeaders::default()).unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(
        response.media_type.as_deref(),
        Some("application/octet-stream")
    );
    let head_len: usize = response
        .headers
        .get(INFERENCE_HEADER_CONTENT_LENGTH)
        .unwrap()
        .parse()
        .unwrap();
    let ProtocolBody::Bytes { bytes, .. } = response.body else {
        panic!("expected bytes body");
    };
    assert_eq!(bytes.len(), head_len + 8);
    let head: Value = serde_json::from_slice(&bytes[..head_len]).unwrap();
    assert_eq!(head["model_name"], "m");
    assert_eq!(head["model_version"], "1");
    assert_eq!(head["id"], "r1");
    assert!(head["outputs"][0].get("data").is_none());
    assert_eq!(
        head["outputs"][0]["parameters"]["binary_data_size"],
        json!(8)
    );
    assert_eq!(&bytes[head_len..], &[1, 0, 0, 0, 2, 0, 0, 0]);
}

#[test]
fn binary_output_by_name_leaves_other_outputs_json() {
    let req = BinaryOutputRequest {
        id: None,
        model_name: "m".to_string(),
        model_version: None,
        binary_outputs: Some(vec!["a".to_string()]),
        force_json_outputs: Vec::new(),
    };
    let value = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [
            {"name": "a", "shape": [1], "datatype": "UINT8", "data": [7]},
            {"name": "b", "shape": [1], "datatype": "FP32", "data": [0.5]}
        ]
    });
    let response = encode_binary_output(&value, &req, 200, ProtocolHeaders::default()).unwrap();
    let head_len: usize = response
        .headers
        .get(INFERENCE_HEADER_CONTENT_LENGTH)
        .unwrap()
        .parse()
        .unwrap();
    let ProtocolBody::Bytes { bytes, .. } = response.body else {
        panic!("expected bytes body");
    };
    let head: Value = serde_json::from_slice(&bytes[..head_len]).unwrap();
    assert!(head["outputs"][0].get("data").is_none());
    assert_eq!(head["outputs"][1]["data"], json!([0.5]));
    assert_eq!(&bytes[head_len..], &[7]);
}

#[allow(clippy::result_large_err)]
fn decode_with_ihcl(body: &[u8], ihcl: Option<&str>) -> Result<InferEnvelope, CanonicalError> {
    let mut headers = ProtocolHeaders::default();
    if let Some(ihcl) = ihcl {
        headers.insert(INFERENCE_HEADER_CONTENT_LENGTH, ihcl.to_string());
    }
    KSERVE_CODEC.decode(
        Bytes::from(body.to_vec()),
        EnvelopeMeta {
            headers,
            ..EnvelopeMeta::default()
        },
    )
}

#[test]
fn decode_still_accepts_a_plain_json_body_without_ihcl() {
    let body = br#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}]}"#;
    for envelope in [
        decode_with_ihcl(body, None).unwrap(),
        decode_with_ihcl(body, Some("0")).unwrap(),
    ] {
        let EnvelopePayload::Kserve(kserve) = envelope.payload else {
            panic!("expected kserve payload");
        };
        assert_eq!(kserve.head, Bytes::from_static(body));
        assert!(kserve.tail.is_none(), "IHCL 0 is the plain JSON fallback");
    }
}

#[test]
fn decode_rejects_malformed_or_oversized_ihcl() {
    let body = br#"{"inputs":[{"name":"a","parameters":{"binary_data_size":2}}]}"#;
    for ihcl in ["not-a-number", "12x"] {
        let error = decode_with_ihcl(body, Some(ihcl)).unwrap_err();
        assert_eq!(error.status(), client_protocol::ErrorStatus::BAD_REQUEST);
        assert!(
            error.message().contains("inference-header-content-length"),
            "unexpected message: {}",
            error.message()
        );
    }
    let error = decode_with_ihcl(body, Some("999")).unwrap_err();
    assert_eq!(error.status(), client_protocol::ErrorStatus::BAD_REQUEST);
    assert!(
        error.message().contains("exceeds body length"),
        "unexpected message: {}",
        error.message()
    );
}

#[test]
fn decode_rejects_a_malformed_binary_head() {
    // The head is not JSON at all.
    let body = b"nope-and-a-tail";
    let error = decode_with_ihcl(body, Some("4")).unwrap_err();
    assert_eq!(error.status(), client_protocol::ErrorStatus::BAD_REQUEST);
    assert!(
        error.message().contains("invalid JSON head"),
        "unexpected message: {}",
        error.message()
    );
}

#[test]
fn tail_len_matches_compares_as_u64() {
    assert!(tail_len_matches(0, 0));
    assert!(tail_len_matches(5, 5));
    assert!(!tail_len_matches(5, 6));
    // 2^32 + 5 must not truncate to 5 on a 32-bit target.
    assert!(!tail_len_matches((1u64 << 32) + 5, 5));
}

#[test]
fn bf16_rounds_once_from_the_f64_representation() {
    // Plain values and specials keep the documented encoding.
    assert_eq!(f64_to_bf16_bits(0.0), 0x0000);
    assert_eq!(f64_to_bf16_bits(-0.0), 0x8000);
    assert_eq!(f64_to_bf16_bits(1.0), 0x3F80);
    assert_eq!(f64_to_bf16_bits(-2.0), 0xC000);
    assert_eq!(f64_to_bf16_bits(f64::INFINITY), 0x7F80);
    assert_eq!(f64_to_bf16_bits(f64::NEG_INFINITY), 0xFF80);
    assert_eq!(f64_to_bf16_bits(f64::NAN) & 0x7F80, 0x7F80);
    assert_eq!(f64_to_bf16_bits(f64::MAX), 0x7F80);
    // Smallest bf16 subnormals.
    assert_eq!(f64_to_bf16_bits(2f64.powi(-133)), 0x0001);
    assert_eq!(f64_to_bf16_bits(-2f64.powi(-133)), 0x8001);
    assert_eq!(f64_to_bf16_bits(2f64.powi(-134)), 0x0000);
    // Exact tie between 1.0 and 1.0078125 rounds to even (1.0).
    let tie = 1.0 + 2f64.powi(-8);
    assert_eq!(f64_to_bf16_bits(tie), 0x3F80);

    // A value just above the tie belongs to the upper neighbor. Rounding
    // through f32 first snaps it onto the tie and then down to 1.0.
    let just_above = tie + 2f64.powi(-30);
    assert_eq!(f64_to_bf16_bits(just_above), 0x3F81);
    let just_below = tie - 2f64.powi(-30);
    assert_eq!(f64_to_bf16_bits(just_below), 0x3F80);
}

#[test]
fn fp16_rounds_once_from_the_f64_representation() {
    // 1 + 2^-11 is the exact tie between 1.0 and 1 + 2^-10; ties-to-even
    // selects 1.0.
    let tie = 1.0 + 2f64.powi(-11);
    assert_eq!(f64_to_f16_bits(tie), 0x3C00);
    // Just above the tie rounds up. Rounding through f32 first snaps the value
    // onto the tie and then down to 1.0.
    let just_above = 1.0004882812500002_f64;
    assert_eq!(f64_to_f16_bits(just_above), 0x3C01);
    assert_eq!(
        encode_value("FP16", &json!(just_above)).unwrap(),
        0x3C01u16.to_le_bytes().to_vec()
    );
}

/// Slow, arithmetic reference: scale the value by the bf16 step and round
/// the quotient with ties-to-even. Independent of the bit-twiddling above.
fn reference_bf16(value: f64) -> u16 {
    if value.is_nan() {
        return ((value.to_bits() >> 48) as u16 & 0x8000) | 0x7F80 | 0x40;
    }
    if value.is_infinite() {
        return ((value.to_bits() >> 48) as u16 & 0x8000) | 0x7F80;
    }
    let sign = (value.to_bits() >> 48) as u16 & 0x8000;
    let magnitude = value.abs();
    if magnitude == 0.0 {
        return sign;
    }
    let exp = ((value.to_bits() >> 52) & 0x7FF) as i32;
    if exp == 0x7FF {
        return sign | 0x7F80;
    }
    if exp == 0 {
        // Below 2^-1022, far under the smallest bf16 subnormal.
        return sign;
    }
    let unbiased = exp - 1023;
    if unbiased < -126 {
        let scaled = magnitude / 2f64.powi(-133);
        let rounded = scaled.round_ties_even();
        return sign | rounded as u16;
    }
    let scaled = magnitude / 2f64.powi(unbiased - 7);
    let mut rounded = scaled.round_ties_even() as i64;
    let mut exponent = unbiased;
    if rounded == 256 {
        exponent += 1;
        rounded = 128;
    }
    if exponent >= 128 {
        return sign | 0x7F80;
    }
    sign | (((exponent + 127) as u16) << 7) | (rounded as u16 - 128)
}

#[test]
fn bf16_matches_a_single_rounding_reference_over_a_sweep() {
    // Sweep mantissas across several magnitudes plus values at the f32
    // rounding granularity, where double rounding is observable.
    let mut checked = 0;
    for exponent in -140..=128 {
        let base = 2f64.powi(exponent);
        for step in 0..64u32 {
            let fraction = f64::from(step) / 64.0;
            for offset in [0.0, 2f64.powi(-24), 2f64.powi(-30), -2f64.powi(-30)] {
                let value = base * (1.0 + fraction) + base * offset;
                assert_eq!(
                    f64_to_bf16_bits(value),
                    reference_bf16(value),
                    "value {value:e} (2^{exponent} * (1 + {fraction}) + {offset:e})"
                );
                assert_eq!(
                    f64_to_bf16_bits(-value),
                    reference_bf16(-value),
                    "negative value {value:e}"
                );
                checked += 1;
            }
        }
    }
    assert!(checked > 10_000, "sweep must cover a meaningful range");
}

#[test]
fn per_output_binary_selection_rejects_non_boolean_flags() {
    let value = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [{"name": "y", "parameters": {"binary_data": "yes"}}]
    });
    let error = parse_binary_output_request_value(&value, "m", None).unwrap_err();
    match error {
        CodecError::Invalid(message) => {
            assert!(
                message.contains("binary_data"),
                "unexpected message: {message}"
            );
            assert!(message.contains("boolean"), "unexpected message: {message}");
        }
        other => panic!("expected an invalid error, got {other:?}"),
    }
}

#[test]
fn per_output_binary_selection_requires_a_usable_name() {
    let value = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [{"parameters": {"binary_data": true}}]
    });
    let error = parse_binary_output_request_value(&value, "m", None).unwrap_err();
    match error {
        CodecError::Invalid(message) => {
            assert!(message.contains("name"), "unexpected message: {message}");
        }
        other => panic!("expected an invalid error, got {other:?}"),
    }
}

#[test]
fn per_output_binary_selection_keeps_the_documented_shapes() {
    let top = json!({
        "id": "r1",
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "parameters": {"binary_data_output": true}
    });
    let request = parse_binary_output_request_value(&top, "m", None)
        .unwrap()
        .expect("top-level flag enables the feature");
    assert!(request.binary_outputs.is_none());
    assert!(request.force_json_outputs.is_empty());
    assert_eq!(request.id.as_deref(), Some("r1"));

    let named = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [
            {"name": "a", "parameters": {"binary_data": true}},
            {"name": "b", "parameters": {"binary_data": false}},
            {"name": "c"}
        ]
    });
    let request = parse_binary_output_request_value(&named, "m", None)
        .unwrap()
        .expect("named selection enables the feature");
    assert_eq!(
        request.binary_outputs.as_deref(),
        Some(&["a".to_string()][..])
    );
    assert!(
        request.force_json_outputs.is_empty(),
        "without the top-level flag, opt-outs add nothing to the allowlist"
    );

    // Under the top-level flag, per-output choices override the blanket
    // conversion: named opt-outs are recorded, explicit opt-ins are redundant.
    let overridden = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [
            {"name": "a"},
            {"name": "b", "parameters": {"binary_data": false}},
            {"name": "c", "parameters": {"binary_data": true}}
        ],
        "parameters": {"binary_data_output": true}
    });
    let request = parse_binary_output_request_value(&overridden, "m", None)
        .unwrap()
        .expect("the top-level flag enables the feature");
    assert!(request.binary_outputs.is_none());
    assert_eq!(request.force_json_outputs, vec!["b".to_string()]);

    // An opt-out without a usable name cannot match an output, so it neither
    // forces JSON nor errors.
    let unnamed_opt_out = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [{"parameters": {"binary_data": false}}],
        "parameters": {"binary_data_output": true}
    });
    let request = parse_binary_output_request_value(&unnamed_opt_out, "m", None)
        .unwrap()
        .expect("the top-level flag alone enables the feature");
    assert!(request.force_json_outputs.is_empty());

    let none = json!({
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [{"name": "a", "parameters": {"binary_data": false}}]
    });
    assert!(parse_binary_output_request_value(&none, "m", None)
        .unwrap()
        .is_none());
}

#[test]
fn top_level_binary_output_honors_a_per_output_json_override() {
    let request = json!({
        "id": "r1",
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [
            {"name": "as_binary"},
            {"name": "keep_json", "parameters": {"binary_data": false}}
        ],
        "parameters": {"binary_data_output": true}
    });
    let req = parse_binary_output_request_value(&request, "m", None)
        .unwrap()
        .expect("top-level flag enables the feature");

    let value = json!({
        "outputs": [
            {"name": "as_binary", "shape": [1], "datatype": "UINT8", "data": [7]},
            {"name": "keep_json", "shape": [1], "datatype": "FP32", "data": [0.5]}
        ]
    });
    let response = encode_binary_output(&value, &req, 200, ProtocolHeaders::default()).unwrap();
    let head_len: usize = response
        .headers
        .get(INFERENCE_HEADER_CONTENT_LENGTH)
        .unwrap()
        .parse()
        .unwrap();
    let ProtocolBody::Bytes { bytes, .. } = response.body else {
        panic!("expected bytes body");
    };
    let head: Value = serde_json::from_slice(&bytes[..head_len]).unwrap();

    assert!(head["outputs"][0].get("data").is_none());
    assert_eq!(
        head["outputs"][0]["parameters"]["binary_data_size"],
        json!(1)
    );
    assert_eq!(head["outputs"][1]["data"], json!([0.5]));
    assert!(head["outputs"][1]
        .get("parameters")
        .and_then(|p| p.get("binary_data_size"))
        .is_none());
    assert_eq!(&bytes[head_len..], &[7]);
}

#[test]
fn binary_output_preserves_worker_top_level_fields() {
    let req = BinaryOutputRequest {
        id: Some("r1".to_string()),
        model_name: "m".to_string(),
        model_version: Some("1".to_string()),
        binary_outputs: None,
        force_json_outputs: Vec::new(),
    };
    let value = json!({
        "model_name": "worker-model",
        "parameters": {"worker": true, "nested": {"k": 1}},
        "custom_top": ["a", 2],
        "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
        "outputs": [
            {"name": "y", "shape": [1], "datatype": "UINT8", "data": [7]}
        ]
    });
    let response = encode_binary_output(&value, &req, 200, ProtocolHeaders::default()).unwrap();
    let head_len: usize = response
        .headers
        .get(INFERENCE_HEADER_CONTENT_LENGTH)
        .unwrap()
        .parse()
        .unwrap();
    let ProtocolBody::Bytes { bytes, .. } = response.body else {
        panic!("expected bytes body");
    };
    let head: Value = serde_json::from_slice(&bytes[..head_len]).unwrap();
    assert_eq!(
        head["parameters"],
        json!({"worker": true, "nested": {"k": 1}})
    );
    assert_eq!(head["custom_top"], json!(["a", 2]));
    assert_eq!(head["model_name"], "worker-model");
    assert_eq!(head["id"], "r1");
    assert_eq!(head["model_version"], "1");
    assert!(head["outputs"][0].get("data").is_none());
    assert_eq!(&bytes[head_len..], &[7]);
}

#[test]
fn all_envelope_probes_reject_null_inputs_and_native_json() {
    for body in [&br#"{"inputs":null}"#[..], &br#"{"inputs":[null]}"#[..]] {
        assert!(!KSERVE_CODEC.detect_body(body), "byte probe: {body:?}");
        let value: Value = serde_json::from_slice(body).unwrap();
        assert!(
            !is_kserve_envelope(&value),
            "value probe must agree on {body:?}"
        );
        assert!(parse_binary_output_request_head(Some(body), "m", None)
            .unwrap()
            .is_none());
    }
    for body in [
        &br#"{"input":21}"#[..],
        &br#"{"prompt":"hi"}"#[..],
        &br#"{"inputs":[{"name":"x","shape":[1]}]}"#[..],
    ] {
        assert!(!KSERVE_CODEC.detect_body(body), "non-envelope: {body:?}");
        let value: Value = serde_json::from_slice(body).unwrap();
        assert!(!is_kserve_envelope(&value));
    }
}
