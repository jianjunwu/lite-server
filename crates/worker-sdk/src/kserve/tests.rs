//! Tests for the KServe tensor helpers.
//!
//! Mirrors `python/tests/test_kserve_helper.py` (parse views, envelope
//! construction, id echo) plus the Rust-specific guarantees: zero-copy raw
//! bytes, alignment-safe little-endian decoding, and error codes.

use std::collections::BTreeMap;

use bytes::Bytes;
use serde_json::{json, Value};

use super::*;
use crate::error::ErrorKind;
use crate::wire::{InboundPayload, RequestMeta};

fn make_head(inputs: Value) -> Value {
    json!({ "inputs": inputs })
}

fn input(name: &str, datatype: &str, shape: Value, size: usize) -> Value {
    json!({
        "name": name,
        "shape": shape,
        "datatype": datatype,
        "parameters": {"binary_data_size": size},
    })
}

fn inputs_of(pairs: Vec<(&str, Bytes)>) -> BTreeMap<String, Bytes> {
    pairs
        .into_iter()
        .map(|(name, bytes)| (name.to_string(), bytes))
        .collect()
}

fn assert_invalid_head(error: &BackendError) {
    assert_eq!(error.kind(), ErrorKind::BadRequest, "{error}");
    assert_eq!(error.status_code(), Some(400), "{error}");
    assert_eq!(error.code(), Some(INVALID_TRITON_BINARY_HEAD), "{error}");
}

// ===== parse_inputs =====

#[test]
fn parse_inputs_returns_zero_copy_views() {
    let arr_a: Vec<f32> = vec![1.0, 2.0, 3.0, 4.0];
    let arr_b: Vec<i64> = vec![1, 2, 3];
    let bytes_a = Bytes::from(
        arr_a
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<u8>>(),
    );
    let bytes_b = Bytes::from(
        arr_b
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<u8>>(),
    );
    let head = make_head(json!([
        input("a", "FP32", json!([2, 2]), 16),
        input("b", "INT64", json!([3]), 24),
    ]));
    let inputs = inputs_of(vec![("a", bytes_a.clone()), ("b", bytes_b.clone())]);

    let views = parse_inputs(&head, &inputs).unwrap();
    assert_eq!(views.len(), 2);

    let a = &views["a"];
    assert_eq!(a.name(), "a");
    assert_eq!(a.datatype(), TensorDatatype::Fp32);
    assert_eq!(a.shape(), Some([2, 2].as_slice()));
    assert_eq!(a.element_count(), 4);
    let values: Vec<f32> = a.elements::<f32>().unwrap().collect();
    assert_eq!(values, arr_a);
    // Zero-copy: the view shares the wire buffer.
    assert_eq!(a.raw().as_ptr(), bytes_a.as_ptr());

    let b = &views["b"];
    assert_eq!(b.datatype(), TensorDatatype::Int64);
    assert_eq!(b.shape(), Some([3].as_slice()));
    let values: Vec<i64> = b.elements::<i64>().unwrap().collect();
    assert_eq!(values, arr_b);
    assert_eq!(b.raw().as_ptr(), bytes_b.as_ptr());
}

#[test]
fn parse_payload_is_empty_for_non_triton_requests() {
    let json_payload = InboundPayload::Json(json!({"inputs": []}));
    assert!(parse_payload(&json_payload).unwrap().is_empty());
    let raw_payload = InboundPayload::Raw {
        bytes: Bytes::from_static(b"raw"),
        content_type: None,
    };
    assert!(parse_payload(&raw_payload).unwrap().is_empty());
}

#[test]
fn parse_payload_parses_triton_binary() {
    let payload = InboundPayload::TritonBinary {
        head: make_head(json!([input("a", "UINT8", json!([2]), 2)])),
        inputs: inputs_of(vec![("a", Bytes::from_static(&[7, 8]))]),
    };
    let views = parse_payload(&payload).unwrap();
    let values: Vec<u8> = views["a"].elements::<u8>().unwrap().collect();
    assert_eq!(values, vec![7, 8]);
}

#[test]
fn missing_datatype_is_invalid_triton_binary_head() {
    let head = make_head(json!([{
        "name": "a",
        "shape": [1],
        "parameters": {"binary_data_size": 4},
    }]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(b"\x00\x00\x80\x3f"))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
    assert!(error.detail().contains("missing datatype"), "{error}");
}

#[test]
fn unknown_datatype_is_invalid_triton_binary_head() {
    let head = make_head(json!([input("a", "FP128", json!([1]), 4)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(b"\x00\x00\x80\x3f"))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
    assert!(error.detail().contains("unsupported datatype"), "{error}");
}

#[test]
fn head_without_inputs_entry_is_missing_datatype() {
    // Binary input with no matching head entry: Python's meta lookup misses
    // and the datatype check fires.
    let head = json!({"inputs": []});
    let inputs = inputs_of(vec![("a", Bytes::from_static(b"\x00"))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);

    // A non-array `inputs` head field degrades the same way (never a panic).
    let head = json!({"inputs": 42});
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
}

#[test]
fn non_integer_shape_dimensions_are_rejected() {
    // String dimension (the Python regression case: a TypeError escaped as a
    // 500 before the helper validated the head).
    let head = make_head(json!([input("a", "FP32", json!(["2"]), 8)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(&[0; 8]))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
    assert!(error.detail().contains("array of integers"), "{error}");

    // JSON bool dimensions: Python excludes `bool` even though it subclasses
    // `int`; serde_json rejects them via `as_u64`.
    let head = make_head(json!([input("a", "FP32", json!([true]), 8)]));
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);

    // Float dimensions are not integers.
    let head = make_head(json!([input("a", "FP32", json!([2.0]), 8)]));
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);

    // A non-array shape is rejected too.
    let head = make_head(json!([input("a", "FP32", json!(2), 8)]));
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
}

#[test]
fn negative_shape_dimensions_are_rejected() {
    // Stricter than numpy's `-1` inference: a request declares concrete
    // dimensions.
    let head = make_head(json!([input("a", "FP32", json!([-1]), 8)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(&[0; 8]))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
}

#[test]
fn shape_product_overflow_is_rejected() {
    let head = make_head(json!([input("a", "UINT8", json!([u64::MAX, u64::MAX]), 1)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(b"\x00"))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
}

#[test]
fn byte_length_not_multiple_of_itemsize_is_rejected() {
    // Trailing data: 6 bytes cannot hold a whole number of FP32 elements.
    let head = make_head(json!([input("a", "FP32", json!([1]), 6)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(&[0; 6]))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
    assert!(
        error
            .detail()
            .contains("does not match declared datatype/shape"),
        "{error}"
    );
}

#[test]
fn shape_product_mismatch_is_rejected() {
    // Shape [1] but 8 bytes of FP32 (2 elements): trailing data.
    let head = make_head(json!([input("a", "FP32", json!([1]), 8)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(&[0; 8]))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);

    // Shape [3] but only 2 elements: truncation.
    let head = make_head(json!([input("a", "FP32", json!([3]), 8)]));
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
}

#[test]
fn absent_shape_yields_none_and_derived_count() {
    let head = make_head(json!([{
        "name": "a",
        "datatype": "INT32",
        "parameters": {"binary_data_size": 8},
    }]));
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&5i32.to_le_bytes());
    bytes.extend_from_slice(&(-6i32).to_le_bytes());
    let inputs = inputs_of(vec![("a", Bytes::from(bytes))]);
    let views = parse_inputs(&head, &inputs).unwrap();
    let a = &views["a"];
    assert_eq!(a.shape(), None);
    assert_eq!(a.element_count(), 2);
    let values: Vec<i32> = a.elements::<i32>().unwrap().collect();
    assert_eq!(values, vec![5, -6]);
}

#[test]
fn empty_shape_requires_exactly_one_element() {
    let head = make_head(json!([input("a", "UINT8", json!([]), 1)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(b"\x2a"))]);
    let views = parse_inputs(&head, &inputs).unwrap();
    assert_eq!(views["a"].shape(), Some([].as_slice()));
    assert_eq!(views["a"].element_count(), 1);

    let head = make_head(json!([input("a", "UINT8", json!([]), 2)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(b"\x2a\x2b"))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
}

#[test]
fn every_fixed_width_datatype_decodes() {
    // (datatype, bytes, expected values via a type-tagged check)
    let cases: Vec<(&str, Vec<u8>, Value)> = vec![
        ("BOOL", vec![1, 0], json!([true, false])),
        ("INT8", vec![0xFF, 0x7F], json!([-1, 127])),
        ("UINT8", vec![0xFF, 0x00], json!([255, 0])),
        (
            "INT16",
            [(-2i16).to_le_bytes(), 300i16.to_le_bytes()].concat(),
            json!([-2, 300]),
        ),
        (
            "UINT16",
            [0x3F00u16.to_le_bytes(), 1u16.to_le_bytes()].concat(),
            json!([0x3F00, 1]),
        ),
        (
            "INT32",
            [(-70000i32).to_le_bytes(), 5i32.to_le_bytes()].concat(),
            json!([-70000, 5]),
        ),
        (
            "UINT32",
            [4_000_000_000u32.to_le_bytes(), 1u32.to_le_bytes()].concat(),
            json!([4_000_000_000u64, 1]),
        ),
        (
            "INT64",
            [(-9_000_000_000i64).to_le_bytes(), 1i64.to_le_bytes()].concat(),
            json!([-9_000_000_000i64, 1]),
        ),
        (
            "UINT64",
            [u64::MAX.to_le_bytes(), 1u64.to_le_bytes()].concat(),
            json!([u64::MAX, 1]),
        ),
        (
            "FP32",
            [1.5f32.to_le_bytes(), (-2.5f32).to_le_bytes()].concat(),
            json!([1.5, -2.5]),
        ),
        (
            "FP64",
            [1.5f64.to_le_bytes(), (-2.5f64).to_le_bytes()].concat(),
            json!([1.5, -2.5]),
        ),
        (
            "BF16",
            [0x3F00u16.to_le_bytes(), 0xBF80u16.to_le_bytes()].concat(),
            json!([0x3F00, 0xBF80]),
        ),
    ];
    for (datatype, bytes, expected) in cases {
        let count = expected.as_array().map_or(0, Vec::len);
        let head = make_head(json!([input("a", datatype, json!([count]), bytes.len())]));
        let inputs = inputs_of(vec![("a", Bytes::from(bytes))]);
        let views = parse_inputs(&head, &inputs).unwrap();
        let view = &views["a"];
        let actual: Value = match datatype {
            "BOOL" => json!(view.elements::<bool>().unwrap().collect::<Vec<_>>()),
            "INT8" => json!(view.elements::<i8>().unwrap().collect::<Vec<_>>()),
            "UINT8" => json!(view.elements::<u8>().unwrap().collect::<Vec<_>>()),
            "INT16" => json!(view.elements::<i16>().unwrap().collect::<Vec<_>>()),
            "UINT16" => json!(view.elements::<u16>().unwrap().collect::<Vec<_>>()),
            "INT32" => json!(view.elements::<i32>().unwrap().collect::<Vec<_>>()),
            "UINT32" => json!(view.elements::<u32>().unwrap().collect::<Vec<_>>()),
            "INT64" => json!(view.elements::<i64>().unwrap().collect::<Vec<_>>()),
            "UINT64" => json!(view.elements::<u64>().unwrap().collect::<Vec<_>>()),
            "FP32" => json!(view.elements::<f32>().unwrap().collect::<Vec<_>>()),
            "FP64" => json!(view.elements::<f64>().unwrap().collect::<Vec<_>>()),
            // BF16 is exposed as u16 bit patterns (Python uint16 view).
            "BF16" => json!(view.elements::<u16>().unwrap().collect::<Vec<_>>()),
            other => panic!("unhandled datatype {other}"),
        };
        assert_eq!(actual, expected, "datatype {datatype}");
    }
}

#[test]
fn fp16_widens_to_f32() {
    // 1.0, -2.0, +inf, and the smallest positive subnormal (2^-24).
    let bits: [u16; 4] = [0x3C00, 0xC000, 0x7C00, 0x0001];
    let bytes: Vec<u8> = bits.iter().flat_map(|bits| bits.to_le_bytes()).collect();
    let head = make_head(json!([input("a", "FP16", json!([4]), bytes.len())]));
    let inputs = inputs_of(vec![("a", Bytes::from(bytes))]);
    let views = parse_inputs(&head, &inputs).unwrap();
    let values: Vec<f32> = views["a"].elements::<f32>().unwrap().collect();
    assert_eq!(values[0], 1.0);
    assert_eq!(values[1], -2.0);
    assert_eq!(values[2], f32::INFINITY);
    assert_eq!(values[3], 2f32.powi(-24));
}

#[test]
fn bf16_exposes_bit_patterns() {
    // Python parity: BF16 views decode as uint16 bit patterns; 0x3F80 is 1.0.
    let head = make_head(json!([input("a", "BF16", json!([1]), 2)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(&[0x80, 0x3F]))]);
    let views = parse_inputs(&head, &inputs).unwrap();
    let view = &views["a"];
    assert_eq!(view.datatype(), TensorDatatype::Bf16);
    let bits: Vec<u16> = view.elements::<u16>().unwrap().collect();
    assert_eq!(bits, vec![0x3F80]);
    // The bit pattern widens to f32 by shifting into the high half.
    assert_eq!(f32::from_bits(u32::from(bits[0]) << 16), 1.0);
}

#[test]
fn typed_access_handles_unaligned_buffers() {
    // Offset the payload by one byte so the i64 elements start at an odd
    // address; by-value little-endian decoding must not depend on alignment.
    let mut storage = vec![0u8];
    storage.extend_from_slice(&42i64.to_le_bytes());
    storage.extend_from_slice(&(-7i64).to_le_bytes());
    let raw = Bytes::from(storage).slice(1..);
    let head = make_head(json!([input("a", "INT64", json!([2]), 16)]));
    let inputs = inputs_of(vec![("a", raw)]);
    let views = parse_inputs(&head, &inputs).unwrap();
    let values: Vec<i64> = views["a"].elements::<i64>().unwrap().collect();
    assert_eq!(values, vec![42, -7]);
}

#[test]
fn element_type_mismatch_is_an_error_not_a_panic() {
    let head = make_head(json!([input("a", "INT32", json!([1]), 4)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(&[0; 4]))]);
    let views = parse_inputs(&head, &inputs).unwrap();
    let view = &views["a"];

    let error = view.elements::<f32>().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Internal, "{error}");
    assert!(view.elements::<i32>().is_ok());

    // Numeric views expose no BYTES elements.
    assert_eq!(view.bytes_elements(), None);
}

#[test]
fn bytes_elements_decode_length_prefixed_strings() {
    // Two elements: "hi" and "" (empty is legal).
    let mut block = Vec::new();
    block.extend_from_slice(&2u32.to_le_bytes());
    block.extend_from_slice(b"hi");
    block.extend_from_slice(&0u32.to_le_bytes());
    let raw = Bytes::from(block);
    let head = make_head(json!([input("a", "BYTES", json!([2]), raw.len())]));
    let inputs = inputs_of(vec![("a", raw.clone())]);
    let views = parse_inputs(&head, &inputs).unwrap();
    let view = &views["a"];
    assert_eq!(view.datatype(), TensorDatatype::Bytes);
    assert_eq!(view.element_count(), 2);

    let elements = view.bytes_elements().expect("BYTES view decodes elements");
    assert_eq!(elements.len(), 2);
    assert_eq!(&elements[0][..], b"hi");
    assert_eq!(&elements[1][..], b"");
    // Zero-copy: elements are slices of the raw block (4-byte prefix first).
    assert_eq!(elements[0].as_ptr(), raw.as_ptr().wrapping_add(4));
    // The raw block stays available.
    assert_eq!(view.raw().as_ptr(), raw.as_ptr());

    // The numeric accessor rejects a BYTES tensor.
    let error = view.elements::<u8>().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Internal, "{error}");
}

#[test]
fn bytes_shape_product_mismatch_is_rejected() {
    // Three length-prefixed elements: "a", "bb", "ccc".
    let mut block = Vec::new();
    for element in [&b"a"[..], &b"bb"[..], &b"ccc"[..]] {
        block.extend_from_slice(&u32::try_from(element.len()).unwrap().to_le_bytes());
        block.extend_from_slice(element);
    }
    let tail = Bytes::from(block);
    let inputs = inputs_of(vec![("a", tail.clone())]);

    // Declared shape [2] implies 2 elements but the tail encodes 3.
    let head = make_head(json!([input("a", "BYTES", json!([2]), tail.len())]));
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
    assert!(
        error
            .detail()
            .contains("shape [2] implies 2 elements, got 3"),
        "{error}"
    );

    // The matching shape [3] passes.
    let head = make_head(json!([input("a", "BYTES", json!([3]), tail.len())]));
    let views = parse_inputs(&head, &inputs).unwrap();
    assert_eq!(views["a"].element_count(), 3);

    // No shape keeps deriving the count from the tail.
    let head = make_head(json!([input("a", "BYTES", Value::Null, tail.len())]));
    let views = parse_inputs(&head, &inputs).unwrap();
    assert_eq!(views["a"].shape(), None);
    assert_eq!(views["a"].element_count(), 3);
}

#[test]
fn bytes_empty_shape_requires_exactly_one_element() {
    // An empty shape has product 1, matching the numeric path.
    let mut block = Vec::new();
    block.extend_from_slice(&1u32.to_le_bytes());
    block.extend_from_slice(b"x");
    let raw = Bytes::from(block);
    let head = make_head(json!([input("a", "BYTES", json!([]), raw.len())]));
    let inputs = inputs_of(vec![("a", raw)]);
    let views = parse_inputs(&head, &inputs).unwrap();
    assert_eq!(views["a"].shape(), Some([].as_slice()));
    assert_eq!(views["a"].element_count(), 1);

    // Zero elements cannot satisfy an empty shape's product of 1.
    let head = make_head(json!([input("a", "BYTES", json!([]), 0)]));
    let inputs = inputs_of(vec![("a", Bytes::new())]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
}

#[test]
fn bytes_truncated_length_prefix_is_rejected() {
    // A 1-3 byte tail cannot hold the 4-byte LE length prefix.
    let head = make_head(json!([input("a", "BYTES", json!([1]), 2)]));
    let inputs = inputs_of(vec![("a", Bytes::from_static(&[1, 0]))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
    assert!(
        error.detail().contains("truncated BYTES length prefix"),
        "{error}"
    );
}

#[test]
fn bytes_element_overrun_is_rejected() {
    // The prefix declares 10 bytes but only 2 remain.
    let mut block = Vec::new();
    block.extend_from_slice(&10u32.to_le_bytes());
    block.extend_from_slice(b"hi");
    let head = make_head(json!([input("a", "BYTES", json!([1]), block.len())]));
    let inputs = inputs_of(vec![("a", Bytes::from(block))]);
    let error = parse_inputs(&head, &inputs).unwrap_err();
    assert_invalid_head(&error);
    assert!(
        error.detail().contains("overruns the binary block"),
        "{error}"
    );
}

// ===== build_response =====

#[test]
fn build_response_envelope_and_id() {
    let output = TensorOutput::typed("o", vec![2], [1.0f32, 2.0]).unwrap();
    let response = build_response(&[output], Some("r1"));
    assert_eq!(
        response,
        json!({
            "id": "r1",
            "outputs": [{
                "name": "o",
                "shape": [2],
                "datatype": "FP32",
                "data": [1.0, 2.0],
            }],
        })
    );
}

#[test]
fn build_response_omits_missing_or_empty_id() {
    let output = TensorOutput::typed("o", vec![1], [1i64]).unwrap();
    let response = build_response(std::slice::from_ref(&output), None);
    assert!(response.get("id").is_none());
    assert_eq!(response["outputs"][0]["datatype"], "INT64");

    // Python `if request_id:` — an empty id is falsy and omitted.
    let response = build_response(&[output], Some(""));
    assert!(response.get("id").is_none());
}

#[test]
fn build_response_multidim_data_is_flat() {
    // KServe spec: JSON data is a row-major 1-D array; `shape` carries the
    // dimensions. Nesting would be rejected by the core's response layer.
    let output = TensorOutput::typed("o", vec![2, 2], [1.0f32, 2.0, 3.0, 4.0]).unwrap();
    let response = build_response(&[output], None);
    assert_eq!(response["outputs"][0]["shape"], json!([2, 2]));
    assert_eq!(response["outputs"][0]["data"], json!([1.0, 2.0, 3.0, 4.0]));
}

#[test]
fn typed_output_helpers_cover_every_fixed_width_datatype() {
    let outputs = vec![
        TensorOutput::typed("b", vec![2], [true, false]).unwrap(),
        TensorOutput::typed("i8", vec![1], [-1i8]).unwrap(),
        TensorOutput::typed("u8", vec![1], [255u8]).unwrap(),
        TensorOutput::typed("i16", vec![1], [-2i16]).unwrap(),
        TensorOutput::typed("u16", vec![1], [0x3F00u16]).unwrap(),
        TensorOutput::typed("i32", vec![1], [-70000i32]).unwrap(),
        TensorOutput::typed("u32", vec![1], [4_000_000_000u32]).unwrap(),
        TensorOutput::typed("i64", vec![1], [-9_000_000_000i64]).unwrap(),
        TensorOutput::typed("u64", vec![1], [u64::MAX]).unwrap(),
        TensorOutput::typed("f32", vec![1], [1.5f32]).unwrap(),
        TensorOutput::typed("f64", vec![1], [-2.5f64]).unwrap(),
    ];
    let response = build_response(&outputs, None);
    let datatypes: Vec<&str> = response["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|output| output["datatype"].as_str().unwrap())
        .collect();
    assert_eq!(
        datatypes,
        vec![
            "BOOL", "INT8", "UINT8", "INT16", "UINT16", "INT32", "UINT32", "INT64", "UINT64",
            "FP32", "FP64",
        ]
    );
    assert_eq!(response["outputs"][0]["data"], json!([true, false]));
    assert_eq!(response["outputs"][8]["data"], json!([u64::MAX]));
}

#[test]
fn fp16_and_bf16_output_helpers_narrow_on_the_core_side() {
    // The helpers emit JSON numbers under the FP16/BF16 datatype; the core's
    // response encoder narrows them to half precision.
    let outputs = vec![
        TensorOutput::fp16("h", vec![2], [1.0f32, -2.0]).unwrap(),
        TensorOutput::bf16("b", vec![1], [0.5f32]).unwrap(),
    ];
    let response = build_response(&outputs, None);
    assert_eq!(response["outputs"][0]["datatype"], "FP16");
    assert_eq!(response["outputs"][0]["data"], json!([1.0, -2.0]));
    assert_eq!(response["outputs"][1]["datatype"], "BF16");
    assert_eq!(response["outputs"][1]["data"], json!([0.5]));
}

#[test]
fn bytes_output_helper_emits_strings() {
    let output = TensorOutput::bytes("s", vec![2], ["hello", ""]).unwrap();
    let response = build_response(&[output], None);
    assert_eq!(response["outputs"][0]["datatype"], "BYTES");
    assert_eq!(response["outputs"][0]["data"], json!(["hello", ""]));
}

#[test]
fn output_shape_must_match_flat_data_length() {
    let error = TensorOutput::typed("o", vec![3], [1.0f32, 2.0]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::BadRequest, "{error}");
    assert_eq!(error.code(), Some(INVALID_ENVELOPE), "{error}");

    let error = TensorOutput::new(
        "o",
        TensorDatatype::Fp32,
        vec![usize::MAX, usize::MAX],
        vec![json!(1.0)],
    )
    .unwrap_err();
    assert_eq!(error.code(), Some(INVALID_ENVELOPE), "{error}");
}

#[test]
fn bytes_output_elements_must_be_strings() {
    let error =
        TensorOutput::new("o", TensorDatatype::Bytes, vec![1], vec![json!(42)]).unwrap_err();
    assert_eq!(error.code(), Some(INVALID_ENVELOPE), "{error}");
    assert!(error.detail().contains("JSON strings"), "{error}");
}

#[test]
fn non_finite_floats_serialize_as_null() {
    // JSON has no NaN/inf representation; the helper maps them to null
    // instead of panicking (serde_json's own convention).
    let output = TensorOutput::typed("o", vec![2], [f32::NAN, f32::INFINITY]).unwrap();
    let response = build_response(&[output], None);
    assert_eq!(response["outputs"][0]["data"], json!([null, null]));
}

#[test]
fn build_response_roundtrips_through_parse() {
    // Python parity (analyzer LS401 codec symmetry): a built envelope's data
    // re-encoded little-endian parses back to the same values.
    let values = [1.5f32, -2.5];
    let output = TensorOutput::typed("a", vec![1, 2], values).unwrap();
    let response = build_response(&[output], None);
    let data = response["outputs"][0]["data"].as_array().unwrap();
    // Re-encode little-endian as f32 (the JSON numbers were f64; narrow like
    // the core's response conversion layer does).
    let block: Vec<u8> = data
        .iter()
        .flat_map(|element| (element.as_f64().unwrap_or_default() as f32).to_le_bytes())
        .collect();
    let head = make_head(json!([input("a", "FP32", json!([1, 2]), 8)]));
    let inputs = inputs_of(vec![("a", Bytes::from(block))]);
    let views = parse_inputs(&head, &inputs).unwrap();
    let parsed: Vec<f32> = views["a"].elements::<f32>().unwrap().collect();
    assert_eq!(parsed, values);
}

#[test]
fn datatype_parse_and_as_str_roundtrip() {
    for datatype in [
        TensorDatatype::Bool,
        TensorDatatype::Int8,
        TensorDatatype::UInt8,
        TensorDatatype::Int16,
        TensorDatatype::UInt16,
        TensorDatatype::Int32,
        TensorDatatype::UInt32,
        TensorDatatype::Int64,
        TensorDatatype::UInt64,
        TensorDatatype::Fp16,
        TensorDatatype::Fp32,
        TensorDatatype::Fp64,
        TensorDatatype::Bf16,
        TensorDatatype::Bytes,
    ] {
        assert_eq!(TensorDatatype::parse(datatype.as_str()), Some(datatype));
    }
    assert_eq!(TensorDatatype::parse("FLOAT32"), None);
    assert_eq!(TensorDatatype::Bool.itemsize(), Some(1));
    assert_eq!(TensorDatatype::Fp64.itemsize(), Some(8));
    assert_eq!(TensorDatatype::Bytes.itemsize(), None);
}

#[test]
fn request_context_helper_compiles_for_triton_payloads() {
    // Smoke: the helpers compose with the SDK request types a backend sees.
    let request = crate::wire::InboundRequest {
        payload: InboundPayload::TritonBinary {
            head: make_head(json!([input("a", "UINT8", json!([1]), 1)])),
            inputs: inputs_of(vec![("a", Bytes::from_static(b"\x01"))]),
        },
        meta: RequestMeta::default(),
    };
    let views = parse_payload(&request.payload).unwrap();
    assert_eq!(views["a"].element_count(), 1);
}
