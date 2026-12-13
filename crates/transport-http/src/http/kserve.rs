//! KServe V2 response adapter.
//!
//! The pure codec (detection, Triton-binary de-framing, binary-tensor
//! encoding) lives in `protocol::kserve_codec`; this module keeps the HTTP
//! side: it extracts the JSON head from `RequestBody`, reads the worker
//! response, and renders the codec's neutral response through the HTTP
//! adapter.

use crate::error::AppError;
use crate::http::api_error::ProtocolError;
use crate::http::handlers::RequestBody;
use crate::http::protocol_adapter::render_protocol_response;
use crate::protocol::kserve_codec::{
    encode_binary_output,
    error::CodecError,
    is_kserve_envelope,
    parameters::{scheduling_parameters, SchedulingParameters},
    parse_binary_output_request_head, parse_binary_output_request_value, BinaryOutputRequest,
};
use axum::http::{HeaderMap, HeaderValue};
use axum::response::Response;
use serde_json::Value;

/// Response conversion body read cap (worker output is already bounded by the
/// proto layer; this is a guardrail only).
const CONVERT_BODY_LIMIT: usize = 512 * 1024 * 1024;

/// Typed result of the KServe unary ingress preparation: everything
/// [`prepare_unary_request`] learned from the single decoded JSON head.
/// `binary_output` arms the response conversion; the sequence flags are the
/// Triton lifecycle markers carried to the worker wire meta (envelope meta),
/// never injected as headers.
#[derive(Debug, Default)]
pub(crate) struct UnaryPreparation {
    pub binary_output: Option<BinaryOutputRequest>,
    pub sequence_start: Option<bool>,
    pub sequence_end: Option<bool>,
}

/// KServe unary ingress preparation, run once per unary request before the
/// deadline / hint / wire-meta readers see the headers: scheduling
/// parameters from the request head are injected into the owned header map
/// (an existing header always wins), the `binary_data_output` response
/// feature is parsed, and the sequence-lifecycle markers are returned for
/// the envelope meta. The JSON head is decoded once and its
/// `parameters` object is parsed once, shared by all readers, so adding
/// scheduling aliases does not double unary codec work. A non-KServe
/// protocol is a no-op (zero cost off the KServe path).
pub(crate) fn prepare_unary_request(
    protocol: crate::protocol::ApiProtocol,
    body: &RequestBody,
    headers: &mut HeaderMap,
    model_name: &str,
    model_version: Option<String>,
) -> Result<Option<UnaryPreparation>, CodecError> {
    if protocol != crate::protocol::ApiProtocol::Kserve {
        return Ok(None);
    }
    let Some(head) = request_json_head(body) else {
        return Ok(None);
    };
    let Ok(value) = serde_json::from_slice::<Value>(head) else {
        return Ok(None);
    };
    if !is_kserve_envelope(&value) {
        return Ok(None);
    }
    let params = scheduling_parameters(&value);
    inject_scheduling_headers(&params, headers);
    Ok(Some(UnaryPreparation {
        binary_output: parse_binary_output_request_value(&value, model_name, model_version)?,
        sequence_start: params.sequence_start,
        sequence_end: params.sequence_end,
    }))
}

/// Unary egress counterpart of [`prepare_unary_request`]: run the
/// `binary_data_output` response conversion when the request asked for it.
pub(crate) async fn finalize_unary_response(
    resp: Response,
    binary_output: Option<BinaryOutputRequest>,
    protocol: crate::protocol::ApiProtocol,
) -> Result<Response, ProtocolError> {
    match binary_output {
        Some(req) => convert_response(resp, &req)
            .await
            .map_err(|error| ProtocolError { error, protocol }),
        None => Ok(resp),
    }
}

/// Map KServe `parameters` onto the scheduling headers the deadline,
/// request-hint, and wire-meta readers already consume. Injection never
/// overwrites: an explicit header is the operator-controlled, proxy-visible
/// channel and stays authoritative over the request body. Malformed values
/// were already dropped by the parser; a value that cannot become a legal
/// header value is dropped here. The body is never rewritten. The sequence
/// markers deliberately have no header form — they travel through the
/// envelope meta to the worker.
fn inject_scheduling_headers(params: &SchedulingParameters, headers: &mut HeaderMap) {
    if params.is_empty() {
        return;
    }
    if let Some(micros) = params.timeout_micros {
        if let Some(value) = timeout_header_value(micros) {
            insert_absent(headers, crate::deadline::HTTP_TIMEOUT_HEADER, value);
        }
    }
    if let Some(priority) = params.priority {
        if let Some(value) = triton_priority_header_value(priority) {
            insert_absent(headers, "x-lite-priority", value);
        }
    }
    if let Some(sequence_id) = params.sequence_id.as_deref() {
        // A string that cannot legally appear in a header value is ignored.
        if let Ok(value) = HeaderValue::from_str(sequence_id) {
            insert_absent(headers, "x-sequence-id", value);
        }
    }
}

fn insert_absent(headers: &mut HeaderMap, name: &'static str, value: HeaderValue) {
    if !headers.contains_key(name) {
        headers.insert(name, value);
    }
}

/// Triton timeout microseconds → the relative-seconds float
/// `x-lite-timeout` carries. Integer arithmetic keeps the conversion exact
/// (1µs = "0.000001") and safe across the whole positive int64 range.
fn timeout_header_value(micros: i64) -> Option<HeaderValue> {
    let secs = micros / 1_000_000;
    let frac = micros % 1_000_000;
    HeaderValue::from_str(&format!("{secs}.{frac:06}")).ok()
}

/// Triton priority (non-negative, smaller = more urgent) → the internal
/// queue priority (higher dispatches first, client values clamped ≤ 0).
/// Triton 0 and 1 collapse onto the internal default 0 — nothing to inject.
/// 2 and above map to `-(priority - 1)`, saturating at `i32::MIN`, so larger
/// Triton values queue strictly behind smaller ones while an unauthenticated
/// client can still only deprioritize itself, never preempt default traffic.
fn triton_priority_header_value(priority: i64) -> Option<HeaderValue> {
    if priority < 2 {
        return None;
    }
    // 1 - priority cannot overflow: priority >= 2 keeps it in [i32::MIN, -1]
    // after the clamp, and even i64::MAX stays above i64::MIN.
    let internal = (1 - priority).max(i64::from(i32::MIN));
    HeaderValue::from_str(&internal.to_string()).ok()
}

fn request_json_head(body: &RequestBody) -> Option<&[u8]> {
    match body {
        RequestBody::Json(bytes) => Some(bytes.as_ref()),
        RequestBody::TritonBinary {
            body,
            json_head_len,
        } => Some(&body[..*json_head_len]),
        RequestBody::Raw(..) => None,
    }
}

/// Parse the `binary_data_output` feature out of a request body.
///
/// # Errors
///
/// Returns [`CodecError::Invalid`] when a per-output `binary_data` selection
/// is malformed (non-boolean flag or missing name).
pub(crate) fn parse_binary_output_request(
    body: &RequestBody,
    model_name: &str,
    model_version: Option<String>,
) -> Result<Option<BinaryOutputRequest>, CodecError> {
    parse_binary_output_request_head(request_json_head(body), model_name, model_version)
}

/// Whether the request carries a binary-output flag (SSE rejects the combo).
///
/// # Errors
///
/// Propagates a malformed per-output `binary_data` selection instead of
/// silently dropping it.
pub(crate) fn request_binary_output_flag(body: &RequestBody) -> Result<bool, CodecError> {
    Ok(parse_binary_output_request(body, "", None)?.is_some())
}

/// Convert a worker response into the binary-tensor response shape.
///
/// Non-JSON worker media types and non-2xx responses pass through untouched:
/// the worker's explicit media type wins.
pub(crate) async fn convert_response(
    resp: Response,
    req: &BinaryOutputRequest,
) -> Result<Response, AppError> {
    let saved_headers = resp.headers().clone();
    let status = resp.status();
    let content_type = saved_headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !content_type.starts_with("application/json") || !status.is_success() {
        return Ok(resp);
    }
    let body = axum::body::to_bytes(resp.into_body(), CONVERT_BODY_LIMIT)
        .await
        .map_err(|e| AppError::Internal(format!("read worker response: {e}")))?;
    // These failures originate in the worker's response, so they are server
    // faults (500), not client errors. The serde/codec detail is logged but
    // never echoed to the client.
    let value: Value = serde_json::from_slice(&body).map_err(|error| {
        tracing::warn!(
            %error,
            "worker binary_data_output response is not a KServe envelope"
        );
        AppError::Internal("worker response is not a KServe envelope".to_string())
    })?;

    let headers =
        crate::application::ir::ProtocolHeaders::new(saved_headers.iter().map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().unwrap_or("").to_string(),
            )
        }));
    let neutral = encode_binary_output(&value, req, status.as_u16(), headers).map_err(|error| {
        tracing::warn!(%error, "worker binary_data_output response conversion failed");
        AppError::Internal(
            "worker response could not be converted to binary tensor output".to_string(),
        )
    })?;
    Ok(render_protocol_response(neutral))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::handlers::INFERENCE_HEADER_CONTENT_LENGTH;
    use crate::protocol::kserve_codec::{encode_value, f64_to_bf16_bits, f64_to_f16_bits};
    use axum::body::Body;
    use bytes::Bytes;
    use serde_json::json;

    fn envelope_response(body_json: &str, ct: &str) -> Response {
        Response::builder()
            .status(200)
            .header("content-type", ct)
            .body(Body::from(body_json.to_string()))
            .unwrap()
    }

    fn req(head: &str) -> BinaryOutputRequest {
        parse_binary_output_request(
            &RequestBody::Json(Bytes::from(head.to_string())),
            "m1",
            Some("1".to_string()),
        )
        .expect("envelope request must be valid")
        .expect("envelope request must parse")
    }

    // ===== Request features (dual condition) =====

    #[test]
    fn test_parse_top_level_flag() {
        let r = req(
            r#"{"id":"r1","inputs":[{"name":"a","shape":[2],"datatype":"FP32","data":[1,2]}],"parameters":{"binary_data_output":true}}"#,
        );
        assert_eq!(r.id.as_deref(), Some("r1"));
        assert_eq!(r.model_name, "m1");
        assert_eq!(r.model_version.as_deref(), Some("1"));
        assert!(r.binary_outputs.is_none(), "顶层 flag → 全部输出");
    }

    #[test]
    fn test_parse_per_output_flag() {
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"outputs":[{"name":"o1","parameters":{"binary_data":true}}]}"#,
        );
        assert_eq!(r.binary_outputs.as_deref(), Some(&["o1".to_string()][..]));
    }

    #[test]
    fn test_parse_flag_without_envelope_shape_none() {
        // Native-schema name collision: a same-named flag but not envelope-shaped
        // → not enabled (dual-condition defense)
        let body = RequestBody::Json(Bytes::from(
            r#"{"outputs":[{"binary_data":true}]}"#.to_string(),
        ));
        assert!(parse_binary_output_request(&body, "m", None)
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_parse_rejects_malformed_per_output_selection() {
        for head in [
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32"}],"outputs":[{"name":"o","parameters":{"binary_data":"yes"}}]}"#,
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32"}],"outputs":[{"parameters":{"binary_data":true}}]}"#,
        ] {
            let body = RequestBody::Json(Bytes::from(head.to_string()));
            assert!(
                parse_binary_output_request(&body, "m", None).is_err(),
                "malformed selection must be rejected: {head}"
            );
        }
    }

    #[test]
    fn prepare_unary_request_propagates_a_malformed_selection() {
        let body = RequestBody::Json(Bytes::from_static(
            br#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32"}],"outputs":[{"name":"o","parameters":{"binary_data":1}}]}"#,
        ));
        let error = prepare_unary_request(
            crate::protocol::ApiProtocol::Kserve,
            &body,
            &mut HeaderMap::new(),
            "m",
            None,
        )
        .expect_err("the malformed selection must surface");
        assert!(error.to_string().contains("boolean"));
    }

    #[test]
    fn test_parse_no_flag_none() {
        let body = RequestBody::Json(Bytes::from(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}]}"#.to_string(),
        ));
        assert!(parse_binary_output_request(&body, "m", None)
            .unwrap()
            .is_none());
        // Raw (bare binary without a header) → None
        let raw = RequestBody::Raw(Bytes::from(vec![1u8]), "application/octet-stream".into());
        assert!(parse_binary_output_request(&raw, "m", None)
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_parse_triton_binary_head_flag() {
        // The Triton client flag lives inside the JSON head
        let head = r#"{"id":"r1","inputs":[{"name":"a","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":8}}],"outputs":[{"name":"o1","parameters":{"binary_data":true}}]}"#;
        let mut body_bytes = head.as_bytes().to_vec();
        body_bytes.extend_from_slice(&[0u8; 8]);
        let tb = RequestBody::TritonBinary {
            body: Bytes::from(body_bytes),
            json_head_len: head.len(),
        };
        let r = parse_binary_output_request(&tb, "m1", None)
            .expect("head flag must be valid")
            .expect("head flag must parse");
        assert_eq!(r.binary_outputs.as_deref(), Some(&["o1".to_string()][..]));
    }

    // ===== Scheduling parameter injection =====

    fn injected(head: &str, headers: &mut HeaderMap) {
        let value = serde_json::from_str(head).unwrap();
        let params = scheduling_parameters(&value);
        inject_scheduling_headers(&params, headers);
    }

    fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
        headers.get(name).and_then(|v| v.to_str().ok())
    }

    #[test]
    fn timeout_micros_render_as_exact_decimal_seconds() {
        let mut headers = HeaderMap::new();
        injected(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"timeout":1}}"#,
            &mut headers,
        );
        assert_eq!(
            header(&headers, "x-lite-timeout"),
            Some("0.000001"),
            "1us must convert exactly"
        );

        let mut headers = HeaderMap::new();
        injected(r#"{"parameters":{"timeout":2500000}}"#, &mut headers);
        assert_eq!(header(&headers, "x-lite-timeout"), Some("2.500000"));

        let mut headers = HeaderMap::new();
        injected(
            &format!(r#"{{"parameters":{{"timeout":{}}}}}"#, i64::MAX),
            &mut headers,
        );
        let rendered = header(&headers, "x-lite-timeout").expect("large timeout injected");
        assert_eq!(rendered, "9223372036854.775807");
        let secs: f64 = rendered.parse().expect("header parses as seconds");
        assert!(secs.is_finite() && secs > 0.0);
        // The engine deadline reader accepts it as a client-specified budget.
        let deadline = crate::deadline::resolve_from_http(&headers, 0.0);
        assert!(deadline.client_specified);
        assert!(deadline.unix_ns.is_some());
    }

    #[test]
    fn priority_maps_onto_the_lower_only_internal_range() {
        let cases: [(i64, Option<&str>); 5] = [
            (0, None),
            (1, None),
            (2, Some("-1")),
            (3, Some("-2")),
            (i64::MAX, Some("-2147483648")),
        ];
        for (priority, expected) in cases {
            let mut headers = HeaderMap::new();
            injected(
                &format!(r#"{{"parameters":{{"priority":{priority}}}}}"#),
                &mut headers,
            );
            assert_eq!(
                header(&headers, "x-lite-priority"),
                expected,
                "triton priority {priority}"
            );
            if let Some(value) = expected {
                let internal: i32 = value.parse().unwrap();
                assert!(
                    internal <= 0,
                    "a body parameter must never preempt default traffic"
                );
                // The hint reader and the queue's clamp both accept the value.
                let hints = crate::request_context::RequestHints::from_http(&headers);
                assert_eq!(hints.priority, Some(internal));
            }
        }
    }

    #[test]
    fn sequence_id_string_and_number_become_the_affinity_header() {
        let mut headers = HeaderMap::new();
        injected(r#"{"parameters":{"sequence_id":"seq-a"}}"#, &mut headers);
        assert_eq!(header(&headers, "x-sequence-id"), Some("seq-a"));

        let mut headers = HeaderMap::new();
        injected(r#"{"parameters":{"sequence_id":42}}"#, &mut headers);
        assert_eq!(header(&headers, "x-sequence-id"), Some("42"));

        // Header-illegal strings and absent-equivalents inject nothing.
        for head in [
            r#"{"parameters":{"sequence_id":"bad\nvalue"}}"#,
            r#"{"parameters":{"sequence_id":""}}"#,
            r#"{"parameters":{"sequence_id":0}}"#,
        ] {
            let mut headers = HeaderMap::new();
            injected(head, &mut headers);
            assert_eq!(header(&headers, "x-sequence-id"), None, "head {head}");
        }
    }

    #[test]
    fn an_existing_header_always_wins_over_the_body() {
        let mut headers = HeaderMap::new();
        headers.insert("x-lite-timeout", HeaderValue::from_static("30"));
        headers.insert("x-lite-priority", HeaderValue::from_static("-7"));
        headers.insert("x-sequence-id", HeaderValue::from_static("hdr"));
        injected(
            r#"{"parameters":{"timeout":1,"priority":3,"sequence_id":"body"}}"#,
            &mut headers,
        );
        assert_eq!(header(&headers, "x-lite-timeout"), Some("30"));
        assert_eq!(header(&headers, "x-lite-priority"), Some("-7"));
        assert_eq!(header(&headers, "x-sequence-id"), Some("hdr"));
    }

    #[test]
    fn injection_reads_the_triton_binary_head_and_leaves_the_body_untouched() {
        let head = r#"{"inputs":[{"name":"a","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":8}}],"parameters":{"timeout":1000000,"sequence_id":"bin"}}"#;
        let mut body_bytes = head.as_bytes().to_vec();
        body_bytes.extend_from_slice(&[7u8; 8]);
        let body = RequestBody::TritonBinary {
            body: Bytes::from(body_bytes.clone()),
            json_head_len: head.len(),
        };
        let mut headers = HeaderMap::new();
        let _ = prepare_unary_request(
            crate::protocol::ApiProtocol::Kserve,
            &body,
            &mut headers,
            "m1",
            None,
        );
        assert_eq!(header(&headers, "x-lite-timeout"), Some("1.000000"));
        assert_eq!(header(&headers, "x-sequence-id"), Some("bin"));
        assert_eq!(
            body.bytes().as_ref(),
            body_bytes.as_slice(),
            "the request body must never be rewritten"
        );
    }

    #[test]
    fn raw_bodies_and_parameter_free_heads_inject_nothing() {
        let mut headers = HeaderMap::new();
        let raw = RequestBody::Raw(
            Bytes::from_static(b"\x01\x02"),
            "application/octet-stream".into(),
        );
        let plain = RequestBody::Json(Bytes::from_static(
            br#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}]}"#,
        ));
        for body in [&raw, &plain] {
            let _ = prepare_unary_request(
                crate::protocol::ApiProtocol::Kserve,
                body,
                &mut headers,
                "m1",
                None,
            );
        }
        assert!(headers.is_empty());
    }

    #[test]
    fn prepare_unary_request_combines_injection_and_binary_output_parsing() {
        let body = RequestBody::Json(Bytes::from_static(
            br#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true,"sequence_id":"combo"}}"#,
        ));
        let mut headers = HeaderMap::new();
        let prep = prepare_unary_request(
            crate::protocol::ApiProtocol::Kserve,
            &body,
            &mut headers,
            "m1",
            None,
        )
        .expect("preparation must succeed")
        .expect("KServe envelope prepares");
        assert!(prep
            .binary_output
            .as_ref()
            .is_some_and(|binary| binary.binary_outputs.is_none()));
        assert_eq!(prep.sequence_start, None);
        assert_eq!(prep.sequence_end, None);
        assert_eq!(header(&headers, "x-sequence-id"), Some("combo"));
    }

    #[test]
    fn prepare_unary_request_carries_strict_sequence_markers() {
        // Both flags, explicit false preserved; no headers are invented for
        // them — they travel through the envelope meta instead.
        let body = RequestBody::Json(Bytes::from_static(
            br#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"sequence_start":true,"sequence_end":false}}"#,
        ));
        let mut headers = HeaderMap::new();
        let prep = prepare_unary_request(
            crate::protocol::ApiProtocol::Kserve,
            &body,
            &mut headers,
            "m1",
            None,
        )
        .expect("preparation must succeed")
        .expect("KServe envelope prepares");
        assert_eq!(prep.sequence_start, Some(true));
        assert_eq!(prep.sequence_end, Some(false));
        assert!(!headers.contains_key("x-lite-sequence-start"));
        assert!(!headers.contains_key("x-lite-sequence-end"));

        // Wrong types degrade per-field, independently.
        let body = RequestBody::Json(Bytes::from_static(
            br#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"sequence_start":"yes","sequence_end":true}}"#,
        ));
        let prep = prepare_unary_request(
            crate::protocol::ApiProtocol::Kserve,
            &body,
            &mut HeaderMap::new(),
            "m1",
            None,
        )
        .expect("preparation must succeed")
        .expect("KServe envelope prepares");
        assert_eq!(prep.sequence_start, None);
        assert_eq!(prep.sequence_end, Some(true));
    }

    #[test]
    fn prepare_unary_request_is_a_no_op_off_the_kserve_path() {
        let body = RequestBody::Json(Bytes::from_static(
            br#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true,"sequence_id":"combo"}}"#,
        ));
        let mut headers = HeaderMap::new();
        let prep = prepare_unary_request(
            crate::protocol::ApiProtocol::Legacy,
            &body,
            &mut headers,
            "m1",
            None,
        );
        assert!(
            prep.unwrap().is_none(),
            "non-KServe requests arm no preparation"
        );
        assert!(headers.is_empty(), "non-KServe requests inject nothing");
    }

    // ===== Encoding =====

    #[tokio::test]
    async fn test_encode_fp32_le() {
        let resp = convert_response(
            envelope_response(
                r#"{"outputs":[{"name":"o","shape":[2],"datatype":"FP32","data":[1.0,2.0]}]}"#,
                "application/json",
            ),
            &req(r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#),
        )
        .await
        .unwrap();
        let head_len: usize = resp
            .headers()
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(
            &body[head_len..head_len + 4],
            &1.0f32.to_le_bytes(),
            "FP32 小端编码"
        );
        assert_eq!(&body[head_len + 4..], &2.0f32.to_le_bytes());
    }

    #[tokio::test]
    async fn test_encode_bytes_prefix() {
        let resp = convert_response(
            envelope_response(
                r#"{"outputs":[{"name":"o","shape":[1],"datatype":"BYTES","data":["test"]}]}"#,
                "application/json",
            ),
            &req(r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#),
        )
        .await
        .unwrap();
        let head_len: usize = resp
            .headers()
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(
            &body[body.len() - 8..],
            b"\x04\x00\x00\x00test",
            "BYTES = 4B 长度前缀 + 内容"
        );
        let _ = head_len;
    }

    #[test]
    fn test_encode_fp16() {
        // 1.0 → 0x3C00; 0.5 → 0x3800; -2.0 → 0xC000 (exact half precision)
        assert_eq!(f64_to_f16_bits(1.0), 0x3C00);
        assert_eq!(f64_to_f16_bits(0.5), 0x3800);
        assert_eq!(f64_to_f16_bits(-2.0), 0xC000);
        assert_eq!(f64_to_f16_bits(f64::INFINITY), 0x7C00);
        assert_eq!(f64_to_f16_bits(f64::NAN) & 0x7C00, 0x7C00);
        assert_eq!(f64_to_f16_bits(65504.0), 0x7BFF); // max half
        assert_eq!(f64_to_f16_bits(65520.0), 0x7C00); // → inf
        assert_eq!(f64_to_f16_bits(2f64.powi(-14)), 0x0400); // min normal
        assert_eq!(f64_to_f16_bits(2f64.powi(-15)), 0x0200); // denormal
    }

    #[test]
    fn test_encode_bf16() {
        assert_eq!(f64_to_bf16_bits(1.0), 0x3F80);
        assert_eq!(f64_to_bf16_bits(-2.0), 0xC000);
    }

    // ===== Response conversion =====

    #[tokio::test]
    async fn test_binary_output_fp32_full() {
        let r = req(
            r#"{"id":"r1","inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let resp = convert_response(
            envelope_response(
                r#"{"outputs":[{"name":"o","shape":[2],"datatype":"FP32","data":[1.0,2.0]}]}"#,
                "application/json",
            ),
            &r,
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get("content-type").unwrap(),
            "application/octet-stream"
        );
        let head_len: usize = resp
            .headers()
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(body.len() - head_len, 8, "二进制尾 = 2 × FP32");
        assert_eq!(&body[head_len..head_len + 4], &1.0f32.to_le_bytes());
        assert_eq!(&body[head_len + 4..], &2.0f32.to_le_bytes());
        // JSON head: id echoed back + model_name/version + binary_data_size
        let head: Value = serde_json::from_slice(&body[..head_len]).unwrap();
        assert_eq!(head["id"], "r1");
        assert_eq!(head["model_name"], "m1");
        assert_eq!(head["model_version"], "1");
        assert_eq!(head["outputs"][0]["parameters"]["binary_data_size"], 8);
        assert!(
            head["outputs"][0].get("data").is_none(),
            "data 必须从 JSON 头删除"
        );
    }

    #[tokio::test]
    async fn test_binary_output_per_output_flag_mixed() {
        // Mixed outputs: only matching outputs go into the binary tail; the rest
        // keep their JSON data
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"outputs":[{"name":"bin_out","parameters":{"binary_data":true}}]}"#,
        );
        let resp = convert_response(
            envelope_response(
                r#"{"outputs":[{"name":"json_out","shape":[1],"datatype":"FP32","data":[9.0]},{"name":"bin_out","shape":[1],"datatype":"FP32","data":[1.5]}]}"#,
                "application/json",
            ),
            &r,
        )
        .await
        .unwrap();
        let head_len: usize = resp
            .headers()
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(body.len() - head_len, 4, "仅命中者进二进制尾");
        assert_eq!(&body[head_len..], &1.5f32.to_le_bytes());
        let head: Value = serde_json::from_slice(&body[..head_len]).unwrap();
        assert_eq!(
            head["outputs"][0]["data"],
            json!([9.0]),
            "未命中保留 JSON data"
        );
        assert_eq!(head["outputs"][1]["parameters"]["binary_data_size"], 4);
    }

    /// Assert a worker-response conversion failure is a server-side 500 whose
    /// client message does not echo the serde/codec detail.
    fn assert_internal_500(result: Result<Response, AppError>, detail: &str) {
        let Err(error) = result else {
            panic!("worker response conversion failure must be a 500");
        };
        let canonical = error.into_canonical();
        assert_eq!(canonical.status().as_u16(), 500);
        assert!(
            !canonical.message().contains(detail),
            "client message leaked detail {detail:?}: {}",
            canonical.message()
        );
    }

    #[tokio::test]
    async fn test_binary_output_non_envelope_500() {
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let resp = convert_response(
            envelope_response(r#"{"result": 42}"#, "application/json"),
            &r,
        )
        .await;
        // A worker that ignores the requested shape is a server-side fault,
        // not a malformed client request.
        assert_internal_500(resp, "expected");
    }

    #[tokio::test]
    async fn test_binary_output_missing_datatype_500() {
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let resp = convert_response(
            envelope_response(
                r#"{"outputs":[{"name":"o","shape":[1],"data":[1]}]}"#,
                "application/json",
            ),
            &r,
        )
        .await;
        assert_internal_500(resp, "missing datatype");
    }

    #[tokio::test]
    async fn test_binary_output_worker_media_type_wins() {
        // Worker non-JSON media_type + flag → return as-is (no conversion)
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let resp = convert_response(
            envelope_response("not-json-bytes", "application/octet-stream"),
            &r,
        )
        .await
        .unwrap();
        assert_eq!(
            resp.headers().get("content-type").unwrap(),
            "application/octet-stream"
        );
        let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        assert_eq!(body, "not-json-bytes");
    }

    #[tokio::test]
    async fn test_binary_output_worker_error_untouched() {
        // Non-2xx (worker error response) → as-is
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let err_resp = Response::builder()
            .status(400)
            .header("content-type", "application/json")
            .body(Body::from(r#"{"error":{"message":"bad"}}"#))
            .unwrap();
        let resp = convert_response(err_resp, &r).await.unwrap();
        assert_eq!(resp.status(), 400);
    }

    #[tokio::test]
    async fn test_binary_output_id_omitted_when_absent() {
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let resp = convert_response(
            envelope_response(
                r#"{"outputs":[{"name":"o","shape":[1],"datatype":"FP32","data":[1.0]}]}"#,
                "application/json",
            ),
            &r,
        )
        .await
        .unwrap();
        let head_len: usize = resp
            .headers()
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let head: Value = serde_json::from_slice(&body[..head_len]).unwrap();
        assert!(head.get("id").is_none(), "无请求 id 则省略");
    }

    // ===== Protocol-compatibility evidence =====

    /// Data assumption: the FP16 denormal branch overflows on shift. For |v| <
    /// ~2^-100 (e.g. 1e-31, representable in f32), new_exp ≤ -85 → shift =
    /// 43 - new_exp > 128 → u128 shift overflow (debug panic / release
    /// bit-mask garbage). The correct RNE result is +0.
    #[test]
    fn test_audit_fp16_tiny_magnitude_shift_overflow() {
        let enc = encode_value("FP16", &json!(1e-31_f64))
            .expect("tiny FP16 input must encode, not panic");
        assert_eq!(enc, vec![0u8, 0u8], "1e-31 must round to +0 in FP16 (RNE)");
    }

    /// Data assumption: out-of-range INT/UINT values are silently truncated to
    /// the low N bytes (INT8 300 → 44), corrupting the wire data. KServe/numpy
    /// cross-check: numpy 2.5.1 `np.array(300, dtype=np.int8)` raises
    /// OverflowError; the "don't guess" principle (missing datatype/shape → 400)
    /// applies equally to out-of-range values → must be 400.
    #[test]
    fn test_audit_int_out_of_range_silent_truncation() {
        assert!(
            encode_value("INT8", &json!(300)).is_err(),
            "INT8 value 300 must be rejected, not truncated to 44"
        );
        assert!(
            encode_value("UINT8", &json!(256)).is_err(),
            "UINT8 value 256 must be rejected, not truncated to 0"
        );
        assert!(encode_value("INT16", &json!(70_000)).is_err());
        assert!(encode_value("UINT32", &json!(5_000_000_000u64)).is_err());
        assert!(encode_value("INT8", &json!(-200)).is_err());
    }

    /// Data assumption: when the matched output's `parameters` already exists
    /// but is not an object, `data` is removed while the `binary_data_size`
    /// write is silently skipped (the entry is a non-Object) → the client cannot
    /// get the split length and the wire response is corrupt. Must be 400
    /// (don't guess).
    #[tokio::test]
    async fn test_audit_convert_non_object_parameters_loses_binary_size() {
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let resp = convert_response(
            envelope_response(
                r#"{"outputs":[{"name":"o","shape":[1],"datatype":"FP32","data":[1.0],"parameters":"bogus"}]}"#,
                "application/json",
            ),
            &r,
        )
        .await;
        match resp {
            Err(AppError::Internal(_)) => {}
            Err(other) => panic!("expected Internal 500, got {other:?}"),
            Ok(resp) => {
                let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
                    .await
                    .unwrap();
                let head_len: usize = resp_header_len(&body);
                let head: Value = serde_json::from_slice(&body[..head_len]).unwrap();
                panic!(
                    "unwritable binary_data_size must 500; got 200 with head missing size: {head}"
                );
            }
        }
    }

    /// Test helper: read inference-header-content-length from the response body
    /// (used only by the panic branch above; the normal path never reaches it).
    fn resp_header_len(body: &[u8]) -> usize {
        // body = head || tail; head is JSON, so finding outputs is enough —
        // parsing up to the first non-JSON byte is infeasible; instead: this
        // test's head always contains "outputs". Simplification: scan from the
        // start of { and try parsing each prefix byte by byte.
        for i in 1..=body.len() {
            if serde_json::from_slice::<Value>(&body[..i]).is_ok() {
                return i;
            }
        }
        0
    }
}
