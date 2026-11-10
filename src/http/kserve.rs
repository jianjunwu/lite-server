//! KServe V2 response adapter.
//!
//! The pure codec (detection, Triton-binary de-framing, binary-tensor
//! encoding) lives in `protocol::kserve_codec`; this module keeps the HTTP
//! side: it extracts the JSON head from `RequestBody`, reads the worker
//! response, and renders the codec's neutral response through the HTTP
//! adapter.

use crate::error::AppError;
use crate::http::handlers::RequestBody;
use crate::http::protocol_adapter::render_protocol_response;
use crate::protocol::kserve_codec::{
    encode_binary_output, parse_binary_output_request_head, BinaryOutputRequest,
};
use axum::response::Response;
use serde_json::Value;

/// Response conversion body read cap (worker output is already bounded by the
/// proto layer; this is a guardrail only).
const CONVERT_BODY_LIMIT: usize = 512 * 1024 * 1024;

/// Parse the `binary_data_output` feature out of a request body.
pub(crate) fn parse_binary_output_request(
    body: &RequestBody,
    model_name: &str,
    model_version: Option<String>,
) -> Option<BinaryOutputRequest> {
    let head: Option<&[u8]> = match body {
        RequestBody::Json(bytes) => Some(bytes.as_ref()),
        RequestBody::TritonBinary {
            body,
            json_head_len,
        } => Some(&body[..*json_head_len]),
        RequestBody::Raw(..) => None,
    };
    parse_binary_output_request_head(head, model_name, model_version)
}

/// Whether the request carries a binary-output flag (SSE rejects the combo).
pub(crate) fn request_binary_output_flag(body: &RequestBody) -> bool {
    parse_binary_output_request(body, "", None).is_some()
}

/// Convert a worker response into the binary-tensor response shape (D6).
///
/// Non-JSON worker media types and non-2xx responses pass through untouched
/// (G21: the worker's explicit media type wins).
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
    let value: Value = serde_json::from_slice(&body).map_err(|_| {
        AppError::InvalidRequestBody(
            "binary_data_output requested but response is not a KServe envelope".to_string(),
        )
    })?;

    let headers =
        crate::application::ir::ProtocolHeaders::new(saved_headers.iter().map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().unwrap_or("").to_string(),
            )
        }));
    let neutral = encode_binary_output(&value, req, status.as_u16(), headers)?;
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
        .expect("envelope request must parse")
    }

    // ===== 请求特征(D5 双条件) =====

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
        // 自有 schema 撞名:有同名 flag 但非信封形状 → 不启用(双条件防御)
        let body = RequestBody::Json(Bytes::from(
            r#"{"outputs":[{"binary_data":true}]}"#.to_string(),
        ));
        assert!(parse_binary_output_request(&body, "m", None).is_none());
    }

    #[test]
    fn test_parse_no_flag_none() {
        let body = RequestBody::Json(Bytes::from(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}]}"#.to_string(),
        ));
        assert!(parse_binary_output_request(&body, "m", None).is_none());
        // Raw(无 header 裸二进制)→ None
        let raw = RequestBody::Raw(Bytes::from(vec![1u8]), "application/octet-stream".into());
        assert!(parse_binary_output_request(&raw, "m", None).is_none());
    }

    #[test]
    fn test_parse_triton_binary_head_flag() {
        // Triton 客户端 flag 在 JSON 头内
        let head = r#"{"id":"r1","inputs":[{"name":"a","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":8}}],"outputs":[{"name":"o1","parameters":{"binary_data":true}}]}"#;
        let mut body_bytes = head.as_bytes().to_vec();
        body_bytes.extend_from_slice(&[0u8; 8]);
        let tb = RequestBody::TritonBinary {
            body: Bytes::from(body_bytes),
            json_head_len: head.len(),
        };
        let r = parse_binary_output_request(&tb, "m1", None).expect("head flag must parse");
        assert_eq!(r.binary_outputs.as_deref(), Some(&["o1".to_string()][..]));
    }

    // ===== 编码(D6/D7) =====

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
        // 1.0 → 0x3C00;0.5 → 0x3800;-2.0 → 0xC000(精确半精度)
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

    // ===== 响应转换(D6) =====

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
        // JSON 头:id 回显 + model_name/version + binary_data_size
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
        // 混合输出:仅命中者进二进制尾,未命中保留 JSON data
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

    #[tokio::test]
    async fn test_binary_output_non_envelope_400() {
        let r = req(
            r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","data":[1]}],"parameters":{"binary_data_output":true}}"#,
        );
        let resp = convert_response(
            envelope_response(r#"{"result": 42}"#, "application/json"),
            &r,
        )
        .await;
        assert!(
            matches!(resp, Err(AppError::InvalidRequestBody(_))),
            "非信封 worker 输出 + flag → 400 明确报错"
        );
    }

    #[tokio::test]
    async fn test_binary_output_missing_datatype_400() {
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
        assert!(matches!(resp, Err(AppError::InvalidRequestBody(_))));
    }

    #[tokio::test]
    async fn test_binary_output_worker_media_type_wins() {
        // G21:worker 非 JSON media_type + flag → 原样返回(不转换)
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
        // 非 2xx(worker 错误响应)→ 原样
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

    // ===== /audit protocol-compat 举证(2026-08-08,当前代码上 FAIL) =====

    /// 数据假设:FP16 denormal 分支移位溢出。|v| < ~2^-100(如 1e-31,f32
    /// 可表示)时 new_exp ≤ -85 → shift = 43 - new_exp > 128 → u128 移位
    /// 溢出(debug panic / release 位掩码垃圾值)。RNE 正确结果 = +0。
    #[test]
    fn test_audit_fp16_tiny_magnitude_shift_overflow() {
        let enc = encode_value("FP16", &json!(1e-31_f64))
            .expect("tiny FP16 input must encode, not panic");
        assert_eq!(enc, vec![0u8, 0u8], "1e-31 must round to +0 in FP16 (RNE)");
    }

    /// 数据假设:INT/UINT 超范围静默截断为低 N 字节(INT8 300 → 44),
    /// wire 数据损坏。KServe/numpy 对账:numpy 2.5.1 `np.array(300,
    /// dtype=np.int8)` 抛 OverflowError;「不猜」原则(缺 datatype/shape
    /// → 400)同样适用于越界值 → 必须 400。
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

    /// 数据假设:命中输出的 `parameters` 已存在但非对象时,`data` 被删除而
    /// `binary_data_size` 写入被静默跳过(entry 命中非 Object)→ 客户端
    /// 拿不到切分长度,wire 响应损坏。必须 400(不猜)。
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
            Err(AppError::InvalidRequestBody(_)) => {}
            Err(other) => panic!("expected InvalidRequestBody 400, got {other:?}"),
            Ok(resp) => {
                let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
                    .await
                    .unwrap();
                let head_len: usize = resp_header_len(&body);
                let head: Value = serde_json::from_slice(&body[..head_len]).unwrap();
                panic!(
                    "unwritable binary_data_size must 400; got 200 with head missing size: {head}"
                );
            }
        }
    }

    /// 测试辅助:从响应 body 读 inference-header-content-length(仅上面的
    /// panic 分支用,正常路径到不了)。
    fn resp_header_len(body: &[u8]) -> usize {
        // body = head || tail;head 是 JSON,找到 outputs 即够——直接解析到
        // 第一个非 JSON 字节不可行,改为:本测试的 head 必含 "outputs"。
        // 简化:扫描 { 起点后逐字节尝试解析前缀。
        for i in 1..=body.len() {
            if serde_json::from_slice::<Value>(&body[..i]).is_ok() {
                return i;
            }
        }
        0
    }
}
