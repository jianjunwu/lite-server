//! 协议检测(D11 P2.1,批次 2):T1 预筛(header,零成本)+ T2 信封主判(请求体)。
//!
//! 时序规则(C9):`Inference-Header-Content-Length` 存在即 T1 直接定
//! `Kserve`(header 是强信号,不等 T2 信封判定)——extractor 期 400/413/415
//! (发生在 T2 之前)对 Triton 客户端也渲染扁平错误体;Triton 二进制/Raw
//! 路径零 T2 成本(T1 短路)。

use super::ApiProtocol;
use axum::http::HeaderMap;

/// T1 预筛:强信号立即定协议。
/// - `Inference-Header-Content-Length` 存在(含 "0")→ Kserve(C9);
/// - `/v1/` 前缀 → OpenaiCompact(批次 5:openai-compact 路径的 extractor
///   期错误按 OpenAI 形状渲染——与 Legacy 同 renderer,协议上下文区分);
/// - 其他 → None(T2 主判在 run_infer 边界)。
pub(crate) fn t1_prefilter(path: &str, headers: &HeaderMap) -> Option<ApiProtocol> {
    if headers.contains_key(crate::protocol::kserve_codec::INFERENCE_HEADER_CONTENT_LENGTH) {
        return Some(ApiProtocol::Kserve);
    }
    // 批次 5:/v1/ 前缀 → OpenaiCompact(/v1 路径的 extractor 期错误按
    // OpenAI 形状渲染——与 Legacy 同 renderer,但协议上下文区分)。
    if path.starts_with("/v1/") {
        return Some(ApiProtocol::OpenaiCompact);
    }
    None
}

/// T2 envelope probe (D5): owned by the KServe codec; kept here as the
/// detection entry point used by the T1/T2 resolver.
///
/// Partial deserialization (near-zero allocation): only the `inputs` shape is
/// inspected, no DOM is materialized.
pub(crate) fn t2_kserve_envelope(body: &[u8]) -> bool {
    crate::protocol::kserve_codec::KSERVE_CODEC.detect_body(body)
}

/// resolve:T1 有 → T1(强信号,T2 天然同意);T1 无 → T2 命中 → Kserve;
/// 否则 Legacy。
pub(crate) fn resolve(t1: Option<ApiProtocol>, body: &[u8]) -> ApiProtocol {
    match t1 {
        Some(p) => p,
        None => {
            if t2_kserve_envelope(body) {
                ApiProtocol::Kserve
            } else {
                ApiProtocol::Legacy
            }
        }
    }
}
