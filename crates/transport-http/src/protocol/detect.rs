//! Protocol detection: a header pre-screen (zero cost) plus a body-envelope
//! decision.
//!
//! Ordering rule: the presence of `Inference-Header-Content-Length` fixes the
//! protocol as `Kserve` directly (the header is the strong signal; it does not
//! wait for the envelope probe) — so extractor-time 400/413/415 (which happen
//! before the probe) still render the flat error body for Triton clients; the
//! Triton binary/Raw paths pay zero probe cost (the pre-screen short-circuits).

use super::ApiProtocol;
use axum::http::HeaderMap;

/// Header pre-screen: a strong signal fixes the protocol immediately.
/// - `Inference-Header-Content-Length` present (including "0") → Kserve;
/// - `/v1/` prefix → OpenaiCompact (extractor-time errors on the openai-compact
///   path render in OpenAI shape — same renderer as Legacy, distinguished by
///   protocol context);
/// - otherwise → None (the body decision happens at the run_infer boundary).
pub(crate) fn t1_prefilter(path: &str, headers: &HeaderMap) -> Option<ApiProtocol> {
    if headers.contains_key(crate::protocol::kserve_codec::INFERENCE_HEADER_CONTENT_LENGTH) {
        return Some(ApiProtocol::Kserve);
    }
    // /v1/ prefix → OpenaiCompact (extractor-time errors on the /v1 path render
    // in OpenAI shape — same renderer as Legacy, but distinguished by protocol
    // context).
    if path.starts_with("/v1/") {
        return Some(ApiProtocol::OpenaiCompact);
    }
    None
}

/// Body-envelope probe: owned by the KServe codec; kept here as the
/// detection entry point used by the resolver.
///
/// Partial deserialization (near-zero allocation): only the `inputs` shape is
/// inspected, no DOM is materialized.
pub(crate) fn t2_kserve_envelope(body: &[u8]) -> bool {
    crate::protocol::kserve_codec::KSERVE_CODEC.detect_body(body)
}

/// resolve: a pre-screen hit wins (strong signal; the envelope probe agrees);
/// otherwise an envelope hit → Kserve, else Legacy.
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
