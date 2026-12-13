use crate::{
    error::AppError,
    http::api_error::{map_body_rejection, ApiError, ProtocolError},
};
use crate::{http::state::AppState, protocol::ApiProtocol};
#[cfg(test)]
use axum::response::Response;
use axum::{extract::Query, http::header::HeaderMap, response::Json};
#[cfg(test)]
use serde_json::Value;
use tracing::warn;
use {bytes::Bytes, std::sync::Arc};

/// Map an HTTP status code to its Prometheus label family.
///
/// ``Status.code`` in the worker protocol describes *execution* state
/// (Ok = pipeline completed normally, Error = exception), while
/// ``SingleResponse.status_code`` carries the HTTP status.  This
/// function bridges the two so early 4xx / 5xx responses are recorded
/// under the correct Prometheus label rather than hardcoded "2xx".
fn status_family(status_code: i32) -> &'static str {
    match status_code / 100 {
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        5 => "5xx",
        _ => "2xx", // 0 (unset) counts as success
    }
}

/// JSON body extractor that converts axum's plain-text `JsonRejection`
/// into a standardized `AppError::InvalidRequestBody` response.
pub struct ApiJson<T>(pub T);

impl<S, T> axum::extract::FromRequest<S> for ApiJson<T>
where
    S: Send + Sync,
    Json<T>: axum::extract::FromRequest<S, Rejection = axum::extract::rejection::JsonRejection>,
{
    type Rejection = ProtocolError;

    async fn from_request(req: axum::extract::Request, state: &S) -> Result<Self, Self::Rejection> {
        // Rejections are rendered with the protocol from the header pre-screen
        // (there is no body-envelope probe at extractor time; the header is the strong signal).
        let protocol = rejection_protocol(&req);
        match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => Ok(ApiJson(value)),
            Err(rejection) => Err(ProtocolError {
                error: AppError::InvalidRequestBody(rejection.body_text()),
                protocol,
            }),
        }
    }
}

/// Query extractor that converts axum's plain-text `QueryRejection`
/// into a standardized `AppError::InvalidQueryParam` response.
pub struct ApiQuery<T>(pub T);

impl<S, T> axum::extract::FromRequestParts<S> for ApiQuery<T>
where
    S: Send + Sync,
    Query<T>:
        axum::extract::FromRequestParts<S, Rejection = axum::extract::rejection::QueryRejection>,
{
    type Rejection = ProtocolError;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        let protocol = parts
            .extensions
            .get::<crate::request_context::ProtocolHint>()
            .copied()
            .unwrap_or_default()
            .unwrap_or_legacy();
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(ApiQuery(value)),
            Err(rejection) => Err(ProtocolError {
                error: AppError::InvalidQueryParam(rejection.body_text()),
                protocol,
            }),
        }
    }
}

// ---------------------------------------------------------------------------
// RequestBody + ApiBody: Content-Type-aware body extraction with zero-copy
// JSON validation.
// ---------------------------------------------------------------------------

/// HTTP request body, dispatched on Content-Type.
/// All variants hold the **original request bytes** — no JSON round-trip,
/// no re-serialization anywhere on the wire path.
#[derive(Debug, Clone)]
pub enum RequestBody {
    /// JSON content-type (incl. `application/*+json`): syntax-validated
    /// zero-copy via `&RawValue`, forwarded byte-identical.
    Json(Bytes),
    /// Non-JSON content-type → raw bytes + normalized media type string.
    Raw(Bytes, String),
    /// Triton Binary Tensor Data Extension (KServe V2 dataplane):
    /// body = JSON header + concatenated binary tail; `json_head_len` is the
    /// split point. Holds the **complete original body** (no concatenation, no
    /// copy); whichever segment is needed is obtained via `Bytes::slice` (O(1)
    /// view). Constructed only when N > 0; N == 0 falls back to Raw.
    TritonBinary { body: Bytes, json_head_len: usize },
}

impl RequestBody {
    /// Metrics / trace label.
    pub fn kind(&self) -> &'static str {
        match self {
            RequestBody::Json(_) => "json",
            RequestBody::Raw(_, _) => "raw",
            RequestBody::TritonBinary { .. } => "triton_binary",
        }
    }

    /// Original body bytes (O(1) refcount clone).
    pub fn bytes(&self) -> Bytes {
        match self {
            RequestBody::Json(b) => b.clone(),
            RequestBody::Raw(b, _) => b.clone(),
            RequestBody::TritonBinary { body, .. } => body.clone(),
        }
    }

    /// The media type the request body carries, for a `passthrough` step to
    /// re-state alongside the verbatim bytes. `None` for a JSON body — which
    /// matches the historical shape, where a JSON step payload is sent with no
    /// content-type header at all (the worker's default). TritonBinary is `None`
    /// too: the container is not a business body, and `passthrough` is not
    /// allowed inside the declared-inputs ensembles that carry it.
    pub fn content_type(&self) -> Option<String> {
        match self {
            RequestBody::Json(_) | RequestBody::TritonBinary { .. } => None,
            RequestBody::Raw(_, ct) => Some(ct.clone()),
        }
    }

    /// Triton Binary split point (present only on the TritonBinary variant).
    pub fn json_head_len(&self) -> Option<usize> {
        match self {
            RequestBody::TritonBinary { json_head_len, .. } => Some(*json_head_len),
            _ => None,
        }
    }
}

/// Extractor that yields [`RequestBody`] by dispatching on Content-Type.
pub struct ApiBody(pub RequestBody);

/// Trait so [`ApiBody`] can read the configured body limit from router state
/// without coupling to a concrete state type.
pub(crate) trait HasBodyLimit {
    fn max_body_bytes(&self) -> usize;
}

impl<S> axum::extract::FromRequest<S> for ApiBody
where
    S: Send + Sync + HasBodyLimit,
{
    type Rejection = ProtocolError;

    async fn from_request(req: axum::extract::Request, state: &S) -> Result<Self, Self::Rejection> {
        // Rejections are rendered with the protocol from the header pre-screen
        // (there is no body-envelope probe at extractor time; the header is the strong signal).
        let protocol = rejection_protocol(&req);
        // Materialize header decisions before moving the request into parts.
        let (is_json, content_type, has_content_encoding, content_length, ihcl) = {
            let headers = req.headers();
            let ct_header = headers.get(axum::http::header::CONTENT_TYPE);
            let is_json = match ct_header {
                None => true,                       // missing → default to JSON
                Some(v) => is_json_content_type(v), // parse failure → raw
            };
            let content_type: Option<String> =
                ct_header.and_then(|v| v.to_str().ok()).map(str::to_string);
            let has_encoding = headers.contains_key(axum::http::header::CONTENT_ENCODING);
            // Advertised body size for the 413 error body.
            let content_length = headers
                .get(axum::http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok());
            // `Inference-Header-Content-Length` present is a strong pre-screen signal,
            // taking precedence over Content-Type dispatch (Triton clients always
            // send octet-stream).
            let ihcl: Option<String> = headers
                .get(INFERENCE_HEADER_CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            (is_json, content_type, has_encoding, content_length, ihcl)
        };

        // No decompression layer — any Content-Encoding → 415.
        if has_content_encoding {
            return Err(pe(
                protocol,
                AppError::UnsupportedMediaType(
                    "Content-Encoding (compressed request body) is not supported; \
                 send the request body uncompressed"
                        .into(),
                ),
            ));
        }

        let (parts, body) = req.into_parts();
        let max_size = state.max_body_bytes();
        let bytes =
            axum::body::Bytes::from_request(axum::extract::Request::from_parts(parts, body), state)
                .await
                .map_err(|rejection| {
                    pe(
                        protocol,
                        map_body_rejection(rejection, max_size, content_length),
                    )
                })?;

        // Triton Binary Tensor Data Extension: the header, when present, takes
        // precedence over Content-Type dispatch. N > 0 → TritonBinary (JSON
        // header &RawValue validation + Σ binary_data_size structural check);
        // N == 0 → fall back to the existing dispatch (byte-identical).
        if let Some(raw) = ihcl {
            let n = raw.parse::<usize>().map_err(|_| {
                pe(
                    protocol,
                    AppError::InvalidRequestBody(format!(
                        "invalid inference-header-content-length: {raw}"
                    )),
                )
            })?;
            if n > 0 {
                if n > bytes.len() {
                    return Err(pe(
                        protocol,
                        AppError::InvalidRequestBody(format!(
                            "inference-header-content-length {n} exceeds body length {}",
                            bytes.len()
                        )),
                    ));
                }
                let total = crate::protocol::kserve_codec::triton_binary_tail_sum(&bytes[..n])
                    .map_err(|message| pe(protocol, AppError::InvalidRequestBody(message)))?;
                let tail_len = bytes.len() - n;
                if !crate::protocol::kserve_codec::tail_len_matches(total, tail_len) {
                    return Err(pe(
                        protocol,
                        AppError::InvalidRequestBody(format!(
                        "binary_data_size sum {total} does not match binary tail length {tail_len}"
                    )),
                    ));
                }
                return Ok(ApiBody(RequestBody::TritonBinary {
                    body: bytes,
                    json_head_len: n,
                }));
            }
            // N == 0 → fall back to the existing Content-Type dispatch
        }

        if is_json {
            // Zero-allocation syntax validation via `&RawValue` —
            // a full parse (not just first-byte sniffing), no DOM materialized.
            serde_json::from_slice::<&serde_json::value::RawValue>(&bytes).map_err(|e| {
                pe(
                    protocol,
                    AppError::InvalidRequestBody(format!("invalid JSON body: {e}")),
                )
            })?;
            Ok(ApiBody(RequestBody::Json(bytes)))
        } else {
            let ct = content_type.unwrap_or_else(|| "application/octet-stream".to_string());
            Ok(ApiBody(RequestBody::Raw(bytes, ct)))
        }
    }
}

/// Capability a client protocol needs from the resolved backend.
pub(crate) fn protocol_capability(
    protocol: ApiProtocol,
) -> crate::application::capability_gate::RequestCapability {
    use crate::application::capability_gate::RequestCapability;
    match protocol {
        ApiProtocol::Kserve => RequestCapability::KserveProtocol,
        ApiProtocol::OpenaiCompact => RequestCapability::OpenAiProtocol,
        // Legacy and any future variant default to the native capability.
        _ => RequestCapability::NativeProtocol,
    }
}

/// Rejection-path protocol = the pre-screen value (filled by the middleware;
/// a directly mounted unit test with no middleware → Legacy, byte-identical).
pub(crate) fn rejection_protocol(req: &axum::extract::Request) -> ApiProtocol {
    req.extensions()
        .get::<crate::request_context::ProtocolHint>()
        .copied()
        .unwrap_or_default()
        .unwrap_or_legacy()
}

/// Build an error boundary that carries the protocol.
fn pe(protocol: ApiProtocol, error: AppError) -> ProtocolError {
    ProtocolError { error, protocol }
}

/// Triton Binary Tensor Data Extension split header (KServe V2 dataplane,
/// constants.py:108; lowercase). The validation and de-framing rules live in
/// the KServe codec; the extractor keeps only the transport split.
pub(crate) use crate::protocol::kserve_codec::INFERENCE_HEADER_CONTENT_LENGTH;

/// axum `Json` extractor's own JSON content-type predicate:
/// `application/json` and `application/*+json`, case-insensitive, ignores
/// parameters. Text subtypes (`text/json`) and unknown suffixes are NOT
/// matched — safer than prefix matching, less risk of misclassification.
pub(super) fn is_json_content_type(value: &axum::http::HeaderValue) -> bool {
    let Ok(value) = value.to_str() else {
        return false; // non-ASCII garbage → raw
    };
    let Ok(mime) = value.parse::<mime::Mime>() else {
        return false; // parse failure → raw
    };
    mime.type_() == mime::APPLICATION
        && (mime.subtype() == mime::JSON
            || mime.suffix().is_some_and(|suffix| suffix == mime::JSON))
}

pub mod health;
pub use health::*;
pub mod admin;
pub use admin::*;
pub mod repository;
pub use repository::*;
pub mod openai_compact;
pub use openai_compact::*;
pub mod inference;
pub use inference::*;
pub mod custom_routes;
mod inference_span;
mod stream_errors;
mod stream_span;
pub use custom_routes::*;
pub(super) use stream_errors::auth_gate_for_unknown_model;
pub mod stream;
pub use stream::*;
pub mod bidi;
pub use bidi::*;
pub mod files;
pub use files::*;
pub mod upload_sessions;
pub use upload_sessions::*;
pub mod config;
pub use config::*;
pub mod config_active;
pub use config_active::*;
pub mod stats;
pub use stats::*;
pub mod logging;
pub use logging::*;
pub mod logs;
pub use logs::*;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod triton_binary_tests;

/// Pure decision for the peer-IP fallback layer: return the IP string to inject
/// as `x-real-ip`, or `None`. Injection is skipped when a proxy header is
/// already present (never overwrite a client/proxy-supplied value) or when
/// there is no peer (the unix-socket path carries no `ConnectInfo`).
pub(crate) fn peer_ip_fallback_target(
    headers: &HeaderMap,
    peer: Option<std::net::SocketAddr>,
) -> Option<String> {
    let has_proxy = headers.contains_key("x-forwarded-for") || headers.contains_key("x-real-ip");
    if has_proxy {
        return None;
    }
    peer.map(|p| p.ip().to_string())
}

/// Middleware: inject the TCP peer IP as a fallback `x-real-ip` for direct
/// (non-proxied) connections so client_ip is never empty for them
/// (the 0.7.x regression). A no-op when `ConnectInfo` is unavailable (unix
/// socket) or when a proxy header is already present. The read side
/// converged on `RequestContext::client_ip` (`request_context::http_client_ip`,
/// same header > peer precedence); this layer remains so the injected header
/// also reaches `RequestMeta.headers` verbatim for workers.
pub(crate) async fn peer_ip_fallback(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let peer = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0);
    if let Some(ip) = peer_ip_fallback_target(req.headers(), peer) {
        if let Ok(val) = axum::http::HeaderValue::from_str(&ip) {
            req.headers_mut().insert("x-real-ip", val);
        }
    }
    next.run(req).await
}

/// Acquire a rate-limit token for a model. Shared by unary infer, SSE, and WS.
///
/// API-key check for models declaring `policies.auth`. An empty `keys` list
/// accepts any non-empty value (mirrors the retired Python RequireApiKey).
fn enforce_auth(
    auth: Option<&crate::config::AuthPolicy>,
    headers: &HeaderMap,
) -> Result<(), AppError> {
    let Some(auth) = auth else {
        return Ok(());
    };
    let value = headers
        .get(&auth.header)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if value.is_empty() {
        return Err(AppError::Unauthorized(format!(
            "missing API key (header: {})",
            auth.header
        )));
    }
    if !auth.keys.is_empty() && !crate::access_control::ct_contains(&auth.keys, value) {
        return Err(AppError::Unauthorized(format!(
            "invalid API key (header: {})",
            auth.header
        )));
    }
    Ok(())
}

/// Whether to emit the empty-IP-scope warning for this model — true on
/// the first call per model, false afterwards (process-wide dedup).
fn should_warn_empty_ip_scope(model_name: &str) -> bool {
    static WARNED: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    WARNED
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
        .lock()
        .map(|mut seen| seen.insert(model_name.to_string()))
        .unwrap_or(true) // poisoned lock: warn rather than stay silent
}

/// `scope` derives from the policy key: `"ip"` → client IP from the
/// `RequestContext` (filled once by `context_middleware`), otherwise the
/// constant `"/predict"` route scope so all inference paths for
/// a model share one bucket. Returns `RateLimitExceeded` (429 + Retry-After)
/// when the bucket is empty.
async fn enforce_rate_limit(
    state: &Arc<AppState>,
    rl: Option<&crate::config::RateLimitPolicy>,
    model_name: &str,
    client_ip: &str,
) -> Result<(), AppError> {
    let Some(rl) = rl else {
        return Ok(());
    };
    let scope = match rl.key.as_str() {
        "ip" => client_ip.to_string(),
        _ => "/predict".to_string(),
    };
    // Empty IP scope (unix-socket path with no peer, or a proxy that sent no
    // client headers) collapses every request into one shared bucket — surface
    // it once per model so per-IP limiting silently degrading to a global cap
    // is visible without flooding the log on every request.
    if rl.key == "ip" && scope.is_empty() && should_warn_empty_ip_scope(model_name) {
        warn!(
            model = %model_name,
            "rate-limit key=ip resolved to empty scope; all requests share one bucket"
        );
    }
    let burst = rl.burst.unwrap_or(rl.requests_per_minute * 1.5);
    let key = format!("{}:{}", model_name, scope);
    match state
        .rate_limiter
        .acquire(&key, rl.requests_per_minute, burst)
    {
        crate::rate_limit::AcquireResult::Rejected { retry_after_secs } => {
            Err(AppError::RateLimitExceeded { retry_after_secs })
        }
        crate::rate_limit::AcquireResult::Allowed => Ok(()),
    }
}

// Header injection helpers moved to the protocol seam so error
// rendering lives in one place; re-exported here so existing call sites
// (inference.rs / custom_routes.rs) are unchanged.
pub(crate) use crate::protocol::inject_response_headers;

#[cfg(test)]
mod extractor_tests;

#[cfg(test)]
mod api_body_tests;

#[cfg(test)]
mod status_family_tests {
    use super::status_family;

    #[test]
    fn test_status_family_mapping() {
        assert_eq!(status_family(0), "2xx"); // unset → success
        assert_eq!(status_family(200), "2xx");
        assert_eq!(status_family(201), "2xx");
        assert_eq!(status_family(302), "3xx");
        assert_eq!(status_family(400), "4xx");
        assert_eq!(status_family(404), "4xx");
        assert_eq!(status_family(500), "5xx");
        assert_eq!(status_family(503), "5xx");
    }
}

#[cfg(test)]
mod client_ip_tests {
    use super::*;
    use std::net::SocketAddr;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                axum::http::HeaderValue::from_str(v).unwrap(),
            );
        }
        h
    }

    fn addr(ip: &str) -> Option<SocketAddr> {
        Some(format!("{ip}:1234").parse().unwrap())
    }

    // --- extract_client_ip: header-based resolution moved to
    //     `request_context::http_client_ip`; its tests moved with it. ---

    // --- peer_ip_fallback_target: should the layer inject the peer IP? ---

    #[test]
    fn fallback_injects_peer_when_no_proxy_header() {
        // Direct connection (no reverse proxy): the TCP peer IS the client.
        // This is the 0.7.x regression — client_ip was empty for direct HTTP.
        assert_eq!(
            peer_ip_fallback_target(&headers(&[]), addr("203.0.113.7")),
            Some("203.0.113.7".to_string())
        );
    }

    #[test]
    fn fallback_skips_when_xff_present() {
        // A (spoofable) proxy header wins; never overwrite it with the peer IP.
        let h = headers(&[("x-forwarded-for", "10.0.0.99")]);
        assert_eq!(peer_ip_fallback_target(&h, addr("203.0.113.7")), None);
    }

    #[test]
    fn fallback_skips_when_real_ip_present() {
        let h = headers(&[("x-real-ip", "10.0.0.2")]);
        assert_eq!(peer_ip_fallback_target(&h, addr("203.0.113.7")), None);
    }

    #[test]
    fn fallback_skips_when_no_peer() {
        // Unix-socket path: no ConnectInfo → nothing to inject.
        assert_eq!(peer_ip_fallback_target(&headers(&[]), None), None);
    }
}

#[cfg(test)]
mod auth_policy_tests {
    use super::*;
    use crate::config::AuthPolicy;

    fn policy(keys: &[&str]) -> AuthPolicy {
        AuthPolicy {
            header: "X-API-Key".to_string(),
            keys: keys.iter().map(|k| k.to_string()).collect(),
        }
    }

    fn headers_with(key: &str, value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            axum::http::HeaderName::from_bytes(key.as_bytes()).unwrap(),
            axum::http::HeaderValue::from_str(value).unwrap(),
        );
        h
    }

    #[test]
    fn test_no_policy_passes() {
        assert!(enforce_auth(None, &HeaderMap::new()).is_ok());
    }

    #[test]
    fn test_missing_header_rejected() {
        let err = enforce_auth(Some(&policy(&["sk-a"])), &HeaderMap::new()).unwrap_err();
        assert!(matches!(err, AppError::Unauthorized(_)));
        assert!(err.to_string().contains("missing API key"));
    }

    #[test]
    fn test_wrong_key_rejected() {
        let h = headers_with("x-api-key", "sk-wrong");
        let err = enforce_auth(Some(&policy(&["sk-a"])), &h).unwrap_err();
        assert!(err.to_string().contains("invalid API key"));
    }

    #[test]
    fn test_correct_key_passes() {
        let h = headers_with("X-API-Key", "sk-a");
        assert!(enforce_auth(Some(&policy(&["sk-a", "sk-b"])), &h).is_ok());
    }

    #[test]
    fn test_empty_keys_accepts_any_nonempty() {
        let h = headers_with("x-api-key", "anything");
        assert!(enforce_auth(Some(&policy(&[])), &h).is_ok());
        assert!(enforce_auth(Some(&policy(&[])), &HeaderMap::new()).is_err());
    }

    #[test]
    fn test_custom_header_name_case_insensitive() {
        let p = AuthPolicy {
            header: "Authorization".to_string(),
            keys: vec!["tok".to_string()],
        };
        let h = headers_with("authorization", "tok");
        assert!(enforce_auth(Some(&p), &h).is_ok());
    }

    /// The empty-IP-scope warning fires once per model, not per
    /// request — a UDS deployment with key=ip rate limiting previously got
    /// one WARN line per request.
    #[test]
    fn empty_ip_scope_warns_once_per_model() {
        assert!(should_warn_empty_ip_scope("f23-a"));
        assert!(!should_warn_empty_ip_scope("f23-a"));
        assert!(!should_warn_empty_ip_scope("f23-a"));
        // A different model with the same misconfiguration gets its own warning.
        assert!(should_warn_empty_ip_scope("f23-b"));
    }
}

#[cfg(test)]
mod d43_content_type_tests {
    use super::*;

    /// A `passthrough` step re-states the root's media type. A binary
    /// root must carry its declared type (otherwise the sub-model would parse
    /// opaque bytes as JSON); JSON / TritonBinary keep the historical "no
    /// content-type header" shape.
    #[test]
    fn request_body_content_type_matches_the_wire_form() {
        assert_eq!(
            RequestBody::Json(bytes::Bytes::from_static(b"{}")).content_type(),
            None
        );
        assert_eq!(
            RequestBody::Raw(
                bytes::Bytes::from_static(b"\x00\x01"),
                "image/png".to_string()
            )
            .content_type(),
            Some("image/png".to_string())
        );
        assert_eq!(
            RequestBody::TritonBinary {
                body: bytes::Bytes::from_static(b"{}"),
                json_head_len: 2,
            }
            .content_type(),
            None
        );
    }
}
