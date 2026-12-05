//! Mixed CORS (global + per-model) with a hand-written middleware.
//!
//! Why not `tower-http::cors`: per-model overrides need a dynamic policy looked
//! up at request time by `:model_name`, which a CorsLayer statically mounted on
//! the whole Router at startup cannot do. This `cors_middleware` resolves the
//! model per request and picks the effective policy (per-model if present,
//! otherwise global; neither → pass through).
//!
//! **Security checklist (8 items)**: (1) exact Origin match; (2) no reflection
//! (no ACAO echoing the request Origin; only configured exact values or the
//! literal `*` match); (3) reject null; (4) reject suffix confusion
//! (`attacker.com` does not match `example.com`); (5) reject credentials + `*`;
//! (6) always `Vary: Origin`; (7) preflight validates that method/headers are
//! all on the list; (8) max_age ≤ 7200 (the Chrome cap; the browser clamps the
//! configured value). WS handshakes are not subject to browser preflight/ACAO
//! enforcement, so the WS upgrade path validates through the same Origin engine
//! separately.
//!
//! **Layer order**: observability (outer) → … → CORS → access_control → … →
//! handler. CORS sits outside access_control, so preflight (OPTIONS) does not
//! trigger auth.

use crate::access_control::{
    access_log_target, classify_http_path, default_port, normalize_origin, split_host_port,
    EndpointClass, NormalizedOrigin,
};
use crate::config::CorsPolicy;
use crate::http::state::AppState;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use std::sync::Arc;

/// The value written to `Access-Control-Allow-Origin` on a match: the literal
/// `*` (wildcard) or an exact Origin.
#[derive(Debug, Clone, PartialEq, Eq)]
enum AcaoValue {
    Star,
    Origin(String),
}

/// Resolve the effective ACAO value: exact/subdomain match first (writes back
/// the canonicalized Origin), then the literal `*`. No match → None (the caller
/// then omits ACAO). The credentials-vs-`*` conflict is handled by the caller.
fn resolve_acao(origin: &NormalizedOrigin, allow_origins: &[String]) -> Option<AcaoValue> {
    for entry in allow_origins {
        let entry = entry.trim();
        if entry.is_empty() || entry == "*" {
            continue;
        }
        if matches_specific(entry, origin) {
            return Some(AcaoValue::Origin(origin.canonical()));
        }
    }
    if allow_origins.iter().any(|e| e.trim() == "*") {
        return Some(AcaoValue::Star);
    }
    None
}

/// Exact match (after normalization) or subdomain wildcard (`*.example.com` /
/// `https://*.example.com`).
fn matches_specific(pattern: &str, origin: &NormalizedOrigin) -> bool {
    // Subdomain wildcard: `[scheme://]*.suffix[:port]`.
    if pattern.contains("*.") {
        if let Some(w) = parse_wildcard(pattern) {
            return w.matches(origin);
        }
    }
    matches!(normalize_origin(pattern), Some(n) if n == *origin)
}

struct WildcardOrigin {
    /// `*` = any scheme (bare `*.host`); otherwise an exact scheme.
    scheme: String,
    /// `.example.com` (keeps the leading dot; the host must end with it and be
    /// longer).
    suffix: String,
    port: Option<u16>,
}

fn parse_wildcard(pattern: &str) -> Option<WildcardOrigin> {
    let (scheme, rest) = match pattern.split_once("://") {
        Some((s, r)) => (s.to_ascii_lowercase(), r),
        None => ("*".to_string(), pattern),
    };
    let (hostpat, port) = split_host_port(rest)?;
    let suffix = hostpat.strip_prefix("*.")?;
    // suffix must be non-empty and contain no other `*`.
    if suffix.is_empty() || suffix.contains('*') {
        return None;
    }
    Some(WildcardOrigin {
        scheme,
        suffix: format!(".{}", suffix.to_ascii_lowercase()),
        port,
    })
}

impl WildcardOrigin {
    fn matches(&self, o: &NormalizedOrigin) -> bool {
        if self.scheme != "*" && self.scheme != o.scheme {
            return false;
        }
        if !self.matches_port(o) {
            return false;
        }
        // host must end with suffix and be strictly longer (apex `example.com` is
        // not matched by `*.example.com`).
        o.host.ends_with(&self.suffix) && o.host.len() > self.suffix.len()
    }

    /// Port comparison (same normalization convention as `normalize_origin`): when
    /// the entry specifies a port, it is compared against the Origin's **effective**
    /// port — the port the Origin carries explicitly, or (which browsers always
    /// omit) the scheme's default port, so `https://*.example.com:443` matches
    /// `https://app.example.com`. When the entry has no port, only a
    /// scheme-qualified entry constrains it (a bare `*.example.com` says nothing
    /// about the port).
    fn matches_port(&self, o: &NormalizedOrigin) -> bool {
        let Some(pattern_port) = self.port else {
            return self.scheme == "*" || o.port.is_none();
        };
        match o.port {
            Some(p) => p == pattern_port,
            None => default_port(&o.scheme) == Some(pattern_port),
        }
    }
}

/// Effective policy: per-model (model path) > global. Neither → None (pass
/// through).
fn effective_policy(state: &AppState, path: &str) -> Option<Arc<CorsPolicy>> {
    if let Some((model, version)) = access_log_target(path) {
        let per_model = match version {
            Some(v) => state.registry.cors_policy_for(model, v),
            None => state.registry.active_cors_policy(model),
        };
        if per_model.is_some() {
            return per_model;
        }
    }
    state.config.server.cors.clone().map(Arc::new)
}

/// Append `Vary: <value>` to the response headers (CORS appends several vary
/// values).
fn vary(headers: &mut HeaderMap, value: &str) {
    if let Ok(v) = HeaderValue::from_str(value) {
        headers.append(HeaderName::from_static("vary"), v);
    }
}

/// Write ACAO plus (per policy) ACAC. Returns whether ACAO was attached (used
/// to decide whether to continue adding other headers).
fn apply_acao(headers: &mut HeaderMap, acao: &AcaoValue, credentials: bool) -> bool {
    // Security checklist (5): reject credentials + `*` (do not attach ACAO).
    if credentials && matches!(acao, AcaoValue::Star) {
        return false;
    }
    let val = match acao {
        AcaoValue::Star => "*",
        AcaoValue::Origin(s) => s.as_str(),
    };
    if let Ok(v) = HeaderValue::from_str(val) {
        headers.insert(HeaderName::from_static("access-control-allow-origin"), v);
    } else {
        return false;
    }
    if credentials {
        headers.insert(
            HeaderName::from_static("access-control-allow-credentials"),
            HeaderValue::from_static("true"),
        );
    }
    true
}

/// Mixed CORS middleware. Mounted inside observability and outside
/// access_control.
pub async fn cors_middleware(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_string();
    // Admin endpoints are not browser-facing; by default do not attach ACAO.
    if classify_http_path(&path) == EndpointClass::Admin {
        return next.run(request).await;
    }
    let policy = match effective_policy(&state, &path) {
        Some(p) => p,
        None => return next.run(request).await, // no policy → pass through
    };

    let origin = request
        .headers()
        .get("origin")
        .and_then(|v| v.to_str().ok());
    // Whenever a policy exists, Vary: Origin is always attached — responses to
    // requests with no/invalid Origin may be re-served by a shared cache to
    // requests that carry an Origin (cache correctness).
    let Some(origin_raw) = origin else {
        let mut response = next.run(request).await;
        vary(response.headers_mut(), "origin"); // same-origin/non-browser → no CORS, but still Vary
        return response;
    };
    let Some(norm) = normalize_origin(origin_raw) else {
        let mut response = next.run(request).await;
        vary(response.headers_mut(), "origin"); // invalid/null Origin → no CORS, but still Vary
        return response;
    };
    let acao = resolve_acao(&norm, &policy.allow_origins);

    // Preflight: OPTIONS + Access-Control-Request-Method.
    let is_preflight = request.method() == Method::OPTIONS
        && request
            .headers()
            .contains_key("access-control-request-method");
    if is_preflight {
        let req_method = request
            .headers()
            .get("access-control-request-method")
            .and_then(|v| v.to_str().ok());
        let req_headers = request
            .headers()
            .get("access-control-request-headers")
            .and_then(|v| v.to_str().ok());
        return preflight_response(&policy, acao.as_ref(), req_method, req_headers);
    }

    // Actual request: pass through to downstream, attach
    // ACAO/ACAC/Vary/Expose on the way back.
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    vary(headers, "origin");
    if let Some(acao) = acao {
        if apply_acao(headers, &acao, policy.allow_credentials) && !policy.expose_headers.is_empty()
        {
            if let Ok(v) = HeaderValue::from_str(&policy.expose_headers.join(", ")) {
                headers.insert(HeaderName::from_static("access-control-expose-headers"), v);
            }
        }
    }
    response
}

/// Build the preflight response: always 204; attach ACAO/ACAM/ACAH/ACAC/
/// Max-Age only when the Origin matches and the request method/headers are all
/// allowlisted. A `*` entry allows everything; method/header comparison is
/// case-insensitive.
// `Response::builder` with a static status and an empty body cannot fail; the
// fallback exists only so the function stays panic-free by construction.
#[allow(clippy::unwrap_used)]
fn preflight_response(
    policy: &CorsPolicy,
    acao: Option<&AcaoValue>,
    req_method: Option<&str>,
    req_headers: Option<&str>,
) -> Response {
    let mut builder = Response::builder().status(StatusCode::NO_CONTENT);
    let headers = builder.headers_mut().unwrap();
    vary(headers, "origin");
    vary(headers, "access-control-request-method");
    vary(headers, "access-control-request-headers");

    // Attach CORS headers only when both the method and headers are allowed.
    let method_ok = req_method.is_some_and(|m| {
        let m = m.trim();
        policy
            .allow_methods
            .iter()
            .any(|am| am == "*" || am.eq_ignore_ascii_case(m))
    });
    let headers_ok = req_headers.is_none_or(|h| {
        h.split(',')
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .all(|h| {
                policy
                    .allow_headers
                    .iter()
                    .any(|ah| ah == "*" || ah.eq_ignore_ascii_case(h))
            })
    });

    if let Some(acao) = acao {
        if method_ok && headers_ok && apply_acao(headers, acao, policy.allow_credentials) {
            if let Ok(v) = HeaderValue::from_str(&policy.allow_methods.join(", ")) {
                headers.insert(HeaderName::from_static("access-control-allow-methods"), v);
            }
            if let Ok(v) = HeaderValue::from_str(&policy.allow_headers.join(", ")) {
                headers.insert(HeaderName::from_static("access-control-allow-headers"), v);
            }
            if let Ok(v) = HeaderValue::from_str(&policy.max_age_secs.to_string()) {
                headers.insert(HeaderName::from_static("access-control-max-age"), v);
            }
        }
    }
    builder.body(Body::empty()).unwrap()
}

/// WS handshake Origin validation. Browsers send no preflight for WS and do not
/// enforce ACAO, so the CORS middleware does not protect WS; the upgrade path
/// validates through the same Origin engine separately.
/// No CORS configured (neither per-model nor global) → allow (WS relies only on
/// access_control auth).
/// CORS configured but the Origin is not allowlisted → reject (CSWSH protection).
///
/// `version` is the path version (Some for versioned routes, None for bare
/// routes) — resolved by path like the CORS middleware, avoiding async version
/// resolution before the upgrade.
pub(crate) fn ws_origin_allowed(
    state: &AppState,
    model: &str,
    version: Option<&str>,
    headers: &HeaderMap,
) -> bool {
    let policy = version
        .and_then(|v| state.registry.cors_policy_for(model, v))
        .or_else(|| state.registry.active_cors_policy(model))
        .or_else(|| state.config.server.cors.clone().map(Arc::new));
    let Some(policy) = policy else {
        return true; // no CORS config → WS relies on access_control
    };
    let Some(origin) = headers.get("origin").and_then(|v| v.to_str().ok()) else {
        return true; // no Origin (non-browser client) → allow
    };
    let Some(norm) = normalize_origin(origin) else {
        return false; // CORS configured but Origin is invalid/null → reject
    };
    resolve_acao(&norm, &policy.allow_origins).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn norm(s: &str) -> NormalizedOrigin {
        normalize_origin(s).unwrap()
    }

    // ===== normalize_origin =====

    #[test]
    fn normalize_lowercases_scheme_host() {
        assert_eq!(
            norm("HTTPS://Example.COM/").canonical(),
            "https://example.com"
        );
    }

    #[test]
    fn normalize_strips_default_port() {
        assert_eq!(
            norm("https://example.com:443").canonical(),
            "https://example.com"
        );
        assert_eq!(
            norm("http://example.com:80").canonical(),
            "http://example.com"
        );
        assert_eq!(
            norm("https://example.com:8443").canonical(),
            "https://example.com:8443"
        );
    }

    #[test]
    fn normalize_rejects_null_and_malformed() {
        assert!(normalize_origin("null").is_none());
        assert!(normalize_origin("").is_none());
        assert!(normalize_origin("example.com").is_none()); // no scheme
        assert!(normalize_origin("://example.com").is_none());
    }

    // ===== resolve_acao: exact / wildcard / suffix confusion =====

    #[test]
    fn exact_match_returns_origin() {
        let o = norm("https://app.example.com");
        let r = resolve_acao(&o, &["https://app.example.com".into()]);
        assert_eq!(r, Some(AcaoValue::Origin("https://app.example.com".into())));
    }

    #[test]
    fn attacker_suffix_does_not_match() {
        // Security checklist (4): suffix confusion — `https://evil.example.com`
        // is not matched by `evil-example.com`, nor should it accidentally
        // match an unrelated origin.
        let o = norm("https://evil-example.com");
        assert_eq!(resolve_acao(&o, &["https://example.com".into()]), None);
    }

    /// Explicit default ports are normalized on both sides: a wildcard pattern
    /// `https://*.example.com:443` matches a browser Origin
    /// `https://app.example.com` (which omits `:443`) because `matches_port`
    /// falls back to the scheme's default port. A bare wildcard carries no port
    /// and constrains only the scheme.
    #[test]
    fn subdomain_wildcard_with_explicit_default_port_matches() {
        let allow = &["https://*.example.com:443".into()];
        assert!(
            resolve_acao(&norm("https://app.example.com"), allow).is_some(),
            "`https://*.example.com:443` must match `https://app.example.com` \
             (the explicit entry form drops the default port, the wildcard \
             form does not)"
        );
        let allow_http = &["http://*.example.com:80".into()];
        assert!(
            resolve_acao(&norm("http://app.example.com"), allow_http).is_some(),
            "`http://*.example.com:80` must match `http://app.example.com`"
        );
    }

    #[test]
    fn subdomain_wildcard_matches_subdomain_not_apex() {
        let allow = &["https://*.example.com".into()];
        assert!(resolve_acao(&norm("https://a.example.com"), allow).is_some());
        assert!(resolve_acao(&norm("https://a.b.example.com"), allow).is_some());
        // apex does not match (*.example.com does not include example.com itself)
        assert!(resolve_acao(&norm("https://example.com"), allow).is_none());
        // different host suffix does not match
        assert!(resolve_acao(&norm("https://a.notexample.com"), allow).is_none());
    }

    #[test]
    fn wildcard_scheme_matches_any_scheme() {
        let allow = &["*.example.com".into()];
        assert!(resolve_acao(&norm("http://a.example.com"), allow).is_some());
        assert!(resolve_acao(&norm("https://a.example.com"), allow).is_some());
    }

    #[test]
    fn star_matches_any_origin_as_literal_star() {
        let o = norm("https://anything.com");
        assert_eq!(resolve_acao(&o, &["*".into()]), Some(AcaoValue::Star));
    }

    // ===== apply_acao: credentials + * rejection =====

    #[test]
    fn credentials_with_star_rejected_no_acao() {
        // Security checklist (5): credentials=true + `*` → do not attach ACAO.
        let mut h = HeaderMap::new();
        assert!(!apply_acao(&mut h, &AcaoValue::Star, true));
        assert!(h.get("access-control-allow-origin").is_none());
    }

    #[test]
    fn credentials_with_star_ok_when_no_credentials() {
        let mut h = HeaderMap::new();
        assert!(apply_acao(&mut h, &AcaoValue::Star, false));
        assert_eq!(h.get("access-control-allow-origin").unwrap(), "*");
        assert!(h.get("access-control-allow-credentials").is_none());
    }

    #[test]
    fn credentials_emits_acac_for_specific_origin() {
        let mut h = HeaderMap::new();
        assert!(apply_acao(
            &mut h,
            &AcaoValue::Origin("https://app.example.com".into()),
            true
        ));
        assert_eq!(
            h.get("access-control-allow-origin").unwrap(),
            "https://app.example.com"
        );
        assert_eq!(h.get("access-control-allow-credentials").unwrap(), "true");
    }

    // ===== preflight_response: attach headers only when method/headers are all allowlisted =====

    #[test]
    fn preflight_attaches_headers_when_origin_allowed() {
        let policy = CorsPolicy {
            allow_origins: vec!["https://app.example.com".into()],
            allow_methods: vec!["POST".into()],
            allow_headers: vec!["content-type".into()],
            allow_credentials: true,
            max_age_secs: 600,
            ..Default::default()
        };
        let acao = Some(AcaoValue::Origin("https://app.example.com".into()));
        let resp = preflight_response(&policy, acao.as_ref(), Some("POST"), Some("content-type"));
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        let h = resp.headers();
        assert_eq!(
            h.get("access-control-allow-origin").unwrap(),
            "https://app.example.com"
        );
        assert_eq!(h.get("access-control-allow-methods").unwrap(), "POST");
        assert_eq!(
            h.get("access-control-allow-headers").unwrap(),
            "content-type"
        );
        assert_eq!(h.get("access-control-allow-credentials").unwrap(), "true");
        assert_eq!(h.get("access-control-max-age").unwrap(), "600");
        // Vary carries origin / acrm / acrh
        let vary = h
            .get_all("vary")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect::<Vec<_>>();
        assert!(vary.contains(&"origin"));
        assert!(vary.contains(&"access-control-request-method"));
    }

    #[test]
    fn preflight_no_acao_when_origin_not_allowed() {
        let policy = CorsPolicy {
            allow_origins: vec!["https://app.example.com".into()],
            ..Default::default()
        };
        let resp = preflight_response(&policy, None, Some("POST"), None);
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        assert!(resp.headers().get("access-control-allow-origin").is_none());
        assert!(resp.headers().get("access-control-allow-methods").is_none());
    }

    #[test]
    fn preflight_no_acao_when_request_headers_not_allowed() {
        // Security checklist (6): if ACRH contains a header outside the list, do
        // not attach CORS headers (a method match alone is not enough).
        let policy = CorsPolicy {
            allow_origins: vec!["https://app.example.com".into()],
            allow_methods: vec!["POST".into()],
            allow_headers: vec!["content-type".into()],
            ..Default::default()
        };
        let acao = Some(AcaoValue::Origin("https://app.example.com".into()));
        let resp = preflight_response(
            &policy,
            acao.as_ref(),
            Some("POST"),
            Some("content-type, x-internal"),
        );
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        assert!(resp.headers().get("access-control-allow-origin").is_none());
    }
}

/// Parser property tests (proptest): security invariants for Origin
/// normalization, wildcard matching, ACAO non-reflection, and preflight header
/// list parsing.
#[cfg(test)]
mod prop_tests {
    use super::*;
    use proptest::prelude::*;

    /// Arbitrary Origin-ish string: well-formed URLs, valid Origins, and fully
    /// arbitrary strings mixed in.
    fn arb_origin_string() -> impl Strategy<Value = String> {
        prop_oneof![
            3 => "[a-zA-Z0-9.+\\-]{0,8}://[a-zA-Z0-9.\\-]{0,15}(:[0-9]{1,5})?(/[a-z]*)?",
            2 => "(http|https|HTTP)://[a-z]{3,10}\\.(com|example)(:[0-9]{1,5})?",
            1 => "\\PC{0,32}",
        ]
    }

    /// Well-formed normalized Origin (host always contains a dot; a 2–4 digit
    /// port is always a valid u16).
    fn arb_origin() -> impl Strategy<Value = NormalizedOrigin> {
        "(http|https)://[a-z]{1,8}(\\.[a-z]{1,8}){1,2}(:[0-9]{2,4})?"
            .prop_map(|s| normalize_origin(&s).unwrap())
    }

    /// Allowlist entries: exact Origin / subdomain wildcard / literal * / mixed
    /// garbage.
    fn arb_allow_entry() -> impl Strategy<Value = String> {
        prop_oneof![
            3 => "(http|https)://[a-z]{1,6}(\\.[a-z]{1,6}){1,2}",
            2 => "(http|https)://\\*\\.[a-z]{1,6}\\.[a-z]{1,6}",
            1 => Just("*".to_string()),
            1 => "[a-z ]{0,6}",
        ]
    }

    proptest! {
        /// Normalization never panics and is idempotent: normalizing the canonical
        /// form again yields the same result.
        #[test]
        fn normalize_idempotent_and_never_panics(s in arb_origin_string()) {
            if let Some(n) = normalize_origin(&s) {
                let canon = n.canonical();
                prop_assert_eq!(
                    normalize_origin(&canon),
                    Some(n),
                    "not idempotent: {:?} -> {}",
                    s,
                    canon
                );
            }
        }

        /// Security checklist (3): a null Origin (any case, with whitespace) is
        /// always rejected.
        #[test]
        fn null_origin_always_rejected(
            null_s in prop::sample::select(vec![
                "null".to_string(), "NULL".to_string(), "Null".to_string(), "nUlL".to_string(),
            ]),
            pad in "[ \t]{0,2}",
        ) {
            let padded = format!("{pad}{null_s}{pad}");
            prop_assert!(normalize_origin(&padded).is_none());
        }

        /// A bare host string without "://" is always rejected (it cannot
        /// accidentally equal a configured Origin).
        #[test]
        fn bare_host_without_scheme_rejected(s in "[a-zA-Z0-9.\\-]{0,20}") {
            prop_assert!(normalize_origin(&s).is_none());
        }

        /// Security checklist (4): wildcard match ⟺ host ends with `.{suffix}`
        /// and is strictly longer — an apex never matches, and suffix confusion
        /// (`notexample.com`) never matches.
        #[test]
        fn wildcard_match_iff_suffix(
            suffix in "[a-z]{2,6}\\.[a-z]{2,6}",
            host in "[a-z]{1,8}(\\.[a-z]{1,8}){0,3}",
        ) {
            let w = parse_wildcard(&format!("*.{suffix}")).unwrap();
            let o = normalize_origin(&format!("http://{host}")).unwrap();
            let expected =
                host.ends_with(&format!(".{suffix}")) && host.len() > suffix.len() + 1;
            prop_assert_eq!(w.matches(&o), expected, "host={} suffix={}", host, suffix);
        }

        /// Wildcard parse structural invariant: suffix starts with `.`, contains
        /// no `*` internally, and is non-empty.
        #[test]
        fn wildcard_parse_invariants(s in arb_origin_string()) {
            if let Some(w) = parse_wildcard(&s) {
                prop_assert!(w.suffix.starts_with('.'));
                prop_assert!(w.suffix.len() > 1 && !w.suffix[1..].contains('*'));
            }
        }

        /// No reflection: ACAO may only be the literal * (when the list contains
        /// *) or the canonical form of the request Origin (and a list entry truly
        /// matched) — never an arbitrary string outside the list.
        #[test]
        fn acao_only_star_or_matched_canonical(
            o in arb_origin(),
            allow in prop::collection::vec(arb_allow_entry(), 0..5),
        ) {
            match resolve_acao(&o, &allow) {
                None => {}
                Some(AcaoValue::Star) => {
                    prop_assert!(allow.iter().any(|e| e.trim() == "*"))
                }
                Some(AcaoValue::Origin(s)) => {
                    prop_assert_eq!(s, o.canonical());
                    prop_assert!(
                        allow.iter().any(|e| {
                            let e = e.trim();
                            !e.is_empty() && e != "*" && matches_specific(e, &o)
                        }),
                        "ACAO emitted without any matching entry"
                    );
                }
            }
        }

        /// Exact match ⟺ normalized equality (case/default-port differences do
        /// not affect semantic equality).
        #[test]
        fn exact_match_iff_normalized_equal(
            o in arb_origin(),
            pat in "(HTTP|https|Https)://[A-Za-z]{1,8}(\\.[a-z]{1,8}){1,2}(:[0-9]{2,4})?",
        ) {
            let m = matches_specific(&pat, &o);
            prop_assert_eq!(m, normalize_origin(&pat).is_some_and(|n| n == o));
        }

        /// Header list parsing: when both method and Origin match, ACAO is attached
        /// ⟺ every non-empty header in ACRH is on the list (case-insensitive) or
        /// the list contains *.
        #[test]
        fn preflight_acao_iff_all_request_headers_allowed(
            acrh in prop::option::of(
                prop::collection::vec("[A-Za-z0-9\\- ]{0,12}", 0..5).prop_map(|v| v.join(", "))
            ),
            allow_headers in prop::collection::vec(
                prop_oneof![3 => "[a-z0-9\\-]{1,8}", 1 => Just("\\*".to_string())],
                0..4,
            ),
        ) {
            let policy = CorsPolicy {
                allow_origins: vec!["https://app.example.com".into()],
                allow_methods: vec!["POST".into()],
                allow_headers: allow_headers.clone(),
                ..Default::default()
            };
            let acao = Some(AcaoValue::Origin("https://app.example.com".into()));
            let resp =
                preflight_response(&policy, acao.as_ref(), Some("POST"), acrh.as_deref());
            let attached = resp.headers().contains_key("access-control-allow-origin");
            let expected_ok = acrh.as_deref().is_none_or(|h| {
                h.split(',')
                    .map(str::trim)
                    .filter(|h| !h.is_empty())
                    .all(|h| {
                        allow_headers.iter().any(|ah| ah == "*" || ah.eq_ignore_ascii_case(h))
                    })
            });
            prop_assert_eq!(
                attached, expected_ok, "acrh={:?} allow={:?}", acrh, allow_headers
            );
        }
    }
}

#[cfg(test)]
mod gap_tests {
    //! Coverage for CORS test gaps: WS Origin validation / admin exemption /
    //! @route falling back to global / per-model overriding global.
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::{Config, CorsPolicy, ModelConfig, ModelPolicies};
    use crate::inference_queue::InferenceQueue;
    use crate::rate_limit::RateLimiter;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use axum::Router;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    fn policy(origins: &[&str]) -> CorsPolicy {
        CorsPolicy {
            allow_origins: origins.iter().map(|s| s.to_string()).collect(),
            allow_methods: vec!["*".to_string()],
            ..Default::default()
        }
    }

    fn state_with(global: Option<CorsPolicy>, per_model: Option<CorsPolicy>) -> Arc<AppState> {
        let mut config = Config::default();
        config.server.cors = global;
        let registry = Arc::new(ModelRegistry::new());
        let dir = std::env::temp_dir().join(format!("lite-server-cors-gap-{}", std::process::id()));
        registry
            .register(
                "m",
                "1",
                ModelConfig {
                    max_batch_size: 1,
                    ..Default::default()
                },
                ModelType::LitAPI,
                dir,
            )
            .unwrap();
        if let Some(pm) = per_model {
            registry.set_policies(
                "m",
                "1",
                Some(ModelPolicies {
                    cors: Some(pm),
                    ..Default::default()
                }),
            );
        }
        let queue = Arc::new(InferenceQueue::new());
        let cb = Arc::new(CallbackRunner::new());
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            PathBuf::new(),
            queue.clone(),
            "error".to_string(),
            cb.clone(),
        ));
        Arc::new(AppState::new(
            registry,
            wm,
            queue,
            config,
            PathBuf::new(),
            cb,
            Arc::new(AtomicBool::new(false)),
            Arc::new(RateLimiter::default()),
        ))
    }

    fn headers_with_origin(origin: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(o) = origin {
            h.insert("origin", HeaderValue::from_str(o).unwrap());
        }
        h
    }

    // ===== WS handshake Origin validation (ws_origin_allowed) =====

    #[test]
    fn ws_origin_no_cors_config_allows() {
        let state = state_with(None, None);
        assert!(ws_origin_allowed(
            &state,
            "m",
            Some("1"),
            &headers_with_origin(Some("https://anything.example"))
        ));
    }

    #[test]
    fn ws_origin_absent_origin_allows() {
        // A non-browser client has no Origin → allow (WS security relies on
        // access_control).
        let state = state_with(Some(policy(&["https://ok.example"])), None);
        assert!(ws_origin_allowed(&state, "m", Some("1"), &HeaderMap::new()));
    }

    #[test]
    fn ws_origin_allow_and_deny_and_null() {
        let state = state_with(Some(policy(&["https://ok.example"])), None);
        assert!(ws_origin_allowed(
            &state,
            "m",
            Some("1"),
            &headers_with_origin(Some("https://ok.example"))
        ));
        assert!(!ws_origin_allowed(
            &state,
            "m",
            Some("1"),
            &headers_with_origin(Some("https://evil.example"))
        ));
        // Invalid/null Origin → reject (CSWSH protection).
        assert!(!ws_origin_allowed(
            &state,
            "m",
            Some("1"),
            &headers_with_origin(Some("null"))
        ));
    }

    #[test]
    fn ws_origin_per_model_overrides_global() {
        let state = state_with(
            Some(policy(&["https://global.example"])),
            Some(policy(&["https://model.example"])),
        );
        // The per-model policy wins: model.example is allowed, global.example no
        // longer matches.
        assert!(ws_origin_allowed(
            &state,
            "m",
            Some("1"),
            &headers_with_origin(Some("https://model.example"))
        ));
        assert!(!ws_origin_allowed(
            &state,
            "m",
            Some("1"),
            &headers_with_origin(Some("https://global.example"))
        ));
    }

    // ===== Middleware level: admin exemption / @route falling back to global / per-model overriding global =====

    async fn roundtrip(state: Arc<AppState>, path: &str, origin: &str) -> Response {
        let app = Router::new()
            .route(path, axum::routing::post(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(state, cors_middleware));
        tower::ServiceExt::oneshot(
            app,
            Request::builder()
                .method("POST")
                .uri(path)
                .header("origin", origin)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn admin_endpoints_get_no_acao() {
        let state = state_with(Some(policy(&["https://ok.example"])), None);
        // /admin/* is classified as Admin (classify_http_path) → the CORS
        // middleware skips it.
        let resp = roundtrip(state, "/admin/models", "https://ok.example").await;
        assert_eq!(
            resp.headers().get("access-control-allow-origin"),
            None,
            "admin 端点不面向浏览器,不得附 ACAO(评审 2.2/低#16)"
        );
    }

    #[tokio::test]
    async fn custom_route_falls_back_to_global_policy() {
        let state = state_with(Some(policy(&["https://ok.example"])), None);
        // An @route custom tail path (/v2/models/m/<tail>): no per-model policy →
        // the global one applies.
        let resp = roundtrip(state, "/v2/models/m/my-custom-route", "https://ok.example").await;
        assert_eq!(
            resp.headers().get("access-control-allow-origin"),
            Some(&HeaderValue::from_static("https://ok.example")),
            "@route 无 per-model 策略时应落全局策略"
        );
    }

    #[tokio::test]
    async fn per_model_overrides_global_policy() {
        let state = state_with(
            Some(policy(&["https://global.example"])),
            Some(policy(&["https://model.example"])),
        );
        let resp = roundtrip(
            state.clone(),
            "/v2/models/m/versions/1/infer",
            "https://model.example",
        )
        .await;
        assert_eq!(
            resp.headers().get("access-control-allow-origin"),
            Some(&HeaderValue::from_static("https://model.example")),
            "per-model 策略须覆盖全局"
        );
        // The global origin does not match while the per-model policy is in
        // effect.
        let resp = roundtrip(
            state,
            "/v2/models/m/versions/1/infer",
            "https://global.example",
        )
        .await;
        assert_eq!(resp.headers().get("access-control-allow-origin"), None);
    }
}
