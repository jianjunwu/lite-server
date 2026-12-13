pub mod api_error;
mod conn_count;
pub mod context;
pub mod cors;
pub(crate) mod decompress;
pub mod handlers;
pub mod kserve;
pub mod listener;
pub(crate) mod panic_guard;
pub mod protocol_adapter;
pub mod range;
pub mod routes;
pub mod state;

use crate::config::Config;
use crate::error::AppError;
use crate::http::api_error::{ApiError, ProtocolError};
use crate::http::routes::create_routes;
use crate::http::state::AppState;
use crate::inference_queue::InferenceQueue;
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use axum::extract::{FromRequestParts, Query, Request, State};
use axum::http::header::CONNECTION;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Router;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Instant;
use tracing::{info, Instrument};

async fn disable_keepalive_middleware(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    // Never rewrite the Connection header on a 101 upgrade — replacing
    // `Connection: Upgrade` with `close` breaks the WS handshake (RFC 6455
    // §4.2.2 requires the Upgrade token in the 101 response).
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        response
            .headers_mut()
            .insert(CONNECTION, axum::http::HeaderValue::from_static("close"));
    }
    response
}

/// Request-body idle timeout (slowloris-body guard).
/// tower-http's TimeoutBody is an IDLE timeout — the timer resets on every
/// body frame, so large uploads are unaffected while bytes flow; a stalled
/// body surfaces TimeoutError to the extractor (4xx-class response). h2
/// `/bidi` routes are exempt: their request body IS the chunk stream and
/// idle gaps between frames are legal there.
async fn request_body_timeout_middleware(
    State(timeout): State<std::time::Duration>,
    request: Request,
    next: Next,
) -> Response {
    if request.uri().path().ends_with("/bidi") {
        return next.run(request).await;
    }
    let request = request
        .map(|body| axum::body::Body::new(tower_http::timeout::TimeoutBody::new(timeout, body)));
    next.run(request).await
}

pub use crate::request_context::RequestId;
pub use listener::HttpListener;

/// Fallback for unmatched routes. A `/v2/models/<model>/<tail>` path that no
/// exact route matched is dispatched as a custom `@route`; everything
/// else returns the standardized 404. (A catch-all `/{*tail}` route is rejected
/// by matchit because `:model_name` already has deeper registered children, so
/// custom-route dispatch rides the fallback instead.)
pub(crate) async fn route_fallback(
    State(state): State<Arc<AppState>>,
    request: Request,
) -> Response {
    // Render errors in the request's protocol — a KServe V2 dataplane
    // URL (/v2/...) must get the flat `{"error": "<message>"}` body, not the
    // nested Legacy shape Triton clients don't parse.
    let protocol = if request.uri().path().starts_with("/v2/") {
        crate::protocol::ApiProtocol::Kserve
    } else {
        crate::protocol::ApiProtocol::Legacy
    };
    let fallback_err = move |e: AppError| ProtocolError { error: e, protocol }.into_response();
    // Only `/v2/models/<model>/<tail>` paths are candidates for custom routes.
    let path = request.uri().path();
    let Some(rest) = path.strip_prefix("/v2/models/") else {
        return fallback_err(AppError::RouteNotFound);
    };
    let (model, tail) = match rest.split_once('/') {
        Some((m, t)) if !m.is_empty() => (m.to_string(), t.to_string()),
        _ => return fallback_err(AppError::RouteNotFound), // bare /v2/models/<model>
    };

    // Split parts/body so the query extractor can run before the body is read.
    let (mut parts, body) = request.into_parts();
    let query = Query::<HashMap<String, String>>::from_request_parts(&mut parts, &state)
        .await
        .map(|q| q.0)
        .unwrap_or_default();
    // The admission transfer cell — a streaming custom route
    // moves the guard into its response body so the slot is held for the
    // stream's lifetime.
    let admission_slot = parts
        .extensions
        .get::<crate::admission::AdmissionSlot>()
        .cloned()
        .unwrap_or_default();
    let method = parts.method.clone();
    // Read the RequestContext filled by context_middleware (the
    // from_http_parts fallback only fires when the middleware is absent).
    let cx = parts
        .extensions
        .get::<crate::request_context::RequestContext>()
        .cloned()
        .unwrap_or_else(|| {
            let peer = parts
                .extensions
                .get::<axum::extract::ConnectInfo<SocketAddr>>()
                .map(|ci| ci.0);
            crate::request_context::RequestContext::from_http_parts(&parts, peer, &[])
        });
    let headers = parts.headers.clone();

    // Match the custom route BEFORE reading the body — an unmatched
    // tail is a 404 (and a wrong method a 405) regardless of body size, and
    // an oversized body must not be read for a request that will be rejected.
    let resolved = match crate::http::handlers::resolve_custom_route(
        &state,
        &model,
        &tail,
        &method,
        &headers,
        &cx.client_ip,
    )
    .await
    {
        Ok(r) => r,
        Err(e) => return fallback_err(e),
    };

    // Custom-route bodies share the configured request-body cap (None = no
    // limit). This is the same knob the matched-route extractors honor, so
    // lowering it must bound custom routes too.
    let body_limit = state.config.server.max_request_body_bytes;
    let body = match axum::body::to_bytes(body, body_limit.unwrap_or(usize::MAX)).await {
        Ok(b) => b,
        // An over-limit body is 413, not a generic 500.
        Err(e) => return fallback_err(map_route_body_error(e, body_limit)),
    };

    match crate::http::handlers::dispatch_custom_route(
        &state,
        &model,
        resolved,
        &method,
        query,
        &headers,
        body,
        &cx,
        admission_slot,
    )
    .await
    {
        Ok(resp) => resp,
        Err(e) => fallback_err(e),
    }
}

/// Map a `to_bytes` failure on the custom-route body read — an over-limit
/// body (`LengthLimitError` in the source chain) is `PayloadTooLarge` (413)
/// reporting the configured cap; anything else is a client-side body-read
/// failure (corrupt gzip after decompression, body idle timeout) and maps to
/// `InvalidRequestBody` (400), matching the matched-route extractors rather
/// than surfacing an internal error.
fn map_route_body_error(e: axum::Error, max_size: Option<usize>) -> AppError {
    let mut source: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(&e);
    while let Some(s) = source {
        if s.is::<http_body_util::LengthLimitError>() {
            if let Some(max_size) = max_size {
                return AppError::PayloadTooLarge {
                    max_size,
                    actual_size: None,
                };
            }
        }
        source = s.source();
    }
    AppError::InvalidRequestBody("failed to read request body".into())
}

/// Fallback for unmatched methods on matched routes — standardized 405 body.
/// Protocol-aware like route_fallback (KServe flat body on /v2/ paths).
pub(crate) async fn method_not_allowed_fallback(uri: axum::http::Uri) -> ProtocolError {
    let protocol = if uri.path().starts_with("/v2/") {
        crate::protocol::ApiProtocol::Kserve
    } else {
        crate::protocol::ApiProtocol::Legacy
    };
    ProtocolError {
        error: AppError::MethodNotAllowed,
        protocol,
    }
}

/// Middleware that injects `x-request-id` and `x-processing-time-ms` into
/// every response. Reads client-supplied `x-client-request-id` (1–512 ASCII
/// chars); falls back to UUID v4.
///
/// The request ID is also stored in request extensions for downstream handlers.
async fn observability_middleware(mut request: Request, next: Next) -> Response {
    let start = Instant::now();

    // Extract or generate request ID. A client value is validated through the
    // typed constructor; invalid or absent values fall back to a fresh UUID.
    let request_id = request
        .headers()
        .get("x-client-request-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| RequestId::try_new(s).ok())
        .unwrap_or_else(crate::request_context::fresh_request_id);

    request.extensions_mut().insert(request_id.clone());

    // Single-source OTel parent extraction. The extracted context is stashed for
    // `context_middleware` → `trace_cx`, and links the http.server span to the
    // inbound trace so the request becomes a child.
    let parent = crate::telemetry::extract(request.headers());
    request
        .extensions_mut()
        .insert(crate::request_context::OtelParentContext(parent.clone()));

    // http.server span (http.method/route/status). The handler's `inference` span
    // nests under it (ambient); worker RequestMeta injection uses the active span.
    // `endpoint.class` is stamped at creation — the classified sampler (separate
    // ratios for health/admin) only sees attributes present when the span is
    // created; later-recorded ones are invisible.
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let protocol = if path.starts_with("/v1/") {
        "openai"
    } else if path.starts_with("/v2/") {
        "kserve"
    } else {
        "native"
    };
    let span = tracing::info_span!(
        "http.server",
        "http.request.method" = %method,
        "url.path" = %path,
        "route" = %path,
        protocol,
        "endpoint.class" = crate::access_control::classify_http_path(&path).as_str(),
        "http.response.status_code" = tracing::field::Empty,
        trace_id = tracing::field::Empty,
        span_id = tracing::field::Empty,
    );
    crate::telemetry::link_parent(&span, &parent);
    let span_for_status = span.clone();

    let mut response = next.run(request).instrument(span).await;

    span_for_status.record(
        "http.response.status_code",
        response.status().as_u16() as i64,
    );
    // Route-level RED for every response, including health/admin, rejections,
    // and fallback 404s. `record_http_route` normalizes the raw path to the
    // bounded route template, so cardinality is fixed by the router.
    crate::metrics::prometheus::record_http_route(
        &path,
        method.as_str(),
        response.status().as_u16(),
        start.elapsed().as_secs_f64(),
    );

    // Overwrite headers — middleware is the authoritative source for these.
    if let Ok(v) = HeaderValue::from_str(request_id.as_str()) {
        response.headers_mut().insert("x-request-id", v);
    }
    let elapsed_ms = start.elapsed().as_millis() as u64;
    if let Ok(v) = HeaderValue::from_str(&elapsed_ms.to_string()) {
        response.headers_mut().insert("x-processing-time-ms", v);
    }

    response
}

/// In-flight accounting for the graceful-shutdown `pending` count — inc on
/// entry, dec when the response is produced. Placed outermost so it spans the
/// full request. For SSE/WebSocket the response is produced when headers are
/// sent, so an active long-lived stream stops counting; the actual stream drain
/// is handled by axum's graceful shutdown + the graceful_timeout backstop, this
/// counter is observability only.
async fn inflight_middleware(
    state: State<Arc<crate::server::ShutdownState>>,
    request: Request,
    next: Next,
) -> Response {
    // RAII — a handler panic must still decrement (see pending_guard).
    let _guard = state.pending_guard();
    next.run(request).await
}

/// Global in-flight admission for *inference* requests.
/// Placed inside observability (so the 503 carries x-request-id). Only the
/// [`AdmissionPriority::Inference`](crate::admission::AdmissionPriority) tier
/// is counted against the cap; the System tier (health probes, admin control
/// plane) bypasses it so probes stay reachable under load. When
/// `max_inflight` is 0 (unlimited, the default) this is a pass-through.
///
/// The guard is parked in an `AdmissionSlot` cell — a clone
/// rides the request extensions, one stays in this scope. Streaming handlers
/// take the guard into their feed/writer task so the slot is held for the
/// stream's lifetime; for unary nobody takes it and the guard drops here,
/// when the response is produced.
async fn admission_middleware(
    State(admission): State<crate::admission::AdmissionCounter>,
    mut request: Request,
    next: Next,
) -> Response {
    if admission.cap() == 0 {
        return next.run(request).await;
    }
    // CORS preflight (OPTIONS) is unauthenticated and must never consume an
    // inference admission slot. Without this, a flood of preflights could
    // saturate max_inflight and 503 real inference; and a 503'd preflight
    // carries no CORS headers, which also blocks the browser's real request.
    // OPTIONS has no handler beyond the CORS short-circuit.
    if request.method() == axum::http::Method::OPTIONS {
        return next.run(request).await;
    }
    let priority = crate::admission::AdmissionPriority::from(
        crate::access_control::classify_http_path(request.uri().path()),
    );
    if !priority.counted_against_inference_cap() {
        return next.run(request).await;
    }
    let guard = match admission.try_acquire() {
        Some(g) => g,
        None => {
            tracing::warn!(
                current = admission.current(),
                cap = admission.cap(),
                "admission rejected: inference at max_inflight cap"
            );
            // This rejection short-circuits before any handler, so the
            // centralized AppError render path never sees it.
            crate::metrics::prometheus::record_request_rejection("http", "max_inflight");
            let mut resp = (
                StatusCode::SERVICE_UNAVAILABLE,
                "max_inflight capacity reached",
            )
                .into_response();
            resp.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                HeaderValue::from_static("1"),
            );
            return resp;
        }
    };
    // The guard rides in an `AdmissionSlot` cell so streaming
    // handlers can take it into their feed/writer task (stream-lifetime hold).
    // The middleware keeps its own reference to the cell and reclaims the
    // guard after `next.run` — unary handlers never take it out (their
    // extractors drop the request extensions before the inference runs), so
    // reclaiming here is what holds the slot until the response is produced.
    // Streaming handlers MUST take() synchronously, before their response is
    // produced: a take() inside a spawned/upgrade task runs after this
    // reclaim and loses the guard (a prior SSE/WS regression). `take()`
    // is idempotent, so the guard drops exactly once either way.
    let slot = crate::admission::AdmissionSlot::with_guard(guard);
    request.extensions_mut().insert(slot.clone());
    let response = next.run(request).await;
    let _held = slot.take();
    response
}

/// Once draining, reject new non-probe requests with 503 so
/// keep-alive clients (and LBs that miss readyz) add no new work during the
/// drain window. Health probes (/livez, /readyz, /startupz, /health and the
/// /v2/health/* aliases) bypass the
/// gate so they can report draining themselves. Placed inside observability so
/// the 503 is logged with a request-id.
async fn draining_gate(state: State<Arc<AtomicBool>>, request: Request, next: Next) -> Response {
    use std::sync::atomic::Ordering;
    if state.load(Ordering::Relaxed) {
        let path = request.uri().path();
        // /v2/health/* are probe aliases and share the exemption: a 503 for a
        // liveness alias during draining would make Kubernetes kill the pod.
        let is_probe = matches!(
            path,
            "/livez" | "/readyz" | "/startupz" | "/health" | "/v2/health/live" | "/v2/health/ready"
        );
        if !is_probe {
            // Short-circuits before any handler; counted here for parity with
            // the centralized error path (a draining server is transiently
            // not ready).
            crate::metrics::prometheus::record_request_rejection("http", "not_ready");
            let mut response = (StatusCode::SERVICE_UNAVAILABLE, "server draining").into_response();
            response
                .headers_mut()
                .insert("retry-after", axum::http::HeaderValue::from_static("1"));
            return response;
        }
    }
    next.run(request).await
}

/// HTTP header carrying the per-worker loopback credential.
pub(crate) const WORKER_TOKEN_HEADER: &str = "x-lite-worker-token";

/// Marker set on a request authenticated by a worker's loopback token. The
/// handler layers key off this, never off the peer address alone.
#[derive(Clone, Copy)]
pub(crate) struct WorkerTokenAuth;

/// Endpoint-class access control. Coarse gate inside observability (so a 401
/// still carries x-request-id) and outside the handler.
/// loopback is taken from the transport peer (ConnectInfo), NEVER from XFF
/// (client-forgable); UDS / missing ConnectInfo → loopback.
/// Stacks in front of the per-model `policies.auth` gate, which still runs in
/// the handler.
///
/// A loopback request carrying a live worker token is admitted for the
/// allowlisted read/infer paths without the endpoint-class key gate or the
/// admin CSRF check: a model process is not a browser and must not receive
/// admin credentials. The header is stripped before anything downstream so it
/// cannot reach `RequestMeta`, logs, or another worker.
async fn access_control_middleware(
    State(state): State<Arc<AppState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let class = crate::access_control::classify_http_path(request.uri().path());
    let is_loopback = request
        .extensions()
        .get::<axum::extract::ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip().is_loopback())
        .unwrap_or(true);
    let presented = request
        .headers()
        .get(WORKER_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    if request.headers().contains_key(WORKER_TOKEN_HEADER) {
        // Strip even when the token turns out invalid or its bytes do not
        // decode as UTF-8: the credential is single-purpose and must never be
        // forwarded or echoed downstream.
        request.headers_mut().remove(WORKER_TOKEN_HEADER);
    }
    let worker_authorized = match presented.as_deref() {
        Some(token) if is_loopback => {
            state
                .worker_manager
                .validate_worker_token(token, request.method().as_str(), request.uri().path())
                .await
        }
        _ => false,
    };
    if worker_authorized {
        request.extensions_mut().insert(WorkerTokenAuth);
        return next.run(request).await;
    }
    if !state.access_control.check(
        class,
        crate::callback::Protocol::Http,
        |name| {
            request
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(String::from)
        },
        is_loopback,
    ) {
        return ApiError::from(AppError::Unauthorized("access denied".into())).into_response();
    }
    if admin_request_is_cross_site(class, &state.access_control, &request) {
        tracing::warn!(
            path = %request.uri().path(),
            origin = ?request.headers().get(axum::http::header::ORIGIN),
            referer = ?request.headers().get(axum::http::header::REFERER),
            "rejected a cross-site admin request: the loopback peer admits the connection, \
             but the announced Origin/Referer names a different site"
        );
        return ApiError::from(AppError::Unauthorized(
            "cross-site admin request denied (Origin/Referer does not match Host)".into(),
        ))
        .into_response();
    }
    next.run(request).await
}

/// CSRF guard for the Admin class.
///
/// An unconfigured admin endpoint is admitted because the transport peer is
/// loopback, but a loopback ADDRESS is not a loopback CALLER: any page the
/// operator visits can POST to `http://127.0.0.1:<port>/v2/models/<m>/reload`
/// from the browser's own socket. The admin handlers take no body extractor at
/// all (bare and versioned reload/unload are `State + Path + cx`), so a plain
/// HTML form — a CORS "simple request", no preflight, no custom headers —
/// reaches them with no credentials. Nothing else notices: the CORS layer skips
/// admin paths entirely, so no `Origin` check exists ahead of the handler.
///
/// Only unsafe methods are gated (a cross-origin caller cannot read an admin
/// response anyway, so a safe request leaks nothing), and only requests riding
/// the loopback exemption: a request carrying a configured admin credential is
/// authenticated on its own merits, and a browser cannot attach that credential
/// cross-origin without a preflight that would fail. CLI/curl and a server-side
/// reverse proxy send neither header, so they are unaffected — a proxy is the
/// origin of the request it makes upstream and must not relay the browser's.
fn admin_request_is_cross_site(
    class: crate::access_control::EndpointClass,
    ac: &crate::access_control::AccessControl,
    request: &Request,
) -> bool {
    use axum::http::{header, Method};

    if class != crate::access_control::EndpointClass::Admin {
        return false;
    }
    if matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS | Method::TRACE
    ) {
        return false;
    }
    if !ac.uses_loopback_exemption(class, crate::callback::Protocol::Http) {
        return false;
    }
    let Some(host) = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
    else {
        return false; // no Host to compare against, so nothing to enforce
    };
    // `Origin` decides when present; otherwise `Referer`'s authority stands in
    // (a form POST sends Origin in modern browsers, but not all do).
    let announced = request
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .or_else(|| {
            request
                .headers()
                .get(header::REFERER)
                .and_then(|v| v.to_str().ok())
        });
    match announced {
        None => false,
        Some(value) => {
            !crate::access_control::origin_matches_host(value, host) && !ac.origin_is_trusted(value)
        }
    }
}

/// Compression predicate: never compress SSE responses — buffering
/// would break per-event flush semantics.
#[derive(Clone, Copy)]
struct NotEventStream;

impl tower_http::compression::predicate::Predicate for NotEventStream {
    fn should_compress<B>(&self, response: &http::Response<B>) -> bool
    where
        B: axum::body::HttpBody,
    {
        response
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|ct| {
                !ct.starts_with("text/event-stream") && !ct.starts_with("application/x-lite-bidi")
            })
            .unwrap_or(true)
    }
}

#[cfg(unix)]
use tokio::net::UnixListener;

/// Options for [`start_http_server`] — named fields instead of an
/// 11-positional-arg list (1.96 `too_many_arguments`; the gRPC side mirrors
/// this with `GrpcServerOptions`).
pub struct HttpServerOptions {
    pub config: Config,
    /// Pre-bound main listener (see `listener.rs`): bound by the caller
    /// before the initial model load so the actual address is known before
    /// any worker spawns. The accept loop starts only here.
    pub listener: HttpListener,
    pub registry: Arc<ModelRegistry>,
    pub worker_manager: Arc<WorkerManager>,
    pub inference_queue: Arc<InferenceQueue>,
    pub shutdown_state: Arc<crate::server::ShutdownState>,
    pub draining: Arc<AtomicBool>,
    pub callback_runner: Arc<crate::callback::CallbackRunner>,
    pub has_hot_reload: Arc<AtomicBool>,
    pub rate_limiter: Arc<crate::rate_limit::RateLimiter>,
    pub tls: Option<Arc<crate::tls::TlsConfigStore>>,
    /// CLI overrides captured at startup (server config source labels).
    pub cli_overrides: crate::config::CliOverrides,
    /// Runtime log-level control for `/v2/logging`, owned by the composition
    /// root's subscriber. `None` when the root does not own the process
    /// subscriber — the endpoint then reports 503.
    pub log_control: Option<Arc<dyn transport_common::log_control::LogLevelControl>>,
}

/// # Errors
/// Returns `AppError` when access-control, CORS origins, the openai-compact
/// auth gate, or trusted-proxy CIDRs fail to build from the configuration,
/// or when the serve loop fails. The listener is pre-bound by the caller
/// (`HttpListener::bind`), so bind errors surface there, before any model
/// loads.
pub async fn start_http_server(
    options: HttpServerOptions,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), AppError> {
    let HttpServerOptions {
        config,
        listener,
        registry,
        worker_manager,
        inference_queue,
        shutdown_state,
        draining,
        callback_runner,
        has_hot_reload,
        rate_limiter,
        tls,
        cli_overrides,
        log_control,
    } = options;
    let repo_path = PathBuf::from(&config.model_repository.path);
    // RateLimiter construction moved up to server/mod.rs (shared by HTTP/gRPC +
    // 60s cleanup).
    let mut state = AppState::new(
        registry,
        worker_manager,
        inference_queue,
        config.clone(),
        repo_path,
        callback_runner,
        has_hot_reload,
        rate_limiter,
    );
    state.shutdown_state = shutdown_state.clone();
    state.draining = draining.clone();
    state.cli_overrides = cli_overrides;
    state.log_control = log_control;
    let state_admission = state.admission.clone();

    // Resolve endpoint-class access control (value_env/value_file read here so
    // a missing source fails fast at startup). Shared shape with gRPC.
    let mut ac = crate::access_control::AccessControl::build(&config.access_control)?;
    ac.set_trusted_origins(&config.server.trusted_origins)?;
    let access_control = std::sync::Arc::new(ac);
    // The audit key fingerprint for admin handlers is consumed through AppState
    // (injected before the Arc wrap).
    state.access_control = access_control.clone();

    // openai-compact (/v1) dedicated auth gate: same pattern as access_control,
    // resolved at startup (missing value_env/value_file → fail-fast); None = not
    // enabled (/v1 stays public). Consumed only by check_openai_gate at the /v1
    // route handler entry.
    state.openai_auth =
        crate::access_control::OpenaiAuthGate::build(config.openai_compact.auth.as_ref())?
            .map(std::sync::Arc::new);

    // Parse trusted-proxy CIDRs once (fail-fast on a bad entry). Empty
    // → fail-safe (direct peer used, client proxy headers ignored).
    let trusted = std::sync::Arc::new(config.server.trusted_networks()?);

    // The CORS / WS Origin check reads the global cors + per-model policy off
    // the shared AppState; wrap once so the CORS middleware (mounted below)
    // and create_routes share one Arc.
    let shared = std::sync::Arc::new(state);
    let app = create_routes(shared.clone());

    // Per-request body cap (default 64 MiB). Oversized
    // bodies → 413. DefaultBodyLimit::max is infallible for non-zero values.
    let app = app.layer(axum::extract::DefaultBodyLimit::max(
        config
            .server
            .max_request_body_bytes
            .unwrap_or(64 * 1024 * 1024),
    ));

    // Request decompression (opt-in): gzip bodies decoded lazily before
    // extraction, so DefaultBodyLimit caps DECOMPRESSED bytes (413 bomb guard).
    // Inside body_timeout: idle timeout keeps measuring raw wire bytes.
    // INVARIANT: must stay mounted inside context_middleware — the 415 arm
    // reads RequestContext via rejection_protocol; outside it the envelope
    // silently degrades to Legacy shape.
    let app = if config.server.request_decompression {
        app.layer(axum::middleware::from_fn(
            decompress::request_decompression_middleware,
        ))
    } else {
        app
    };

    // Request-body idle timeout — see request_body_timeout_middleware. A
    // default of 0 disables it (behavior unchanged).
    let app = if config.server.request_body_timeout_secs > 0.0 {
        app.layer(axum::middleware::from_fn_with_state(
            std::time::Duration::from_secs_f32(config.server.request_body_timeout_secs),
            request_body_timeout_middleware,
        ))
    } else {
        app
    };

    // Peer-IP fallback (innermost): inject the TCP peer IP as a fallback
    // x-real-ip for direct (non-proxied) connections so client_ip is never
    // empty (0.7.x regression). No-op on the unix-socket path (no ConnectInfo)
    // and when a proxy header is already present.
    let app = app.layer(axum::middleware::from_fn(
        crate::http::handlers::peer_ip_fallback,
    ));

    // Keepalive middleware (inner)
    let app = if config.server.keepalive_timeout <= 0.0 {
        app.layer(axum::middleware::from_fn(disable_keepalive_middleware))
    } else {
        app
    };

    // Response compression (inside observability so processing-time
    // reflects handling, not the wire): gzip textual responses when the
    // client accepts it. SSE is excluded — buffering would break per-event
    // flush; WS upgrades carry no body and are unaffected.
    let app = if config.server.compression {
        use tower_http::compression::predicate::{DefaultPredicate, Predicate};
        let predicate = DefaultPredicate::new().and(NotEventStream);
        app.layer(tower_http::compression::CompressionLayer::new().compress_when(predicate))
    } else {
        app
    };

    // Context middleware: immediately inside observability, ahead of every
    // RequestContext consumer — fills RequestContext once from the observability
    // RequestId stash + headers + ConnectInfo; rate-limit / callbacks /
    // RequestMeta all read it. It carries trusted_proxies so client-IP cleansing
    // is fail-safe.
    let app = app.layer(axum::middleware::from_fn_with_state(
        trusted.clone(),
        crate::http::context::context_middleware,
    ));

    // Endpoint-class access control — inside observability (401 carries
    // x-request-id) and inside draining_gate (drain rejects before auth); does
    // not need RequestContext (uses the transport peer for loopback).
    let app = app.layer(axum::middleware::from_fn_with_state(
        shared.clone(),
        access_control_middleware,
    ));

    // Draining gate — inside observability (so 503s carry a request-id) but
    // outside context/compression so new work is rejected before any handler
    // runs. It neither consumes RequestContext nor touches
    // compression/observability semantics.
    let app = app.layer(axum::middleware::from_fn_with_state(
        draining.clone(),
        draining_gate,
    ));

    // Inference-only global admission cap. Inside
    // observability (503 carries x-request-id); health/admin exempt via
    // classify_http_path. No-op when `max_inflight` is 0.
    let app = app.layer(axum::middleware::from_fn_with_state(
        state_admission.clone(),
        admission_middleware,
    ));

    // Hybrid CORS middleware — per-model > global policy, exact Origin match,
    // preflight short-circuit. Mounted OUTSIDE access_control (preflight must
    // not trigger auth) and inside observability (204 carries x-request-id).
    // Admin endpoints are skipped (not browser-facing).
    // It sits OUTSIDE admission/draining: CORS must attach ACAO even on error
    // responses, so 503 short-circuit responses also pass through CORS —
    // otherwise browsers cannot read the error body. The preflight 204 short-
    // circuits inside CORS and never occupies an admission slot.
    let app = app.layer(axum::middleware::from_fn_with_state(
        shared.clone(),
        crate::http::cors::cors_middleware,
    ));

    // Observability middleware (captures total wall-clock duration and sets
    // x-request-id + x-processing-time-ms on ALL responses including errors and
    // fallbacks).
    let app = app.layer(axum::middleware::from_fn(observability_middleware));

    // In-flight accounting — outermost so it spans the whole request,
    // including observability overhead and draining-gate 503s.
    let app = app.layer(axum::middleware::from_fn_with_state(
        shutdown_state.clone(),
        inflight_middleware,
    ));

    match listener {
        #[cfg(unix)]
        HttpListener::Uds { listener, path } => {
            info!("Starting HTTP server on unix:{}", path);
            serve_unix(listener, app, config.server.clone(), shutdown_rx, None).await?;
        }
        HttpListener::Tcp(listener) => {
            let addr = listener.local_addr().map_err(AppError::Io)?;
            if let Some(tls_store) = tls {
                // TLS/mTLS termination. axum-server drives the accept loop
                // (per-connection handshake concurrency); RotatingTlsAcceptor
                // snapshots the current rustls config per connection so the cert
                // reloader's swap applies to the NEXT handshake. Graceful shutdown
                // parity with the plaintext path: the outer graceful_timeout +
                // task-abort backstop in server/mod.rs still bounds the drain.
                // into_std keeps the socket non-blocking (axum-server requires
                // it) and preserves the pre-bound address.
                let std_listener = listener.into_std().map_err(AppError::Io)?;
                info!(
                    "Starting HTTPS server on {} ({})",
                    addr,
                    tls_store.describe()
                );
                let handle = axum_server::Handle::new();
                tokio::spawn({
                    let handle = handle.clone();
                    async move {
                        let _ = shutdown_rx.await;
                        handle.graceful_shutdown(None);
                    }
                });
                let mut server = axum_server::Server::from_tcp(std_listener);
                {
                    // Same shared builder wiring as serve_tcp/serve_unix
                    // (axum-server's default builder is exactly
                    // Builder::new(TokioExecutor::new()) — the replace is a no-op
                    // swap).
                    let b = server.http_builder();
                    let taken = std::mem::replace(
                        b,
                        hyper_util::server::conn::auto::Builder::new(
                            hyper_util::rt::TokioExecutor::new(),
                        ),
                    );
                    *b = configure_conn_builder(taken, &config.server);
                }
                server
                    .handle(handle)
                    .acceptor(
                        crate::tls::RotatingTlsAcceptor::new(tls_store)
                            .with_connection_limit(config.server.max_connections),
                    )
                    .serve(app.into_make_service_with_connect_info::<SocketAddr>())
                    .await
                    .map_err(|e| AppError::Internal(format!("server error: {}", e)))?;
            } else {
                info!("Starting HTTP server on {}", addr);
                // into_make_service_with_connect_info makes ConnectInfo<SocketAddr>
                // available to extractors/middleware — peer_ip_fallback uses it to
                // populate client_ip for direct connections. serve_tcp preserves it
                // via Connected<SocketAddr> (axum serve.rs parity).
                serve_tcp(
                    listener,
                    app,
                    config.server.clone(),
                    shutdown_rx,
                    None,
                    None,
                )
                .await?;
            }
        }
    }

    Ok(())
}

#[cfg(unix)]
async fn serve_unix(
    listener: UnixListener,
    app: Router,
    server_config: crate::config::ServerConfig,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    // Test/observability seam: a UDS connection counter. It does not back a
    // cap (UDS has none) but exposes the IO-owned gauge lifetime to tests.
    open_connections_out: Option<Arc<std::sync::atomic::AtomicUsize>>,
) -> Result<(), AppError> {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder;
    use hyper_util::service::TowerToHyperService;

    let listener = Arc::new(listener);
    let open_connections =
        open_connections_out.unwrap_or_else(|| Arc::new(std::sync::atomic::AtomicUsize::new(0)));
    accept_loop(
        move || {
            let listener = listener.clone();
            async move { listener.accept().await.map(|(stream, _)| stream) }
        },
        shutdown_rx,
        move |stream, mut shutdown| {
            let app = app.clone();
            let server_config = server_config.clone();
            let open_connections = Arc::clone(&open_connections);
            async move {
                // The gauge is owned by the IO, so an upgraded WebSocket keeps
                // it open until the session ends. The counter is observational
                // only — UDS has no connection cap.
                let io = TokioIo::new(conn_count::CountedIo::new(
                    stream,
                    "uds",
                    Some(open_connections),
                ));
                let hyper_service = TowerToHyperService::new(app);
                if server_config.keepalive_timeout <= 0.0 {
                    // h1-only — see serve_tcp for why the auto builder's
                    // http1_only() cannot be used here, and why keep_alive
                    // stays on (101 upgrades must not get connection: close).
                    let mut b = hyper::server::conn::http1::Builder::new();
                    b.timer(hyper_util::rt::TokioTimer::new());
                    let conn = b.serve_connection(io, hyper_service).with_upgrades();
                    let mut conn = std::pin::pin!(conn);
                    let result = tokio::select! {
                        result = conn.as_mut() => result,
                        // Shutdown (or a dropped sender) disables keep-alive
                        // and lets the current exchange finish; an idle
                        // connection then completes instead of waiting for the
                        // graceful backstop.
                        _ = shutdown.changed() => {
                            conn.as_mut().graceful_shutdown();
                            conn.await
                        }
                    };
                    if let Err(e) = result {
                        tracing::debug!("Connection error: {}", e);
                    }
                } else {
                    // Shared builder wiring (idle reaper / h2 keepalive).
                    let builder =
                        configure_conn_builder(Builder::new(TokioExecutor::new()), &server_config);
                    let conn = builder.serve_connection_with_upgrades(io, hyper_service);
                    let mut conn = std::pin::pin!(conn);
                    let result = tokio::select! {
                        result = conn.as_mut() => result,
                        _ = shutdown.changed() => {
                            conn.as_mut().graceful_shutdown();
                            conn.await
                        }
                    };
                    if let Err(e) = result {
                        tracing::debug!("Connection error: {}", e);
                    }
                }
            }
        },
    )
    .await
}

/// Shared hyper auto-builder wiring for all three serve paths
/// (serve_tcp / serve_unix / axum-server's http_builder). Only called when
/// keepalive_timeout > 0 — for ka <= 0 see serve_h1_only.
///
/// - Arm the h1 idle reaper — hyper applies header_read_timeout to every
///   request-head read, including the idle wait for the next request on a
///   keep-alive connection (hyper 1.10 h1/conn.rs poll_read_head), so an idle
///   connection is closed once the window elapses. Requires an explicit
///   timer; the auto builder has none by default.
/// - Optional h2 keepalive PING (dead-peer detection only — hyper h2 has
///   no idle reaper).
fn configure_conn_builder(
    mut builder: hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor>,
    server: &crate::config::ServerConfig,
) -> hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor> {
    use hyper_util::rt::TokioTimer;
    let ka = server.keepalive_timeout;
    if ka > 0.0 {
        builder.http1().timer(TokioTimer::new());
        builder
            .http1()
            .header_read_timeout(std::time::Duration::from_secs_f32(ka));
    }
    if let Some(interval) = server.http2_keepalive_interval_secs {
        builder.http2().timer(TokioTimer::new());
        builder
            .http2()
            .keep_alive_interval(std::time::Duration::from_secs_f32(interval));
        if let Some(t) = server.http2_keepalive_timeout_secs {
            builder
                .http2()
                .keep_alive_timeout(std::time::Duration::from_secs_f32(t));
        }
    }
    builder
}

/// Plaintext TCP accept loop. `axum::serve` exposes no hyper builder
/// surface, so the keepalive_timeout idle reaper (timer + h1
/// header_read_timeout) requires a custom loop. Mirrors axum's own
/// serve.rs per-connection pattern:
/// - `ConnectInfo<SocketAddr>` is preserved by calling the make service with
///   the peer addr (`Connected<SocketAddr> for SocketAddr`); peer_ip_fallback
///   must not regress.
/// - graceful shutdown stops accepting and drains in-flight connections via a
///   JoinSet (axum's with_graceful_shutdown parity; the outer
///   graceful_timeout + task-abort backstop in server/mod.rs still bounds the
///   drain). Each connection task is also told to run hyper's graceful
///   shutdown so an idle keep-alive/h2 connection completes immediately
///   instead of holding the drain.
/// - transient accept errors (fd exhaustion etc.) retry after 50ms, same
///   classifier as the UDS loop.
async fn serve_tcp(
    listener: tokio::net::TcpListener,
    app: Router,
    server_config: crate::config::ServerConfig,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    // Test/observability seam: mirrors `connections.len()` — the number of
    // connection tasks still retained in the JoinSet (in-flight + completed
    // but not yet reaped). `None` = no-op. Lets a test assert that completed
    // connection tasks are reaped instead of accumulating for the server's
    // lifetime.
    connection_tasks: Option<Arc<std::sync::atomic::AtomicUsize>>,
    // Test seam: when set, the caller observes the live-connection counter
    // that backs `max_connections` (independent of the task count above).
    open_connections_out: Option<Arc<std::sync::atomic::AtomicUsize>>,
) -> Result<(), AppError> {
    use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
    use hyper_util::server::conn::auto::Builder;
    use hyper_util::service::TowerToHyperService;
    use std::future::poll_fn;
    use tower::ServiceExt as _;

    let mut make_service = app.into_make_service_with_connect_info::<SocketAddr>();
    let mut connections = tokio::task::JoinSet::new();
    // Per-connection shutdown notification. A oneshot cannot be cloned, so the
    // accept loop fans the shutdown signal out to every connection task; each
    // task then asks its hyper connection to close idle/keep-alive framing
    // while still draining an active exchange. Subscriptions happen before the
    // task is spawned and the loop always publishes the value before draining,
    // so a connection accepted in the same select round as the shutdown signal
    // is still notified.
    let (shutdown_watch_tx, shutdown_watch_rx) = tokio::sync::watch::channel(false);
    // Hard connection cap (0 = off). The counter is decremented when the
    // connection's IO is dropped — at task end for a plain request, at session
    // close for an upgraded WebSocket.
    let max_connections = server_config.max_connections;
    let open_connections =
        open_connections_out.unwrap_or_else(|| Arc::new(std::sync::atomic::AtomicUsize::new(0)));
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, peer_addr) = match result {
                    Ok(conn) => conn,
                    Err(e) if is_transient_accept_error(&e) => {
                        tracing::warn!(error = %e, "transient accept error; retrying");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        continue;
                    }
                    Err(e) => return Err(AppError::Io(e)),
                };
                // Over-cap connections are closed at accept — there is no
                // channel to answer on before the connection exists.
                if max_connections > 0
                    && open_connections.load(std::sync::atomic::Ordering::Acquire) >= max_connections
                {
                    tracing::warn!(
                        current = max_connections,
                        "max_connections reached; closing new connection at accept"
                    );
                    drop(stream);
                    continue;
                }
                // OS-level keepalive on the accepted socket.
                crate::net::set_tcp_keepalive(&stream);
                // Count the connection as soon as it is accepted, but let the
                // IO own the decrement: an upgrade moves this IO into the
                // WebSocket task while the HTTP connection future completes.
                let io = TokioIo::new(conn_count::CountedIo::new(
                    stream,
                    "tcp",
                    Some(Arc::clone(&open_connections)),
                ));
                poll_fn(|cx| {
                    tower_service::Service::<SocketAddr>::poll_ready(&mut make_service, cx)
                })
                .await
                .unwrap_or_else(|err: std::convert::Infallible| match err {});
                let tower_service = tower_service::Service::<SocketAddr>::call(
                    &mut make_service,
                    peer_addr,
                )
                .await
                .unwrap_or_else(|err: std::convert::Infallible| match err {})
                .map_request(|req: axum::http::Request<hyper::body::Incoming>| {
                    req.map(axum::body::Body::new)
                });
                let hyper_service = TowerToHyperService::new(tower_service);
                let server_config = server_config.clone();
                let mut conn_shutdown = shutdown_watch_rx.clone();
                connections.spawn(async move {
                    // The connection gauge is owned by `CountedIo` (created at
                    // accept): it is released when hyper — or an upgrade task
                    // — drops the IO, not when this connection task ends.
                    if server_config.keepalive_timeout <= 0.0 {
                        // h1-only — hyper-util's auto builder ignores
                        // http1_only() on the with_upgrades path (0.1.20
                        // always starts with the h2 preface sniff), so the
                        // honest h1-only implementation is hyper's own http1
                        // builder. NOTE: no keep_alive(false) here — hyper
                        // would then stamp `connection: close` onto 101
                        // upgrade responses too (a prior regression); the
                        // disable_keepalive_middleware header (which guards
                        // 101) is what closes the connection, and hyper's h1
                        // encoder honors it.
                        let mut b = hyper::server::conn::http1::Builder::new();
                        b.timer(TokioTimer::new());
                        let conn = b.serve_connection(io, hyper_service).with_upgrades();
                        let mut conn = std::pin::pin!(conn);
                        let result = tokio::select! {
                            result = conn.as_mut() => result,
                            // A dropped sender (fatal accept error) also ends
                            // the connection: there is no further traffic.
                            _ = conn_shutdown.changed() => {
                                conn.as_mut().graceful_shutdown();
                                conn.await
                            }
                        };
                        if let Err(e) = result {
                            tracing::debug!("Connection error: {}", e);
                        }
                    } else {
                        let builder = configure_conn_builder(
                            Builder::new(TokioExecutor::new()),
                            &server_config,
                        );
                        let conn = builder.serve_connection_with_upgrades(io, hyper_service);
                        let mut conn = std::pin::pin!(conn);
                        let result = tokio::select! {
                            result = conn.as_mut() => result,
                            _ = conn_shutdown.changed() => {
                                conn.as_mut().graceful_shutdown();
                                conn.await
                            }
                        };
                        if let Err(e) = result {
                            tracing::debug!("Connection error: {}", e);
                        }
                    }
                });
                // Reap completed connection tasks so their JoinHandles
                // don't accumulate in the JoinSet until shutdown.
                while connections.try_join_next().is_some() {}
                // Expose the retained connection-task count (in-flight
                // only, after the reap above) to a test / operator.
                if let Some(c) = &connection_tasks {
                    c.store(connections.len(), std::sync::atomic::Ordering::Relaxed);
                }
            }
            _ = &mut shutdown_rx => {
                // Publish before draining: every connection task spawned by an
                // accept that raced this signal is already subscribed.
                shutdown_watch_tx.send_replace(true);
                info!(
                    "TCP server received shutdown signal; draining {} connection(s)",
                    connections.len()
                );
                while connections.join_next().await.is_some() {}
                break;
            }
        }
    }
    Ok(())
}

/// Classify an accept() error — transient resource errors (fd
/// exhaustion EMFILE/ENFILE, interrupted call EINTR, aborted handshake
/// ECONNABORTED) must be retried, not fatal: fd exhaustion hits exactly
/// when the service is busiest, and axum-server / tonic already tolerate
/// it on the TCP paths (50ms backoff / continue). Anything else is fatal.
fn is_transient_accept_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::Interrupted | std::io::ErrorKind::ConnectionAborted
    ) || matches!(
        e.raw_os_error(),
        Some(libc::EMFILE) | Some(libc::ENFILE) | Some(libc::ENOBUFS) | Some(libc::ENOMEM)
    )
}

/// The UDS accept loop, generic over the accept source and the
/// connection handler so tests can inject error sequences without a
/// failpoint. Transient accept errors sleep 50ms and retry (axum-server
/// parity); fatal errors end the loop.
///
/// `handle_conn` returns the connection's future, which the loop spawns into
/// a JoinSet — on shutdown the loop drains in-flight connections before
/// returning (serve_tcp parity). Without the drain, a shutdown would return
/// immediately and the server-wide teardown would stop workers underneath
/// still-running connections (and abort the shutdown stream closer early).
#[cfg(unix)]
async fn accept_loop<A, Fut, H, CFut>(
    mut next_accept: A,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    mut handle_conn: H,
) -> Result<(), AppError>
where
    A: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::io::Result<tokio::net::UnixStream>>,
    H: FnMut(tokio::net::UnixStream, tokio::sync::watch::Receiver<bool>) -> CFut,
    CFut: std::future::Future<Output = ()> + Send + 'static,
{
    let mut connections = tokio::task::JoinSet::new();
    // Per-connection shutdown fan-out — same contract as serve_tcp: subscribe
    // before spawning, publish before draining, so a connection accepted in
    // the same select round as the signal still observes it.
    let (shutdown_watch_tx, shutdown_watch_rx) = tokio::sync::watch::channel(false);
    loop {
        tokio::select! {
            result = next_accept() => {
                match result {
                    Ok(stream) => {
                        connections.spawn(handle_conn(stream, shutdown_watch_rx.clone()));
                        // Parity with serve_tcp: reap completed connection
                        // tasks so their JoinHandles don't accumulate.
                        while connections.try_join_next().is_some() {}
                    }
                    Err(e) if is_transient_accept_error(&e) => {
                        tracing::warn!(error = %e, "transient accept error; retrying");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    Err(e) => return Err(AppError::Io(e)),
                }
            }
            _ = &mut shutdown_rx => {
                shutdown_watch_tx.send_replace(true);
                info!(
                    "Unix socket server received shutdown signal; draining {} connection(s)",
                    connections.len()
                );
                while connections.join_next().await.is_some() {}
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod shutdown_tests;
#[cfg(test)]
mod tests;

/// Regression lock (middleware ordering invariant): the production stack
/// is mounted, outside → inside, as cors → admission → draining_gate (see the
/// assembly above), so admission/draining 503 short-circuit responses **pass
/// through cors_middleware** — CORS must attach ACAO on error responses too
/// (browsers need it), letting the browser read the status and Retry-After on an
/// overload/draining 503; the preflight 204 short-circuits inside CORS and never
/// occupies an admission slot. The tests below replicate the minimal stack in
/// production order to verify this invariant.
#[cfg(test)]
mod audit_mw_order_tests;
