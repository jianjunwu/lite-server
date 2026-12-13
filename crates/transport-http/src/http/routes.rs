//! HTTP route assembly.
//!
//! Route ownership is split in two:
//!
//! - The management plane is static in [`create_routes`]: health probes
//!   (`/health`, `/livez`, `/readyz`, `/startupz`), `/info`, `/metrics`,
//!   KServe server metadata (`/v2`, `/v2/health/*`), and the model admin
//!   surface (load/unload/repository/config/files/routing). These are not
//!   codec concerns.
//! - The inference data plane is declared by the codecs in the app-owned
//!   registry (`AppState::protocols`) and mounted by `protocol::mount`:
//!   codec-kserve owns the KServe V2 dataplane paths (`infer`, `generate`,
//!   `generate_stream`), codec-native owns the LiteServer streaming surfaces
//!   (`events`, `stream`, `decoupled`, `decoupled-stream`, `bidi`), and
//!   codec-openai owns `/v1/*`. Codecs stay transport-neutral; this module's
//!   handler table (`route_handler_table`) resolves each `RouteHandler`
//!   key to the axum handler and applies the `features.*` mount gates.

use crate::access_control::access_log_target;
use crate::config::FeaturesConfig;
use crate::http::handlers::*;
use crate::http::state::AppState;
use crate::protocol::{method_router, RouteBuilder, RouteHandler, RouteHandlerTable};
use axum::{
    extract::{Request, State},
    middleware::Next,
    response::Response,
    routing::{delete, get, post, put},
    Router,
};
use std::sync::Arc;
use std::time::Instant;
use tracing::info;

/// Per-model access log (policies.request_log): logs method, path, status and
/// elapsed time for inference-path requests — including rejections, mirroring
/// the retired Python LogRequests callback.
async fn access_log_middleware(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    let Some((model, version)) = access_log_target(request.uri().path()) else {
        return next.run(request).await;
    };
    let resolved = match version {
        Some(v) => Some(v.to_string()),
        None => state.registry.active_version(model),
    };
    let enabled = resolved
        .as_deref()
        .and_then(|v| state.registry.get(model, Some(v)))
        .map(|mv| mv.policies.request_log.is_some())
        .unwrap_or(false);
    if !enabled {
        return next.run(request).await;
    }
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let model = model.to_string();
    // Log the cleansed client_ip (the rate-limit key source)
    // alongside the raw XFF (truncated) so a mis-attributed limit / forged-XFF
    // attempt is traceable back to its origin hop.
    let client_ip = request
        .extensions()
        .get::<crate::request_context::RequestContext>()
        .map(|cx| cx.client_ip.clone())
        .unwrap_or_default();
    let raw_xff = request
        .headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().chars().take(64).collect::<String>());
    // Correlation ids live in the request extensions (filled by the outer
    // observability/context stack). The trace id is only present when OTel is
    // enabled; empty otherwise, so shippers never see a bogus all-zero id.
    let (request_id, trace_id) = request
        .extensions()
        .get::<crate::request_context::RequestContext>()
        .map(|cx| {
            (
                cx.request_id.as_str().to_string(),
                crate::telemetry::trace_id_str(&cx.trace_cx),
            )
        })
        .unwrap_or_default();
    let version = resolved.clone().unwrap_or_default();
    let route = crate::access_control::route_template(&path);
    let start = Instant::now();
    let response = next.run(request).await;
    info!(
        model = %model,
        version = %version,
        request_id = %request_id,
        trace_id = %trace_id,
        route,
        method = %method,
        path = %path,
        status = response.status().as_u16(),
        client_ip = %client_ip,
        xff = ?raw_xff,
        elapsed_ms = start.elapsed().as_millis() as u64,
        "access"
    );
    response
}

pub fn create_routes(shared: Arc<AppState>) -> Router {
    let mut router = Router::new();

    // Built-in health probes — fixed HTTP-layer endpoints, not
    // overridable by @route declarations.
    router = router
        .route("/health", get(health_handler))
        .route("/livez", get(livez_handler))
        .route("/readyz", get(readyz_handler))
        .route("/startupz", get(startupz_handler));

    router = router
        // Info
        .route("/info", get(info_handler))
        // Metrics
        .route("/metrics", get(metrics_handler))
        // KServe V2 admin surface: server metadata / health aliases / canonical-
        // shape model metadata / bare load alias. Before these were registered
        // the paths fell through to route_fallback (404); registering them
        // changes that behavior — a regression test locks it down.
        .route("/v2", get(v2_server_metadata_handler))
        .route("/v2/health/live", get(livez_handler))
        .route("/v2/health/ready", get(readyz_handler))
        .route("/v2/models/{model_name}", get(model_metadata_handler).delete(delete_model_handler))
        .route("/v2/models/{model_name}/versions/{version}", get(model_metadata_version_handler))
        // Admin: list models
        .route("/v2/models", get(list_models_handler))
        // Admin: list versions
        .route("/v2/models/{model_name}/versions", get(list_versions_handler))
        // Admin: model ready check
        .route("/v2/models/{model_name}/ready", get(model_ready_handler))
        .route("/v2/models/{model_name}/versions/{version}/ready", get(model_ready_version_handler))
        // Admin: model health (per-worker status)
        .route("/v2/models/{model_name}/health", get(model_health_handler))
        .route("/v2/models/{model_name}/versions/{version}/health", get(model_health_version_handler))
        // Admin: bounded worker stderr tail (Python and Rust-native workers
        // share the engine's stderr capture).
        .route("/v2/models/{model_name}/versions/{version}/logs", get(model_version_logs_handler))
        // Admin: Triton model statistics (all loaded versions / one version).
        // `stats` is a reserved built-in segment: a same-named custom @route
        // is shadowed, exactly like the built-in dataplane tails.
        .route("/v2/models/{model_name}/stats", get(model_stats_handler))
        .route("/v2/models/{model_name}/versions/{version}/stats", get(model_stats_version_handler))
        // Admin: repository index
        .route("/v2/repository/index", post(repository_index_handler))
        // Admin: config↔disk drift report (read-only)
        .route("/v2/repository/drift", get(repository_drift_handler))
        // Admin: load (bare aliases the active version; the old silent default
        // of version 1 was replaced by alias resolution to the active version
        // and is not restored)
        .route("/v2/repository/models/{model_name}/load", post(bare_load_model_handler))
        .route("/v2/repository/models/{model_name}/versions/{version}/load", post(load_model_handler))
        // Admin: unload (bare = active version; versioned = explicit)
        .route("/v2/repository/models/{model_name}/unload", post(unload_model_handler))
        .route("/v2/repository/models/{model_name}/versions/{version}/unload", post(unload_version_handler))
        // Admin: reload (bare = active version; versioned = explicit)
        .route("/v2/models/{model_name}/reload", post(reload_model_handler))
        .route("/v2/models/{model_name}/versions/{version}/reload", post(reload_version_handler))
        // Admin: upload/download/list files
        // Artifact uploads are gated by `server.max_upload_bytes`
        // (default None = unlimited), NOT by the inference body cap —
        // axum's Multipart consumes DefaultBodyLimit, so the upload
        // routes opt out explicitly (fields stream to staging, RAM is
        // bounded without the body limit).
        .route("/v2/repository/models/{model_name}/versions/{version}/upload",
            post(upload_model_handler).route_layer(axum::extract::DefaultBodyLimit::disable()))
        .route("/v2/repository/models/{model_name}/versions/{version}/download", get(download_model_handler))
        .route("/v2/repository/models/{model_name}/versions/{version}/files", get(list_files_handler))
        // Admin: resumable chunked upload sessions (>1GiB files). Chunk PUT
        // bodies stream to disk like the multipart upload — the global body
        // cap is disabled on that route only (the handler enforces the
        // per-chunk size itself); session control messages stay JSON-small.
        .route("/v2/repository/models/{model_name}/versions/{version}/upload-sessions",
            post(create_upload_session))
        .route("/v2/repository/models/{model_name}/versions/{version}/upload-sessions/{session_id}",
            get(get_upload_session).delete(delete_upload_session))
        .route("/v2/repository/models/{model_name}/versions/{version}/upload-sessions/{session_id}/complete",
            post(complete_upload_session))
        .route("/v2/repository/models/{model_name}/versions/{version}/upload-sessions/{session_id}/files/{file_index}/chunks/{chunk_index}",
            put(put_session_chunk).route_layer(axum::extract::DefaultBodyLimit::disable()))
        // Admin: model-level upload (.lma only — version from manifest)
        .route("/v2/repository/models/{model_name}/upload",
            post(upload_model_package_handler).route_layer(axum::extract::DefaultBodyLimit::disable()))
        // Admin: model-level download (bare = active version)
        .route("/v2/repository/models/{model_name}/download", get(download_model_package_handler))
        // Admin: delete version
        .route("/v2/models/{model_name}/versions/{version}", delete(delete_version_handler))
        // Admin: batch retire — same path as list versions, DELETE method
        .route("/v2/models/{model_name}/versions", delete(delete_versions_handler))
        // Admin: activate version
        .route("/v2/models/{model_name}/versions/{version}/activate", post(activate_version_handler))
        // Admin: model version config read and merge-patch write
        .route("/v2/models/{model_name}/versions/{version}/config",
            get(model_version_config_handler).patch(model_version_config_patch_handler))
        // Admin: unversioned config read resolves the ACTIVE version — a
        // deliberate deviation from Triton's highest-numbered rule
        // (docs/protocol.md ④). `config` is a reserved built-in tail: a
        // same-named custom @route is shadowed, as on the versioned path.
        // No unversioned PATCH — writes name their version explicitly.
        .route("/v2/models/{model_name}/config", get(model_config_active_handler))
        // Admin: effective server config read with source labels. No
        // model segment → access_log_target None → classify_http_path Admin
        // (fail-closed to loopback when access_control is unconfigured).
        .route("/v2/server/config", get(server_config_handler))
        // Admin: Triton runtime logging control (Rust core filters only;
        // runtime-only, never persisted). Same Admin classification, so the
        // fail-closed default and the cross-site CSRF guard apply.
        .route("/v2/logging", get(logging_get_handler).post(logging_post_handler))
        // Admin: weighted/canary routing weights
        .route("/v2/models/{model_name}/routing", put(set_routing_handler));

    // The inference data plane (infer/generate, SSE/WS/h2 streaming, /v1/*)
    // is NOT static here: the codecs declare it and `protocol::mount` below
    // mounts it through `route_handler_table` (preflight is handled by
    // cors_middleware, no per-route .options()).

    // Feature-gated routes: mounted only when their toggle is on, so a disabled
    // feature 404s at the router. Handlers are untouched — tests that build
    // their own Router against a handler keep working regardless of the toggle.
    let features = &shared.config.features;
    if features.timeline {
        router = router
            .route("/metrics/timeline", get(timeline_handler))
            .route(
                "/metrics/timeline/{model_name}",
                get(timeline_model_handler),
            )
            .route(
                "/metrics/timeline/{model_name}/versions/{version}",
                get(timeline_model_version_handler),
            );
    }
    if features.alerts {
        router = router.route("/metrics/alerts", get(alerts_handler));
    }
    if features.accelerator_metrics {
        router = router.route("/metrics/accelerator", get(accelerator_handler));
    }
    if features.version_compare {
        router = router.route(
            "/v2/models/{model_name}/compare",
            get(compare_versions_handler),
        );
    }
    // Custom @route dispatch is handled by the fallback handler
    // (see http::route_fallback): exact system leaves above are matched by
    // axum; any other `/v2/models/{m}/<tail>` path falls through to it and is
    // matched against the model version's declared routes. (A catch-all
    // `/{*tail}` route is rejected by matchit because `:model_name` already
    // has deeper registered children.)

    // The app-owned codec registry is the single protocol
    // registration point — codecs declare the data-plane RouteSpecs and mount
    // resolves each RouteHandler key in the transport handler table (missing
    // key = startup error; a feature-gated entry stays unmounted). Must run
    // before with_state — the router is still stateless here.
    router = crate::protocol::mount(
        router,
        &shared.protocols,
        &route_handler_table(&shared.config.features),
    );

    // Standardized error bodies for unmatched routes (404) and
    // unmatched methods (405) — axum defaults are empty/plain-text.
    router = router
        .fallback(crate::http::route_fallback)
        .method_not_allowed_fallback(crate::http::method_not_allowed_fallback);

    // Panic containment: every unary route — static admin
    // plane, codec data plane, and the custom-route fallback — renders a
    // panicking handler as the canonical 500 instead of dropping the
    // connection. Streaming routes are excluded inside the layer (their
    // bodies own containment); see http::panic_guard. Mounted inside
    // access_log so a contained 500 is still logged, and inside the outer
    // observability stack so it carries x-request-id.
    let router = crate::http::panic_guard::with_unary_panic_containment(router);
    router
        .layer(axum::middleware::from_fn_with_state(
            shared.clone(),
            access_log_middleware,
        ))
        .with_state(shared)
}

/// Transport handler table for the codec-declared data plane: each
/// `RouteHandler` key a codec may name resolves to its axum handler. A `None`
/// entry keeps the route unmounted under the active feature set (same gates
/// the static table applied before the codec mount); the openai_compact.auth
/// gate stays inside the `/v1` handlers, so it needs no table entry.
fn route_handler_table(features: &FeaturesConfig) -> RouteHandlerTable<Arc<AppState>> {
    /// `Some(builder)` when the feature gate is on, `None` (mounted: never)
    /// when it is off — the codec still declares the route; the transport
    /// decides whether the active config serves it.
    fn gated(
        on: bool,
        builder: RouteBuilder<Arc<AppState>>,
    ) -> Option<RouteBuilder<Arc<AppState>>> {
        on.then_some(builder)
    }

    let mut table = RouteHandlerTable::new();
    // KServe V2 dataplane (unary) — always mounted.
    table.insert(
        RouteHandler::Infer,
        Some(|m| method_router(m, infer_handler)),
    );
    table.insert(
        RouteHandler::InferVersion,
        Some(|m| method_router(m, infer_version_handler)),
    );
    table.insert(
        RouteHandler::Generate,
        Some(|m| method_router(m, generate_handler)),
    );
    table.insert(
        RouteHandler::GenerateVersion,
        Some(|m| method_router(m, generate_version_handler)),
    );
    // `streaming` is the master switch for the streaming transports; each
    // transport also has its own toggle, so e.g. sse=false unmounts SSE while
    // WS keeps flowing (as long as streaming + websocket_streaming are on).
    let sse = features.streaming && features.sse;
    table.insert(
        RouteHandler::GenerateStream,
        gated(sse, |m| method_router(m, generate_stream_handler)),
    );
    table.insert(
        RouteHandler::GenerateStreamVersion,
        gated(sse, |m| method_router(m, generate_stream_version_handler)),
    );
    table.insert(
        RouteHandler::SseInfer,
        gated(sse, |m| method_router(m, sse_infer_handler)),
    );
    table.insert(
        RouteHandler::SseInferVersion,
        gated(sse, |m| method_router(m, sse_infer_version_handler)),
    );
    let sse_decoupled = sse && features.decoupled;
    table.insert(
        RouteHandler::SseDecoupled,
        gated(sse_decoupled, |m| method_router(m, sse_decoupled_handler)),
    );
    table.insert(
        RouteHandler::SseDecoupledVersion,
        gated(sse_decoupled, |m| {
            method_router(m, sse_decoupled_version_handler)
        }),
    );
    let ws = features.streaming && features.websocket_streaming;
    table.insert(
        RouteHandler::WsStream,
        gated(ws, |m| method_router(m, ws_stream_handler)),
    );
    table.insert(
        RouteHandler::WsStreamVersion,
        gated(ws, |m| method_router(m, ws_stream_version_handler)),
    );
    let ws_decoupled = ws && features.decoupled;
    table.insert(
        RouteHandler::WsDecoupled,
        gated(ws_decoupled, |m| method_router(m, ws_decoupled_handler)),
    );
    table.insert(
        RouteHandler::WsDecoupledVersion,
        gated(ws_decoupled, |m| {
            method_router(m, ws_decoupled_version_handler)
        }),
    );
    // h2 bidi endpoints — gated on streaming + http_bidi (default true).
    let bidi = features.streaming && features.http_bidi;
    table.insert(
        RouteHandler::H2Bidi,
        gated(bidi, |m| method_router(m, h2_bidi_handler)),
    );
    table.insert(
        RouteHandler::H2BidiVersion,
        gated(bidi, |m| method_router(m, h2_bidi_version_handler)),
    );
    // OpenAI-compatible `/v1` surface — always mounted.
    table.insert(
        RouteHandler::OpenAiChatCompletions,
        Some(|m| method_router(m, openai_compact::chat_completions_handler)),
    );
    table.insert(
        RouteHandler::OpenAiCompletions,
        Some(|m| method_router(m, openai_compact::completions_handler)),
    );
    table.insert(
        RouteHandler::OpenAiEmbeddings,
        Some(|m| method_router(m, openai_compact::embeddings_handler)),
    );
    table.insert(
        RouteHandler::OpenAiModels,
        Some(|m| method_router(m, openai_compact::v1_models_handler)),
    );
    table.insert(
        RouteHandler::OpenAiModelRetrieve,
        Some(|m| method_router(m, openai_compact::v1_model_retrieve_handler)),
    );
    table
}

#[cfg(test)]
mod tests {
    use crate::access_control::access_log_target;

    use super::create_routes;
    use crate::app::AppState;
    use crate::config::Config;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use std::sync::Arc;
    use tower::ServiceExt;

    /// Minimal AppState (empty registry / no workers), mirroring
    /// `http::tests::test_state`.
    fn test_state(config: Config) -> Arc<AppState> {
        use crate::callback::CallbackRunner;
        use crate::inference_queue::InferenceQueue;
        use crate::rate_limit::RateLimiter;
        use crate::registry::ModelRegistry;
        use crate::worker::WorkerManager;
        use std::path::PathBuf;
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            PathBuf::new(),
            inference_queue.clone(),
            "info".to_string(),
            callback_runner.clone(),
        ));
        Arc::new(AppState::new(
            registry,
            worker_manager,
            inference_queue,
            config,
            PathBuf::new(),
            callback_runner,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(RateLimiter::new(1024)),
        ))
    }

    /// The full route table served by `create_routes` under default features
    /// (path with parameters filled, expected methods). The registry-mounted
    /// data plane (codec routes) and the static management plane must add up
    /// to exactly this set — the mount refactor is behavior-preserving only
    /// if nothing here changes.
    const EXPECTED_ROUTES: &[(&str, &[&str])] = &[
        // Health probes + info/metrics (static).
        ("/health", &["GET"]),
        ("/livez", &["GET"]),
        ("/readyz", &["GET"]),
        ("/startupz", &["GET"]),
        ("/info", &["GET"]),
        ("/metrics", &["GET"]),
        ("/metrics/alerts", &["GET"]),
        ("/metrics/accelerator", &["GET"]),
        // KServe server metadata + health aliases (static).
        ("/v2", &["GET"]),
        ("/v2/health/live", &["GET"]),
        ("/v2/health/ready", &["GET"]),
        // Model admin (static).
        ("/v2/models", &["GET"]),
        ("/v2/models/m", &["GET", "DELETE"]),
        ("/v2/models/m/versions", &["GET", "DELETE"]),
        ("/v2/models/m/versions/1", &["GET", "DELETE"]),
        ("/v2/models/m/ready", &["GET"]),
        ("/v2/models/m/versions/1/ready", &["GET"]),
        ("/v2/models/m/health", &["GET"]),
        ("/v2/models/m/versions/1/health", &["GET"]),
        ("/v2/models/m/stats", &["GET"]),
        ("/v2/models/m/versions/1/stats", &["GET"]),
        ("/v2/models/m/reload", &["POST"]),
        ("/v2/models/m/versions/1/reload", &["POST"]),
        ("/v2/models/m/versions/1/activate", &["POST"]),
        ("/v2/models/m/versions/1/config", &["GET", "PATCH"]),
        ("/v2/models/m/config", &["GET"]),
        ("/v2/models/m/routing", &["PUT"]),
        ("/v2/server/config", &["GET"]),
        ("/v2/logging", &["GET", "POST"]),
        ("/v2/repository/index", &["POST"]),
        ("/v2/repository/drift", &["GET"]),
        ("/v2/repository/models/m/load", &["POST"]),
        ("/v2/repository/models/m/versions/1/load", &["POST"]),
        ("/v2/repository/models/m/unload", &["POST"]),
        ("/v2/repository/models/m/versions/1/unload", &["POST"]),
        ("/v2/repository/models/m/versions/1/upload", &["POST"]),
        ("/v2/repository/models/m/versions/1/download", &["GET"]),
        ("/v2/repository/models/m/versions/1/files", &["GET"]),
        (
            "/v2/repository/models/m/versions/1/upload-sessions",
            &["POST"],
        ),
        (
            "/v2/repository/models/m/versions/1/upload-sessions/s1",
            &["GET", "DELETE"],
        ),
        (
            "/v2/repository/models/m/versions/1/upload-sessions/s1/complete",
            &["POST"],
        ),
        (
            "/v2/repository/models/m/versions/1/upload-sessions/s1/files/0/chunks/0",
            &["PUT"],
        ),
        ("/v2/repository/models/m/upload", &["POST"]),
        ("/v2/repository/models/m/download", &["GET"]),
        // KServe V2 dataplane (codec-kserve).
        ("/v2/models/m/infer", &["POST"]),
        ("/v2/models/m/versions/1/infer", &["POST"]),
        ("/v2/models/m/generate", &["POST"]),
        ("/v2/models/m/versions/1/generate", &["POST"]),
        ("/v2/models/m/generate_stream", &["POST"]),
        ("/v2/models/m/versions/1/generate_stream", &["POST"]),
        // LiteServer-native streaming surfaces (codec-native).
        ("/v2/models/m/events", &["POST"]),
        ("/v2/models/m/versions/1/events", &["POST"]),
        ("/v2/models/m/decoupled", &["POST"]),
        ("/v2/models/m/versions/1/decoupled", &["POST"]),
        ("/v2/models/m/stream", &["GET"]),
        ("/v2/models/m/versions/1/stream", &["GET"]),
        ("/v2/models/m/decoupled-stream", &["GET"]),
        ("/v2/models/m/versions/1/decoupled-stream", &["GET"]),
        ("/v2/models/m/bidi", &["POST"]),
        ("/v2/models/m/versions/1/bidi", &["POST"]),
        // OpenAI-compatible surface (codec-openai).
        ("/v1/chat/completions", &["POST"]),
        ("/v1/completions", &["POST"]),
        ("/v1/embeddings", &["POST"]),
        ("/v1/models", &["GET"]),
        ("/v1/models/m", &["GET"]),
    ];

    async fn status(app: &axum::Router, method: &str, uri: &str) -> StatusCode {
        app.clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    /// Assert the served route table equals `EXPECTED_ROUTES`: every listed
    /// path exists (OPTIONS → 405, not the 404 fallback), every listed method
    /// is mounted (the method itself never yields 405), and no unlisted
    /// method is mounted (OPTIONS covers that).
    async fn assert_route_table(app: &axum::Router, expected: &[(&str, &[&str])]) {
        for (path, methods) in expected {
            assert_eq!(
                status(app, "OPTIONS", path).await,
                StatusCode::METHOD_NOT_ALLOWED,
                "path {path} must be registered"
            );
            for method in *methods {
                assert_ne!(
                    status(app, method, path).await,
                    StatusCode::METHOD_NOT_ALLOWED,
                    "{method} {path} must be mounted"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_route_table_contract_default_features() {
        let app = create_routes(test_state(Config::default()));
        assert_route_table(&app, EXPECTED_ROUTES).await;

        // The unversioned config path is read-only: writes stay on the
        // explicit versioned route, so PATCH here is the standard 405.
        assert_eq!(
            status(&app, "PATCH", "/v2/models/m/config").await,
            StatusCode::METHOD_NOT_ALLOWED,
            "no unversioned config PATCH may be mounted"
        );

        // Negative probes: unmounted paths still hit the 404 fallback.
        for (method, path) in [
            ("GET", "/nope"),
            ("GET", "/v1/nope"),
            ("GET", "/v2/models/m/nope"),
            // Default-off features stay unmounted.
            ("GET", "/metrics/timeline"),
            ("GET", "/v2/models/m/compare"),
        ] {
            assert_eq!(
                status(&app, method, path).await,
                StatusCode::NOT_FOUND,
                "{method} {path} must 404"
            );
        }
    }

    /// Feature gates survive the codec mount: `streaming=false` unmounts the
    /// streaming data plane while the unary dataplane and `/v1` stay up.
    #[tokio::test]
    async fn test_route_table_contract_streaming_gate() {
        let mut config = Config::default();
        config.features.streaming = false;
        let app = create_routes(test_state(config));

        for path in [
            "/v2/models/m/events",
            "/v2/models/m/decoupled",
            "/v2/models/m/stream",
            "/v2/models/m/decoupled-stream",
            "/v2/models/m/bidi",
            "/v2/models/m/generate_stream",
            "/v2/models/m/versions/1/events",
        ] {
            assert_eq!(
                status(&app, "OPTIONS", path).await,
                StatusCode::NOT_FOUND,
                "streaming=false must unmount {path}"
            );
        }
        for (path, method) in [
            ("/v2/models/m/infer", "POST"),
            ("/v2/models/m/generate", "POST"),
            ("/v1/chat/completions", "POST"),
            ("/v1/models", "GET"),
        ] {
            assert_eq!(
                status(&app, "OPTIONS", path).await,
                StatusCode::METHOD_NOT_ALLOWED,
                "{path} must stay mounted"
            );
            assert_ne!(
                status(&app, method, path).await,
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {path} must stay mounted"
            );
        }
    }

    #[test]
    fn test_access_log_target_inference_endpoints() {
        assert_eq!(access_log_target("/v2/models/m/infer"), Some(("m", None)));
        assert_eq!(access_log_target("/v2/models/m/events"), Some(("m", None)));
        assert_eq!(access_log_target("/v2/models/m/stream"), Some(("m", None)));
        assert_eq!(access_log_target("/v2/models/m/bidi"), Some(("m", None)));
        assert_eq!(
            access_log_target("/v2/models/m/decoupled"),
            Some(("m", None))
        );
        assert_eq!(
            access_log_target("/v2/models/m/decoupled-stream"),
            Some(("m", None))
        );
        assert_eq!(
            access_log_target("/v2/models/m/versions/2/infer"),
            Some(("m", Some("2")))
        );
        assert_eq!(
            access_log_target("/v2/models/m/versions/2/events"),
            Some(("m", Some("2")))
        );
        assert_eq!(
            access_log_target("/v2/models/m/versions/2/bidi"),
            Some(("m", Some("2")))
        );
        assert_eq!(
            access_log_target("/v2/models/m/versions/2/decoupled"),
            Some(("m", Some("2")))
        );
        assert_eq!(
            access_log_target("/v2/models/m/versions/2/decoupled-stream"),
            Some(("m", Some("2")))
        );
    }

    #[test]
    fn test_access_log_target_skips_admin_and_non_model_paths() {
        assert_eq!(access_log_target("/v2/models/m/ready"), None);
        assert_eq!(access_log_target("/v2/models/m/health"), None);
        assert_eq!(access_log_target("/v2/models/m/stats"), None);
        assert_eq!(access_log_target("/v2/models/m/versions/2/stats"), None);
        assert_eq!(access_log_target("/v2/models/m/config"), None);
        assert_eq!(access_log_target("/v2/models/m/versions/2/config"), None);
        assert_eq!(access_log_target("/v2/models/m/routing"), None);
        assert_eq!(access_log_target("/v2/models/m/versions"), None);
        assert_eq!(access_log_target("/v2/models/m/versions/2/ready"), None);
        assert_eq!(access_log_target("/v2/repository/index"), None);
        assert_eq!(access_log_target("/health"), None);
        assert_eq!(access_log_target("/v2/models/"), None);
        // Newly added routes: all admin-class, never access-logged as inference
        assert_eq!(access_log_target("/v2"), None);
        assert_eq!(access_log_target("/v2/health/live"), None);
        assert_eq!(access_log_target("/v2/health/ready"), None);
        assert_eq!(access_log_target("/v2/models/m"), None); // model metadata
        assert_eq!(access_log_target("/v2/models/m/versions/2"), None); // versioned metadata
        assert_eq!(access_log_target("/v2/repository/models/m/load"), None); // bare load
        assert_eq!(access_log_target("/v2/logging"), None);
        // generate belongs to the inference family (streaming logs like /events)
        assert_eq!(
            access_log_target("/v2/models/m/generate"),
            Some(("m", None))
        );
        assert_eq!(
            access_log_target("/v2/models/m/generate_stream"),
            Some(("m", None))
        );
        assert_eq!(
            access_log_target("/v2/models/m/versions/2/generate_stream"),
            Some(("m", Some("2")))
        );
    }

    #[test]
    fn test_access_log_target_custom_route_tails() {
        // Custom @route declarations fall through to the fallback handler;
        // they belong to the model pipeline and are logged (active version).
        assert_eq!(
            access_log_target("/v2/models/m/summarize"),
            Some(("m", None))
        );
        assert_eq!(access_log_target("/v2/models/m/a/b"), Some(("m", None)));
    }
}
