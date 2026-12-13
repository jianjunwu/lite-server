//! OpenAI-compatible `/v1` surface.
//!
//! Five endpoints: `/v1/chat/completions`, `/v1/completions`,
//! `/v1/embeddings`, `/v1/models`, and `/v1/models/{model}`. Streaming uses
//! `data: {json}` frames plus a terminal `data: [DONE]` over the shared SSE
//! pipeline. The routes are declared by codec-openai (`routes()`) and mounted
//! by `protocol::mount` through the transport handler table in
//! `http::routes`; this module owns only the handlers.
//!
//! A model that advertises the typed OpenAI surfaces is served by the
//! first-class path: the body decodes into `ChatRequest`, `CompletionRequest`,
//! or `EmbeddingRequest`, the backend returns the matching typed response, and
//! the server renders the wire shape. Every other model keeps the thin-forward
//! path where `lite_server/helpers/openai.py` builds the response inside the
//! worker.
//!
//! The dedicated `openai_compact.auth` gate is checked at each handler entry,
//! so it covers all `/v1` endpoints without leaking onto `/v2`, gRPC, custom
//! routes, or admin. It is independent of per-model `policies.auth`; when both
//! are configured they apply in addition to each other. The check lives in the
//! handlers rather than in `route_layer`: axum applies route layers only
//! to paths registered on the router at call time, so a route layer around
//! the codec-mounted routes would cover `/health` and `/v2` too.

use super::inference::run_openai_infer;
use super::{ApiBody, RequestBody};
use crate::error::AppError;
use crate::http::api_error::ProtocolError;
use crate::http::context::HttpContext;
use crate::http::state::AppState;
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    response::{Json, Response},
};
use serde_json::{json, Value};
use std::sync::Arc;

/// The `/v1` gate (`openai_compact.auth`), called at every handler entry.
///
/// Unconfigured means passthrough. A failure renders as the OpenAI 401 shape
/// through the protocol layer; the message distinguishes a missing header from
/// a wrong key without echoing the secret.
fn check_openai_gate(state: &AppState, headers: &HeaderMap) -> Result<(), AppError> {
    let Some(gate) = state.openai_auth.as_ref() else {
        return Ok(());
    };
    if gate.check(|name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(String::from)
    }) {
        return Ok(());
    }
    let missing = headers
        .get(gate.header_name())
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().is_empty())
        .unwrap_or(true);
    Err(AppError::Unauthorized(if missing {
        format!("missing API key (header: {})", gate.header_name())
    } else {
        format!("invalid API key (header: {})", gate.header_name())
    }))
}

/// Minimal body parse: only `model`/`stream` are needed for routing and
/// branch selection. A missing or non-string model is a 400 in the OpenAI
/// shape.
#[derive(Debug)]
struct OpenAiRoute {
    model: String,
    stream: bool,
}

pub(crate) fn json_body_bytes(body: &RequestBody) -> Result<&[u8], AppError> {
    match body {
        RequestBody::Json(bytes) => Ok(bytes.as_ref()),
        RequestBody::TritonBinary {
            body,
            json_head_len,
        } => Ok(&body[..*json_head_len]),
        RequestBody::Raw(..) => Err(AppError::InvalidRequestBody(
            "OpenAI endpoints require a JSON body".to_string(),
        )),
    }
}

fn parse_route(body: &RequestBody) -> Result<OpenAiRoute, AppError> {
    let bytes = json_body_bytes(body)?;
    let Ok(v) = serde_json::from_slice::<Value>(bytes) else {
        return Err(AppError::InvalidRequestBody(
            "request body is not valid JSON".to_string(),
        ));
    };
    let model = v
        .get("model")
        .and_then(|m| m.as_str())
        .map(String::from)
        .ok_or_else(|| AppError::InvalidRequestBody("missing required field: model".to_string()))?;
    // A present-but-non-boolean `stream` is a client error (400), not a
    // silent downgrade to unary.
    let stream = match v.get("stream") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => {
            return Err(AppError::InvalidRequestBody(
                "field 'stream' must be a boolean".to_string(),
            ));
        }
    };
    Ok(OpenAiRoute { model, stream })
}

/// Re-render one codec validation error through the OpenAI wire shape.
///
/// `CanonicalError` is the codec's protocol-neutral form; the transport
/// boundary only carries `AppError`, so the fields are copied across without
/// flattening `param`/`code` (SDKs surface them to the caller).
pub(crate) fn validation_app_error(error: crate::protocol::CanonicalError) -> AppError {
    AppError::ModelError(Box::new(crate::error::ModelErrorData {
        status_code: error.status().as_u16(),
        error_type: error.error_type().to_string(),
        detail: error.message().to_string(),
        code: error.code().map(str::to_string),
        param: error.param().map(str::to_string),
        headers: error.headers().cloned(),
    }))
}

fn validation_error(error: crate::protocol::CanonicalError) -> ProtocolError {
    ProtocolError {
        error: validation_app_error(error),
        protocol: crate::protocol::ApiProtocol::OpenaiCompact,
    }
}

fn capabilities_for(state: &AppState, model: &str) -> Option<crate::domain::CapabilitySet> {
    crate::application::infer_use_case::InferUseCase::new(state.inference_deps())
        .active_capabilities(model)
}

/// Whether the active version serves the first-class typed chat surface.
fn advertises_chat(state: &AppState, model: &str) -> bool {
    capabilities_for(state, model).is_some_and(|capabilities| capabilities.openai.chat)
}

fn advertises_completions(state: &AppState, model: &str) -> bool {
    capabilities_for(state, model).is_some_and(|capabilities| capabilities.openai.completions)
}

fn advertises_embeddings(state: &AppState, model: &str) -> bool {
    capabilities_for(state, model).is_some_and(|capabilities| capabilities.openai.embeddings)
}

/// Authenticate a typed request before validation so a probe cannot use
/// validation errors to learn that a model exists.
fn authenticate(state: &AppState, model: &str, headers: &HeaderMap) -> Result<(), ProtocolError> {
    let auth = crate::application::infer_use_case::InferUseCase::new(state.inference_deps())
        .active_auth_policy(model);
    super::enforce_auth(auth.as_ref(), headers).map_err(|error| ProtocolError {
        error,
        protocol: crate::protocol::ApiProtocol::OpenaiCompact,
    })?;
    Ok(())
}

fn openai_protocol_error(error: AppError) -> ProtocolError {
    ProtocolError {
        error,
        protocol: crate::protocol::ApiProtocol::OpenaiCompact,
    }
}

/// `/v1/chat/completions` entry point.
///
/// A model that advertises `openai.chat` owns the typed path: the body is
/// validated here, before the legacy forwarder would hand it to a worker, so
/// malformed requests fail with the OpenAI error envelope. Authentication runs
/// first so an unauthenticated probe cannot use validation errors to learn
/// that a model exists. Every other model keeps the unchanged legacy path.
///
/// # Errors
/// Returns `ProtocolError` (OpenAI envelope) when the compact gate rejects
/// the request, the body is not valid JSON or fails chat validation, model
/// authentication fails, or the downstream infer/stream execution fails.
pub async fn chat_completions_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    cx: HttpContext,
    slot: crate::admission::AdmissionSlot,
    ApiBody(body): ApiBody,
) -> Result<Response, ProtocolError> {
    check_openai_gate(&state, &headers).map_err(openai_protocol_error)?;
    let route = parse_route(&body).map_err(openai_protocol_error)?;
    if advertises_chat(&state, &route.model) {
        authenticate(&state, &route.model, &headers)?;
        let bytes = json_body_bytes(&body).map_err(openai_protocol_error)?;
        let request =
            crate::protocol::openai_codec::parse_chat_request(bytes).map_err(validation_error)?;
        if request.stream {
            return crate::http::handlers::stream::openai_stream_entry(
                &state,
                &route.model,
                crate::application::ir::OpenAiEndpoint::ChatCompletions,
                headers,
                body,
                cx,
                slot,
            )
            .await
            .map_err(openai_protocol_error);
        }
        return run_openai_infer(
            state,
            crate::application::ir::OpenAiEndpoint::ChatCompletions,
            route.model,
            headers,
            body,
            cx,
        )
        .await;
    }
    forward_legacy(
        state,
        route,
        crate::application::ir::OpenAiEndpoint::ChatCompletions,
        headers,
        body,
        cx,
        slot,
    )
    .await
}

/// `/v1/completions` entry point.
///
/// # Errors
/// Same conditions as [`chat_completions_handler`], with completion request
/// validation in place of chat validation.
pub async fn completions_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    cx: HttpContext,
    slot: crate::admission::AdmissionSlot,
    ApiBody(body): ApiBody,
) -> Result<Response, ProtocolError> {
    check_openai_gate(&state, &headers).map_err(openai_protocol_error)?;
    let route = parse_route(&body).map_err(openai_protocol_error)?;
    if advertises_completions(&state, &route.model) {
        authenticate(&state, &route.model, &headers)?;
        let bytes = json_body_bytes(&body).map_err(openai_protocol_error)?;
        let request = crate::protocol::openai_codec::parse_completion_request(bytes)
            .map_err(validation_error)?;
        if request.stream {
            return crate::http::handlers::stream::openai_stream_entry(
                &state,
                &route.model,
                crate::application::ir::OpenAiEndpoint::Completions,
                headers,
                body,
                cx,
                slot,
            )
            .await
            .map_err(openai_protocol_error);
        }
        return run_openai_infer(
            state,
            crate::application::ir::OpenAiEndpoint::Completions,
            route.model,
            headers,
            body,
            cx,
        )
        .await;
    }
    forward_legacy(
        state,
        route,
        crate::application::ir::OpenAiEndpoint::Completions,
        headers,
        body,
        cx,
        slot,
    )
    .await
}

/// `/v1/embeddings` entry point.
///
/// # Errors
/// Same conditions as [`chat_completions_handler`], plus
/// `AppError::InvalidRequestBody` when a streaming embeddings request is
/// made (embeddings are unary-only).
pub async fn embeddings_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    cx: HttpContext,
    slot: crate::admission::AdmissionSlot,
    ApiBody(body): ApiBody,
) -> Result<Response, ProtocolError> {
    check_openai_gate(&state, &headers).map_err(openai_protocol_error)?;
    let route = parse_route(&body).map_err(openai_protocol_error)?;
    if advertises_embeddings(&state, &route.model) {
        authenticate(&state, &route.model, &headers)?;
        if route.stream {
            return Err(openai_protocol_error(AppError::InvalidRequestBody(
                "embeddings do not support streaming".to_string(),
            )));
        }
        let bytes = json_body_bytes(&body).map_err(openai_protocol_error)?;
        crate::protocol::openai_codec::parse_embedding_request(bytes).map_err(validation_error)?;
        return run_openai_infer(
            state,
            crate::application::ir::OpenAiEndpoint::Embeddings,
            route.model,
            headers,
            body,
            cx,
        )
        .await;
    }
    forward_legacy(
        state,
        route,
        crate::application::ir::OpenAiEndpoint::Embeddings,
        headers,
        body,
        cx,
        slot,
    )
    .await
}

/// Legacy thin-forward path (models that do not advertise the typed surface).
async fn forward_legacy(
    state: Arc<AppState>,
    route: OpenAiRoute,
    endpoint: crate::application::ir::OpenAiEndpoint,
    headers: HeaderMap,
    body: RequestBody,
    cx: HttpContext,
    slot: crate::admission::AdmissionSlot,
) -> Result<Response, ProtocolError> {
    let protocol = crate::protocol::ApiProtocol::OpenaiCompact;
    if route.stream {
        crate::http::handlers::stream::openai_stream_entry(
            &state,
            &route.model,
            endpoint,
            headers,
            body,
            cx,
            slot,
        )
        .await
        .map_err(|error| ProtocolError { error, protocol })
    } else {
        // A legacy model still takes the thin-forward path inside `do_infer`
        // (the typed payload is built but the raw body is forwarded), but the
        // envelope must carry the OpenAI endpoint path: the codec selects the
        // request shape from it, and `/predict` is not an OpenAI endpoint.
        run_openai_infer(state, endpoint, route.model, headers, body, cx).await
    }
}

/// `/v1/models` returns the loaded model list in the OpenAI list shape.
///
/// # Errors
/// Returns `ProtocolError` when the compact-endpoint gate rejects the
/// request (feature disabled or gate auth failure).
pub async fn v1_models_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, ProtocolError> {
    let protocol = crate::protocol::ApiProtocol::OpenaiCompact;
    check_openai_gate(&state, &headers).map_err(|error| ProtocolError { error, protocol })?;
    let models: Vec<Value> = state
        .admin()
        .openai_model_summaries()
        .into_iter()
        .map(|entry| {
            json!({
                "id": entry.name,
                "object": "model",
                "created": entry.created,
                "owned_by": "lite-server",
                "version": entry.version,
                "metadata": {
                    "backend": entry.backend,
                    "capabilities": entry.capabilities,
                },
            })
        })
        .collect();
    Ok(Json(json!({"object": "list", "data": models})))
}

/// One model object; a missing model returns the OpenAI 404 shape through the
/// protocol layer.
///
/// # Errors
/// Returns `ProtocolError` when the compact-endpoint gate rejects the
/// request, when the model name is invalid, or `AppError::ModelNotFound`
/// when no loaded model matches.
pub async fn v1_model_retrieve_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(model): Path<String>,
) -> Result<Json<Value>, ProtocolError> {
    let protocol = crate::protocol::ApiProtocol::OpenaiCompact;
    check_openai_gate(&state, &headers).map_err(|error| ProtocolError { error, protocol })?;
    crate::validation::model_id(&model).map_err(|error| ProtocolError { error, protocol })?;
    let Some(detail) = state.admin().openai_model_detail(&model) else {
        return Err(ProtocolError {
            error: AppError::ModelNotFound(model),
            protocol,
        });
    };
    Ok(Json(json!({
        "id": detail.name,
        "object": "model",
        "created": detail.created,
        "owned_by": "lite-server",
        "versions": detail.versions,
        "metadata": {
            "backend": detail.backend,
            "capabilities": detail.capabilities,
        },
    })))
}

#[cfg(test)]
mod audit_tests {
    //! Protocol-compatibility regression tests. Each test pinned a defect
    //! that has since been fixed; keeping them green locks the behavior.
    //! Tests only — the implementation lives in the parent module.
    use super::*;
    use crate::access_control::OpenaiAuthGate;
    use crate::callback::CallbackRunner;
    use crate::config::{AuthPolicy, Config, ModelConfig};
    use crate::inference_queue::InferenceQueue;
    use crate::proto::liteserver as pb;
    use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use axum::body::Body;
    use axum::http::Request;
    use prost::Message;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tower::ServiceExt;

    fn make_state() -> Arc<AppState> {
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let cb = Arc::new(CallbackRunner::new());
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::path::PathBuf::new(),
            queue.clone(),
            "warn".to_string(),
            cb.clone(),
        ));
        Arc::new(AppState::new(
            registry,
            wm,
            queue,
            Config::default(),
            std::path::PathBuf::new(),
            cb,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ))
    }

    /// Register a ready + active model with one worker (no ZMQ client):
    /// auth/validation tests must be rejected before the worker layer.
    fn register_ready(state: &AppState, model: &str, cfg: ModelConfig) {
        state
            .registry
            .register(
                model,
                "1",
                cfg,
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        state.registry.mark_ready(model, "1").unwrap();
        // open_worker_stream requires at least one worker.
        state
            .registry
            .set_workers(
                model,
                "1",
                vec![WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: String::new(),
                    pid: None,
                    status: WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();
        assert!(state.registry.activate_version(model, "1").unwrap());
    }

    fn v1_router(state: Arc<AppState>) -> axum::Router {
        // Mirrors the codec-openai route declarations mounted in production
        // by `protocol::mount` (tests build the router directly).
        axum::Router::new()
            .route(
                "/v1/chat/completions",
                axum::routing::post(chat_completions_handler),
            )
            .route("/v1/completions", axum::routing::post(completions_handler))
            .route("/v1/embeddings", axum::routing::post(embeddings_handler))
            .route("/v1/models", axum::routing::get(v1_models_handler))
            .route(
                "/v1/models/{model}",
                axum::routing::get(v1_model_retrieve_handler),
            )
            .with_state(state)
    }

    /// A non-boolean `stream` field must be rejected 400 — previously
    /// `as_bool().unwrap_or(false)` silently downgraded it to a unary call.
    #[test]
    fn parse_route_rejects_non_boolean_stream() {
        let body = |s: &str| RequestBody::Json(bytes::Bytes::from(s.to_string()));

        let err = parse_route(&body(r#"{"model":"m","stream":"yes"}"#)).unwrap_err();
        assert!(
            matches!(err, AppError::InvalidRequestBody(_)),
            "string stream must be 400, got {err:?}"
        );
        let err = parse_route(&body(r#"{"model":"m","stream":1}"#)).unwrap_err();
        assert!(
            matches!(err, AppError::InvalidRequestBody(_)),
            "numeric stream must be 400, got {err:?}"
        );

        // Absent and explicit booleans keep working.
        assert!(!parse_route(&body(r#"{"model":"m"}"#)).unwrap().stream);
        assert!(
            parse_route(&body(r#"{"model":"m","stream":true}"#))
                .unwrap()
                .stream
        );
        assert!(
            !parse_route(&body(r#"{"model":"m","stream":false}"#))
                .unwrap()
                .stream
        );
    }

    /// `oneshot` consumes the router, which owns the only state reference.
    /// Streaming tests must keep an `AppState` handle alive until the test
    /// ends; otherwise the ZMQ client drops with the state, the actor stops,
    /// and frames never arrive.
    fn v1_router_keep(state: &Arc<AppState>) -> axum::Router {
        v1_router(state.clone())
    }

    fn chat_req(model: &str, stream: bool) -> Request<Body> {
        Request::builder()
            .uri("/v1/chat/completions")
            .method("POST")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"model":"{model}","messages":[{{"role":"user","content":"hi"}}],"stream":{stream}}}"#
            )))
            .unwrap()
    }

    fn ipc_endpoint(tag: &str) -> String {
        #[cfg(unix)]
        {
            format!(
                "ipc://{}",
                std::env::temp_dir()
                    .join(format!("audit-oai-{}-{}.sock", tag, std::process::id()))
                    .display()
            )
        }
        #[cfg(not(unix))]
        {
            format!("tcp://127.0.0.1:{}", 38000 + std::process::id() % 1000)
        }
    }

    /// The `/v1` streaming branch must enforce per-model auth exactly like the
    /// unary path (which reaches `enforce_auth` through `do_infer`).
    #[tokio::test]
    async fn test_audit_v1_stream_bypasses_per_model_auth() {
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        // `register` does not carry policies; configure auth separately.
        state.registry.set_policies(
            "m",
            "1",
            Some(crate::config::ModelPolicies {
                auth: Some(AuthPolicy {
                    header: "x-api-key".to_string(),
                    keys: vec!["secret".to_string()],
                }),
                ..Default::default()
            }),
        );
        let app = v1_router(state);
        let resp = app.oneshot(chat_req("m", true)).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::UNAUTHORIZED,
            "stream:true must enforce policies.auth like unary (missing key → 401)"
        );
    }

    /// The streaming branch must validate the model identifier like unary:
    /// an invalid name is a 400, not a 404 from a missing lookup.
    #[tokio::test]
    async fn test_audit_v1_stream_validates_model_identifier() {
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        let app = v1_router(state);
        let resp = app.oneshot(chat_req("bad name!", true)).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::BAD_REQUEST,
            "invalid model identifier must 400 (unary parity), not fall through to 404"
        );
    }

    /// Early streaming rejections must be counted like `/events` does.
    /// A never-registered model is recorded under the constant `~unknown~`
    /// label so enumeration cannot create an unbounded series.
    #[tokio::test]
    async fn test_audit_v1_stream_rejection_recorded() {
        let state = make_state();
        let app = v1_router(state);
        let counter = crate::metrics::prometheus::REQUESTS_TOTAL.with_label_values(&[
            crate::metrics::prometheus::UNKNOWN_MODEL_LABEL,
            "",
            "4xx",
        ]);
        let raw_counter = crate::metrics::prometheus::REQUESTS_TOTAL.with_label_values(&[
            "audit-v1-rej",
            "",
            "4xx",
        ]);
        let before = counter.get();
        let before_raw = raw_counter.get();
        let resp = app.oneshot(chat_req("audit-v1-rej", true)).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::NOT_FOUND);
        assert!(
            counter.get() > before,
            "SSE parity: early rejection must be counted via record_stream_rejected \
             (under the constant label for never-registered models)"
        );
        assert_eq!(
            raw_counter.get(),
            before_raw,
            "a never-registered model name must not create its own series"
        );
    }

    /// PAIR worker: Open → Error("boom") + Done.
    fn spawn_error_worker(endpoint: String) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(4000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let Ok(req) = pb::Request::decode(bytes.as_slice()) else {
                    continue;
                };
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    continue;
                };
                if !matches!(st.action, Some(pb::stream_request::Action::Open(_))) {
                    continue;
                }
                let mk = |payload| pb::Response {
                    payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                        stream_id: st.stream_id.clone(),
                        payload: Some(payload),
                    })),
                    ..Default::default()
                };
                let _ = s.send(
                    mk(pb::stream_response::Payload::Error(pb::StreamError {
                        message: "boom".to_string(),
                    }))
                    .encode_to_vec(),
                    0,
                );
                let _ = s.send(
                    mk(pb::stream_response::Payload::Done(pb::StreamDone::default()))
                        .encode_to_vec(),
                    0,
                );
            }
        })
    }

    /// A mid-stream error frame is an object (`data: {"error": {...}}`),
    /// matching the OpenAI SSE convention; it also prefers the worker's
    /// structured error over the flattened message.
    #[tokio::test]
    async fn test_audit_v1_stream_error_frame_is_object() {
        let endpoint = ipc_endpoint("err-shape");
        let _w = spawn_error_worker(endpoint.clone());
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        let client = Arc::new(crate::transport::zmq::WorkerZmqClient::new(endpoint));
        state
            .worker_manager
            .insert_zmq_clients_for_test("m", "1", vec![client])
            .await;
        // Wait for the PAIR handshake.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let app = v1_router_keep(&state);
        let resp = app.oneshot(chat_req("m", true)).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            axum::body::to_bytes(resp.into_body(), 1 << 20),
        )
        .await
        .expect("SSE body must close within timeout")
        .unwrap();
        let text = String::from_utf8_lossy(&body);
        let err_json = text
            .lines()
            .find(|l| l.starts_with("data: {"))
            .map(|l| &l["data: ".len()..])
            .unwrap_or_else(|| panic!("must carry an error data frame, body = {text:?}"));
        let v: serde_json::Value = serde_json::from_str(err_json).unwrap();
        assert!(
            v.get("error").is_some_and(|e| e.is_object()),
            "mid-stream error frame must be an object per module doc/plan, got: {text}"
        );
    }

    /// PAIR worker: Open -> Chunk("c1"), Chunk("c2") after 150ms, then wait
    /// for StreamCancel and set the flag when it arrives.
    fn spawn_two_chunk_worker(
        endpoint: String,
        cancel_seen: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(4000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let Ok(req) = pb::Request::decode(bytes.as_slice()) else {
                    continue;
                };
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    continue;
                };
                match st.action {
                    Some(pb::stream_request::Action::Open(_)) => {
                        let mk = |data: &str| pb::Response {
                            payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                                stream_id: st.stream_id.clone(),
                                payload: Some(pb::stream_response::Payload::Chunk(
                                    pb::StreamChunkResponse {
                                        data: bytes::Bytes::copy_from_slice(data.as_bytes()),
                                        is_final: false,
                                    },
                                )),
                            })),
                            ..Default::default()
                        };
                        let _ = s.send(mk("c1").encode_to_vec(), 0);
                        std::thread::sleep(std::time::Duration::from_millis(150));
                        let _ = s.send(mk("c2").encode_to_vec(), 0);
                    }
                    Some(pb::stream_request::Action::Cancel(_)) => {
                        cancel_seen.store(true, Ordering::Relaxed);
                        return;
                    }
                    _ => {}
                }
            }
        })
    }

    /// A client disconnect must cancel the worker stream; otherwise the
    /// worker keeps generating until it finishes naturally.
    #[tokio::test]
    async fn test_audit_v1_stream_cancels_worker_on_client_disconnect() {
        use tokio_stream::StreamExt;
        let cancel_seen = Arc::new(AtomicBool::new(false));
        let endpoint = ipc_endpoint("cancel");
        let _w = spawn_two_chunk_worker(endpoint.clone(), cancel_seen.clone());
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        let client = Arc::new(crate::transport::zmq::WorkerZmqClient::new(endpoint));
        state
            .worker_manager
            .insert_zmq_clients_for_test("m", "1", vec![client])
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let app = v1_router_keep(&state);
        let resp = app.oneshot(chat_req("m", true)).await.unwrap();
        assert_eq!(resp.status(), 200);
        // Read the first frame, then disconnect (client cancel).
        let mut frames = resp.into_body().into_data_stream();
        let first = tokio::time::timeout(std::time::Duration::from_secs(3), frames.next()).await;
        assert!(matches!(first, Ok(Some(_))), "first chunk must arrive");
        drop(frames);
        // Forwarding the second frame fails; the server must detect the
        // disconnect and cancel the worker.
        for _ in 0..90 {
            if cancel_seen.load(Ordering::Relaxed) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("worker never received StreamCancel after client disconnect (SSE parity)");
    }

    // ===== First-class typed chat dispatch =====

    fn chat_capabilities() -> crate::domain::CapabilitySet {
        crate::domain::CapabilitySet {
            openai: crate::domain::OpenAiCapabilities {
                chat: true,
                usage_reporting: true,
                ..crate::domain::OpenAiCapabilities::none()
            },
            ..crate::domain::CapabilitySet::none()
        }
    }

    fn chat_request(body: &str) -> Request<Body> {
        Request::builder()
            .uri("/v1/chat/completions")
            .method("POST")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    #[tokio::test]
    async fn test_first_class_chat_validates_the_body_before_dispatch() {
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        state
            .registry
            .set_capabilities("m", "1", chat_capabilities());
        let app = v1_router(state);

        let resp = app
            .oneshot(chat_request(r#"{"model":"m","messages":[]}"#))
            .await
            .unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"]["type"], "invalid_request_error");
        assert_eq!(value["error"]["param"], "messages");
    }

    #[tokio::test]
    async fn test_first_class_completions_and_embeddings_validate_before_dispatch() {
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        state.registry.set_capabilities(
            "m",
            "1",
            crate::domain::CapabilitySet {
                openai: crate::domain::OpenAiCapabilities {
                    completions: true,
                    embeddings: true,
                    ..crate::domain::OpenAiCapabilities::none()
                },
                ..crate::domain::CapabilitySet::none()
            },
        );
        let app = v1_router(state.clone());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/completions")
                    .method("POST")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"model":"m"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"]["param"], "prompt");

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/v1/embeddings")
                    .method("POST")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"model":"m","input":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_first_class_chat_authenticates_before_validating() {
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        state
            .registry
            .set_capabilities("m", "1", chat_capabilities());
        state.registry.set_policies(
            "m",
            "1",
            Some(crate::config::ModelPolicies {
                auth: Some(AuthPolicy {
                    header: "x-api-key".to_string(),
                    keys: vec!["secret".to_string()],
                }),
                ..Default::default()
            }),
        );
        let app = v1_router(state);

        let resp = app
            .oneshot(chat_request(r#"{"model":"m","messages":[]}"#))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::UNAUTHORIZED,
            "an unauthenticated probe must not learn the body shape from a 400"
        );
    }

    // ===== /v1 gate =====

    fn with_gate(state: &mut Arc<AppState>, secret: &str) {
        // The Arc returned by `make_state` is unique, so `get_mut` succeeds
        // before `v1_router` takes ownership.
        let state = Arc::get_mut(state).expect("state Arc must be unique");
        state.openai_auth = OpenaiAuthGate::build(Some(&crate::config::EndpointControl::Key {
            key: "authorization".to_string(),
            value: Some(secret.to_string()),
            value_env: None,
            value_file: None,
        }))
        .unwrap()
        .map(std::sync::Arc::new);
    }

    fn models_req() -> Request<Body> {
        Request::builder()
            .uri("/v1/models")
            .method("GET")
            .body(Body::empty())
            .unwrap()
    }

    fn models_req_with(key: &str) -> Request<Body> {
        Request::builder()
            .uri("/v1/models")
            .method("GET")
            .header("authorization", format!("Bearer {key}"))
            .body(Body::empty())
            .unwrap()
    }

    /// With the gate configured: a missing key is 401; a valid Bearer reaches
    /// the handler (unregistered model -> 404, not the gate's 401).
    #[tokio::test]
    async fn test_v1_gate_rejects_without_key_accepts_bearer() {
        let mut state = make_state();
        with_gate(&mut state, "sk-secret");
        let app = v1_router(state);

        let resp = app.clone().oneshot(chat_req("m", false)).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::UNAUTHORIZED);

        let req = Request::builder()
            .uri("/v1/chat/completions")
            .method("POST")
            .header("content-type", "application/json")
            .header("authorization", "Bearer sk-secret")
            .body(Body::from(
                r#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#,
            ))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::NOT_FOUND,
            "a valid key must reach the handler (404 model_not_found), not the gate's 401"
        );

        let req = Request::builder()
            .uri("/v1/chat/completions")
            .method("POST")
            .header("content-type", "application/json")
            .header("authorization", "Bearer wrong")
            .body(Body::from(
                r#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#,
            ))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::UNAUTHORIZED,
            "a wrong key must be rejected"
        );
    }

    /// The 401 body is the OpenAI shape (SDKs read message/type).
    #[tokio::test]
    async fn test_v1_gate_401_body_is_openai_shape() {
        let mut state = make_state();
        with_gate(&mut state, "sk-secret");
        let app = v1_router(state);
        let resp = app.oneshot(chat_req("m", false)).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["error"]["type"], "authentication_error");
        assert!(
            v["error"]["message"]
                .as_str()
                .unwrap()
                .contains("missing API key"),
            "missing-header message: {}",
            v["error"]["message"]
        );
        assert!(v["error"]["param"].is_null());
    }

    /// `/v1/models` also requires the key: OpenAI SDKs call it first, and the
    /// list endpoint has no model context for per-model auth to cover.
    #[tokio::test]
    async fn test_v1_gate_models_endpoints_require_key() {
        let mut state = make_state();
        with_gate(&mut state, "sk-secret");
        let app = v1_router(state);
        let resp = app.clone().oneshot(models_req()).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::UNAUTHORIZED);
        let resp = app.oneshot(models_req_with("sk-secret")).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
    }

    #[tokio::test]
    async fn test_v1_models_reports_backend_and_capabilities() {
        let state = make_state();
        register_ready(&state, "m", ModelConfig::default());
        state
            .registry
            .set_capabilities("m", "1", chat_capabilities());
        let app = v1_router(state);

        let resp = app.oneshot(models_req()).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let model = &value["data"][0];
        assert_eq!(model["id"], "m");
        assert_eq!(model["metadata"]["backend"], "python");
        assert_eq!(model["metadata"]["capabilities"]["openai"]["chat"], true);
    }

    /// Without configured auth the gate is a passthrough (unchanged behavior).
    #[tokio::test]
    async fn test_v1_gate_unconfigured_is_passthrough() {
        let state = make_state();
        let app = v1_router(state);
        let resp = app.oneshot(models_req()).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
    }
}
