use super::*;
use crate::application::ir::ProtocolCodec;
use crate::error::{AppError, ProtocolError};
use crate::http::state::AppState;
use crate::metrics::prometheus;
use crate::proto::liteserver as pb;
use crate::registry::types::ModelType;
use crate::request_context::{ProtocolHint, RequestContext};
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    response::{IntoResponse, Json, Response},
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::oneshot;
use tracing::error;
use tracing::Instrument;
use uuid::Uuid;

// ===== Inference =====

/// Map the transport-detected semantic protocol onto the IR vocabulary.
pub(crate) fn client_protocol(
    protocol: crate::protocol::ApiProtocol,
) -> crate::application::ir::ClientProtocol {
    use crate::application::ir::ClientProtocol;
    use crate::protocol::ApiProtocol;
    match protocol {
        ApiProtocol::Legacy => ClientProtocol::Native,
        ApiProtocol::Kserve => ClientProtocol::Kserve,
        ApiProtocol::OpenaiCompact => ClientProtocol::OpenAi,
    }
}

/// Build the T2 envelope from the transport-classified body.
///
/// Native and KServe payloads stay byte-resident (the IR is a view, not a
/// copy). OpenAI bodies are decoded into the typed chat shape; richer OpenAI
/// endpoints keep non-semantic fields in `extra`.
fn build_infer_envelope(
    protocol: crate::protocol::ApiProtocol,
    body: &RequestBody,
    headers: &HeaderMap,
    route: &str,
    model: &str,
    version: &str,
) -> crate::application::ir::InferEnvelope {
    use crate::application::ir::{
        ChatRequest, ClientProtocol, EnvelopeMeta, EnvelopePayload, InferEnvelope, KserveEnvelope,
        NativeEnvelope, ProtocolHeaders,
    };
    let protocol = client_protocol(protocol);
    let meta = EnvelopeMeta {
        path: route.to_string(),
        protocol,
        model: Some(model.to_string()),
        version: Some(version.to_string()),
        stream: false,
        deadline_unix_ns: None,
        headers: ProtocolHeaders::new(headers.iter().filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|v| (name.as_str().to_string(), v.to_string()))
        })),
    };
    let payload = match protocol {
        // P3: native decoding is owned by the codec; it cannot fail, so the
        // fallback only protects the "request paths never panic" rule.
        ClientProtocol::Native => {
            return match crate::protocol::native::NATIVE_CODEC.decode(body.bytes(), meta.clone()) {
                Ok(envelope) => envelope,
                Err(_) => InferEnvelope::new(
                    meta,
                    EnvelopePayload::Native(NativeEnvelope {
                        payload: body.bytes(),
                        content_type: body.content_type(),
                    }),
                ),
            };
        }
        ClientProtocol::Kserve => {
            let bytes = body.bytes();
            let tail = body.json_head_len().map(|head_len| bytes.slice(head_len..));
            EnvelopePayload::Kserve(KserveEnvelope {
                head: match body.json_head_len() {
                    Some(head_len) => bytes.slice(..head_len),
                    None => bytes,
                },
                tail,
            })
        }
        ClientProtocol::OpenAi => EnvelopePayload::OpenAiChat(
            serde_json::from_slice::<ChatRequest>(&body.bytes()).unwrap_or_default(),
        ),
    };
    InferEnvelope::new(meta, payload)
}

/// Shared RequestBody → EnsembleValue translation for the ensemble dispatch
/// (unary + SSE/OpenAI/decoupled endpoints — thin wire adaptation, the DAG
/// orchestration itself stays in ensemble.rs).
pub(crate) fn ensemble_input_from_body(
    body: &RequestBody,
) -> Result<crate::ensemble::EnsembleValue, AppError> {
    match body {
        RequestBody::Json(b) => {
            let v = serde_json::from_slice::<Value>(b).map_err(|e| {
                AppError::InvalidRequestBody(format!("ensemble requires valid JSON input: {e}"))
            })?;
            Ok(crate::ensemble::EnsembleValue::Json(v))
        }
        // B3 (E6): binary root input — Raw bytes go straight to the first layer.
        RequestBody::Raw(bytes, ct) => Ok(crate::ensemble::EnsembleValue::Binary(
            bytes.clone(),
            ct.clone(),
            None,
            None,
        )),
        // MIMO (D31/D32): transport de-framing only — the TritonBinary
        // container splits into the KServe JSON head + binary tail; all
        // envelope VALIDATION stays single-point in parse_root_inputs (D39).
        // Undeclared ensembles keep their historical 400 there.
        RequestBody::TritonBinary {
            body,
            json_head_len,
        } => {
            let head: Value = serde_json::from_slice(&body[..*json_head_len]).map_err(|e| {
                AppError::InvalidRequestBody(format!(
                    "ensemble requires valid JSON in the Triton head: {e}"
                ))
            })?;
            Ok(crate::ensemble::EnsembleValue::Envelope {
                head,
                tail: body.slice(*json_head_len..),
            })
        }
    }
}

pub async fn infer_handler(
    State(state): State<Arc<AppState>>,
    Path(model_name): Path<String>,
    headers: HeaderMap,
    cx: RequestContext,
    hint: ProtocolHint,
    ApiBody(body): ApiBody,
) -> Result<Response, ProtocolError> {
    // P-CORS: CORS headers are attached by `cors_middleware` (no longer per-handler).
    run_infer(
        state,
        model_name,
        None,
        "/predict".to_string(),
        headers,
        body,
        cx,
        hint,
    )
    .await
}

pub async fn infer_version_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
    headers: HeaderMap,
    cx: RequestContext,
    hint: ProtocolHint,
    ApiBody(body): ApiBody,
) -> Result<Response, ProtocolError> {
    run_infer(
        state,
        model_name,
        Some(version),
        "/predict".to_string(),
        headers,
        body,
        cx,
        hint,
    )
    .await
}

// ===== Triton Generate extension(阶段 4,批次 4,D9) =====

/// D9:/generate = /infer 的 JSON 别名(unary 单响应,复用 run_infer)。
/// 端点本身即信号,无请求级 opt-in;无 feature gate(J3:unary 即 infer
/// 别名)。请求侧复用 ApiBody(含 TritonBinary——generate + 多 tensor
/// 二进制组合裁定允许,透传哲学,worker 语义归 worker)。
pub async fn generate_handler(
    State(state): State<Arc<AppState>>,
    Path(model_name): Path<String>,
    headers: HeaderMap,
    cx: RequestContext,
    hint: ProtocolHint,
    ApiBody(body): ApiBody,
) -> Result<Response, ProtocolError> {
    run_infer(
        state,
        model_name,
        None,
        "/predict".to_string(),
        headers,
        body,
        cx,
        hint,
    )
    .await
}

pub async fn generate_version_handler(
    State(state): State<Arc<AppState>>,
    Path((model_name, version)): Path<(String, String)>,
    headers: HeaderMap,
    cx: RequestContext,
    hint: ProtocolHint,
    ApiBody(body): ApiBody,
) -> Result<Response, ProtocolError> {
    run_infer(
        state,
        model_name,
        Some(version),
        "/predict".to_string(),
        headers,
        body,
        cx,
        hint,
    )
    .await
}

/// 协议感知的 infer 入口(D11 P2.1):T1(预筛)+ T2(信封主判)→ 语义协议,
/// 错误挂 [`ProtocolError`](crate::error::ProtocolError) 边界渲染。
/// 阶段 2 的 `binary_data_output` 响应转换在此边界后处理。
#[allow(clippy::too_many_arguments)]
pub async fn run_infer(
    state: Arc<AppState>,
    model_name: String,
    version: Option<String>,
    route: String,
    headers: HeaderMap,
    body: RequestBody,
    cx: RequestContext,
    hint: ProtocolHint,
) -> Result<Response, ProtocolError> {
    // 早期错误(validate,发生在 T2 判定前)按 T1 预筛值渲染(C9)。
    crate::validation::validate_identifier(&model_name).map_err(|e| ProtocolError {
        error: e,
        protocol: hint.unwrap_or_legacy(),
    })?;
    if let Some(ref v) = version {
        crate::validation::validate_version(v).map_err(|e| ProtocolError {
            error: e,
            protocol: hint.unwrap_or_legacy(),
        })?;
    }
    // T2 信封主判:仅 T1 缺失时计算(T1 强信号短路,二进制/Raw 路径零成本)。
    let protocol = crate::protocol::detect::resolve(hint.0, &body.bytes());
    // 阶段 2(D5/D6):KServe-mode 请求带 binary_data_output flag → 响应
    // 转换开关。默认关(非 KServe 请求零成本);双条件防御防自有 schema 撞名。
    let binary_output = if protocol == crate::protocol::ApiProtocol::Kserve {
        crate::http::kserve::parse_binary_output_request(&body, &model_name, version.clone())
    } else {
        None
    };
    let resp = do_infer(
        state, model_name, version, route, headers, body, cx, protocol,
    )
    .await
    .map_err(|error| ProtocolError { error, protocol })?;
    if let Some(req) = binary_output {
        return crate::http::kserve::convert_response(resp, &req)
            .await
            .map_err(|error| ProtocolError { error, protocol });
    }
    Ok(resp)
}
#[allow(clippy::too_many_arguments)]
async fn do_infer(
    state: Arc<AppState>,
    model_name: String,
    version: Option<String>,
    route: String,
    headers: HeaderMap,
    body: RequestBody,
    cx: RequestContext,
    protocol: crate::protocol::ApiProtocol,
) -> Result<Response, AppError> {
    let request_id = cx.request_id.clone();
    let span = tracing::info_span!(
        "inference",
        model = %model_name,
        version = version.as_deref().unwrap_or("auto"),
        request_id = %request_id,
        // P5-2: recorded by the caller below (resolve_version returns the pin).
        pinned_version = tracing::field::Empty,
        // D11: body metadata — recorded once body is available.
        body_bytes = tracing::field::Empty,
        body_kind = tracing::field::Empty,
    );
    async move {
    // A1 (round2): pre-dispatch rejections (404/503/401/429/400) must count
    // toward requests_total — streaming parity (S1b). Post-dispatch failures
    // record at their own sites below; this closure covers only exits before
    // a successful queue submit. Version label: the resolved version, or the
    // requested one ("" when absent) if resolution itself failed.
    let handler_start = Instant::now();
    // A2 (leak-gap-audit-0821): reject labels stay raw only when the
    // (model, version) pair resolved to a registry entry. A never-registered
    // pair (unknown model / ghost version) is never unloaded, so its series
    // are permanent — under model-name enumeration the families grow
    // linearly forever. Unresolved rejects record under a constant label.
    let record_reject = |registered: bool, version: &str, e: &AppError| {
        let (m, v) = prometheus::reject_labels(registered, &model_name, version);
        prometheus::record_request_end(
            m,
            v,
            status_family(e.http_status().as_u16() as i32),
            handler_start.elapsed().as_secs_f64(),
        );
    };
    // F-03: gate unknown-model probes — when any model on the server
    // declares policies.auth, a resolution failure must not be
    // distinguishable from "no credentials" (see auth_gate_for_unknown_model).
    let reject_version = version.clone().unwrap_or_default();
    let (resolved_version, pinned) = match resolve_version(&state, &model_name, version, &headers).await {
        Ok(v) => v,
        Err(e) => {
            let e = auth_gate_for_unknown_model(&state, &headers, e);
            record_reject(false, &reject_version, &e);
            return Err(e);
        }
    };
    // P5-2: record the honored pin on the inference span (Span::current() is
    // this span — the block is instrumented; same pattern as the body fields
    // below). resolve_version itself is side-effect-free.
    if let Some(p) = &pinned {
        tracing::Span::current().record("pinned_version", p.as_str());
    }
    // P-DEADLINE (§4.0.10): resolved once — shared by the ensemble cascade and
    // the unary worker wait. Client `x-lite-timeout` else server.timeout.
    let deadline = crate::deadline::resolve_from_http(&headers, state.config.server.timeout);

    // D11: record body size with content-type label (before any processing).
    prometheus::record_request_body_bytes(body.kind(), &route, body.bytes().len());
    // D11: enrich inference span with body metadata.
    tracing::Span::current().record("body_bytes", body.bytes().len() as i64);
    tracing::Span::current().record("body_kind", body.kind());

    // F-03: policy checks BEFORE the readiness check — an unauthenticated
    // probe must get 401 whether the model is missing, not ready, or fine
    // (auth first, then rate limit).
    let Some(mv) = state.registry.get(&model_name, Some(&resolved_version)) else {
        let e = auth_gate_for_unknown_model(
            &state,
            &headers,
            AppError::ModelNotFound(format!("{} version {}", model_name, resolved_version)),
        );
        record_reject(false, &resolved_version, &e);
        return Err(e);
    };
    if let Err(e) = enforce_auth(mv.policies.auth.as_ref(), &headers) {
        record_reject(true, &resolved_version, &e);
        return Err(e);
    }
    if let Err(e) = enforce_rate_limit(&state, mv.policies.rate_limit.as_ref(), &model_name, &cx.client_ip).await {
        record_reject(true, &resolved_version, &e);
        return Err(e);
    }

    // Check ready
    if !state.registry.is_ready(&model_name, Some(&resolved_version)) {
        let e = AppError::ModelNotReady(format!(
            "{} version {} is not ready",
            model_name, resolved_version
        ));
        record_reject(true, &resolved_version, &e);
        return Err(e);
    }

    // T2: resolve once, after model/version resolution and the auth and
    // rate-limit decisions. Everything downstream reads this value; no stage
    // patches it.
    let resolved = crate::application::resolved_request::ResolvedRequest::resolve(
        crate::application::resolved_request::ResolvedRequestParts {
            request_id: request_id.clone(),
            protocol: client_protocol(protocol),
            model: model_name.clone(),
            version: resolved_version.clone(),
            route: route.clone(),
            ensemble: mv.model_type == ModelType::Ensemble,
            config: mv.config,
            capabilities: mv.capabilities.unwrap_or_default(),
            hints: crate::request_context::RequestHints::from_http(&headers),
            envelope: build_infer_envelope(
                protocol,
                &body,
                &headers,
                &route,
                &model_name,
                &resolved_version,
            ),
        },
    );

    // T3: this dispatch attempt. The cancellation token is the only shared
    // mutable handle; everything else is captured at attempt start.
    let exec = crate::application::execution_context::ExecutionContext::new(
        crate::application::execution_context::ExecutionContextParts {
            deadline_unix_ns: deadline.unix_ns,
            deadline_client_specified: deadline.client_specified,
            attempt: 0,
            worker_id: None,
            stream_id: None,
        },
    );

    // A backend that declared its capabilities must advertise the protocol and
    // the unary operation, or the request would fail inside the worker. No
    // declaration (ensemble, or a version still handshaking) is not gated
    // here; its steps or its readiness are checked elsewhere.
    if let Some(capabilities) = mv.capabilities {
        for required in [
            super::protocol_capability(protocol),
            crate::application::capability_gate::RequestCapability::Unary,
        ] {
            if let Err(e) = crate::application::capability_gate::ensure_capability(
                &resolved.model,
                &resolved.version,
                &capabilities,
                required,
            ) {
                record_reject(true, &resolved_version, &e);
                return Err(e);
            }
        }
    }

    // Handle ensemble
    if resolved.ensemble {
        let ensemble_input = match ensemble_input_from_body(&body) {
            Ok(v) => v,
            Err(e) => {
                record_reject(true, &resolved_version, &e);
                return Err(e);
            }
        };
        // D37 (batch 0): signature converged — execution-face opts; later
        // batches add fields (dag_selector) without touching call sites.
        // E8-1 (D38): the dag selector rides the HTTP request header.
        let dag_selector = match crate::ensemble::dag_selector_from_http(&headers) {
            Ok(v) => v,
            Err(e) => {
                record_reject(true, &resolved_version, &e);
                return Err(e);
            }
        };
        let opts = crate::ensemble::EnsembleExecOpts {
            client_ip: cx.client_ip.clone(),
            deadline_unix_ns: deadline.unix_ns,
            deadline_client_specified: deadline.client_specified,
            decoupled: false,
            dag_selector,
            // D42 (R23) / D43 (R24): forwarding context — the HTTP request
            // headers and the body exactly as received.
            request_headers: crate::ensemble::header_pool_from_http(&headers),
            request_body: Some(body.bytes()),
            request_content_type: body.content_type(),
        };
        let result = match crate::ensemble::execute_ensemble(
            state.inference_deps(), &model_name, &resolved_version, ensemble_input, &request_id, opts,
        ).await {
            Ok(v) => v,
            Err(e) => {
                record_reject(true, &resolved_version, &e);
                return Err(e);
            }
        };
        // B3 (E6) egress: Json → historical Json(response).into_response();
        // Binary → body bytes + content-type header (mirror unary passthrough,
        // inference.rs:266-283).
        return ensemble_outcome_response(&model_name, &resolved_version, handler_start, result);
    }

    // Pick worker info (needed for both paths)
    let num_workers = mv.workers.len();
    if num_workers == 0 {
        let e = AppError::WorkerCrashed(format!("{} has no workers", model_name));
        record_reject(true, &resolved_version, &e);
        return Err(e);
    }

    let uid = format!("{}_{}-{}-{}", model_name, resolved_version, Uuid::new_v4(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos());

    let start = Instant::now();

    let payload_bytes = body.bytes();
    if !resolved.hints.is_empty() {
        tracing::debug!(hints = ?resolved.hints, "envelope hints received");
    }

    // Fire InferenceRequest callback (before values are moved into meta)
    let req_ctx = crate::callback::InferenceContext {
        model_name: resolved.model.clone(),
        version: resolved.version.clone(),
        route: resolved.route.clone(),
        protocol: crate::callback::Protocol::Http,
        request_id: resolved.request_id.clone(),
        client_ip: cx.client_ip.clone(),
        elapsed_us: None,
    };
    crate::callback::fire_inference_request(&state.callback_runner, &req_ctx);

    // Single worker-metadata builder shared by every request path.
    let meta = crate::application::request_meta::build_request_meta(
        &cx,
        &resolved,
        &exec,
        payload_bytes,
    );

    // All requests go through the unified inference queue
    let (response_tx, response_rx) = oneshot::channel();

    let item = crate::inference_queue::QueueItem {
        uid: uid.clone(),
        data: meta.payload.clone(),
        meta: Some(std::sync::Arc::new(meta)),
        response_tx,
        inflight_guard: None,
        enqueued_at: std::time::Instant::now(),
        is_warmup: false,
        queue_depth_guard: None,
    };

    match state.inference_queue.try_submit(&model_name, &resolved_version, item) {
        Ok(()) => {}
        Err(crate::inference_queue::QueueError::Full) => {
            let e = AppError::QueueFull(format!(
                "Queue full for {} {}", model_name, resolved_version
            ));
            record_reject(true, &resolved_version, &e);
            return Err(e);
        }
        Err(crate::inference_queue::QueueError::InvalidWorker(msg)) => {
            // B3 direct-mode: x-lite-worker-id 不存在/已剔除 → 400（客户端错误）。
            let e = AppError::Validation(msg);
            record_reject(true, &resolved_version, &e);
            return Err(e);
        }
        Err(crate::inference_queue::QueueError::NoLiveWorkers(msg)) => {
            // Crash-death gate: every worker process has exited → 503
            // fail-fast（而非挂到 request_timeout）。
            let e = AppError::ModelNotReady(msg);
            record_reject(true, &resolved_version, &e);
            return Err(e);
        }
        Err(_) => {
            let e = AppError::ModelNotReady(format!(
                "Queue not available for {} {}", model_name, resolved_version
            ));
            record_reject(true, &resolved_version, &e);
            return Err(e);
        }
    }

    // P-DEADLINE (§4.0.10): bound the worker wait by the attempt's deadline;
    // no deadline (no client spec AND server.timeout<=0) → unbounded. The T3
    // cancellation token races the wait so a cancelled attempt stops promptly.
    let remaining = crate::deadline::remaining(exec.deadline_unix_ns());
    let wait = async {
        match remaining {
            Some(timeout_duration) => tokio::time::timeout(timeout_duration, response_rx).await,
            None => Ok(response_rx.await),
        }
    };
    tokio::pin!(wait);
    let response = tokio::select! {
        biased;
        _ = exec.cancellation().cancelled() => {
            error!("Inference request cancelled");
            prometheus::record_request_end(&model_name, &resolved_version, "5xx", start.elapsed().as_secs_f64());
            return Err(AppError::InferenceTimeout("request cancelled".to_string()));
        }
        result = &mut wait => result,
    };
    let response = match response {
        Ok(Ok(resp)) => resp,
        Ok(Err(_)) => {
            // F-18: response channel closed (worker crash/recycle) is
            // "upstream unavailable" — 502, matching gRPC Unavailable
            // (was 504 InferenceTimeout, which mislabels an upstream
            // death as a timeout).
            error!("Response channel closed");
            prometheus::record_request_end(&model_name, &resolved_version, "5xx", start.elapsed().as_secs_f64());
            return Err(AppError::BadGateway("response channel closed".to_string()));
        }
        Err(_) => {
            let timeout_duration = remaining.unwrap_or_default();
            error!(timeout_secs = %timeout_duration.as_secs(), elapsed_ms = %start.elapsed().as_millis(), "Inference request timed out");
            prometheus::record_request_end(&model_name, &resolved_version, "5xx", start.elapsed().as_secs_f64());
            return Err(AppError::InferenceTimeout("request timeout".to_string()));
        }
    };

    let duration = start.elapsed().as_secs_f64();
    prometheus::record_worker_metrics(&model_name, &resolved_version, response.metrics.as_ref());

    // Parse protobuf response
    match response.payload {
        Some(pb::response::Payload::Single(single)) => {
            let code = single.status.as_ref().map(|s| s.code.as_str()).unwrap_or("Ok");
            match code {
                "Ok" => {
                    prometheus::record_request_end(&model_name, &resolved_version, status_family(single.status_code), duration);
                    // Fire InferenceResponse callback
                    crate::callback::fire_inference_response(&state.callback_runner, &req_ctx, start);
                    // P1 (unary binary passthrough): a non-JSON media_type
                    // declares the payload opaque bytes — forward `data`
                    // verbatim (no parse, no re-encode). The JSON path
                    // (media_type empty or application/json) keeps the
                    // parse/re-encode, byte-identical to before.
                    //
                    // P3: the response is rendered through the native codec
                    // and the HTTP adapter, so the handler only translates
                    // the worker frame into the neutral IR + T4 facts.
                    let passthrough = !single.media_type.is_empty()
                        && !single.media_type.starts_with("application/json");
                    let (payload, media_type) = if passthrough {
                        (
                            crate::application::ir::OutputBody::Bytes {
                                bytes: single.data.clone(),
                                content_type: Some(single.media_type.clone()),
                            },
                            None,
                        )
                    } else if single.data.is_empty() {
                        (
                            crate::application::ir::OutputBody::Json(
                                serde_json::Value::Object(Default::default()),
                            ),
                            Some("application/json; charset=utf-8".to_string()),
                        )
                    } else {
                        // F-02: the JSON path (declared application/json, or
                        // legacy empty media_type) must carry VALID JSON —
                        // parse strictly and re-encode (byte-identical guard:
                        // sorted-key re-encode is pinned). A corrupt payload
                        // is an upstream failure (502), never a fabricated
                        // `{}` (was: unwrap_or(json!({}))).
                        match serde_json::from_slice::<serde_json::Value>(&single.data) {
                            Ok(data) => (
                                crate::application::ir::OutputBody::Json(data),
                                Some("application/json; charset=utf-8".to_string()),
                            ),
                            Err(e) => {
                                tracing::error!(
                                    model = %model_name,
                                    version = %resolved_version,
                                    error = %e,
                                    first_bytes = ?&single.data[..single.data.len().min(32)],
                                    "worker returned invalid JSON on the JSON path"
                                );
                                return Err(AppError::BadGateway(format!(
                                    "{model_name} version {resolved_version} returned invalid JSON"
                                )));
                            }
                        }
                    };
                    let status = if single.status_code > 0 {
                        u16::try_from(single.status_code)
                            .ok()
                            .filter(|status| {
                                axum::http::StatusCode::from_u16(*status).is_ok()
                            })
                            .unwrap_or(200)
                    } else {
                        200
                    };
                    let output = crate::application::ir::InferOutput {
                        meta: resolved.envelope.meta.clone(),
                        status,
                        headers: crate::application::ir::ProtocolHeaders::new(
                            single
                                .headers
                                .iter()
                                .map(|(name, value)| (name.clone(), value.clone())),
                        ),
                        media_type,
                        payload: crate::application::ir::OutputPayload::Native(payload),
                    };
                    Ok(crate::http::protocol_adapter::render_protocol_response(
                        crate::protocol::native::NATIVE_CODEC.encode(output),
                    ))
                }
                "Error" => {
                    // Only the error arm needs the parsed JSON value (to
                    // extract the structured error body); the Ok arm forwards
                    // `data` verbatim when media_type declares opaque bytes.
                    let data = if single.data.is_empty() {
                        json!({})
                    } else {
                        serde_json::from_slice(&single.data).unwrap_or(json!({}))
                    };
                    let msg = single.status.as_ref().and_then(|s| {
                        if s.message.is_empty() { None } else { Some(s.message.clone()) }
                    }).unwrap_or_else(|| "unknown worker error".to_string());

                    // If Status.message parses as a u16 HTTP status code, the
                    // worker is signalling a model-level HTTPException with a
                    // structured error body in `data`. Return it to the client
                    // without sanitization.
                    if let Ok(http_status) = msg.parse::<u16>() {
                        let err_obj = data.get("error");
                        let error_type = err_obj
                            .and_then(|e| e.get("type"))
                            .and_then(|t| t.as_str())
                            .unwrap_or("model_error")
                            .to_string();
                        let error_message = err_obj
                            .and_then(|e| e.get("message"))
                            .and_then(|m| m.as_str())
                            .unwrap_or("model error")
                            .to_string();
                        let error_code = err_obj
                            .and_then(|e| e.get("code"))
                            .and_then(|c| c.as_str())
                            .map(|s| s.to_string());
                        let error_param = err_obj
                            .and_then(|e| e.get("param"))
                            .and_then(|p| p.as_str())
                            .map(|s| s.to_string());
                        let status_family = match http_status / 100 {
                            4 => "4xx",
                            _ => "5xx",
                        };
                        prometheus::record_request_end(&model_name, &resolved_version, status_family, duration);
                        return Err(AppError::ModelError(Box::new(
                            crate::error::ModelErrorData {
                                status_code: http_status,
                                error_type,
                                detail: error_message,
                                code: error_code,
                                param: error_param,
                                headers: if single.headers.is_empty() {
                                    None
                                } else {
                                    Some(single.headers.clone())
                                },
                            },
                        )));
                    }

                    // Not a numeric status code — internal worker error, sanitize.
                    error!(worker_error = %msg, duration_ms = %(duration * 1000.0) as u64, "Worker returned error");
                    prometheus::record_request_end(&model_name, &resolved_version, "5xx", duration);
                    Err(AppError::WorkerCrashed(msg))
                }
                _ => {
                    prometheus::record_request_end(&model_name, &resolved_version, status_family(single.status_code), duration);
                    let data = if single.data.is_empty() {
                        json!({})
                    } else {
                        serde_json::from_slice(&single.data).unwrap_or(json!({}))
                    };
                    let json_body = serde_json::to_string(&data).unwrap_or_default();
                    let content_type = if single.media_type.is_empty() {
                        "application/json; charset=utf-8"
                    } else {
                        &single.media_type
                    };
                    let mut builder = Response::builder()
                        .header("content-type", content_type);
                    if single.status_code > 0 {
                        use axum::http::StatusCode;
                        if let Ok(sc) = StatusCode::from_u16(single.status_code as u16) {
                            builder = builder.status(sc);
                        }
                    }
                    let builder = inject_response_headers(builder, &single.headers);
                    builder
                        .body(axum::body::Body::from(json_body))
                        .map_err(|e| AppError::Internal(format!("build response: {}", e)))
                }
            }
        }
        _ => {
            prometheus::record_request_end(&model_name, &resolved_version, "5xx", duration);
            Err(AppError::WorkerCrashed("unexpected response type".to_string()))
        }
    }
    }.instrument(span).await
}

/// D44 (2026-10-15): attach the OUTPUT step's worker response metadata to the
/// ensemble response. Headers go through `inject_response_headers_into`, which
/// applies the same `BLOCKED_RESPONSE_HEADERS` policy as the direct unary path
/// — a worker can add `x-tenant-id` but can never override `content-type` or
/// `content-length`. A `status_code` of 0 keeps the transport's own.
fn apply_step_meta(response: &mut Response, meta: Option<&crate::ensemble::StepResponseMeta>) {
    let Some(meta) = meta else {
        return;
    };
    if meta.status_code > 0 {
        if let Ok(code) = axum::http::StatusCode::from_u16(meta.status_code) {
            *response.status_mut() = code;
        }
    }
    crate::protocol::inject_response_headers_into(response.headers_mut(), &meta.headers);
}

/// B7 (round2): ensemble unary egress — every exit records the top-level
/// request exactly once (success 2xx; streaming-DAG-on-unary contract
/// violation 4xx; response-build failure 5xx). Sub-model steps are not HTTP
/// requests and are not counted: one request = one count, matching the
/// non-ensemble unary path.
///
/// D44: the recorded family comes from the FINAL response status, not from
/// `Ok(_)`: the output step's worker may override the status (`apply_step_meta`),
/// so "the egress succeeded" no longer implies "the client got a 2xx". The
/// direct path does the same (`status_family(single.status_code)` alongside its
/// own override) — one worker status must land in one family on both paths.
fn ensemble_outcome_response(
    model_name: &str,
    resolved_version: &str,
    handler_start: Instant,
    result: crate::ensemble::EnsembleOutcome,
) -> Result<Response, AppError> {
    let finish = |resp: Result<Response, AppError>| {
        let family = match &resp {
            Ok(response) => status_family(response.status().as_u16() as i32),
            Err(e) => status_family(e.http_status().as_u16() as i32),
        };
        prometheus::record_request_end(
            model_name,
            resolved_version,
            family,
            handler_start.elapsed().as_secs_f64(),
        );
        resp
    };
    // D44: the OUTPUT step's worker response metadata rides the Unary
    // outcome; only unary ensembles have one.
    let (value, meta) = match result {
        crate::ensemble::EnsembleOutcome::Unary(value, meta) => (value, meta),
        crate::ensemble::EnsembleOutcome::Stream(_) => {
            // D1: a unary endpoint calling a streaming DAG is a client
            // contract violation — 400 (aggregating chunks would fake
            // unary semantics and hide backpressure/memory risk).
            return finish(Err(AppError::InvalidRequestBody(
                "DAG contains a streaming step; use a streaming endpoint".to_string(),
            )));
        }
    };
    let resp = match value {
        crate::ensemble::EnsembleValue::Json(v) => Ok(Json(v).into_response()),
        // P2 (batch 6): a raw-resident whole output emits its ORIGINAL
        // bytes — zero copy, zero re-serialize at the response boundary.
        crate::ensemble::EnsembleValue::RawJson(raw) => Response::builder()
            .status(axum::http::StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(raw.bytes.clone()))
            .map_err(|e| AppError::Internal(format!("build response: {e}"))),
        // Same builder-error handling as the unary passthrough
        // (inference.rs:291-302): a worker-supplied media_type that is
        // not a valid header value must become a 500, never a panic.
        crate::ensemble::EnsembleValue::Binary(data, ct, ..) => Response::builder()
            .status(axum::http::StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, &ct)
            .body(axum::body::Body::from(data))
            .map_err(|e| AppError::Internal(format!("build response: {e}"))),
        // E7 (D31): the multi-sink response — JSON head + binary tail
        // with the Inference-Header-Content-Length split header
        // (kserve.rs convention). A tail-less envelope degrades to
        // plain JSON (build_response never emits one with an empty
        // tail — the guard is defensive).
        crate::ensemble::EnsembleValue::Envelope { head, tail } => {
            if tail.is_empty() {
                Ok(Json(head).into_response())
            } else {
                let head_bytes = serde_json::to_vec(&head)
                    .map_err(|e| AppError::Internal(format!("serialize envelope head: {e}")))?;
                let mut body = head_bytes.clone();
                body.extend_from_slice(&tail);
                Response::builder()
                    .status(axum::http::StatusCode::OK)
                    .header(axum::http::header::CONTENT_TYPE, "application/octet-stream")
                    .header("inference-header-content-length", head_bytes.len())
                    .body(axum::body::Body::from(body))
                    .map_err(|e| AppError::Internal(format!("build response: {e}")))
            }
        }
    };
    finish(resp.map(|mut response| {
        apply_step_meta(&mut response, meta.as_ref());
        response
    }))
}

// ===== Streaming Helpers =====

pub(super) async fn resolve_version(
    state: &AppState,
    model_name: &str,
    version: Option<String>,
    headers: &HeaderMap,
) -> Result<(String, Option<String>), AppError> {
    // Precedence (§4.3/§4.4): explicit version > x-lite-version header pin
    // (features.canary_override=on, P5-2) > weighted routing pick > active
    // version. Returns (resolved, honored pin) — callers record the pin on
    // their inference span, which for SSE/WS/h2 bidi is created AFTER this
    // resolves (Span::current() here is the handler span; gRPC bidi pattern,
    // grpc/rpc/bidi.rs).
    let pin = headers
        .get("x-lite-version")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty());
    // P5-2 (蓝图 §4.4, D16): 开关关 → pin 完全不参与解析（debug 日志，
    // 连非法值也不校验），与 gRPC canary_pin 行为一致。
    let pin = match pin {
        Some(p) if !state.config.features.canary_override => {
            tracing::debug!(
                model = %model_name,
                pinned_version = %p,
                "x-lite-version pin ignored (features.canary_override=false)"
            );
            None
        }
        other => other,
    };
    let (resolved, honored_pin) = match version {
        Some(v) => (v, None),
        None => {
            if let Some(pin) = pin {
                // Same guard as versioned URL paths — an invalid pin is
                // rejected (400), not silently honored or fallen back.
                crate::validation::validate_version(pin)?;
                // P5-2 (蓝图 §4.4): pin 版本不存在 → 404（区别于未就绪的 503）。
                if state.registry.get(model_name, Some(pin)).is_none() {
                    return Err(AppError::ModelNotFound(format!(
                        "{} version {} not found",
                        model_name, pin
                    )));
                }
                let v = pin.to_string();
                (v, Some(pin.to_string()))
            } else if let Some(picked) = state.registry.routing_pick(model_name) {
                (picked, None)
            } else {
                (
                    state
                        .registry
                        .get_active_version(model_name)
                        .ok_or_else(|| {
                            AppError::ModelNotFound(format!("{} has no active version", model_name))
                        })?,
                    None,
                )
            }
        }
    };
    // LRU touch (§4.2): coarse, no-op for unknown versions.
    state.registry.touch_last_used(model_name, &resolved);
    Ok((resolved, honored_pin))
}

pub(super) fn build_request_meta(
    headers: &HeaderMap,
    payload_bytes: Bytes,
    route: &str,
    cx: &RequestContext,
    deadline_unix_ns: Option<i64>,
) -> pb::RequestMeta {
    let mut header_map: HashMap<String, String> = headers
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|s| (k.to_string(), s.to_string())))
        .collect();
    // P-TRACE: inject the active span's trace context (overwrites any client
    // traceparent → worker is a child of the server span; D8 Rust-only).
    crate::telemetry::inject(&mut header_map);
    let timestamp_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64;
    // P8-1: sequence_id affinity hint.
    let sequence_id = headers
        .get("x-sequence-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());

    pb::RequestMeta {
        route: route.to_string(),
        headers: header_map,
        client_ip: cx.client_ip.clone(),
        request_id: cx.request_id.clone(),
        timestamp_ns,
        payload: payload_bytes,
        sequence_id,
        deadline_unix_ns,
        ..Default::default()
    }
}
#[cfg(test)]
mod streaming_tests {
    use super::*;
    use axum::http::HeaderMap;

    fn test_cx(request_id: &str, client_ip: &str) -> RequestContext {
        RequestContext {
            request_id: request_id.to_string(),
            client_ip: client_ip.to_string(),
            trace_cx: opentelemetry::Context::new(),
            protocol: crate::callback::Protocol::Http,
            principal: None,
        }
    }

    #[test]
    fn test_build_request_meta_payload_passthrough() {
        // build_request_meta takes raw Bytes and passes them through
        // into meta.payload byte-identical (no JSON round-trip).
        let headers = HeaderMap::new();
        let payload_bytes =
            bytes::Bytes::from_static(b"{\"prompt\": \"hello\", \"max_tokens\": 100}");
        let cx = test_cx("test-id-001", "");

        let meta = build_request_meta(&headers, payload_bytes.clone(), "/predict", &cx, None);

        assert_eq!(
            meta.payload, payload_bytes,
            "meta.payload must preserve the input bytes byte-identical"
        );
    }

    #[test]
    fn test_build_request_meta_reads_context() {
        // P-MW: request_id / client_ip come from the RequestContext filled
        // once by context_middleware — never re-extracted from headers here.
        let headers = HeaderMap::new();
        let payload_bytes = bytes::Bytes::from_static(b"{\"x\": 1}");
        let cx = test_cx("test-id-002", "10.0.0.7");
        let meta = build_request_meta(&headers, payload_bytes, "/custom", &cx, None);

        assert_eq!(meta.route, "/custom");
        assert_eq!(meta.client_ip, "10.0.0.7");
        assert_eq!(meta.request_id, "test-id-002");
    }
}

/// Round2 A1: unary pre-dispatch rejections must count toward
/// `requests_total` (streaming parity, S1b) — 404/503/401/429 exits were
/// silent before.
#[cfg(test)]
mod rejection_metrics_tests {
    use super::*;
    use crate::config::Config;
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    fn test_cx() -> RequestContext {
        RequestContext {
            request_id: "a1-test".to_string(),
            client_ip: String::new(),
            trace_cx: opentelemetry::Context::new(),
            protocol: crate::callback::Protocol::Http,
            principal: None,
        }
    }

    fn test_state() -> Arc<AppState> {
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            std::path::PathBuf::new(),
            inference_queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        Arc::new(AppState::new(
            registry,
            worker_manager,
            inference_queue,
            Config::default(),
            std::path::PathBuf::new(),
            callback_runner,
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ))
    }

    fn requests_total(model: &str, version: &str, family: &str) -> f64 {
        prometheus::REQUESTS_TOTAL
            .with_label_values(&[model, version, family])
            .get()
    }

    fn json_body() -> RequestBody {
        RequestBody::Json(bytes::Bytes::from_static(b"{\"x\": 1}"))
    }

    /// Unknown model → 404 (resolution failure) must record requests_total.
    /// A2 (leak-gap-audit-0821): a never-registered pair records under the
    /// constant ~unknown~ label — nothing ever unloads it, so raw-label
    /// recording is a permanent, unbounded series per probe.
    #[tokio::test]
    async fn unary_unknown_model_records_4xx() {
        let _ = prometheus::register_metrics();
        let state = test_state();
        let before = requests_total(prometheus::UNKNOWN_MODEL_LABEL, "", "4xx");
        let before_raw = requests_total("a1_unknown", "", "4xx");
        let result = do_infer(
            state,
            "a1_unknown".to_string(),
            None,
            "/predict".to_string(),
            HeaderMap::new(),
            json_body(),
            test_cx(),
            crate::protocol::ApiProtocol::Legacy,
        )
        .await;
        assert!(result.is_err());
        // Concurrent tests share the constant label — assert at-least-one.
        assert!(
            requests_total(prometheus::UNKNOWN_MODEL_LABEL, "", "4xx") >= before + 1.0,
            "unresolved rejects record under the constant label"
        );
        assert_eq!(
            requests_total("a1_unknown", "", "4xx"),
            before_raw,
            "a never-registered model name must not create its own series"
        );
    }

    /// A2: cardinality bound — an enumeration of unknown model names grows
    /// the request families by O(1), not O(probes).
    #[tokio::test]
    async fn unary_unknown_model_enumeration_is_cardinality_capped() {
        let _ = prometheus::register_metrics();
        let series_count = || {
            prometheus::REGISTRY
                .gather()
                .iter()
                .find(|f| f.get_name() == "liteserver_request_duration_seconds")
                .map(|f| f.get_metric().len())
                .unwrap_or(0)
        };
        let before = series_count();
        for i in 0..2000 {
            let state = test_state();
            let _ = do_infer(
                state,
                format!("ghost_enum_{i}"),
                None,
                "/predict".to_string(),
                HeaderMap::new(),
                json_body(),
                test_cx(),
                crate::protocol::ApiProtocol::Legacy,
            )
            .await;
        }
        let grew = series_count() - before;
        assert!(
            grew <= 64,
            "2000 unknown-model rejects grew liteserver_request_duration_seconds by {grew} series"
        );
    }

    /// Registered but not ready → 503 must record requests_total under the
    /// resolved version label.
    #[tokio::test]
    async fn unary_model_not_ready_records_5xx() {
        let _ = prometheus::register_metrics();
        let state = test_state();
        state
            .registry
            .register(
                "a1_notready",
                "1",
                Default::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        let before = requests_total("a1_notready", "1", "5xx");
        let result = do_infer(
            state,
            "a1_notready".to_string(),
            Some("1".to_string()),
            "/predict".to_string(),
            HeaderMap::new(),
            json_body(),
            test_cx(),
            crate::protocol::ApiProtocol::Legacy,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(requests_total("a1_notready", "1", "5xx"), before + 1.0);
    }

    /// A ready backend that did not advertise the request's protocol or
    /// operation is rejected with an explicit 501 before dispatch.
    #[tokio::test]
    async fn unary_rejects_unadvertised_protocol_and_operation() {
        use crate::protocol::ApiProtocol;
        use axum::http::StatusCode;

        let _ = prometheus::register_metrics();
        let state = test_state();
        state
            .registry
            .register(
                "a1_caps",
                "1",
                Default::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        let mut capabilities = crate::domain::CapabilitySet::from_flag("UNARY").unwrap();
        capabilities.protocols.native = true;
        state
            .registry
            .set_capabilities("a1_caps", "1", capabilities);
        state.registry.mark_ready("a1_caps", "1").unwrap();

        // Unadvertised protocol (KServe) is rejected even though unary is on.
        let err = do_infer(
            state.clone(),
            "a1_caps".to_string(),
            Some("1".to_string()),
            "/predict".to_string(),
            HeaderMap::new(),
            json_body(),
            test_cx(),
            ApiProtocol::Kserve,
        )
        .await
        .unwrap_err();
        assert_eq!(err.http_status(), StatusCode::NOT_IMPLEMENTED);

        // Native protocol advertised, but unary is not.
        state.registry.set_capabilities(
            "a1_caps",
            "1",
            crate::domain::CapabilitySet {
                protocols: crate::domain::ProtocolCapabilities {
                    native: true,
                    ..crate::domain::ProtocolCapabilities::none()
                },
                ..crate::domain::CapabilitySet::none()
            },
        );
        let err = do_infer(
            state,
            "a1_caps".to_string(),
            Some("1".to_string()),
            "/predict".to_string(),
            HeaderMap::new(),
            json_body(),
            test_cx(),
            ApiProtocol::Legacy,
        )
        .await
        .unwrap_err();
        assert_eq!(err.http_status(), StatusCode::NOT_IMPLEMENTED);
    }

    /// Auth declared but no credential header → 401 must record requests_total.
    #[tokio::test]
    async fn unary_auth_rejection_records_4xx() {
        let _ = prometheus::register_metrics();
        let state = test_state();
        state
            .registry
            .register(
                "a1_auth",
                "1",
                Default::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        state.registry.set_policies(
            "a1_auth",
            "1",
            Some(crate::config::ModelPolicies {
                auth: Some(crate::config::AuthPolicy {
                    header: "x-api-key".to_string(),
                    keys: vec![],
                }),
                ..Default::default()
            }),
        );
        state.registry.mark_ready("a1_auth", "1").unwrap();
        let before = requests_total("a1_auth", "1", "4xx");
        let result = do_infer(
            state,
            "a1_auth".to_string(),
            Some("1".to_string()),
            "/predict".to_string(),
            HeaderMap::new(),
            json_body(),
            test_cx(),
            crate::protocol::ApiProtocol::Legacy,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(requests_total("a1_auth", "1", "4xx"), before + 1.0);
    }

    // ===== Round2 B7: ensemble unary success counts requests_total =====

    /// Ensemble unary success (Json egress) must record the top-level
    /// request as 2xx — sub-model steps are not counted (one request = one
    /// count, same as the non-ensemble unary path).
    #[test]
    fn ensemble_unary_json_success_records_2xx() {
        let _ = prometheus::register_metrics();
        let before = requests_total("b7_ens", "1", "2xx");
        let outcome = crate::ensemble::EnsembleOutcome::Unary(
            crate::ensemble::EnsembleValue::Json(json!({"ok": true})),
            None,
        );
        let resp = ensemble_outcome_response("b7_ens", "1", Instant::now(), outcome);
        assert!(resp.is_ok());
        assert_eq!(requests_total("b7_ens", "1", "2xx"), before + 1.0);
    }

    /// Envelope egress with a non-empty tail is also a 2xx success.
    #[test]
    fn ensemble_unary_envelope_success_records_2xx() {
        let _ = prometheus::register_metrics();
        let before = requests_total("b7_ens_env", "1", "2xx");
        let outcome = crate::ensemble::EnsembleOutcome::Unary(
            crate::ensemble::EnsembleValue::Envelope {
                head: json!({"h": 1}),
                tail: bytes::Bytes::from_static(b"\x00\x01"),
            },
            None,
        );
        let resp = ensemble_outcome_response("b7_ens_env", "1", Instant::now(), outcome);
        assert!(resp.is_ok());
        assert_eq!(requests_total("b7_ens_env", "1", "2xx"), before + 1.0);
    }
}

#[cfg(test)]
mod d44_egress_tests {
    use super::*;

    /// D44: the ensemble egress injects the output step's status and headers,
    /// reusing the same `BLOCKED_RESPONSE_HEADERS` policy as the direct unary
    /// path — a worker may add headers but never override `content-type`.
    #[test]
    fn step_metadata_injects_status_and_filters_blocked_headers() {
        let mut resp = Json(json!({"ok": true})).into_response();
        let meta = crate::ensemble::StepResponseMeta {
            status_code: 201,
            headers: [
                ("x-tenant-id".to_string(), "acme".to_string()),
                // Server-owned: must be dropped, not overwritten.
                ("content-type".to_string(), "text/evil".to_string()),
            ]
            .into(),
        };
        apply_step_meta(&mut resp, Some(&meta));

        assert_eq!(resp.status().as_u16(), 201);
        assert_eq!(
            resp.headers().get("x-tenant-id").unwrap(),
            "acme",
            "a worker-supplied header must reach the client"
        );
        assert_eq!(
            resp.headers().get("content-type").unwrap(),
            "application/json",
            "content-type is server-owned (BLOCKED_RESPONSE_HEADERS)"
        );
    }

    /// D44: `status_code: 0` means "the worker supplied none" — the transport
    /// keeps its own status. `None` metadata is a complete no-op.
    #[test]
    fn absent_metadata_leaves_the_response_untouched() {
        let mut resp = Json(json!({"ok": true})).into_response();
        apply_step_meta(
            &mut resp,
            Some(&crate::ensemble::StepResponseMeta::default()),
        );
        assert_eq!(resp.status().as_u16(), 200);

        let mut resp = Json(json!({"ok": true})).into_response();
        apply_step_meta(&mut resp, None);
        assert_eq!(resp.status().as_u16(), 200);
        assert_eq!(
            resp.headers().get("content-type").unwrap(),
            "application/json"
        );
    }
}

#[cfg(test)]
mod audit_d44_metrics_tests {
    //! /audit (2026-10-15): D44 lets the worker's `status_code` override the
    //! ensemble egress' HTTP status (`apply_step_meta`), so the metric family
    //! must be read off the FINAL response — `Ok(_) => "2xx"` counted a 503
    //! response as 2xx, putting the same worker metadata in a different family
    //! than the direct path (inference.rs:489 / :612, which records
    //! `status_family(single.status_code)` next to its own override).
    //! Regression pin for the `finish` fix.

    use super::*;

    fn requests_total(model: &str, version: &str, family: &str) -> f64 {
        prometheus::REQUESTS_TOTAL
            .with_label_values(&[model, version, family])
            .get()
    }

    #[test]
    fn ensemble_worker_status_is_recorded_in_the_matching_family() {
        let _ = prometheus::register_metrics();
        let before_5xx = requests_total("audit_d44_fam", "1", "5xx");
        let before_2xx = requests_total("audit_d44_fam", "1", "2xx");
        let outcome = crate::ensemble::EnsembleOutcome::Unary(
            crate::ensemble::EnsembleValue::Json(json!({"ok": true})),
            Some(crate::ensemble::StepResponseMeta {
                status_code: 503,
                headers: Default::default(),
            }),
        );
        let resp = ensemble_outcome_response("audit_d44_fam", "1", Instant::now(), outcome)
            .expect("the JSON egress builds");
        // The worker's status IS applied to the response (D44) …
        assert_eq!(resp.status().as_u16(), 503);
        // … so the recorded family must describe the response the client got.
        assert_eq!(
            requests_total("audit_d44_fam", "1", "5xx"),
            before_5xx + 1.0,
            "a 503 response must be counted as 5xx (direct-path parity)"
        );
        assert_eq!(
            requests_total("audit_d44_fam", "1", "2xx"),
            before_2xx,
            "the same request must not also be counted as 2xx"
        );
    }
}
