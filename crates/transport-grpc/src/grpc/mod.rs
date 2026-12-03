// The tonic boundary always uses `Status` as its error type (the service trait
// and interceptor signatures are fixed by tonic and cannot be boxed), and
// `Result<_, Status>` carries a ~180B stack frame. This is an RPC boundary,
// not a hot path, so allow result_large_err at module level (matching the tonic
// ecosystem convention; it does not conflict with the decision to fix the
// AppError side by boxing — there the Err is a type we control).
#![allow(clippy::result_large_err)]
use crate::{access_control::EndpointClass, callback::CallbackRunner, error::AppError};
use crate::{app::state::AppState, proto::liteserver as pb};
use crate::{registry::ModelRegistry, worker::WorkerManager};
use std::time::{Duration, Instant};
use std::{path::PathBuf, sync::Arc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{warn, Instrument};

pub mod admin;
pub mod interceptor;

mod auth;
mod canary;
pub mod ensemble_meta;
mod error;
mod health_sink;
pub mod metadata;
mod panic_guard;
mod payload;
mod protocol_adapter;
mod reflection;
mod rpc;

use error::grpc_code_to_status_family;
pub(crate) use error::{app_error_to_grpc_status, err, with_retry_after};
use metadata::{echo_grpc_response_headers, metadata_request_id, record_grpc_request_end};
pub use pb::lite_server_server::{LiteServer, LiteServerServer};

/// Shared state for the gRPC service.
#[derive(Clone)]
/// RAII in-flight guard: inc on creation, dec on drop. Mirrors the HTTP
/// middleware so gRPC inference counts toward the graceful-shutdown `pending`
/// tally. For unary RPCs the guard spans the whole handler; for streaming RPCs
/// it is dropped when the handler returns the stream (the open phase) — the
/// long-lived stream itself is drained by `serve_with_shutdown` + the
/// `graceful_timeout` backstop, not by this observability counter.
struct InflightGuard(Arc<crate::server::ShutdownState>);
impl InflightGuard {
    fn new(state: Arc<crate::server::ShutdownState>) -> Self {
        state.inc_pending();
        Self(state)
    }
}
impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.dec_pending();
    }
}

pub struct GrpcService {
    registry: Arc<ModelRegistry>,
    worker_manager: Arc<WorkerManager>,
    streaming_metrics: bool,
    /// `features.canary_override`: when false (the default) the
    /// `x-lite-version` pin is ignored (debug log only); when true it
    /// participates in version resolution (precedence: explicit version >
    /// pin > routing_pick > active, matching HTTP).
    canary_override: bool,
    /// `features.grpc_streaming`: when false, the three streaming RPCs
    /// (stream_infer / decoupled_infer / bidi_stream) return Unimplemented
    /// directly at entry (before InflightGuard/admission); batch_infer (unary)
    /// is unaffected.
    grpc_streaming: bool,
    callback_runner: Arc<CallbackRunner>,
    /// Graceful-shutdown in-flight tracker. Held by the service so every
    /// inference handler can inc on entry / dec on exit — mirrors the HTTP
    /// middleware; together they make the drain-time `pending` count accurate.
    shutdown_state: Arc<crate::server::ShutdownState>,
    /// Per-request inference deadline. Mirrors the REST path's
    /// `config.server.timeout` so gRPC and HTTP share one request budget.
    server_timeout: Duration,
    /// DecoupledInfer: server-side idle timeout for a decoupled stream.
    /// None = disabled (stream lives until model close / client cancel).
    /// Derived from `config.server.decoupled_idle_timeout_secs` (0 → None).
    decoupled_idle_timeout: Option<Duration>,
    /// Shared per-instance rate limiter (constructed in server/mod.rs and shared
    /// by HTTP/gRPC along with the 60s cleanup task). The in-process DashMap
    /// makes it per-instance (with N replicas the effective limit is N× the
    /// configured value; global rate limiting is the upstream gateway's job).
    rate_limiter: Arc<crate::rate_limit::RateLimiter>,
    /// Full AppState to dispatch ensemble models through `execute_ensemble`.
    /// Ensemble models have no workers, so unary infer must route to the DAG
    /// executor instead of the worker queue — mirroring HTTP `do_infer`. Built
    /// once in `start_grpc_server` from the same shared pieces
    /// (registry/worker_manager/queue/config/repo_path/…), overriding
    /// `shutdown_state` to the real in-flight tracker.
    app_state: Arc<AppState>,
    /// Trusted-proxy CIDRs for client-IP cleansing (parsed once at
    /// startup from `server.trusted_proxies`). Empty → fail-safe (gRPC TCP
    /// peer used, client XFF/X-Real-IP ignored — prevents forged-IP
    /// rate-limit bypass). Consumed by `finalize_context` in every handler.
    trusted: Arc<crate::client_ip::TrustedNetworks>,
}

/// Dependencies and flags for [`GrpcService::new`], grouped so production
/// (`start_grpc_server`) and test builders assemble the same named-field
/// shape instead of a 12-positional-arg list (1.96 too_many_arguments batch).
/// Field semantics are documented on [`GrpcService`].
pub struct GrpcServiceDeps {
    pub registry: Arc<ModelRegistry>,
    pub worker_manager: Arc<WorkerManager>,
    pub streaming_metrics: bool,
    pub canary_override: bool,
    pub grpc_streaming: bool,
    pub callback_runner: Arc<CallbackRunner>,
    pub shutdown_state: Arc<crate::server::ShutdownState>,
    pub server_timeout: Duration,
    pub rate_limiter: Arc<crate::rate_limit::RateLimiter>,
    pub decoupled_idle_timeout: Option<Duration>,
    pub app_state: Arc<AppState>,
    pub trusted: Arc<crate::client_ip::TrustedNetworks>,
}

impl GrpcService {
    /// Field semantics are documented on [`GrpcService`] itself.
    pub fn new(deps: GrpcServiceDeps) -> Self {
        let GrpcServiceDeps {
            registry,
            worker_manager,
            streaming_metrics,
            canary_override,
            grpc_streaming,
            callback_runner,
            shutdown_state,
            server_timeout,
            rate_limiter,
            decoupled_idle_timeout,
            app_state,
            trusted,
        } = deps;
        Self {
            registry,
            worker_manager,
            streaming_metrics,
            canary_override,
            grpc_streaming,
            callback_runner,
            shutdown_state,
            server_timeout,
            rate_limiter,
            decoupled_idle_timeout,
            app_state,
            trusted,
        }
    }

    /// Admit one inference request against the global cap.
    /// Returns an RAII guard — unary handlers hold it for the handler scope;
    /// streaming handlers pass it into their forward task so the slot is held
    /// for the STREAM's lifetime (HTTP SSE/WS parity). Rejects with
    /// Unavailable + retry-after at cap; no-op when `max_inflight` is 0
    /// (unlimited).
    ///
    /// Only the Inference admission-priority tier
    /// (`transport_common::admission::AdmissionPriority`) reaches this: the
    /// System tier (health probes, admin control plane) holds its headroom by
    /// construction — health and admin are separate tonic services that never
    /// call `acquire_admission`, so saturation cannot starve them.
    fn acquire_admission(&self) -> Result<crate::admission::AdmissionGuard, Status> {
        match self.app_state.admission.try_acquire() {
            Some(g) => Ok(g),
            None => {
                tracing::warn!(
                    current = self.app_state.admission.current(),
                    cap = self.app_state.admission.cap(),
                    "admission rejected: inference at max_inflight cap"
                );
                Err(with_retry_after(
                    Status::unavailable("max_inflight capacity reached"),
                    1,
                ))
            }
        }
    }
}

#[tonic::async_trait]
impl LiteServer for GrpcService {
    async fn infer(
        &self,
        request: Request<pb::InferRequest>,
    ) -> Result<Response<pb::InferResponse>, Status> {
        let _guard = InflightGuard::new(self.shutdown_state.clone());
        // Global in-flight admission cap (health/admin RPCs
        // are separate services and never reach here). Held for the handler
        // scope (unary spans the full call).
        let _admission = self
            .acquire_admission()
            .map_err(|s| metadata::echo_early_rejection(s, &request))?;
        // Request metrics: recorded once here for success and failure alike
        // (the version label uses the resolved version, falling back to the
        // requested value when resolution fails; there is no protocol label, so
        // the count is shared with HTTP). Echo: request_id/processing-time are
        // injected into the response or error metadata (matching HTTP
        // observability_middleware on the error path). span: covers the whole
        // handler (fields match the HTTP info_span!).
        let start = Instant::now();
        let model_label = request.get_ref().model_name.clone();
        let span_version = if request.get_ref().version.is_empty() {
            "auto".to_string()
        } else {
            request.get_ref().version.clone()
        };
        // The span's request_id shares its source with the interceptor-validated
        // RequestContext — re-extracting it directly would bypass
        // is_valid_request_id (an invalid value would reach the span and diverge
        // from the UUID used for echo/RequestMeta). Only when there is no
        // context (direct-call unit tests) do we fall back to re-extraction.
        let span_rid = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
            .map(|rc| rc.request_id.as_str().to_string())
            .unwrap_or_else(|| metadata_request_id(request.metadata()));
        // Body fields on the inference span (HTTP handler parity).
        let body_bytes = request.get_ref().data.len() as i64;
        let body_kind = crate::grpc::payload::body_kind_label(&request.get_ref().headers);
        let span = tracing::info_span!(
            "inference",
            protocol = "grpc",
            route = "/predict",
            model = %model_label,
            version = %span_version,
            request_id = %span_rid,
            worker_id = tracing::field::Empty,
            attempt = tracing::field::Empty,
            // Recorded by canary_pin when a canary pin hits.
            pinned_version = tracing::field::Empty,
            trace_id = tracing::field::Empty,
            span_id = tracing::field::Empty,
            body_bytes,
            body_kind,
        );
        // Link the inference span to the inbound trace (read the
        // interceptor-stashed RequestContext; no second propagator extract).
        if let Some(rc) = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
        {
            crate::telemetry::link_parent(&span, &rc.trace_cx);
        }
        let mut version_label = request.get_ref().version.clone();
        let mut request_id = String::new();
        let result = self
            .infer_impl(request, &mut version_label, &mut request_id)
            .instrument(span)
            .await;
        {
            let registered = result.is_ok()
                || self
                    .registry
                    .get(&model_label, Some(&version_label))
                    .is_some();
            // The worker's status_code rides the response — a
            // sub-model / output-step override must land in its own family,
            // not "2xx" (HTTP parity: status_family(single.status_code)).
            let worker_status_code = result
                .as_ref()
                .map(|r| r.get_ref().status_code)
                .unwrap_or(0);
            record_grpc_request_end(
                &model_label,
                &version_label,
                registered,
                start,
                &result,
                worker_status_code,
            );
        }
        echo_grpc_response_headers(result, &request_id, start)
    }

    async fn batch_infer(
        &self,
        request: Request<pb::BatchInferRequest>,
    ) -> Result<Response<pb::BatchInferResponse>, Status> {
        let _guard = InflightGuard::new(self.shutdown_state.clone());
        // Global in-flight admission cap (health/admin RPCs
        // are separate services and never reach here). Held for the handler
        // scope (unary spans the full call).
        let _admission = self
            .acquire_admission()
            .map_err(|s| metadata::echo_early_rejection(s, &request))?;
        // Request metrics + echo + span, same wrapper as infer.
        let start = Instant::now();
        let model_label = request.get_ref().model_name.clone();
        let span_version = if request.get_ref().version.is_empty() {
            "auto".to_string()
        } else {
            request.get_ref().version.clone()
        };
        // The span's request_id shares its source with the interceptor-validated
        // RequestContext — re-extracting it directly would bypass
        // is_valid_request_id (an invalid value would reach the span and diverge
        // from the UUID used for echo/RequestMeta). Only when there is no
        // context (direct-call unit tests) do we fall back to re-extraction.
        let span_rid = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
            .map(|rc| rc.request_id.as_str().to_string())
            .unwrap_or_else(|| metadata_request_id(request.metadata()));
        // Body fields (batch body size = Σ items).
        let body_bytes = request
            .get_ref()
            .items
            .iter()
            .map(|i| i.len())
            .sum::<usize>() as i64;
        let body_kind = crate::grpc::payload::body_kind_label(&request.get_ref().headers);
        let span = tracing::info_span!(
            "inference",
            protocol = "grpc",
            route = "/predict",
            model = %model_label,
            version = %span_version,
            request_id = %span_rid,
            worker_id = tracing::field::Empty,
            attempt = tracing::field::Empty,
            // Recorded by canary_pin when a canary pin hits.
            pinned_version = tracing::field::Empty,
            trace_id = tracing::field::Empty,
            span_id = tracing::field::Empty,
            body_bytes,
            body_kind,
        );
        // Link the inference span to the inbound trace (read the
        // interceptor-stashed RequestContext; no second propagator extract).
        if let Some(rc) = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
        {
            crate::telemetry::link_parent(&span, &rc.trace_cx);
        }
        let mut version_label = request.get_ref().version.clone();
        let mut request_id = String::new();
        let result = self
            .batch_infer_impl(request, &mut version_label, &mut request_id)
            .instrument(span)
            .await;
        {
            let registered = result.is_ok()
                || self
                    .registry
                    .get(&model_label, Some(&version_label))
                    .is_some();
            // A batch is ONE request whose per-element worker
            // `status_code`s are client-visible — record under the worst
            // element's family so a batch of failed elements is not counted
            // 2xx (no HTTP batch analogue; a per-element counter does not
            // exist).
            let worker_status_code = result
                .as_ref()
                .map(|r| {
                    r.get_ref()
                        .items
                        .iter()
                        .map(|i| i.status_code)
                        .max_by_key(|c| c / 100)
                        .unwrap_or(0)
                })
                .unwrap_or(0);
            record_grpc_request_end(
                &model_label,
                &version_label,
                registered,
                start,
                &result,
                worker_status_code,
            );
        }
        echo_grpc_response_headers(result, &request_id, start)
    }

    type StreamInferStream = ReceiverStream<Result<pb::StreamChunk, Status>>;

    async fn stream_infer(
        &self,
        request: Request<pb::StreamInferRequest>,
    ) -> Result<Response<Self::StreamInferStream>, Status> {
        if !self.grpc_streaming {
            return Err(Status::unimplemented(
                "gRPC streaming is disabled (features.grpc_streaming = false)",
            ));
        }
        let _guard = InflightGuard::new(self.shutdown_state.clone());
        // Global in-flight admission cap (health/admin RPCs
        // are separate services and never reach here). The guard
        // rides into the forward task — held for the stream's lifetime.
        let admission = self
            .acquire_admission()
            .map_err(|s| metadata::echo_early_rejection(s, &request))?;
        // Request metrics: an open failure is recorded here; after a successful
        // open the forward task records the overall duration once when the
        // stream closes (stream/bidi semantics). Echo: injected into the stream
        // open's initial metadata (processing-time is the stream-open latency).
        // span is the same as infer.
        let start = Instant::now();
        let model_label = request.get_ref().model_name.clone();
        let span_version = if request.get_ref().version.is_empty() {
            "auto".to_string()
        } else {
            request.get_ref().version.clone()
        };
        // The span's request_id shares its source with the interceptor-validated
        // RequestContext — re-extracting it directly would bypass
        // is_valid_request_id (an invalid value would reach the span and diverge
        // from the UUID used for echo/RequestMeta). Only when there is no
        // context (direct-call unit tests) do we fall back to re-extraction.
        let span_rid = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
            .map(|rc| rc.request_id.as_str().to_string())
            .unwrap_or_else(|| metadata_request_id(request.metadata()));
        // Body fields on the inference span (HTTP handler parity).
        let body_bytes = request.get_ref().data.len() as i64;
        let body_kind = crate::grpc::payload::body_kind_label(&request.get_ref().headers);
        let span = tracing::info_span!(
            "inference",
            protocol = "grpc",
            route = "/predict",
            model = %model_label,
            version = %span_version,
            request_id = %span_rid,
            worker_id = tracing::field::Empty,
            attempt = tracing::field::Empty,
            // Recorded by canary_pin when a canary pin hits.
            pinned_version = tracing::field::Empty,
            trace_id = tracing::field::Empty,
            span_id = tracing::field::Empty,
            body_bytes,
            body_kind,
            // Recorded inside the forward task (one span covers open→stream→close).
            stream_id = tracing::field::Empty,
        );
        // Link the inference span to the inbound trace (read the
        // interceptor-stashed RequestContext; no second propagator extract).
        if let Some(rc) = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
        {
            crate::telemetry::link_parent(&span, &rc.trace_cx);
        }
        let mut version_label = request.get_ref().version.clone();
        let mut request_id = String::new();
        let result = self
            .stream_infer_impl(
                request,
                &mut version_label,
                &mut request_id,
                start,
                span.clone(),
                admission,
            )
            .instrument(span)
            .await;
        if let Err(s) = &result {
            // Raw labels only for a (model, version)
            // that resolved to a registry entry — never-registered pairs
            // record under the constant label (permanent series otherwise).
            let registered = self
                .registry
                .get(&model_label, Some(&version_label))
                .is_some();
            let (m, v) =
                crate::metrics::prometheus::reject_labels(registered, &model_label, &version_label);
            // The adapter wrapper owns the request-level outcome and
            // counts the rejection once — `record_stream_rejected` records
            // requests_total internally. `reason` classifies capacity
            // rejections (both ResourceExhausted) so the gRPC
            // surface feeds `liteserver_stream_rejected_total` too, not only
            // the generic requests_total.
            crate::metrics::prometheus::record_stream_rejected(
                m,
                v,
                grpc_code_to_status_family(s.code()),
                start.elapsed().as_secs_f64(),
                crate::grpc::error::grpc_stream_reject_reason(s.code()),
            );
        }
        echo_grpc_response_headers(result, &request_id, start)
    }

    type DecoupledInferStream = ReceiverStream<Result<pb::DecoupledResponse, Status>>;

    async fn decoupled_infer(
        &self,
        request: Request<pb::DecoupledInferRequest>,
    ) -> Result<Response<Self::DecoupledInferStream>, Status> {
        if !self.grpc_streaming {
            return Err(Status::unimplemented(
                "gRPC streaming is disabled (features.grpc_streaming = false)",
            ));
        }
        // DecoupledInfer: same InflightGuard / span / metric / header-echo
        // wrapper as stream_infer; the lifetime difference (model holds the
        // channel open past predict_decoupled) is in _impl.
        let _guard = InflightGuard::new(self.shutdown_state.clone());
        // Global in-flight admission cap (health/admin RPCs
        // are separate services and never reach here). The guard
        // rides into the forward task — held for the stream's lifetime.
        let admission = self
            .acquire_admission()
            .map_err(|s| metadata::echo_early_rejection(s, &request))?;
        let start = Instant::now();
        let model_label = request.get_ref().model_name.clone();
        let span_version = if request.get_ref().version.is_empty() {
            "auto".to_string()
        } else {
            request.get_ref().version.clone()
        };
        // The span's request_id shares its source with the interceptor-validated
        // RequestContext — re-extracting it directly would bypass
        // is_valid_request_id (an invalid value would reach the span and diverge
        // from the UUID used for echo/RequestMeta). Only when there is no
        // context (direct-call unit tests) do we fall back to re-extraction.
        let span_rid = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
            .map(|rc| rc.request_id.as_str().to_string())
            .unwrap_or_else(|| metadata_request_id(request.metadata()));
        // Body fields on the inference span (HTTP handler parity).
        let body_bytes = request.get_ref().data.len() as i64;
        let body_kind = crate::grpc::payload::body_kind_label(&request.get_ref().headers);
        let span = tracing::info_span!(
            "inference",
            protocol = "grpc",
            route = "/predict",
            model = %model_label,
            version = %span_version,
            request_id = %span_rid,
            worker_id = tracing::field::Empty,
            attempt = tracing::field::Empty,
            method = "decoupled_infer",
            pinned_version = tracing::field::Empty,
            trace_id = tracing::field::Empty,
            span_id = tracing::field::Empty,
            body_bytes,
            body_kind,
            // Recorded inside the forward task (one span covers open→stream→close).
            stream_id = tracing::field::Empty,
        );
        // Link the inference span to the inbound trace (read the
        // interceptor-stashed RequestContext; no second propagator extract).
        if let Some(rc) = request
            .extensions()
            .get::<crate::request_context::RequestContext>()
        {
            crate::telemetry::link_parent(&span, &rc.trace_cx);
        }
        let mut version_label = request.get_ref().version.clone();
        let mut request_id = String::new();
        let result = self
            .decoupled_infer_impl(
                request,
                &mut version_label,
                &mut request_id,
                start,
                span.clone(),
                admission,
            )
            .instrument(span)
            .await;
        if let Err(s) = &result {
            // Raw labels only for a (model, version)
            // that resolved to a registry entry — never-registered pairs
            // record under the constant label (permanent series otherwise).
            let registered = self
                .registry
                .get(&model_label, Some(&version_label))
                .is_some();
            let (m, v) =
                crate::metrics::prometheus::reject_labels(registered, &model_label, &version_label);
            // The adapter wrapper owns the request-level outcome and
            // counts the rejection once — `record_stream_rejected` records
            // requests_total internally. `reason` classifies capacity
            // rejections (both ResourceExhausted) so the gRPC
            // surface feeds `liteserver_stream_rejected_total` too, not only
            // the generic requests_total.
            crate::metrics::prometheus::record_stream_rejected(
                m,
                v,
                grpc_code_to_status_family(s.code()),
                start.elapsed().as_secs_f64(),
                crate::grpc::error::grpc_stream_reject_reason(s.code()),
            );
        }
        echo_grpc_response_headers(result, &request_id, start)
    }

    type BidiStreamStream = ReceiverStream<Result<pb::BidiChunk, Status>>;

    async fn bidi_stream(
        &self,
        request: Request<Streaming<pb::BidiChunk>>,
    ) -> Result<Response<Self::BidiStreamStream>, Status> {
        if !self.grpc_streaming {
            return Err(Status::unimplemented(
                "gRPC streaming is disabled (features.grpc_streaming = false)",
            ));
        }
        let _guard = InflightGuard::new(self.shutdown_state.clone());
        // Global in-flight admission cap (health/admin RPCs
        // are separate services and never reach here). The guard
        // rides into the session task — held for the session's lifetime.
        let admission = self
            .acquire_admission()
            .map_err(|s| metadata::echo_early_rejection(s, &request))?;
        // Request metrics + echo (same as stream_infer; the model is unknown
        // before BidiOpen, so early failures are recorded under empty labels;
        // request_id comes from transport metadata).
        let start = Instant::now();
        let mut model_label = String::new();
        let mut version_label = String::new();
        let mut request_id = String::new();
        let result = self
            .bidi_stream_impl(
                request,
                &mut model_label,
                &mut version_label,
                &mut request_id,
                start,
                admission,
            )
            .await;
        if let Err(s) = &result {
            // Raw labels only for a (model, version)
            // that resolved to a registry entry — never-registered pairs
            // record under the constant label (permanent series otherwise).
            let registered = self
                .registry
                .get(&model_label, Some(&version_label))
                .is_some();
            let (m, v) =
                crate::metrics::prometheus::reject_labels(registered, &model_label, &version_label);
            // The adapter wrapper owns the request-level outcome and
            // counts the rejection once — `record_stream_rejected` records
            // requests_total internally. `reason` classifies capacity
            // rejections (both ResourceExhausted) so the gRPC
            // surface feeds `liteserver_stream_rejected_total` too, not only
            // the generic requests_total.
            crate::metrics::prometheus::record_stream_rejected(
                m,
                v,
                grpc_code_to_status_family(s.code()),
                start.elapsed().as_secs_f64(),
                crate::grpc::error::grpc_stream_reject_reason(s.code()),
            );
        }
        echo_grpc_response_headers(result, &request_id, start)
    }
}

/// Options for [`start_grpc_server`] — named fields instead of a
/// 15-positional-arg list (1.96 too_many_arguments batch; aligns with the
/// HTTP side's `ServerOptions` precedent).
pub struct GrpcServerOptions {
    pub host: String,
    pub port: u16,
    pub registry: Arc<ModelRegistry>,
    pub worker_manager: Arc<WorkerManager>,
    pub streaming_metrics: bool,
    pub canary_override: bool,
    pub callback_runner: Arc<CallbackRunner>,
    pub shutdown_state: Arc<crate::server::ShutdownState>,
    pub server_timeout: Duration,
    pub grpc_config: crate::config::GrpcConfig,
    pub rate_limiter: Arc<crate::rate_limit::RateLimiter>,
    pub tls: Option<Arc<crate::tls::TlsConfigStore>>,
    pub config: crate::config::Config,
    pub has_hot_reload: Arc<std::sync::atomic::AtomicBool>,
    /// CLI overrides captured at startup (server config source labels).
    pub cli_overrides: crate::config::CliOverrides,
}

/// Start the gRPC server.
///
/// # Errors
/// Returns `AppError` when access-control or trusted-proxy configuration
/// fails to build, when the listener cannot bind the configured address, or
/// when the tonic serve loop fails; the error is returned only after the
/// shutdown signal has been observed or startup failed.
pub async fn start_grpc_server(
    options: GrpcServerOptions,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), AppError> {
    let GrpcServerOptions {
        host,
        port,
        registry,
        worker_manager,
        streaming_metrics,
        canary_override,
        callback_runner,
        shutdown_state,
        server_timeout,
        grpc_config,
        rate_limiter,
        tls,
        config,
        has_hot_reload,
        cli_overrides,
    } = options;
    // Build an AppState so the unary infer handler can dispatch ensemble models
    // through execute_ensemble (ensemble models have no workers). Built from
    // the same shared pieces as HTTP's AppState; the shutdown_state is
    // overridden to the real in-flight tracker so ensemble sub-step queue
    // submits and the handler's InflightGuard share one tally.
    let repo_path = PathBuf::from(&config.model_repository.path);
    let mut app_state = AppState::new(
        registry.clone(),
        worker_manager.clone(),
        worker_manager.inference_queue().clone(),
        config.clone(),
        repo_path,
        callback_runner.clone(),
        has_hot_reload.clone(),
        rate_limiter.clone(),
    );
    app_state.shutdown_state = shutdown_state.clone();
    app_state.cli_overrides = cli_overrides;
    let app_state = Arc::new(app_state);

    // Endpoint-class access control — value_env/value_file resolved here so a
    // missing source fails fast at startup. Each service mounts the interceptor
    // with its own class (mount matrix).
    let access_control = Arc::new(crate::access_control::AccessControl::build(
        &config.access_control,
    )?);

    // Parse trusted-proxy CIDRs once (fail-fast on a bad entry). Shared
    // by the service interceptors and the handler-side `finalize_context`.
    let trusted = Arc::new(config.server.trusted_networks()?);

    let service = GrpcService::new(GrpcServiceDeps {
        registry: registry.clone(),
        worker_manager: worker_manager.clone(),
        streaming_metrics,
        canary_override,
        grpc_streaming: config.features.grpc_streaming,
        callback_runner: callback_runner.clone(),
        shutdown_state,
        server_timeout,
        rate_limiter,
        // Decoupled stream idle timeout (0 → disabled / None).
        decoupled_idle_timeout: if config.server.decoupled_idle_timeout_secs > 0.0 {
            Some(Duration::from_secs_f32(
                config.server.decoupled_idle_timeout_secs,
            ))
        } else {
            None
        },
        app_state: app_state.clone(),
        trusted: trusted.clone(),
    });
    let max_request_body_bytes = config.server.max_request_body_bytes;
    let server = LiteServerServer::new(service);
    // gzip response compression is opt-in and applies to the
    // LiteServer inference service only (Admin/health stay uncompressed).
    let server = if grpc_config.response_compression {
        server
            .send_compressed(tonic::codec::CompressionEncoding::Gzip)
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
    } else {
        server
    };
    // Per-request decode cap. Oversized messages decode-fail
    // with ResourceExhausted (tonic's fixed mapping). None = tonic default 4MB;
    // the config default is Some(64 MiB) since 0.8.3 (shared with the HTTP body cap).
    let server = if let Some(n) = max_request_body_bytes {
        server.max_decoding_message_size(n)
    } else {
        server
    };
    // Pre-decode interceptor fills RequestContext into request extensions AND
    // enforces endpoint-class access control. The LiteServer inference service
    // carries the Inference class. Pre-call semantics only: it cannot touch
    // responses/Status, so echo and error logging stay in handlers. Transparent
    // to unary/stream/bidi.
    // Panic containment (0.9.0 gate): a panic in a unary handler/codec/use
    // case maps to a generic INTERNAL status instead of killing the
    // connection task; streaming RPC paths pass through (their bodies own
    // containment). Mounted inside the interceptor because tonic's
    // InterceptedService rewraps the response body in a private type.
    let server = panic_guard::UnaryPanicGuard::new(server);
    let server = tonic::codegen::InterceptedService::new(
        server,
        interceptor::service_interceptor(
            access_control.clone(),
            EndpointClass::Inference,
            trusted.clone(),
        ),
    );

    // Standard gRPC health checking (grpc.health.v1): the reporter lives in
    // the WorkerManager, which syncs "" and per-model services on every
    // status transition and coordinator tick.
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    let reporter = Arc::new(health_sink::TonicHealthReporter::new(health_reporter));
    worker_manager.set_grpc_health_reporter(reporter).await;
    worker_manager.sync_grpc_health().await;
    let health_service = tonic::codegen::InterceptedService::new(
        health_service,
        interceptor::service_interceptor(
            access_control.clone(),
            EndpointClass::Health,
            trusted.clone(),
        ),
    );

    // gRPC concurrency bounds. tonic spawns a task
    // per request; streaming RPCs bypass the inference queue; admin upload/
    // download move large buffers — none of that had a transport-level cap.
    const GRPC_CONCURRENCY_LIMIT_PER_CONNECTION: usize = 256;
    const GRPC_MAX_CONCURRENT_STREAMS: u32 = 256;
    const GRPC_MAX_HEADER_LIST_SIZE: u32 = 32 * 1024;
    /// Server-wide in-flight RPC cap (tower GlobalConcurrencyLimitLayer —
    /// over the cap, RPCs queue on the semaphore instead of spawning work).
    const GRPC_GLOBAL_CONCURRENCY_LIMIT: usize = 4096;

    // HTTP/2 keepalive / window / frame tuning — applied to every tonic
    // server below (main, and the admin server when grpc.admin_bind is set:).
    let make_builder = || {
        let mut builder = tonic::transport::Server::builder();
        // Bound RPC fan-out. tonic spawns a task
        // per request and streaming RPCs bypass the queue, so without limits
        // a client can fan out unbounded concurrent work (each holding
        // payload + stream state). Per-connection caps stop single-conn
        // floods; the global layer (below) bounds the whole server.
        builder = builder
            .concurrency_limit_per_connection(GRPC_CONCURRENCY_LIMIT_PER_CONNECTION)
            .max_concurrent_streams(GRPC_MAX_CONCURRENT_STREAMS)
            .http2_max_header_list_size(GRPC_MAX_HEADER_LIST_SIZE);
        if let Some((interval, timeout)) = http2_keepalive_params(&grpc_config) {
            builder = builder
                .http2_keepalive_interval(Some(interval))
                .http2_keepalive_timeout(Some(timeout));
        }
        if grpc_config.http2_adaptive_window {
            builder = builder.http2_adaptive_window(Some(true));
        }
        if let Some(max_frame_size) = grpc_config.http2_max_frame_size {
            builder = builder.max_frame_size(Some(max_frame_size));
        }
        builder
    };

    // Admin service: mirrors the HTTP admin REST handlers. Built from the same
    // AppState as the inference service above — the repository RPCs
    // (delete/drift/upload/download/list) reuse the HTTP handlers' shared cores
    // through it.
    let admin_service =
        crate::grpc::admin::GrpcAdminService::new(app_state.clone(), access_control.clone());
    let admin_server = crate::grpc::admin::AdminServer::new(admin_service);
    // Same per-request decode cap as inference.
    let admin_server = if let Some(n) = max_request_body_bytes {
        admin_server.max_decoding_message_size(n)
    } else {
        admin_server
    };
    // Mount matrix: the Admin service mounts service_interceptor — request_id
    // mTLS principal feed the audit log, and the admin access_control class is
    // fail-closed (loopback-only when unconfigured).
    // Panic containment (0.9.0 gate): same unary boundary as the inference
    // service above; the Admin stream carriers (Upload/DownloadModel) pass
    // through inside the guard.
    let admin_server = panic_guard::UnaryPanicGuard::new(admin_server);
    let admin_server = tonic::codegen::InterceptedService::new(
        admin_server,
        interceptor::service_interceptor(
            access_control.clone(),
            EndpointClass::Admin,
            trusted.clone(),
        ),
    );

    // admin_bind: when unset, a single server serves all three services
    // (unchanged behavior). When set, Admin splits onto a second server
    // (Admin + health) bound to admin_bind — the main port keeps LiteServer +
    // health, so Admin RPCs are reachable ONLY via admin_bind (transport
    // isolation layered on top of class isolation). Both servers share state and
    // observe the same shutdown signal. admin_server is conditionally consumed
    // (into main when no admin_bind, into the admin server otherwise), so it is
    // staged in an Option and taken.
    let admin_bind = grpc_config.admin_bind.clone();
    let mut admin_server_opt = Some(admin_server);
    let main_router = make_builder()
        .layer(tower::limit::GlobalConcurrencyLimitLayer::new(
            GRPC_GLOBAL_CONCURRENCY_LIMIT,
        ))
        .add_service(server)
        .add_service(health_service.clone());
    let main_router = if admin_bind.is_none() {
        main_router.add_service(admin_server_opt.take().unwrap_or_else(|| unreachable!()))
    } else {
        main_router
    };

    // gRPC reflection (opt-in via grpc.reflection, see grpc/reflection.rs):
    // register the liteserver proto and grpc.health.v1 descriptors so grpcurl/
    // grpcui can discover LiteServer/Admin/health without local protos. The
    // service is mounted on the Admin access class (schema metadata is
    // control-plane data; fail-closed unless loopback).
    let build_reflection = || -> Result<_, AppError> {
        tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(crate::proto::FILE_DESCRIPTOR_SET)
            .register_encoded_file_descriptor_set(tonic_health::pb::FILE_DESCRIPTOR_SET)
            .build_v1()
            .map_err(|e| AppError::Internal(format!("gRPC reflection build: {e}")))
    };
    let main_router = if grpc_config.reflection {
        main_router.add_service(tonic::codegen::InterceptedService::new(
            build_reflection()?,
            interceptor::service_interceptor(
                access_control.clone(),
                EndpointClass::Admin,
                trusted.clone(),
            ),
        ))
    } else {
        main_router
    };

    // One shutdown signal shared by every server (main + admin). Shared so
    // both observers fire on the single shutdown_rx; tls_incoming also takes a clone.
    let shutdown = futures::FutureExt::shared(async move {
        let _ = shutdown_rx.await;
    });

    let main_fut = serve_grpc_router(
        main_router,
        host,
        port,
        tls,
        grpc_config.socket_mode,
        false,
        "gRPC",
        shutdown.clone(),
    );

    if let Some(admin_bind) = admin_bind {
        let (admin_host, admin_port, admin_mode) = resolve_admin_bind(&admin_bind)?;
        // admin_bind never uses TLS (it is for local/loopback isolation; TLS is
        // the main port's concern). Admin UDS is forced owner-only 0o600 so a
        // world-writable admin socket cannot let any local user bypass fail-closed.
        let admin_router = make_builder()
            .layer(tower::limit::GlobalConcurrencyLimitLayer::new(
                GRPC_GLOBAL_CONCURRENCY_LIMIT,
            ))
            .add_service(admin_server_opt.take().unwrap_or_else(|| unreachable!()))
            .add_service(health_service);
        // With a separate admin_bind the admin surface is its own service
        // group; reflection mounts here too so grpcurl can discover Admin and
        // health on the admin address.
        let admin_router = if grpc_config.reflection {
            admin_router.add_service(tonic::codegen::InterceptedService::new(
                build_reflection()?,
                interceptor::service_interceptor(
                    access_control.clone(),
                    EndpointClass::Admin,
                    trusted.clone(),
                ),
            ))
        } else {
            admin_router
        };
        let admin_fut = serve_grpc_router(
            admin_router,
            admin_host,
            admin_port,
            None,
            admin_mode,
            true,
            "gRPC admin",
            shutdown.clone(),
        );
        // Run both servers concurrently until shutdown; either erroring fails startup.
        let (main_res, admin_res) = tokio::join!(main_fut, admin_fut);
        main_res?;
        admin_res?;
    } else {
        main_fut.await?;
    }

    Ok(())
}

/// Resolve a `grpc.admin_bind` target into (host, port, socket_mode). A
/// `unix:/path` target carries owner-only 0o600 — a world-writable admin socket
/// would let any local user reach admin and bypass fail-closed.
/// A TCP `host:port` is split; socket_mode is unused on TCP (returned 0o600 for
/// uniformity with the UDS branch).
fn resolve_admin_bind(admin_bind: &str) -> Result<(String, u16, u32), AppError> {
    if crate::config::unix_socket_path(admin_bind).is_some() {
        return Ok((admin_bind.to_string(), 0, 0o600));
    }
    let (host, port_s) = admin_bind.rsplit_once(':').ok_or_else(|| {
        AppError::Config(format!(
            "grpc.admin_bind '{}' must be 'host:port' or 'unix:/path'",
            admin_bind
        ))
    })?;
    let port: u16 = port_s.parse().map_err(|_| {
        AppError::Config(format!(
            "grpc.admin_bind '{}' has an invalid port",
            admin_bind
        ))
    })?;
    Ok((host.to_string(), port, 0o600))
}

/// Serve a tonic router on a bind target (factored out of the single-server
/// path so the main and admin servers share it). `host` is `unix:/path` (port
/// ignored) or a TCP host. `owner_only` (admin UDS) additionally requires the
/// bound socket be owned by the current process with no group/other permission
/// bits, so a misconfigured admin socket cannot weaken fail-closed.
// allow: the main/admin call sites have heterogeneous binding parameters
// (router/address/TLS/permissions/shutdown); collecting them into a struct
// would just move the list around with no clarity benefit.
#[allow(clippy::too_many_arguments)]
async fn serve_grpc_router(
    router: tonic::transport::server::Router<
        tower::layer::util::Stack<
            tower::limit::GlobalConcurrencyLimitLayer,
            tower::layer::util::Identity,
        >,
    >,
    host: String,
    port: u16,
    tls: Option<Arc<crate::tls::TlsConfigStore>>,
    socket_mode: u32,
    owner_only: bool,
    label: &str,
    shutdown: impl std::future::Future<Output = ()> + Send + Clone + 'static,
) -> Result<(), AppError> {
    if let Some(path) = crate::config::unix_socket_path(&host) {
        #[cfg(unix)]
        {
            // Defensive (symlink safety): only clear our OWN stale socket from an
            // unclean exit; never remove one owned by another user.
            if std::path::Path::new(path).exists() {
                check_uds_owner(path, label)?;
            }
            let _ = std::fs::remove_file(path);
            let listener = tokio::net::UnixListener::bind(path).map_err(|e| {
                AppError::Config(format!("failed to bind {} UDS {}: {}", label, path, e))
            })?;
            chmod_uds(path, socket_mode, label)?;
            if owner_only {
                enforce_owner_only_uds(path, label)?;
            }
            tracing::info!("Starting {} on unix:{}", label, path);
            // UnixListenerStream yields bare AsyncRead+AsyncWrite streams — exactly
            // what serve_with_incoming wants (tonic provides `Connected` for UnixStream).
            let incoming = tokio_stream::wrappers::UnixListenerStream::new(listener);
            router
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await
                .map_err(|e| AppError::Internal(format!("{} server error: {}", label, e)))?;
        }
        #[cfg(not(unix))]
        {
            return Err(AppError::Config(format!(
                "{} host '{}' requires Unix domain sockets, which are not supported on this \
                 platform; set it to a TCP host:port instead",
                label, host
            )));
        }
    } else if let Some(tls_store) = tls {
        // TLS/mTLS termination over TCP (main port only). Our own incoming
        // (tls.rs) terminates TLS per connection from the rotating store, so the
        // cert reloader's swap applies to the NEXT handshake; tonic's blanket
        // `Connected for TlsStream<TcpStream>` keeps remote_addr() and peer certs.
        let addr: std::net::SocketAddr = format!("{}:{}", host, port)
            .parse()
            .map_err(|e| AppError::Config(format!("invalid {} address: {}", label, e)))?;
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(AppError::Io)?;
        tracing::info!(
            "Starting {} on {} (TLS, {})",
            label,
            addr,
            tls_store.describe()
        );
        let incoming = crate::tls::tls_incoming(listener, tls_store, shutdown.clone());
        router
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
            .map_err(|e| AppError::Internal(format!("{} server error: {}", label, e)))?;
    } else {
        let addr: std::net::SocketAddr = format!("{}:{}", host, port)
            .parse()
            .map_err(|e| AppError::Config(format!("invalid {} address: {}", label, e)))?;
        tracing::info!("Starting {} on {}", label, addr);
        // Graceful shutdown — tonic stops accepting new connections (sends
        // GOAWAY) and drains in-flight RPCs; bounded by the caller's
        // graceful_timeout + abort backstop.
        router
            .serve_with_shutdown(addr, shutdown)
            .await
            .map_err(|e| AppError::Internal(format!("{} server error: {}", label, e)))?;
    }
    Ok(())
}

#[cfg(unix)]
#[allow(unsafe_code)] // getuid cannot fail and touches no memory.
fn current_uid() -> u32 {
    // getuid never fails (returns the real user ID; no errno), so the FFI is safe.
    unsafe { libc::getuid() }
}

/// chmod a bound UDS to `mode` exactly (independent of the process umask).
#[cfg(unix)]
fn chmod_uds(path: &str, mode: u32, label: &str) -> Result<(), AppError> {
    let path = std::path::Path::new(path);
    use std::os::unix::fs::PermissionsExt;
    if let Ok(metadata) = std::fs::metadata(path) {
        let mut permissions = metadata.permissions();
        permissions.set_mode(mode);
        std::fs::set_permissions(path, permissions).map_err(|e| {
            AppError::Config(format!(
                "failed to chmod {} UDS {}: {}",
                label,
                path.display(),
                e
            ))
        })?;
    }
    Ok(())
}

/// Refuse to remove a pre-existing UDS owned by another user (symlink safety).
#[cfg(unix)]
fn check_uds_owner(path: &str, label: &str) -> Result<(), AppError> {
    let path = std::path::Path::new(path);
    use std::os::unix::fs::MetadataExt;
    if let Ok(metadata) = std::fs::metadata(path) {
        let me = current_uid();
        if metadata.uid() != me {
            return Err(AppError::Config(format!(
                "refusing to remove existing {} UDS {} owned by uid {} (current uid {}); \
                 remove it manually or choose a different path",
                label,
                path.display(),
                metadata.uid(),
                me
            )));
        }
    }
    Ok(())
}

/// Admin UDS hardening: after bind+chmod, the socket must be owned by
/// the current process AND have NO group/other permission bits — otherwise any
/// local user could connect and bypass admin fail-closed.
#[cfg(unix)]
fn enforce_owner_only_uds(path: &str, label: &str) -> Result<(), AppError> {
    let path = std::path::Path::new(path);
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::fs::PermissionsExt;
    let metadata = std::fs::metadata(path).map_err(|e| {
        AppError::Config(format!(
            "failed to stat {} UDS {}: {}",
            label,
            path.display(),
            e
        ))
    })?;
    let mode = metadata.permissions().mode();
    let me = current_uid();
    if metadata.uid() != me {
        return Err(AppError::Config(format!(
            "{} UDS {} must be owned by the current process (uid {}); got uid {}",
            label,
            path.display(),
            me,
            metadata.uid()
        )));
    }
    if mode & 0o077 != 0 {
        return Err(AppError::Config(format!(
            "{} UDS {} must be owner-only (0o600); got mode 0o{:o} — group/other access would \
             let any local user bypass admin fail-closed",
            label,
            path.display(),
            mode
        )));
    }
    Ok(())
}

/// Effective HTTP/2 keepalive parameters: `(interval, timeout)`.
/// `None` when keepalive is disabled (interval unset OR 0 — the project's
/// 0=off convention; a zero interval would reach hyper as
/// `Duration::ZERO` and ping on every poll of an active connection).
/// The timeout defaults to 20s when only the interval is configured; a
/// configured 0 falls back to that default (a zero timeout would drop the
/// connection right after the first ping). A timeout configured without an
/// interval can never fire, so warn at startup.
fn http2_keepalive_params(cfg: &crate::config::GrpcConfig) -> Option<(Duration, Duration)> {
    match cfg.http2_keepalive_interval_secs {
        Some(interval) if interval > 0 => {
            let timeout = match cfg.http2_keepalive_timeout_secs {
                Some(t) if t > 0 => t,
                _ => 20,
            };
            Some((Duration::from_secs(interval), Duration::from_secs(timeout)))
        }
        _ => {
            if cfg.http2_keepalive_timeout_secs.is_some() {
                warn!(
                    "grpc.http2_keepalive_timeout_secs is set but \
                     http2_keepalive_interval_secs is not — the timeout never \
                     takes effect without a ping interval"
                );
            }
            None
        }
    }
}

#[cfg(test)]
mod test_workers;

#[cfg(test)]
mod tests {
    include!("grpc_extra_tests.rs");
}

#[cfg(test)]
mod request_metrics_tests {
    //! The four gRPC RPCs record request metrics (sharing REQUESTS_TOTAL with
    //! HTTP, no protocol label), and queue-full maps to Unavailable and thus
    //! lands in the 5xx family.
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::ModelConfig;
    use crate::grpc::test_workers::*;
    use crate::inference_queue::{InferenceQueue, OutlierState};
    use crate::metrics::prometheus::REQUESTS_TOTAL;
    use crate::registry::types::ModelType;
    use crate::transport::zmq::WorkerZmqClient;
    use bytes::Bytes;
    use prost::Message;
    use std::collections::HashMap;
    use tokio::sync::{mpsc, oneshot};

    // --- handler-level metric recording ---

    fn test_config(
        max_batch_size: usize,
        batch_timeout: f32,
        max_queue_size: usize,
    ) -> ModelConfig {
        ModelConfig {
            max_batch_size,
            batch_timeout,
            max_queue_size,
            health_check_interval: 0.0,
            ..Default::default()
        }
    }

    pub(super) fn build_service(
        registry: Arc<ModelRegistry>,
        queue: Arc<InferenceQueue>,
    ) -> GrpcService {
        build_service_with_canary(registry, queue, false)
    }

    fn build_service_with_canary(
        registry: Arc<ModelRegistry>,
        queue: Arc<InferenceQueue>,
        canary_override: bool,
    ) -> GrpcService {
        build_service_full(
            registry,
            queue,
            canary_override,
            Duration::from_secs(5),
            None,
        )
    }

    fn build_service_full(
        registry: Arc<ModelRegistry>,
        queue: Arc<InferenceQueue>,
        canary_override: bool,
        server_timeout: Duration,
        decoupled_idle_timeout: Option<Duration>,
    ) -> GrpcService {
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::env::temp_dir(),
            queue,
            "error".to_string(),
            Arc::new(CallbackRunner::new()),
        ));
        // GrpcService now carries an AppState for ensemble
        // dispatch. These unit tests exercise LitAPI models, so the AppState is
        // never used for ensemble — a minimal one suffices. Admission stays
        // unlimited here so this helper does not constrain the tests.
        let mut config = crate::config::Config::default();
        config.server.max_inflight = 0;
        let app_state = Arc::new(AppState::new(
            registry.clone(),
            wm.clone(),
            wm.inference_queue().clone(),
            config,
            std::env::temp_dir(),
            Arc::new(CallbackRunner::new()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override,
            grpc_streaming: true,
            callback_runner: Arc::new(CallbackRunner::new()),
            shutdown_state: Arc::new(crate::server::ShutdownState::new()),
            server_timeout,
            rate_limiter: Arc::new(crate::rate_limit::RateLimiter::default()),
            decoupled_idle_timeout,
            app_state,
            trusted: Arc::new(Vec::new()), // trusted — empty (fail-safe) in unit tests.
        })
    }

    /// Registry (registered + ready) and queue (one worker client) for `model`.
    async fn ready_service_with_worker(model: &str, endpoint: String) -> GrpcService {
        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                model,
                "1",
                test_config(1, 0.0, 10),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        let queue = Arc::new(InferenceQueue::new());
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model(
            model,
            "1",
            &test_config(1, 0.0, 10),
            vec![],
            vec![client.clone()],
            Arc::new(OutlierState::new(1)),
            None,
        );
        let service = build_service(registry, queue);
        // stream/bidi go through worker_manager.get_zmq_clients (not the
        // queue) — tests bypass spawn_workers and fill them via a test hook.
        service
            .worker_manager
            .insert_zmq_clients_for_test(model, "1", vec![client])
            .await;
        service
    }

    pub(super) fn infer_request(model: &str, version: &str) -> Request<pb::InferRequest> {
        Request::new(pb::InferRequest {
            model_name: model.to_string(),
            version: version.to_string(),
            data: Bytes::from_static(b"{}"),
            headers: HashMap::new(),
            sequence_id: None,
        })
    }

    #[tokio::test]
    async fn should_record_2xx_after_successful_infer() {
        let model = "met_ok";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_ok_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let counter = REQUESTS_TOTAL.with_label_values(&[model, "1", "2xx"]);
        let before = counter.get();

        let resp = service.infer(infer_request(model, "1")).await;
        assert!(resp.is_ok(), "infer must succeed: {:?}", resp.err());
        assert_eq!(
            counter.get(),
            before + 1.0,
            "successful infer must record one 2xx request"
        );
    }

    /// A worker-reported non-2xx `status_code` must land in its own
    /// metric family even though `Status.code == "Ok"` — HTTP parity
    /// (`http/handlers/inference.rs` records `status_family(single.status_code)`).
    /// Before the fix `record_grpc_request_end` hardcoded "2xx" for every `Ok`.
    #[tokio::test]
    async fn should_record_worker_status_code_family_not_2xx() {
        let model = "met_ws_status";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_status_code_worker(endpoint.clone(), 503);
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let c5 = REQUESTS_TOTAL.with_label_values(&[model, "1", "5xx"]);
        let c2 = REQUESTS_TOTAL.with_label_values(&[model, "1", "2xx"]);
        let before5 = c5.get();
        let before2 = c2.get();

        let resp = service.infer(infer_request(model, "1")).await;
        let resp = resp.expect("infer must succeed");
        assert_eq!(
            resp.into_inner().status_code,
            503,
            "the worker's status_code rides the response"
        );
        assert_eq!(
            c5.get(),
            before5 + 1.0,
            "a worker-reported 503 must record one 5xx request"
        );
        assert_eq!(
            c2.get(),
            before2,
            "a worker-reported 503 must NOT record 2xx"
        );
    }

    #[tokio::test]
    async fn should_record_4xx_when_model_not_found() {
        let service = build_service(
            Arc::new(ModelRegistry::new()),
            Arc::new(InferenceQueue::new()),
        );

        // Model-not-found records under the constant ~unknown~ label
        // (shared across tests → assert at-least-one); the requested name
        // must NOT get its own series.
        let counter = REQUESTS_TOTAL.with_label_values(&[
            crate::metrics::prometheus::UNKNOWN_MODEL_LABEL,
            "",
            "4xx",
        ]);
        let raw_counter = REQUESTS_TOTAL.with_label_values(&["met_404", "", "4xx"]);
        let before = counter.get();
        let before_raw = raw_counter.get();

        let err = service
            .infer(infer_request("met_404", ""))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
        assert!(
            counter.get() >= before + 1.0,
            "model-not-found must record one 4xx request under the constant label"
        );
        assert_eq!(
            raw_counter.get(),
            before_raw,
            "a never-registered model name must not create its own series"
        );
    }

    // --- handler-level canary pin (metadata first, falling back to the proto headers map) ---

    /// Two ready versions ("1","2") each backed by an ok-worker; v1 is active
    /// with weights 100/0, so a served "2" can only come from the canary pin.
    async fn two_version_canary_service(model: &str, canary_override: bool) -> GrpcService {
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        for v in ["1", "2"] {
            registry
                .register(
                    model,
                    v,
                    test_config(1, 0.0, 10),
                    ModelType::LitAPI,
                    std::env::temp_dir(),
                )
                .unwrap();
            registry.mark_ready(model, v).unwrap();
            let endpoint = metric_test_endpoint(&format!("{}-v{}", model, v));
            spawn_ok_worker(endpoint.clone());
            let client = Arc::new(WorkerZmqClient::new(endpoint));
            queue.register_model(
                model,
                v,
                &test_config(1, 0.0, 10),
                vec![],
                vec![client],
                Arc::new(OutlierState::new(1)),
                None,
            );
        }
        // activate = hard cutover: active=v1 with weights 100/0.
        registry.activate_version(model, "1").unwrap();
        build_service_with_canary(registry, queue, canary_override)
    }

    #[tokio::test]
    async fn should_route_to_pinned_version_when_canary_override_on() {
        let model = "canary_on";
        let service = two_version_canary_service(model, true).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let pinned = REQUESTS_TOTAL.with_label_values(&[model, "2", "2xx"]);
        let before = pinned.get();

        let mut req = infer_request(model, "");
        req.metadata_mut()
            .insert("x-lite-version", "2".parse().unwrap());
        let resp = service.infer(req).await;
        assert!(resp.is_ok(), "pinned infer must succeed: {:?}", resp.err());
        assert_eq!(
            pinned.get(),
            before + 1.0,
            "pin must route to v2 despite weights 100→v1"
        );
    }

    #[tokio::test]
    async fn should_ignore_pin_when_canary_override_off() {
        let model = "canary_off";
        let service = two_version_canary_service(model, false).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let weighted = REQUESTS_TOTAL.with_label_values(&[model, "1", "2xx"]);
        let before = weighted.get();

        let mut req = infer_request(model, "");
        req.metadata_mut()
            .insert("x-lite-version", "2".parse().unwrap());
        let resp = service.infer(req).await;
        assert!(resp.is_ok(), "infer must succeed: {:?}", resp.err());
        assert_eq!(
            weighted.get(),
            before + 1.0,
            "switch off → weights (v1) serve, pin ignored"
        );
    }

    #[tokio::test]
    async fn should_route_to_pinned_version_via_proto_headers() {
        let model = "canary_hdr";
        let service = two_version_canary_service(model, true).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let pinned = REQUESTS_TOTAL.with_label_values(&[model, "2", "2xx"]);
        let before = pinned.get();

        let mut req = infer_request(model, "");
        req.get_mut()
            .headers
            .insert("x-lite-version".to_string(), "2".to_string());
        let resp = service.infer(req).await;
        assert!(resp.is_ok(), "pinned infer must succeed: {:?}", resp.err());
        assert_eq!(
            pinned.get(),
            before + 1.0,
            "proto headers map pin must route to v2"
        );
    }

    #[tokio::test]
    async fn should_reject_unknown_pin_with_not_found() {
        let model = "canary_nf";
        let service = two_version_canary_service(model, true).await;

        let mut req = infer_request(model, "");
        req.metadata_mut()
            .insert("x-lite-version", "9".parse().unwrap());
        let err = service.infer(req).await.unwrap_err();
        assert_eq!(
            err.code(),
            tonic::Code::NotFound,
            "pin 版本不存在 → NotFound"
        );
    }

    // --- readiness gate must check the RESOLVED version, not the raw
    //     request version (HTTP inference.rs:76 checks Some(&resolved)).
    //     On the broken code the gate inspects the active Ready v1 and the
    // request falls through to a dispatch error ("queue not available"
    //     "no workers available") — Unavailable, but never the gate's
    //     "not ready" message, which is what these tests assert. ---

    /// v2 is the ACTIVE version with NO worker left in rotation (`Degraded` —
    /// the outlier breaker ejected them all); v1 is Ready with weight 0.
    /// `routing_pick` only considers SERVING (`Ready`/`Impaired`) versions, so
    /// an empty-version request finds no weighted candidate and falls back to
    /// the active version — the not-serving v2. No queue/worker wiring: the
    /// gate fires before dispatch.
    fn degraded_active_service(model: &str) -> GrpcService {
        use crate::registry::types::VersionStatus;
        let registry = Arc::new(ModelRegistry::new());
        for v in ["1", "2"] {
            registry
                .register(
                    model,
                    v,
                    test_config(1, 0.0, 10),
                    ModelType::LitAPI,
                    std::env::temp_dir(),
                )
                .unwrap();
            registry.mark_ready(model, v).unwrap();
        }
        // Activate while still Ready (activate_version refuses a non-Ready
        // version), THEN lose every worker.
        registry.activate_version(model, "2").unwrap();
        registry
            .set_status(model, "2", VersionStatus::Degraded)
            .unwrap();
        registry
            .set_weights(
                model,
                &HashMap::from([("1".into(), 0u32), ("2".into(), 100)]),
            )
            .unwrap();
        build_service_with_canary(registry, Arc::new(InferenceQueue::new()), false)
    }

    /// canary_override=true + pin "2" resolves an empty-version request to the
    /// registered-but-not-Ready v2; the gate must reject it (HTTP parity).
    #[tokio::test]
    async fn grpc_readiness_gate_must_check_resolved_version_not_raw() {
        let model = "gate_pin";
        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                model,
                "1",
                test_config(1, 0.0, 10),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        registry.activate_version(model, "1").unwrap();
        // v2 registered (exists for canary_pin) but deliberately NOT marked ready.
        registry
            .register(
                model,
                "2",
                test_config(1, 0.0, 10),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        let service = build_service_with_canary(registry, Arc::new(InferenceQueue::new()), true);

        let mut req = infer_request(model, "");
        req.metadata_mut()
            .insert("x-lite-version", "2".parse().unwrap());
        let err = service.infer(req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(
            err.message().contains("not ready"),
            "resolved v2 is not Ready → gate must 503; got: {}",
            err.message()
        );
    }

    /// Same root cause without any opt-in flag: the ACTIVE version has lost
    /// every worker (`Degraded`) — an empty-version request resolves to it
    /// (routing_pick only considers serving versions, so the fallback lands on
    /// the non-serving active) and the gate must reject.
    #[tokio::test]
    async fn grpc_readiness_gate_rejects_degraded_active_version() {
        let service = degraded_active_service("gate_degraded");

        let err = service
            .infer(infer_request("gate_degraded", ""))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(
            err.message().contains("not ready"),
            "resolved Degraded v2 → gate must 503; got: {}",
            err.message()
        );
    }

    /// `Impaired` (SOME workers ejected, the rest still serving) is on the
    /// SERVING axis: the gate admits it and the request is dispatched. Pinned
    /// explicitly because the axis is easy to invert — only `Degraded` (NO
    /// worker left) may 503.
    #[tokio::test]
    async fn impaired_version_is_still_served() {
        use crate::registry::types::VersionStatus;
        let model = "impaired_serves";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_ok_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        // Outlier ejection of every-but-one worker lands on Impaired.
        service
            .registry
            .set_status(model, "1", VersionStatus::Impaired)
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service.infer(infer_request(model, "1")).await;
        assert!(
            resp.is_ok(),
            "an Impaired version is still in rotation and must serve: {:?}",
            resp.err()
        );
    }

    #[tokio::test]
    async fn batch_infer_readiness_gate_checks_resolved_version() {
        let service = degraded_active_service("gate_batch");

        let err = service
            .batch_infer(Request::new(pb::BatchInferRequest {
                model_name: "gate_batch".to_string(),
                version: String::new(),
                items: vec![Bytes::from_static(b"{}")],
                headers: HashMap::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(
            err.message().contains("not ready"),
            "resolved Degraded v2 → gate must 503; got: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn stream_infer_readiness_gate_checks_resolved_version() {
        let service = degraded_active_service("gate_stream");

        let err = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: "gate_stream".to_string(),
                version: String::new(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(
            err.message().contains("not ready"),
            "resolved Degraded v2 → gate must 503; got: {}",
            err.message()
        );
    }

    // --- streaming paths must match unary infer's auth-first ordering
    //     and its unknown-model gate (no existence / readiness oracle). ---

    fn secured_policies() -> crate::config::ModelPolicies {
        crate::config::ModelPolicies {
            auth: Some(crate::config::AuthPolicy {
                header: "x-api-key".to_string(),
                keys: vec!["sk-a".to_string()],
            }),
            ..Default::default()
        }
    }

    fn secured_config() -> ModelConfig {
        ModelConfig {
            policies: secured_policies(),
            ..test_config(1, 0.0, 10)
        }
    }

    /// A registry with one secured+ready model (which arms the gate) and
    /// one secured model that is registered but NOT serving.
    fn secured_registry() -> (Arc<ModelRegistry>, GrpcService) {
        use crate::registry::types::VersionStatus;
        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                "secured_ready",
                "1",
                secured_config(),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.set_policies("secured_ready", "1", Some(secured_policies()));
        registry.mark_ready("secured_ready", "1").unwrap();
        registry
            .register(
                "secured_notready",
                "1",
                secured_config(),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.set_policies("secured_notready", "1", Some(secured_policies()));
        registry
            .set_status("secured_notready", "1", VersionStatus::Failed)
            .unwrap();
        let service =
            build_service_with_canary(registry.clone(), Arc::new(InferenceQueue::new()), false);
        (registry, service)
    }

    /// An unauthenticated request to a NONEXISTENT model must yield
    /// Unauthenticated on every streaming RPC — never NotFound, which would
    /// leak which models exist.
    #[tokio::test]
    async fn streaming_paths_gate_unknown_model_behind_auth() {
        let (_registry, service) = secured_registry();

        let s = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: "no_such_model".to_string(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(
            s.code(),
            tonic::Code::Unauthenticated,
            "stream_infer: nonexistent model must not leak existence; got {s}"
        );

        let s = service
            .batch_infer(Request::new(pb::BatchInferRequest {
                model_name: "no_such_model".to_string(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(
            s.code(),
            tonic::Code::Unauthenticated,
            "batch_infer: nonexistent model must not leak existence; got {s}"
        );

        let s = service
            .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                model_name: "no_such_model".to_string(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(
            s.code(),
            tonic::Code::Unauthenticated,
            "decoupled_infer: nonexistent model must not leak existence; got {s}"
        );
    }

    /// An unauthenticated request to a registered-but-NOT-SERVING model
    /// must yield Unauthenticated, not Unavailable("... is not ready") — auth
    /// runs before the readiness check on every streaming RPC (unary parity).
    #[tokio::test]
    async fn streaming_paths_run_auth_before_readiness() {
        let (_registry, service) = secured_registry();

        let s = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: "secured_notready".to_string(),
                version: "1".to_string(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(
            s.code(),
            tonic::Code::Unauthenticated,
            "stream_infer: not-ready model must not leak readiness; got {s}"
        );

        let s = service
            .batch_infer(Request::new(pb::BatchInferRequest {
                model_name: "secured_notready".to_string(),
                version: "1".to_string(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(
            s.code(),
            tonic::Code::Unauthenticated,
            "batch_infer: not-ready model must not leak readiness; got {s}"
        );

        let s = service
            .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                model_name: "secured_notready".to_string(),
                version: "1".to_string(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(
            s.code(),
            tonic::Code::Unauthenticated,
            "decoupled_infer: not-ready model must not leak readiness; got {s}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn should_return_unavailable_and_record_5xx_when_queue_full() {
        let model = "met_full";
        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                model,
                "1",
                test_config(2, 3600.0, 1),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        let queue = Arc::new(InferenceQueue::new());
        queue.register_model(
            model,
            "1",
            &test_config(2, 3600.0, 1),
            vec![],
            vec![],
            Arc::new(OutlierState::new(0)),
            None,
        );
        let service = build_service(registry, queue.clone());

        // Pre-fill the queue (capacity 1). current_thread runtime with no
        // intervening yield: the collector task never runs, so the channel
        // stays full and the next submit deterministically gets Full.
        let (filler_tx, _filler_rx) = oneshot::channel();
        queue
            .try_submit(
                model,
                "1",
                crate::inference_queue::QueueItem {
                    uid: "filler".to_string(),
                    data: Bytes::new(),
                    meta: None,
                    response_tx: filler_tx,
                    inflight_guard: None,
                    enqueued_at: Instant::now(),
                    is_warmup: false,
                    queue_depth_guard: None,
                    request_span: None,
                    cancellation: None,
                },
            )
            .unwrap();

        let counter = REQUESTS_TOTAL.with_label_values(&[model, "1", "5xx"]);
        let before = counter.get();

        let err = service.infer(infer_request(model, "1")).await.unwrap_err();
        assert_eq!(
            err.code(),
            tonic::Code::Unavailable,
            "queue-full must be Unavailable (ResourceExhausted 专给限流)"
        );
        assert_eq!(
            counter.get(),
            before + 1.0,
            "queue-full must record one 5xx request"
        );
        assert_eq!(
            err.metadata()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1"),
            "queue-full/load-shedding must carry retry-after metadata"
        );
    }

    #[tokio::test]
    async fn p_flow_admission_rejects_over_cap_with_retry_after() {
        // max_inflight=1: saturate the single slot, then the next inference RPC
        // is rejected at the handler top (before any model lookup) with
        // Unavailable + retry-after. Health/admin are separate services and
        // never reach acquire_admission.
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(InferenceQueue::new());
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::env::temp_dir(),
            queue.clone(),
            "error".to_string(),
            Arc::new(CallbackRunner::new()),
        ));
        let mut cfg = crate::config::Config::default();
        cfg.server.max_inflight = 1;
        let app_state = Arc::new(AppState::new(
            registry.clone(),
            wm.clone(),
            queue.clone(),
            cfg,
            std::env::temp_dir(),
            Arc::new(CallbackRunner::new()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        let service = GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override: false,
            grpc_streaming: true,
            callback_runner: Arc::new(CallbackRunner::new()),
            shutdown_state: Arc::new(crate::server::ShutdownState::new()),
            server_timeout: Duration::from_secs(5),
            rate_limiter: Arc::new(crate::rate_limit::RateLimiter::default()),
            decoupled_idle_timeout: None,
            app_state,
            trusted: Arc::new(Vec::new()), // trusted — empty (fail-safe) in this test.
        });

        // Saturate the single admission slot.
        let _fill = service
            .app_state
            .admission
            .try_acquire()
            .expect("cap=1 admits one");

        let err = service.infer(infer_request("any", "1")).await.unwrap_err();
        assert_eq!(
            err.code(),
            tonic::Code::Unavailable,
            "admission over cap must be Unavailable"
        );
        assert_eq!(
            err.metadata()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1"),
            "admission rejection must carry retry-after metadata"
        );
        assert_eq!(
            service.app_state.admission.current(),
            1,
            "rejected request does not consume a slot"
        );

        // Releasing the slot re-admits.
        drop(_fill);
        assert!(service.app_state.admission.try_acquire().is_some());
    }

    #[tokio::test]
    async fn p_flow_admission_unlimited_when_cap_zero() {
        // build_service_full pins max_inflight=0 → unlimited for unit tests.
        let model = "met_admit0";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_ok_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Many acquires never saturate (cap 0).
        for _ in 0..10 {
            assert!(service.app_state.admission.try_acquire().is_some());
        }
        // And a real infer still succeeds (admission is a no-op pass-through).
        let resp = service.infer(infer_request(model, "1")).await;
        assert!(resp.is_ok(), "cap 0 must not reject: {:?}", resp.err());
    }

    #[tokio::test]
    async fn p_flow_streaming_admission_held_for_stream_lifetime() {
        // The admission slot must be held for the STREAM's
        // lifetime, not released when the handler returns the response
        // stream (the pre-fix header-semantic). With cap=1, an open stream
        // saturates the cap; after the stream is dropped (and the stalled
        // forward task trips the idle budget), the slot is reclaimed.
        let model = "met_admit_stream";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_stall_worker(endpoint.clone());

        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                model,
                "1",
                test_config(1, 0.0, 10),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        let queue = Arc::new(InferenceQueue::new());
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model(
            model,
            "1",
            &test_config(1, 0.0, 10),
            vec![],
            vec![client.clone()],
            Arc::new(OutlierState::new(1)),
            None,
        );
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::env::temp_dir(),
            queue.clone(),
            "error".to_string(),
            Arc::new(CallbackRunner::new()),
        ));
        let mut cfg = crate::config::Config::default();
        cfg.server.max_inflight = 1;
        let app_state = Arc::new(AppState::new(
            registry.clone(),
            wm.clone(),
            queue.clone(),
            cfg,
            std::env::temp_dir(),
            Arc::new(CallbackRunner::new()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        let service = GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override: false,
            grpc_streaming: true,
            callback_runner: Arc::new(CallbackRunner::new()),
            shutdown_state: Arc::new(crate::server::ShutdownState::new()),
            server_timeout: Duration::from_secs(5),
            rate_limiter: Arc::new(crate::rate_limit::RateLimiter::default()),
            // The stall worker sends one chunk then goes silent; the idle
            // budget is what reaps the forward task once the client drops.
            decoupled_idle_timeout: Some(Duration::from_millis(500)),
            app_state,
            trusted: Arc::new(Vec::new()),
        });
        service
            .worker_manager
            .insert_zmq_clients_for_test(model, "1", vec![client])
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                ..Default::default()
            }))
            .await
            .expect("stream must open");

        // The slot must be held while the stream is alive.
        assert_eq!(
            service.app_state.admission.current(),
            1,
            "an open stream must hold the admission slot"
        );
        assert!(
            service.app_state.admission.try_acquire().is_none(),
            "cap=1: a second admission must be rejected while the stream is alive"
        );

        // Drop the response stream → the forward task trips the idle budget
        // → the slot is reclaimed.
        drop(resp);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if service.app_state.admission.current() == 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the admission slot was not reclaimed after the stream dropped"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn should_record_2xx_once_when_stream_closes() {
        let model = "met_stream";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_stream_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let counter = REQUESTS_TOTAL.with_label_values(&[model, "1", "2xx"]);
        let before = counter.get();

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("stream must open");

        // Drain the stream: the worker sends one chunk + Done, so the stream
        // closes and the forwarder records the overall duration exactly once.
        use tokio_stream::StreamExt;
        let mut stream = resp.into_inner();
        while let Some(chunk) = stream.next().await {
            chunk.expect("chunk must be Ok");
        }
        assert_eq!(
            counter.get(),
            before + 1.0,
            "stream close must record exactly one 2xx request (overall duration)"
        );
    }

    // ===== x-request-id / x-processing-time-ms echo =====

    /// A request with `x-client-request-id` metadata → the response metadata
    /// echoes `x-request-id` (same value) + `x-processing-time-ms`.
    #[tokio::test]
    async fn should_echo_request_id_and_processing_time_on_success() {
        let model = "echo_ok";
        let endpoint = metric_test_endpoint(model);
        let _worker = spawn_ok_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let mut req = infer_request(model, "1");
        req.metadata_mut()
            .insert("x-client-request-id", "echo-foo".parse().unwrap());

        let resp = service.infer(req).await.expect("infer must succeed");
        let md = resp.metadata();
        assert_eq!(
            md.get("x-request-id").and_then(|v| v.to_str().ok()),
            Some("echo-foo"),
            "x-request-id must echo the client-supplied id"
        );
        assert!(
            md.get("x-processing-time-ms").is_some(),
            "x-processing-time-ms must be present on success"
        );
    }

    /// Echoes on the error path too (matching the HTTP observability error path).
    #[tokio::test]
    async fn should_echo_request_id_on_error_path() {
        let service = build_service(
            Arc::new(ModelRegistry::new()),
            Arc::new(InferenceQueue::new()),
        );

        let mut req = infer_request("echo_404", "");
        req.metadata_mut()
            .insert("x-client-request-id", "echo-bar".parse().unwrap());

        let err = service.infer(req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
        let md = err.metadata();
        assert_eq!(
            md.get("x-request-id").and_then(|v| v.to_str().ok()),
            Some("echo-bar"),
            "x-request-id must echo on the error path too"
        );
        assert!(
            md.get("x-processing-time-ms").is_some(),
            "x-processing-time-ms must be present on the error path"
        );
    }

    // ===== handler tracing span =====

    /// The handler creates an `inference` span whose fields match the HTTP
    /// info_span! (model/version/request_id). A span-recording Layer is
    /// set_default on a dedicated thread with its own current_thread runtime —
    /// block_on polls on the same thread that holds the guard, so span creation
    /// necessarily goes through that thread's scoped subscriber. tracing-test
    /// was the suggested approach, but its attribute macro does not inject
    /// `logs` on this toolchain, so an equivalent approach is used.
    ///
    /// Parallel-suite stability: tracing's callsite interest is a process-global
    /// cache. When only ≤1 dispatch has ever been registered process-wide, the
    /// `has_just_one` fast path applies — the first thread to execute this
    /// callsite with NO subscriber (e.g. another parallel test's tokio worker)
    /// caches the interest as NEVER via NoSubscriber, after which every thread's
    /// `info_span!` macro short-circuits to `Span::none()` and the scoped
    /// subscriber is never consulted (this previously caused ~50% false
    /// negatives in this test). Fix: keep two live dispatches (anchor +
    /// recorder) so the fast path is permanently disabled — any subsequent
    /// interest rebuild then includes this test's dispatch (the default Layer
    /// votes always, and merging differing votes yields at least SOMETIMES), and
    /// the full rebuild triggered by `Dispatch::new` repairs a cache poisoned
    /// before the test started. The anchor must outlive join (interest only
    /// counts live dispatches).
    #[test]
    fn should_create_inference_span_with_fields() {
        use std::sync::{Arc, Mutex};
        use tracing::field::Visit;
        use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

        #[derive(Default)]
        struct FieldCollector(Vec<(String, String)>);
        impl Visit for FieldCollector {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0
                    .push((field.name().to_string(), format!("{:?}", value)));
            }
        }

        type Recorded = Arc<Mutex<Vec<(String, Vec<(String, String)>)>>>;
        struct SpanLayer(Recorded);
        impl<S: tracing::Subscriber> Layer<S> for SpanLayer {
            fn on_new_span(
                &self,
                attrs: &tracing::span::Attributes<'_>,
                _id: &tracing::span::Id,
                _ctx: Context<'_, S>,
            ) {
                let mut collector = FieldCollector::default();
                attrs.record(&mut collector);
                self.0
                    .lock()
                    .unwrap()
                    .push((attrs.metadata().name().to_string(), collector.0));
            }
        }

        let recorded: Recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_thread = recorded.clone();
        // See the doc comment above: both dispatches are registered before the
        // handler runs, ensuring `has_just_one` is false and the cache has been
        // rebuilt with this test's always vote.
        let _anchor = tracing::Dispatch::new(
            tracing_subscriber::registry().with(SpanLayer(Arc::new(Mutex::new(Vec::new())))),
        );
        let recording =
            tracing::Dispatch::new(tracing_subscriber::registry().with(SpanLayer(recorded_thread)));
        lite_server_testkit::test_tracing::ensure_always_on_subscriber();
        let handle = std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&recording);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let service = build_service(
                    Arc::new(ModelRegistry::new()),
                    Arc::new(InferenceQueue::new()),
                );
                let mut req = infer_request("span_404", "");
                req.metadata_mut()
                    .insert("x-client-request-id", "span-rid".parse().unwrap());
                let _ = service.infer(req).await;
            });
        });
        handle.join().expect("span test thread must not panic");

        let spans = recorded.lock().unwrap();
        let inference = spans
            .iter()
            .find(|(name, _)| name == "inference")
            .expect("inference span must be created");
        let field = |key: &str| -> String {
            inference
                .1
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        assert!(
            field("model").contains("span_404"),
            "span model field: {:?}",
            inference.1
        );
        assert!(
            field("request_id").contains("span-rid"),
            "span request_id field: {:?}",
            inference.1
        );
    }

    // ===== gRPC worker metrics (infer / stream / decoupled / batch) =====
    //
    // HTTP already records worker metrics on the SSE/WS Done frames; the gRPC
    // paths carried the field but never recorded. These guard the four new
    // record points (bidi shares the identical Done-arm record — covered by the
    // stream test + structural parity).

    /// PAIR worker answering every unary request with Ok Single + top-level
    /// Response.metrics (proto field 40) — drives the unary `infer` record.
    fn spawn_ok_worker_with_metrics(
        endpoint: String,
        m: pb::Metrics,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let resp = pb::Response {
                    uid: req.uid,
                    metrics: Some(m.clone()),
                    payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                        data: Bytes::from_static(b"{\"ok\":true}"),
                        status: Some(pb::Status {
                            code: "Ok".to_string(),
                            message: String::new(),
                        }),
                        ..Default::default()
                    })),
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        })
    }

    /// PAIR worker answering a stream Open with one Chunk + a Done carrying
    /// Metrics (proto StreamDone.metrics = 1) — drives stream/decoupled record.
    fn spawn_stream_worker_with_metrics(
        endpoint: String,
        m: pb::Metrics,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let is_open = matches!(
                    req.payload,
                    Some(pb::request::Payload::Stream(pb::StreamRequest {
                        action: Some(pb::stream_request::Action::Open(_)),
                        ..
                    }))
                );
                if !is_open {
                    let ack = pb::Response {
                        uid: req.uid,
                        ..Default::default()
                    };
                    let _ = s.send(ack.encode_to_vec(), 0);
                    continue;
                }
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    continue;
                };
                let mk = |payload| pb::Response {
                    payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                        stream_id: st.stream_id.clone(),
                        payload: Some(payload),
                    })),
                    ..Default::default()
                };
                let _ = s.send(
                    mk(pb::stream_response::Payload::Chunk(
                        pb::StreamChunkResponse {
                            data: Bytes::from_static(b"{}"),
                            is_final: false,
                        },
                    ))
                    .encode_to_vec(),
                    0,
                );
                let _ = s.send(
                    mk(pb::stream_response::Payload::Done(pb::StreamDone {
                        metrics: Some(m.clone()),
                    }))
                    .encode_to_vec(),
                    0,
                );
            }
        })
    }

    /// PAIR worker answering a Batch request by echoing each item back as a
    /// BatchItemResponse, with top-level Response.metrics — drives batch record.
    fn spawn_batch_worker_with_metrics(
        endpoint: String,
        m: pb::Metrics,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let items: Vec<pb::BatchItemResponse> = match req.payload {
                    Some(pb::request::Payload::Batch(b)) => b
                        .items
                        .into_iter()
                        .map(|it| pb::BatchItemResponse {
                            uid: it.uid,
                            data: it.data,
                            status: Some(pb::Status {
                                code: "Ok".to_string(),
                                message: String::new(),
                            }),
                            ..Default::default()
                        })
                        .collect(),
                    _ => vec![],
                };
                let resp = pb::Response {
                    uid: req.uid,
                    metrics: Some(m.clone()),
                    payload: Some(pb::response::Payload::Batch(pb::BatchResponse {
                        items,
                        ..Default::default()
                    })),
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        })
    }

    #[tokio::test]
    async fn grpc_infer_records_worker_metrics() {
        let model = "wm_infer";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_ok_worker_with_metrics(
            endpoint.clone(),
            pb::Metrics {
                prefill_ms: 12.5,
                tokens_generated: 3,
                ..Default::default()
            },
        );
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service.infer(infer_request(model, "1")).await;
        assert!(resp.is_ok(), "infer must succeed: {:?}", resp.err());

        let out = crate::metrics::prometheus::gather_metrics();
        assert!(
            out.contains(r#"lite_server_prefill_ms{model="wm_infer",version="1"} 12.5"#),
            "prefill missing: {out}"
        );
        assert!(
            out.contains(r#"lite_server_tokens_generated_total{model="wm_infer",version="1"} 3"#),
            "tokens missing: {out}"
        );
    }

    #[tokio::test]
    async fn grpc_stream_records_worker_metrics() {
        let model = "wm_stream";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_worker_with_metrics(
            endpoint.clone(),
            pb::Metrics {
                prefill_ms: 9.5,
                tokens_generated: 2,
                ..Default::default()
            },
        );
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("stream must open");
        use tokio_stream::StreamExt;
        let mut s = resp.into_inner();
        while let Some(c) = s.next().await {
            c.expect("chunk must be Ok");
        }

        let out = crate::metrics::prometheus::gather_metrics();
        assert!(
            out.contains(r#"lite_server_prefill_ms{model="wm_stream",version="1"} 9.5"#),
            "prefill missing: {out}"
        );
        assert!(
            out.contains(r#"lite_server_tokens_generated_total{model="wm_stream",version="1"} 2"#),
            "tokens missing: {out}"
        );
    }

    #[tokio::test]
    async fn grpc_decoupled_records_worker_metrics() {
        let model = "wm_dec";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_worker_with_metrics(
            endpoint.clone(),
            pb::Metrics {
                prefill_ms: 5.5,
                tokens_generated: 4,
                ..Default::default()
            },
        );
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("decoupled must open");
        use tokio_stream::StreamExt;
        let mut s = resp.into_inner();
        while let Some(c) = s.next().await {
            c.expect("decoupled chunk must be Ok");
        }

        let out = crate::metrics::prometheus::gather_metrics();
        assert!(
            out.contains(r#"lite_server_prefill_ms{model="wm_dec",version="1"} 5.5"#),
            "prefill missing: {out}"
        );
        assert!(
            out.contains(r#"lite_server_tokens_generated_total{model="wm_dec",version="1"} 4"#),
            "tokens missing: {out}"
        );
    }

    #[tokio::test]
    async fn grpc_batch_records_worker_metrics() {
        let model = "wm_batch";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_batch_worker_with_metrics(
            endpoint.clone(),
            pb::Metrics {
                prefill_ms: 7.5,
                tokens_generated: 1,
                ..Default::default()
            },
        );
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .batch_infer(Request::new(pb::BatchInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                items: vec![Bytes::from_static(b"{}")],
                headers: HashMap::new(),
            }))
            .await;
        assert!(resp.is_ok(), "batch must succeed: {:?}", resp.err());

        let out = crate::metrics::prometheus::gather_metrics();
        assert!(
            out.contains(r#"lite_server_prefill_ms{model="wm_batch",version="1"} 7.5"#),
            "prefill missing: {out}"
        );
        assert!(
            out.contains(r#"lite_server_tokens_generated_total{model="wm_batch",version="1"} 1"#),
            "tokens missing: {out}"
        );
    }

    // ===== streaming callbacks (request on open; response on Done/Error;
    //       cancel/disconnect does not fire) =====
    //
    // bidi shares the identical fire_inference_request/response calls and
    // Done/Error arms — covered by stream/decoupled here + structural parity
    // (bidi's own channel-level coverage uses `bidi_open_request`, see the
    // terminal-error test below).

    /// PAIR worker answering a stream Open with one Error frame — drives the
    /// response-on-error path.
    fn spawn_stream_error_worker(endpoint: String) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let is_open = matches!(
                    req.payload,
                    Some(pb::request::Payload::Stream(pb::StreamRequest {
                        action: Some(pb::stream_request::Action::Open(_)),
                        ..
                    }))
                );
                if !is_open {
                    let ack = pb::Response {
                        uid: req.uid,
                        ..Default::default()
                    };
                    let _ = s.send(ack.encode_to_vec(), 0);
                    continue;
                }
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    continue;
                };
                let resp = pb::Response {
                    payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                        stream_id: st.stream_id.clone(),
                        payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                            message: "boom".to_string(),
                        })),
                    })),
                    ..Default::default()
                };
                let _ = s.send(resp.encode_to_vec(), 0);
            }
        })
    }

    /// Callback counting request/response fires; stashes the last response ctx
    /// so tests can assert elapsed_us is set.
    struct CountingCallback {
        req: std::sync::atomic::AtomicUsize,
        resp: std::sync::atomic::AtomicUsize,
        last_resp: std::sync::Mutex<Option<crate::callback::InferenceContext>>,
    }

    impl CountingCallback {
        fn new() -> Self {
            Self {
                req: std::sync::atomic::AtomicUsize::new(0),
                resp: std::sync::atomic::AtomicUsize::new(0),
                last_resp: std::sync::Mutex::new(None),
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::callback::Callback for CountingCallback {
        async fn on_inference_request(&self, _ctx: &crate::callback::InferenceContext) {
            self.req.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        async fn on_inference_response(&self, ctx: &crate::callback::InferenceContext) {
            self.resp.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            *self.last_resp.lock().unwrap() = Some(ctx.clone());
        }
    }

    /// Build a service whose GrpcService.callback_runner is the SHARED runner
    /// (build_service_with_canary uses a fresh unobservable one). The WM/AppState
    /// runners are separate and unused for inference callbacks.
    fn build_service_with_callback(
        registry: Arc<ModelRegistry>,
        queue: Arc<InferenceQueue>,
        cb: Arc<CallbackRunner>,
    ) -> GrpcService {
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::env::temp_dir(),
            queue,
            "error".to_string(),
            Arc::new(CallbackRunner::new()),
        ));
        let app_state = Arc::new(AppState::new(
            registry.clone(),
            wm.clone(),
            wm.inference_queue().clone(),
            crate::config::Config::default(),
            std::env::temp_dir(),
            Arc::new(CallbackRunner::new()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override: false,
            grpc_streaming: true,
            callback_runner: cb,
            shutdown_state: Arc::new(crate::server::ShutdownState::new()),
            server_timeout: Duration::from_secs(5),
            rate_limiter: Arc::new(crate::rate_limit::RateLimiter::default()),
            decoupled_idle_timeout: None,
            app_state,
            trusted: Arc::new(Vec::new()),
        })
    }

    async fn ready_service_with_worker_cb(
        model: &str,
        endpoint: String,
        cb: Arc<CallbackRunner>,
    ) -> GrpcService {
        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                model,
                "1",
                test_config(1, 0.0, 10),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        let queue = Arc::new(InferenceQueue::new());
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model(
            model,
            "1",
            &test_config(1, 0.0, 10),
            vec![],
            vec![client.clone()],
            Arc::new(OutlierState::new(1)),
            None,
        );
        let service = build_service_with_callback(registry, queue, cb);
        service
            .worker_manager
            .insert_zmq_clients_for_test(model, "1", vec![client])
            .await;
        service
    }

    async fn wait_for<F: Fn() -> bool>(cond: F, label: &str) {
        for _ in 0..60 {
            if cond() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("condition never met within ~1.5s: {}", label);
    }

    #[tokio::test]
    async fn stream_callback_fires_on_done() {
        let model = "cb_stream_done";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_worker(endpoint.clone());
        let cb = Arc::new(CountingCallback::new());
        let runner = Arc::new(CallbackRunner::new());
        runner.register(cb.clone()).await;
        let service = ready_service_with_worker_cb(model, endpoint, runner).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("stream must open");
        use tokio_stream::StreamExt;
        let mut s = resp.into_inner();
        while let Some(c) = s.next().await {
            c.expect("chunk must be Ok");
        }

        wait_for(
            || cb.req.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "req>=1",
        )
        .await;
        wait_for(
            || cb.resp.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "resp>=1",
        )
        .await;
        assert_eq!(
            cb.req.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "request fires once"
        );
        assert_eq!(
            cb.resp.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "response fires once"
        );
        let elapsed_set = cb
            .last_resp
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.elapsed_us.is_some())
            .unwrap_or(false);
        assert!(elapsed_set, "response elapsed_us must be set");
    }

    #[tokio::test]
    async fn stream_callback_fires_on_error() {
        let model = "cb_stream_err";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_error_worker(endpoint.clone());
        let cb = Arc::new(CountingCallback::new());
        let runner = Arc::new(CallbackRunner::new());
        runner.register(cb.clone()).await;
        let service = ready_service_with_worker_cb(model, endpoint, runner).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("stream must open");
        use tokio_stream::StreamExt;
        let mut s = resp.into_inner();
        // Drain ignoring the terminal Err chunk.
        while s.next().await.is_some() {}

        wait_for(
            || cb.resp.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "resp>=1",
        )
        .await;
        assert_eq!(cb.req.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(
            cb.resp.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "Error frame fires response"
        );
    }

    /// Build an in-process client bidi request stream carrying one
    /// gRPC-framed BidiOpen (then EOF → the server's close). tonic 0.13
    /// exposes `Streaming::new_request`; the body is an axum Body over an
    /// mpsc channel, so no real h2 transport is needed.
    fn bidi_open_request(
        model: &str,
        version: &str,
        initial_data: &'static [u8],
        headers: HashMap<String, String>,
    ) -> Request<Streaming<pb::BidiChunk>> {
        use bytes::BufMut;
        let open = pb::BidiChunk {
            stream_id: String::new(),
            payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
                model_name: model.to_string(),
                version: version.to_string(),
                initial_data: Bytes::from_static(initial_data),
                sequence_id: None,
                headers,
            })),
        };
        let msg = open.encode_to_vec();
        let mut framed = bytes::BytesMut::with_capacity(5 + msg.len());
        framed.put_u8(0); // uncompressed
        framed.put_u32(msg.len() as u32);
        framed.extend_from_slice(&msg);
        let (body_tx, body_rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
        body_tx
            .try_send(Ok(framed.freeze()))
            .expect("send open frame");
        drop(body_tx);
        let body = axum::body::Body::from_stream(ReceiverStream::new(body_rx));
        let mut codec = tonic::codec::ProstCodec::<pb::BidiChunk, pb::BidiChunk>::default();
        let streaming = tonic::Streaming::new_request(
            tonic::codec::Codec::decoder(&mut codec),
            body,
            None,
            None,
        );
        Request::new(streaming)
    }

    /// A worker Error frame is TERMINAL on the gRPC
    /// bidi path — the response channel must yield exactly one `Err(status)`
    /// and nothing after it. tonic's encode layer stops polling the source
    /// stream at the first `Err` item (codec/encode.rs), so a trailing
    /// `Ok(BidiClose)` is unreachable dead code; observing the channel
    /// directly fails while that dead send exists.
    #[tokio::test]
    async fn bidi_worker_error_yields_single_terminal_err() {
        use tokio_stream::StreamExt;

        let model = "bidi_fd4_terminal";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_error_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .bidi_stream(bidi_open_request(model, "1", b"{}", HashMap::new()))
            .await
            .expect("bidi must open");
        let mut s = resp.into_inner();

        let first = tokio::time::timeout(Duration::from_secs(3), s.next())
            .await
            .expect("terminal item within 3s")
            .expect("stream yields the terminal error");
        let status = first.expect_err("first item must be the error status");
        assert_eq!(status.message(), "boom");

        let rest = tokio::time::timeout(Duration::from_secs(3), async {
            let mut items = Vec::new();
            while let Some(i) = s.next().await {
                items.push(i);
            }
            items
        })
        .await
        .expect("stream must end after the terminal error");
        assert!(
            rest.is_empty(),
            "no frame may follow the terminal Err on the bidi channel, got {rest:?}"
        );
    }

    // ===== gRPC gateway-side payload JSON =====
    // validation — parity with HTTP ApiBody and h2 bidi. Malformed
    // JSON under a JSON content-type must be rejected with InvalidArgument
    // BEFORE any worker stream is opened; raw content-types pass through
    // opaque; empty payloads skip validation (Python
    // `_parse_request_json(b"")` → {}).

    fn json_ct_headers() -> HashMap<String, String> {
        let mut h = HashMap::new();
        h.insert("content-type".to_string(), "application/json".to_string());
        h
    }

    #[tokio::test]
    async fn stream_infer_rejects_malformed_json_payload() {
        let model = "fd1_stream_rej";
        let endpoint = metric_test_endpoint(model);
        // No worker thread: validation must fire before any ZMQ traffic.
        let service = ready_service_with_worker(model, endpoint).await;
        let err = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"not-json{"),
                headers: json_ct_headers(),
                sequence_id: None,
            }))
            .await
            .expect_err("malformed JSON must be rejected at the gateway");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn stream_infer_raw_content_type_bypasses_validation() {
        use tokio_stream::StreamExt;
        let model = "fd1_stream_raw";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut headers = HashMap::new();
        headers.insert(
            "content-type".to_string(),
            "application/octet-stream".to_string(),
        );
        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"\x00\xff not json"),
                headers,
                sequence_id: None,
            }))
            .await
            .expect("raw content-type must pass through opaque");
        let mut s = resp.into_inner();
        let first = tokio::time::timeout(Duration::from_secs(3), s.next())
            .await
            .expect("chunk within 3s")
            .expect("stream yields a chunk");
        assert!(
            first.is_ok(),
            "raw payload must reach the worker, got {first:?}"
        );
    }

    #[tokio::test]
    async fn decoupled_infer_rejects_malformed_json_payload() {
        let model = "fd1_dec_rej";
        let endpoint = metric_test_endpoint(model);
        let service = ready_service_with_worker(model, endpoint).await;
        let err = service
            .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"not-json{"),
                headers: json_ct_headers(),
                sequence_id: None,
            }))
            .await
            .expect_err("malformed JSON must be rejected at the gateway");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn bidi_stream_rejects_malformed_json_initial_data() {
        let model = "fd1_bidi_rej";
        let endpoint = metric_test_endpoint(model);
        let service = ready_service_with_worker(model, endpoint).await;
        let err = service
            .bidi_stream(bidi_open_request(
                model,
                "1",
                b"not-json{",
                json_ct_headers(),
            ))
            .await
            .expect_err("malformed JSON initial_data must be rejected at the gateway");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn infer_rejects_malformed_json_payload() {
        let model = "fd1_unary_rej";
        let endpoint = metric_test_endpoint(model);
        let service = ready_service_with_worker(model, endpoint).await;
        let err = service
            .infer(Request::new(pb::InferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"not-json{"),
                headers: json_ct_headers(),
                sequence_id: None,
            }))
            .await
            .expect_err("malformed JSON must be rejected at the gateway");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn infer_missing_content_type_defaults_to_json() {
        let model = "fd1_unary_missing_ct";
        let endpoint = metric_test_endpoint(model);
        let service = ready_service_with_worker(model, endpoint).await;
        let err = service
            .infer(Request::new(pb::InferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"not-json{"),
                headers: HashMap::new(), // missing CT → JSON default (parity)
                sequence_id: None,
            }))
            .await
            .expect_err("missing content-type defaults to JSON and must be validated");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn infer_empty_payload_skips_validation() {
        let model = "fd1_unary_empty";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_ok_worker(endpoint.clone());
        let service = ready_service_with_worker(model, endpoint).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let resp = service
            .infer(Request::new(pb::InferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::new(), // empty → skip (Python _parse_request_json(b"") → {})
                headers: json_ct_headers(),
                sequence_id: None,
            }))
            .await
            .expect("empty payload must not be rejected");
        assert_eq!(resp.get_ref().data.as_ref(), b"{\"ok\":true}");
    }

    // ===== gRPC inference spans must carry =====
    // body_bytes / body_kind like every HTTP handler. The wrappers set
    // them as span-creation values (request.get_ref() is in scope), so the
    // layer captures attributes in on_new_span.

    struct SpanFieldVisitor(Vec<(String, String)>);
    impl tracing::field::Visit for SpanFieldVisitor {
        fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
            self.0.push((field.name().to_string(), value.to_string()));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.push((field.name().to_string(), value.to_string()));
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .push((field.name().to_string(), format!("{:?}", value)));
        }
    }
    type SpanRecorded = std::sync::Arc<std::sync::Mutex<Vec<(String, Vec<(String, String)>)>>>;
    struct SpanRecLayer(SpanRecorded);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for SpanRecLayer {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _id: &tracing::span::Id,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut vis = SpanFieldVisitor(Vec::new());
            attrs.record(&mut vis);
            self.0
                .lock()
                .unwrap()
                .push((attrs.metadata().name().to_string(), vis.0));
        }
    }

    /// Run `f` on a dedicated thread with a span-recording dispatcher and
    /// return the captured (span name, fields) pairs. Same double-dispatch
    /// anti-poisoning trick as the HTTP span tests.
    fn with_span_recording<F: FnOnce() + Send + 'static>(
        f: F,
    ) -> Vec<(String, Vec<(String, String)>)> {
        use tracing_subscriber::layer::SubscriberExt;
        let recorded: SpanRecorded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded_thread = recorded.clone();
        let _anchor = tracing::Dispatch::new(tracing_subscriber::registry().with(SpanRecLayer(
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        )));
        let recording = tracing::Dispatch::new(
            tracing_subscriber::registry().with(SpanRecLayer(recorded_thread)),
        );
        lite_server_testkit::test_tracing::ensure_always_on_subscriber();
        let handle = std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&recording);
            f();
        });
        handle.join().expect("span test thread must not panic");
        let recorded = recorded.lock().unwrap();
        recorded.clone()
    }

    #[test]
    fn grpc_wrapper_spans_record_body_fields() {
        let spans = with_span_recording(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let service = build_service(
                    Arc::new(ModelRegistry::new()),
                    Arc::new(InferenceQueue::new()),
                );
                let mut h = HashMap::new();
                h.insert(
                    "content-type".to_string(),
                    "application/octet-stream".to_string(),
                );
                // Each RPC fails inside its impl (model not found) — the
                // wrapper span created before the impl is what we assert.
                let _ = service
                    .infer(Request::new(pb::InferRequest {
                        model_name: "m".into(),
                        version: "1".into(),
                        data: Bytes::from_static(b"\x00\x01"),
                        headers: h.clone(),
                        sequence_id: None,
                    }))
                    .await;
                let _ = service
                    .stream_infer(Request::new(pb::StreamInferRequest {
                        model_name: "m".into(),
                        version: "1".into(),
                        data: Bytes::from_static(b"\x00\x01"),
                        headers: h.clone(),
                        sequence_id: None,
                    }))
                    .await;
                let _ = service
                    .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                        model_name: "m".into(),
                        version: "1".into(),
                        data: Bytes::from_static(b"\x00\x01"),
                        headers: h.clone(),
                        sequence_id: None,
                    }))
                    .await;
                let _ = service
                    .batch_infer(Request::new(pb::BatchInferRequest {
                        model_name: "m".into(),
                        version: "1".into(),
                        items: vec![Bytes::from_static(b"\x00\x01"), Bytes::from_static(b"\x02")],
                        headers: h.clone(),
                    }))
                    .await;
            });
        });
        let inference: Vec<_> = spans.iter().filter(|(n, _)| n == "inference").collect();
        assert_eq!(
            inference.len(),
            4,
            "4 RPC wrappers must each create an inference span: {spans:?}"
        );
        for (name, fields) in &inference {
            assert!(
                fields.iter().any(|(k, v)| k == "body_kind" && v == "raw"),
                "{name} span must carry body_kind=raw; got {fields:?}"
            );
        }
        // unary/stream/decoupled: 2 bytes each; batch: Σ items = 3 bytes.
        let body_bytes: Vec<String> = inference
            .iter()
            .map(|(_, f)| {
                f.iter()
                    .find(|(k, _)| k == "body_bytes")
                    .map(|(_, v)| v.clone())
                    .unwrap_or_else(|| "missing".to_string())
            })
            .collect();
        assert_eq!(
            body_bytes,
            vec!["2", "2", "2", "3"],
            "body_bytes per RPC: {inference:?}"
        );
    }

    #[test]
    fn bidi_span_records_body_fields() {
        let spans = with_span_recording(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let model = "fd2_bidi_span";
                let endpoint = metric_test_endpoint(model);
                let service = ready_service_with_worker(model, endpoint).await;
                let mut h = HashMap::new();
                h.insert(
                    "content-type".to_string(),
                    "application/octet-stream".to_string(),
                );
                // No worker thread: the impl proceeds past span creation and
                // stalls on the dead endpoint — bound it and move on.
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    service.bidi_stream(bidi_open_request(model, "1", b"\x00\xff", h)),
                )
                .await;
            });
        });
        let inference = spans
            .iter()
            .find(|(n, _)| n == "inference")
            .expect("bidi must create an inference span");
        let fields = &inference.1;
        assert!(
            fields.iter().any(|(k, v)| k == "body_kind" && v == "raw"),
            "bidi span must carry body_kind=raw; got {fields:?}"
        );
        assert!(
            fields.iter().any(|(k, v)| k == "body_bytes" && v == "2"),
            "bidi span must carry body_bytes=2; got {fields:?}"
        );
    }

    /// With no client grpc-timeout and
    /// server.timeout disabled, the wait for the first bidi message falls
    /// back to the decoupled idle budget — a connected-but-silent client
    /// cannot pin the handler forever. (Bounded-red: the outer timeout fails
    /// this test in 2s while the wait is unbounded.)
    #[tokio::test]
    async fn bidi_first_message_wait_backstopped_by_decoupled_idle() {
        let service = build_service_full(
            Arc::new(ModelRegistry::new()),
            Arc::new(InferenceQueue::new()),
            false,
            Duration::ZERO, // server.timeout disabled → no resolved deadline
            Some(Duration::from_millis(50)),
        );
        // Client connects but never sends BidiOpen (sender held, no EOF).
        let (_body_tx, body_rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
        let body = axum::body::Body::from_stream(ReceiverStream::new(body_rx));
        let mut codec = tonic::codec::ProstCodec::<pb::BidiChunk, pb::BidiChunk>::default();
        let streaming = tonic::Streaming::new_request(
            tonic::codec::Codec::decoder(&mut codec),
            body,
            None,
            None,
        );
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            service.bidi_stream(Request::new(streaming)),
        )
        .await;
        let err = res
            .expect("RPC must return within the idle backstop")
            .expect_err("first-message wait must be reclaimed");
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn stream_callback_not_fired_on_cancel() {
        let model = "cb_stream_cancel";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_worker(endpoint.clone());
        let cb = Arc::new(CountingCallback::new());
        let runner = Arc::new(CallbackRunner::new());
        runner.register(cb.clone()).await;
        let service = ready_service_with_worker_cb(model, endpoint, runner).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("stream must open");
        // Drop the client rx immediately → the forwarder's tx.send errors on the
        // first chunk, so it breaks before the Done frame: no response callback.
        drop(resp.into_inner());

        wait_for(
            || cb.req.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "req>=1",
        )
        .await;
        // Give the forwarder a moment to observe the dropped rx and break.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            cb.req.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "request still fires on cancel"
        );
        assert_eq!(
            cb.resp.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "cancel must NOT fire response"
        );
    }

    #[tokio::test]
    async fn decoupled_callback_fires_on_done() {
        let model = "cb_dec_done";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_worker(endpoint.clone());
        let cb = Arc::new(CountingCallback::new());
        let runner = Arc::new(CallbackRunner::new());
        runner.register(cb.clone()).await;
        let service = ready_service_with_worker_cb(model, endpoint, runner).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("decoupled must open");
        use tokio_stream::StreamExt;
        let mut s = resp.into_inner();
        while let Some(c) = s.next().await {
            c.expect("decoupled chunk must be Ok");
        }

        wait_for(
            || cb.resp.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "resp>=1",
        )
        .await;
        assert_eq!(cb.req.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(
            cb.resp.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "decoupled Done fires response"
        );
    }

    #[tokio::test]
    async fn decoupled_callback_not_fired_on_cancel() {
        let model = "cb_dec_cancel";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stream_worker(endpoint.clone());
        let cb = Arc::new(CountingCallback::new());
        let runner = Arc::new(CallbackRunner::new());
        runner.register(cb.clone()).await;
        let service = ready_service_with_worker_cb(model, endpoint, runner).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("decoupled must open");
        drop(resp.into_inner());

        wait_for(
            || cb.req.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "req>=1",
        )
        .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(cb.req.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(
            cb.resp.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "cancel must NOT fire response"
        );
    }

    // ===== always-on chunk-idle reclaim =====
    //
    // A stalled stream (worker sends one chunk, then hangs) with NO client
    // deadline must be reclaimed by the always-on chunk-idle (decoupled parity),
    // not hang unbounded. The forwarder records 5xx on the idle-elapsed branch.

    /// PAIR worker that answers a stream Open with ONE chunk, then stalls — it
    /// never sends Done/close, so the server's chunk-idle reclaim must fire.
    /// Subsequent requests (the cancel on forwarder exit) are acked.
    fn spawn_stall_worker(endpoint: String) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let is_open = matches!(
                    req.payload,
                    Some(pb::request::Payload::Stream(pb::StreamRequest {
                        action: Some(pb::stream_request::Action::Open(_)),
                        ..
                    }))
                );
                if !is_open {
                    let ack = pb::Response {
                        uid: req.uid,
                        ..Default::default()
                    };
                    let _ = s.send(ack.encode_to_vec(), 0);
                    continue;
                }
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    continue;
                };
                let chunk = pb::Response {
                    payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                        stream_id: st.stream_id.clone(),
                        payload: Some(pb::stream_response::Payload::Chunk(
                            pb::StreamChunkResponse {
                                data: Bytes::from_static(b"{}"),
                                is_final: false,
                            },
                        )),
                    })),
                    ..Default::default()
                };
                let _ = s.send(chunk.encode_to_vec(), 0);
                // STALL: send no Done / close; loop acks the cancel on exit.
            }
        })
    }

    fn build_service_with_idle(
        registry: Arc<ModelRegistry>,
        queue: Arc<InferenceQueue>,
        idle: Option<Duration>,
    ) -> GrpcService {
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::env::temp_dir(),
            queue,
            "error".to_string(),
            Arc::new(CallbackRunner::new()),
        ));
        let app_state = Arc::new(AppState::new(
            registry.clone(),
            wm.clone(),
            wm.inference_queue().clone(),
            crate::config::Config::default(),
            std::env::temp_dir(),
            Arc::new(CallbackRunner::new()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override: false,
            grpc_streaming: true,
            callback_runner: Arc::new(CallbackRunner::new()),
            shutdown_state: Arc::new(crate::server::ShutdownState::new()),
            server_timeout: Duration::from_secs(5),
            rate_limiter: Arc::new(crate::rate_limit::RateLimiter::default()),
            decoupled_idle_timeout: idle,
            app_state,
            trusted: Arc::new(Vec::new()),
        })
    }

    async fn ready_service_with_worker_idle(
        model: &str,
        endpoint: String,
        idle: Option<Duration>,
    ) -> GrpcService {
        let registry = Arc::new(ModelRegistry::new());
        registry
            .register(
                model,
                "1",
                test_config(1, 0.0, 10),
                ModelType::LitAPI,
                std::env::temp_dir(),
            )
            .unwrap();
        registry.mark_ready(model, "1").unwrap();
        let queue = Arc::new(InferenceQueue::new());
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model(
            model,
            "1",
            &test_config(1, 0.0, 10),
            vec![],
            vec![client.clone()],
            Arc::new(OutlierState::new(1)),
            None,
        );
        let service = build_service_with_idle(registry, queue, idle);
        service
            .worker_manager
            .insert_zmq_clients_for_test(model, "1", vec![client])
            .await;
        service
    }

    #[tokio::test]
    async fn grpc_stream_idle_reclaims_a_stalled_stream() {
        let model = "stall_stream";
        let endpoint = metric_test_endpoint(model);
        let _w = spawn_stall_worker(endpoint.clone());
        // Short idle (200ms) so the test is fast. No grpc-timeout → the overall
        // deadline is None; the always-on chunk-idle reclaim is what fires.
        let service =
            ready_service_with_worker_idle(model, endpoint, Some(Duration::from_millis(200))).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("stream must open");

        let c5xx = REQUESTS_TOTAL.with_label_values(&[model, "1", "5xx"]);
        let before = c5xx.get();
        use tokio_stream::StreamExt;
        let mut stream = resp.into_inner();
        // Worker sends one chunk, then stalls: the always-on idle fires (~200ms),
        // the forwarder records 5xx and ends the stream (not a clean 2xx close).
        while stream.next().await.is_some() {}
        wait_for(|| c5xx.get() > before, "idle reclaim records 5xx").await;
        assert!(
            c5xx.get() > before,
            "stalled stream must be reclaimed by the always-on idle → 5xx"
        );
        // Idle reclaim → kind=idle, stream_kind=grpc_stream.
        // (The test service has streaming_metrics=false, so errors are gated
        // off; this asserts zero records. The gating matrix is covered by
        // prometheus unit tests; the gate-on behavior is covered by the SSE
        // idle case.)
        let errs = crate::metrics::prometheus::STREAM_ERRORS_TOTAL.with_label_values(&[
            model,
            "1",
            "grpc_stream",
            "idle",
        ]);
        assert_eq!(errs.get(), 0.0, "errors gated off in this test service");
    }

    /// gRPC stream client disconnect (tx.send Err → downstream stops draining)
    /// → STREAM_CANCELLED_TOTAL +1, REQUESTS_TOTAL stays 2xx.
    #[tokio::test]
    async fn should_record_stream_cancelled_on_client_disconnect() {
        use crate::metrics::prometheus::STREAM_CANCELLED_TOTAL;
        let model = "met_stream_cancel";
        let endpoint = metric_test_endpoint(model);
        // spawn_stall_worker: Open → one chunk, then stall — after the
        // forwarder gets a chunk from recv_chunk, tx.send fails because the
        // downstream was dropped → break (cancel).
        let _worker = spawn_stall_worker(endpoint.clone());
        let mut service = ready_service_with_worker(model, endpoint).await;
        // cancelled is gated by streaming_metrics — off by default in the test
        // service, enabled explicitly here.
        service.streaming_metrics = true;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let canc = STREAM_CANCELLED_TOTAL.with_label_values(&[model, "1", "grpc"]);
        let req = REQUESTS_TOTAL.with_label_values(&[model, "1", "2xx"]);
        let canc_before = canc.get();
        let req_before = req.get();

        let resp = service
            .stream_infer(Request::new(pb::StreamInferRequest {
                model_name: model.to_string(),
                version: "1".to_string(),
                data: Bytes::from_static(b"{}"),
                headers: HashMap::new(),
                sequence_id: None,
            }))
            .await
            .expect("stream must open");

        // The client drops the response immediately without draining → tx.send Err.
        drop(resp.into_inner());
        wait_for(|| canc.get() >= canc_before + 1.0, "stream cancelled").await;
        assert_eq!(
            canc.get(),
            canc_before + 1.0,
            "client disconnect must count cancelled (gRPC stream)"
        );
        assert_eq!(
            req.get(),
            req_before + 1.0,
            "disconnect keeps 2xx family + separate cancel counter"
        );
    }

    // ===== gRPC stream span covers the whole stream + stream_id =====

    /// Captures on_new_span/on_record fields and on_enter order to verify the
    /// forward task runs inside the inference span (one span covers
    /// open→stream→close) and stream_id is recorded.
    #[derive(Default)]
    struct G3Rec {
        names: std::collections::HashMap<tracing::span::Id, String>,
        fields: std::collections::HashMap<tracing::span::Id, Vec<(String, String)>>,
        enters: Vec<tracing::span::Id>,
    }
    struct G3Layer(std::sync::Arc<std::sync::Mutex<G3Rec>>);
    #[derive(Default)]
    struct G3Collector(Vec<(String, String)>);
    impl tracing::field::Visit for G3Collector {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .push((field.name().to_string(), format!("{value:?}")));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.push((field.name().to_string(), value.to_string()));
        }
        fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
            self.0.push((field.name().to_string(), value.to_string()));
        }
        fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
            self.0.push((field.name().to_string(), value.to_string()));
        }
        fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
            self.0.push((field.name().to_string(), value.to_string()));
        }
    }
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for G3Layer {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            id: &tracing::span::Id,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut rec = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let mut collector = G3Collector::default();
            attrs.record(&mut collector);
            rec.names
                .insert(id.clone(), attrs.metadata().name().to_string());
            rec.fields
                .entry(id.clone())
                .or_default()
                .extend(collector.0);
        }
        fn on_record(
            &self,
            id: &tracing::span::Id,
            values: &tracing::span::Record<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut rec = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let mut collector = G3Collector::default();
            values.record(&mut collector);
            rec.fields
                .entry(id.clone())
                .or_default()
                .extend(collector.0);
        }
        fn on_enter(
            &self,
            id: &tracing::span::Id,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .enters
                .push(id.clone());
        }
    }

    /// Assertion helper: the inference span exists, stream_id is recorded, and
    /// the forward task entered it.
    fn assert_forwarder_span(rec: &G3Rec) {
        let mut inf_id = None;
        let mut stream_id = None;
        for (id, name) in &rec.names {
            if name != "inference" {
                continue;
            }
            inf_id = Some(id.clone());
            if let Some(fields) = rec.fields.get(id) {
                stream_id = fields
                    .iter()
                    .find(|(k, _)| k == "stream_id")
                    .map(|(_, v)| v.clone());
            }
        }
        let id = inf_id.expect("inference span must exist");
        let sid = stream_id.expect("stream_id must be recorded on the inference span");
        assert!(
            !sid.is_empty() && sid != "Empty",
            "stream_id must be non-empty, got {sid:?}"
        );
        assert!(
            rec.enters.contains(&id),
            "forwarder task must run inside the inference span (instrument)"
        );
    }

    #[test]
    fn grpc_stream_span_covers_forwarder_with_stream_id() {
        use tracing_subscriber::layer::SubscriberExt;
        let recorded: std::sync::Arc<std::sync::Mutex<G3Rec>> = Default::default();
        let recording =
            tracing::Dispatch::new(tracing_subscriber::registry().with(G3Layer(recorded.clone())));
        lite_server_testkit::test_tracing::ensure_always_on_subscriber();
        let handle = std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&recording);
            // Same approach as g5_close_log_carries_chunks_field: rebuild while
            // the scoped default is in effect — other tests may have cached the
            // inference span callsite's interest as NEVER (the macro short-
            // circuits and the scoped dispatch is no longer consulted); during
            // the rebuild DISPATCHERS includes this scoped dispatch, so the
            // interest is recomputed as sometimes/always and the span
            // necessarily reaches this layer.
            tracing::callsite::rebuild_interest_cache();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let model = "g3_stream";
                let endpoint = metric_test_endpoint(model);
                let _w = spawn_stream_worker(endpoint.clone());
                let service = ready_service_with_worker(model, endpoint).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
                let resp = service
                    .stream_infer(Request::new(pb::StreamInferRequest {
                        model_name: model.to_string(),
                        version: "1".to_string(),
                        data: Bytes::from_static(b"{}"),
                        headers: HashMap::new(),
                        sequence_id: None,
                    }))
                    .await
                    .expect("stream must open");
                use tokio_stream::StreamExt;
                let mut stream = resp.into_inner();
                while stream.next().await.is_some() {}
            });
        });
        handle.join().expect("g3 stream thread must not panic");
        assert_forwarder_span(&recorded.lock().unwrap());
    }

    #[test]
    fn grpc_decoupled_span_covers_forwarder_with_stream_id() {
        use tracing_subscriber::layer::SubscriberExt;
        let recorded: std::sync::Arc<std::sync::Mutex<G3Rec>> = Default::default();
        let recording =
            tracing::Dispatch::new(tracing_subscriber::registry().with(G3Layer(recorded.clone())));
        lite_server_testkit::test_tracing::ensure_always_on_subscriber();
        let handle = std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&recording);
            // Same approach as g5_close_log_carries_chunks_field: rebuild while
            // the scoped default is in effect — other tests may have cached the
            // inference span callsite's interest as NEVER (the macro short-
            // circuits and the scoped dispatch is no longer consulted); during
            // the rebuild DISPATCHERS includes this scoped dispatch, so the
            // interest is recomputed as sometimes/always and the span
            // necessarily reaches this layer.
            tracing::callsite::rebuild_interest_cache();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let model = "g3_decoupled";
                let endpoint = metric_test_endpoint(model);
                let _w = spawn_stream_worker(endpoint.clone());
                let service = ready_service_with_worker(model, endpoint).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
                let resp = service
                    .decoupled_infer(Request::new(pb::DecoupledInferRequest {
                        model_name: model.to_string(),
                        version: "1".to_string(),
                        data: Bytes::from_static(b"{}"),
                        headers: HashMap::new(),
                        sequence_id: None,
                    }))
                    .await
                    .expect("decoupled must open");
                use tokio_stream::StreamExt;
                let mut s = resp.into_inner();
                while s.next().await.is_some() {}
            });
        });
        handle.join().expect("g3 decoupled thread must not panic");
        assert_forwarder_span(&recorded.lock().unwrap());
    }

    #[test]
    fn grpc_bidi_span_covers_forwarder_with_stream_id() {
        use tracing_subscriber::layer::SubscriberExt;
        let recorded: std::sync::Arc<std::sync::Mutex<G3Rec>> = Default::default();
        let recording =
            tracing::Dispatch::new(tracing_subscriber::registry().with(G3Layer(recorded.clone())));
        lite_server_testkit::test_tracing::ensure_always_on_subscriber();
        let handle = std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&recording);
            // Same approach as g5_close_log_carries_chunks_field: rebuild while
            // the scoped default is in effect — other tests may have cached the
            // inference span callsite's interest as NEVER (the macro short-
            // circuits and the scoped dispatch is no longer consulted); during
            // the rebuild DISPATCHERS includes this scoped dispatch, so the
            // interest is recomputed as sometimes/always and the span
            // necessarily reaches this layer.
            tracing::callsite::rebuild_interest_cache();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let model = "g3_bidi";
                let endpoint = metric_test_endpoint(model);
                let _w = spawn_stream_worker(endpoint.clone());
                let service = ready_service_with_worker(model, endpoint).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
                let resp = service
                    .bidi_stream(bidi_open_request(model, "1", b"{}", HashMap::new()))
                    .await
                    .expect("bidi must open");
                use tokio_stream::StreamExt;
                let mut s = resp.into_inner();
                while s.next().await.is_some() {}
            });
        });
        handle.join().expect("g3 bidi thread must not panic");
        assert_forwarder_span(&recorded.lock().unwrap());
    }
}
