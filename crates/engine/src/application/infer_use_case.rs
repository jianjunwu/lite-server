//! Unary inference use case.
//!
//! The transport adapter validates identifiers, extracts the version pin,
//! authenticates, applies rate limits, and builds T2/T3; this use case owns
//! the registry-facing decisions in between — model/version resolution, the
//! readiness and capability gates' registry reads — plus what happens next:
//! assemble the worker metadata, submit to the inference queue, and wait for
//! the worker's response under the attempt's deadline and cancellation token.
//!
//! It is a strangler seam: the handler no longer reaches the registry,
//! the queue, or worker meta construction directly, so a later slice can
//! substitute a fake queue in application-level tests.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::application::deps::InferenceDeps;
use crate::application::execution_context::ExecutionContext;
use crate::application::request_meta::build_request_meta_resolved;
use crate::application::resolved_request::ResolvedRequest;
use crate::config::AuthPolicy;
use crate::domain::CapabilitySet;
use crate::error::AppError;
use crate::inference_queue::{QueueError, QueueItem};
use crate::registry::types::ModelVersion;
use crate::request_context::RequestContext;
use crate::sequence_lifecycle::{SequenceLifecycleError, SequenceRequest};
use bytes::Bytes;
use liteserver_proto::liteserver as pb;

/// Outcome of pre-dispatch version resolution.
#[derive(Debug)]
pub struct ResolvedVersion {
    /// The version the request will be dispatched to.
    pub version: String,
    /// The `x-lite-version` pin when it was honored; callers record it
    /// on their inference span.
    pub honored_pin: Option<String>,
}

/// Unary inference orchestration.
pub struct InferUseCase {
    deps: Arc<InferenceDeps>,
}

impl InferUseCase {
    pub fn new(deps: Arc<InferenceDeps>) -> Self {
        Self { deps }
    }

    /// Pre-dispatch version resolution.
    ///
    /// Precedence: explicit version > `x-lite-version` pin
    /// (features.canary_override=on) > weighted routing pick > active
    /// version. The pin arrives already extracted from the transport headers;
    /// resolution itself is transport-neutral. The only side effect is the
    /// coarse LRU touch, a no-op for unknown versions.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] when the `x-lite-version` pin is
    /// not a valid version string, and [`AppError::ModelNotFound`] when the
    /// pinned version is not loaded or the model has no active version to
    /// fall back to.
    pub fn resolve_version(
        &self,
        model_name: &str,
        requested: Option<String>,
        pin: Option<&str>,
    ) -> Result<ResolvedVersion, AppError> {
        // With the feature off, the pin takes no part in
        // resolution (debug log, not even validated), matching gRPC
        // canary_pin.
        let pin = match pin {
            Some(p) if !self.deps.config.features.canary_override => {
                tracing::debug!(
                    model = %model_name,
                    pinned_version = %p,
                    "x-lite-version pin ignored (features.canary_override=false)"
                );
                None
            }
            other => other,
        };
        let (resolved, honored_pin) = match requested {
            Some(v) => (v, None),
            None => {
                if let Some(pin) = pin {
                    // Same guard as versioned URL paths — an invalid pin is
                    // rejected (400), not silently honored or fallen back.
                    crate::validation::version_id(pin)?;
                    // A missing pinned version is a 404, distinct from
                    // the 503 used for a version that exists but is not ready.
                    if self.deps.registry.get(model_name, Some(pin)).is_none() {
                        return Err(AppError::ModelNotFound(format!(
                            "{} version {} not found",
                            model_name, pin
                        )));
                    }
                    (pin.to_string(), Some(pin.to_string()))
                } else if let Some(picked) = self.deps.registry.routing_pick(model_name) {
                    (picked, None)
                } else {
                    (
                        self.deps
                            .registry
                            .active_version(model_name)
                            .ok_or_else(|| {
                                AppError::ModelNotFound(format!(
                                    "{} has no active version",
                                    model_name
                                ))
                            })?,
                        None,
                    )
                }
            }
        };
        self.deps.registry.touch_last_used(model_name, &resolved);
        Ok(ResolvedVersion {
            version: resolved,
            honored_pin,
        })
    }

    /// The registry entry for a resolved (model, version) pair. The
    /// transport's policy, capability, and worker-count gates read the
    /// returned snapshot instead of reaching into the registry.
    #[must_use]
    pub fn model_version(&self, model_name: &str, version: Option<&str>) -> Option<ModelVersion> {
        self.deps.registry.get(model_name, version)
    }

    /// Readiness gate for a resolved (model, version) pair.
    #[must_use]
    pub fn is_ready(&self, model_name: &str, version: &str) -> bool {
        self.deps.registry.is_ready(model_name, Some(version))
    }

    /// Capabilities advertised by the model's active version. `None` when the
    /// model is unknown or no worker has declared a set — both mean the typed
    /// OpenAI branch must not engage.
    #[must_use]
    pub fn active_capabilities(&self, model_name: &str) -> Option<CapabilitySet> {
        self.deps
            .registry
            .get(model_name, None)
            .and_then(|mv| mv.capabilities)
    }

    /// Auth policy of the model's active version. `None` when the model is
    /// unknown or declares none; both mean there is no per-model gate to
    /// enforce.
    #[must_use]
    pub fn active_auth_policy(&self, model_name: &str) -> Option<AuthPolicy> {
        self.deps
            .registry
            .get(model_name, None)
            .and_then(|mv| mv.policies.auth)
    }

    /// Submit one resolved request and await the worker's unary response.
    ///
    /// Failure paths record their own request-end metric exactly as the
    /// previous handler code did; success returns the protobuf response for
    /// the transport adapter to render.
    ///
    /// # Cancel Safety
    ///
    /// Dropping the future cancels the attempt token and abandons the queue
    /// wait. An item still queued when its waiter disappears or the token
    /// fires is skipped before dispatch; an already-dispatched worker call
    /// runs to completion and its response is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Validation`] for an invalid resolved version or a
    /// sequence boundary flag without a `sequence_id`,
    /// [`AppError::ModelNotFound`] when the version left the registry,
    /// [`AppError::ModelNotReady`] when no live worker can take the
    /// request, [`AppError::QueueFull`] on admission overflow (queue or
    /// sequence lifecycle), [`AppError::Conflict`] on a sequence lifecycle
    /// state violation, [`AppError::InferenceTimeout`] when the deadline
    /// fires, and [`AppError::BadGateway`] when the worker transport fails.
    pub async fn execute(
        &self,
        t1: &RequestContext,
        t2: &ResolvedRequest,
        t3: &ExecutionContext,
        payload: Bytes,
        started_at: Instant,
    ) -> Result<pb::Response, AppError> {
        self.execute_inner(t1, t2, t3, payload, started_at, None)
            .await
    }

    /// Submit one typed OpenAI request under an explicit operation selector.
    ///
    /// The worker receives the serialized typed request and answers through
    /// the same unary response frame; scheduling, deadline, and cancellation
    /// behavior are identical to the native path.
    ///
    /// # Cancel Safety
    ///
    /// Same contract as [`Self::execute`].
    ///
    /// # Errors
    ///
    /// Identical to [`Self::execute`].
    pub async fn execute_operation(
        &self,
        t1: &RequestContext,
        t2: &ResolvedRequest,
        t3: &ExecutionContext,
        operation: &str,
        payload: Bytes,
        started_at: Instant,
    ) -> Result<pb::Response, AppError> {
        self.execute_inner(t1, t2, t3, payload, started_at, Some(operation))
            .await
    }

    async fn execute_inner(
        &self,
        t1: &RequestContext,
        t2: &ResolvedRequest,
        t3: &ExecutionContext,
        payload: Bytes,
        started_at: Instant,
        operation: Option<&str>,
    ) -> Result<pb::Response, AppError> {
        // Dropping this future (client disconnect, task abort) must cancel the
        // attempt, not just drop the response receiver: the queue observes the
        // token and skips an item nobody can receive.
        let _cancel_on_drop = t3.cancellation().clone().drop_guard();
        let uid = format!(
            "{}_{}-{}-{}",
            t2.model,
            t2.version,
            uuid::Uuid::new_v4(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let meta = build_request_meta_resolved(t1, t2, t3, payload, operation);
        // Sequence lifecycle admission precedes the queue submission: a
        // client-declared boundary holds a reservation that commits only when
        // the worker's response proves the transition landed. Admission runs
        // before the submit, and the reservation rides the QueueItem, so a
        // submission failure drops the item — and with it the reservation,
        // rolling the transition back with no explicit unwind path.
        let sequence_reservation = {
            let lifecycle = self.deps.inference_queue.sequence_registry().lifecycle();
            match lifecycle.admit(&SequenceRequest {
                model: t2.model.as_str(),
                version: t2.version.as_str(),
                sequence_id: crate::sequence::normalize_sequence_id(meta.sequence_id.as_deref()),
                start: meta.sequence_start.unwrap_or(false),
                end: meta.sequence_end.unwrap_or(false),
            }) {
                Ok(reservation) => reservation,
                Err(err) => {
                    let error = sequence_lifecycle_error(err);
                    self.record_failure(t2, started_at, &error);
                    return Err(error);
                }
            }
        };
        // Keep the generated uid after the item takes ownership: the
        // cancellation/timeout branches below need it to tell the worker to
        // stop computing for a waiter that is already gone.
        let request_uid = uid.clone();
        let (response_tx, response_rx) = oneshot::channel();
        let item = QueueItem {
            uid,
            data: meta.payload.clone(),
            meta: Some(Arc::new(meta)),
            response_tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: Some(tracing::Span::current()),
            cancellation: Some(t3.cancellation().clone()),
            sequence_reservation,
        };

        match self
            .deps
            .inference_queue
            .try_submit(t2.model.as_str(), t2.version.as_str(), item)
        {
            Ok(()) => {}
            Err(error) => {
                let error = match error {
                    QueueError::Full => {
                        AppError::QueueFull(format!("Queue full for {} {}", t2.model, t2.version))
                    }
                    // In direct mode, an unknown/ejected worker id is a client
                    // error, not a queue outage.
                    QueueError::InvalidWorker { detail } => AppError::Validation(detail),
                    // Crash-death gate: every worker process exited → fail
                    // fast with 503 instead of hanging to the request timeout.
                    QueueError::NoLiveWorkers { detail } => AppError::ModelNotReady(detail),
                    _ => AppError::ModelNotReady(format!(
                        "Queue not available for {} {}",
                        t2.model, t2.version
                    )),
                };
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
        }

        // Bound the wait by the attempt deadline; no deadline
        // means unbounded. The T3 token races the wait so a cancelled attempt
        // stops promptly.
        let remaining = crate::deadline::remaining(t3.deadline_unix_ns());
        let wait = async {
            match remaining {
                Some(timeout) => tokio::time::timeout(timeout, response_rx).await,
                None => Ok(response_rx.await),
            }
        };
        tokio::pin!(wait);
        let response = tokio::select! {
            biased;
            _ = t3.cancellation().cancelled() => {
                tracing::error!("Inference request cancelled");
                self.deps.inference_queue.cancel_request(
                    t2.model.as_str(),
                    t2.version.as_str(),
                    &request_uid,
                    "client_cancel",
                );
                let error = AppError::InferenceTimeout("request cancelled".to_string());
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
            result = &mut wait => result,
        };
        let response = match response {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => {
                // A closed response channel (worker crash/recycle) is
                // "upstream unavailable" — 502, matching gRPC Unavailable.
                tracing::error!("Response channel closed");
                let error = AppError::BadGateway("response channel closed".to_string());
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
            Err(_) => {
                tracing::error!(
                    timeout_secs = %remaining.unwrap_or_default().as_secs(),
                    elapsed_ms = %started_at.elapsed().as_millis(),
                    "Inference request timed out"
                );
                self.deps.inference_queue.cancel_request(
                    t2.model.as_str(),
                    t2.version.as_str(),
                    &request_uid,
                    "timeout",
                );
                let error = AppError::InferenceTimeout("request timeout".to_string());
                self.record_failure(t2, started_at, &error);
                return Err(error);
            }
        };

        self.deps.metrics.record_worker_metrics(
            t2.model.as_str(),
            t2.version.as_str(),
            response.metrics.as_ref(),
        );
        Ok(response)
    }

    fn record_failure(&self, t2: &ResolvedRequest, started_at: Instant, error: &AppError) {
        let (model, version) =
            crate::metrics::prometheus::reject_labels(true, t2.model.as_str(), t2.version.as_str());
        self.deps.metrics.record_request_end(
            model,
            version,
            status_family(error.http_status().as_u16()),
            started_at.elapsed().as_secs_f64(),
        );
    }
}

fn status_family(status: u16) -> &'static str {
    match status / 100 {
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        _ => "5xx",
    }
}

/// Map a lifecycle admission rejection onto the client-facing error. The
/// messages describe the contract violation without echoing the
/// `sequence_id` or any internal registry state — the detail string is the
/// message the client receives.
fn sequence_lifecycle_error(err: SequenceLifecycleError) -> AppError {
    match err {
        SequenceLifecycleError::MissingSequenceId => AppError::Validation(
            "sequence_start or sequence_end requires a non-empty sequence_id".to_string(),
        ),
        SequenceLifecycleError::AtCapacity => {
            AppError::QueueFull("sequence lifecycle capacity reached".to_string())
        }
        SequenceLifecycleError::SequenceNotOpen => {
            AppError::Conflict("no open sequence for the given sequence_id".to_string())
        }
        SequenceLifecycleError::SequenceAlreadyOpen => {
            AppError::Conflict("the sequence is already open for the given sequence_id".to_string())
        }
        SequenceLifecycleError::SequenceInProgress => AppError::Conflict(
            "a start or end is already in progress for the given sequence_id".to_string(),
        ),
        SequenceLifecycleError::SequenceClosed => {
            AppError::Conflict("the sequence is closed for the given sequence_id".to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::config::{Config, ModelConfig, ModelPolicies};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::types::ModelType;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use std::collections::HashMap;
    use std::path::PathBuf;

    fn use_case(registry: Arc<ModelRegistry>, canary_override: bool) -> InferUseCase {
        use_case_with_queue(registry, canary_override, Arc::new(InferenceQueue::new()))
    }

    fn use_case_with_queue(
        registry: Arc<ModelRegistry>,
        canary_override: bool,
        queue: Arc<InferenceQueue>,
    ) -> InferUseCase {
        let callback_runner = Arc::new(CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            PathBuf::new(),
            queue.clone(),
            "warn".to_string(),
            callback_runner,
        ));
        let mut config = Config::default();
        config.features.canary_override = canary_override;
        InferUseCase::new(Arc::new(InferenceDeps::new(
            registry,
            worker_manager,
            queue,
            config,
            PathBuf::new(),
        )))
    }

    fn register_ready(registry: &ModelRegistry, model: &str, versions: &[&str]) {
        for version in versions {
            registry
                .register(
                    model,
                    version,
                    ModelConfig::default(),
                    ModelType::LitAPI,
                    PathBuf::new(),
                )
                .unwrap();
            registry.mark_ready(model, version).unwrap();
        }
    }

    #[test]
    fn explicit_version_wins_over_pin_and_weights() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1", "2"]);
        registry
            .set_weights("m", &HashMap::from([("2".to_string(), 100u32)]))
            .unwrap();
        let uc = use_case(registry, true);
        let resolved = uc.resolve_version("m", Some("1".to_string()), Some("2"));
        let resolved = resolved.unwrap();
        assert_eq!(resolved.version, "1");
        assert_eq!(resolved.honored_pin, None);
    }

    #[test]
    fn pin_is_honored_only_with_the_feature_on() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1", "2"]);
        registry
            .set_weights("m", &HashMap::from([("2".to_string(), 100u32)]))
            .unwrap();

        let on = use_case(registry.clone(), true);
        let resolved = on.resolve_version("m", None, Some("1")).unwrap();
        assert_eq!(resolved.version, "1");
        assert_eq!(resolved.honored_pin.as_deref(), Some("1"));

        let off = use_case(registry, false);
        let resolved = off.resolve_version("m", None, Some("1")).unwrap();
        assert_eq!(resolved.version, "2", "switch off → weights decide");
        assert_eq!(resolved.honored_pin, None);
    }

    #[test]
    fn invalid_pin_is_rejected_only_with_the_feature_on() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        registry.activate_version("m", "1").unwrap();

        let on = use_case(registry.clone(), true);
        let err = on.resolve_version("m", None, Some("a/b")).unwrap_err();
        assert!(matches!(err, AppError::Validation(_)), "got {err:?}");

        // Switch off: the pin is ignored entirely, not even validated.
        let off = use_case(registry, false);
        let resolved = off.resolve_version("m", None, Some("a/b")).unwrap();
        assert_eq!(resolved.version, "1");
        assert_eq!(resolved.honored_pin, None);
    }

    #[test]
    fn unknown_pinned_version_is_not_found() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        registry.activate_version("m", "1").unwrap();
        let uc = use_case(registry, true);
        let err = uc.resolve_version("m", None, Some("2")).unwrap_err();
        assert!(matches!(err, AppError::ModelNotFound(_)), "got {err:?}");
    }

    #[test]
    fn active_fallback_and_unknown_model() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        registry.activate_version("m", "1").unwrap();
        let uc = use_case(registry, false);
        let resolved = uc.resolve_version("m", None, None).unwrap();
        assert_eq!(resolved.version, "1");
        assert_eq!(resolved.honored_pin, None);

        let err = uc.resolve_version("ghost", None, None).unwrap_err();
        assert!(matches!(err, AppError::ModelNotFound(_)), "got {err:?}");
    }

    #[test]
    fn registry_gates_read_the_resolved_pair() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        registry.activate_version("m", "1").unwrap();
        registry.set_policies(
            "m",
            "1",
            Some(ModelPolicies {
                auth: Some(AuthPolicy {
                    header: "x-api-key".to_string(),
                    keys: vec!["secret".to_string()],
                }),
                ..Default::default()
            }),
        );
        let uc = use_case(registry, false);

        assert!(uc.model_version("m", Some("1")).is_some());
        assert!(uc.model_version("m", Some("2")).is_none());
        assert!(uc.model_version("ghost", None).is_none());
        assert!(uc.is_ready("m", "1"));
        assert!(!uc.is_ready("m", "2"));
        assert_eq!(
            uc.active_auth_policy("m").map(|p| p.header),
            Some("x-api-key".to_string())
        );
        assert!(uc.active_auth_policy("ghost").is_none());
        assert!(uc.active_capabilities("m").is_none());
    }

    // ===== Sequence lifecycle admission =====

    fn t1() -> RequestContext {
        RequestContext {
            request_id: crate::request_context::RequestId::try_new("rid-seq").unwrap(),
            client_ip: "10.0.0.7".to_string(),
            trace_cx: opentelemetry::Context::new(),
            protocol: crate::callback::Protocol::Http,
            principal: None,
        }
    }

    fn t2_with_sequence(
        sequence_id: Option<&str>,
        sequence_start: Option<bool>,
        sequence_end: Option<bool>,
    ) -> ResolvedRequest {
        use crate::application::ir::{
            ClientProtocol, EnvelopeMeta, EnvelopePayload, InferEnvelope, NativeEnvelope,
            ProtocolHeaders,
        };
        let mut headers = ProtocolHeaders::default();
        if let Some(id) = sequence_id {
            headers.insert("x-sequence-id", id);
        }
        // The KServe protocol is the only public ingress that populates the
        // sequence markers, so the admission tests model exactly that path.
        let protocol = ClientProtocol::Kserve;
        ResolvedRequest::resolve(
            crate::application::resolved_request::ResolvedRequestParts::builder(
                crate::request_context::RequestId::try_new("rid-seq").unwrap(),
                "10.0.0.7".to_string(),
                protocol,
                ids::ModelId::try_new("m").unwrap(),
                ids::VersionId::try_new("1").unwrap(),
                ids::RouteId::try_new("/predict").unwrap(),
                ModelConfig::default(),
                InferEnvelope::new(
                    EnvelopeMeta {
                        path: "/predict".to_string(),
                        protocol,
                        headers,
                        sequence_start,
                        sequence_end,
                        ..Default::default()
                    },
                    EnvelopePayload::Native(NativeEnvelope {
                        payload: Bytes::from_static(b"{}"),
                        content_type: None,
                    }),
                ),
            )
            .build(),
        )
    }

    fn t3() -> ExecutionContext {
        ExecutionContext::new(
            crate::application::execution_context::ExecutionContextParts::builder().build(),
        )
    }

    fn lifecycle_of(queue: &InferenceQueue) -> Arc<crate::sequence_lifecycle::SequenceLifecycle> {
        queue.sequence_registry().lifecycle().clone()
    }

    fn admit_and_commit(lc: &Arc<crate::sequence_lifecycle::SequenceLifecycle>, id: &str) {
        lc.admit(&SequenceRequest {
            model: "m",
            version: "1",
            sequence_id: Some(id),
            start: true,
            end: false,
        })
        .unwrap()
        .expect("start reservation")
        .success();
    }

    #[tokio::test]
    async fn sequence_start_without_id_is_validation() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        let queue = Arc::new(InferenceQueue::new());
        let uc = use_case_with_queue(registry, false, queue.clone());
        let t2 = t2_with_sequence(None, Some(true), None);

        let err = uc
            .execute(&t1(), &t2, &t3(), Bytes::from_static(b"{}"), Instant::now())
            .await
            .unwrap_err();

        assert!(matches!(err, AppError::Validation(_)), "got {err:?}");
        assert!(
            lifecycle_of(&queue).is_empty(),
            "a rejected admission must not leave lifecycle state behind"
        );
    }

    #[tokio::test]
    async fn sequence_end_without_open_sequence_is_conflict() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        let queue = Arc::new(InferenceQueue::new());
        let uc = use_case_with_queue(registry, false, queue);
        let t2 = t2_with_sequence(Some("seq-1"), None, Some(true));

        let err = uc
            .execute(&t1(), &t2, &t3(), Bytes::from_static(b"{}"), Instant::now())
            .await
            .unwrap_err();

        let AppError::Conflict(msg) = err else {
            panic!("expected Conflict, got {err:?}");
        };
        assert!(
            !msg.contains("seq-1"),
            "the client-facing message must not echo the sequence id: {msg}"
        );
    }

    #[tokio::test]
    async fn duplicate_start_on_open_sequence_is_conflict() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        let queue = Arc::new(InferenceQueue::new());
        admit_and_commit(&lifecycle_of(&queue), "seq-1");
        let uc = use_case_with_queue(registry, false, queue);
        let t2 = t2_with_sequence(Some("seq-1"), Some(true), None);

        let err = uc
            .execute(&t1(), &t2, &t3(), Bytes::from_static(b"{}"), Instant::now())
            .await
            .unwrap_err();

        assert!(matches!(err, AppError::Conflict(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn plain_request_on_closed_sequence_is_conflict() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        let queue = Arc::new(InferenceQueue::new());
        let lc = lifecycle_of(&queue);
        admit_and_commit(&lc, "seq-1");
        // Close the open sequence directly; the request below carries no
        // boundary flags, so it must hit the Closed state, not admit.
        lc.admit(&SequenceRequest {
            model: "m",
            version: "1",
            sequence_id: Some("seq-1"),
            start: false,
            end: true,
        })
        .unwrap()
        .expect("end reservation")
        .success();
        let uc = use_case_with_queue(registry, false, queue);
        let t2 = t2_with_sequence(Some("seq-1"), None, None);

        let err = uc
            .execute(&t1(), &t2, &t3(), Bytes::from_static(b"{}"), Instant::now())
            .await
            .unwrap_err();

        assert!(matches!(err, AppError::Conflict(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn lifecycle_at_capacity_maps_to_queue_full() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        // Two-entry lifecycle: seed both slots with live sequences.
        let queue = Arc::new(InferenceQueue::with_sequence(
            Arc::new(crate::sequence::SequenceRegistry::new(
                std::time::Duration::from_secs(3600),
                2,
            )),
            crate::inference_queue::BalanceConfig::default(),
        ));
        admit_and_commit(&lifecycle_of(&queue), "seq-1");
        admit_and_commit(&lifecycle_of(&queue), "seq-2");
        let uc = use_case_with_queue(registry, false, queue);
        let t2 = t2_with_sequence(Some("seq-3"), Some(true), None);

        let err = uc
            .execute(&t1(), &t2, &t3(), Bytes::from_static(b"{}"), Instant::now())
            .await
            .unwrap_err();

        assert!(matches!(err, AppError::QueueFull(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn queue_submit_failure_rolls_back_the_reservation() {
        let registry = Arc::new(ModelRegistry::new());
        register_ready(&registry, "m", &["1"]);
        // No model registered on the queue: admission succeeds, the submit
        // fails, and dropping the item must roll the start back.
        let queue = Arc::new(InferenceQueue::new());
        let uc = use_case_with_queue(registry, false, queue.clone());
        let t2 = t2_with_sequence(Some("seq-1"), Some(true), None);

        let err = uc
            .execute(&t1(), &t2, &t3(), Bytes::from_static(b"{}"), Instant::now())
            .await
            .unwrap_err();

        assert!(matches!(err, AppError::ModelNotReady(_)), "got {err:?}");
        assert!(
            lifecycle_of(&queue).is_empty(),
            "the dropped item's reservation must roll the start back"
        );
    }
}
