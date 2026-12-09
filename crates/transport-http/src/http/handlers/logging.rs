//! `GET/POST /v2/logging` — Triton-shaped runtime control over the Rust
//! core's log level.
//!
//! The endpoint speaks the Triton field subset (`log_file`, `log_info`,
//! `log_warning`, `log_error`, `log_verbose_level`, `log_format`) and maps
//! it onto the leveled filters the core can actually express; combinations a
//! level filter cannot represent are rejected instead of approximated. Log
//! destinations and the log format stay startup-only configuration (501 on
//! a network write), a valid `RUST_LOG` locks the endpoint (409), and a
//! process whose tracing subscriber is externally owned reports 503. The
//! route is Admin-classified by default (fail-closed), so the standard
//! access-control middleware and the cross-site CSRF guard apply with no
//! per-route wiring.

use super::*;
use crate::http::context::HttpContext;
use crate::http::state::AppState;
use axum::{extract::State, response::Json};
use serde_json::{json, Value};
use std::sync::Arc;
use transport_common::log_control::{LogLevel, LogLevelControl};

/// Optional fields are absent only when the key is missing. An explicit JSON
/// null is a type error, not another spelling of "leave this unchanged".
fn non_null_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    let value = <Value as serde::Deserialize>::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom("field must not be null"));
    }
    T::deserialize(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

/// Partial update body. `deny_unknown_fields` keeps typos from silently
/// no-op'ing; serde type mismatches surface as the standard 400 body via
/// [`ApiJson`].
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingUpdate {
    #[serde(default, deserialize_with = "non_null_option")]
    pub log_file: Option<String>,
    #[serde(default, deserialize_with = "non_null_option")]
    pub log_info: Option<bool>,
    #[serde(default, deserialize_with = "non_null_option")]
    pub log_warning: Option<bool>,
    #[serde(default, deserialize_with = "non_null_option")]
    pub log_error: Option<bool>,
    #[serde(default, deserialize_with = "non_null_option")]
    pub log_verbose_level: Option<i64>,
    #[serde(default, deserialize_with = "non_null_option")]
    pub log_format: Option<String>,
}

/// The Triton field quadruple each level maps to:
/// `(log_info, log_warning, log_error, log_verbose_level)`. A flag means
/// "records of this severity are emitted", so everything at or above the
/// level is true.
fn level_fields(level: LogLevel) -> (bool, bool, bool, i64) {
    match level {
        LogLevel::Trace => (true, true, true, 2),
        LogLevel::Debug => (true, true, true, 1),
        LogLevel::Info => (true, true, true, 0),
        LogLevel::Warn => (false, true, true, 0),
        LogLevel::Error => (false, false, true, 0),
        LogLevel::Off => (false, false, false, 0),
    }
}

/// The full Triton-shaped state for the current control. `log_file` renders
/// the configured info destination (empty string when logging to stdout
/// only); `log_format` is always `default` — the only format the core emits.
fn logging_state_json(control: &dyn LogLevelControl) -> Value {
    let (info, warning, error, verbose) = level_fields(control.current_level());
    json!({
        "log_file": control.log_file().unwrap_or_default(),
        "log_info": info,
        "log_warning": warning,
        "log_error": error,
        "log_verbose_level": verbose,
        "log_format": "default",
    })
}

/// Resolve the control or the endpoint-level failure: 503 when the process
/// subscriber is not ours, 409 when a valid `RUST_LOG` owns the filter.
fn control_or_error(state: &AppState) -> Result<&Arc<dyn LogLevelControl>, ApiError> {
    let Some(control) = state.log_control.as_ref() else {
        return Err(AppError::Unavailable(
            "runtime logging control is unavailable: the process tracing subscriber \
             was not installed by lite-server"
                .into(),
        )
        .into());
    };
    if control.env_locked() {
        return Err(AppError::Conflict(
            "logging is pinned by a valid RUST_LOG environment variable; \
             unset it and restart to adjust logging at runtime"
                .into(),
        )
        .into());
    }
    Ok(control)
}

/// Merge a partial update over the current state and resolve the single
/// level the merged quadruple expresses. Combinations a leveled filter
/// cannot represent — a severity gap, or verbose logging with a severity
/// switched off — are a 400, never a silent approximation.
fn resolve_update(current: LogLevel, body: &LoggingUpdate) -> Result<LogLevel, AppError> {
    let (cur_info, cur_warning, cur_error, cur_verbose) = level_fields(current);
    let info = body.log_info.unwrap_or(cur_info);
    let warning = body.log_warning.unwrap_or(cur_warning);
    let error = body.log_error.unwrap_or(cur_error);
    let verbose = body.log_verbose_level.unwrap_or(cur_verbose);
    if verbose < 0 {
        return Err(AppError::Validation(format!(
            "log_verbose_level must be >= 0, got {verbose}"
        )));
    }
    if verbose >= 1 && !(info && warning && error) {
        return Err(AppError::Validation(format!(
            "log_verbose_level {verbose} conflicts with the level flags: verbose \
             logging requires log_info, log_warning, and log_error all true"
        )));
    }
    // Triton's deeper verbose levels collapse onto the deepest filter the
    // core has; the response reports the normalized verbose level 2.
    if verbose >= 2 {
        return Ok(LogLevel::Trace);
    }
    if verbose == 1 {
        return Ok(LogLevel::Debug);
    }
    match (info, warning, error) {
        (true, true, true) => Ok(LogLevel::Info),
        (false, true, true) => Ok(LogLevel::Warn),
        (false, false, true) => Ok(LogLevel::Error),
        (false, false, false) => Ok(LogLevel::Off),
        (info, warning, error) => Err(AppError::Validation(format!(
            "log_info={info}, log_warning={warning}, log_error={error} cannot be \
             expressed by a leveled filter"
        ))),
    }
}

/// # Errors
/// Returns 503 when no runtime control exists and 409 when a valid
/// `RUST_LOG` pins the filter.
pub async fn logging_get_handler(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Value>, ApiError> {
    let control = control_or_error(&state)?;
    Ok(Json(logging_state_json(control.as_ref())))
}

/// # Errors
/// Returns 503 when no runtime control exists, 409 when a valid `RUST_LOG`
/// pins the filter, 400 for unrepresentable or malformed updates, 501 for
/// `log_file` changes and non-default `log_format`, and 500 when the filter
/// reload fails (with the sibling filter rolled back).
pub async fn logging_post_handler(
    State(state): State<Arc<AppState>>,
    cx: HttpContext,
    ApiJson(body): ApiJson<LoggingUpdate>,
) -> Result<Json<Value>, ApiError> {
    let control = control_or_error(&state)?;
    // Fields Triton accepts but lite-server fixes at startup: writing them
    // over the network is not implemented rather than silently ignored.
    if let Some(format) = &body.log_format {
        if format != "default" {
            return Err(AppError::NotImplemented(format!(
                "log_format '{format}' is not supported; only 'default' is available"
            ))
            .into());
        }
    }
    if body.log_file.is_some() {
        return Err(AppError::NotImplemented(
            "log_file cannot be changed over the network; set \
             logging.info_output at startup instead"
                .into(),
        )
        .into());
    }
    let previous = control.current_level();
    let level = resolve_update(previous, &body)?;
    control
        .set_level(level)
        .map_err(|e| AppError::Internal(format!("failed to apply the log level: {e}")))?;
    // Audited AFTER the level moved: the audit target is re-pinned to info
    // in every filter the control installs, so even an `off` update cannot
    // erase its own record.
    crate::audit::control_plane(
        Some(&cx),
        &state.access_control,
        crate::callback::Protocol::Http,
        "logging_update",
        "-",
        None,
        &format!("level {} -> {}", previous.as_str(), level.as_str()),
    );
    Ok(Json(logging_state_json(control.as_ref())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use crate::worker::WorkerManager;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use std::sync::Mutex;
    use tower::ServiceExt;
    use transport_common::log_control::LogLevel;

    /// In-memory control: records the levels it was asked to apply and can
    /// script the env-locked and reload-failure arms.
    struct FakeControl {
        level: Mutex<LogLevel>,
        env_locked: bool,
        log_file: Option<String>,
        fail_set: bool,
    }

    impl FakeControl {
        fn new(level: LogLevel) -> Self {
            Self {
                level: Mutex::new(level),
                env_locked: false,
                log_file: None,
                fail_set: false,
            }
        }
    }

    impl LogLevelControl for FakeControl {
        fn current_level(&self) -> LogLevel {
            *self.level.lock().unwrap()
        }

        fn set_level(&self, level: LogLevel) -> Result<(), String> {
            if self.fail_set {
                return Err("reload boom".to_string());
            }
            *self.level.lock().unwrap() = level;
            Ok(())
        }

        fn env_locked(&self) -> bool {
            self.env_locked
        }

        fn log_file(&self) -> Option<String> {
            self.log_file.clone()
        }
    }

    fn test_state(control: Option<Arc<FakeControl>>) -> Arc<AppState> {
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
        let worker_manager = Arc::new(WorkerManager::new(
            registry.clone(),
            std::env::temp_dir(),
            inference_queue.clone(),
            "warn".to_string(),
            callback_runner.clone(),
        ));
        let mut state = AppState::new(
            registry,
            worker_manager,
            inference_queue,
            crate::config::Config::default(),
            std::env::temp_dir(),
            callback_runner,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        );
        state.log_control = control.map(|c| c as Arc<dyn LogLevelControl>);
        Arc::new(state)
    }

    fn app(state: Arc<AppState>) -> axum::Router {
        axum::Router::new()
            .route(
                "/v2/logging",
                axum::routing::get(logging_get_handler).post(logging_post_handler),
            )
            .with_state(state)
    }

    async fn request(app: &axum::Router, method: &str, body: Option<Value>) -> (StatusCode, Value) {
        let builder = Request::builder()
            .method(method)
            .uri("/v2/logging")
            .header("content-type", "application/json");
        let request = builder
            .body(match body {
                Some(v) => Body::from(v.to_string()),
                None => Body::empty(),
            })
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value)
    }

    #[tokio::test]
    async fn get_returns_the_full_state_for_every_level() {
        for (level, expected) in [
            (
                LogLevel::Trace,
                json!({"log_info": true, "log_warning": true, "log_error": true, "log_verbose_level": 2}),
            ),
            (
                LogLevel::Debug,
                json!({"log_info": true, "log_warning": true, "log_error": true, "log_verbose_level": 1}),
            ),
            (
                LogLevel::Info,
                json!({"log_info": true, "log_warning": true, "log_error": true, "log_verbose_level": 0}),
            ),
            (
                LogLevel::Warn,
                json!({"log_info": false, "log_warning": true, "log_error": true, "log_verbose_level": 0}),
            ),
            (
                LogLevel::Error,
                json!({"log_info": false, "log_warning": false, "log_error": true, "log_verbose_level": 0}),
            ),
            (
                LogLevel::Off,
                json!({"log_info": false, "log_warning": false, "log_error": false, "log_verbose_level": 0}),
            ),
        ] {
            let state = test_state(Some(Arc::new(FakeControl::new(level))));
            let (status, body) = request(&app(state), "GET", None).await;
            assert_eq!(status, StatusCode::OK, "{level}: {body}");
            for (key, value) in expected.as_object().unwrap() {
                assert_eq!(&body[key], value, "{level}: field {key} in {body}");
            }
            assert_eq!(body["log_file"], "", "no info output -> empty log_file");
            assert_eq!(body["log_format"], "default");
        }
    }

    #[tokio::test]
    async fn get_reports_the_configured_log_file() {
        let mut control = FakeControl::new(LogLevel::Info);
        control.log_file = Some("/var/log/lite-server/server.log".to_string());
        let state = test_state(Some(Arc::new(control)));
        let (status, body) = request(&app(state), "GET", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["log_file"], "/var/log/lite-server/server.log");
    }

    /// Partial updates merge over the current state: each accepted shape
    /// lands on the level its quadruple expresses, and the response is the
    /// full merged state.
    #[tokio::test]
    async fn post_merges_partial_updates_onto_levels() {
        for (start, update, expected_level, expected_verbose) in [
            (
                LogLevel::Info,
                json!({"log_info": false}),
                LogLevel::Warn,
                0,
            ),
            (
                LogLevel::Info,
                json!({"log_info": false, "log_warning": false}),
                LogLevel::Error,
                0,
            ),
            (
                LogLevel::Info,
                json!({"log_info": false, "log_warning": false, "log_error": false}),
                LogLevel::Off,
                0,
            ),
            (
                LogLevel::Info,
                json!({"log_verbose_level": 1}),
                LogLevel::Debug,
                1,
            ),
            (
                LogLevel::Info,
                json!({"log_verbose_level": 2}),
                LogLevel::Trace,
                2,
            ),
            // Deeper Triton verbose levels normalize onto trace/2.
            (
                LogLevel::Info,
                json!({"log_verbose_level": 7}),
                LogLevel::Trace,
                2,
            ),
            // From off, re-enabling a single severity is a valid shape.
            (
                LogLevel::Off,
                json!({"log_error": true}),
                LogLevel::Error,
                0,
            ),
            // An empty update is a no-op returning the current state.
            (LogLevel::Warn, json!({}), LogLevel::Warn, 0),
        ] {
            let control = Arc::new(FakeControl::new(start));
            let state = test_state(Some(control.clone()));
            let (status, body) = request(&app(state), "POST", Some(update.clone())).await;
            assert_eq!(status, StatusCode::OK, "{start} + {update}: {body}");
            assert_eq!(
                control.current_level(),
                expected_level,
                "{start} + {update} must land on {expected_level}"
            );
            assert_eq!(
                body["log_verbose_level"], expected_verbose,
                "{start} + {update}: {body}"
            );
        }
    }

    /// Shapes a leveled filter cannot express are 400, never approximated:
    /// a severity gap, verbose logging with a severity off, and negative
    /// verbose levels.
    #[tokio::test]
    async fn post_rejects_unrepresentable_combinations() {
        for update in [
            // info on while warning off — a gap no level filter expresses.
            json!({"log_warning": false}),
            json!({"log_info": true, "log_warning": false, "log_error": true}),
            // Verbose logging conflicts with an explicitly disabled severity.
            json!({"log_verbose_level": 1, "log_warning": false}),
            json!({"log_verbose_level": 2, "log_info": false}),
            // Negative verbose levels are meaningless.
            json!({"log_verbose_level": -1}),
        ] {
            let control = Arc::new(FakeControl::new(LogLevel::Info));
            let state = test_state(Some(control.clone()));
            let (status, body) = request(&app(state), "POST", Some(update.clone())).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "{update} must be rejected: {body}"
            );
            assert_eq!(
                control.current_level(),
                LogLevel::Info,
                "{update} must not move the level"
            );
        }
    }

    /// A verbose level merged with the CURRENT flags must also validate:
    /// at warn (log_info=false), `log_verbose_level: 1` alone is a 400.
    #[tokio::test]
    async fn post_verbose_update_validates_against_merged_flags() {
        let control = Arc::new(FakeControl::new(LogLevel::Warn));
        let state = test_state(Some(control.clone()));
        let (status, body) =
            request(&app(state), "POST", Some(json!({"log_verbose_level": 1}))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(control.current_level(), LogLevel::Warn);
    }

    #[tokio::test]
    async fn post_unknown_field_and_wrong_type_are_400() {
        for raw in [
            r#"{"log_levell": "debug"}"#,
            r#"{"log_info": "yes"}"#,
            r#"{"log_verbose_level": "high"}"#,
            r#"{"log_file": null}"#,
            r#"{"log_info": null}"#,
            r#"{"log_warning": null}"#,
            r#"{"log_error": null}"#,
            r#"{"log_verbose_level": null}"#,
            r#"{"log_format": null}"#,
        ] {
            let control = Arc::new(FakeControl::new(LogLevel::Info));
            let state = test_state(Some(control.clone()));
            let request = Request::builder()
                .method("POST")
                .uri("/v2/logging")
                .header("content-type", "application/json")
                .body(Body::from(raw))
                .unwrap();
            let response = app(state).oneshot(request).await.unwrap();
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "{raw} must be rejected"
            );
            assert_eq!(control.current_level(), LogLevel::Info);
        }
    }

    /// `log_file` is startup-only configuration: every network update is
    /// 501, including an update that echoes the current destination.
    #[tokio::test]
    async fn post_log_file_update_is_always_501() {
        let mut control = FakeControl::new(LogLevel::Info);
        control.log_file = Some("/var/log/server.log".to_string());
        let state = test_state(Some(Arc::new(control)));
        for file in ["/tmp/elsewhere.log", "/var/log/server.log"] {
            let (status, body) =
                request(&app(state.clone()), "POST", Some(json!({"log_file": file}))).await;
            assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{file}: {body}");
        }
    }

    /// Echoing the full GET state still carries the read-only `log_file`, so
    /// the update is 501 rather than a silent mutation of that field.
    #[tokio::test]
    async fn post_echoing_get_state_rejects_read_only_log_file() {
        let control = Arc::new(FakeControl::new(LogLevel::Info));
        let state = test_state(Some(control.clone()));
        let (status, body) = request(&app(state.clone()), "GET", None).await;
        assert_eq!(status, StatusCode::OK);
        let (status, echoed) = request(&app(state), "POST", Some(body)).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{echoed}");
        assert_eq!(control.current_level(), LogLevel::Info);
    }

    #[tokio::test]
    async fn post_non_default_log_format_is_501() {
        let control = Arc::new(FakeControl::new(LogLevel::Info));
        let state = test_state(Some(control.clone()));
        let (status, body) = request(
            &app(state.clone()),
            "POST",
            Some(json!({"log_format": "ISO8601"})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
        let (status, _) = request(
            &app(state),
            "POST",
            Some(json!({"log_format": "default", "log_verbose_level": 1})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "'default' is accepted");
        assert_eq!(control.current_level(), LogLevel::Debug);
    }

    /// A valid RUST_LOG owns the filter: both reading and writing answer
    /// 409 rather than reporting a state the environment will override.
    #[tokio::test]
    async fn env_locked_control_answers_409_for_get_and_post() {
        let mut control = FakeControl::new(LogLevel::Warn);
        control.env_locked = true;
        let state = test_state(Some(Arc::new(control)));
        let (status, _) = request(&app(state.clone()), "GET", None).await;
        assert_eq!(status, StatusCode::CONFLICT);
        let (status, _) = request(&app(state), "POST", Some(json!({"log_info": false}))).await;
        assert_eq!(status, StatusCode::CONFLICT);
    }

    /// Without a control (externally owned subscriber, or a test-constructed
    /// state) the endpoint must report unavailability, never fake success.
    #[tokio::test]
    async fn missing_control_answers_503() {
        let state = test_state(None);
        let (status, body) = request(&app(state.clone()), "GET", None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["error"]["code"], "unavailable");
        let (status, _) = request(&app(state), "POST", Some(json!({}))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn set_level_failure_maps_to_500_and_keeps_the_level() {
        let mut control = FakeControl::new(LogLevel::Info);
        control.fail_set = true;
        let control = Arc::new(control);
        let state = test_state(Some(control.clone()));
        let (status, _) = request(&app(state), "POST", Some(json!({"log_info": false}))).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(control.current_level(), LogLevel::Info);
    }

    /// A successful POST writes a control-plane audit record; setting `off`
    /// must not swallow the record of the change that set it (the handler
    /// audits after the level moved — the pin keeping the record visible is
    /// covered by the logging-control tests).
    #[test]
    fn post_emits_a_logging_update_audit_record_even_when_turning_logging_off() {
        let fields = super::admin::audit_tests::run_captured(|| async {
            let control = Arc::new(FakeControl::new(LogLevel::Info));
            let state = test_state(Some(control.clone()));
            let Json(body) = logging_post_handler(
                State(state),
                super::admin::audit_tests::test_cx(),
                ApiJson(LoggingUpdate {
                    log_info: Some(false),
                    log_warning: Some(false),
                    log_error: Some(false),
                    ..Default::default()
                }),
            )
            .await
            .expect("POST off must succeed");
            assert_eq!(body["log_info"], false);
            assert_eq!(control.current_level(), LogLevel::Off);
        });
        let field = |name: &str| {
            fields
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(field("action"), Some("logging_update"), "{fields:?}");
        let details = field("details").unwrap_or("");
        assert!(
            details.contains("info -> off"),
            "details carry the before/after levels: {details}"
        );
        assert_eq!(field("request_id"), Some("audit-rid"));
    }
}
