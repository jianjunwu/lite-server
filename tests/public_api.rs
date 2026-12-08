//! Compile-time compatibility check for the published `lite-server` surface.
//!
//! The crate is a semver API: these paths must keep compiling across releases.
//! Behavioral coverage lives in the dedicated integration suites; this test
//! only freezes the names and constructors consumers depend on.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use lite_server::config::{CliOverrides, Config};
use lite_server::domain::{BackendKind, CapabilitySet, RequestHints};
use lite_server::error::AppError;
use lite_server::protocol::{ApiProtocol, CanonicalError};
use lite_server::server::LiteServer;
use lite_server::worker::protocol::{WorkerHandshake, WorkerResponseStatus};

#[test]
fn public_paths_and_constructors_are_stable() {
    let _server = LiteServer::new(Config::default());
    let _overrides = CliOverrides::default();

    let capabilities = CapabilitySet::python_legacy();
    assert!(!capabilities.is_empty());
    let _hints = RequestHints::default();
    let _kind = BackendKind::Python;

    assert_eq!(WorkerResponseStatus::from_code("Ok").as_str(), "Ok");
    let _handshake = WorkerHandshake::parse(r#"{"status":"ready","worker_id":0}"#);

    assert_eq!(
        AppError::ModelNotFound("m".into()).http_status().as_u16(),
        404
    );
    let _protocol = ApiProtocol::Legacy;

    // Non-exhaustive error/status enums: a downstream match must carry a
    // wildcard arm, and a known variant must not fall through to it. The
    // wildcard arm is the contract under test, so `matches!` would hide it.
    #[allow(clippy::match_like_matches_macro)]
    let matched = match worker_sdk::ErrorKind::Unavailable {
        worker_sdk::ErrorKind::Unavailable => true,
        _ => false,
    };
    assert!(matched);
    assert_eq!(
        worker_sdk::ErrorKind::Unavailable.error_type(),
        "service_unavailable"
    );
    let routable = matches!(
        lite_server::registry::types::WorkerStatus::Ready,
        lite_server::registry::types::WorkerStatus::Ready
    );
    assert!(routable);

    // The boundary IR facade re-exports the client-protocol leaf crate.
    let _ir: Option<lite_server::application::ir::InferEnvelope> = None;
    let _error: Option<CanonicalError> = None;

    // The protobuf data plane is part of the public surface.
    let _request = lite_server::proto::liteserver::Request::default();

    // Typed model/version identities: checked construction is reachable at the
    // facade path, and the wire/proto values stay plain strings.
    let model = lite_server::ids::ModelId::try_new("model-v1").unwrap();
    assert_eq!(model.as_str(), "model-v1");
    let version = lite_server::ids::VersionId::try_new("1.0.0").unwrap();
    assert_eq!(version.as_str(), "1.0.0");
    assert!(lite_server::ids::ModelId::try_new("bad/name").is_err());
    assert!(lite_server::ids::VersionId::try_new("..").is_err());

    // Worker/stream/route identities: the worker slot wraps a `u32` without
    // validation, and the string forms are checked constructors with the same
    // private-field shape as the model/version IDs.
    let worker = lite_server::ids::WorkerId::new(3);
    assert_eq!(worker.as_u32(), 3);
    assert_eq!(lite_server::ids::WorkerId::from(3_u32), worker);
    let stream = lite_server::ids::StreamId::try_new("stream-1").unwrap();
    assert_eq!(stream.as_str(), "stream-1");
    assert!(lite_server::ids::StreamId::try_new("").is_err());
    let route = lite_server::ids::RouteId::try_new("/predict").unwrap();
    assert_eq!(route.as_str(), "/predict");
    assert!(lite_server::ids::RouteId::try_new("bad\nroute").is_err());
}

/// `run_server` is part of the published surface and returns the concrete
/// `AppError` — anyhow/boxed errors stay at the CLI boundary. A fn-pointer
/// binding freezes the exact signature without booting a server.
#[test]
fn run_server_returns_concrete_app_error() {
    let _run: fn(
        lite_server::ServerOptions,
        Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Result<(), lite_server::error::AppError> = lite_server::run_server;
}

/// Paths that moved into workspace crates during the 0.9.0 split but must
/// keep resolving through the facade with the same types. Each line is a
/// compile-time assertion against facade drift.
#[test]
fn split_moved_paths_still_resolve() {
    // Config warm-up and endpoint-control enums.
    let _mode = lite_server::config::WarmupSampleMode::default();
    let _scope = lite_server::config::WarmupScope::default();
    let _completion: Option<lite_server::config::WarmupStreamCompletion> = None;
    let _control = lite_server::config::EndpointControl::Public;

    // Streaming receive bound.
    let _elapsed = lite_server::streaming::RecvElapsed::Deadline;

    // Error taxonomy: the protocol-aware boundary lives in the HTTP adapter
    // but stays importable at its historical path.
    fn _assert_protocol_error(_: lite_server::error::ProtocolError) {}

    // Ensemble gRPC metadata adapters.
    let _selector = lite_server::ensemble::dag_selector_from_grpc;
    let _pool = lite_server::ensemble::header_pool_from_grpc;
    let _value: Option<lite_server::ensemble::EnsembleValue> = None;
    let _input: Option<lite_server::ensemble::InputMode> = None;

    // Registry worker status.
    let _status = lite_server::registry::types::WorkerStatus::Ready;

    // Admin config-patch surface at both historical paths.
    let _patch_mode = lite_server::http::handlers::ConfigPatchMode::DryRun;
    let _patch_mode_deep = lite_server::http::handlers::config::ConfigPatchMode::DryRun;
    fn _assert_patch_types(
        _: lite_server::http::handlers::ConfigPatchRequest,
        _: lite_server::http::handlers::ConfigPatchError,
    ) {
    }
    let _read = lite_server::http::handlers::server_config_json;
    let _read_deep = lite_server::http::handlers::config::model_version_config_json;
    let _write = lite_server::http::handlers::config::model_version_config_patch;

    // Telemetry gRPC extraction entry point.
    let _extract = lite_server::telemetry::extract_grpc;

    // HTTP request-context middleware.
    let _mw = lite_server::request_context::context_middleware;

    // Typed request ID: validated construction is reachable at the historical
    // facade path, and the checked accessor is stable.
    let request_id = lite_server::request_context::RequestId::try_new("rid-42").unwrap();
    assert_eq!(request_id.as_str(), "rid-42");
    let _fresh: fn() -> lite_server::request_context::RequestId =
        lite_server::request_context::fresh_request_id;

    // The pre-split `python` module path still exists (its helper moved to
    // `engine::worker::interpreter`).
    #[allow(unused_imports)]
    use lite_server::python as _python_compat;

    // `RetryClass` lives in the `ids` leaf but keeps resolving at its
    // historical client-protocol path; both names are the same type.
    let class: lite_server::ids::RetryClass = client_protocol::RetryClass::RetryAfter(2);
    assert_eq!(class.retry_after_secs(), Some(2));
    assert!(client_protocol::RetryClass::Retryable.is_retryable());
    assert!(!client_protocol::RetryClass::NotRetryable.is_retryable());
}

/// `ServerConfig` keeps its public fields and `Default`, and the additive
/// builder is the checked construction path on the published surface.
#[test]
fn server_config_builder_is_reachable_and_checked() {
    let built = lite_server::config::ServerConfig::builder()
        .http_port(9100)
        .build()
        .unwrap();
    assert_eq!(built.http_port, 9100);

    let default_build = lite_server::config::ServerConfig::builder()
        .build()
        .unwrap();
    assert_eq!(default_build, lite_server::config::ServerConfig::default());

    // The builder validates: a lone TLS cert is rejected, matching
    // `Config::validate`.
    assert!(lite_server::config::ServerConfig::builder()
        .tls_cert_path(Some("cert.pem".to_string()))
        .build()
        .is_err());

    // The named builder type is reachable for callers that store it.
    let builder: lite_server::config::ServerConfigBuilder =
        lite_server::config::ServerConfigBuilder::from_config(built);
    assert_eq!(builder.build().unwrap().http_port, 9100);
}

/// Crate-root re-exports added in 0.9.0: the engine root names the common
/// boundary types, and the facade re-exports `AppError` at its own root. The
/// module paths stay canonical; these bindings freeze the additive root paths.
#[test]
fn crate_root_reexports_are_reachable() {
    let model = engine::ModelId::try_new("m").unwrap();
    assert_eq!(model.as_str(), "m");
    let _request: Option<engine::RequestId> = None;
    let _version: Option<engine::VersionId> = None;
    let _worker = engine::WorkerId::new(0);
    let _stream: Option<engine::StreamId> = None;
    let _route: Option<engine::RouteId> = None;
    let _sequence: Option<engine::SequenceId> = None;
    assert!(engine::RetryClass::Retryable.is_retryable());
    let _config = engine::ServerConfig::default();
    let _builder: engine::ServerConfigBuilder = engine::ServerConfig::builder();
    let _error = engine::AppError::ModelNotFound("m".into());

    // The facade root aliases the application error type.
    let _facade_error = lite_server::AppError::ModelNotFound("m".into());
}

/// The 0.9.0 accessor renames dropped the `get_` prefix; fn-pointer bindings
/// freeze the exact signatures without booting anything.
#[test]
fn renamed_accessors_keep_their_signatures() {
    let _active: fn(&engine::registry::ModelRegistry, &str) -> Option<String> =
        engine::registry::ModelRegistry::active_version;
    let _strategy: fn(
        &engine::registry::ModelRegistry,
        &str,
    ) -> Option<engine::config::ModelStrategyConfig> = engine::registry::ModelRegistry::strategy;
    let _outlier: fn(
        &engine::inference_queue::InferenceQueue,
        &str,
        &str,
    ) -> Option<std::sync::Arc<engine::inference_queue::OutlierState>> =
        engine::inference_queue::InferenceQueue::outlier_state;
}
