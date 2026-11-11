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

    // The boundary IR facade re-exports the client-protocol leaf crate.
    let _ir: Option<lite_server::application::ir::InferEnvelope> = None;
    let _error: Option<CanonicalError> = None;

    // The protobuf data plane is part of the public surface.
    let _request = lite_server::proto::liteserver::Request::default();
}
