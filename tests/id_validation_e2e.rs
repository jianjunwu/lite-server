// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! End-to-end identifier validation at both transport edges.
//!
//! `ModelId` / `VersionId` are validated inside the core, but the contract a
//! client observes is the transport one: malformed names are HTTP 400 / gRPC
//! `InvalidArgument`, while a well-formed name that is merely absent stays
//! HTTP 404 / gRPC `NotFound`. The wire itself keeps carrying plain strings.

mod common;

use common::server_harness::{ServerConfig, TestDir};
use serde_json::json;

/// A malformed name is rejected before any lookup; a well-formed but absent
/// name reaches the lookup and keeps its historical not-found status.
#[tokio::test]
async fn invalid_ids_are_rejected_at_http_and_grpc_edges() {
    use lite_server::proto::liteserver::admin_client::AdminClient;
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::{InferRequest, LoadModelRequest, ModelReadyRequest};

    let dir = TestDir::new();
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let server = ServerConfig::new(&repo)
        .grpc(true)
        .threads(2)
        .start_in(dir)
        .await;

    let base = server.http_url();
    let client = reqwest::Client::new();
    let long = "x".repeat(65);

    // An empty model name or a bare `.`/`..` segment cannot reach the HTTP
    // handler: the URL stack normalizes it away before routing. Those shapes
    // are covered on the gRPC side below.
    for name in [
        "bad%20name".to_string(),
        long.clone(),
        "bad%2Fname".to_string(),
        "model.v1".to_string(),
    ] {
        let resp = client
            .post(format!("{}/v2/models/{}/infer", base, name))
            .json(&json!({"input": 1}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "invalid model name {name:?}");
    }

    for version in [
        ".1".to_string(),
        "1.".to_string(),
        "v1..v2".to_string(),
        long.clone(),
        "v%201".to_string(),
        "a%2Fb".to_string(),
    ] {
        let resp = client
            .post(format!(
                "{}/v2/models/mymodel/versions/{}/infer",
                base, version
            ))
            .json(&json!({"input": 1}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "invalid version {version:?}");
    }

    let resp = client
        .post(format!(
            "{}/v2/models/no_such_model/versions/1.0.0/infer",
            base
        ))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    // gRPC admin ingress validates both halves of the identifier.
    let channel = tonic::transport::Endpoint::new(server.grpc_url())
        .expect("grpc endpoint")
        .connect()
        .await
        .expect("grpc connect");
    let mut admin = AdminClient::new(channel.clone());
    for name in ["", long.as_str(), "..", "bad/name", "model.v1", "bad name"] {
        let err = admin
            .load_model(LoadModelRequest {
                model_name: name.to_string(),
                version: "1".to_string(),
            })
            .await
            .expect_err("invalid model name must be rejected");
        assert_eq!(
            err.code(),
            tonic::Code::InvalidArgument,
            "model name {name:?} must be InvalidArgument"
        );
    }
    for version in ["", long.as_str(), "..", "1/2", ".1", "1.", "bad version"] {
        let err = admin
            .load_model(LoadModelRequest {
                model_name: "no_such_model".to_string(),
                version: version.to_string(),
            })
            .await
            .expect_err("invalid version must be rejected");
        assert_eq!(
            err.code(),
            tonic::Code::InvalidArgument,
            "version {version:?} must be InvalidArgument"
        );
    }

    // Well-formed identifiers pass validation, so the absent model/version is
    // reported as not-ready rather than rejected.
    let ready = admin
        .model_ready(ModelReadyRequest {
            model_name: "no_such_model".to_string(),
            version: Some("1.0.0".to_string()),
        })
        .await
        .expect("valid ids must pass validation");
    assert!(!ready.into_inner().ready);

    // gRPC infer validates the model name at ingress.
    let mut infer = LiteServerClient::new(channel);
    for name in ["", long.as_str(), "..", "bad/name", "model.v1"] {
        let req = tonic::Request::new(InferRequest {
            model_name: name.to_string(),
            version: String::new(),
            data: br#"{"input":1}"#.to_vec().into(),
            ..Default::default()
        });
        let err = infer.infer(req).await.expect_err("invalid model");
        assert_eq!(
            err.code(),
            tonic::Code::InvalidArgument,
            "infer model {name:?}"
        );
    }
    let req = tonic::Request::new(InferRequest {
        model_name: "no_such_model".to_string(),
        version: String::new(),
        data: br#"{"input":1}"#.to_vec().into(),
        ..Default::default()
    });
    let err = infer.infer(req).await.expect_err("absent model");
    assert_eq!(err.code(), tonic::Code::NotFound);
}
