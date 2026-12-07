//! Integration coverage for the unary gRPC target.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use bench_client::spec::{BenchSpec, GrpcMethod, GrpcOptions, RunSpec, Target, TargetKind};
use bench_client::targets::grpc::proto::lite_server_server::{LiteServer, LiteServerServer};
use bench_client::{build_unary_target, run_spec};
use liteserver_proto::liteserver::{
    BatchInferRequest, BatchInferResponse, BidiChunk, DecoupledInferRequest, DecoupledResponse,
    InferRequest, InferResponse, StreamChunk, StreamInferRequest,
};
use serde_json::json;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

#[derive(Default)]
struct TestService;

#[tonic::async_trait]
impl LiteServer for TestService {
    async fn infer(
        &self,
        request: Request<InferRequest>,
    ) -> Result<Response<InferResponse>, Status> {
        let request = request.into_inner();
        if request.model_name == "fail" {
            return Err(Status::internal("scripted failure"));
        }
        Ok(Response::new(InferResponse {
            status_code: 200,
            ..InferResponse::default()
        }))
    }

    async fn batch_infer(
        &self,
        _request: Request<BatchInferRequest>,
    ) -> Result<Response<BatchInferResponse>, Status> {
        Err(Status::unimplemented("batch_infer is not exercised"))
    }

    type StreamInferStream = tonic::codegen::tokio_stream::Empty<Result<StreamChunk, Status>>;

    async fn stream_infer(
        &self,
        _request: Request<StreamInferRequest>,
    ) -> Result<Response<Self::StreamInferStream>, Status> {
        Err(Status::unimplemented("stream_infer is not exercised"))
    }

    type BidiStreamStream = tonic::codegen::tokio_stream::Empty<Result<BidiChunk, Status>>;

    async fn bidi_stream(
        &self,
        _request: Request<tonic::Streaming<BidiChunk>>,
    ) -> Result<Response<Self::BidiStreamStream>, Status> {
        Err(Status::unimplemented("bidi_stream is not exercised"))
    }

    type DecoupledInferStream =
        tonic::codegen::tokio_stream::Empty<Result<DecoupledResponse, Status>>;

    async fn decoupled_infer(
        &self,
        _request: Request<DecoupledInferRequest>,
    ) -> Result<Response<Self::DecoupledInferStream>, Status> {
        Err(Status::unimplemented("decoupled_infer is not exercised"))
    }
}

async fn spawn_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    // Reserve a port, release it, then let tonic bind it. The window between
    // release and bind is small, and the probe below waits for the listener.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);

    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(LiteServerServer::new(TestService))
            .serve(addr)
            .await
            .unwrap();
    });
    wait_until_listening(addr).await;
    (addr, server)
}

async fn wait_until_listening(addr: SocketAddr) {
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("gRPC server did not start on {addr}");
}

fn fixed_spec(url: String, model_name: &str) -> BenchSpec {
    BenchSpec {
        engine: String::from("rust"),
        target: Target {
            kind: TargetKind::Grpc,
            url,
            grpc: GrpcOptions {
                model_name: String::from(model_name),
                version: String::new(),
                method: GrpcMethod::Infer,
            },
            ..Target::default()
        },
        payloads: vec![json!({"inputs": []})],
        runs: vec![RunSpec {
            concurrency: 2,
            requests: Some(20),
            ..RunSpec::default()
        }],
        ..BenchSpec::default()
    }
}

#[tokio::test]
async fn separates_success_from_status_errors() {
    let (addr, server) = spawn_server().await;
    let url = format!("http://{addr}");

    let ok_spec = fixed_spec(url.clone(), "demo");
    let ok_target = build_unary_target(&ok_spec).await.unwrap();
    let ok_results = run_spec(&ok_spec, ok_target.as_ref()).await.unwrap();

    let fail_spec = fixed_spec(url, "fail");
    let fail_target = build_unary_target(&fail_spec).await.unwrap();
    let fail_results = run_spec(&fail_spec, fail_target.as_ref()).await.unwrap();

    server.abort();

    let ok = &ok_results[0];
    assert_eq!(ok.total_requests, 20);
    assert_eq!(ok.successful, 20);
    assert_eq!(ok.failed, 0);
    assert!(ok.error_kinds.is_empty());

    let fail = &fail_results[0];
    assert_eq!(fail.total_requests, 20);
    assert_eq!(fail.successful, 0);
    assert_eq!(fail.failed, 20);
    assert_eq!(fail.error_kinds.get("status"), Some(&20));
}
