//! Integration coverage for the gRPC bidi transport.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use bench_client::spec::{
    BenchSpec, BidiOptions, GrpcMethod, GrpcOptions, RunSpec, Target, TargetKind,
};
use bench_client::targets::grpc::proto::lite_server_server::{LiteServer, LiteServerServer};
use bench_client::{build_bidi_target, run_spec_bidi};
use bytes::Bytes;
use liteserver_proto::liteserver::bidi_chunk::Payload;
use liteserver_proto::liteserver::{
    BatchInferRequest, BatchInferResponse, BidiChunk, BidiClose, BidiData, DecoupledInferRequest,
    DecoupledResponse, InferRequest, InferResponse, StreamChunk, StreamInferRequest,
};
use serde_json::{json, Value};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

#[derive(Default)]
struct TestService;

fn data_chunk(data: Bytes) -> BidiChunk {
    BidiChunk {
        stream_id: String::new(),
        payload: Some(Payload::Data(BidiData { data })),
    }
}

fn close_chunk() -> BidiChunk {
    BidiChunk {
        stream_id: String::new(),
        payload: Some(Payload::Close(BidiClose {})),
    }
}

#[tonic::async_trait]
impl LiteServer for TestService {
    async fn infer(
        &self,
        _request: Request<InferRequest>,
    ) -> Result<Response<InferResponse>, Status> {
        Err(Status::unimplemented("infer is not exercised"))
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

    type BidiStreamStream = ReceiverStream<Result<BidiChunk, Status>>;

    async fn bidi_stream(
        &self,
        request: Request<Streaming<BidiChunk>>,
    ) -> Result<Response<Self::BidiStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            // The client primes the RPC with an opening BidiOpen.
            match inbound.message().await {
                Ok(Some(chunk)) if matches!(chunk.payload, Some(Payload::Open(_))) => {}
                _ => return,
            }
            if tx
                .send(Ok(data_chunk(Bytes::from_static(b"ready"))))
                .await
                .is_err()
            {
                return;
            }
            loop {
                match inbound.message().await {
                    Ok(Some(chunk)) => match chunk.payload {
                        Some(Payload::Data(data)) => {
                            if tx.send(Ok(data_chunk(data.data))).await.is_err() {
                                return;
                            }
                        }
                        Some(Payload::Close(_)) => {
                            let _ = tx.send(Ok(close_chunk())).await;
                            return;
                        }
                        // A second Open (from send_open) is ignored.
                        _ => {}
                    },
                    _ => return,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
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

fn bidi_spec(url: String, chunks: usize) -> BenchSpec {
    let mut script = vec![json!({"open": true})];
    for index in 0..chunks {
        script.push(json!({"chunk": index}));
    }
    BenchSpec {
        engine: String::from("rust"),
        target: Target {
            kind: TargetKind::Grpc,
            url,
            grpc: GrpcOptions {
                model_name: String::from("demo"),
                version: String::new(),
                method: GrpcMethod::BidiStream,
            },
            bidi: BidiOptions {
                min_sessions: Some(3),
                ..BidiOptions::default()
            },
            ..Target::default()
        },
        payloads: vec![Value::Array(script)],
        runs: vec![RunSpec {
            concurrency: 1,
            requests: Some(5),
            ..RunSpec::default()
        }],
        ..BenchSpec::default()
    }
}

#[tokio::test]
async fn bidi_stream_sessions_produce_python_metric_keys() {
    let (addr, server) = spawn_server().await;
    let spec = bidi_spec(format!("http://{addr}"), 3);

    let target = build_bidi_target(&spec).await.unwrap();
    let results = run_spec_bidi(&spec, target.as_ref()).await.unwrap();
    server.abort();

    let result = &results[0];
    assert_eq!(
        result.successful, 5,
        "errors: {:?}, kinds: {:?}",
        result.errors, result.error_kinds
    );
    assert_eq!(result.failed, 0);

    let bidi = result.bidi.as_ref().unwrap();
    assert_eq!(bidi["transport"], json!("grpc"));
    assert_eq!(bidi["pacing_mode"], json!("lock_step"));
    assert_eq!(bidi["sessions"], json!(5));
    assert_eq!(bidi["failed_sessions"], json!(0));
    // The ready frame and three echoes are all consumer data frames.
    assert_eq!(bidi["chunks_per_session"]["mean"], json!(4.0));
    assert!(bidi["open_latency_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(bidi["session_duration_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(bidi["chunk_roundtrip_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(bidi.get("sessions_per_sec").is_some());
}
