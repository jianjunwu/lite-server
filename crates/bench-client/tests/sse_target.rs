//! Integration coverage for the SSE streaming target and stream metrics.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::convert::Infallible;
use std::net::SocketAddr;

use bench_client::spec::{BenchSpec, RunSpec, StreamModelType, StreamOptions, Target, TargetKind};
use bench_client::{build_stream_target, run_spec_stream};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::json;

const SSE_BODY: &str = concat!(
    "data: {\"text\":\"a\"}\n\n",
    "data: {\"text\":\"b\"}\n\n",
    "data: {\"text\":\"c\"}\n\n",
    "data: [DONE]\n\n",
);

type Body = Full<Bytes>;

async fn handle(request: Request<Incoming>) -> Result<Response<Body>, Infallible> {
    // Drain the request body so keep-alive connections remain reusable.
    let _ = request.into_body().collect().await;
    let response = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(Full::new(Bytes::from_static(SSE_BODY.as_bytes())))
        .unwrap();
    Ok(response)
}

async fn spawn_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let io = TokioIo::new(stream);
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service_fn(handle))
                    .await;
            });
        }
    });
    (addr, server)
}

fn stream_spec(url: String, stream: StreamOptions) -> BenchSpec {
    BenchSpec {
        engine: String::from("rust"),
        target: Target {
            kind: TargetKind::Sse,
            url,
            ..Target::default()
        },
        payloads: vec![json!({"prompt": "hello"})],
        runs: vec![RunSpec {
            concurrency: 1,
            requests: Some(4),
            ..RunSpec::default()
        }],
        stream,
        ..BenchSpec::default()
    }
}

#[tokio::test]
async fn collects_stream_records_and_metrics() {
    let (addr, server) = spawn_server().await;
    let spec = stream_spec(
        format!("http://{addr}/stream"),
        StreamOptions {
            model_type: StreamModelType::Llm,
            ..StreamOptions::default()
        },
    );

    let target = build_stream_target(&spec).unwrap();
    let results = run_spec_stream(&spec, target.as_ref()).await.unwrap();
    server.abort();

    let result = &results[0];
    assert_eq!(result.total_requests, 4);
    assert_eq!(result.successful, 4);
    assert_eq!(result.failed, 0);

    let stream = result.stream.as_ref().unwrap();
    assert_eq!(stream["mode"], json!("llm"));
    assert_eq!(stream["requests"], json!(4));
    assert_eq!(stream["total_chunks"], json!(12));
    assert_eq!(stream["zero_chunk_requests"], json!(0));
    assert!(stream["ttft_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(stream["total_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert_eq!(stream["token_count_basis"], json!("estimated"));
}

#[tokio::test]
async fn cancel_after_stops_the_stream_early() {
    let (addr, server) = spawn_server().await;
    let spec = stream_spec(
        format!("http://{addr}/stream"),
        StreamOptions {
            model_type: StreamModelType::Llm,
            cancel_after: Some(2),
            ..StreamOptions::default()
        },
    );

    let target = build_stream_target(&spec).unwrap();
    let results = run_spec_stream(&spec, target.as_ref()).await.unwrap();
    server.abort();

    let result = &results[0];
    assert_eq!(result.successful, 4);

    let stream = result.stream.as_ref().unwrap();
    assert_eq!(stream["requests"], json!(4));
    assert_eq!(stream["total_chunks"], json!(8));
}
