//! Integration coverage for the unary HTTP target.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::convert::Infallible;
use std::net::SocketAddr;

use bench_client::spec::{BenchSpec, RunSpec, Target};
use bench_client::{build_unary_target, run_spec};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::json;

type Body = Full<Bytes>;

async fn handle(request: Request<Incoming>) -> Result<Response<Body>, Infallible> {
    let path = request.uri().path().to_owned();
    // Drain the request body so keep-alive connections remain reusable.
    let _ = request.into_body().collect().await;
    let status = if path == "/fail" {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::OK
    };
    let response = Response::builder()
        .status(status)
        .body(Full::new(Bytes::from_static(b"ok")))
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

fn fixed_spec(url: String) -> BenchSpec {
    BenchSpec {
        engine: String::from("rust"),
        target: Target {
            url,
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

    let ok_spec = fixed_spec(format!("http://{addr}/ok"));
    let ok_target = build_unary_target(&ok_spec).await.unwrap();
    let ok_results = run_spec(&ok_spec, ok_target.as_ref()).await.unwrap();

    let fail_spec = fixed_spec(format!("http://{addr}/fail"));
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
    assert!(fail.errors.contains(&String::from("HTTP status 500")));
}
