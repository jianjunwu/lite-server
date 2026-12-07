//! Integration coverage for the WebSocket streaming target.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;

use bench_client::spec::{BenchSpec, RunSpec, StreamModelType, StreamOptions, Target, TargetKind};
use bench_client::{build_stream_target, run_spec_stream};
use futures::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

/// Serve every incoming connection with `chunks` Binary frames followed by
/// one Text control frame.
async fn spawn_server(
    chunks: u64,
    control: &'static str,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                // The only client frame is the request payload.
                if !matches!(socket.next().await, Some(Ok(Message::Text(_)))) {
                    return;
                }
                for index in 0..chunks {
                    let chunk = json!({"token": index}).to_string();
                    if socket
                        .send(Message::Binary(chunk.into_bytes()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                let _ = socket.send(Message::Text(String::from(control))).await;
                let _ = socket.close(None).await;
            });
        }
    });
    (addr, server)
}

fn ws_spec(addr: SocketAddr, stream: StreamOptions) -> BenchSpec {
    BenchSpec {
        engine: String::from("rust"),
        target: Target {
            kind: TargetKind::Ws,
            url: format!("ws://{addr}/stream"),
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
    let (addr, server) = spawn_server(3, r#"{"done": true}"#).await;
    let spec = ws_spec(
        addr,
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
}

#[tokio::test]
async fn error_control_frame_fails_the_request() {
    let (addr, server) = spawn_server(2, r#"{"error": "boom"}"#).await;
    let spec = ws_spec(
        addr,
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
    assert_eq!(result.successful, 0);
    assert_eq!(result.failed, 4);
    assert_eq!(result.error_kinds.get("stream"), Some(&4));
}

#[tokio::test]
async fn cancel_after_stops_the_stream_early() {
    let (addr, server) = spawn_server(3, r#"{"done": true}"#).await;
    let spec = ws_spec(
        addr,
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
