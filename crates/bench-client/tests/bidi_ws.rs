//! Integration coverage for the WebSocket bidi transport.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;

use bench_client::spec::{BenchSpec, BidiOptions, PacingMode, RunSpec, Target, TargetKind};
use bench_client::{build_bidi_target, run_spec_bidi};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

/// Serve one bidi session per connection: read the opening Text frame, reply
/// with a Binary ready chunk, echo every Binary chunk, and answer the close
/// Text frame with `{"done": true}`.
async fn spawn_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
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
                // The first Text frame is the serialized open payload.
                match socket.next().await {
                    Some(Ok(Message::Text(_))) => {}
                    _ => return,
                }
                if socket
                    .send(Message::Binary(b"ready".to_vec()))
                    .await
                    .is_err()
                {
                    return;
                }
                while let Some(Ok(message)) = socket.next().await {
                    match message {
                        Message::Binary(bytes) => {
                            if socket.send(Message::Binary(bytes)).await.is_err() {
                                return;
                            }
                        }
                        Message::Text(text) if is_close(&text) => {
                            let _ = socket
                                .send(Message::Text(String::from(r#"{"done": true}"#)))
                                .await;
                            let _ = socket.close(None).await;
                            return;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    (addr, server)
}

fn is_close(text: &str) -> bool {
    serde_json::from_str::<Value>(text)
        .ok()
        .and_then(|value| value.get("type").cloned())
        .is_some_and(|kind| kind == json!("close"))
}

fn bidi_spec(addr: SocketAddr, pacing: PacingMode, chunks: usize) -> BenchSpec {
    let mut script = vec![json!({"open": true})];
    for index in 0..chunks {
        script.push(json!({"chunk": index}));
    }
    BenchSpec {
        engine: String::from("rust"),
        target: Target {
            kind: TargetKind::Ws,
            url: format!("ws://{addr}/v2/models/demo/stream"),
            bidi: BidiOptions {
                enabled: true,
                pacing,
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
async fn lock_step_sessions_produce_python_metric_keys() {
    let (addr, server) = spawn_server().await;
    let spec = bidi_spec(addr, PacingMode::LockStep, 3);

    let target = build_bidi_target(&spec).await.unwrap();
    let results = run_spec_bidi(&spec, target.as_ref()).await.unwrap();
    server.abort();

    let result = &results[0];
    assert_eq!(result.successful, 5, "errors: {:?}", result.errors);
    assert_eq!(result.failed, 0);

    let bidi = result.bidi.as_ref().unwrap();
    assert_eq!(bidi["transport"], json!("ws"));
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

#[tokio::test]
async fn paced_sessions_omit_chunk_roundtrips() {
    let (addr, server) = spawn_server().await;
    let mut spec = bidi_spec(addr, PacingMode::RealTime, 3);
    spec.target.bidi.pace_ms = Some(1);

    let target = build_bidi_target(&spec).await.unwrap();
    let results = run_spec_bidi(&spec, target.as_ref()).await.unwrap();
    server.abort();

    let result = &results[0];
    assert_eq!(result.successful, 5, "errors: {:?}", result.errors);
    assert_eq!(result.failed, 0);

    let bidi = result.bidi.as_ref().unwrap();
    assert_eq!(bidi["pacing_mode"], json!("real_time"));
    assert_eq!(bidi["sessions"], json!(5));
    assert_eq!(bidi["chunks_per_session"]["mean"], json!(4.0));
    assert!(bidi.get("chunk_roundtrip_ms").is_none());
}
