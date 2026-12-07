//! Integration coverage for the prior-knowledge h2c bidi transport.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;

use bench_client::bidi_h2::{encode_lpm, LpmDecoder};
use bench_client::spec::{BenchSpec, BidiOptions, PacingMode, RunSpec, Target, TargetKind};
use bench_client::{build_bidi_target, run_spec_bidi};
use bytes::Bytes;
use h2::server::{self, SendResponse};
use h2::{RecvStream, SendStream};
use http::{Request, Response};
use liteserver_proto::liteserver::bidi_chunk::Payload;
use liteserver_proto::liteserver::{BidiChunk, BidiClose, BidiData};
use prost::Message;
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Clone, Copy, Default)]
struct ServerOptions {
    status: u16,
    end_without_close: bool,
}

fn bidi_chunk(payload: Payload) -> BidiChunk {
    BidiChunk {
        stream_id: String::new(),
        payload: Some(payload),
    }
}

fn send_chunk(send: &mut SendStream<Bytes>, chunk: BidiChunk, end_stream: bool) {
    let frame = encode_lpm(&chunk.encode_to_vec());
    send.send_data(frame, end_stream).unwrap();
}

async fn handle_request(
    request: Request<RecvStream>,
    mut respond: SendResponse<Bytes>,
    options: ServerOptions,
) {
    let mut body = request.into_body();
    let mut decoder = LpmDecoder::new();
    let mut send: Option<SendStream<Bytes>> = None;

    while let Some(chunk) = body.data().await {
        let Ok(chunk) = chunk else {
            return;
        };
        // Release every consumed DATA byte so a request larger than the
        // initial window keeps flowing.
        if body.flow_control().release_capacity(chunk.len()).is_err() {
            return;
        }
        let Ok(payloads) = decoder.feed(&chunk) else {
            return;
        };
        for payload in payloads {
            let Ok(chunk) = BidiChunk::decode(payload.as_ref()) else {
                return;
            };
            match chunk.payload {
                Some(Payload::Open(_)) => {
                    if send.is_some() {
                        continue;
                    }
                    let response = Response::builder()
                        .status(options.status)
                        .header(http::header::CONTENT_TYPE, "application/x-lite-bidi")
                        .body(())
                        .unwrap();
                    let mut stream = respond
                        .send_response(response, options.status != 200)
                        .unwrap();
                    if options.status != 200 {
                        return;
                    }
                    send_chunk(
                        &mut stream,
                        bidi_chunk(Payload::Data(BidiData {
                            data: Bytes::from_static(b"ready"),
                        })),
                        false,
                    );
                    send = Some(stream);
                }
                Some(Payload::Data(data)) => {
                    if let Some(stream) = send.as_mut() {
                        send_chunk(stream, bidi_chunk(Payload::Data(data)), false);
                    }
                }
                Some(Payload::Close(_)) => {
                    if let Some(mut stream) = send.take() {
                        if options.end_without_close {
                            stream.send_data(Bytes::new(), true).unwrap();
                        } else {
                            send_chunk(&mut stream, bidi_chunk(Payload::Close(BidiClose {})), true);
                        }
                    }
                    return;
                }
                Some(Payload::Error(_)) | None => {}
            }
        }
    }
}

async fn serve(socket: TcpStream, options: ServerOptions) {
    let Ok(mut connection) = server::handshake(socket).await else {
        return;
    };
    while let Some(result) = connection.accept().await {
        let Ok((request, respond)) = result else {
            return;
        };
        tokio::spawn(handle_request(request, respond, options));
    }
}

async fn spawn_server(options: ServerOptions) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket, options));
        }
    });
    (addr, server)
}

fn bidi_spec(addr: SocketAddr, chunks: usize, pad: usize) -> BenchSpec {
    let pad = "x".repeat(pad);
    let mut script = vec![json!({"open": true})];
    for index in 0..chunks {
        script.push(json!({"chunk": index, "pad": pad}));
    }
    BenchSpec {
        engine: String::from("rust"),
        target: Target {
            kind: TargetKind::H2Bidi,
            url: format!("http://{addr}/v2/models/demo/bidi"),
            bidi: BidiOptions {
                enabled: true,
                pacing: PacingMode::LockStep,
                min_sessions: Some(3),
                ..BidiOptions::default()
            },
            read_timeout_ms: 5_000,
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
    let (addr, server) = spawn_server(ServerOptions {
        status: 200,
        end_without_close: false,
    })
    .await;
    // Each echoed response is larger than half the default 64 KiB stream
    // window, so the second chunk only arrives if the client releases inbound
    // flow-control capacity.
    let spec = bidi_spec(addr, 2, 40 * 1024);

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
    assert_eq!(bidi["transport"], json!("h2"));
    assert_eq!(bidi["pacing_mode"], json!("lock_step"));
    assert_eq!(bidi["sessions"], json!(5));
    assert_eq!(bidi["failed_sessions"], json!(0));
    // The ready frame and two echoes are all consumer data frames.
    assert_eq!(bidi["chunks_per_session"]["mean"], json!(3.0));
    assert!(bidi["open_latency_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(bidi["close_to_final_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(bidi["session_duration_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(bidi["chunk_roundtrip_ms"]["mean"].as_f64().unwrap() >= 0.0);
    assert!(bidi.get("sessions_per_sec").is_some());
}

#[tokio::test]
async fn non_200_response_maps_to_status_error() {
    let (addr, server) = spawn_server(ServerOptions {
        status: 404,
        end_without_close: false,
    })
    .await;
    let spec = bidi_spec(addr, 1, 0);

    let target = build_bidi_target(&spec).await.unwrap();
    let results = run_spec_bidi(&spec, target.as_ref()).await.unwrap();
    server.abort();

    let result = &results[0];
    assert_eq!(result.successful, 0);
    assert_eq!(result.failed, 5);
    assert_eq!(result.error_kinds.get("status"), Some(&5));
}

#[tokio::test]
async fn stream_end_without_close_is_a_stream_error() {
    let (addr, server) = spawn_server(ServerOptions {
        status: 200,
        end_without_close: true,
    })
    .await;
    let spec = bidi_spec(addr, 1, 0);

    let target = build_bidi_target(&spec).await.unwrap();
    let results = run_spec_bidi(&spec, target.as_ref()).await.unwrap();
    server.abort();

    let result = &results[0];
    assert_eq!(result.successful, 0);
    assert_eq!(result.failed, 5);
    assert_eq!(result.error_kinds.get("stream"), Some(&5));
    assert!(
        result
            .errors
            .iter()
            .any(|message| message.contains("without close frame")),
        "errors: {:?}",
        result.errors
    );
}
