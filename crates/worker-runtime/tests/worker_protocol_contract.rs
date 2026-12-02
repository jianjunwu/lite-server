// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! C2 worker-protocol contract: a fake core drives the reference worker.
//!
//! Spawns the real `echo-worker` binary, reads the handshake, and speaks the
//! `liteserver` protobuf over a ZMQ PAIR socket. No HTTP server and no model
//! runtime: this isolates the worker protocol boundary (handshake, typed
//! OpenAI operations, stream frames, graceful stop).

#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use bytes::Bytes;
use prost::Message;
use serde_json::json;
use worker_protocol::{
    ChatMessage, ChatRequest, ChatResponse, CompletionRequest, CompletionResponse,
    EmbeddingRequest, EmbeddingResponse,
};
use worker_runtime::pb::liteserver as pb;

fn worker_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_echo-worker"))
}

fn endpoint() -> (String, PathBuf) {
    // Wall-clock nanos are too coarse on some platforms (µs on macOS): tests
    // starting in the same tick would bind the same ipc path and fail with
    // EADDRINUSE. A process-local counter makes every endpoint unique.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "lite-server-contract-{}-{seq}.sock",
        std::process::id()
    ));
    (format!("ipc://{}", path.display()), path)
}

struct Worker {
    child: Child,
    handshake: serde_json::Value,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_worker(endpoint: &str, socket: &zmq::Socket) -> Worker {
    let mut child = Command::new(worker_binary())
        .args([
            "--model-name",
            "echo",
            "--version",
            "1",
            "--worker-id",
            "0",
            "--endpoint",
            endpoint,
            "--log-level",
            "warn",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn echo-worker");
    let stdout = child.stdout.take().expect("worker stdout");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let read = BufReader::new(stdout).read_line(&mut line);
        let _ = tx.send(read.map(|_| line));
    });
    let line = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("worker handshake must arrive")
        .expect("read worker handshake");
    let handshake: serde_json::Value =
        serde_json::from_str(line.trim()).expect("handshake is JSON");
    // The worker connects before printing ready; the PAIR socket is bound, so
    // a send would queue even if the connect has not completed yet.
    let _ = socket;
    Worker { child, handshake }
}

fn send(socket: &zmq::Socket, request: pb::Request) {
    socket
        .send(request.encode_to_vec(), 0)
        .expect("send worker frame");
}

fn recv(socket: &zmq::Socket) -> pb::Response {
    let bytes = socket.recv_bytes(0).expect("receive worker frame");
    pb::Response::decode(bytes.as_slice()).expect("decode worker response")
}

fn chat_request() -> ChatRequest {
    ChatRequest {
        model: Some("echo".to_string()),
        messages: vec![ChatMessage {
            role: "user".to_string(),
            content: json!("hi"),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: Default::default(),
        }],
        ..Default::default()
    }
}

#[test]
fn handshake_advertises_the_openai_surface() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");
    let worker = spawn_worker(&endpoint, &socket);

    let capabilities = &worker.handshake["capabilities"];
    assert_eq!(capabilities["unary"], true);
    assert_eq!(capabilities["protocols"]["openai"], true);
    assert_eq!(capabilities["openai"]["chat"], true);
    assert_eq!(capabilities["openai"]["stream"], true);
    assert_eq!(capabilities["openai"]["completions"], true);
    assert_eq!(capabilities["openai"]["embeddings"], true);
    assert_eq!(capabilities["openai"]["usage_reporting"], true);

    drop(worker);
    let _ = std::fs::remove_file(socket_path);
}

#[test]
fn fake_core_drives_typed_openai_unary_and_stream() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let mut worker = spawn_worker(&endpoint, &socket);

    // Unary chat: the worker returns the typed response under `single`.
    send(
        &socket,
        pb::Request {
            uid: "chat-1".to_string(),
            meta: Some(pb::RequestMeta {
                operation: Some("chat".to_string()),
                ..Default::default()
            }),
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: Bytes::from(serde_json::to_vec(&chat_request()).unwrap()),
            })),
        },
    );
    let response = recv(&socket);
    let single = match response.payload {
        Some(pb::response::Payload::Single(single)) => single,
        other => panic!("expected a single response, got {other:?}"),
    };
    let chat: ChatResponse = serde_json::from_slice(&single.data).expect("typed chat response");
    assert_eq!(chat.choices[0].message.content, "echo:hi");
    assert_eq!(chat.usage.unwrap().total_tokens, 2);

    // Embeddings.
    let embedding_request = EmbeddingRequest {
        model: Some("echo".to_string()),
        input: json!(["a"]),
        ..Default::default()
    };
    send(
        &socket,
        pb::Request {
            uid: "emb-1".to_string(),
            meta: Some(pb::RequestMeta {
                operation: Some("embeddings".to_string()),
                ..Default::default()
            }),
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: Bytes::from(serde_json::to_vec(&embedding_request).unwrap()),
            })),
        },
    );
    let response = recv(&socket);
    let single = match response.payload {
        Some(pb::response::Payload::Single(single)) => single,
        other => panic!("expected a single response, got {other:?}"),
    };
    let embedding: EmbeddingResponse =
        serde_json::from_slice(&single.data).expect("typed embedding response");
    assert_eq!(embedding.data[0].embedding, json!([0.1, 0.2]));

    // Completions.
    let completion_request = CompletionRequest {
        model: Some("echo".to_string()),
        prompt: json!("hi"),
        ..Default::default()
    };
    send(
        &socket,
        pb::Request {
            uid: "cmpl-1".to_string(),
            meta: Some(pb::RequestMeta {
                operation: Some("completions".to_string()),
                ..Default::default()
            }),
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: Bytes::from(serde_json::to_vec(&completion_request).unwrap()),
            })),
        },
    );
    let response = recv(&socket);
    let single = match response.payload {
        Some(pb::response::Payload::Single(single)) => single,
        other => panic!("expected a single response, got {other:?}"),
    };
    let completion: CompletionResponse =
        serde_json::from_slice(&single.data).expect("typed completion response");
    assert_eq!(completion.choices[0].text, "echo:hi");

    // Streaming chat: serialized ChatChunk frames followed by Done.
    send(
        &socket,
        pb::Request {
            uid: "stream-1".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: "s1".to_string(),
                action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                    data: Bytes::from(serde_json::to_vec(&chat_request()).unwrap()),
                    meta: Some(pb::RequestMeta {
                        operation: Some("chat".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
            })),
        },
    );
    let mut contents = Vec::new();
    let mut saw_done = false;
    while !saw_done {
        let response = recv(&socket);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame");
        };
        match stream.payload {
            Some(pb::stream_response::Payload::Chunk(chunk)) => {
                let value: serde_json::Value =
                    serde_json::from_slice(&chunk.data).expect("chunk JSON");
                assert_eq!(value["object"], "chat.completion.chunk");
                if let Some(content) = value["choices"][0]["delta"]["content"].as_str() {
                    contents.push(content.to_string());
                }
            }
            Some(pb::stream_response::Payload::Done(_)) => saw_done = true,
            other => panic!("unexpected stream payload: {other:?}"),
        }
    }
    assert_eq!(contents, vec!["a", "b"]);

    // Graceful stop: the worker exits without a reply.
    send(
        &socket,
        pb::Request {
            uid: "stop".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stop(pb::StopRequest {})),
        },
    );
    let status = worker
        .child
        .wait_timeout(Duration::from_secs(10))
        .expect("wait for worker exit");
    assert!(status.success(), "worker must stop cleanly");

    let _ = std::fs::remove_file(socket_path);
}

#[test]
fn fake_core_drives_bidi_frames() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    send(
        &socket,
        pb::Request {
            uid: "bidi-1".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: "b1".to_string(),
                action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                    data: Bytes::from(serde_json::to_vec(&json!({"hello": "world"})).unwrap()),
                    meta: Some(pb::RequestMeta::default()),
                    bidi: Some(true),
                    ..Default::default()
                })),
            })),
        },
    );
    send(
        &socket,
        pb::Request {
            uid: "bidi-chunk".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: "b1".to_string(),
                action: Some(pb::stream_request::Action::Chunk(pb::StreamChunk {
                    data: Bytes::from_static(b"hi"),
                })),
            })),
        },
    );
    send(
        &socket,
        pb::Request {
            uid: "bidi-close".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: "b1".to_string(),
                action: Some(pb::stream_request::Action::Close(pb::StreamClose {})),
            })),
        },
    );

    let mut opened = false;
    let mut chunked = false;
    let mut closed = false;
    let mut saw_done = false;
    while !saw_done {
        let response = recv(&socket);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame");
        };
        match stream.payload {
            Some(pb::stream_response::Payload::Chunk(chunk)) => {
                let value: serde_json::Value =
                    serde_json::from_slice(&chunk.data).expect("bidi chunk JSON");
                if value.get("open").is_some() {
                    opened = true;
                    assert_eq!(value["open"]["hello"], "world");
                }
                if value.get("chunk").is_some() {
                    chunked = true;
                    assert_eq!(value["chunk"], "hi");
                }
                if value.get("closed").is_some() {
                    closed = true;
                }
            }
            Some(pb::stream_response::Payload::Done(_)) => saw_done = true,
            other => panic!("unexpected bidi payload: {other:?}"),
        }
    }
    assert!(opened && chunked && closed, "missing bidi frames");

    let _ = std::fs::remove_file(socket_path);
}

/// Send a bidi open for `stream_id` plus one `{"text": text}` chunk.
fn open_bidi_and_chunk(socket: &zmq::Socket, stream_id: &str, text: &str) {
    send(
        socket,
        pb::Request {
            uid: format!("{stream_id}-open"),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: stream_id.to_string(),
                action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                    data: Bytes::from(serde_json::to_vec(&json!({"hello": "world"})).unwrap()),
                    meta: Some(pb::RequestMeta::default()),
                    bidi: Some(true),
                    ..Default::default()
                })),
            })),
        },
    );
    send(
        socket,
        pb::Request {
            uid: format!("{stream_id}-chunk"),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: stream_id.to_string(),
                action: Some(pb::stream_request::Action::Chunk(pb::StreamChunk {
                    data: Bytes::from(serde_json::to_vec(&json!({"text": text})).unwrap()),
                })),
            })),
        },
    );
}

#[test]
fn fake_core_sees_model_initiated_bidi_close() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    // The model calls `BidiSender::close()` instead of the client sending a
    // close frame: the session must still end with the on_close balance and
    // a terminal Done.
    open_bidi_and_chunk(&socket, "b-close", "__close__");

    let mut closed_chunks = 0;
    let mut saw_done = false;
    while !saw_done {
        let response = recv(&socket);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame");
        };
        match stream.payload {
            Some(pb::stream_response::Payload::Chunk(chunk)) => {
                let value: serde_json::Value =
                    serde_json::from_slice(&chunk.data).expect("bidi chunk JSON");
                if value.get("closed").is_some() {
                    closed_chunks += 1;
                }
            }
            Some(pb::stream_response::Payload::Done(_)) => saw_done = true,
            other => panic!("unexpected bidi payload: {other:?}"),
        }
    }
    assert_eq!(
        closed_chunks, 1,
        "on_close must run exactly once after a model-initiated close"
    );

    let _ = std::fs::remove_file(socket_path);
}

#[test]
fn fake_core_sees_model_initiated_bidi_error() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    // The model calls `BidiSender::error()`: the session must end with an
    // error frame, no Done, and no on_close final chunk (same shape as a
    // failing on_chunk).
    open_bidi_and_chunk(&socket, "b-error", "__error__");

    let mut saw_error = false;
    while !saw_error {
        let response = recv(&socket);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame");
        };
        match stream.payload {
            Some(pb::stream_response::Payload::Chunk(chunk)) => {
                let value: serde_json::Value =
                    serde_json::from_slice(&chunk.data).expect("bidi chunk JSON");
                assert!(
                    value.get("closed").is_none(),
                    "on_close must not run after a model-initiated error"
                );
            }
            Some(pb::stream_response::Payload::Error(error)) => {
                assert!(
                    error.message.contains("bidi failed by model"),
                    "error frame carries the model message: {}",
                    error.message
                );
                saw_error = true;
            }
            Some(pb::stream_response::Payload::Done(_)) => {
                panic!("a model-initiated error must not emit Done")
            }
            other => panic!("unexpected bidi payload: {other:?}"),
        }
    }

    let _ = std::fs::remove_file(socket_path);
}

#[test]
fn fake_core_bidi_close_then_error_does_not_hang() {
    let (endpoint, socket_path) = endpoint();
    let context = zmq::Context::new();
    let socket = context.socket(zmq::PAIR).expect("PAIR socket");
    socket.bind(&endpoint).expect("bind endpoint");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    // The model issues close() and error() back to back: the first terminal
    // signal wins, and delivering the second must never block the drain
    // (a full terminal channel would otherwise deadlock the session).
    open_bidi_and_chunk(&socket, "b-close-error", "__close_error__");

    let mut closed_chunks = 0;
    let mut saw_done = false;
    while !saw_done {
        let response = recv(&socket);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame");
        };
        match stream.payload {
            Some(pb::stream_response::Payload::Chunk(chunk)) => {
                let value: serde_json::Value =
                    serde_json::from_slice(&chunk.data).expect("bidi chunk JSON");
                if value.get("closed").is_some() {
                    closed_chunks += 1;
                }
            }
            Some(pb::stream_response::Payload::Done(_)) => saw_done = true,
            other => panic!("unexpected bidi payload: {other:?}"),
        }
    }
    assert_eq!(closed_chunks, 1, "on_close must run exactly once");

    let _ = std::fs::remove_file(socket_path);
}

trait WaitTimeout {
    fn wait_timeout(&mut self, timeout: Duration) -> std::io::Result<std::process::ExitStatus>;
}

impl WaitTimeout for Child {
    fn wait_timeout(&mut self, timeout: Duration) -> std::io::Result<std::process::ExitStatus> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            if std::time::Instant::now() >= deadline {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "worker did not exit",
                ));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}
