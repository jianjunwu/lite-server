// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Worker-protocol contract: a fake core drives the reference worker.
//!
//! Spawns the real `echo-worker` binary, reads the handshake, and speaks the
//! `liteserver` protobuf over a ZMQ PAIR socket. No HTTP server and no model
//! runtime: this isolates the worker protocol boundary (handshake, typed
//! OpenAI operations, stream frames, graceful stop).
//!
//! Endpoints are ipc sockets on Unix and OS-assigned localhost TCP ports on
//! Windows (libzmq has no ipc transport there); see `tests/common`.

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use bytes::Bytes;
use common::{bind_pair, remove_ipc, temp_file, worker_binary, BoundPair};
use prost::Message;
use serde_json::json;
use worker_protocol::{
    ChatMessage, ChatRequest, ChatResponse, CompletionRequest, CompletionResponse,
    EmbeddingRequest, EmbeddingResponse,
};
use worker_runtime::pb::liteserver as pb;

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
    spawn_worker_opts(endpoint, socket, &[], &[])
}

fn spawn_worker_opts(
    endpoint: &str,
    socket: &zmq::Socket,
    extra_args: &[&str],
    envs: &[(&str, &str)],
) -> Worker {
    let mut command = Command::new(worker_binary());
    command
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
            "debug",
        ])
        .args(extra_args)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    for (key, value) in envs {
        command.env(key, value);
    }
    let mut child = command.spawn().expect("spawn echo-worker");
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
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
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
    remove_ipc(ipc_path);
}

#[test]
fn custom_config_flows_from_launch_into_predict() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");

    // The `--config` YAML is parsed once before setup; setup captures the
    // `custom` subtree and predict echoes it back on request.
    let config_path = temp_file("contract-config.yaml");
    std::fs::write(
        &config_path,
        "custom:\n  label: contract\n  nested:\n    threshold: 7\n    enabled: true\n  \
         tags: [alpha, beta]\n",
    )
    .expect("write model config");
    let config_arg = config_path.to_string_lossy().into_owned();
    let worker = spawn_worker_opts(&endpoint, &socket, &["--config", &config_arg], &[]);
    assert_eq!(worker.handshake["status"], "ready");

    send(
        &socket,
        pb::Request {
            uid: "cfg-1".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: Bytes::from_static(br#"{"input":1,"include_config":true}"#),
            })),
        },
    );
    let response = recv(&socket);
    let single = match response.payload {
        Some(pb::response::Payload::Single(single)) => single,
        other => panic!("expected a single response, got {other:?}"),
    };
    let body: serde_json::Value = serde_json::from_slice(&single.data).expect("unary JSON");
    assert_eq!(body["output"], 2);
    assert_eq!(body["config"]["label"], "contract");
    assert_eq!(body["config"]["nested"]["threshold"], 7);
    assert_eq!(body["config"]["nested"]["enabled"], true);
    assert_eq!(body["config"]["tags"], json!(["alpha", "beta"]));

    drop(worker);
    remove_ipc(ipc_path);
    let _ = std::fs::remove_file(config_path);
}

#[test]
fn fake_core_drives_typed_openai_unary_and_stream() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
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

    remove_ipc(ipc_path);
}

/// Send a native-batch request and return the decoded batch response.
fn drive_batch(socket: &zmq::Socket, uid: &str, items: Vec<pb::BatchItem>) -> pb::BatchResponse {
    send(
        socket,
        pb::Request {
            uid: uid.to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Batch(pb::BatchRequest { items })),
        },
    );
    let response = recv(socket);
    assert_eq!(response.uid, uid, "the batch reply keeps the request uid");
    match response.payload {
        Some(pb::response::Payload::Batch(batch)) => batch,
        other => panic!("expected a batch response, got {other:?}"),
    }
}

fn batch_item(uid: &str, data: &'static [u8]) -> pb::BatchItem {
    pb::BatchItem {
        uid: uid.to_string(),
        data: Bytes::from_static(data),
        ..Default::default()
    }
}

#[test]
fn fake_core_drives_native_batch() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let worker = spawn_worker(&endpoint, &socket);
    assert_eq!(worker.handshake["capabilities"]["batch"], true);

    // Two items in one BatchRequest run through the native batch →
    // predict_batch → unbatch chain; per-item results keep the wire order.
    let batch = drive_batch(
        &socket,
        "batch-1",
        vec![
            batch_item("item-a", br#"{"input":21}"#),
            batch_item("item-b", br#"{"input":5}"#),
        ],
    );
    assert_eq!(batch.items.len(), 2, "one response per request item");
    assert_eq!(batch.items[0].uid, "item-a");
    assert_eq!(batch.items[1].uid, "item-b");
    for item in &batch.items {
        assert_eq!(item.status.as_ref().map(|s| s.code.as_str()), Some("Ok"));
        // Python parity: a 200 leaves the proto3 status_code at zero.
        assert_eq!(item.status_code, 0);
        let body: serde_json::Value = serde_json::from_slice(&item.data).expect("item JSON");
        assert_eq!(body["batch_size"], 2, "both items reached predict_batch");
    }
    let first: serde_json::Value = serde_json::from_slice(&batch.items[0].data).expect("item JSON");
    let second: serde_json::Value =
        serde_json::from_slice(&batch.items[1].data).expect("item JSON");
    assert_eq!(first["output"], 42, "item order maps back to item uids");
    assert_eq!(second["output"], 10);

    drop(worker);
    remove_ipc(ipc_path);
}

#[test]
fn fake_core_batch_isolates_a_malformed_item() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    // A malformed item body is a per-item error, not a batch-wide one: the
    // valid sibling still runs the native chain (Python `_handle_batch`
    // parity), and the response keeps the request order.
    let batch = drive_batch(
        &socket,
        "batch-2",
        vec![
            batch_item("good", br#"{"input":3}"#),
            batch_item("bad", b"{not json"),
        ],
    );
    assert_eq!(batch.items.len(), 2);
    assert_eq!(batch.items[0].uid, "good");
    assert_eq!(batch.items[1].uid, "bad");

    let good: serde_json::Value =
        serde_json::from_slice(&batch.items[0].data).expect("good item JSON");
    assert_eq!(good["output"], 6);
    assert_eq!(
        good["batch_size"], 1,
        "only the decodable item reaches predict_batch"
    );

    let bad = &batch.items[1];
    assert_eq!(bad.status.as_ref().map(|s| s.code.as_str()), Some("Error"));
    assert_eq!(bad.status_code, 400);
    let body: serde_json::Value = serde_json::from_slice(&bad.data).expect("error JSON");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "invalid_json");

    remove_ipc(ipc_path);
}

#[test]
fn fake_core_drives_bidi_frames() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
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
                    // A default-meta open is a JSON session: chunks must be
                    // valid JSON (Python parity — malformed JSON is a
                    // terminal 400, not a raw-bytes delivery).
                    data: Bytes::from_static(b"{\"text\": \"hi\"}"),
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

    remove_ipc(ipc_path);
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
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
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

    remove_ipc(ipc_path);
}

#[test]
fn fake_core_sees_model_initiated_bidi_error() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    // The model calls `BidiSender::error()`: the session ends with an error
    // frame, no Done, and no on_close final chunk (the sender's direct error
    // signal does not run the chunk-handler error pipeline).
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

    remove_ipc(ipc_path);
}

#[test]
fn fake_core_bidi_close_then_error_does_not_hang() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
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

    remove_ipc(ipc_path);
}

#[test]
fn fake_core_bidi_close_with_held_sender_completes() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    // The model stores a sender clone (`__hold__`) and never sends through
    // it. A client close must still finish the session: dropping the session
    // releases the clone, the drain sees the channel close, and the terminal
    // Done is emitted. Before the fix the drain join parked forever on the
    // held clone and no Done ever arrived.
    open_bidi_and_chunk(&socket, "b-hold-close", "__hold__");
    send(
        &socket,
        pb::Request {
            uid: "b-hold-close-close".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: "b-hold-close".to_string(),
                action: Some(pb::stream_request::Action::Close(pb::StreamClose {})),
            })),
        },
    );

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
        "on_close must run exactly once when the model holds a sender clone"
    );

    remove_ipc(ipc_path);
}

/// Read `/echo/lifecycle` through a route-call frame and return the reported
/// stream-close count.
fn lifecycle_stream_closes(socket: &zmq::Socket, uid: &str) -> u64 {
    send(
        socket,
        pb::Request {
            uid: uid.to_string(),
            meta: Some(pb::RequestMeta {
                route: "/echo/lifecycle".to_string(),
                method: "GET".to_string(),
                ..Default::default()
            }),
            payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
                data: Bytes::new(),
            })),
        },
    );
    let response = loop {
        let response = recv(socket);
        // Stream frames from the session under test may still be in flight;
        // the route reply is the Single frame.
        if matches!(response.payload, Some(pb::response::Payload::Single(_))) {
            break response;
        }
    };
    let Some(pb::response::Payload::Single(single)) = response.payload else {
        panic!("expected a single response, got {:?}", response.payload);
    };
    let value: serde_json::Value = serde_json::from_slice(&single.data).expect("lifecycle JSON");
    value["stream_closes"]
        .as_u64()
        .expect("stream_closes field")
}

#[test]
fn fake_core_bidi_cancel_with_held_sender_reaps_session() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let _worker = spawn_worker(&endpoint, &socket);

    // The model holds a sender clone and stops sending; the core cancels the
    // stream. The drain must wake on the cancellation token (not on the next
    // chunk) so the session task finishes and `on_stream_close` fires. Before
    // the fix the drain parked on `recv` forever and the close callback never
    // ran.
    open_bidi_and_chunk(&socket, "b-hold-cancel", "__hold__");
    // Wait for the on_open chunk: it is emitted after the session registered,
    // so the cancel below cannot race the open and be dropped.
    loop {
        let response = recv(&socket);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame");
        };
        if let Some(pb::stream_response::Payload::Chunk(chunk)) = stream.payload {
            let value: serde_json::Value =
                serde_json::from_slice(&chunk.data).expect("bidi chunk JSON");
            if value.get("open").is_some() {
                break;
            }
        }
    }
    send(
        &socket,
        pb::Request {
            uid: "b-hold-cancel-cancel".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: "b-hold-cancel".to_string(),
                action: Some(pb::stream_request::Action::Cancel(pb::StreamCancel {
                    grace_ms: None,
                    reason: None,
                })),
            })),
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut closes = 0;
    while std::time::Instant::now() < deadline {
        closes = lifecycle_stream_closes(&socket, "lifecycle-poll");
        if closes >= 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        closes, 1,
        "a cancelled bidi session must be reaped (on_stream_close fired)"
    );

    remove_ipc(ipc_path);
}

#[test]
fn fake_core_cb_worker_runs_teardown_on_stop() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let marker = temp_file("teardown-marker");
    let _ = std::fs::remove_file(&marker);
    let marker_str = marker.display().to_string();
    let mut worker = spawn_worker_opts(
        &endpoint,
        &socket,
        &["--continuous-batching"],
        &[("ECHO_TEARDOWN_MARKER", marker_str.as_str())],
    );

    // The continuous-batching step loop is a process-lifetime task; the
    // shutdown path must abort it so its state clone releases and backend
    // teardown runs. Before the fix the live clone made the state unwrap
    // fail and teardown was silently skipped.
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
    assert!(
        marker.exists(),
        "backend teardown must run on stop in continuous-batching mode"
    );

    let _ = std::fs::remove_file(&marker);
    remove_ipc(ipc_path);
}

#[test]
fn fake_core_stop_tears_down_a_live_decoupled_stream() {
    let context = zmq::Context::new();
    let BoundPair {
        endpoint,
        socket,
        ipc_path,
    } = bind_pair(&context, "contract");
    socket.set_rcvtimeo(10_000).expect("rcv timeout");
    let marker = temp_file("live-teardown-marker");
    let _ = std::fs::remove_file(&marker);
    let marker_str = marker.display().to_string();
    let mut worker = spawn_worker_opts(
        &endpoint,
        &socket,
        &[],
        &[("ECHO_TEARDOWN_MARKER", marker_str.as_str())],
    );

    // A model-controlled stream that holds its sender open and never closes.
    // Its driver task outlives the open frame and keeps a `RuntimeState`
    // clone, so stop must cancel and reap it before unwrapping the state;
    // otherwise backend teardown is skipped.
    send(
        &socket,
        pb::Request {
            uid: "live-decoupled-open".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: "live-decoupled".to_string(),
                action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                    data: Bytes::from_static(br#"{"decoupled_hold":true}"#),
                    meta: Some(pb::RequestMeta::default()),
                    decoupled: Some(true),
                    bidi: None,
                })),
            })),
        },
    );
    // The first chunk proves the session registered and is holding.
    loop {
        let response = recv(&socket);
        let Some(pb::response::Payload::Stream(stream)) = response.payload else {
            panic!("expected a stream frame, got {:?}", response.payload);
        };
        if matches!(stream.payload, Some(pb::stream_response::Payload::Chunk(_))) {
            break;
        }
    }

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
    assert!(
        marker.exists(),
        "backend teardown must run even when a live stream still holds state"
    );

    let _ = std::fs::remove_file(&marker);
    remove_ipc(ipc_path);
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
