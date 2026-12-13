//! Shared ZMQ test workers for the gRPC unit tests.

use bytes::Bytes;
use prost::Message;

use crate::proto::liteserver as pb;

pub(crate) fn metric_test_endpoint(name: &str) -> String {
    #[cfg(unix)]
    {
        format!(
            "ipc://{}",
            std::env::temp_dir()
                .join(format!(
                    "lite-server-grpc-met-{}-{}.sock",
                    name,
                    std::process::id()
                ))
                .display()
        )
    }
    #[cfg(windows)]
    {
        format!("tcp://127.0.0.1:{}", 36000 + std::process::id() % 1000)
    }
}

/// PAIR worker answering every unary request with an Ok Single.
pub(crate) fn spawn_ok_worker(endpoint: String) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let resp = pb::Response {
                uid: req.uid,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    error_origin: None,
                    data: Bytes::from_static(b"{\"ok\":true}"),
                    status: Some(pb::Status {
                        code: "Ok".to_string(),
                        message: String::new(),
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            };
            if s.send(resp.encode_to_vec(), 0).is_err() {
                return;
            }
        }
    })
}

/// PAIR worker answering every unary request with an Ok Single carrying a
/// worker-reported `status_code` (the worker may override the
/// transport status while `Status.code` stays "Ok").
pub(crate) fn spawn_status_code_worker(
    endpoint: String,
    status_code: i32,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let resp = pb::Response {
                uid: req.uid,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    error_origin: None,
                    data: Bytes::from_static(b"{\"ok\":true}"),
                    status: Some(pb::Status {
                        code: "Ok".to_string(),
                        message: String::new(),
                    }),
                    status_code,
                    ..Default::default()
                })),
                ..Default::default()
            };
            if s.send(resp.encode_to_vec(), 0).is_err() {
                return;
            }
        }
    })
}

/// PAIR worker answering every unary request with a numeric-500 Error single
/// stamped with `origin` and a structured body carrying a leaky detail.
pub(crate) fn spawn_error_worker(
    endpoint: String,
    origin: &'static str,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let resp = pb::Response {
                uid: req.uid,
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    error_origin: Some(origin.to_string()),
                    data: Bytes::from_static(
                        br#"{"error":{"type":"server_error","message":"secret detail"}}"#,
                    ),
                    status: Some(pb::Status {
                        code: "Error".to_string(),
                        message: "500".to_string(),
                    }),
                    status_code: 500,
                    ..Default::default()
                })),
                ..Default::default()
            };
            if s.send(resp.encode_to_vec(), 0).is_err() {
                return;
            }
        }
    })
}

/// PAIR worker that accepts a stream Open (so the core registers the route)
/// and then stays silent: it never produces a Chunk or Done. Used to prove a
/// client disconnect is reclaimed without waiting for worker output.
pub(crate) fn spawn_silent_stream_worker(endpoint: String) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while s.recv_bytes(0).is_ok() {}
    })
}

/// PAIR worker answering a stream Open with `chunks` back-to-back Chunk
/// frames and then stalling (no Done). A client that stops draining the
/// response channel makes the forwarder block in its bounded send, which is
/// what exercises the send-side idle/deadline reclaim. Other requests (e.g.
/// the trailing Cancel) get a bare ack.
pub(crate) fn spawn_burst_stream_worker(
    endpoint: String,
    chunks: usize,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let is_open = matches!(
                req.payload,
                Some(pb::request::Payload::Stream(pb::StreamRequest {
                    action: Some(pb::stream_request::Action::Open(_)),
                    ..
                }))
            );
            if !is_open {
                let ack = pb::Response {
                    uid: req.uid,
                    ..Default::default()
                };
                let _ = s.send(ack.encode_to_vec(), 0);
                continue;
            }
            let Some(pb::request::Payload::Stream(st)) = req.payload else {
                continue;
            };
            let mk = |payload| pb::Response {
                payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                    stream_id: st.stream_id.clone(),
                    payload: Some(payload),
                })),
                ..Default::default()
            };
            for _ in 0..chunks {
                let _ = s.send(
                    mk(pb::stream_response::Payload::Chunk(
                        pb::StreamChunkResponse {
                            data: Bytes::from_static(b"{}"),
                            is_final: false,
                        },
                    ))
                    .encode_to_vec(),
                    0,
                );
            }
            // STALL: no Done; only the client reclaim can end the stream.
        }
    })
}

/// PAIR worker answering a stream Open with one Chunk + Done; other
/// requests (e.g. the trailing Cancel) get a bare ack so the client's
/// request/response exchange completes instead of hanging to timeout.
pub(crate) fn spawn_stream_worker(endpoint: String) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        while let Ok(bytes) = s.recv_bytes(0) {
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let is_open = matches!(
                req.payload,
                Some(pb::request::Payload::Stream(pb::StreamRequest {
                    action: Some(pb::stream_request::Action::Open(_)),
                    ..
                }))
            );
            if !is_open {
                // Ack (Cancel etc.) so the awaiting send() completes.
                let ack = pb::Response {
                    uid: req.uid,
                    ..Default::default()
                };
                let _ = s.send(ack.encode_to_vec(), 0);
                continue;
            }
            let Some(pb::request::Payload::Stream(st)) = req.payload else {
                continue;
            };
            let mk = |payload| pb::Response {
                payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                    stream_id: st.stream_id.clone(),
                    payload: Some(payload),
                })),
                ..Default::default()
            };
            let _ = s.send(
                mk(pb::stream_response::Payload::Chunk(
                    pb::StreamChunkResponse {
                        data: Bytes::from_static(b"{}"),
                        is_final: false,
                    },
                ))
                .encode_to_vec(),
                0,
            );
            let _ = s.send(
                mk(pb::stream_response::Payload::Done(pb::StreamDone::default())).encode_to_vec(),
                0,
            );
        }
    })
}
