use super::*;

#[cfg(windows)]
static CANCEL_TEST_PORT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn cancel_test_endpoint(tag: &str) -> String {
    #[cfg(unix)]
    {
        let sock =
            std::env::temp_dir().join(format!("lite-server-zmq-{tag}-{}.sock", std::process::id()));
        format!("ipc://{}", sock.display())
    }
    #[cfg(windows)]
    {
        let offset = CANCEL_TEST_PORT.fetch_add(1, Ordering::Relaxed);
        format!(
            "tcp://127.0.0.1:{}",
            36000 + (std::process::id() as usize + offset) % 1000
        )
    }
}

/// A PAIR peer that decodes every frame it receives into `pb::Request` and
/// forwards it over a std channel. It never replies, which is exactly what
/// the timeout/cancel paths need.
fn spawn_recording_peer(
    endpoint: &str,
) -> (
    std::sync::mpsc::Receiver<pb::Request>,
    std::thread::JoinHandle<()>,
) {
    let endpoint = endpoint.to_string();
    let (frames_tx, frames_rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let socket = ctx.socket(zmq::PAIR).expect("peer socket");
        socket.connect(&endpoint).expect("peer connect");
        let _ = socket.set_rcvtimeo(3000);
        loop {
            let bytes = match socket.recv_bytes(0) {
                Ok(bytes) => bytes,
                Err(_) => return,
            };
            let request = match pb::Request::decode(bytes.as_slice()) {
                Ok(request) => request,
                Err(_) => return,
            };
            if frames_tx.send(request).is_err() {
                return;
            }
        }
    });
    (frames_rx, handle)
}

fn single_request(uid: &str) -> pb::Request {
    pb::Request {
        uid: uid.to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: bytes::Bytes::from_static(b"{}"),
        })),
    }
}

#[test]
fn cancel_uids_covers_the_data_payloads_only() {
    assert_eq!(cancel_uids(&single_request("single-1")), vec!["single-1"]);

    let route = pb::Request {
        uid: "route-1".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
            data: bytes::Bytes::from_static(b"{}"),
        })),
    };
    assert_eq!(cancel_uids(&route), vec!["route-1"]);

    let batch = pb::Request {
        uid: "batch-1".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Batch(pb::BatchRequest {
            items: vec![
                pb::BatchItem {
                    uid: "item-a".to_string(),
                    data: bytes::Bytes::from_static(b"a"),
                    meta: None,
                },
                pb::BatchItem {
                    uid: "item-b".to_string(),
                    data: bytes::Bytes::from_static(b"b"),
                    meta: None,
                },
            ],
        })),
    };
    assert_eq!(cancel_uids(&batch), vec!["item-a", "item-b"]);

    let stop = pb::Request {
        uid: "stop-1".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Stop(pb::StopRequest {})),
    };
    assert!(cancel_uids(&stop).is_empty());
}

/// Without a v3 handshake the transport must not emit a cancel frame; it
/// keeps the pre-v3 wire silent. An empty uid is a no-op even when enabled.
#[tokio::test]
async fn cancel_is_dropped_without_v3_support_or_a_uid() {
    let endpoint = cancel_test_endpoint("cancel-gate");
    let (frames, peer) = spawn_recording_peer(&endpoint);
    let client = WorkerZmqClient::new(endpoint);
    tokio::time::sleep(Duration::from_millis(200)).await;

    client.cancel("gated-uid", "client_cancel");
    client
        .send_raw(single_request("after-gated"))
        .await
        .expect("send_raw");
    let first = frames
        .recv_timeout(Duration::from_secs(3))
        .expect("the marker frame must arrive");
    assert_eq!(
        first.uid, "after-gated",
        "a cancelling client without v3 support must not put a frame on the wire"
    );

    client.set_supports_cancel(true);
    client.cancel("", "client_cancel");
    client
        .send_raw(single_request("after-empty"))
        .await
        .expect("send_raw");
    let second = frames
        .recv_timeout(Duration::from_secs(3))
        .expect("the second marker frame must arrive");
    assert_eq!(
        second.uid, "after-empty",
        "an empty uid must never be sent as a cancel frame"
    );

    drop(client);
    let _ = peer.join();
}

/// A v3 peer receives a real Cancel frame it can decode, with the uid and the
/// reason the caller supplied.
#[tokio::test]
async fn cancel_emits_a_decodable_frame_for_v3_peers() {
    let endpoint = cancel_test_endpoint("cancel-frame");
    let (frames, peer) = spawn_recording_peer(&endpoint);
    let client = WorkerZmqClient::new(endpoint);
    client.set_supports_cancel(true);
    tokio::time::sleep(Duration::from_millis(200)).await;

    client.cancel("u-cancel", "client_cancel");

    let frame = frames
        .recv_timeout(Duration::from_secs(3))
        .expect("the cancel frame must arrive");
    assert_eq!(frame.uid, "u-cancel");
    match frame.payload {
        Some(pb::request::Payload::Cancel(cancel)) => {
            assert_eq!(cancel.reason.as_deref(), Some("client_cancel"));
        }
        other => panic!("expected Cancel payload, got {other:?}"),
    }

    drop(client);
    let _ = peer.join();
}

/// The response timeout reaps the pending slot, so it must also tell a v3
/// worker to stop every uid carried by the timed-out batch.
#[tokio::test]
async fn send_with_timeout_cancels_every_batch_item() {
    let endpoint = cancel_test_endpoint("cancel-timeout");
    let (frames, peer) = spawn_recording_peer(&endpoint);
    let client = WorkerZmqClient::new(endpoint);
    client.set_supports_cancel(true);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let request = pb::Request {
        uid: "batch-timeout".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Batch(pb::BatchRequest {
            items: vec![
                pb::BatchItem {
                    uid: "timeout-a".to_string(),
                    data: bytes::Bytes::from_static(b"a"),
                    meta: None,
                },
                pb::BatchItem {
                    uid: "timeout-b".to_string(),
                    data: bytes::Bytes::from_static(b"b"),
                    meta: None,
                },
            ],
        })),
    };
    let err = client
        .send_with_timeout(request, Duration::from_millis(200))
        .await
        .expect_err("the peer never replies");
    assert!(matches!(err, AppError::InferenceTimeout(_)));

    let first = frames
        .recv_timeout(Duration::from_secs(3))
        .expect("the request frame must arrive");
    assert!(matches!(
        first.payload,
        Some(pb::request::Payload::Batch(_))
    ));

    let mut cancelled = Vec::new();
    for _ in 0..2 {
        let frame = frames
            .recv_timeout(Duration::from_secs(3))
            .expect("a cancel frame must arrive for each batch item");
        match frame.payload {
            Some(pb::request::Payload::Cancel(cancel)) => {
                assert_eq!(cancel.reason.as_deref(), Some("timeout"));
                cancelled.push(frame.uid);
            }
            other => panic!("expected Cancel payload, got {other:?}"),
        }
    }
    cancelled.sort();
    assert_eq!(cancelled, vec!["timeout-a", "timeout-b"]);

    drop(client);
    let _ = peer.join();
}
