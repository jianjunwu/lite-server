// Client-input send failures through the ZMQ actor. Split into a sibling file
// to keep the actor test module under the file-size ratchet.

use super::*;

/// A fire-and-forget input frame (Chunk/Close) whose socket send fails must
/// not vanish: `send_raw` already returned Ok at enqueue time, so the actor
/// is the only place the drop is observable. The registered stream route must
/// receive a terminal Error frame (never a Done, never a clean EOF).
#[tokio::test]
async fn failed_raw_input_send_delivers_terminal_stream_error() {
    let ctx = zmq::Context::new();
    let socket = ctx.socket(zmq::PAIR).unwrap();
    // No peer connected: send fails with EAGAIN once the send timeout fires.
    socket.set_sndtimeo(50).unwrap();
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<ZmqCommand>(8);
    let mut pending: HashMap<String, oneshot::Sender<pb::Response>> = HashMap::new();
    let mut stream_routes: HashMap<String, mpsc::Sender<pb::StreamResponse>> = HashMap::new();
    let (chunk_tx, mut chunk_rx) = mpsc::channel::<pb::StreamResponse>(STREAM_CHANNEL_SIZE);
    stream_routes.insert("s-input".to_string(), chunk_tx);

    cmd_tx
        .send(ZmqCommand::Raw {
            request: crate::streaming::build_stream_chunk(
                "s-input",
                bytes::Bytes::from_static(b"x"),
            ),
        })
        .await
        .unwrap();
    drain_commands(&mut cmd_rx, &socket, &mut pending, &mut stream_routes);

    let term = tokio::time::timeout(Duration::from_secs(2), chunk_rx.recv())
        .await
        .expect("failed input send must deliver a terminal frame, not look like EOF")
        .expect("stream route must not be dropped silently");
    match term.payload {
        Some(pb::stream_response::Payload::Error(e)) => {
            assert!(e.message.contains("ZMQ send"), "message: {}", e.message);
        }
        other => panic!("expected terminal Error frame, got {other:?}"),
    }
    assert!(
        !stream_routes.contains_key("s-input"),
        "the dead route must be removed"
    );
}
