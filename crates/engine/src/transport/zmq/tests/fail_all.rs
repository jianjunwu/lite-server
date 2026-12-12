use super::*;

/// A momentarily full command queue must still deliver `FailAll` once the
/// actor drains: the crash path defers instead of dropping the fail-fast
/// signal.
#[tokio::test]
async fn deferred_fail_all_delivers_once_the_command_queue_drains() {
    let (tx, mut rx) = mpsc::channel(1);
    tx.send(ZmqCommand::Raw {
        request: pb::Request::default(),
    })
    .await
    .unwrap();

    let ctx = zmq::Context::new();
    let endpoint = format!("inproc://fail-all-deferred-{}", std::process::id());
    let actor = ctx.socket(zmq::PAIR).unwrap();
    actor.bind(&endpoint).unwrap();
    let peer = ctx.socket(zmq::PAIR).unwrap();
    peer.connect(&endpoint).unwrap();
    let wake = ActorWake {
        wake_tx: Some(std::sync::Arc::new(std::sync::Mutex::new(peer))),
        actor_asleep: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
        wake_send_count: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let wake_count = wake.wake_send_count.clone();

    // Reproduce the full-queue branch, then hand the command to the deferred
    // delivery path.
    let cmd = ZmqCommand::FailAll {
        reason: "worker process exited unexpectedly".to_string(),
    };
    let cmd = match tx.try_send(cmd) {
        Err(tokio::sync::mpsc::error::TrySendError::Full(cmd)) => cmd,
        Ok(()) => panic!("expected a full command queue"),
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
            panic!("command queue closed unexpectedly")
        }
    };
    let delivery = tokio::spawn(deliver_fail_all(
        tx.clone(),
        cmd,
        wake,
        Duration::from_secs(1),
    ));

    // The actor's next drain frees the slot; the deferred send then lands and
    // wakes the actor.
    assert!(matches!(rx.recv().await, Some(ZmqCommand::Raw { .. })));
    let delivered = rx.recv().await.expect("deferred FailAll delivery");
    match delivered {
        ZmqCommand::FailAll { reason } => {
            assert_eq!(reason, "worker process exited unexpectedly");
        }
        _ => panic!("expected FailAll, got a different command"),
    }
    delivery.await.unwrap();

    assert_eq!(wake_count.load(std::sync::atomic::Ordering::Relaxed), 1);
    let mut wake_byte = zmq::Message::new();
    assert!(
        actor.recv(&mut wake_byte, zmq::DONTWAIT).is_ok(),
        "the actor must be woken after a deferred delivery"
    );
}
