use super::*;

mod cancel;
mod fail_all;
mod input_tests;

/// A wedged actor must not park the caller before the response timeout
/// starts: enqueueing itself is bounded.
#[tokio::test]
async fn enqueue_times_out_when_the_command_channel_is_full() {
    let (tx, _rx) = mpsc::channel(1);
    tx.send(ZmqCommand::Raw {
        request: pb::Request::default(),
    })
    .await
    .unwrap();

    let err = enqueue_command(
        &tx,
        ZmqCommand::Raw {
            request: pb::Request::default(),
        },
        Duration::from_millis(20),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, AppError::Transport(_)),
        "a full command queue must surface as a transport error, got {err:?}"
    );
}

#[test]
fn sweep_dead_pending_removes_senders_whose_receiver_dropped() {
    // #5: a request whose caller timed out (response_rx dropped) leaves a
    // dead oneshot::Sender in the pending map. Its is_closed() is true, so
    // a periodic sweep must evict it while keeping live senders intact.
    let ctx = zmq::Context::new();
    let socket = ctx.socket(zmq::PAIR).unwrap();
    let mut pending: HashMap<String, oneshot::Sender<pb::Response>> = HashMap::new();
    let (live_tx, _live_rx) = oneshot::channel();
    let (dead_tx, dead_rx) = oneshot::channel();
    drop(dead_rx);
    pending.insert("live".to_string(), live_tx);
    pending.insert("dead".to_string(), dead_tx);

    let evicted = sweep_dead_pending(&mut pending, &socket, false);
    assert_eq!(evicted, vec!["dead".to_string()]);
    assert!(pending.contains_key("live"));
    assert!(!pending.contains_key("dead"));
}

#[test]
fn sweep_dead_pending_keeps_all_when_all_live() {
    let ctx = zmq::Context::new();
    let socket = ctx.socket(zmq::PAIR).unwrap();
    let mut pending: HashMap<String, oneshot::Sender<pb::Response>> = HashMap::new();
    let (tx1, _rx1) = oneshot::channel();
    let (tx2, _rx2) = oneshot::channel();
    pending.insert("a".to_string(), tx1);
    pending.insert("b".to_string(), tx2);

    let evicted = sweep_dead_pending(&mut pending, &socket, false);
    assert!(evicted.is_empty());
    assert_eq!(pending.len(), 2);
}

#[test]
fn sweep_dead_pending_cb_worker_receives_cb_remove_for_evicted() {
    // Evicting a dead pending entry on a continuous-batching worker
    // must tell the worker to stop generating that uid — the reply slot
    // is gone (client disconnect / timeout), so the response would be
    // dropped on arrival while generation keeps burning compute.
    let ctx = zmq::Context::new();
    let endpoint = format!("inproc://sweep-cb-{}", std::process::id());
    let actor = ctx.socket(zmq::PAIR).unwrap();
    actor.bind(&endpoint).unwrap();
    let peer = ctx.socket(zmq::PAIR).unwrap();
    peer.connect(&endpoint).unwrap();
    peer.set_rcvtimeo(2000).unwrap();

    let mut pending: HashMap<String, oneshot::Sender<pb::Response>> = HashMap::new();
    let (live_tx, _live_rx) = oneshot::channel();
    let (dead_tx, dead_rx) = oneshot::channel();
    drop(dead_rx);
    pending.insert("live".to_string(), live_tx);
    pending.insert("cb-dead".to_string(), dead_tx);

    let evicted = sweep_dead_pending(&mut pending, &actor, true);
    assert_eq!(evicted, vec!["cb-dead".to_string()]);

    let bytes = peer.recv_bytes(0).expect("cb_remove frame for evicted uid");
    let req = pb::Request::decode(bytes.as_slice()).unwrap();
    assert_eq!(req.uid, "cb-dead");
    match req.payload {
        Some(pb::request::Payload::CbRemove(rm)) => assert_eq!(rm.uid, "cb-dead"),
        other => panic!("expected CbRemove payload, got {:?}", other),
    }
}

#[test]
fn sweep_dead_pending_non_cb_worker_receives_nothing() {
    // Non-CB workers have no generation to cancel: eviction must stay
    // silent (a spurious cb_remove would be noise on the dispatch loop).
    let ctx = zmq::Context::new();
    let endpoint = format!("inproc://sweep-noncb-{}", std::process::id());
    let actor = ctx.socket(zmq::PAIR).unwrap();
    actor.bind(&endpoint).unwrap();
    let peer = ctx.socket(zmq::PAIR).unwrap();
    peer.connect(&endpoint).unwrap();

    let mut pending: HashMap<String, oneshot::Sender<pb::Response>> = HashMap::new();
    let (dead_tx, dead_rx) = oneshot::channel();
    drop(dead_rx);
    pending.insert("dead".to_string(), dead_tx);

    let evicted = sweep_dead_pending(&mut pending, &actor, false);
    assert_eq!(evicted, vec!["dead".to_string()]);
    assert!(
        peer.recv_bytes(zmq::DONTWAIT).is_err(),
        "non-CB worker must not receive cb_remove"
    );
}

#[tokio::test]
async fn fail_all_full_stream_channel_still_delivers_terminal_error() {
    // Worker crash while a stream's channel is FULL must not silently
    // drop the terminal error frame (try_send fails → client sees a clean
    // EOF → the crash is recorded as a successful stream). Delivery must
    // follow the overflow path's contract (0dd5fde): pend until the
    // consumer drains, so the truncation/crash is always visible.
    let ctx = zmq::Context::new();
    let socket = ctx.socket(zmq::PAIR).unwrap(); // FailAll never sends
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<ZmqCommand>(8);
    let mut pending: HashMap<String, oneshot::Sender<pb::Response>> = HashMap::new();
    let mut stream_routes: HashMap<String, mpsc::Sender<pb::StreamResponse>> = HashMap::new();

    let (chunk_tx, mut chunk_rx) = mpsc::channel::<pb::StreamResponse>(STREAM_CHANNEL_SIZE);
    for _ in 0..STREAM_CHANNEL_SIZE {
        chunk_tx
            .try_send(pb::StreamResponse {
                stream_id: "s-full".to_string(),
                payload: Some(pb::stream_response::Payload::Chunk(
                    pb::StreamChunkResponse {
                        data: bytes::Bytes::from_static(b"x"),
                        is_final: false,
                    },
                )),
            })
            .unwrap();
    }
    stream_routes.insert("s-full".to_string(), chunk_tx);

    cmd_tx
        .send(ZmqCommand::FailAll {
            reason: "worker exited unexpectedly".to_string(),
        })
        .await
        .unwrap();
    drain_commands(&mut cmd_rx, &socket, &mut pending, &mut stream_routes);

    // Drain the buffered chunks; the terminal Error must follow — a
    // silent EOF (dropped frame) is the bug.
    for _ in 0..STREAM_CHANNEL_SIZE {
        chunk_rx.recv().await.expect("buffered chunk");
    }
    let term = tokio::time::timeout(Duration::from_secs(2), chunk_rx.recv())
        .await
        .expect("terminal error frame never arrived: crash looks like clean EOF")
        .expect("channel closed without terminal frame");
    match term.payload {
        Some(pb::stream_response::Payload::Error(e)) => {
            assert!(
                e.message.contains("worker exited unexpectedly"),
                "reason lost: {}",
                e.message
            );
        }
        other => panic!("expected terminal Error frame, got {:?}", other),
    }
}

#[tokio::test]
async fn drop_client_releases_endpoint_before_backstop_tick() {
    // Regression: Drop used to wake the actor BEFORE the command
    // channel closed (field-drop order), so the actor drained nothing,
    // re-entered its 200ms poll, and only noticed the close at the next
    // backstop tick — holding the bound endpoint ~200ms after drop.
    // Drop must close the channel first, then wake: the endpoint is
    // released within a few milliseconds.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let endpoint = format!("tcp://127.0.0.1:{port}");

    let client = WorkerZmqClient::new(endpoint.clone());
    // Let the actor reach its blocking poll.
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(client);

    let start = std::time::Instant::now();
    loop {
        let probe_ctx = zmq::Context::new();
        let probe = probe_ctx.socket(zmq::PAIR).unwrap();
        if probe.bind(&endpoint).is_ok() {
            drop(probe);
            break;
        }
        drop(probe);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "actor never released {endpoint}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        start.elapsed() < Duration::from_millis(100),
        "endpoint released in {:?}; drop must shut the actor down promptly, \
             not at the 200ms backstop tick",
        start.elapsed()
    );
}

#[tokio::test]
async fn test_zmq_client_cleanup_does_not_panic() {
    #[cfg(unix)]
    let endpoint = {
        let sock =
            std::env::temp_dir().join(format!("lite-server-zmq-test-{}.sock", std::process::id()));
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 31000 + std::process::id() % 1000);
    let client = WorkerZmqClient::new(endpoint.clone());
    drop(client);
    tokio::time::sleep(Duration::from_millis(200)).await;
}

#[tokio::test]
async fn test_zmq_client_send_fails_when_no_peer() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-test-timeout-{}.sock",
            std::process::id()
        ));
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 32000 + std::process::id() % 1000);
    let client = WorkerZmqClient::new(endpoint.clone());

    let request = pb::Request {
        uid: "test-uid".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: bytes::Bytes::from(vec![1, 2, 3]),
        })),
    };

    let result = client.send(request).await;
    assert!(result.is_ok(), "send() should return Ok with error payload");
    let resp = result.unwrap();
    if let Some(pb::response::Payload::Single(single)) = resp.payload {
        assert_eq!(single.status.unwrap().code, "Error");
    } else {
        panic!("Expected Single response with error status");
    }
}

// Regression: a Stream command whose socket send fails used to drop
// `chunk_tx` silently — the consumer observed a clean EOF (WorkerEof)
// with no terminal frame, indistinguishable from normal completion.
// The send-failure path must deliver a terminal Error frame, matching
// the Unary/RouteOrStream error paths.
#[tokio::test]
async fn stream_send_failure_delivers_error_frame_not_clean_eof() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-stream-sendfail-{}.sock",
            std::process::id()
        ));
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 35000 + std::process::id() % 1000);

    let client = WorkerZmqClient::new(endpoint);

    let open_req = pb::Request {
        uid: "s-open".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
            stream_id: "sid-1".to_string(),
            action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                data: bytes::Bytes::from_static(b"{}"),
                meta: None,
                decoupled: None,
                bidi: None,
            })),
        })),
    };
    let mut chunk_rx = client
        .send_stream(open_req, ids::StreamId::try_new("sid-1").unwrap())
        .await
        .expect("send_stream");

    // No peer: the actor's blocking send errors after sndtimeo (1s).
    // The consumer must receive a terminal Error frame, not a silent EOF.
    let frame = tokio::time::timeout(Duration::from_secs(5), chunk_rx.recv())
        .await
        .expect("no frame within 5s")
        .expect("channel closed without any frame (silent EOF)");
    assert!(
        matches!(frame.payload, Some(pb::stream_response::Payload::Error(_))),
        "expected terminal Error frame, got {:?}",
        frame.payload
    );
    drop(client);
}

// Regression: ZMQ PAIR has no peer-disconnect
// event — when the worker process died, in-flight requests hung until
// their caller-side timeouts (request_timeout, else the 300s backstop).
// fail_all must release every pending waiter and stream route
// immediately, while keeping the transport usable for a respawned peer.
#[tokio::test]
async fn fail_all_releases_pending_and_stream_routes_fast() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-failall-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock);
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 36000 + std::process::id() % 1000);

    // Silent peer: receives everything, never replies — in-flight
    // entries stay registered until fail_all. rcvtimeo-bounded so the
    // thread exits after the test drops the client.
    let ep_for_worker = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&ep_for_worker).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        loop {
            match s.recv_bytes(0) {
                Ok(_) => {}
                Err(_) => return,
            }
        }
    });

    let client = std::sync::Arc::new(WorkerZmqClient::new(endpoint));
    tokio::time::sleep(Duration::from_millis(200)).await;

    // 1. Pending unary with a 30s timeout — fail_all, not the timeout,
    //    must be what resolves it.
    let unary_req = pb::Request {
        uid: "inflight-unary".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: bytes::Bytes::from_static(b"{}"),
        })),
    };
    let unary_task = tokio::spawn({
        let c = client.clone();
        async move {
            c.send_with_timeout(unary_req, Duration::from_secs(30))
                .await
        }
    });

    // 2. Stream route with no terminal frame in sight.
    let open_req = pb::Request {
        uid: "s-open".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
            stream_id: "inflight-stream".to_string(),
            action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                data: bytes::Bytes::from_static(b"{}"),
                meta: None,
                decoupled: None,
                bidi: None,
            })),
        })),
    };
    let mut chunk_rx = client
        .send_stream(open_req, ids::StreamId::try_new("inflight-stream").unwrap())
        .await
        .expect("send_stream");

    // Let the actor register both entries.
    tokio::time::sleep(Duration::from_millis(150)).await;

    client.fail_all("worker process exited unexpectedly");

    // The pending unary resolves immediately with an Error payload.
    let resp = tokio::time::timeout(Duration::from_secs(3), unary_task)
        .await
        .expect("pending unary not released by fail_all")
        .expect("unary task panicked")
        .expect("unary send failed");
    match resp.payload {
        Some(pb::response::Payload::Single(single)) => {
            let st = single.status.expect("status");
            assert_eq!(st.code, "Error");
            assert!(
                st.message.contains("exited unexpectedly"),
                "fail reason lost: {}",
                st.message
            );
        }
        other => panic!("expected Single error, got {:?}", other),
    }

    // The stream route gets a terminal Error frame (not a silent EOF).
    let frame = tokio::time::timeout(Duration::from_secs(3), chunk_rx.recv())
        .await
        .expect("stream route not released by fail_all")
        .expect("stream closed without a frame");
    match frame.payload {
        Some(pb::stream_response::Payload::Error(e)) => {
            assert!(
                e.message.contains("exited unexpectedly"),
                "fail reason lost: {}",
                e.message
            );
        }
        other => panic!("expected Error frame, got {:?}", other),
    }

    // The transport stays usable for a respawned peer: a fresh send
    // reaches the actor and times out normally — it must NOT fail with
    // "command channel closed".
    let probe_req = pb::Request {
        uid: "post-failall-probe".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: bytes::Bytes::from_static(b"{}"),
        })),
    };
    let err = client
        .send_with_timeout(probe_req, Duration::from_millis(300))
        .await
        .expect_err("silent peer must time out");
    assert!(
        matches!(err, AppError::InferenceTimeout(_)),
        "actor died after fail_all: {err}"
    );

    drop(client);
    let _ = worker.join();
}

// The Shutdown
// branch (command channel closed, or ZmqCommand::Shutdown) drains unary
// pending with an error response but `stream_routes.clear()` just drops
// the senders — in-flight stream consumers see a clean EOF, violating
// the terminal-frame contract the FailAll path documents ("a dropped
// terminal reads as a clean EOF and the crash gets counted as a
// successful stream"). force_unload_version hits exactly this path: the
// clients are shut down with no prior fail_all, so an in-flight stream
// truncated by the unload is counted as a successfully completed one.
#[tokio::test]
async fn shutdown_must_deliver_terminal_error_to_inflight_streams() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-shutdown-stream-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock);
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 37000 + std::process::id() % 1000);

    // Silent peer: receives everything, never replies — the stream route
    // stays open until the actor shuts down.
    let ep_for_worker = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&ep_for_worker).expect("worker connect");
        let _ = s.set_rcvtimeo(5000);
        loop {
            match s.recv_bytes(0) {
                Ok(_) => {}
                Err(_) => return,
            }
        }
    });

    let client = std::sync::Arc::new(WorkerZmqClient::new(endpoint));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let open_req = pb::Request {
        uid: "s-open".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
            stream_id: "shutdown-stream".to_string(),
            action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                data: bytes::Bytes::from_static(b"{}"),
                meta: None,
                decoupled: None,
                bidi: None,
            })),
        })),
    };
    let mut chunk_rx = client
        .send_stream(open_req, ids::StreamId::try_new("shutdown-stream").unwrap())
        .await
        .expect("send_stream");

    // Let the actor register the route.
    tokio::time::sleep(Duration::from_millis(150)).await;

    client.shutdown().await;

    // A live consumer must observe a terminal Error frame —
    // never a clean EOF for a shutdown-truncated stream.
    let frame = tokio::time::timeout(Duration::from_secs(3), chunk_rx.recv())
        .await
        .expect("stream route not released by shutdown")
        .expect("stream closed without a terminal frame (clean EOF)");
    assert!(
        matches!(frame.payload, Some(pb::stream_response::Payload::Error(_))),
        "expected terminal Error frame, got {:?}",
        frame.payload
    );

    let _ = worker.join();
}

// Regression guard: the actor used to alternate try_recv with poll(100ms)/
// rcvtimeo(100ms), adding a constant ~200ms per low-concurrency (serial)
// request (0.7.7 baseline: c=1 p50=203ms). After the inproc wake socket joined
// the command channel, the idle round trip must be far below one poll tick.
#[tokio::test]
async fn idle_unary_round_trip_not_gated_by_actor_poll_tick() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-latency-{}.sock",
            std::process::id()
        ));
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 34000 + std::process::id() % 1000);

    let ep_for_worker = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&ep_for_worker).expect("worker connect");
        let _ = s.set_rcvtimeo(1000);
        loop {
            let bytes = match s.recv_bytes(0) {
                Ok(b) => b,
                Err(_) => return,
            };
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let resp = pb::Response {
                uid: req.uid.clone(),
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    data: bytes::Bytes::from_static(b"{}"),
                    headers: HashMap::new(),
                    status: Some(pb::Status {
                        code: "Ok".to_string(),
                        message: "".to_string(),
                    }),
                    ..Default::default()
                })),
                metrics: None,
            };
            let _ = s.send(resp.encode_to_vec(), 0);
        }
    });

    let client = WorkerZmqClient::new(endpoint);
    // Let the bind + worker connect establish the PAIR.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Sequential (concurrency=1) round trips against an idle actor.
    let mut worst = Duration::ZERO;
    for i in 0..5 {
        let request = pb::Request {
            uid: format!("lat-{i}"),
            meta: None,
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: bytes::Bytes::from_static(b"{}"),
            })),
        };
        let t0 = Instant::now();
        client.send(request).await.expect("send");
        worst = worst.max(t0.elapsed());
    }

    drop(client);
    let _ = worker.join();

    assert!(
        worst < Duration::from_millis(150),
        "idle round trip took {worst:?} — actor poll tick is gating requests"
    );
}

// The wake socket must fire ONLY when the actor is actually parked in its
// poll: while commands flow faster than the actor
// drains, it never reaches the poll — and per-command wakes are pure
// overhead (a mutex + a syscall each). Under a sustained flood the wake
// count must stay far below the command count (ungated, it equalled it).
// The warm-up phase is excluded from the measurement: startup scheduling
// (actor bind, first drain passes) dominates the wake count there and
// would make a tight bound flaky under xdist load.
#[tokio::test]
async fn wake_is_skipped_while_actor_is_busy() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-wakegate-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock);
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 38000 + std::process::id() % 1000);

    // Peer that connects but never reads: buffered by ZMQ/kernel, sends
    // don't error — the actor drains as fast as commands arrive.
    let ep_for_worker = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&ep_for_worker).expect("worker connect");
        std::thread::sleep(Duration::from_secs(3));
    });

    let client = WorkerZmqClient::new(endpoint);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let req = pb::Request {
        uid: "flood".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: bytes::Bytes::from_static(b"{}"),
        })),
    };

    // Warm-up: let the actor reach its steady drain loop.
    for _ in 0..200 {
        client.send_raw(req.clone()).await.expect("send_raw");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    const N: usize = 1000;
    let base = client
        .wake_send_count
        .load(std::sync::atomic::Ordering::SeqCst);
    for _ in 0..N {
        client.send_raw(req.clone()).await.expect("send_raw");
    }
    let wakes = client
        .wake_send_count
        .load(std::sync::atomic::Ordering::SeqCst)
        - base;
    assert!(
        wakes < N / 2,
        "wake gate barely engaged under a sustained flood: {wakes}/{N} commands paid a wake \
             (ungated = every command)"
    );

    drop(client);
    let _ = worker.join();
}

// The gate must never lose a wakeup: with the actor idling between
// bursts, concurrent round trips must all complete promptly (a lost wake
// would strand a command until the 200ms backstop tick).
#[tokio::test]
async fn wake_gate_loses_no_wakeup_under_concurrency() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-wakeconc-{}.sock",
            std::process::id()
        ));
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 39000 + std::process::id() % 1000);

    let ep_for_worker = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&ep_for_worker).expect("worker connect");
        let _ = s.set_rcvtimeo(3000);
        loop {
            let bytes = match s.recv_bytes(0) {
                Ok(b) => b,
                Err(_) => return,
            };
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let resp = pb::Response {
                uid: req.uid.clone(),
                payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                    data: bytes::Bytes::from_static(b"{}"),
                    headers: HashMap::new(),
                    status: Some(pb::Status {
                        code: "Ok".to_string(),
                        message: "".to_string(),
                    }),
                    ..Default::default()
                })),
                metrics: None,
            };
            let _ = s.send(resp.encode_to_vec(), 0);
        }
    });

    let client = std::sync::Arc::new(WorkerZmqClient::new(endpoint));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let start = Instant::now();
    let mut handles = Vec::new();
    for i in 0..32 {
        let c = client.clone();
        handles.push(tokio::spawn(async move {
            let req = pb::Request {
                uid: format!("conc-{i}"),
                meta: None,
                payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                    data: bytes::Bytes::from_static(b"{}"),
                })),
            };
            c.send(req).await.expect("send")
        }));
    }
    for h in handles {
        h.await.expect("task panicked");
    }
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "32 concurrent round trips took {:?} — wakeups are being lost",
        start.elapsed()
    );

    drop(client);
    let _ = worker.join();
}

// Regression: the synthetic truncation frame used
// to have a 2s delivery window — a consumer stalled longer saw a clean
// EOF (WorkerEof) instead of the truncation error, reading data loss as
// normal completion. Delivery must wait as long as the channel lives:
// a recovering consumer always gets the terminal Error frame.
#[tokio::test]
async fn overflow_truncation_frame_survives_slow_consumer() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-overflow-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock);
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 40000 + std::process::id() % 1000);

    let ep_for_worker = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&ep_for_worker).expect("worker connect");
        let _ = s.set_rcvtimeo(3000);
        // Wait for the open, then blast more chunks than the channel
        // holds at once — forcing the overflow path immediately.
        let bytes = match s.recv_bytes(0) {
            Ok(b) => b,
            Err(_) => return,
        };
        let req = match pb::Request::decode(bytes.as_slice()) {
            Ok(r) => r,
            Err(_) => return,
        };
        let sid = match req.payload {
            Some(pb::request::Payload::Stream(st)) => st.stream_id,
            _ => return,
        };
        for _ in 0..(STREAM_CHANNEL_SIZE + 6) {
            let resp = pb::Response {
                payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                    stream_id: sid.clone(),
                    payload: Some(pb::stream_response::Payload::Chunk(
                        pb::StreamChunkResponse {
                            data: bytes::Bytes::from_static(b"{}"),
                            is_final: false,
                        },
                    )),
                })),
                ..Default::default()
            };
            if s.send(resp.encode_to_vec(), 0).is_err() {
                return;
            }
        }
    });

    let client = WorkerZmqClient::new(endpoint);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let sid = "sid-overflow".to_string();
    let open_req = pb::Request {
        uid: "open-overflow".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
            stream_id: sid.clone(),
            action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                data: bytes::Bytes::from_static(b"{}"),
                meta: None,
                decoupled: None,
                bidi: None,
            })),
        })),
    };
    let mut chunk_rx = client
        .send_stream(open_req, ids::StreamId::try_new(sid).unwrap())
        .await
        .expect("send_stream");

    // Stall longer than the old 2s delivery window (the overflow spawn
    // fires within milliseconds of the blast).
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Drain: the buffered chunks must be followed by the terminal
    // truncation Error — not a clean EOF.
    let mut chunks = 0usize;
    let terminal = loop {
        match tokio::time::timeout(Duration::from_secs(3), chunk_rx.recv()).await {
            Ok(Some(frame)) => match &frame.payload {
                Some(pb::stream_response::Payload::Chunk(_)) => chunks += 1,
                _ => break frame,
            },
            Ok(None) => panic!("clean EOF before terminal frame — truncation was lost"),
            Err(_) => panic!("channel stalled"),
        }
    };
    assert_eq!(
        chunks, STREAM_CHANNEL_SIZE,
        "channel must drain its full capacity first"
    );
    match terminal.payload {
        Some(pb::stream_response::Payload::Error(e)) => {
            assert!(
                e.message.contains("truncated"),
                "unexpected terminal message: {}",
                e.message
            );
        }
        other => panic!("expected truncation Error frame, got {:?}", other),
    }

    drop(client);
    let _ = worker.join();
}

// Bidirectional stream chunks must be sent fire-and-forget: the worker's
// reply to a chunk is a StreamResponse routed through the stream channel
// (registered at open), NOT a unary Response matched by uid.  Using send()
// for chunks therefore deadlocks for ZMQ_RESPONSE_TIMEOUT waiting for a
// reply that never matches — which is the bidi multi-chunk stall bug.
// send_raw emits the request with no pending reply slot.
#[tokio::test]
async fn send_raw_is_fire_and_forget_for_bidi_chunks() {
    #[cfg(unix)]
    let endpoint = {
        let sock =
            std::env::temp_dir().join(format!("lite-server-zmq-bidi-{}.sock", std::process::id()));
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 33000 + std::process::id() % 1000);

    let ep_for_worker = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&ep_for_worker).expect("worker connect");
        let _ = s.set_rcvtimeo(3000);
        loop {
            let bytes = match s.recv_bytes(0) {
                Ok(b) => b,
                Err(_) => return,
            };
            let req = match pb::Request::decode(bytes.as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let stream = match req.payload {
                Some(pb::request::Payload::Stream(st)) => st,
                _ => continue,
            };
            // Reply on the stream channel (as a bidi worker would for
            // on_open / on_chunk) — never as a unary Response by uid.
            let resp = pb::Response {
                payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                    stream_id: stream.stream_id.clone(),
                    payload: Some(pb::stream_response::Payload::Chunk(
                        pb::StreamChunkResponse {
                            data: bytes::Bytes::from_static(b"{\"ok\":true}"),
                            is_final: false,
                        },
                    )),
                })),
                ..Default::default()
            };
            let _ = s.send(resp.encode_to_vec(), 0);
        }
    });

    let client = WorkerZmqClient::new(endpoint);
    // Let the bind + worker connect establish the PAIR.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let sid = "bidi-test".to_string();
    let open_req = pb::Request {
        uid: "open".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
            stream_id: sid.clone(),
            action: Some(pb::stream_request::Action::Open(pb::StreamOpen {
                data: bytes::Bytes::from_static(b"{}"),
                meta: None,
                decoupled: None,
                bidi: None,
            })),
        })),
    };
    let mut chunk_rx = client
        .send_stream(open_req, ids::StreamId::try_new(sid.clone()).unwrap())
        .await
        .expect("open stream");

    // on_open reply arrives via the stream channel.
    tokio::time::timeout(Duration::from_secs(3), chunk_rx.recv())
        .await
        .expect("on_open response timed out")
        .expect("stream channel closed");

    // Two bidi chunks via send_raw: each must return promptly and its
    // reply must arrive on the stream channel within a couple seconds.
    for i in 0..2u8 {
        let chunk_req = pb::Request {
            uid: format!("chunk-{i}"),
            meta: None,
            payload: Some(pb::request::Payload::Stream(pb::StreamRequest {
                stream_id: sid.clone(),
                action: Some(pb::stream_request::Action::Chunk(pb::StreamChunk {
                    data: bytes::Bytes::from(vec![i]),
                })),
            })),
        };
        let t0 = std::time::Instant::now();
        client.send_raw(chunk_req).await.expect("send_raw");
        assert!(
            t0.elapsed() < Duration::from_secs(3),
            "send_raw blocked for {:?} on chunk {i}; bidi chunk must be fire-and-forget",
            t0.elapsed()
        );
        tokio::time::timeout(Duration::from_secs(3), chunk_rx.recv())
            .await
            .expect("chunk response timed out")
            .expect("stream channel closed");
    }

    drop(client);
    drop(chunk_rx);
    let _ = worker.join();
}

// ── Strategy 1/2 gate test ──────────────────────────────────────────
// Decides between Strategy 1 (reuse the bound PAIR socket) and Strategy 2
// (replaceable slot + generation endpoint). Claim: after the peer (worker
// process) dies, the `WorkerZmqClient` bound PAIR socket can accept a new peer
// connection and resume traffic without rebinding.
// Green → Strategy 1 is viable and simplest (respawn creates no new client);
// red → Strategy 2.
#[tokio::test]
async fn bound_pair_survives_peer_death_and_reconnect() {
    #[cfg(unix)]
    let endpoint = {
        let sock = std::env::temp_dir().join(format!(
            "lite-server-zmq-reconnect-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock);
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 32000 + std::process::id() % 1000);

    // Respond to one echo(uid) + marked-data Single request, then exit (= worker
    // process death: socket and ctx released in reverse order). Note that ctx
    // must stay function-local with s, never in a child scope — otherwise ctx
    // could be released before the socket, causing a use-after-free.
    fn run_worker(endpoint: String, marker: &'static [u8]) {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).expect("worker socket");
        s.connect(&endpoint).expect("worker connect");
        let _ = s.set_rcvtimeo(2000);
        let bytes = match s.recv_bytes(0) {
            Ok(b) => b,
            Err(_) => return,
        };
        let req = match pb::Request::decode(bytes.as_slice()) {
            Ok(r) => r,
            Err(_) => return,
        };
        let resp = pb::Response {
            uid: req.uid.clone(),
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                data: bytes::Bytes::from_static(marker),
                headers: HashMap::new(),
                status: Some(pb::Status {
                    code: "Ok".to_string(),
                    message: String::new(),
                }),
                ..Default::default()
            })),
            metrics: None,
        };
        let _ = s.send(resp.encode_to_vec(), 0);
    }

    // The bound end Strategy 1 would reuse (a real actor with a wake socket and
    // poll loop).
    let client = WorkerZmqClient::new(endpoint.clone());

    // ── peer-1: connect, answer one request, then die ──
    let ep = endpoint.clone();
    let w1 = std::thread::spawn(move || run_worker(ep, b"{\"peer\":1}"));
    tokio::time::sleep(Duration::from_millis(200)).await; // Let bind + connect establish

    let r1 = client
        .send_with_timeout(
            pb::Request {
                uid: "peer-1".to_string(),
                meta: None,
                payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                    data: bytes::Bytes::from_static(b"{}"),
                })),
            },
            Duration::from_secs(3),
        )
        .await
        .expect("peer-1 send");
    assert_eq!(r1.uid, "peer-1");
    let _ = w1.join(); // peer-1 is fully dead (the peer socket closed)

    // ── peer-2 connects to the same endpoint: if the bound PAIR accepts a new
    // peer, Strategy 1 holds ──
    let ep = endpoint.clone();
    let w2 = std::thread::spawn(move || run_worker(ep, b"{\"peer\":2}"));
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Decisive recv: if the bound actor did not accept peer-2, send times out
    // here with Err.
    let r2 = client
        .send_with_timeout(
            pb::Request {
                uid: "peer-2".to_string(),
                meta: None,
                payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                    data: bytes::Bytes::from_static(b"{}"),
                })),
            },
            Duration::from_secs(3),
        )
        .await
        .expect("bound PAIR 未在 peer-1 死亡后接受 peer-2 —— Strategy 1 失败,改走 Strategy 2");
    assert_eq!(r2.uid, "peer-2");

    drop(client);
    let _ = w2.join();
}

/// Stop request (used during unload/shutdown) should NOT panic or
/// produce unexpected errors when the worker is gone. If the transport
/// thread is still alive but the peer disconnected, the send fails with a
/// warning — not an error — because this is expected during graceful
/// shutdown (not a transport fault).
#[tokio::test]
async fn stop_request_send_raw_tolerates_missing_peer() {
    #[cfg(unix)]
    let endpoint = {
        let sock =
            std::env::temp_dir().join(format!("lite-server-zmq-stop-{}.sock", std::process::id()));
        format!("ipc://{}", sock.display())
    };
    #[cfg(windows)]
    let endpoint = format!("tcp://127.0.0.1:{}", 34000 + std::process::id() % 1000);

    let client = WorkerZmqClient::new(endpoint.clone());

    // Send a stop request — the worker peer never existed, so this may fail
    // at the transport level, but it must not crash.
    let stop_req = crate::streaming::build_stop_request();
    assert_eq!(
        stop_req.uid, "stop",
        "stop request uid must be 'stop' for B2 detection"
    );

    // send_raw is fire-and-forget; it should not panic even with no peer.
    // The transport thread may or may not still be alive — either result
    // is acceptable. The key assertion: no panic, no deadlock.
    let _ = tokio::time::timeout(Duration::from_secs(3), client.send_raw(stop_req)).await;
    // Clean up (will shut down the transport thread)
    drop(client);
}

// ===== Wildcard TCP bind + ZMQ_LAST_ENDPOINT resolution =====
//
// The Windows worker-endpoint mechanism, exercised on every host: the actor
// binds `tcp://127.0.0.1:*`, the OS assigns the port, and
// `resolved_endpoint` reports the concrete address the socket owns. The
// replaced design derived a port from an FNV-1a hash of the worker key —
// connectable only by recomputing the same hash, collision-prone across
// parallel servers, and raced by any foreign process grabbing the port.

/// The resolved endpoint must be the address the actor's socket actually
/// owns: a PAIR peer connects to it and a request round-trips. On the old
/// hash design no wildcard bind existed, so this exact flow (wildcard in,
/// concrete connectable endpoint out) could not even be expressed.
#[tokio::test]
async fn wildcard_bind_resolves_a_connectable_endpoint() {
    let client = WorkerZmqClient::new("tcp://127.0.0.1:*".to_string());
    let endpoint = client
        .resolved_endpoint()
        .await
        .expect("wildcard bind must resolve");
    let port: u16 = endpoint
        .strip_prefix("tcp://127.0.0.1:")
        .and_then(|p| p.parse().ok())
        .unwrap_or_else(|| panic!("expected a concrete localhost endpoint, got {endpoint}"));
    assert!(port > 0, "wildcard must resolve to a real port");

    let ep = endpoint.clone();
    let worker = std::thread::spawn(move || {
        let ctx = zmq::Context::new();
        let s = ctx.socket(zmq::PAIR).unwrap();
        s.connect(&ep).unwrap();
        s.set_rcvtimeo(5000).unwrap();
        let req = s.recv_bytes(0).expect("peer receives the request");
        let req = pb::Request::decode(req.as_slice()).unwrap();
        let resp = pb::Response {
            uid: req.uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                data: bytes::Bytes::from_static(b"ok"),
                ..Default::default()
            })),
            metrics: None,
        };
        s.send(resp.encode_to_vec(), 0).unwrap();
    });

    let request = pb::Request {
        uid: "wildcard-roundtrip".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: bytes::Bytes::from_static(b"{}"),
        })),
    };
    let resp = client
        .send_with_timeout(request, Duration::from_secs(5))
        .await
        .expect("round trip over the resolved endpoint");
    match resp.payload {
        Some(pb::response::Payload::Single(s)) => assert_eq!(s.data.as_ref(), b"ok"),
        other => panic!("expected Single, got {other:?}"),
    }
    drop(client);
    let _ = worker.join();
}

/// The hash design could hand two server processes (or two keys colliding
/// mod 30000) the SAME port; wildcard binds never collide because the OS
/// assigns each socket its own free port.
#[tokio::test]
async fn wildcard_binds_resolve_distinct_ports() {
    let a = WorkerZmqClient::new("tcp://127.0.0.1:*".to_string());
    let b = WorkerZmqClient::new("tcp://127.0.0.1:*".to_string());
    let (ep_a, ep_b) = (
        a.resolved_endpoint().await.unwrap(),
        b.resolved_endpoint().await.unwrap(),
    );
    assert_ne!(ep_a, ep_b, "two wildcard binds must own distinct ports");
}

/// A bind failure must surface through `resolved_endpoint` so the Windows
/// load path fails fast BEFORE spawning the worker, instead of spawning a
/// child that connects to an address nobody owns and times out.
#[tokio::test]
async fn resolved_endpoint_reports_bind_failure() {
    // Occupy a concrete localhost port with a raw socket.
    let ctx = zmq::Context::new();
    let occupier = ctx.socket(zmq::PAIR).unwrap();
    occupier.bind("tcp://127.0.0.1:*").unwrap();
    let taken = match occupier.get_last_endpoint().unwrap() {
        Ok(ep) => ep,
        Err(bytes) => String::from_utf8(bytes).unwrap(),
    };

    let client = WorkerZmqClient::new(taken.clone());
    let err = client
        .resolved_endpoint()
        .await
        .expect_err("binding an occupied endpoint must fail");
    assert!(
        matches!(err, AppError::Transport(ref m) if m.contains("Failed to bind")),
        "the real bind error must surface, got {err:?}"
    );
}

/// Unix parity: the endpoint reported for an ipc bind is the requested path
/// verbatim — wildcard resolution must not perturb the ipc contract.
#[cfg(unix)]
#[tokio::test]
async fn resolved_endpoint_echoes_ipc_path() {
    let sock = std::env::temp_dir().join(format!("lite-zmq-resolved-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sock);
    let endpoint = format!("ipc://{}", sock.display());
    let client = WorkerZmqClient::new(endpoint.clone());
    assert_eq!(client.resolved_endpoint().await.unwrap(), endpoint);
}
