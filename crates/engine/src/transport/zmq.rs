use crate::error::AppError;
use liteserver_proto::liteserver as pb;
use prost::Message;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info, warn};

/// Backstop response timeout applied by [`WorkerZmqClient::send`] when the
/// caller has no timeout of its own (e.g. request_timeout disabled). Must be
/// large enough to never silently cap a user-configured request_timeout —
/// callers with a configured timeout use [`WorkerZmqClient::send_with_timeout`]
/// instead. Health checks wrap `send` with their own shorter
/// outer timeouts and are unaffected by this value.
pub(crate) const ZMQ_RESPONSE_TIMEOUT: Duration = Duration::from_secs(300);
/// Bound on enqueueing a command for the transport actor. The response timeout
/// starts only after the command is accepted, so a wedged actor must not park
/// the caller before that point.
const ZMQ_ENQUEUE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on the deferred `FailAll` delivery when the actor command queue is
/// momentarily full. The crash handler is synchronous and must not block on a
/// flooded queue, but the fail-fast contract should not be dropped either: a
/// drained queue within this window still releases every in-flight request
/// immediately instead of leaving it to its timeout.
const FAIL_ALL_DELIVERY_TIMEOUT: Duration = Duration::from_secs(1);
const STREAM_CHANNEL_SIZE: usize = 64;

/// Send a command to the transport actor with an explicit enqueue bound.
async fn enqueue_command(
    cmd_tx: &mpsc::Sender<ZmqCommand>,
    cmd: ZmqCommand,
    timeout: Duration,
) -> Result<(), AppError> {
    tokio::time::timeout(timeout, cmd_tx.send(cmd))
        .await
        .map_err(|_| AppError::Transport("ZMQ command queue is full".to_string()))?
        .map_err(|_| AppError::Transport("ZMQ command channel closed".to_string()))
}

/// Deliver a deferred `FailAll` once the actor command queue has room, bounded
/// by `deadline`, then wake the actor. Best-effort: a queue that stays full
/// (or closes) past the bound leaves in-flight requests to their own timeouts.
async fn deliver_fail_all(
    cmd_tx: mpsc::Sender<ZmqCommand>,
    cmd: ZmqCommand,
    wake: ActorWake,
    deadline: Duration,
) {
    match tokio::time::timeout(deadline, cmd_tx.send(cmd)).await {
        Ok(Ok(())) => wake.wake(),
        Ok(Err(_)) => warn!(
            "ZMQ fail_all deferred delivery dropped (command channel closed); in-flight requests fall back to timeouts"
        ),
        Err(_) => warn!(
            "ZMQ fail_all deferred delivery timed out after {deadline:?} (command channel full); in-flight requests fall back to timeouts"
        ),
    }
}

/// Bound on the overflow-truncation delivery task.
/// A consumer that recovers within this window still receives the synthetic
/// Error frame (the guarantee — a clean EOF would masquerade as normal
/// completion); a wedged consumer no longer pins the task forever. Sized
/// generously (30s) so only truly stuck consumers lose the frame — the task
/// leak this targets is unbounded lifetime, not a bounded 30s hold.
const OVERFLOW_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

enum ZmqCommand {
    Unary {
        request: pb::Request,
        response_tx: oneshot::Sender<pb::Response>,
    },
    Stream {
        request: pb::Request,
        chunk_tx: mpsc::Sender<pb::StreamResponse>,
        stream_id: String,
    },
    /// Fire-and-forget send: emit `request` with no pending reply slot.
    ///
    /// Used for bidirectional stream chunks/closes, whose responses come back
    /// later as `StreamResponse`s routed through the stream's registered
    /// channel (set up at open).  A plain `send()` here would deadlock for
    /// `ZMQ_RESPONSE_TIMEOUT` waiting for a unary reply that never matches.
    Raw { request: pb::Request },
    /// Custom-route call whose reply shape is not known up front: a plain
    /// handler result answers with one `SingleResponse`, a `StreamingResponse`
    /// result answers with a start→chunks→done `StreamResponse` sequence.
    /// Registers both a pending unary slot and a stream route under the
    /// request uid; whichever shape arrives uses its channel, the other is
    /// cleaned up on arrival (or by the pending sweep if never used).
    RouteOrStream {
        request: pb::Request,
        response_tx: oneshot::Sender<pb::Response>,
        chunk_tx: mpsc::Sender<pb::StreamResponse>,
    },
    /// Cooperative cancel of one unary/batch item by uid. Fire-and-forget:
    /// a v3 worker marks the uid and stops at the next stage boundary; it
    /// never replies and never exits. No pending response slot is registered.
    Cancel { uid: String, reason: &'static str },
    /// Fail every in-flight request: the worker process is gone (crash or
    /// supervisor kill). Pending unary slots get an error response, stream
    /// routes get a terminal Error frame. The transport itself stays up —
    /// the bound socket outlives the worker and a respawned peer reconnects.
    FailAll { reason: String },
    /// Negotiated close: send every in-flight stream on this worker a
    /// grace cancel (`reason` + `grace_ms`) WITHOUT dropping its route —
    /// wrap-up chunks and the model's own Done still forward to the client
    /// within the window. Used by the rolling-recycle eviction path, which
    /// follows with `FailAll` for whatever survives the grace.
    GracefulCancelAll { reason: String, grace_ms: u32 },
    /// Explicit actor shutdown (unload waits for the actor to exit
    /// before deleting the socket file). Drain-equivalent to the channel
    /// closing, but issuable through a shared &self handle.
    Shutdown,
}

pub struct WorkerZmqClient {
    cmd_tx: mpsc::Sender<ZmqCommand>,
    /// Wake-signal socket paired with the actor's poll set: a single byte
    /// interrupts the actor's blocking poll so newly queued commands are
    /// drained immediately instead of at the next backstop tick. `None`
    /// only if inproc pair creation failed — the actor then relies on the
    /// backstop tick (correct, just slower).
    wake_tx: Option<std::sync::Arc<std::sync::Mutex<zmq::Socket>>>,
    /// True while the actor is parked in its blocking poll. Senders read it
    /// to skip the wake lock+syscall when the actor is busy draining (the
    /// command is seen on the current pass); the actor re-checks the command
    /// channel right after setting it, closing the lost-wakeup window.
    actor_asleep: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Test instrumentation: how many wake bytes were actually sent (the
    /// gating regression test asserts this stays near zero under load).
    wake_send_count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// Actor construction failure (socket/options/bind). The actor
    /// records it here before exiting so every later send surfaces the real
    /// cause (e.g. "address in use") instead of a generic "command channel
    /// closed" or a misleading EAGAIN error response.
    fatal: std::sync::Arc<std::sync::Mutex<Option<String>>>,
    /// Per-stream chunk channel depth (server.stream_channel_size).
    stream_channel_size: usize,
    /// Actor exit signal — set/notify when the actor's blocking loop
    /// returns. `shutdown()` waits on it so unload never deletes/rebinds the
    /// socket file while the old actor is still inside a blocking send.
    actor_exit: std::sync::Arc<ActorExit>,
    /// Bound-endpoint report: the actor publishes the concrete address it
    /// bound (wildcard ports resolved via ZMQ_LAST_ENDPOINT) or its
    /// construction failure. The Windows launch path binds
    /// `tcp://127.0.0.1:*` and awaits this before spawning the worker, so
    /// the child receives the OS-assigned address — no derived port, no
    /// reserve-and-close race.
    bound_endpoint: tokio::sync::watch::Receiver<Option<Result<String, String>>>,
    /// Set once the worker handshake advertises protocol v3+. Only then does
    /// the transport emit cancel frames (an older worker cannot parse them).
    supports_cancel: AtomicBool,
}

/// See WorkerZmqClient::actor_exit.
struct ActorExit {
    done: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

/// Cloneable view of the actor wake mechanism. A detached delivery task (see
/// [`WorkerZmqClient::fail_all`]) cannot borrow the client, so it needs its own
/// handle to the wake socket and counters.
#[derive(Clone)]
struct ActorWake {
    wake_tx: Option<std::sync::Arc<std::sync::Mutex<zmq::Socket>>>,
    actor_asleep: std::sync::Arc<std::sync::atomic::AtomicBool>,
    wake_send_count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ActorWake {
    /// Interrupt the actor's blocking poll. Best-effort: a full wake pipe
    /// means the actor is already awake, and a busy actor sees the command on
    /// its current pass.
    fn wake(&self) {
        if !self.actor_asleep.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        if let Some(wake) = &self.wake_tx {
            // Poison recovery: a panic while holding the lock must not
            // disable waking — matches ShutdownState's precedent.
            let guard = wake.lock().unwrap_or_else(|e| e.into_inner());
            if guard.send(b"\0".as_ref(), zmq::DONTWAIT).is_ok() {
                self.wake_send_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
}

/// libzmq's ipc listener unlinks an existing SOCKET file before
/// binding, so binding over a LIVE occupier silently steals the path —
/// every send then times out with a misleading EAGAIN ("Resource
/// temporarily unavailable"). Detect a live occupier up front (a stale
/// leftover socket file keeps the historical steal-and-rebind behavior).
#[cfg(unix)]
fn ipc_live_occupier(endpoint: &str) -> bool {
    let Some(path) = endpoint.strip_prefix("ipc://") else {
        return false;
    };
    let path = std::path::Path::new(path);
    if !path.exists() {
        return false;
    }
    std::os::unix::net::UnixStream::connect(path).is_ok()
}

/// Process-wide libzmq context (see new_with_channel_size).
fn shared_context() -> zmq::Context {
    static CTX: std::sync::OnceLock<zmq::Context> = std::sync::OnceLock::new();
    CTX.get_or_init(zmq::Context::new).clone()
}

impl WorkerZmqClient {
    pub fn new(endpoint: String) -> Self {
        Self::new_with_cb(endpoint, false)
    }

    /// `is_cb` marks the peer as a continuous-batching worker: the pending
    /// sweep then notifies it via `CbRemove` when a reply slot dies.
    pub fn new_with_cb(endpoint: String, is_cb: bool) -> Self {
        Self::new_with_channel_size(endpoint, is_cb, STREAM_CHANNEL_SIZE)
    }

    /// `stream_channel_size` sets the per-stream
    /// chunk channel depth (server.stream_channel_size; default
    /// STREAM_CHANNEL_SIZE).
    pub fn new_with_channel_size(
        endpoint: String,
        is_cb: bool,
        stream_channel_size: usize,
    ) -> Self {
        let stream_channel_size = stream_channel_size.max(1);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ZmqCommand>(128);

        // inproc wake pair sharing the actor's context: senders poke it
        // after queueing a command so the actor's poll wakes immediately
        // instead of sleeping out its tick (the c=1 ~200ms/req idle-cycle
        // bug: try_recv + poll(100ms) + rcvtimeo(100ms) made a 200ms cycle
        // that serial requests always paid in full).
        static WAKE_ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        // One libzmq context process-wide —
        // each context owns I/O thread(s), so per-client contexts made
        // worker count = thread count. Context is Clone (refcounted handle);
        // the actor drops its clone at exit, the process context lives.
        let ctx = shared_context();
        // One libzmq context per process, cloned per client.
        let wake_endpoint = format!(
            "inproc://lite-zmq-wake-{}-{}",
            std::process::id(),
            WAKE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let wake_pair = (|| {
            let rx = ctx.socket(zmq::PAIR).ok()?;
            rx.bind(&wake_endpoint).ok()?;
            rx.set_linger(0).ok()?;
            let tx = ctx.socket(zmq::PAIR).ok()?;
            tx.connect(&wake_endpoint).ok()?;
            tx.set_linger(0).ok()?;
            Some((rx, tx))
        })();
        let (wake_rx, wake_tx) = match wake_pair {
            Some((rx, tx)) => (
                Some(rx),
                Some(std::sync::Arc::new(std::sync::Mutex::new(tx))),
            ),
            None => {
                error!(
                    "Failed to create ZMQ wake pair; commands will wait for the backstop poll tick"
                );
                (None, None)
            }
        };
        let actor_asleep = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let actor_asleep_in_loop = actor_asleep.clone();
        let wake_send_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fatal = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
        let fatal_in_actor = fatal.clone();
        let actor_exit = std::sync::Arc::new(ActorExit {
            done: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        });
        let actor_exit_in_actor = actor_exit.clone();
        let (bound_tx, bound_rx) =
            tokio::sync::watch::channel::<Option<Result<String, String>>>(None);

        tokio::task::spawn_blocking(move || {
            // Signal actor exit on ANY return path (fatal_return
            // included) so shutdown() never waits the full timeout on an
            // already-dead actor.
            let _exit_guard = ExitGuard(actor_exit_in_actor);
            // Record any construction failure so send paths fail fast
            // with the real cause instead of queueing into a dead actor.
            macro_rules! fatal_return {
                ($($arg:tt)*) => {{
                    let msg = format!($($arg)*);
                    error!("{}", msg);
                    let _ = bound_tx.send(Some(Err(msg.clone())));
                    *fatal_in_actor.lock().unwrap_or_else(|e| e.into_inner()) = Some(msg);
                    // Same ordering rule as the shutdown branch: the exit
                    // signal must not outrun the receiver's drop.
                    drop(cmd_rx);
                    return;
                }};
            }
            let socket = match ctx.socket(zmq::PAIR) {
                Ok(s) => s,
                Err(e) => {
                    fatal_return!("Failed to create ZMQ PAIR socket: {}", e);
                }
            };

            if let Err(e) = socket.set_sndtimeo(1000) {
                fatal_return!("Failed to set ZMQ sndtimeout: {}", e);
            }
            if let Err(e) = socket.set_linger(0) {
                fatal_return!("Failed to set ZMQ linger: {}", e);
            }
            // Explicit queue bounds. libzmq's
            // default HWM is 1000 MESSAGES (not bytes) — with MB-scale
            // payloads the receive queue could buffer 1000×N MB; make the
            // count explicit and add a per-frame size cap so a corrupt or
            // hostile peer (the ipc path is predictable and unauthenticated)
            // cannot trigger an unbounded allocation with one frame. 2 GiB:
            // no response-side size cap exists anywhere in the serving path,
            // and tensor outputs can legitimately exceed 512 MiB (the earlier
            // design sketch), so the cap sits at the largest plausible frame.
            if let Err(e) = socket.set_sndhwm(1000) {
                fatal_return!("Failed to set ZMQ sndhwm: {}", e);
            }
            if let Err(e) = socket.set_rcvhwm(1000) {
                fatal_return!("Failed to set ZMQ rcvhwm: {}", e);
            }
            if let Err(e) = socket.set_maxmsgsize(2 * 1024 * 1024 * 1024) {
                fatal_return!("Failed to set ZMQ maxmsgsize: {}", e);
            }
            // OS-level TCP keepalive (idle 60s /
            // interval 10s / 3 probes, matching the HTTP keepalive policy). No-op
            // on ipc endpoints; ZMTP heartbeats are deliberately NOT enabled
            // (the application-layer health checker already probes).
            if let Err(e) = socket.set_tcp_keepalive(1) {
                fatal_return!("Failed to set ZMQ TCP keepalive: {}", e);
            }
            if let Err(e) = socket.set_tcp_keepalive_idle(60) {
                fatal_return!("Failed to set ZMQ TCP keepalive idle: {}", e);
            }
            if let Err(e) = socket.set_tcp_keepalive_intvl(10) {
                fatal_return!("Failed to set ZMQ TCP keepalive interval: {}", e);
            }
            if let Err(e) = socket.set_tcp_keepalive_cnt(3) {
                fatal_return!("Failed to set ZMQ TCP keepalive count: {}", e);
            }

            #[cfg(unix)]
            if ipc_live_occupier(&endpoint) {
                fatal_return!(
                    "Failed to bind ZMQ PAIR to {}: address in use (EADDRINUSE) — \
                     a live peer already holds the endpoint",
                    endpoint
                );
            }
            if let Err(e) = socket.bind(&endpoint) {
                fatal_return!("Failed to bind ZMQ PAIR to {}: {}", endpoint, e);
            }

            // Publish the concrete bound address. With a wildcard port
            // (tcp://127.0.0.1:*) the OS assigns the port at bind time and
            // ZMQ_LAST_ENDPOINT is the only way to learn it; for ipc and
            // concrete TCP endpoints this echoes the requested address.
            let bound = match socket.get_last_endpoint() {
                Ok(Ok(ep)) => ep,
                Ok(Err(bytes)) => String::from_utf8_lossy(&bytes).into_owned(),
                Err(e) => {
                    fatal_return!(
                        "Failed to read ZMQ_LAST_ENDPOINT after binding {}: {}",
                        endpoint,
                        e
                    );
                }
            };
            let _ = bound_tx.send(Some(Ok(bound.clone())));

            info!("ZMQ PAIR worker socket bound to {}", bound);

            let mut pending: HashMap<String, oneshot::Sender<pb::Response>> = HashMap::new();
            let mut stream_routes: HashMap<String, mpsc::Sender<pb::StreamResponse>> =
                HashMap::new();
            let mut last_pending_sweep = Instant::now();

            loop {
                if matches!(
                    drain_commands(&mut cmd_rx, &socket, &mut pending, &mut stream_routes),
                    DrainOutcome::Shutdown
                ) {
                    // Close the command channel BEFORE the exit signal fires:
                    // `ExitGuard` (and therefore `shutdown()`'s return) must
                    // never be observed while a `send_chunk` can still enqueue
                    // into a receiver that is about to be dropped — that send
                    // would report success and the frame would vanish.
                    drop(cmd_rx);
                    info!("ZMQ command channel closed, draining pending and shutting down");
                    for (uid, tx) in pending.drain() {
                        let _ = tx.send(error_response(&uid, "Worker shutting down"));
                    }
                    // In-flight streams get the same terminal Error frame
                    // as fail_all — a bare clear() would read as a clean EOF
                    // and count the shutdown-truncated stream as successful.
                    release_stream_routes(&mut stream_routes, "Worker shutting down");
                    drop(socket);
                    drop(ctx);
                    return;
                }

                // Advertise "going to sleep", then re-check the command
                // channel: a producer that queued between the drain above and
                // this store sees asleep==false and skips its wake — this
                // second drain keeps its command from waiting out the
                // backstop tick (lost wakeup).
                actor_asleep_in_loop.store(true, std::sync::atomic::Ordering::SeqCst);
                if !cmd_rx.is_empty() {
                    actor_asleep_in_loop.store(false, std::sync::atomic::Ordering::SeqCst);
                    continue;
                }

                // Block until the worker has data or a sender wakes us for
                // newly queued commands. The timeout is only a backstop for
                // a lost wake byte and for shutdown detection — the wake
                // socket provides the fast path.
                let (poll_result, worker_fired) = match &wake_rx {
                    Some(wrx) => {
                        let mut items = [
                            socket.as_poll_item(zmq::POLLIN),
                            wrx.as_poll_item(zmq::POLLIN),
                        ];
                        let r = zmq::poll(&mut items, 200);
                        if r.is_ok() && items[1].get_revents().contains(zmq::POLLIN) {
                            // Drain wake bytes; the commands they signaled
                            // are drained at the top of the loop.
                            while wrx.recv_bytes(zmq::DONTWAIT).is_ok() {}
                        }
                        (r, items[0].get_revents().contains(zmq::POLLIN))
                    }
                    None => {
                        let mut items = [socket.as_poll_item(zmq::POLLIN)];
                        let r = zmq::poll(&mut items, 200);
                        (r, items[0].get_revents().contains(zmq::POLLIN))
                    }
                };
                actor_asleep_in_loop.store(false, std::sync::atomic::Ordering::SeqCst);

                match poll_result {
                    Ok(_) => {
                        if worker_fired {
                            match socket.recv_bytes(zmq::DONTWAIT) {
                                Ok(bytes) => {
                                    match pb::Response::decode(bytes.as_slice()) {
                                        Ok(resp) => {
                                            if let Some(pb::response::Payload::Stream(
                                                stream_resp,
                                            )) = resp.payload
                                            {
                                                // Move the frame into the channel
                                                // (try_send returns the value on
                                                // Full) instead of cloning it per
                                                // chunk. sid / is_terminal are
                                                // computed up front for post-move
                                                // cleanup.
                                                let sid = stream_resp.stream_id.clone();
                                                let is_terminal = matches!(
                                                    stream_resp.payload,
                                                    Some(pb::stream_response::Payload::Done(_))
                                                        | Some(
                                                            pb::stream_response::Payload::Error(_)
                                                        )
                                                );
                                                let mut overflowed = false;
                                                if let Some(tx) = stream_routes.get(&sid) {
                                                    match tx.try_send(stream_resp) {
                                                    Ok(()) => {
                                                        if is_terminal {
                                                            stream_routes.remove(&sid);
                                                        }
                                                    }
                                                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                                                        overflowed = true;
                                                        // Backpressure truncation must be visible to
                                                        // the client — a full channel drops later data
                                                        // frames (including the terminal Done); silently
                                                        // removing the route would let the consumer see
                                                        // a clean EOF and mistake it for normal
                                                        // completion. Deliver a synthetic Error terminal
                                                        // frame instead: clone the sender and spawn the
                                                        // async delivery (without blocking the actor's
                                                        // main loop), then remove the route. Delivery is
                                                        // bounded (OVERFLOW_DELIVERY_TIMEOUT), so a
                                                        // consumer that recovers within the window still
                                                        // receives the truncation frame, while a stuck
                                                        // consumer no longer pins the delivery task on
                                                        // send forever (an unbounded task leak).
                                                        warn!("Stream channel full for {} — delivering truncation error", sid);
                                                        let sid_t = sid.clone();
                                                        let tx2 = tx.clone();
                                                        crate::task_scope::spawn_observed("stream-overflow-delivery", async move {
                                                            let term = pb::StreamResponse {
                                                                stream_id: sid_t,
                                                                payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                                                                    message: "stream truncated: consumer too slow (channel overflow)".to_string(),
                                                                })),
                                                            };
                                                            let _ = tokio::time::timeout(
                                                                OVERFLOW_DELIVERY_TIMEOUT,
                                                                tx2.send(term),
                                                            )
                                                            .await;
                                                        });
                                                    }
                                                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                                                        stream_routes.remove(&sid);
                                                    }
                                                }
                                                }
                                                if overflowed {
                                                    stream_routes.remove(&sid);
                                                }
                                                // A streaming route reply leaves its
                                                // unused unary slot behind — free it
                                                // once the stream terminates.
                                                if is_terminal {
                                                    pending.remove(&sid);
                                                }
                                            } else if let Some(tx) = pending.remove(&resp.uid) {
                                                // A unary route reply leaves its
                                                // unused stream route behind.
                                                stream_routes.remove(&resp.uid);
                                                let _ = tx.send(resp);
                                            } else {
                                                warn!(
                                                    "Received response for unknown uid: {}",
                                                    resp.uid
                                                );
                                            }
                                        }
                                        Err(e) => {
                                            error!("Protobuf decode error: {}", e);
                                        }
                                    }
                                }
                                Err(zmq::Error::EAGAIN) => {
                                    // poll signaled readable but recv got EAGAIN — rare
                                }
                                Err(e) => {
                                    error!("ZMQ recv error: {}", e);
                                    std::thread::sleep(Duration::from_millis(10));
                                }
                            }
                        }
                        // Ok(0) backstop timeout: fall through to the sweep.
                    }
                    Err(e) => {
                        error!("ZMQ poll error: {}", e);
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }

                // #5: periodically evict pending senders whose caller already
                // timed out and dropped the receiver, so a worker that never
                // replies can't leak entries until disconnect. The backstop
                // tick keeps this running when idle; gating on elapsed time
                // bounds sweep cost.
                if last_pending_sweep.elapsed() >= Duration::from_secs(5) {
                    let evicted = sweep_dead_pending(&mut pending, &socket, is_cb);
                    if !evicted.is_empty() {
                        warn!("Swept {} orphaned pending ZMQ response(s)", evicted.len());
                    }
                    // Same sweep for stream routes —
                    // a stream route whose consumer dropped (client gone,
                    // worker half-open and never sending a terminal frame)
                    // otherwise leaks the entry + channel sender until the
                    // worker dies or unloads.
                    let before = stream_routes.len();
                    stream_routes.retain(|_, tx| !tx.is_closed());
                    if stream_routes.len() < before {
                        warn!(
                            "Swept {} orphaned ZMQ stream route(s)",
                            before - stream_routes.len()
                        );
                    }
                    last_pending_sweep = Instant::now();
                }
            }
        });

        Self {
            cmd_tx,
            wake_tx,
            actor_asleep,
            wake_send_count,
            fatal,
            stream_channel_size,
            actor_exit,
            bound_endpoint: bound_rx,
            supports_cancel: AtomicBool::new(false),
        }
    }

    /// Record whether the worker handles the unary cancel frame. Set from the
    /// handshake protocol version; default false keeps older workers silent.
    pub fn set_supports_cancel(&self, enabled: bool) {
        self.supports_cancel.store(enabled, Ordering::Relaxed);
    }

    /// Whether the worker advertised protocol v3+ (the cancel capability).
    #[must_use]
    pub fn supports_unary_cancel(&self) -> bool {
        self.supports_cancel.load(Ordering::Relaxed)
    }

    /// The concrete endpoint the actor bound, with ZMQ wildcards
    /// (`tcp://127.0.0.1:*`) resolved via ZMQ_LAST_ENDPOINT. The Windows
    /// launch path awaits this before spawning the worker so the child
    /// connects to the address the OS actually assigned. Returns the
    /// actor's recorded construction failure when the bind never happened.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Transport`] when the socket/options/bind failed
    /// or the actor exited before reporting.
    pub async fn resolved_endpoint(&self) -> Result<String, AppError> {
        let mut rx = self.bound_endpoint.clone();
        let result = match rx.wait_for(|v| v.is_some()).await {
            // wait_for yields only populated values; the None arm is
            // defensive, not expected.
            Ok(v) => v
                .clone()
                .unwrap_or_else(|| Err("ZMQ actor reported no bound endpoint".to_string())),
            Err(_) => Err("ZMQ actor exited before reporting its bound endpoint".to_string()),
        };
        result.map_err(AppError::Transport)
    }

    /// The actor's recorded construction failure, if any.
    fn fatal_err(&self) -> Option<AppError> {
        self.fatal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .map(AppError::Transport)
    }

    /// Send one unary request, bounded by the `ZMQ_RESPONSE_TIMEOUT` backstop.
    ///
    /// # Errors
    ///
    /// Any error from [`Self::send_with_timeout`].
    pub async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        self.send_with_timeout(request, ZMQ_RESPONSE_TIMEOUT).await
    }

    /// Like [`Self::send`], but the response wait is bounded by `timeout` instead of
    /// the `ZMQ_RESPONSE_TIMEOUT` backstop.
    ///
    /// # Cancel Safety
    ///
    /// Dropping the future leaves a pending response slot that the actor's
    /// periodic sweep reaps; the worker-side call itself is not cancelled.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Transport`] when the actor failed to construct,
    /// the command queue is closed/full, or the response channel dies, and
    /// [`AppError::InferenceTimeout`] when `timeout` elapses.
    pub async fn send_with_timeout(
        &self,
        request: pb::Request,
        timeout: Duration,
    ) -> Result<pb::Response, AppError> {
        if let Some(e) = self.fatal_err() {
            return Err(e);
        }
        // The pending slot is reaped on timeout, so without a cancel frame the
        // worker keeps computing for a waiter that is already gone. Clone the
        // uids only for v3 peers; the default path stays allocation-free.
        let cancel_uids = if self.supports_unary_cancel() {
            cancel_uids(&request)
        } else {
            Vec::new()
        };
        let (response_tx, response_rx) = oneshot::channel();
        let cmd = ZmqCommand::Unary {
            request,
            response_tx,
        };

        self.enqueue(cmd).await?;

        tokio::time::timeout(timeout, response_rx)
            .await
            .map_err(|_| {
                for uid in &cancel_uids {
                    self.cancel(uid, "timeout");
                }
                AppError::InferenceTimeout("ZMQ response timeout".to_string())
            })?
            .map_err(|_| AppError::Transport("ZMQ response channel closed".to_string()))
    }

    /// Ask a v3+ worker to stop a unary/batch item cooperatively.
    ///
    /// Best-effort fire-and-forget: unknown uids are accepted, a full/closed
    /// command channel only logs at debug (the pending slot's own timeout
    /// remains the backstop), and non-v3 peers never see the frame.
    pub fn cancel(&self, uid: &str, reason: &'static str) {
        if !self.supports_unary_cancel() || uid.is_empty() {
            return;
        }
        match self.cmd_tx.try_send(ZmqCommand::Cancel {
            uid: uid.to_string(),
            reason,
        }) {
            Ok(()) => self.wake_actor(),
            Err(e) => debug!(
                uid,
                "ZMQ cancel dropped ({}); cancellation is best-effort",
                match e {
                    tokio::sync::mpsc::error::TrySendError::Full(_) => "command channel full",
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => "command channel closed",
                }
            ),
        }
    }

    /// # Cancel Safety
    ///
    /// Dropping the returned receiver makes the actor reap the stream route on
    /// its next sweep; the worker keeps generating until the route dies or a
    /// cancel frame is sent.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Transport`] when the actor failed to construct
    /// or the command queue is closed/full.
    pub async fn send_stream(
        &self,
        request: pb::Request,
        stream_id: ids::StreamId,
    ) -> Result<mpsc::Receiver<pb::StreamResponse>, AppError> {
        if let Some(e) = self.fatal_err() {
            return Err(e);
        }
        let (chunk_tx, chunk_rx) = mpsc::channel(self.stream_channel_size);
        let cmd = ZmqCommand::Stream {
            request,
            chunk_tx,
            stream_id: stream_id.into(),
        };

        self.enqueue(cmd).await?;

        Ok(chunk_rx)
    }

    /// Send a custom-route call whose reply shape is decided by the handler:
    /// a plain result comes back on the oneshot (one `SingleResponse`), a
    /// `StreamingResponse` result comes back as stream frames on the channel.
    /// Exactly one of the two produces output.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Transport`] when the actor failed to construct
    /// or the command queue is closed/full.
    pub async fn send_route_or_stream(
        &self,
        request: pb::Request,
    ) -> Result<
        (
            oneshot::Receiver<pb::Response>,
            mpsc::Receiver<pb::StreamResponse>,
        ),
        AppError,
    > {
        if let Some(e) = self.fatal_err() {
            return Err(e);
        }
        let (response_tx, response_rx) = oneshot::channel();
        let (chunk_tx, chunk_rx) = mpsc::channel(self.stream_channel_size);
        self.enqueue(ZmqCommand::RouteOrStream {
            request,
            response_tx,
            chunk_tx,
        })
        .await?;
        Ok((response_rx, chunk_rx))
    }

    /// Fire-and-forget send: deliver `request` without awaiting a reply.
    ///
    /// For bidirectional stream chunks/closes — their responses arrive as
    /// `StreamResponse`s on the stream's registered channel, so there is no
    /// unary reply to wait for.  See `ZmqCommand::Raw`.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::Transport`] when the actor failed to construct
    /// or the command queue is closed/full.
    pub async fn send_raw(&self, request: pb::Request) -> Result<(), AppError> {
        if let Some(e) = self.fatal_err() {
            return Err(e);
        }
        self.enqueue(ZmqCommand::Raw { request }).await
    }

    /// Enqueue a command for the transport actor, bounded so a wedged actor
    /// cannot park a request before its own response timeout starts.
    async fn enqueue(&self, cmd: ZmqCommand) -> Result<(), AppError> {
        enqueue_command(&self.cmd_tx, cmd, ZMQ_ENQUEUE_TIMEOUT).await?;
        self.wake_actor();
        Ok(())
    }

    /// Fail every in-flight request immediately (worker process gone).
    ///
    /// ZMQ PAIR has no peer-disconnect event, so without this the entries
    /// linger until their caller-side timeouts (request_timeout, else the
    /// `ZMQ_RESPONSE_TIMEOUT` backstop). The transport stays usable: the
    /// bound socket outlives the worker and a respawned peer reconnects to
    /// it.
    ///
    /// A momentarily full command queue does not drop the fail-fast signal:
    /// delivery is deferred on a detached task (bounded by
    /// `FAIL_ALL_DELIVERY_TIMEOUT`). A closed queue, or one still full at
    /// that bound, falls back to the caller's timeout path with a warning.
    pub fn fail_all(&self, reason: &str) {
        let cmd = ZmqCommand::FailAll {
            reason: reason.to_string(),
        };
        match self.cmd_tx.try_send(cmd) {
            Ok(()) => self.wake_actor(),
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => warn!(
                "ZMQ fail_all dropped (command channel closed); in-flight requests fall back to timeouts"
            ),
            Err(tokio::sync::mpsc::error::TrySendError::Full(cmd)) => {
                let Ok(handle) = tokio::runtime::Handle::try_current() else {
                    warn!(
                        "ZMQ fail_all dropped (command channel full, no runtime to defer on); in-flight requests fall back to timeouts"
                    );
                    return;
                };
                let cmd_tx = self.cmd_tx.clone();
                let wake = self.actor_wake();
                handle.spawn(async move {
                    deliver_fail_all(cmd_tx, cmd, wake, FAIL_ALL_DELIVERY_TIMEOUT).await;
                });
            }
        }
    }

    /// Send every in-flight stream on this worker a grace cancel
    /// (`reason` + `grace_ms`), keeping the routes so wrap-up output still
    /// reaches the client. Best-effort like [`Self::fail_all`].
    pub fn graceful_cancel_all(&self, reason: &str, grace_ms: u32) {
        match self.cmd_tx.try_send(ZmqCommand::GracefulCancelAll {
            reason: reason.to_string(),
            grace_ms,
        }) {
            Ok(()) => self.wake_actor(),
            Err(e) => warn!(
                "ZMQ graceful_cancel_all dropped ({})",
                match e {
                    tokio::sync::mpsc::error::TrySendError::Full(_) => "command channel full",
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => "command channel closed",
                }
            ),
        }
    }

    /// Interrupt the actor's blocking poll so it drains the command channel
    /// now instead of at the next backstop tick. Best-effort: a full wake
    /// pipe means the actor is already awake. Skipped entirely when the
    /// actor is busy draining (its current pass sees the command) — that
    /// saves a mutex acquisition + syscall per command under load.
    fn wake_actor(&self) {
        self.actor_wake().wake();
    }

    /// Clone the wake handles for a detached delivery task.
    fn actor_wake(&self) -> ActorWake {
        ActorWake {
            wake_tx: self.wake_tx.clone(),
            actor_asleep: self.actor_asleep.clone(),
            wake_send_count: self.wake_send_count.clone(),
        }
    }
}

/// Drop guard marking actor exit on every return path.
struct ExitGuard(std::sync::Arc<ActorExit>);

impl Drop for ExitGuard {
    fn drop(&mut self) {
        self.0.done.store(true, std::sync::atomic::Ordering::SeqCst);
        // notify_one stores a permit when nobody is waiting, so a later
        // shutdown() still observes the exit immediately.
        self.0.notify.notify_one();
    }
}

impl WorkerZmqClient {
    /// Close the command channel, wake the actor,
    /// and wait (bounded) for it to exit. Unload calls this before deleting
    /// the socket file so a reload rebind never races an actor still inside
    /// its blocking send (the old double-socket window).
    pub async fn shutdown(&self) {
        // The Shutdown command rides the FIFO — in-flight commands ahead of
        // it are delivered first (same ordering guarantee as the stop
        // message). If the actor is already dead the send fails fast.
        let _ = self.cmd_tx.send(ZmqCommand::Shutdown).await;
        self.wake_actor();
        if self
            .actor_exit
            .done
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let _ =
            tokio::time::timeout(Duration::from_secs(2), self.actor_exit.notify.notified()).await;
    }
}

impl crate::sealed::Sealed for WorkerZmqClient {}

#[async_trait::async_trait]
impl crate::transport::WorkerTransport for WorkerZmqClient {
    async fn send(&self, request: pb::Request) -> Result<pb::Response, AppError> {
        WorkerZmqClient::send(self, request).await
    }

    async fn send_with_timeout(
        &self,
        request: pb::Request,
        timeout: Duration,
    ) -> Result<pb::Response, AppError> {
        WorkerZmqClient::send_with_timeout(self, request, timeout).await
    }

    async fn send_stream(
        &self,
        request: pb::Request,
        stream_id: ids::StreamId,
    ) -> Result<mpsc::Receiver<pb::StreamResponse>, AppError> {
        WorkerZmqClient::send_stream(self, request, stream_id).await
    }

    fn fail_all(&self, reason: &str) {
        WorkerZmqClient::fail_all(self, reason);
    }

    fn graceful_cancel_all(&self, reason: &str, grace_ms: u32) {
        WorkerZmqClient::graceful_cancel_all(self, reason, grace_ms);
    }

    fn cancel(&self, uid: &str, reason: &'static str) {
        WorkerZmqClient::cancel(self, uid, reason);
    }
}

impl Drop for WorkerZmqClient {
    fn drop(&mut self) {
        // Close the command channel BEFORE waking the actor. The actor
        // shuts down when its drain observes Disconnected; waking while the
        // channel is still open (field-drop order) races — an actor that
        // drains in that window re-enters poll and only notices the close
        // at the next 200ms backstop tick.
        let (dummy_tx, dummy_rx) = mpsc::channel::<ZmqCommand>(1);
        drop(dummy_rx);
        drop(std::mem::replace(&mut self.cmd_tx, dummy_tx));
        self.wake_actor();
    }
}

enum DrainOutcome {
    Continue,
    Shutdown,
}

/// Drain every queued command, sending each on the worker socket.
/// Returns [`DrainOutcome::Shutdown`] when the command channel is closed.
fn drain_commands(
    cmd_rx: &mut mpsc::Receiver<ZmqCommand>,
    socket: &zmq::Socket,
    pending: &mut HashMap<String, oneshot::Sender<pb::Response>>,
    stream_routes: &mut HashMap<String, mpsc::Sender<pb::StreamResponse>>,
) -> DrainOutcome {
    loop {
        match cmd_rx.try_recv() {
            Ok(ZmqCommand::Unary {
                request,
                response_tx,
            }) => {
                let uid = request.uid.clone();
                let bytes = request.encode_to_vec();
                match socket.send(&bytes, 0) {
                    Ok(_) => {
                        pending.insert(uid, response_tx);
                    }
                    Err(e) => {
                        error!("ZMQ send error: {}", e);
                        let _ = response_tx.send(error_response(&uid, &format!("ZMQ send: {}", e)));
                    }
                }
            }
            Ok(ZmqCommand::Stream {
                request,
                chunk_tx,
                stream_id,
            }) => {
                let bytes = request.encode_to_vec();
                match socket.send(&bytes, 0) {
                    Ok(_) => {
                        stream_routes.insert(stream_id, chunk_tx);
                    }
                    Err(e) => {
                        error!("ZMQ stream send error: {}", e);
                        // Dropping chunk_tx silently would read as a clean EOF
                        // (WorkerEof) to consumers; deliver a terminal Error
                        // frame instead (parity with the Unary/RouteOrStream
                        // error paths). Fresh channel — try_send can't fill.
                        let term = pb::StreamResponse {
                            stream_id,
                            payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                                message: format!("ZMQ send: {}", e),
                            })),
                        };
                        let _ = chunk_tx.try_send(term);
                    }
                }
            }
            Ok(ZmqCommand::Raw { request }) => {
                // A cancel control message reclaims the stream route on
                // arrival — the worker sends no terminal frame for a cancel
                // (Python _ResponseSender.cancel: "No StreamDone is sent"), so
                // without reclaiming here the route (mpsc::Sender + up to 64
                // buffered chunks) leaks until the worker restarts.
                //
                // Chunk/Close frames are the client's input side: capture the
                // stream id so a failed socket send can be reported to the
                // registered route below. Fire-and-forget callers already saw
                // `Ok` at enqueue time, so this is the only place the drop is
                // observable.
                let mut input_stream_id: Option<String> = None;
                if let Some(pb::request::Payload::Stream(ref st)) = request.payload {
                    match st.action {
                        Some(pb::stream_request::Action::Cancel(_)) => {
                            stream_routes.remove(&st.stream_id);
                            pending.remove(&st.stream_id);
                        }
                        Some(pb::stream_request::Action::Chunk(_))
                        | Some(pb::stream_request::Action::Close(_)) => {
                            input_stream_id = Some(st.stream_id.clone());
                        }
                        _ => {}
                    }
                }
                let bytes = request.encode_to_vec();
                if let Err(e) = socket.send(&bytes, 0) {
                    // Stop messages are sent during unload/shutdown; if the
                    // worker has already exited (e.g. SIGINT from terminal),
                    // the PAIR socket peer is gone and send fails with EAGAIN.
                    // Log at WARN instead of ERROR — this is expected during
                    // graceful shutdown, not a transport fault.
                    let is_stop = request.uid == "stop";
                    if is_stop {
                        warn!("ZMQ stop send failed (worker already gone): {}", e);
                    } else {
                        error!("ZMQ raw send error: {}", e);
                    }
                    // A dropped Chunk/Close silently truncates the client's
                    // input (or loses the half-close, leaving the worker
                    // waiting forever). Deliver a terminal Error frame on the
                    // stream's registered route — never a clean EOF — so the
                    // adapter can surface the truncation. No StreamDone: the
                    // stream did not complete.
                    if let Some(stream_id) = input_stream_id {
                        if let Some(chunk_tx) = stream_routes.remove(&stream_id) {
                            let term = pb::StreamResponse {
                                stream_id,
                                payload: Some(pb::stream_response::Payload::Error(
                                    pb::StreamError {
                                        message: format!("ZMQ send: {}", e),
                                    },
                                )),
                            };
                            let _ = chunk_tx.try_send(term);
                        }
                    }
                }
            }
            Ok(ZmqCommand::RouteOrStream {
                request,
                response_tx,
                chunk_tx,
            }) => {
                let uid = request.uid.clone();
                let bytes = request.encode_to_vec();
                match socket.send(&bytes, 0) {
                    Ok(_) => {
                        pending.insert(uid.clone(), response_tx);
                        stream_routes.insert(uid, chunk_tx);
                    }
                    Err(e) => {
                        error!("ZMQ send error: {}", e);
                        let _ = response_tx.send(error_response(&uid, &format!("ZMQ send: {}", e)));
                    }
                }
            }
            Ok(ZmqCommand::Cancel { uid, reason }) => {
                let request = pb::Request {
                    uid: uid.clone(),
                    meta: None,
                    payload: Some(pb::request::Payload::Cancel(pb::CancelRequest {
                        reason: Some(reason.to_string()),
                    })),
                };
                if let Err(e) = socket.send(request.encode_to_vec(), 0) {
                    debug!("ZMQ cancel send failed for {}: {}", uid, e);
                }
            }
            Ok(ZmqCommand::Shutdown) => {
                // Same teardown as a closed command channel (the
                // caller — WorkerZmqClient::shutdown — waits on actor_exit).
                return DrainOutcome::Shutdown;
            }
            Ok(ZmqCommand::FailAll { reason }) => {
                // ZMQ PAIR has no peer-disconnect event: without this the
                // entries would hang until their caller-side timeouts.
                let (n_pending, n_streams) = (pending.len(), stream_routes.len());
                for (uid, tx) in pending.drain() {
                    let _ = tx.send(error_response(&uid, &reason));
                }
                release_stream_routes(stream_routes, &reason);
                if n_pending > 0 || n_streams > 0 {
                    warn!(
                        "ZMQ fail_all ({}): released {} pending + {} stream(s)",
                        reason, n_pending, n_streams
                    );
                }
            }
            Ok(ZmqCommand::GracefulCancelAll { reason, grace_ms }) => {
                // Grace-cancel every in-flight stream, KEEPING the routes
                // — the worker's wrap-up chunks and the model's own Done
                // still forward to the client within the window (the Done is
                // terminal, so the route cleans itself up normally).
                for sid in stream_routes.keys() {
                    let req = crate::streaming::build_stream_cancel_with(
                        sid.clone(),
                        Some(&reason),
                        grace_ms,
                    );
                    if let Err(e) = socket.send(req.encode_to_vec(), 0) {
                        warn!("ZMQ grace-cancel send failed for {}: {}", sid, e);
                    }
                }
            }
            Err(mpsc::error::TryRecvError::Empty) => return DrainOutcome::Continue,
            Err(mpsc::error::TryRecvError::Disconnected) => return DrainOutcome::Shutdown,
        }
    }
}

/// Terminal-frame contract: every in-flight stream route gets a bounded
/// terminal Error frame — a dropped sender reads as a clean EOF and the
/// truncation gets counted as a successful stream. Shared by the FailAll
/// and Shutdown release paths (same delivery contract as the overflow path:
/// spawn a bounded send, OVERFLOW_DELIVERY_TIMEOUT; a live consumer
/// always observes the frame, a dead one ends the send with Closed).
fn release_stream_routes(
    stream_routes: &mut HashMap<String, mpsc::Sender<pb::StreamResponse>>,
    reason: &str,
) {
    // Core-originated terminal errors carry a structured envelope so the
    // transports pass the client-facing reason through: their sanitizer only
    // withholds *worker* exception text, which this message is not. The
    // recycle eviction keeps its retryable type; every other core shutdown
    // path is a transient unavailability.
    let error_type = if reason.starts_with("worker recycling") {
        "worker_recycling"
    } else {
        "service_unavailable"
    };
    let message = serde_json::json!({
        "error": { "type": error_type, "message": reason }
    })
    .to_string();
    for (sid, tx) in stream_routes.drain() {
        let term = pb::StreamResponse {
            stream_id: sid,
            payload: Some(pb::stream_response::Payload::Error(pb::StreamError {
                message: message.clone(),
            })),
        };
        crate::task_scope::spawn_observed("stream-release-delivery", async move {
            let _ = tokio::time::timeout(OVERFLOW_DELIVERY_TIMEOUT, tx.send(term)).await;
        });
    }
}

/// The in-flight item uids a unary/batch frame carries: the request uid for a
/// single or custom-route call, each item uid for a batch, and none for the
/// control/stream payloads (their cancellation paths are separate).
fn cancel_uids(request: &pb::Request) -> Vec<String> {
    match request.payload {
        Some(pb::request::Payload::Single(_)) | Some(pb::request::Payload::RouteCall(_)) => {
            vec![request.uid.clone()]
        }
        Some(pb::request::Payload::Batch(ref batch)) => {
            batch.items.iter().map(|item| item.uid.clone()).collect()
        }
        _ => Vec::new(),
    }
}

fn error_response(uid: &str, message: &str) -> pb::Response {
    pb::Response {
        uid: uid.to_string(),
        payload: Some(pb::response::Payload::Single(pb::SingleResponse {
            error_origin: None,
            data: Default::default(),
            headers: HashMap::new(),
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: message.to_string(),
            }),

            ..Default::default()
        })),
        metrics: None,
    }
}

/// Drop pending-response senders whose receiver has gone away — i.e. the
/// caller already timed out and dropped `response_rx`. Such entries otherwise
/// linger in the map until the worker finally replies or the whole client is
/// dropped (#5). Returns the evicted uids.
///
/// When the peer is a continuous-batching worker (`is_cb`), eviction
/// also sends a fire-and-forget `CbRemove` per uid — a CB sequence keeps
/// generating after its reply slot dies (client disconnect / timeout), and
/// the worker-side cb_remove branch stops that wasted compute. Non-CB
/// workers have no generation to cancel, so eviction stays silent for them.
fn sweep_dead_pending(
    pending: &mut HashMap<String, oneshot::Sender<pb::Response>>,
    socket: &zmq::Socket,
    is_cb: bool,
) -> Vec<String> {
    let mut evicted = Vec::new();
    pending.retain(|uid, tx| {
        if tx.is_closed() {
            evicted.push(uid.clone());
            false
        } else {
            true
        }
    });
    if is_cb {
        for uid in &evicted {
            let req = pb::Request {
                uid: uid.clone(),
                meta: None,
                payload: Some(pb::request::Payload::CbRemove(pb::CbRemoveRequest {
                    uid: uid.clone(),
                })),
            };
            if let Err(e) = socket.send(req.encode_to_vec(), 0) {
                warn!("cb_remove send failed for {}: {}", uid, e);
            }
        }
    }
    evicted
}

#[cfg(test)]
mod tests;
