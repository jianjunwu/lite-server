# Agent Note: Cancellation audit and task ownership (E1)

Status: implemented

## Problem

The 0.9.0 gate requires "cancellation audit complete, every task owned". The
workspace spawns ~70 production tasks (`tokio::spawn` plus `JoinSet` /
`Handle::spawn` variants) across engine, worker-runtime, transport-http,
transport-grpc, transport-common, and src/server. Until this audit there was
no inventory of which tasks are owned (joined, aborted on shutdown, or
drop-aborted), which are intentionally detached but wake on a shutdown
signal, and which are fire-and-forget with no shutdown path. Two confirmed
defects hid in the unowned set:

1. The worker-runtime bidi drain looped on `output_rx.recv().await` with only
   a per-event cancellation check. A model that stored a `BidiSender` clone
   and stopped sending kept the channel open, so the drain never woke on
   cancel, the session task never finished, `on_stream_close` never fired,
   and the leaked task's `RuntimeState` clone could skip backend teardown.
2. The continuous-batching step loop (`run_cb_loop`) had no shutdown path at
   all; its permanent `RuntimeState` clone made the teardown unwrap in
   `run_with_args` fail on every cb-mode stop, silently skipping backend
   teardown.

## Audit

Every production spawn site was classified into:

- **(a) owned** — JoinHandle awaited, JoinSet with drop-abort, stored abort
  handle, or `kill_on_drop` child.
- **(b) intentionally detached, cancellation-safe** — observes a
  `Cancellation`/`CancellationToken`/oneshot shutdown signal, exits on EOF of
  a supervised child, or is bounded by a timeout so it cannot park forever.
- **(c) problematic** — fire-and-forget with no shutdown path, or a blocking
  wait that never wakes on cancel.

Counts (production code only; test modules and three no-op
`tokio::spawn(async {})` AbortHandle placeholders in `ensemble/exec.rs`
excluded):

| Class | Count | Examples |
| --- | --- | --- |
| (a) owned | 28 | `ensemble/exec.rs:1745` (chain root, AbortHandle in `EnsembleStream.abort`), `inference_queue.rs:367,386` (collector + health checker via `DrainHandle::abort`), `worker/health.rs:324` (status coordinator, aborted on unload), `worker/hooks.rs` (JoinSet, drop-abort), `worker-runtime dispatch/bidi.rs` drain (joined by the session task), `dispatch/stream.rs:391` (`predict.abort()`), `transport-http handlers/stream.rs:2669` (WS writer awaited), `transport-grpc rpc/bidi.rs:629,662` (incoming tasks reaped via `incoming_slot`), `transport-common tls.rs:326` (reloader handle returned), all 12 `src/server/runtime.rs` server tasks (shutdown abort list) |
| (b) detached-safe | 30 | `engine/callback.rs:337,369` (permit-bounded, panic-contained dispatch), `worker/process.rs:500,618,782,1253,1271,1441` + `worker/lifecycle.rs:380,400` (child monitor, respawn listener with shutdown select, EOF pumps, budgeted re-warm), `transport-http handlers/stream.rs:1030` + `handlers/bidi.rs:787` (panic-contained forward tasks with deadline/idle/cancel), `transport-grpc rpc/{stream,decoupled,bidi}.rs` forward tasks, `transport-grpc tls.rs:38,69` (stop-select accept loop, timeout-bounded handshakes), `src/server/runtime.rs:255,615` (oneshot forwarder, second-signal force-quit) |
| (c) problematic | 2 | `worker-runtime dispatch/bidi.rs:91` drain parked on `recv` (fixed); `worker-runtime runtime/mod.rs` cb step loop without shutdown (fixed) |

## Decision

Fix the two class-(c) sites and tighten ownership of the genuinely detached
one-shots; document the rest.

1. **Bidi drain wakes on cancel** (`dispatch/bidi.rs`): the drain's `recv` is
   wrapped in `tokio::select!` with `Cancellation::cancelled()` (mirroring
   the decoupled loop), and the session is dropped before the drain join so
   model-held sender clones release the channel. Regression tests in
   `worker-runtime/tests/worker_protocol_contract.rs` drive a model that
   holds a sender clone (`__hold__` magic chunk in echo-worker) through both
   close (Done must arrive) and cancel (`on_stream_close` must fire).
2. **CB step loop owned** (`runtime/mod.rs`): the socket loop keeps the
   `JoinHandle`, aborts it after the stop drain, and waits for the drop so
   the state clone releases before teardown. Regression test: a cb-mode
   worker writes a teardown marker on stop.
3. **Detached engine one-shots adopt the `task_scope::spawn_observed`
   pattern** (panic containment + named logging, the pre-existing pattern in
   `engine/src/task_scope.rs`): callback dispatch (`callback.rs` ×2),
   ensemble warm (`plan_cache.rs`), gRPC health sync (`health.rs`),
   download/staging Drop-guard cleanup (`downloads.rs`, `uploads.rs`), and
   the two bounded stream-truncation deliveries (`transport/zmq.rs`). No
   global TaskTracker; per-component ownership only.
4. **`# Cancel Safety` rustdoc** on the bidi drain select, the decoupled
   select loop, `open_bidi`, `BidiSender`/`DecoupledSender`, and
   `Cancellation::cancelled` — stating what is cancelled, which sends are
   lossy, and what cleanup runs (joins the 4 pre-existing sites in
   `infer_use_case.rs` and `transport/zmq.rs`).

### Intentionally left detached (with reason)

- The per-connection/forward streaming tasks in transport-http/grpc stay
  detached: they are panic-contained (`catch_forward_panic`), bounded by
  deadline + chunk-idle + cancel, and their guards release on task exit.
- The second-signal force-quit watcher (`src/server/runtime.rs:615`) is
  process-lifetime by design — it exists to kill a wedged teardown.
- Worker stdout/stderr pumps and the child-exit monitor exit on child EOF /
  death; the supervisor owns killing the child.

### Follow-up closed: bidi Cancel-before-registration

A bidi Cancel frame that beat the open task's session registration used to be
dropped (`cancel_stream` found no session and purged the pending queue),
leaking the session until the client went away. The in-flight open mark now
carries a cancelled state: `cancel_stream` and the open's registration take
the stream table and the mark under the same lock, so whichever runs first
decides the session. A cancel that wins leaves the mark cancelled and the open
abandons before starting user code; a registration that wins is reclaimed by
the cancel, which flips the token the open checks before running the backend.
The mark exists only for accepted-but-unregistered opens, so it is bounded by
in-flight opens rather than accumulating ids.

## Alternatives considered

**A global TaskTracker for every spawn.** Rejected: ownership already has
natural homes — the session task owns its drain, the socket loop owns the cb
step loop, the supervisor owns child pumps. A process-wide registry would
centralize what is clearer local; `spawn_observed` covers the genuinely
detached one-shots.

**Fix only the bidi drain.** Rejected: the audit showed the cb step loop had
the same class of leak (a permanent `RuntimeState` clone skipping teardown),
so both class-(c) sites were fixed in the same pass.

**Abort every detached task at shutdown.** Rejected: the (b) class already
wakes on cancellation/EOF or is timeout-bounded; force-aborting would cut
in-flight sends and cleanup short without a measured failure mode.

## Verification

- `fake_core_bidi_close_with_held_sender_completes`,
  `fake_core_bidi_cancel_with_held_sender_reaps_session`, and
  `fake_core_cb_worker_runs_teardown_on_stop` fail without the fixes and
  pass with them.
- `cancel_that_beats_a_bidi_open_never_starts_the_session` fails without the
  open-time cancel check (the session registers after the cancel) and passes
  with it; `concurrent_bidi_open_and_cancel_never_leak_the_session` drives
  both orderings through one barrier and asserts no session survives.
- `cargo test -p worker-runtime`, `-p engine --lib`, `-p worker-sdk` green.
- No new detached `tokio::spawn` in engine outside `spawn_observed`; new
  spawn sites elsewhere must name their owner or shutdown signal in a
  comment.

## Consequences

- Aborting the cb step loop at stop is a behavior change only during process
  shutdown; in-flight steps were already abandoned at runtime drop.
- `spawn_observed` wraps futures in `catch_unwind`; bodies that relied on
  panicking the whole process would change — none do (bodies are fs cleanup,
  bounded sends, and already-contained callback dispatch).

## Implementation notes

All four items shipped as proposed: the bidi drain wakes on cancel and the
cb step loop is owned (ff982ba, f6223c0), detached engine one-shots go
through `task_scope::spawn_observed` (2b4d84a), and `# Cancel Safety` rustdoc
marks the select sites. The regression tests named in the Verification
section fail without the fixes and pass with them. The follow-up gap (the
bidi Cancel frame racing session registration) is now fixed: the worker's
in-flight open mark records the cancel, and registration consults it under
the same lock as `cancel_stream`, so the session never starts when the cancel
wins. The Worker Protocol wire contract is unchanged.

## Related

[Worker exception containment and terminal cleanup](../bug-fix/2026-12-08-worker-exception-containment.md) adds panic containment to the owned CB and spawned stream tasks. The bidi Cancel-before-registration gap described above is fixed in the worker's open registration path, independently of that containment work.
