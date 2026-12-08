# Agent Note: Rust worker runtime parity

Status: implemented

## Problem

The Rust worker implements the main inference surfaces, but its contract tests
mostly exercise successful requests. Python and Rust still diverge on stream
cancellation, route callbacks, error responses, process lifecycle, metrics, and
fallback behavior. Some divergences can interrupt a stream, bypass a callback
that guards a route, leave an orphaned worker, or drop the terminal frame that
releases a client.

The [worker parity contract suite](../testing/2026-11-10-worker-parity-contract-suite.md)
already defines the shared fixtures and test levels. The [Rust worker SDK trait
surface](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md)
requires additive, defaulted worker-author APIs. The missing work is therefore
semantic coverage and runtime behavior, not another worker abstraction.

## Decision

Each correction shipped with a regression test that fails against the old
behavior, in small single-concern commits:

- Uni and decoupled streams honor `StreamCancel.grace_ms`, and every streaming
  adapter enforces cancellation and deadlines between chunks; cancelled or
  expired streams stop producing frames and invoke the expected close/error
  path, including typed OpenAI streams.
- Custom routes run through the same callback and error pipeline as Python,
  including callback response headers on errors.
- Setup failures produce a structured handshake error, a stdout guard keeps
  setup chatter off the ready handshake, and a parent-death watchpoint exits
  the worker when the core disappears (Unix only; currently a no-op on other
  platforms).
- Outbound backpressure is bounded and cannot silently discard a terminal
  stream frame.
- `BackendError` preserves structured parameters, and the additive
  `Callback::map_error` hook provides response overrides while `on_error`
  stays the observation hook, so existing `Callback` implementations keep
  compiling.
- Stream metrics count every emitted chunk, accelerator metrics retain the
  latest reading per device, and batch/stream requests fall back to per-item
  predict / predict-once for unary-only backends without weakening capability
  gates.
- The SDK gained the Python-parity helpers the runtime work surfaced:
  `RequestState` and deadline helpers on `RequestContext`, KServe tensor
  helpers, `ServerProxy::scrape_metrics`/`query_metric`, bidi JSON/raw
  chunks with open/chunk error paths, and a typed `ChatRequest` with `stop`
  and the `max_completion_tokens` alias.
- Dynamic Python code loading and other deliberate differences are documented
  in `docs/rust-worker.md` instead of emulated, and the parity matrix records
  the coverage that actually exists.

## Alternatives considered

**Declare the remaining differences intentional.** Rejected for cancellation,
callback bypass, orphan processes, and terminal-frame loss because these break
existing protocol and lifecycle guarantees. Dynamic Python code loading and
Python-specific tooling remain documented differences.

**Require explicit batch and stream implementations instead of fallbacks.**
Rejected because Python already supports these configurations and rejecting
them would shift a porting burden onto model authors. Capability declarations
still gate whether a request may reach the worker.

**Change `Callback::on_error` to return a replacement response.** Rejected
because it breaks every existing implementation. The additive `map_error`
hook provides response overrides while retaining `on_error` as the
observation hook.

**One comprehensive parity rewrite.** Rejected because mixing process
lifecycle, streaming, public SDK changes, and test infrastructure would make
review and regression attribution impractical.

## Consequences

Graceful recycle lets eligible Rust streams finish within the same grace
window as Python, and immediate cancellation remains immediate. Route
callback order, error response headers, and structured error fields match the
shared Python/Rust contract. A worker no longer survives its core: setup
stdout cannot corrupt the ready handshake, setup failures are parseable, and
the worker exits after its parent dies. Outbound saturation cannot silently
drop the frame that releases a client, and stream token and accelerator
metrics represent all emitted chunks and devices.

The accepted limits: the parent-death watchpoint is Unix-only, so workers on
other platforms still rely on the core's own reaping; backpressure is bounded
rather than unbounded, so a stalled core still applies pressure to the model;
and dynamic Python loading, `model.py` compatibility, and the
analyzer/artifact/benchmark/web tooling remain deliberate differences, not
missing work.

The constraints that shaped the implementation still apply to future changes:
delayed cancellation must reclaim every stream after the grace window; route
callbacks must not recursively invoke inference or double-encode route
responses; stdout redirection is process-global and is restored before normal
logging resumes; the socket thread must never wait on the runtime it drains;
and public SDK additions stay source-compatible and transport-independent.

## Verification

- `cargo test -p worker-sdk -p worker-backend -p worker-runtime --lib` (C0-C1 SDK and pipeline contracts)
- `cargo test -p worker-runtime --test worker_protocol_contract -- --test-threads=1` (C2)
- `cargo test -p worker-runtime --test worker_startup_contract -- --test-threads=1` (subprocess lifecycle)
- `cargo test --test rust_worker_e2e --test worker_fallback_e2e --test worker_parity_e2e -- --test-threads=1` (C3-C4)
- `python tools/check_worker_parity.py`

## Related

[Worker exception containment and terminal cleanup](2026-12-08-worker-exception-containment.md) extends the parity guarantees to continuous-batching and spawned stream-task panics, including terminal ownership and close-hook cleanup.
