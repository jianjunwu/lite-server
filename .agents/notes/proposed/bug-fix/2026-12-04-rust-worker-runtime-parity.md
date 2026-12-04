# Agent Note: Rust worker runtime parity

Status: proposed

## Problem

The Rust worker implements the main inference surfaces, but its contract tests
mostly exercise successful requests. Python and Rust still diverge on stream
cancellation, route callbacks, error responses, process lifecycle, metrics, and
fallback behavior. Some divergences can interrupt a stream, bypass a callback
that guards a route, leave an orphaned worker, or drop the terminal frame that
releases a client.

The [worker parity contract suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md)
already defines the shared fixtures and test levels. The [Rust worker SDK trait
surface](../../implemented/architecture/2026-11-10-rust-worker-sdk-trait-surface.md)
requires additive, defaulted worker-author APIs. The missing work is therefore
semantic coverage and runtime behavior, not another worker abstraction.

## Proposal

Add regression coverage alongside small, independently shippable corrections:

- Honor `StreamCancel.grace_ms` for uni and decoupled streams, and enforce
  cancellation and deadlines between chunks on every streaming adapter.
- Run custom routes through the same callback and error pipeline as Python,
  including callback response headers on errors.
- Emit structured setup failures, protect the handshake from setup stdout, and
  exit when the parent core disappears.
- Apply backpressure without silently losing terminal stream frames.
- Preserve error parameters and callback error overrides without breaking
  existing `Callback` implementations.
- Count emitted stream chunks, retain per-device accelerator readings, and
  provide the Python-compatible unary fallbacks for batch and stream requests.
- Fill high-value SDK gaps only after the runtime correctness work, and record
  dynamic Python loading and other deliberate differences instead of emulating
  them.

Each correction ships with a test that fails against the old behavior. Prefer
C0-C2 tests for precise runtime semantics and add C3/C4 cases where only a real
core or a Python/Rust wire comparison proves the contract. Keep commits scoped
to one concern and update the parity matrix when claimed coverage changes.

## Alternatives considered

**Declare the remaining differences intentional.** Rejected for cancellation,
callback bypass, orphan processes, and terminal-frame loss because these break
existing protocol and lifecycle guarantees. Dynamic Python code loading and
Python-specific tooling remain documented differences.

**Require explicit batch and stream implementations instead of fallbacks.**
Rejected because Python already supports these configurations and rejecting
them would shift a porting burden onto model authors. Capability declarations
still gate whether a request may reach the worker.

**Change `Callback::on_error` to return a replacement response.** Rejected for
the initial correction because it breaks every existing implementation. An
additive mapping hook can provide response overrides while retaining `on_error`
as the observation hook.

**One comprehensive parity rewrite.** Rejected because mixing process
lifecycle, streaming, public SDK changes, and test infrastructure would make
review and regression attribution impractical.

## Acceptance criteria

- Graceful recycle lets eligible Rust streams finish within the same grace
  window as Python; immediate cancellation remains immediate.
- Cancelled or expired streams stop producing frames and invoke the expected
  close/error path, including typed OpenAI streams.
- Route callback order, error response headers, and structured error fields
  match the shared Python/Rust contract.
- Setup failures produce a parseable handshake error, setup stdout cannot
  corrupt the ready handshake, and a worker exits after its core parent dies.
- Outbound saturation cannot silently discard a terminal frame.
- Stream token and accelerator metrics represent all emitted chunks/devices.
- Batch and stream fallbacks match Python without weakening capability gates.
- Focused tests, formatting, linting, parity checks, and Agent Note validation
  pass for each shipped slice.

## Risks

Delayed cancellation must still reclaim every stream after the grace window.
Route callbacks must not recursively invoke inference or double-encode route
responses. Stdout redirection is process-global and must be restored before
normal logging resumes. Backpressure can deadlock if the socket thread waits on
the same runtime it is meant to drain. Public SDK additions must remain
source-compatible and transport-independent. Timing-sensitive tests need
event-based synchronization rather than arbitrary sleeps.
