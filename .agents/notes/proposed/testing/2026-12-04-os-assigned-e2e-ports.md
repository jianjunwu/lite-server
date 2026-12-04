# Agent Note: OS-assigned ports for e2e servers

Status: proposed

## Problem

File-parallel e2e currently relies on disjoint static port ranges. They are
simple and deterministic, but they consume headroom, require a static ownership
checker, and can still collide with unrelated local processes. Binding port 0
in configuration is not a drop-in replacement: the operating system would
choose a free port, but the actual bound address is not retained or logged,
tests cannot poll readiness, and workers receive a loopback URL containing port
0.

Initial model loading currently starts workers before the HTTP, gRPC, and
metrics listeners bind. Worker `ctx.server` and custom routes therefore need a
resolved loopback HTTP address earlier than the current listener startup order
can provide it. gRPC plaintext also delegates binding to tonic, so its selected
port is unavailable to the core.

## Proposal

Bind all enabled listeners before initial model loading and retain their actual
bound addresses. Pass pre-bound listeners to the HTTP, metrics, and gRPC
adapters uniformly for fixed and zero ports. For gRPC plaintext, replace
address-based `serve_with_shutdown` with an explicit `TcpListener`,
`TcpListenerStream`, and `serve_with_incoming_shutdown`, matching the existing
TLS structure and preserving graceful GOAWAY behavior.

Update worker-manager loopback configuration with the resolved HTTP URL before
`load_initial_models`, so every subsequent worker spawn receives the real port.
Keep UDS behavior unchanged: loopback HTTP remains disabled there. Server-start
callbacks should receive resolved ports. `/v2/server/config` continues to expose
configured values because changing its wire meaning is outside this work.

Add an opt-in test-only bound-address file through an environment variable such
as `LITESERVER_BOUND_FILE`. Write it atomically with mode `0600` after all
listeners bind and before model loading. Record the server PID and actual
HTTP/gRPC/metrics TCP addresses or Unix socket paths, with nulls for disabled
listeners. Tests wait for this file to learn addresses, then use the existing
health and model-readiness endpoints as readiness signals. Production behavior
is unchanged when the variable is unset, including no announcement file.

Start with one new port-free e2e target covering three distinct nonzero
listeners, health and metrics access, gRPC health, a custom route that uses
`ctx.server`, UDS plus dynamic metrics, and fixed-port conflict behavior. Adopt
the mechanism in existing fixtures only after those contracts pass.

## Alternatives considered

**Bind port 0, close the listener, and reuse the number.** Rejected because the
port can be claimed by another process before the server binds it. This is a
TOCTOU race, not reliable ownership.

**Parse actual ports from logs or stdout.** Rejected because current logs print
configured addresses, tracing interleaves output, and several test harnesses
intentionally discard stdout. An atomic file is machine-readable without adding
a pipe pump or changing logging defaults.

**Only make the test client discover the HTTP port.** Rejected because workers
would still receive `http://127.0.0.1:0`, breaking custom routes and
`ctx.server`. Binding before initial model loading is required for a complete
solution.

**Expose bound ports in the public config or health protocol.** Rejected for
this test-infrastructure change. Public protocol semantics remain untouched.

**Migrate every test and remove static port ownership in the same change.**
Rejected to keep the listener startup redesign independently reviewable.
Migration, dynamic gRPC admin binding, nextest per-test concurrency, WebUI
ports, and telemetry endpoints are separate work.

## Acceptance criteria

- Port 0 yields distinct nonzero HTTP, gRPC, and metrics addresses that are
  retained by the core and announced through the opt-in file.
- Initial and subsequently loaded workers receive the resolved loopback URL;
  a custom route using `ctx.server` succeeds under HTTP port 0.
- Fixed-port startup behavior and graceful gRPC shutdown remain unchanged, and
  a fixed-port conflict writes no bound-address file.
- UDS records its socket path, keeps loopback HTTP disabled, and permits an
  independently discovered metrics port.
- Existing serial and file-parallel suites remain green; no production protocol
  or default-configuration behavior changes.
- The existing [file-parallel e2e ownership
  model](../../implemented/testing/2026-12-04-file-parallel-e2e.md) remains in
  place until fixture migration is separately validated.

## Risks

Moving listener binding earlier changes startup failure timing and requires
careful cleanup of every pre-bound listener on later startup errors. Worker
loopback configuration must be updated before any spawn path, not only initial
loading. The bound file is local test infrastructure, but its permissions and
atomic replacement must be correct. Partial implementations that discover only
the client-facing HTTP port would silently leave worker loopback calls broken.
