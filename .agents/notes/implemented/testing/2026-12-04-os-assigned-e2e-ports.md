# Agent Note: OS-assigned ports for e2e servers

Status: implemented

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

## Decision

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

Add an opt-in test-only bound-address file through `LITESERVER_BOUND_FILE`.
Write it atomically with mode `0600` after all listeners bind and before model
loading. The JSON shape is:

```json
{
  "pid": 12345,
  "http": "127.0.0.1:45678",
  "grpc": "127.0.0.1:45679",
  "metrics": "127.0.0.1:45680"
}
```

TCP values are actual `SocketAddr` strings; a UDS value is `unix:<path>`, and a
disabled gRPC or metrics listener is null. Tests wait for this file to learn
addresses, then use the existing health and model-readiness endpoints as
readiness signals. Production behavior is unchanged when the variable is unset
or empty, including no announcement file. An announcement error after a
successful bind fails startup before any worker spawns.

The new [dynamic-port e2e target](../../../../tests/dynamic_ports_e2e.rs)
covers three distinct nonzero listeners, health and metrics access, gRPC health,
a custom route that uses `ctx.server` in both initial and subsequently loaded
workers, UDS plus dynamic metrics, and fixed-port conflict behavior. Existing
fixtures and the static ownership checker remain unchanged; migration is still
separate work.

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

## Consequences

Listener binding and accept-loop startup are now separate operations. Fixed-port
logs and behavior are unchanged, while port 0 leaves the actual address owned by
the core from before model loading until shutdown. HTTP and gRPC adapter tests
construct their listeners explicitly. Plaintext and TLS gRPC share the pre-bound
incoming-stream path, preserving graceful GOAWAY and drain behavior.

The announcement uses a unique same-directory temporary file opened with
`create_new`, then an atomic rename. The final mode is pinned to `0600`, including
when replacing a more-permissive file; a destination symlink itself is replaced
rather than followed, and failed writes or renames remove the temporary file.
The separate `grpc.admin_bind` listener still binds at serve time and is not
announced.

The existing static port ranges, ownership gate, and serial CI execution remain
in place. Migrating those fixtures, dynamic admin binding, per-test concurrency,
WebUI ports, and telemetry endpoints remain separate work; the fixture
migration is now covered by
[the parallel isolation note](2026-12-10-parallel-e2e-isolation.md).

## Verification

- The four tests in `dynamic_ports_e2e` pass serially: three TCP listeners,
  initial and post-startup worker loopback routes, UDS plus metrics, and partial
  bind failure without an announcement.
- Listener and announcement unit tests cover actual port-0 addresses, disabled
  nulls, UDS paths, exact file permissions, atomic replacement, symlink safety,
  and temporary-file cleanup.
- Root and adapter unit suites, `audit_fd`, `audit_resleak_keepalive`, `tls_test`,
  and focused health/gRPC/custom-route integration tests pass after prebinding.
- The complete root integration run passed 28 of 28 targets with two-way file
  parallelism and serial execution inside each target.
- `cargo clippy --all-targets --all-features -- -D warnings`, rustfmt,
  architecture, file-size, comment-language, e2e-port ownership, and Agent Note
  checks pass.

## Risks

Moving listener binding earlier changes startup failure timing and requires
careful cleanup of every pre-bound listener on later startup errors. Worker
loopback configuration must be updated before any spawn path, not only initial
loading. The bound file is local test infrastructure, but its permissions and
atomic replacement must be correct. Partial implementations that discover only
the client-facing HTTP port would silently leave worker loopback calls broken.
