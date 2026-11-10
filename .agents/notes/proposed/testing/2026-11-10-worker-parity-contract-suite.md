# Agent Note: Worker parity contract suite

Status: proposed

## Problem

0.9.0 makes full Rust/Python worker method and functionality parity a release
requirement. There is no shared contract suite today:

- the Python worker is tested through server e2e tests and ad-hoc unit tests;
- the Rust worker will be a new runtime with its own tests;
- capability flags can advertise behavior that is not implemented;
- method presence is not semantic parity: output shapes, callback order,
  cancellation, and error mapping can differ while both sides compile;
- the full matrix (2 runtimes × N capabilities × transports) cannot be covered
  by copying e2e tests.

Without a single machine-checked matrix and a layered contract suite, "parity"
becomes a review opinion. The [Rust worker SDK trait
surface](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md) defines
what must be tested; this note defines how it is proven.

## Proposal

### Single source of truth: `worker-parity.toml`

The parity matrix is a checked-in TOML file (for example
`tests/parity/worker-parity.toml`). It is the only source for the parity gate,
the generated docs table, and the capability advertisement checks.

```toml
[[capability]]
id = "unary"
python = "LitAPI.decode_request / predict / encode_response"
rust = "Backend::decode_request / predict / encode_response"
flag = "UNARY"
fixtures = ["unary_json", "unary_raw", "unary_triton_binary"]
levels = ["C0", "C1", "C2", "C3", "C4"]
exceptions = []

[[capability]]
id = "file_changed"
python = "LitAPI.on_file_changed"
rust = "Backend::on_file_changed"
flag = "FILE_CHANGED"
fixtures = ["file_changed_weights", "file_changed_source_restart"]
levels = ["C1", "C3"]
exceptions = ["file_changed_source_reload"]
```

Required row fields: `id`, `python`, `rust`, `flag`, `fixtures`, `levels`,
`exceptions`. `fixtures` must be non-empty and must exist in the fixture
directory; `levels` must be a subset of `C0`-`C4`. The exceptions set is closed:

| Exception | Meaning |
|---|---|
| `file_changed_source_reload` | source changes restart the worker; the test asserts a restart, not in-process code replacement |
| `runtime_dynamic_python_code` | Rust callbacks/routes are compiled and registered at startup; no arbitrary Python code loading |
| `model_py_compat` | same-`model.py` compatibility is not a goal |
| `analyze_tooling` | `analyze`/AST tooling is a separate tool, not a worker capability |

A CI script (`tools/check_worker_parity.py`) validates:

- every Python method/feature in the reference surface has exactly one row;
- every row has at least one fixture and one test at each listed level;
- every fixture ID exists and is referenced;
- every exception is in the closed table;
- no `#[ignore]`/`@pytest.mark.skip` test is missing a matching matrix exception;
- the generated docs table is current.

### Fixtures

Fixtures are shared JSON documents with a `kind` discriminator. They are
consumed by the Rust testkit and the Python parity runner.

```json
{
  "id": "unary_json",
  "kind": "http",
  "capability": "UNARY",
  "request": {
    "method": "POST",
    "path": "/v2/models/echo/infer",
    "headers": {"content-type": "application/json"},
    "body": {"input": 21}
  },
  "expect": {
    "status": 200,
    "headers": {"content-type": "application/json"},
    "body": {"output": 42}
  },
  "normalize": ["request_id", "created", "trace_id", "worker_id"]
}
```

Kinds:

- `http` — unary/SSE/WS/gRPC-style request and expected wire response.
- `stream` — ordered frames plus a terminal frame `{"kind": "done"}`,
  `{"kind": "error"}`, or `{"kind": "cancelled"}`.
- `bidi` — ordered open/chunk/close frames and expected output frames.
- `worker` — a worker-protocol request/response pair for C1/C2 (no HTTP).
  An `http` fixture may also be consumed at C1/C2 through its worker projection
  (decoded body and headers); a dedicated `worker` fixture is needed only when
  the request cannot be derived from the HTTP shape (for example, protocol-level
  retry/cancel frames).
- `lifecycle` — setup/warmup/teardown/respawn/file-change actions and expected
  observable state.
- `metrics` — expected metric names/types and value assertions (ranges or exact).
- `route` — route request/response and, when needed, `ServerProxy` calls.
- `callback` — an event log of callback invocations and early-return/error
  behavior.

Fixtures are model-agnostic. The reference model used by C4 is implemented once
in Python (`ParityLitAPI`) and once in Rust (`ParityBackend`) with the same
fixture IDs and deterministic behavior:

- `unary_json` / `unary_raw` / `unary_triton_binary` — echo/transform.
- `batch_echo` — batch/unbatch with per-item contexts.
- `stream_tokens` — ordered chunks and terminal frame.
- `bidi_echo` — open/chunk/close.
- `decoupled_count` — 1:N push and close.
- `continuous_echo` — prefill/step/has_finished.
- `route_echo` — route declaration, path/query/body, `ctx.server`.
- `callback_audit` — data/lifecycle callback order and early return.
- `metrics_counter` — custom metric and accelerator reading.
- `error_status` — typed error to status/code/header/media type.
- `file_changed_weights` — weight/config hot-swap.
- `file_changed_source_restart` — source change restarts (exception).

### Contract levels

| Level | Scope | Runs | Speed |
|---|---|---|---|
| **C0** | SDK unit: types, serialization, error mapping, capability flags, callback chain order, sender cancellation | Rust unit tests / Python unit tests | fast |
| **C1** | Backend contract: call `Backend` methods directly with a scripted backend; no core, no ZMQ | Rust `lite-server-testkit` | fast |
| **C2** | Worker protocol: fake core over an in-process channel/ZMQ; handshake, frames, retries/cancel | Rust testkit + Python worker harness | fast |
| **C3** | Server e2e: real core + worker; HTTP/gRPC; serial | `cargo test -- --test-threads=1`, pytest | slower |
| **C4** | Python/Rust parity: same fixture model in both runtimes; normalized wire comparison | parity runner; nightly/release | slowest |

C3 and C4 boot real processes/ports, so they follow the repository's
`#[serial]` / `--test-threads=1` rules. C0-C2 must not bind ports or spawn the
Python interpreter.

### Harness components

- `lite-server-testkit::ScriptedBackend<B>` — configurable `Backend`
  implementation for capability/error/callback tests.
- `lite-server-testkit::FakeCore` — speaks the worker-side ZMQ/protobuf
  protocol; sends handshake, unary/batch/stream/bidi/decoupled frames, and
  asserts the worker's replies. No HTTP server.
- `lite-server-testkit::FixtureRunner` — loads a fixture, drives C1/C2, and
  normalizes the result.
- `lite-server-testkit::ParityRunner` — boots a Python worker and a Rust worker
  for the same fixture model, drives C3/C4, and compares normalized outputs.
- `lite-server-testkit::Normalizer` — applies the fixture's `normalize` list:
  request IDs, timestamps, worker IDs, ports, trace IDs, and known
  non-deterministic fields; logs are excluded; stable bodies and SSE frames are
  compared byte-for-byte.
- `python/tests/parity/` — `ParityLitAPI`, fixture loader, and the same
  normalization rules; it must not maintain a second expected-output table.

`FakeCore` is the Rust counterpart of the existing Python mock-worker pattern:
it tests the runtime/protocol boundary without a real model or GPU.

### Capability truth tests

For every `flag` in the matrix:

1. **Positive:** the reference backend advertises the flag and the fixture
   exercises the advertised path; the handshake capability set must contain it.
2. **Negative:** a backend that does not advertise the flag returns
   `BackendError::unsupported` → `501`/`UNIMPLEMENTED`, never a hang or 500.
3. **Config:** a config that requires the capability (for example
   `continuous_batching: true`) fails the load when the backend does not
   advertise it.
4. **Handshake:** the capability set, metric specs, and route declarations in
   the handshake match the fixture expectations.

### Parity comparison

C4 compares observable wire behavior, not internal types:

- HTTP status, headers (allowlisted), body JSON/bytes.
- SSE/WS/h2/gRPC frame sequence and terminal frame.
- Error envelope and status mapping.
- Metric names/types and bounded value assertions.
- Callback/event order from the fixture log.
- Lifecycle outcomes (ready/degraded/restart).

Python and Rust may use different internal types (`dict` vs struct, `None` vs
`Option`); the fixture asserts the wire projection. Normalization must be
declared per fixture; a field that is not normalized must match exactly.

### CI and release gate

| Job | Trigger | Contents |
|---|---|---|
| `worker-contract-fast` | every PR touching worker/protocol/core | C0 + C1 |
| `worker-protocol` | every PR touching worker/protocol | C2 |
| `worker-e2e` | PRs touching core/worker/protocol, release branch | C3, serial |
| `worker-parity` | nightly + release branch | C4, serial |
| `worker-parity-matrix` | every PR | `tools/check_worker_parity.py`, docs freshness, no ignored tests without an exception |

W20 is green when:

- the matrix is complete and machine-checked;
- C0-C4 pass for every row;
- every advertised capability has positive and negative truth tests;
- no test is skipped/ignored without a matrix exception;
- the generated parity table is current;
- the release branch records the exceptions (the only accepted behavioral one
  is `file_changed_source_reload`).

### Diagnostics

A failure prints the fixture ID, capability, request, expected/actual
normalized output, handshake, worker runtime (Python/Rust), and the worker
stderr/log tail. C4 failures attach both runtimes' outputs. The fixture ID is
the stable reference for bug reports and documentation.

## Alternatives considered

**Existing e2e tests only.** Rejected: they are server-centric, slow, and
serial; they cannot isolate backend-contract failures or prove capability truth
without booting the full stack for every case.

**Rust unit tests only.** Rejected: they prove the Rust implementation against
itself, not parity with Python.

**Differential fuzzing only.** Rejected as the primary gate: fuzzing finds
divergences but does not define the expected method/feature matrix or provide
stable diagnostics. Fuzzing remains a supplement for parsers and error edges.

**Record/replay Python outputs as goldens only.** Rejected as the primary gate:
goldens prove wire snapshots, not runtime semantics (cancellation, callbacks,
lifecycle). They are useful inside C4 for stable bodies and frames.

**One giant integration test.** Rejected: no isolation, poor diagnostics, and
one failure hides the rest of the matrix.

**Nightly-only parity.** Rejected: parity regressions would land during the
day. C0-C2 run on every PR; C3/C4 are release gates and nightly.

**A prose parity table only.** Rejected: it drifts. The TOML matrix is
machine-checked and generates the docs table.

## Acceptance criteria

- `worker-parity.toml` exists, validates, and covers every Python
  method/feature in the trait-surface mapping table.
- Every row has fixtures and tests at its declared levels; every fixture ID
  exists and is referenced.
- C0 and C1 run on every PR; C2 runs on worker/protocol PRs; C3 runs on
  core/worker/protocol PRs; C4 runs nightly and as a release gate.
- Capability truth tests exist for every flag, including negative and
  config-required cases.
- C4 compares normalized wire output for the Python and Rust parity models,
  including unary, batch, stream, bidi, decoupled, continuous, routes,
  callbacks, metrics, errors, lifecycle, and file change.
- The only behavioral exception is `file_changed_source_reload` (restart-only).
  `runtime_dynamic_python_code`, `model_py_compat`, and `analyze_tooling` are
  documented boundaries, not worker capabilities.
- No `#[ignore]`/skip is allowed without a matrix exception.
- The generated parity docs table is current; `tools/check_worker_parity.py`
  passes in CI.
- Failure output includes the fixture ID, capability, normalized diff, handshake,
  and both runtimes' logs for C4.

## Risks

- **Flakiness and nondeterminism.** Real ports, worker startup, and timing can
  flake. Mitigation: C0-C2 use no ports; C3/C4 are serial and use deterministic
  synchronization, not sleeps; fixtures normalize only declared fields.
- **CI cost.** C4 boots two runtimes for many fixtures. Mitigation: run C4
  nightly/release, shard fixtures, and keep the fast contract levels in PR CI.
- **Fixture drift.** Python and Rust fixture models can diverge. Mitigation:
  one fixture ID and one expected output; the same loader and normalizer on both
  sides; C4 is the only owner of expected wire data.
- **Normalization hides bugs.** Over-normalizing can mask a real divergence.
  Mitigation: normalization is per fixture and reviewed; every normalized field
  has a reason; stable fields compare exactly.
- **Matrix maintenance.** A new method/feature can land without a row.
  Mitigation: `check_worker_parity.py` compares against the reference surface;
  CI fails on an unmapped surface.
- **Exception creep.** A failing behavior can be "temporarily" excepted.
  Mitigation: the exception set is closed; adding one requires a note update and
  release decision; W20 reports the exception count.
- **Python/Rust model equivalence.** The two parity models can accidentally test
  different semantics. Mitigation: one fixture spec, one expected output, and a
  review checklist for each new fixture.
- **Port/global-state conflicts.** C3/C4 boot real servers and share ports.
  Mitigation: `#[serial]`/`--test-threads=1`, unique temp dirs, no parallel
  agents on the same test target.
- **Capability const lies.** A backend can advertise a flag without behavior.
  Mitigation: positive/negative truth tests and the handshake assertion.
