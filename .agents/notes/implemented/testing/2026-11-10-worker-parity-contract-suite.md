# Agent Note: Worker parity contract suite

Status: implemented

## Problem

0.9.0 makes full Rust/Python worker method and functionality parity a release
requirement. There was no shared contract suite:

- the Python worker is tested through server e2e tests and ad-hoc unit tests;
- the Rust worker is a new runtime with its own tests;
- capability flags can advertise behavior that is not implemented;
- method presence is not semantic parity: output shapes, callback order,
  cancellation, and error mapping can differ while both sides compile;
- the full matrix (2 runtimes × N capabilities × transports) cannot be covered
  by copying e2e tests.

Without a single machine-checked matrix and a layered contract suite, "parity"
becomes a review opinion. The [Rust worker SDK trait
surface](../../implemented/architecture/2026-11-10-rust-worker-sdk-trait-surface.md)
defines what must be tested; this note defines how it is proven.

## Decision

### Single source of truth: `worker-parity.toml`

The parity matrix is checked in at
[`tests/parity/worker-parity.toml`](../../../../tests/parity/worker-parity.toml).
It is the only source for the parity gate, the generated docs table, and the
capability advertisement checks.

```toml
[[capability]]
id = "unary"
python = "LitAPI.decode_request / predict / encode_response"
rust = "Backend::decode_request / predict / encode_response"
flag = "UNARY"
fixtures = ["unary_json", "unary_raw"]
levels = ["C0", "C1", "C2", "C3", "C4"]
exceptions = []

[[capability]]
id = "file_changed"
python = "LitAPI.on_file_changed"
rust = "Backend::on_file_changed"
flag = "FILE_CHANGED"
fixtures = ["file_changed_weights", "file_changed_source_restart"]
levels = ["C0", "C1", "C3", "C4"]
exceptions = ["file_changed_source_reload"]
```

Required row fields: `id`, `python`, `rust`, `flag`, `fixtures`, `levels`,
`exceptions`. `fixtures` must be non-empty and must exist in the fixture
directory; `levels` must be a subset of `C0`-`C4`. The exception set is closed
in `tools/check_worker_parity.py`:

| Exception | Meaning |
|---|---|
| `file_changed_source_reload` | source changes restart the worker; the test asserts a restart, not in-process code replacement |
| `runtime_dynamic_python_code` | Rust callbacks/routes are compiled and registered at startup; no arbitrary Python code loading |
| `model_py_compat` | same-`model.py` compatibility is not a goal |
| `analyze_tooling` | `analyze`/AST tooling is a separate tool, not a worker capability |

The contract rows cover unary, batch, stream, bidi, decoupled, continuous
batching, custom routes, callbacks, custom and accelerator metrics, file change,
lifecycle, sequence/tracing, the native/KServe/OpenAI surfaces, and the OpenAI
chat, stream, tools, structured-outputs, logprobs, completions, and embeddings
paths. `protocol_native`, `protocol_kserve`, and `protocol_openai` stop at C3
because the protocol surface is owned by the core and has no per-runtime wire.

### Gate script

[`tools/check_worker_parity.py`](../../../../tools/check_worker_parity.py)
validates:

- every row has the required fields, a known flag, and declared levels;
- every row has at least one fixture; every fixture exists and is referenced;
- the exception set is closed;
- every fixture's `kind` and `capability` are known;
- the reference capability surface is fully mapped;
- no `#[ignore]`/`pytest.mark.skip` in the worker/parity surface lacks a
  matching matrix exception;
- the generated docs table matches the matrix.

The `worker-parity` job in `.github/workflows/checks.yml` runs the script on
every PR. `cargo test -- --test-threads=1` in `build-wheels.yml` runs the serial
C2-C4 suites on Linux and macOS.

### Fixtures

Fixtures are shared JSON documents under `tests/parity/fixtures` with a `kind`
discriminator: `http`, `stream`, `bidi`, `worker`, `lifecycle`, `metrics`,
`route`, and `callback`. The same documents are read by
`testkit` (`load_dir`, `load_fixture`, `Fixture`) and by
[`python/tests/test_parity_contract.py`](../../../../python/tests/test_parity_contract.py);
neither side keeps a second expected-output table.

The C4 reference model is written once in Python and once in Rust with the same
deterministic behavior: `unary_json`, `unary_raw`, batch echo, ordered stream
tokens, bidi open/chunk/close, decoupled push, continuous prefill/step,
`route_echo`, `callback_audit`, `metrics_counter`, `error_status`,
`file_changed_weights`, and `file_changed_source_restart`.

### Error matrix (0.9.0)

The Rust and Python error classes are pinned to one closed table at
`tests/parity/error-mapping.json` (the [name-parity
note](../../implemented/architecture/2026-12-07-worker-authoring-name-parity.md)).
A Rust unit test and a Python test load the same JSON and assert each
constructor/exception's status, `error_type`, and code; the parity gate
validates its required-id set and extends the generated docs table. The C4
fixture set adds an `error_matrix` case (driven by an `error` selector in the
reference models), so 404/503/501 wire types are compared over the real wire,
not only at the unit level. The matrix rows' Rust names were also aligned to
the Python surface (`stream_predict`, `bidi_stream`, `CBSequence`,
`ResponseSender`, `RouteDef`, …) in the same release.

### Contract levels

| Level | Scope | Where |
|---|---|---|
| **C0** | SDK unit: types, serialization, error mapping, capability bits, callback chain order | `lite-server-worker-protocol` and `lite-server-worker` unit tests |
| **C1** | Backend/codec contract: scripted backend and shared fixtures; no core, no ZMQ | `testkit`, `crates/worker-runtime/src/runtime/pipeline.rs`, `crates/codec-openai` |
| **C2** | Worker protocol: fake core over ZMQ; handshake, typed unary, stream, bidi, graceful stop | `crates/worker-runtime/tests/worker_protocol_contract.rs` |
| **C3** | Server e2e: real core + one worker runtime; HTTP/gRPC; serial | `tests/rust_worker_e2e.rs`, `tests/integration_test.rs` |
| **C4** | Python/Rust parity: one core, both runtimes, normalized wire comparison | `tests/worker_parity_e2e.rs` |

C3 and C4 boot real processes and ports, so they are `#[serial]` and run with
`--test-threads=1`. C0-C2 bind no ports and spawn no Python interpreter.

### C4 coverage

`tests/worker_parity_e2e.rs` boots one core with paired `py_*`/`rust_*` models
and compares normalized wire output (stripping `id`, `created`, and `model`)
for:

- native unary, batch, SSE stream, and decoupled streams;
- continuous batching and sequence/header propagation;
- custom routes and the error envelope;
- callback event order and headers;
- custom and accelerator metrics (gRPC `Metrics`);
- lifecycle state, weight-file hot swap, and source-change restart;
- OpenAI chat unary/stream, tools, structured outputs, logprobs, completions,
  and embeddings;
- gRPC batch and `application/x-lite-bidi` h2 sessions.

### Capability truth

C2 asserts the handshake capability set against the reference worker. The
runtime gates typed operations on the registered adapter and maps unsupported
paths to `BackendError::unsupported` (`501`/`UNIMPLEMENTED`); a backend that
does not advertise an operation never receives it. Config-required paths (for
example continuous batching) reject a backend without the capability. The
OpenAI conformance test asserts `501` for an unadvertised tools path.

### Diagnostics

A failure names the fixture/capability and the worker runtime (Python/Rust); C4
attaches both runtimes' normalized outputs. The fixture ID is the stable
reference for bug reports and documentation.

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
day. C0-C2 run on every PR; C3/C4 run in the serial Rust test job.

**A prose parity table only.** Rejected: it drifts. The TOML matrix is
machine-checked and generates the docs table.

## Consequences

Parity is now a machine-checked property rather than a review opinion. The
matrix, fixtures, and generated table
([`docs/worker-parity.md`](../../../../docs/worker-parity.md)) move together, and CI
fails when a capability is unmapped, a fixture is orphaned, an exception is
added outside the closed set, or a test is skipped without an exception.

The suite costs CI wall-clock: C3/C4 boot real cores and workers and must run
serially, and C4 copies the reference binary set into its temp repository. It
buys isolation by level: a codec regression fails C1 without ports, a protocol
regression fails C2 without HTTP, and a semantic divergence fails C4 with both
runtimes' wire output attached.

The matrix records tested levels rather than promising all five for every row:
the three protocol rows stop at C3 because there is no runtime-specific wire to
compare, and bidi/decoupled/continuous start at C1 because their unit surface is
the runtime pipeline. A new capability must add a row, a fixture, and a test at
each claimed level; the gate script rejects an unmapped reference surface.

The only behavioral exception remains `file_changed_source_reload`: a Python
source change restarts the worker, so the test asserts setup runs again rather
than in-process code replacement. The other three exceptions document
boundaries, not missing work.

## Verification

- `python tools/check_worker_parity.py`
- `python tools/check_worker_parity.py --write` (docs freshness)
- `cargo test --test worker_parity_e2e -- --test-threads=1`
- `cargo test -p lite-server-worker --test worker_protocol_contract -- --test-threads=1`
- `uv run pytest python/tests/test_parity_contract.py`
- CI jobs `worker-parity` (matrix + docs) and the serial Rust test job
  (C2-C4)
