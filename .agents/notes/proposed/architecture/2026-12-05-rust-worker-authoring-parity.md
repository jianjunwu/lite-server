# Agent Note: Rust worker authoring parity and parsed model config

Status: proposed

## Problem

The 0.9.0 Rust worker already matches the Python worker on the request
pipeline ([SDK trait surface](../../implemented/architecture/2026-11-10-rust-worker-sdk-trait-surface.md)),
but the *authoring* surface still has gaps a model author hits on day one.
The first gap is model configuration: a Python model reads every key of its
version `config.yaml` through `LitAPI.config` (including custom keys, see
`docs/model-authoring.md` "Custom Parameters"), while a Rust backend only
receives the launch-derived `WorkerConfig` scalar fields plus the raw
`config_path`. Every Rust model that needs a threshold, a label file, or a
feature flag would have to re-read and re-parse YAML itself, with divergent
error behavior and no parity coverage.

The remaining authoring gaps (typed `Response` control, tensor/schema
declarations, batch ergonomics) are follow-up slices and out of scope here.

## Proposal

### Authoring parity goals and non-goals

Goals:

- A Rust backend can do everything a Python `LitAPI` author can do at the
  authoring surface: read the parsed model config, control the response,
  declare tensor metadata, and use the full pipeline. Each slice lands with
  a `tests/parity/worker-parity.toml` row and C4 coverage in
  `tests/worker_parity_e2e.rs`.
- The parity matrix stays the single source of truth; new authoring rows use
  `flag = "NONE"` (they are not handshake capabilities).

Non-goals for this slice:

- `Response`/tensor/schema/batch authoring surfaces (tracked separately).
- Same-`model.py` compatibility, dynamic Python loading, and any change to
  the wire protocol, proto, or pb2.

### Parsed model config injection

The runtime reads and parses the `--config` YAML exactly once, before
backend setup, and exposes a read-only view through the SDK:

- `worker-sdk` gains `ModelConfig`, a cheap-to-clone newtype over
  `Arc<serde_json::Value>` with `get(key)`, `as_value()`, `len()`,
  `is_empty()`. It preserves every custom key verbatim; the SDK does not
  interpret core-owned keys.
- `WorkerConfig` gains a `settings: ModelConfig` field next to the existing
  `config_path` (which is kept). `SetupContext`/`TeardownContext` already
  carry `&WorkerConfig`, so backends and `Callback::before_setup` see the
  parsed view without a new context. The facade re-exports `ModelConfig`.
- The top level must be a YAML mapping; a null/empty document normalizes to
  an empty mapping (Python: `yaml.safe_load(...) or {}`). A top-level
  scalar/sequence is a load error; scalar mapping keys are stringified by the
  YAML-to-JSON projection, never silently dropped.
- No `--config` flag keeps working and yields the empty view. A missing
  file, unreadable file, or invalid YAML fails the launch through the
  existing structured error handshake (one `status: "error"` line, nonzero
  exit, no ready line) — the same path as a setup failure. This is
  deliberately stricter than the Python worker's missing-file `{}` fallback:
  the core always passes a `config.yaml` path for Rust-backend versions, so a
  missing file means a broken launch, and serving with silently empty config
  hides that. Invalid YAML already fails the Python worker as well.
- Parsing happens locally in the worker from the path the core already
  passes; no network access and no extra file locations.

Coverage: SDK unit tests (C0), loader unit tests, startup/protocol contract
tests against the real `echo-worker` binary (C2), and a `custom_config`
parity row whose fixture is exercised end to end in
`tests/worker_parity_e2e.rs` (C4), with both reference models echoing the
same nested string/number/bool/list keys.

## Alternatives considered

**Keep `config_path` only; backends parse YAML themselves.** Rejected: every
model re-implements file I/O and error mapping, behavior diverges across
models, and Python parity (`self.config` just works) is lost.

**Expose `serde_yaml::Value` or a typed config struct.** Rejected: a YAML
type would leak the parser into the SDK and the facade, and a typed struct
cannot preserve arbitrary custom keys. `serde_json::Value` is already the
SDK's dynamic vocabulary (`InboundPayload::Json`).

**Deserialize into `serde_json::Value` inside `WorkerArgs::parse`.**
Rejected: argument parsing must stay pure (no file I/O), and an `ArgsError`
exits before the structured error handshake exists, so the core would see an
opaque crash instead of an actionable setup error.

**Silently fall back to an empty config when the named file is missing, like
Python.** Rejected for the reasons above; the strictness difference is recorded
here and in `docs/rust-worker.md`.

## Acceptance criteria

- `ModelConfig` is exported from `worker-sdk` and the `lite-server-worker`
  facade; `WorkerConfig::settings` is populated before `Backend::setup` runs
  and keeps every custom key.
- Launching without `--config` works; a missing file, invalid YAML, or a
  non-mapping document produces one structured error handshake and a nonzero
  exit, with no ready line and no panic.
- The `custom_config` row exists in `tests/parity/worker-parity.toml` with a
  fixture and C0/C2/C4 coverage; `docs/worker-parity.md` is regenerated by
  `python tools/check_worker_parity.py --write`.
- `docs/rust-worker.md` (and the zh mirror) show reading custom config in
  `setup`; `python tools/verify_agent_notes.py` passes.

## Risks

- **Strictness divergence from Python** (a missing file errors instead of
  `{}`): a model repository that relies on the Python fallback cannot be
  switched to a Rust backend unchanged. Accepted: the core always passes the
  path for Rust versions; the failure is loud and actionable.
- **YAML/JSON conversion edges** (top-level sequences, YAML-only tags such
  as timestamps): they become load errors or string projections rather than
  silently lossy values; the error names the file.
- **Public struct growth**: adding a `WorkerConfig` field breaks downstream
  struct literals that do not use `..Default::default()`. Accepted before
  0.9.0 freezes the SDK surface; in-repo constructors are updated in the
  same change.
