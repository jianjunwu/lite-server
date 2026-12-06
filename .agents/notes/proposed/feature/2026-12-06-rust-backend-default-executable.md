# Agent Note: Rust backend default executable

Status: proposed

## Problem

A `backend: rust` model version must declare both `backend_manifest` and
`backend_executable` in its `config.yaml`. In practice nearly every Rust model
repository uses the same layout — the worker binary lives at
`bin/<model_name>` (`.exe` on Windows) and the manifest is optional metadata —
so the two keys are boilerplate that every author copies, and a missing or
misnamed key fails the load with a config error instead of doing the obvious
thing. The scaffold/init flow cannot ship a minimal Rust config without
teaching authors two path conventions they rarely want to change.

## Proposal

Step 1 (this change): make both keys optional in the core.

- `backend_executable` defaults to `bin/<model_name>` plus the platform
  executable suffix (`std::env::consts::EXE_SUFFIX`, so `bin/<model_name>.exe`
  on Windows). An explicitly configured value keeps the existing
  relative-path validation (no absolute paths, no `..`); an explicitly EMPTY
  value is still rejected rather than silently defaulted, so a typo'd empty
  key cannot smuggle in the default unnoticed.
- `backend_manifest` becomes optional: when present it is validated and
  passed to the worker as `--manifest` exactly as today; when absent the core
  simply does not emit that CLI argument. The worker-side
  `WorkerConfig.manifest_path` is already `Option<PathBuf>`, so old configs
  and old workers stay compatible in both directions.
- Executable resolution is centralized in the engine
  (`config::default_backend_executable` + a `ModelConfig` resolver) and used
  by all three consumers — repository discovery (`server/scanner.rs`), the
  initial spawn (`worker/lifecycle.rs`), and respawn/recycle
  (`worker/process.rs`) — so the default cannot drift between "discovered"
  and "launched".

Later steps (not in this change): init-template and example updates, docs.

## Alternatives considered

- Auto-scan `bin/` for the newest binary when no executable is configured:
  rejected. Discovery would depend on directory mtimes and silently switch
  binaries when an unrelated artifact lands in `bin/`; an explicit default
  name is deterministic and matches the scaffold layout.
- Keep `backend_manifest` required: rejected. The worker runtime parses
  `--manifest` into an optional field already; requiring the key only guards
  a use case (worker TOML configuration) that most Rust models do not have.
- Resolve the default at each call site: rejected. Three call sites
  (discovery, spawn, respawn) resolving independently is exactly how the
  pre-unification spawn/respawn CWD drift happened; one resolver in the
  engine config is the single source of truth.

## Acceptance criteria

- A `config.yaml` containing only `backend: rust` loads and launches
  `bin/<model_name>` (platform suffix applied) with no `--manifest` argument.
- Explicit `backend_executable` / `backend_manifest` values behave exactly as
  before, including rejection of absolute paths, `..` traversal, and
  explicitly empty values.
- Repository discovery finds a Rust version that relies on the default
  executable and skips one whose default executable is missing.
- Initial spawn and respawn/recycle resolve the identical program path.

## Risks

- A model directory named differently from the binary it ships (e.g. binary
  `echo-worker` in model `echo`) must keep configuring `backend_executable`
  explicitly; the default only covers the conventional layout. This is
  additive — existing explicit configs are unaffected.
- Windows hosts cross-building a repository on Unix (or vice versa) get the
  HOST suffix, not the target's; the suffix follows the platform the server
  runs on, which is also the platform that executes the binary, so this is
  correct by construction.
