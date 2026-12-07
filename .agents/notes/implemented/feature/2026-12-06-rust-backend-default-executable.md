# Agent Note: Rust backend default executable

Status: implemented

## Problem

A `backend: rust` model version previously had to declare both
`backend_manifest` and `backend_executable`. The manifest was only passed
through to the worker and had no required consumer, while most fixed-name
deployments can use one deterministic executable convention. Requiring both
keys made the minimal Rust model configuration harder to explain than the
Python equivalent.

## Decision

- `backend_executable` is optional and defaults to `bin/<model_name>` plus the
  host executable suffix (`std::env::consts::EXE_SUFFIX`). An explicit value
  remains supported for content-addressed deployment and custom binary names.
  Configured paths retain the relative-path and no-`..` confinement checks;
  explicitly empty values are rejected.
- `backend_manifest` is optional. The core forwards `--manifest` only when it
  is configured, while `WorkerConfig.manifest_path` keeps its existing
  optional public shape.
- `config::default_backend_executable` and the `ModelConfig` resolver live in
  `config/support.rs`. Repository discovery, load-time executable validation,
  initial spawn, and respawn/recycle all use the same resolution rule. The
  load-time path also checks a manifest only when one was configured.
- The Rust example uses only `backend: rust` and deploys `bin/rust_echo`. The
  init scaffold no longer generates `worker.toml`; its content-addressed
  deploy flow still writes an explicit `backend_executable` because hashed
  names intentionally differ from the default.
- Rust init `*.tmpl` sources are included in non-editable wheels. The previous
  include list omitted them, so an installed CLI could not generate a Rust
  project even though source-tree tests passed.

## Alternatives considered

- Auto-scan `bin/` for the newest binary: rejected because old artifacts make
  mtime-based selection nondeterministic and can silently launch the wrong
  worker.
- Require `backend_manifest`: rejected because the runtime already treats its
  path as optional and no required consumer reads the file.
- Resolve defaults independently in discovery, loading, and spawning: rejected
  because those paths must agree on the exact program. The first end-to-end
  run demonstrated why load-time validation belongs in the same rule.
- Remove explicit `backend_executable` support: rejected because
  content-addressed hot reload and custom binary names still need it.

## Consequences

Existing explicit configurations remain valid. A fixed-name model can omit
both fields and launch `bin/<model_name>[.exe]`; changing a running fixed-name
binary still requires a worker/server restart. Content-addressed hot reload
continues to use an explicit executable path.

The default follows the host that launches the worker, not a cross-compilation
target. Model names and binary names that differ require an explicit override.

## Verification

- Engine unit tests: 1131 passed, 2 ignored; focused lifecycle tests: 56
  passed; repository scanner tests: 7 passed.
- The default-path Rust smoke test failed before the load-time fix and then
  passed; the full real-core smoke suite, including parent-death reaping,
  finished 2/2.
- Installed-core example verification loads a config containing only
  `backend: rust`, returns `{"output": 42}` for input `21`, rejects malformed
  input with HTTP 400, and shows no `--manifest` in worker argv.
- Installed-wheel Rust template generation succeeds without `worker.toml`;
  focused generator/deploy/CLI tests finished 129/129. A packaging regression
  test failed before adding `python/**/*.tmpl` and passed afterward.
- Focused Clippy with warnings denied, rustfmt, architecture, workspace,
  file-size, and comment-language gates pass.
