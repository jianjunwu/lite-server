# Agent Note: Runnable Rust worker example

Status: implemented

## Problem

The Rust worker SDK, runtime, public facade, authoring guide, and project
scaffolder were implemented, but the examples directory had no runnable native
Rust backend. Readers could not compare a complete Rust model project with the
Python examples or verify the public facade through the normal core process.

## Decision

`examples/29_rust_worker` provides a unary `rust_echo` backend built only on the
public `lite-server-worker` facade. Its `setup` reads a custom `multiplier`
from model config, its pipeline validates an integer `input`, multiplies with
overflow protection, and returns `{"output": input * multiplier}`. The example
is a standalone Cargo workspace with a local path dependency on
`facades/lite-server-worker`, so it works while the 0.9.0 release candidate is
unpublished without becoming a root workspace member.

The `Makefile` installs a fixed executable name under the model version's
`bin/` through a temporary sibling and rename. This keeps the tracked model
config stable and avoids exposing readers to a partial binary. The example is
documented as manually run and is not part of `examples/run_all.py`, because
the default sweep must remain usable from an installed wheel without a Rust
toolchain or a release build.

## Alternatives considered

**Root workspace membership** was rejected because the repository's workspace
gate limits internal crates to `crates/` and public facades to `facades/`; the
example is neither and should resolve its own dependency set.

**The init template's content-addressed deploy flow** was rejected for this
tracked example because it rewrites `config.yaml` with a machine-dependent hash
on every build. User projects should still use that flow for safe hot reload;
the example README points to `lite-server init --template rust` for it.

**Default `run_all.py` inclusion** was rejected because every listed example
runs unconditionally, and adding this one would make cargo and a full release
build mandatory for wheel-only users.

## Consequences

The example gives Rust worker authors a complete, small project that exercises
the same core process and wire path as Python workers. Its standalone workspace
resolves dependencies independently of the root lockfile, and the path
dependency should become a published version requirement when the facade is
released.

## Verification

The example passes `cargo fmt --check`, `cargo clippy --all-targets -- -D
warnings`, and five focused unit tests. A real lite-server process loaded the
compiled worker and returned `42` for input `21`; the default multiplier is `1`,
so this result also proves that `setup` loaded the configured value `2`.
Malformed input and i64 overflow both returned HTTP 400. Repository workspace,
file-size, comment-language, and Agent Note gates pass, and generated binaries
remain ignored.
