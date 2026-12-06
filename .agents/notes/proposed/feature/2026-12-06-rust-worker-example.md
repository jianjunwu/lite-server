# Agent Note: Runnable Rust worker example

Status: proposed

## Problem

The Rust worker SDK, runtime, public facade, authoring guide, and project
scaffolder are implemented, but the examples directory has no runnable native
Rust backend. Readers cannot compare a complete Rust model project with the
Python examples or verify the public facade through the normal core process.

## Proposal

Add `examples/29_rust_worker` as a small unary backend that reads a multiplier
from model config and returns `input * multiplier`. Keep it as a standalone
Cargo workspace with a path dependency on the public `lite-server-worker`
facade, install the executable under the model version directory, and leave it
outside the default `run_all.py` sweep because it requires a Rust toolchain
and a release build.

## Alternatives considered

Adding the example to the root workspace would violate the crate placement
contract and couple example dependencies to the repository lockfile. Using the
project scaffold's content-addressed deploy flow would rewrite a tracked model
config on every build; a fixed executable name with atomic replacement keeps
the example checkout stable.

## Acceptance criteria

- The example builds through the public facade without internal-crate imports.
- A real lite-server process loads `rust_echo` and returns `42` for input `21`.
- Invalid requests and integer overflow become structured 400 responses.
- Build products remain ignored and the default example runner is unchanged.

## Risks

The standalone workspace resolves dependencies independently of the root
lockfile, and its path dependency must change to a published version once the
facade is released.
