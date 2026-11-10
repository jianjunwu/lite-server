//! Contract-test harness for the worker parity suite.
//!
//! Fixtures are shared JSON documents consumed by the Rust backend contract
//! tests (C1) and the Python parity runner. This crate loads them, applies the
//! declared normalization, and provides a scripted OpenAI backend that returns
//! the fixture's expected typed response.

pub mod fixture;
pub mod scripted;

pub use fixture::{load_dir, load_fixture, Fixture, FixtureError};
pub use scripted::ScriptedOpenAiBackend;
