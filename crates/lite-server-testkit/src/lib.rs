//! Contract-test harness for the worker parity suite.
//!
//! Fixtures are shared JSON documents consumed by the Rust backend contract
//! tests (C1) and the Python parity runner. This crate loads them, applies the
//! declared normalization, and provides a scripted OpenAI backend that returns
//! the fixture's expected typed response.

pub mod codec_contract;
pub mod fixture;
pub mod scripted;
pub mod test_tracing;
pub mod worker;

pub use codec_contract::{run_codec_contract, ContractReport};
pub use fixture::{load_dir, load_fixture, Fixture, FixtureError};
pub use scripted::ScriptedOpenAiBackend;
pub use worker::{
    stream_chunk, stream_done, stream_error, stream_start, unary_error, unary_json,
    ScriptedHandshake,
};
