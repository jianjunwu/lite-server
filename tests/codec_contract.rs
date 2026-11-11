//! Standalone codec contract suite.
//!
//! Runs the shared parity fixtures through the production codec registry. The
//! harness lives in `lite-server-testkit`, so codec crates and this suite use
//! the same checks; a fixture that no codec claims fails instead of being
//! silently skipped.

use std::path::Path;

use client_protocol::CodecRegistry;
use lite_server_testkit::{load_dir, run_codec_contract};

fn registry() -> CodecRegistry {
    let mut registry = CodecRegistry::new();
    registry.register(Box::new(lite_server::protocol::kserve_codec::KSERVE_CODEC));
    registry.register(Box::new(lite_server::protocol::openai_codec::OPENAI_CODEC));
    registry.register(Box::new(lite_server::protocol::native::NATIVE_CODEC));
    registry
}

#[test]
fn codec_contract_covers_the_parity_fixtures() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("parity")
        .join("fixtures");
    let fixtures = load_dir(directory).expect("parity fixtures");
    let report = run_codec_contract(&fixtures, &registry());

    report.assert_ok();
    assert!(
        report.checked.len() >= 5,
        "expected codec-owned fixtures to be checked, got {:?}",
        report.checked
    );
    assert!(
        report
            .skipped
            .iter()
            .any(|entry| entry.starts_with("stream_tokens:")),
        "worker/transport fixtures must be reported as skipped: {:?}",
        report.skipped
    );
    assert_eq!(
        report.checked.len() + report.skipped.len(),
        fixtures.len(),
        "every fixture is either checked or explicitly skipped"
    );
}
