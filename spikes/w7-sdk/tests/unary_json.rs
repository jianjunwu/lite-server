use lite_server_worker_spike::testkit::echo::EchoBackend;
use lite_server_worker_spike::testkit::fake_core::{FakeCore, Handshake};
use lite_server_worker_spike::testkit::fixture::{Fixture, FixtureRunner};
use lite_server_worker_spike::testkit::scripted::{ScriptedBackend, WithCapabilities};
use lite_server_worker_spike::{BackendError, CapabilitySet, MetricsHandle};

fn fixture() -> Fixture {
    Fixture::load(format!(
        "{}/fixtures/unary_json.json",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}

#[tokio::test]
async fn unary_json_passes_c1_and_c2() {
    let fixture = fixture();
    assert_eq!(fixture.capability_set(), Some(CapabilitySet::UNARY));

    FixtureRunner::run_c1(&fixture, &EchoBackend)
        .await
        .expect("C1");

    let mut core = FakeCore::start(EchoBackend);
    FixtureRunner::run_c2(&fixture, &mut core)
        .await
        .expect("C2");
}

#[test]
fn handshake_advertises_declared_capabilities() {
    let metrics = MetricsHandle::new();
    let handshake = Handshake::v2(&EchoBackend, &metrics);
    assert_eq!(handshake.protocol_version, 2);
    assert_eq!(handshake.capabilities, CapabilitySet::UNARY);
    assert!(handshake.metrics.is_empty());
    assert!(handshake.routes.is_empty());
}

#[tokio::test]
async fn scripted_backend_can_inject_errors() {
    let fixture = fixture();
    let backend = ScriptedBackend::echo().failing_predict(BackendError::internal("boom"));
    let err = FixtureRunner::run_c1(&fixture, &backend).await.unwrap_err();
    assert!(err.contains("backend error"), "unexpected error: {err}");
}

#[test]
fn scripted_backend_selects_capabilities_by_type() {
    // `CAPABILITIES` is an associated const, so variants are marker types: a
    // scripted backend can advertise BATCH without a runtime flag that could
    // contradict the const.
    type BatchOnly = ScriptedBackend<WithCapabilities<{ CapabilitySet::BATCH.bits() }>>;
    let backend = BatchOnly::new();
    let handshake = Handshake::v2(&backend, &MetricsHandle::new());
    assert_eq!(handshake.capabilities, CapabilitySet::BATCH);
}
