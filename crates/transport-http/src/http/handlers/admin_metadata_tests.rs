// Tests for the handshake-metadata projection on the KServe model-metadata
// endpoints, moved out of admin.rs to keep it under the size ratchet.
// Compiled inside `mod model_metadata_tests` via include!.
use super::*;

fn declared() -> crate::domain::WorkerMetadata {
    crate::domain::WorkerMetadata {
        inputs: vec![crate::domain::TensorMetadata {
            name: "input".to_string(),
            datatype: "FP32".to_string(),
            shape: vec![-1, 4],
        }],
        outputs: vec![crate::domain::TensorMetadata {
            name: "output".to_string(),
            datatype: "FP32".to_string(),
            shape: vec![-1, 1],
        }],
    }
}

#[tokio::test]
async fn model_metadata_returns_empty_tensors_when_undeclared() {
    let state = super::audit_tests::test_state("meta_none");
    let Json(body) = model_metadata_impl(&state, "meta_none").await.unwrap();
    assert_eq!(body["inputs"], json!([]));
    assert_eq!(body["outputs"], json!([]));
}

#[tokio::test]
async fn model_metadata_projects_handshake_tensors() {
    let state = super::audit_tests::test_state("meta_decl");
    // Both versions declare: with no active version the impl falls back to
    // an arbitrary listed version, so the assertion must not depend on order.
    state
        .registry
        .record_worker_metadata("meta_decl", "1", declared());
    state
        .registry
        .record_worker_metadata("meta_decl", "2", declared());
    let Json(body) = model_metadata_impl(&state, "meta_decl").await.unwrap();
    assert_eq!(
        body["inputs"],
        json!([{"name": "input", "datatype": "FP32", "shape": [-1, 4]}])
    );
    assert_eq!(
        body["outputs"],
        json!([{"name": "output", "datatype": "FP32", "shape": [-1, 1]}])
    );
    // The KServe tensor shape carries exactly name/datatype/shape.
    assert_eq!(body["inputs"][0].as_object().unwrap().len(), 3);
}

#[tokio::test]
async fn model_metadata_version_handler_returns_declared_tensors() {
    let state = super::audit_tests::test_state("meta_ver");
    state
        .registry
        .record_worker_metadata("meta_ver", "1", declared());
    state
        .registry
        .record_worker_metadata("meta_ver", "2", declared());
    let Json(body) = model_metadata_version_handler(
        State(state),
        Path(("meta_ver".to_string(), "1".to_string())),
    )
    .await
    .unwrap();
    assert_eq!(body["inputs"][0]["name"], "input");
    assert_eq!(body["outputs"][0]["name"], "output");
}

#[tokio::test]
async fn model_metadata_version_handler_follows_the_requested_version() {
    let state = super::audit_tests::test_state("meta_req_ver");
    state.registry.mark_ready("meta_req_ver", "1").unwrap();
    state.registry.mark_ready("meta_req_ver", "2").unwrap();
    assert!(state
        .registry
        .activate_version("meta_req_ver", "2")
        .unwrap());
    let mut standby = declared();
    standby.inputs[0].name = "standby_input".to_string();
    state
        .registry
        .record_worker_metadata("meta_req_ver", "1", standby);
    state
        .registry
        .record_worker_metadata("meta_req_ver", "2", declared());
    let Json(body) = model_metadata_version_handler(
        State(state),
        Path(("meta_req_ver".to_string(), "1".to_string())),
    )
    .await
    .unwrap();
    // The requested (inactive) version's own declaration wins over the
    // active version's.
    assert_eq!(body["inputs"][0]["name"], "standby_input");
    assert_eq!(body["outputs"][0]["name"], "output");
    // The full versions list is preserved regardless of the request.
    let mut versions: Vec<String> = body["versions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    versions.sort();
    assert_eq!(versions, vec!["1".to_string(), "2".to_string()]);
}

#[tokio::test]
async fn model_metadata_prefers_the_active_versions_declaration() {
    let state = super::audit_tests::test_state("meta_active");
    state.registry.mark_ready("meta_active", "1").unwrap();
    state.registry.mark_ready("meta_active", "2").unwrap();
    assert!(state.registry.activate_version("meta_active", "2").unwrap());
    let mut other = declared();
    other.inputs[0].name = "standby_input".to_string();
    state
        .registry
        .record_worker_metadata("meta_active", "1", other);
    state
        .registry
        .record_worker_metadata("meta_active", "2", declared());
    let Json(body) = model_metadata_impl(&state, "meta_active").await.unwrap();
    assert_eq!(body["inputs"][0]["name"], "input");
}
