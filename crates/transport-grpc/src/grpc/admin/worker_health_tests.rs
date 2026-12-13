//! ModelHealth worker-state parity tests (split out of `admin.rs` to keep the
//! file-size ratchet green).

use super::pb;
use super::tests::{build_admin_service, two_version_registry};
use super::Admin;
use crate::registry::types::{WorkerInfo, WorkerStatus};
use tonic::Request;

/// A worker whose process exited (Stopped, not ejected) must be reported
/// unhealthy, matching the HTTP model-health predicate.
#[tokio::test]
async fn model_health_reports_stopped_worker_unhealthy() {
    let reg = two_version_registry("mhstopped_m");
    reg.set_workers(
        "mhstopped_m",
        "1",
        vec![
            WorkerInfo {
                worker_id: 0.into(),
                device: "cpu:0".to_string(),
                endpoint: "ipc:///tmp/w0.sock".to_string(),
                pid: Some(1000),
                status: WorkerStatus::Ready,
                capacity: None,
            },
            WorkerInfo {
                worker_id: 1.into(),
                device: "cpu:0".to_string(),
                endpoint: "ipc:///tmp/w1.sock".to_string(),
                pid: Some(1001),
                status: WorkerStatus::Stopped,
                capacity: None,
            },
        ],
    )
    .unwrap();
    let svc = build_admin_service(reg);
    let resp = svc
        .model_health(Request::new(pb::ModelHealthRequest {
            model_name: "mhstopped_m".to_string(),
            version: Some("1".to_string()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.total_workers, 2);
    assert_eq!(
        resp.healthy_workers, 1,
        "a Stopped worker must not be reported healthy: {resp:?}"
    );
    assert!(!resp.workers[1].ejected, "stopped, not ejected");
    assert!(!resp.workers[1].healthy);
    assert!(resp.workers[0].healthy);
}

#[tokio::test]
async fn model_health_unknown_version_is_not_found() {
    let reg = two_version_registry("mh404_m");
    let svc = build_admin_service(reg);
    let err = svc
        .model_health(Request::new(pb::ModelHealthRequest {
            model_name: "mh404_m".to_string(),
            version: Some("9".to_string()),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
}
