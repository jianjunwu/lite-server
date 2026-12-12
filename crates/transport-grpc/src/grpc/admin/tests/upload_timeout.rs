//! UploadModel receive-timeout regressions.

use super::*;
use crate::proto::liteserver as pb;
use crate::registry::ModelRegistry;
use bytes::Bytes;
use std::sync::Arc;
use tokio_stream::wrappers::ReceiverStream;

/// A client that opens an UploadModel stream and sends nothing must not
/// pin the staging guard / concurrency permit forever: the first receive
/// is bounded by the configured body timeout.
#[tokio::test]
async fn upload_model_first_receive_times_out_on_silent_client() {
    let repo = unique_repo("upload-timeout-first");
    let mut config = config_with_repo(&repo);
    config.server.request_body_timeout_secs = 0.2;
    let (port, shutdown_tx, _handle) =
        spawn_admin_grpc_server_with_repo(Arc::new(ModelRegistry::new()), repo.clone(), config)
            .await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut client = connect_admin(port).await;

    // Keep the sender alive so the request body stays open but empty.
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::UploadModelRequest>(1);
    let started = std::time::Instant::now();
    let status = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        client.upload_model(ReceiverStream::new(rx)),
    )
    .await
    .expect("the server must answer instead of hanging")
    .expect_err("a silent upload stream must be reclaimed");
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(3),
        "receive bound must fire promptly; took {:?}",
        started.elapsed()
    );

    drop(tx);
    let _ = shutdown_tx.send(());
    let _ = tokio::fs::remove_dir_all(&repo).await;
}

/// The receive bound also covers the post-metadata loop: a client that
/// sends the metadata message and then stalls must not pin the staged
/// file / staging guard until the connection dies.
#[tokio::test]
async fn upload_model_midstream_receive_times_out_on_stall() {
    let repo = unique_repo("upload-timeout-mid");
    let mut config = config_with_repo(&repo);
    config.server.request_body_timeout_secs = 0.2;
    let (port, shutdown_tx, _handle) =
        spawn_admin_grpc_server_with_repo(Arc::new(ModelRegistry::new()), repo.clone(), config)
            .await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut client = connect_admin(port).await;

    let (tx, rx) = tokio::sync::mpsc::channel::<pb::UploadModelRequest>(1);
    tx.send(pb::UploadModelRequest {
        model_name: "stalled".to_string(),
        version: Some("1".to_string()),
        load: Some(false),
        force: None,
        file_name: String::new(),
        data: Bytes::new(),
    })
    .await
    .expect("queue metadata");
    let status = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        client.upload_model(ReceiverStream::new(rx)),
    )
    .await
    .expect("the server must answer instead of hanging")
    .expect_err("a stalled upload stream must be reclaimed");
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");

    drop(tx);
    let _ = shutdown_tx.send(());
    let _ = tokio::fs::remove_dir_all(&repo).await;
}
