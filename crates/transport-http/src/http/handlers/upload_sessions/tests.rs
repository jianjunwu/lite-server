use super::*;
use crate::config::Config;
use crate::inference_queue::InferenceQueue;
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use std::sync::atomic::AtomicBool;
use tower::ServiceExt;

/// Completed/deleted sessions must not accumulate per-session lock entries:
/// the map is swept once it crosses the prune threshold, and released keys
/// are then dropped instead of pinning every historical staging path.
#[tokio::test]
async fn test_complete_locks_stay_bounded_across_sessions() {
    let base = unique_tmp("lockprune");
    for i in 0..(COMPLETE_LOCK_PRUNE_THRESHOLD * 3) {
        drop(complete_lock(&base.join(format!("s{i}"))));
    }
    let len = complete_locks().len();
    assert!(
        len <= COMPLETE_LOCK_PRUNE_THRESHOLD * 2,
        "released session locks accumulated: {len} entries"
    );
}

/// While one request holds the per-session lock, another lookup for the same
/// session must get the SAME `Arc` (not a fresh one that could enter the
/// critical section concurrently). After release the entry is replaced.
#[tokio::test]
async fn test_complete_lock_same_arc_while_held_then_fresh_after_release() {
    let staging = unique_tmp("locksame").join("session");
    let first = complete_lock(&staging);
    let guard = first.clone().lock_owned().await;
    let while_held = complete_lock(&staging);
    assert!(
        Arc::ptr_eq(&first, &while_held),
        "a second lookup must reuse the held session lock"
    );
    let weak_before = Arc::downgrade(&first);
    drop(while_held);
    drop(first);
    drop(guard);
    assert!(
        weak_before.upgrade().is_none(),
        "the released lock must have no strong owners"
    );

    let fresh = complete_lock(&staging);
    let stored = complete_locks()
        .get(&staging)
        .and_then(|weak| weak.upgrade())
        .expect("the fresh lock must be installed in the map");
    assert!(Arc::ptr_eq(&fresh, &stored));
}

/// A sweep must never drop an entry whose lock is still held.
#[tokio::test]
async fn test_complete_lock_prune_keeps_held_entry() {
    let staging = unique_tmp("lockheld").join("session");
    let held = complete_lock(&staging);
    let guard = held.clone().lock_owned().await;
    for i in 0..(COMPLETE_LOCK_PRUNE_THRESHOLD * 2) {
        drop(complete_lock(
            &unique_tmp(&format!("lockdead{i}")).join("session"),
        ));
    }
    drop(guard);
    let again = complete_lock(&staging);
    assert!(
        Arc::ptr_eq(&held, &again),
        "a held lock must survive the prune sweep"
    );
}

fn test_app_state_with_config(repo_path: std::path::PathBuf, config: Config) -> Arc<AppState> {
    let registry = Arc::new(ModelRegistry::new());
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
    let worker_manager = Arc::new(WorkerManager::new(
        registry.clone(),
        repo_path.clone(),
        inference_queue.clone(),
        "warn".to_string(),
        callback_runner.clone(),
    ));
    Arc::new(AppState::new(
        registry,
        worker_manager,
        inference_queue,
        config,
        repo_path,
        callback_runner,
        Arc::new(AtomicBool::new(false)),
        Arc::new(crate::rate_limit::RateLimiter::default()),
    ))
}

fn test_app_state(repo_path: std::path::PathBuf) -> Arc<AppState> {
    test_app_state_with_config(repo_path, Config::default())
}

fn test_router(state: Arc<AppState>) -> Router {
    Router::new()
            .route(
                "/v2/repository/models/{model_name}/versions/{version}/upload-sessions",
                axum::routing::post(create_upload_session),
            )
            .route(
                "/v2/repository/models/{model_name}/versions/{version}/upload-sessions/{session_id}",
                axum::routing::get(get_upload_session).delete(delete_upload_session),
            )
            .route(
                "/v2/repository/models/{model_name}/versions/{version}/upload-sessions/{session_id}/complete",
                axum::routing::post(complete_upload_session),
            )
            .route(
                "/v2/repository/models/{model_name}/versions/{version}/upload-sessions/{session_id}/files/{file_index}/chunks/{chunk_index}",
                axum::routing::put(put_session_chunk),
            )
            // Delete-version endpoint, for delete↔complete serialization tests.
            .route(
                "/v2/models/{model_name}/versions/{version}",
                axum::routing::delete(crate::http::handlers::admin::delete_version_handler),
            )
            .with_state(state)
}

fn unique_tmp(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "lite-server-ups-{}-{}-{}",
        tag,
        std::process::id(),
        uuid::Uuid::new_v4()
    ))
}

fn json_req(method: &str, uri: &str, body: Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap()
}

async fn body_json(response: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

/// init a session, returning its id.
async fn init_session(app: &Router, model: &str, version: &str, files: Value) -> String {
    let response = app
        .clone()
        .oneshot(json_req(
            "POST",
            &format!(
                "/v2/repository/models/{}/versions/{}/upload-sessions",
                model, version
            ),
            json!({ "files": files }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    body_json(response).await["session_id"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn put_chunk(
    app: &Router,
    model: &str,
    version: &str,
    sid: &str,
    fi: usize,
    ci: u64,
    data: Vec<u8>,
) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!(
                    "/v2/repository/models/{}/versions/{}/upload-sessions/{}/files/{}/chunks/{}",
                    model, version, sid, fi, ci
                ))
                .header("content-type", "application/octet-stream")
                .body(Body::from(data))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn get_session(app: &Router, model: &str, version: &str, sid: &str) -> Value {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v2/repository/models/{}/versions/{}/upload-sessions/{}",
                    model, version, sid
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    body_json(response).await
}

async fn complete(app: &Router, model: &str, version: &str, sid: &str) -> axum::response::Response {
    complete_force(app, model, version, sid, false).await
}

async fn complete_force(
    app: &Router,
    model: &str,
    version: &str,
    sid: &str,
    force: bool,
) -> axum::response::Response {
    app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/v2/repository/models/{}/versions/{}/upload-sessions/{}/complete?load=false&force={}",
                        model, version, sid, force
                    ))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
}

// ===== init =====

#[tokio::test]
async fn test_init_returns_session_id_and_chunk_size() {
    let tmp = unique_tmp("init");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    let response = app
        .oneshot(json_req(
            "POST",
            "/v2/repository/models/mymodel/versions/1/upload-sessions",
            json!({ "files": [{ "name": "model.py", "size": 100 }] }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let body = body_json(response).await;
    assert!(body["session_id"].as_str().unwrap().len() >= 32);
    assert_eq!(body["chunk_size"].as_u64().unwrap(), default_chunk_size());

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_init_rejects_bad_file_sets() {
    let tmp = unique_tmp("initbad");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let uri = "/v2/repository/models/mymodel/versions/1/upload-sessions";

    for files in [
        json!([]),
        json!([{ "name": ".hidden", "size": 1 }]),
        json!([{ "name": "a.lma", "size": 1 }, { "name": "b.lma", "size": 1 }]),
    ] {
        let response = app
            .clone()
            .oneshot(json_req("POST", uri, json!({ "files": files })))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "file set must be rejected: {files}"
        );
    }

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_init_rejects_declared_size_over_cap() {
    let tmp = unique_tmp("initcap");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let mut config = Config::default();
    config.server.max_upload_bytes = Some(100);
    let app = test_router(test_app_state_with_config(tmp.clone(), config));

    let response = app
        .oneshot(json_req(
            "POST",
            "/v2/repository/models/mymodel/versions/1/upload-sessions",
            json!({ "files": [{ "name": "weights.bin", "size": 101 }] }),
        ))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::PAYLOAD_TOO_LARGE,
        "the cap must reject at declaration time, not after bytes landed"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== chunk PUT + GET bitmap =====

#[tokio::test]
async fn test_chunk_bitmap_tracks_out_of_order_puts() {
    let tmp = unique_tmp("bitmap");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    // 3 chunks of 64 (192 bytes).
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 192 }]),
    )
    .await;

    put_chunk(&app, "mymodel", "1", &sid, 0, 2, vec![b'c'; 64]).await;
    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'a'; 64]).await;

    let session = get_session(&app, "mymodel", "1", &sid).await;
    assert_eq!(
        session["files"][0]["received_chunks"],
        json!([0, 2]),
        "bitmap must reflect exactly the landed chunks"
    );
    assert_eq!(session["files"][0]["complete"], false);

    put_chunk(&app, "mymodel", "1", &sid, 0, 1, vec![b'b'; 64]).await;
    let session = get_session(&app, "mymodel", "1", &sid).await;
    assert_eq!(session["files"][0]["received_chunks"], json!([0, 1, 2]));
    assert_eq!(session["files"][0]["complete"], true);

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_chunk_put_enforces_exact_length_and_bounds() {
    let tmp = unique_tmp("strict");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 192 }]),
    )
    .await;

    // Non-final chunk with a short body → 400.
    let response = put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'a'; 10]).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    // Out-of-range chunk index → 400.
    let response = put_chunk(&app, "mymodel", "1", &sid, 0, 3, vec![b'a'; 64]).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    // Out-of-range file index → 400.
    let response = put_chunk(&app, "mymodel", "1", &sid, 9, 0, vec![b'a'; 64]).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    // Nothing partial may be counted after the failures.
    let session = get_session(&app, "mymodel", "1", &sid).await;
    assert_eq!(session["files"][0]["received_chunks"], json!([]));

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_chunk_put_is_idempotent() {
    let tmp = unique_tmp("idem");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;

    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'x'; 64]).await;
    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'y'; 64]).await;
    let session = get_session(&app, "mymodel", "1", &sid).await;
    assert_eq!(session["files"][0]["received_chunks"], json!([0]));

    // The last write wins.
    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(response.status(), StatusCode::OK);
    let content = tokio::fs::read(tmp.join("mymodel").join("1").join("w.bin"))
        .await
        .unwrap();
    assert_eq!(content, vec![b'y'; 64]);

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// A body delivered in many small frames, so two concurrent PUTs of the
/// same chunk index interleave at the write level (a single-piece body
/// tends to land whole and hide the race).
fn piecewise_body(data: Vec<u8>) -> Body {
    let frames: Vec<Result<axum::body::Bytes, std::io::Error>> = data
        .into_iter()
        .map(|b| Ok(axum::body::Bytes::from(vec![b])))
        .collect();
    Body::from_stream(futures::stream::iter(frames))
}

async fn put_chunk_body(
    app: &Router,
    model: &str,
    version: &str,
    sid: &str,
    fi: usize,
    ci: u64,
    body: Body,
) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!(
                    "/v2/repository/models/{}/versions/{}/upload-sessions/{}/files/{}/chunks/{}",
                    model, version, sid, fi, ci
                ))
                .header("content-type", "application/octet-stream")
                .body(body)
                .unwrap(),
        )
        .await
        .unwrap()
}

/// Two concurrent PUTs of the SAME chunk index must leave one client's
/// chunk, never a byte-level mixture of both: without the per-session
/// lock they both `File::create` (truncate) and write the same inode,
/// and an interleaved pair produces a torn file of exactly the expected
/// length — which every downstream length check accepts.
#[tokio::test]
async fn test_concurrent_same_chunk_puts_never_commit_a_mixture() {
    let tmp = unique_tmp("race");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;

    let first = vec![b'A'; 64];
    let second = vec![b'B'; 64];
    let (r1, r2) = tokio::join!(
        put_chunk_body(
            &app,
            "mymodel",
            "1",
            &sid,
            0,
            0,
            piecewise_body(first.clone())
        ),
        put_chunk_body(
            &app,
            "mymodel",
            "1",
            &sid,
            0,
            0,
            piecewise_body(second.clone())
        ),
    );
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r2.status(), StatusCode::OK);

    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(response.status(), StatusCode::OK);
    let content = tokio::fs::read(tmp.join("mymodel").join("1").join("w.bin"))
        .await
        .unwrap();
    assert!(
        content == first || content == second,
        "the committed chunk must be one of the two bodies, not a mixture \
             (got {} A-bytes and {} B-bytes)",
        content.iter().filter(|b| **b == b'A').count(),
        content.iter().filter(|b| **b == b'B').count()
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// The per-session lock must not be held across the request body read: a
/// client that stalls mid-chunk must not block other chunk PUTs — let
/// alone `complete`/`delete` — for the same session.
#[tokio::test]
async fn test_stalled_chunk_body_does_not_block_other_session_requests() {
    let tmp = unique_tmp("stall");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    // Two chunks of 64 (the default test chunk_size).
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 128 }]),
    )
    .await;

    // Chunk 0 upload whose body delivers one frame, then stalls until the
    // test releases it — a slow client mid-chunk.
    let (tx, rx) = futures::channel::mpsc::unbounded::<Result<axum::body::Bytes, std::io::Error>>();
    let app_slow = app.clone();
    let sid_slow = sid.clone();
    let slow_put = tokio::spawn(async move {
        app_slow
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(format!(
                            "/v2/repository/models/mymodel/versions/1/upload-sessions/{}/files/0/chunks/0",
                            sid_slow
                        ))
                        .header("content-type", "application/octet-stream")
                        .body(Body::from_stream(rx))
                        .unwrap(),
                )
                .await
    });
    tx.unbounded_send(Ok(axum::body::Bytes::from(vec![b'A'; 32])))
        .unwrap();
    // Give the server time to enter the body read.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // While chunk 0's body is stalled, chunk 1 (another chunk of the same
    // session) must still be accepted.
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        put_chunk_body(
            &app,
            "mymodel",
            "1",
            &sid,
            0,
            1,
            piecewise_body(vec![b'B'; 64]),
        ),
    )
    .await
    .expect("concurrent chunk PUT must not wait on a stalled body read");
    assert_eq!(resp.status(), StatusCode::OK);

    // Release the stalled body: the remaining 32 bytes complete chunk 0.
    tx.unbounded_send(Ok(axum::body::Bytes::from(vec![b'A'; 32])))
        .unwrap();
    drop(tx);
    let resp = tokio::time::timeout(std::time::Duration::from_secs(3), slow_put)
        .await
        .expect("stalled PUT completes once its body finishes");
    assert_eq!(resp.unwrap().unwrap().status(), StatusCode::OK);

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// `complete` must not trust the bitmap alone: a chunk file can carry the
/// right name and the wrong length (racing PUTs truncating each other's
/// inode, an interrupted rename). Two torn chunks whose lengths happen to
/// add up to the declared size used to assemble and commit silently.
#[tokio::test]
async fn test_complete_rejects_torn_chunks_that_sum_to_the_declared_size() {
    let tmp = unique_tmp("torn");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 128 }]),
    )
    .await;

    // Torn chunk files: 32 + 96 = 128 = the declared size, so the
    // whole-file check in assemble_file cannot see the damage.
    let chunks = tmp
        .join(format!(".tmp-upload-{}", sid))
        .join(".chunks")
        .join("0");
    tokio::fs::create_dir_all(&chunks).await.unwrap();
    tokio::fs::write(chunks.join("0"), vec![b'A'; 32])
        .await
        .unwrap();
    tokio::fs::write(chunks.join("1"), vec![b'B'; 96])
        .await
        .unwrap();

    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "a torn chunk set must be rejected"
    );
    assert!(
        !tmp.join("mymodel").join("1").join("w.bin").exists(),
        "nothing may be committed from torn chunks"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== complete =====

#[tokio::test]
async fn test_complete_assembles_chunks_and_commits() {
    let tmp = unique_tmp("complete");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    let payload: Vec<u8> = (0..200u32).map(|i| (i % 251) as u8).collect();
    let sha = format!("{:x}", sha2::Sha256::digest(&payload));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "weights.bin", "size": payload.len(), "sha256": sha }]),
    )
    .await;

    // 200 bytes = 3 full chunks of 64 + a 8-byte tail; upload out of order.
    let chunks: Vec<&[u8]> = payload.chunks(64).collect();
    assert_eq!(chunks.len(), 4);
    for (ci, data) in chunks.iter().enumerate().rev() {
        let response = put_chunk(&app, "mymodel", "1", &sid, 0, ci as u64, data.to_vec()).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = body_json(response).await;
    assert_eq!(body["success"], true);
    assert_eq!(body["version"], "1");

    let committed = tokio::fs::read(tmp.join("mymodel").join("1").join("weights.bin"))
        .await
        .unwrap();
    assert_eq!(
        committed, payload,
        "assembled bytes must equal the source file"
    );

    // Staging is gone after a successful complete.
    let mut found_staging = false;
    let mut entries = tokio::fs::read_dir(&tmp).await.unwrap();
    while let Ok(Some(entry)) = entries.next_entry().await {
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(".tmp-upload-")
        {
            found_staging = true;
        }
    }
    assert!(!found_staging, "staging must be removed after complete");

    // Session internals (.chunks/, session.json) are upload state, not
    // model content — they must never be committed into the model dir.
    assert!(
        !tmp.join("mymodel").join(".chunks").exists(),
        "chunk state must not land in the model directory"
    );
    assert!(
        !tmp.join("mymodel").join("session.json").exists(),
        "session meta must not land in the model directory"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_complete_with_missing_chunks_is_409() {
    let tmp = unique_tmp("missing");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 128 }]),
    )
    .await;

    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'a'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    // The session stays resumable.
    let session = get_session(&app, "mymodel", "1", &sid).await;
    assert_eq!(session["state"], "uploading");

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_complete_hash_mismatch_keeps_session_retryable() {
    let tmp = unique_tmp("hash");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let bogus = "0".repeat(64);
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64, "sha256": bogus }]),
    )
    .await;

    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'a'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "a sha256 mismatch must reject the complete"
    );

    // The session rolls back to uploading — chunks can be fixed and the
    // complete retried (staging preserved).
    let session = get_session(&app, "mymodel", "1", &sid).await;
    assert_eq!(session["state"], "uploading");
    assert_eq!(session["files"][0]["received_chunks"], json!([0]));

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// On a finalize failure the assembled output files must not linger
/// next to .chunks/ (up to 2x the model size would stay pinned); the
/// chunks themselves are kept for the retry.
#[tokio::test]
async fn test_complete_finalize_failure_removes_assembled_files() {
    let tmp = unique_tmp("asmresidue");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    // Land version 1 via a first session.
    let sid1 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid1, 0, 0, vec![b'a'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid1).await;
    assert_eq!(response.status(), StatusCode::OK);

    // A second session assembles fine but finalize rejects the commit
    // (existing version, no force) — the assembled output must go.
    let sid2 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid2, 0, 0, vec![b'b'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid2).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let staging = tmp.join(format!(".tmp-upload-{}", sid2));
    assert!(
        staging.join(".chunks").join("0").join("0").exists(),
        "chunks are kept for the retry"
    );
    assert!(
        !staging.join(".assembled").exists(),
        "the assembled output must be removed on finalize failure"
    );
    let session = get_session(&app, "mymodel", "1", &sid2).await;
    assert_eq!(session["state"], "uploading", "session stays retryable");

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// A failed staging removal after a successful complete must not wedge
/// the session in Completing: the terminal Completed state is
/// persisted BEFORE the removal attempt, and the upload still reports
/// success (the staging reaper sweeps the residue).
#[cfg(unix)]
#[tokio::test]
async fn test_complete_staging_removal_failure_persists_completed_state() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = unique_tmp("wedge");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'a'; 64]).await;

    // Make the chunk-tree removal fail: a read-only subdir blocks
    // unlinking its entries. session.json is removed AFTER the chunk
    // tree (remove_completed_staging), so it survives deterministically.
    let staging = tmp.join(format!(".tmp-upload-{}", sid));
    let chunk_sub = staging.join(".chunks").join("0");
    tokio::fs::set_permissions(&chunk_sub, std::fs::Permissions::from_mode(0o555))
        .await
        .unwrap();

    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a staging-removal failure must not fail the committed upload"
    );
    // The version content committed fine.
    assert!(tmp.join("mymodel").join("1").join("w.bin").exists());
    // The residue carries the terminal state, not a wedging Completing.
    assert!(
        staging.exists(),
        "the failed removal leaves the staging dir"
    );
    let session = get_session(&app, "mymodel", "1", &sid).await;
    assert_eq!(
        session["state"], "completed",
        "the terminal state must be persisted before the removal attempt"
    );

    // Restore perms so teardown can remove the fixture.
    tokio::fs::set_permissions(&chunk_sub, std::fs::Permissions::from_mode(0o755))
        .await
        .unwrap();
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_complete_multi_file_raw_and_swap_replace() {
    let tmp = unique_tmp("multi");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([
            { "name": "model.py", "size": 64 },
            { "name": "config.yaml", "size": 64 },
        ]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'p'; 64]).await;
    put_chunk(&app, "mymodel", "1", &sid, 1, 0, vec![b'c'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(tmp.join("mymodel").join("1").join("model.py").exists());
    assert!(tmp.join("mymodel").join("1").join("config.yaml").exists());

    // A second session for the same version replaces the dir wholesale
    // (swap semantics inherited from finalize_upload) — only with
    // explicit force; without it the complete would 409.
    let sid2 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "model.py", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid2, 0, 0, vec![b'n'; 64]).await;
    let response = complete_force(&app, "mymodel", "1", &sid2, true).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        !tmp.join("mymodel").join("1").join("config.yaml").exists(),
        "re-upload must replace the version directory wholesale"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== delete =====

#[tokio::test]
async fn test_complete_existing_version_without_force_is_409_and_retryable_with_force() {
    let tmp = unique_tmp("ovr409");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    // Land version 1 via a first session.
    let sid1 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid1, 0, 0, vec![b'a'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid1).await;
    assert_eq!(response.status(), StatusCode::OK);

    // A second session for the same version: complete without force must
    // refuse to clobber the committed content...
    let sid2 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid2, 0, 0, vec![b'b'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid2).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // ...the on-disk bytes are untouched...
    let committed = tokio::fs::read(tmp.join("mymodel").join("1").join("w.bin"))
        .await
        .unwrap();
    assert_eq!(committed, vec![b'a'; 64]);

    // ...and the rejected session stays resumable: retry with force.
    let session = get_session(&app, "mymodel", "1", &sid2).await;
    assert_eq!(session["state"], "uploading");
    let response = complete_force(&app, "mymodel", "1", &sid2, true).await;
    assert_eq!(response.status(), StatusCode::OK);
    let committed = tokio::fs::read(tmp.join("mymodel").join("1").join("w.bin"))
        .await
        .unwrap();
    assert_eq!(
        committed,
        vec![b'b'; 64],
        "force retry must swap the new content in"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_complete_concurrent_same_version_exactly_one_succeeds() {
    let tmp = unique_tmp("race409");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    let sid1 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid1, 0, 0, vec![b'a'; 64]).await;
    let sid2 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid2, 0, 0, vec![b'b'; 64]).await;

    let (r1, r2) = tokio::join!(
        complete(&app, "mymodel", "1", &sid1),
        complete(&app, "mymodel", "1", &sid2)
    );
    let mut statuses = [r1.status(), r2.status()];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::OK, StatusCode::CONFLICT],
        "the version op lock must serialize the commits: one winner, one 409"
    );

    // Whichever won, the landed bytes are one session's exact content —
    // never a mix.
    let committed = tokio::fs::read(tmp.join("mymodel").join("1").join("w.bin"))
        .await
        .unwrap();
    assert!(
        committed == vec![b'a'; 64] || committed == vec![b'b'; 64],
        "committed content must be exactly one session's payload"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_delete_and_complete_serialize_to_a_defined_outcome() {
    let tmp = unique_tmp("delrace");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));

    // Land version 1, then stage a second session fully.
    let sid1 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid1, 0, 0, vec![b'a'; 64]).await;
    let response = complete(&app, "mymodel", "1", &sid1).await;
    assert_eq!(response.status(), StatusCode::OK);
    let sid2 = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid2, 0, 0, vec![b'b'; 64]).await;

    // Race the delete against the second complete (force: the version
    // may still exist when the complete wins the lock).
    let app2 = app.clone();
    let delete = async move {
        app2.oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/v2/models/mymodel/versions/1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
    };
    let (rd, rc) = tokio::join!(delete, complete_force(&app, "mymodel", "1", &sid2, true));
    assert_eq!(
        rd.status(),
        StatusCode::OK,
        "delete must not error under the lock"
    );
    assert_eq!(
        rc.status(),
        StatusCode::OK,
        "complete must not error under the lock"
    );

    // Two defined outcomes: delete won (dir gone) or complete won (dir
    // holds exactly the new content). Anything else is a mixed state.
    let dir = tmp.join("mymodel").join("1");
    if dir.exists() {
        let committed = tokio::fs::read(dir.join("w.bin")).await.unwrap();
        assert_eq!(
            committed,
            vec![b'b'; 64],
            "complete won: exact new content, no mix"
        );
    }

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// A delete racing a chunk PUT must leave no orphan staging dir
/// without session.json: either the session is fully gone, or it is
/// intact (PUT won before the delete's removal).
#[tokio::test]
async fn test_delete_and_put_chunk_leave_no_orphan_staging() {
    let tmp = unique_tmp("delput");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;

    let app2 = app.clone();
    let sid2 = sid.clone();
    let delete = async move {
        app2.oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!(
                    "/v2/repository/models/mymodel/versions/1/upload-sessions/{}",
                    sid2
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
    };
    let (rd, rp) = tokio::join!(
        delete,
        put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'a'; 64])
    );
    assert_eq!(rd.status(), StatusCode::OK);

    let staging = tmp.join(format!(".tmp-upload-{}", sid));
    if staging.exists() {
        assert!(
            staging.join("session.json").exists(),
            "no orphan staging dir without session.json (put status: {})",
            rp.status()
        );
    }

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_delete_session_removes_staging() {
    let tmp = unique_tmp("delete");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;
    put_chunk(&app, "mymodel", "1", &sid, 0, 0, vec![b'a'; 64]).await;

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!(
                    "/v2/repository/models/mymodel/versions/1/upload-sessions/{}",
                    sid
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let mut found_staging = false;
    let mut entries = tokio::fs::read_dir(&tmp).await.unwrap();
    while let Ok(Some(entry)) = entries.next_entry().await {
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(".tmp-upload-")
        {
            found_staging = true;
        }
    }
    assert!(!found_staging);

    // The session is gone for good.
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v2/repository/models/mymodel/versions/1/upload-sessions/{}",
                    sid
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== cross-checks =====

#[tokio::test]
async fn test_session_bound_to_model_and_version() {
    let tmp = unique_tmp("bound");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let sid = init_session(
        &app,
        "mymodel",
        "1",
        json!([{ "name": "w.bin", "size": 64 }]),
    )
    .await;

    // Same sid under a different version must not resolve.
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v2/repository/models/mymodel/versions/2/upload-sessions/{}",
                    sid
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn test_active_session_cap() {
    let tmp = unique_tmp("cap");
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let app = test_router(test_app_state(tmp.clone()));
    let uri = "/v2/repository/models/mymodel/versions/1/upload-sessions";

    for _ in 0..MAX_ACTIVE_SESSIONS {
        let response = app
            .clone()
            .oneshot(json_req(
                "POST",
                uri,
                json!({ "files": [{ "name": "w.bin", "size": 1 }] }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    let response = app
        .oneshot(json_req(
            "POST",
            uri,
            json!({ "files": [{ "name": "w.bin", "size": 1 }] }),
        ))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::CONFLICT,
        "the 9th concurrent session must be refused"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
