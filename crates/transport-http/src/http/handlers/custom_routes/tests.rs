use super::matching::{match_route, param_name, parse_route_tail, RouteMatch};
use super::response::{build_route_stream_http_response, first_route_reply, RouteReply};
use super::*;
use crate::worker::protocol::RouteDecl;
use tokio::sync::mpsc;

fn stream_start_frame(sid: &str) -> pb::StreamResponse {
    pb::StreamResponse {
        stream_id: sid.to_string(),
        payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
            status_code: 200,
            media_type: "text/event-stream".to_string(),
            headers: HashMap::new(),
        })),
    }
}

/// Race regression: the whole start→chunks→done sequence lands before
/// the HTTP task is scheduled. The actor freed the unary slot on stream
/// done (sender dropped) AND frames are buffered — both select arms are
/// ready. Buffered frames must always win; Unary(None) here becomes a
/// spurious WorkerCrashed 500 (previously seen on CI).
#[tokio::test]
async fn first_route_reply_prefers_buffered_frames_over_closed_unary() {
    for _ in 0..20 {
        let (unary_tx, unary_rx) = tokio::sync::oneshot::channel::<pb::Response>();
        let (chunk_tx, mut chunk_rx) = mpsc::channel(4);
        chunk_tx.send(stream_start_frame("s")).await.unwrap();
        drop(chunk_tx); // whole sequence delivered, channel closed
        drop(unary_tx); // actor freed the unary slot on stream done
        match first_route_reply(unary_rx, &mut chunk_rx).await {
            RouteReply::Stream(_) => {}
            RouteReply::Unary(_) => {
                panic!("buffered stream frames must win over the closed unary slot")
            }
        }
    }
}

/// Unary reply path: delivering it frees the unused stream route,
/// closing the chunk channel with no frames sent. The unary reply must
/// be returned, not treated as a stream failure.
#[tokio::test]
async fn first_route_reply_falls_back_to_unary_when_no_frames() {
    let (unary_tx, unary_rx) = tokio::sync::oneshot::channel::<pb::Response>();
    let (chunk_tx, mut chunk_rx) = mpsc::channel::<pb::StreamResponse>(1);
    drop(chunk_tx);
    unary_tx.send(pb::Response::default()).unwrap();
    match first_route_reply(unary_rx, &mut chunk_rx).await {
        RouteReply::Unary(Some(_)) => {}
        _ => panic!("expected the unary reply"),
    }
}

#[test]
fn test_param_name() {
    assert_eq!(param_name("{id}"), Some("id"));
    assert_eq!(param_name(":id"), Some("id"));
    assert_eq!(param_name("{oid}"), Some("oid"));
    assert_eq!(param_name("pets"), None);
    assert_eq!(param_name("status"), None);
    assert_eq!(param_name("{}"), None); // empty name → literal
    assert_eq!(param_name(":"), None);
}

#[test]
fn test_parse_route_tail_bare() {
    assert_eq!(parse_route_tail("status"), (None, "status".to_string()));
    assert_eq!(parse_route_tail("pets/123"), (None, "pets/123".to_string()));
    assert_eq!(parse_route_tail("/status"), (None, "status".to_string())); // leading slash tolerated
}

#[test]
fn test_parse_route_tail_versioned() {
    assert_eq!(
        parse_route_tail("versions/v2/status"),
        (Some("v2".to_string()), "status".to_string())
    );
    assert_eq!(
        parse_route_tail("versions/v2/pets/123"),
        (Some("v2".to_string()), "pets/123".to_string())
    );
    // versions/<v> with nothing after → empty route tail (will 404)
    assert_eq!(
        parse_route_tail("versions/v2"),
        (Some("v2".to_string()), "".to_string())
    );
}

fn decl(route: &str, methods: &[&str]) -> RouteDecl {
    RouteDecl {
        route: route.to_string(),
        methods: methods.iter().map(|m| m.to_string()).collect(),
    }
}

#[test]
fn test_match_route_literal_hit() {
    let routes = vec![decl("/status", &["GET"])];
    match match_route(&routes, "status", "GET") {
        RouteMatch::Hit {
            pattern,
            path_params,
        } => {
            assert_eq!(pattern, "/status");
            assert!(path_params.is_empty());
        }
        other => panic!("expected Hit, got {:?}", other),
    }
}

#[test]
fn test_match_route_path_params() {
    let routes = vec![decl("/pets/{id}", &["GET"])];
    match match_route(&routes, "pets/123", "GET") {
        RouteMatch::Hit {
            pattern,
            path_params,
        } => {
            assert_eq!(pattern, "/pets/{id}");
            assert_eq!(path_params.get("id"), Some(&"123".to_string()));
        }
        other => panic!("expected Hit, got {:?}", other),
    }
}

#[test]
fn test_match_route_colon_params() {
    // :param syntax is also accepted (lenient)
    let routes = vec![decl("/pets/:id", &["GET"])];
    assert!(matches!(
        match_route(&routes, "pets/9", "GET"),
        RouteMatch::Hit { .. }
    ));
}

#[test]
fn test_match_route_method_not_allowed() {
    let routes = vec![decl("/status", &["GET"])];
    // pattern matches, method does not → 405 (not 404)
    assert!(matches!(
        match_route(&routes, "status", "POST"),
        RouteMatch::MethodNotAllowed
    ));
}

#[test]
fn test_match_route_not_found() {
    let routes = vec![decl("/status", &["GET"])];
    assert!(matches!(
        match_route(&routes, "nope", "GET"),
        RouteMatch::NotFound
    ));
    // wrong segment count
    assert!(matches!(
        match_route(&routes, "status/extra", "GET"),
        RouteMatch::NotFound
    ));
}

#[test]
fn test_match_route_multi_params_and_methods() {
    let routes = vec![decl("/a/{x}/b/{y}", &["GET", "POST"])];
    match match_route(&routes, "a/1/b/2", "POST") {
        RouteMatch::Hit { path_params, .. } => {
            assert_eq!(path_params.get("x"), Some(&"1".to_string()));
            assert_eq!(path_params.get("y"), Some(&"2".to_string()));
        }
        other => panic!("expected Hit, got {:?}", other),
    }
}

// ===== Per-model policies on custom routes =====

fn make_state() -> std::sync::Arc<AppState> {
    let cb = std::sync::Arc::new(crate::callback::CallbackRunner::new());
    let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
    let queue = std::sync::Arc::new(crate::inference_queue::InferenceQueue::new());
    let wm = std::sync::Arc::new(crate::worker::WorkerManager::new(
        registry.clone(),
        std::path::PathBuf::new(),
        queue.clone(),
        "warn".to_string(),
        cb.clone(),
    ));
    std::sync::Arc::new(AppState::new(
        registry,
        wm,
        queue,
        crate::config::Config::default(),
        std::path::PathBuf::new(),
        cb,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        std::sync::Arc::new(crate::rate_limit::RateLimiter::default()),
    ))
}

/// Register a ready model version declaring @route GET /status plus the
/// given policies.
async fn policy_route_state(
    model: &str,
    policies: crate::config::ModelPolicies,
) -> std::sync::Arc<AppState> {
    let state = make_state();
    state
        .registry
        .register(
            model,
            "1",
            crate::config::ModelConfig::default(),
            crate::registry::types::ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.set_policies(model, "1", Some(policies));
    state.registry.mark_ready(model, "1").unwrap();
    state.registry.activate_version(model, "1").unwrap();
    state
        .worker_manager
        .upsert_routes(
            model,
            "1",
            vec![RouteDecl {
                route: "/status".to_string(),
                methods: vec!["GET".to_string()],
            }],
        )
        .await;
    state
}

fn auth_policy() -> crate::config::ModelPolicies {
    crate::config::ModelPolicies {
        auth: Some(crate::config::AuthPolicy {
            header: "x-api-key".to_string(),
            keys: vec!["sk-route".to_string()],
        }),
        ..Default::default()
    }
}

/// A model declaring policies.auth must not serve its custom routes
/// unauthenticated — the dispatch path previously skipped enforce_auth.
#[tokio::test]
async fn custom_route_enforces_model_auth_policy() {
    let model = "cr_auth";
    let state = policy_route_state(model, auth_policy()).await;

    // Missing key → 401.
    let err = resolve_custom_route(
        &state,
        model,
        "status",
        &axum::http::Method::GET,
        &HeaderMap::new(),
        "127.0.0.1",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, AppError::Unauthorized(_)),
        "missing key must be 401, got {err:?}"
    );

    // Wrong key → 401.
    let mut h = HeaderMap::new();
    h.insert("x-api-key", "wrong".parse().unwrap());
    let err = resolve_custom_route(
        &state,
        model,
        "status",
        &axum::http::Method::GET,
        &h,
        "127.0.0.1",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, AppError::Unauthorized(_)),
        "wrong key must be 401, got {err:?}"
    );

    // Correct key → matched.
    let mut h = HeaderMap::new();
    h.insert("x-api-key", "sk-route".parse().unwrap());
    let resolved = resolve_custom_route(
        &state,
        model,
        "status",
        &axum::http::Method::GET,
        &h,
        "127.0.0.1",
    )
    .await
    .expect("valid key must pass");
    assert_eq!(resolved.route_pattern, "/status");
}

/// Auth runs BEFORE route matching — an unauthenticated probe must get 401
/// even for a tail that does not exist (404/405 must not be distinguishable
/// without credentials).
#[tokio::test]
async fn custom_route_auth_runs_before_route_match() {
    let model = "cr_auth_order";
    let state = policy_route_state(model, auth_policy()).await;

    let err = resolve_custom_route(
        &state,
        model,
        "no-such-route",
        &axum::http::Method::GET,
        &HeaderMap::new(),
        "127.0.0.1",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, AppError::Unauthorized(_)),
        "unknown tail without key must be 401, got {err:?}"
    );

    // Authenticated: the same tail is the usual 404.
    let mut h = HeaderMap::new();
    h.insert("x-api-key", "sk-route".parse().unwrap());
    let err = resolve_custom_route(
        &state,
        model,
        "no-such-route",
        &axum::http::Method::GET,
        &h,
        "127.0.0.1",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, AppError::RouteNotFound),
        "unknown tail with key must be 404, got {err:?}"
    );
}

/// A model declaring policies.rate_limit must throttle custom-route calls
/// too — the dispatch path previously skipped enforce_rate_limit.
#[tokio::test]
async fn custom_route_enforces_model_rate_limit() {
    let model = "cr_rl";
    let state = policy_route_state(
        model,
        crate::config::ModelPolicies {
            rate_limit: Some(crate::config::RateLimitPolicy {
                requests_per_minute: 1.0,
                key: "route".to_string(),
                burst: Some(1.0),
            }),
            ..Default::default()
        },
    )
    .await;

    resolve_custom_route(
        &state,
        model,
        "status",
        &axum::http::Method::GET,
        &HeaderMap::new(),
        "127.0.0.1",
    )
    .await
    .expect("first call within budget");
    let err = resolve_custom_route(
        &state,
        model,
        "status",
        &axum::http::Method::GET,
        &HeaderMap::new(),
        "127.0.0.1",
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, AppError::RateLimitExceeded { .. }),
        "second call must be 429, got {err:?}"
    );
}

/// A stalled reader must not pin a streaming route's resources.
///
/// Every other streaming adapter runs a DETACHED forward task that reads
/// from the worker and bounds its SEND with `send_bounded(deadline, idle)`
/// (`streaming/mod.rs`; SSE `stream.rs:893`, WS `:2426`, gRPC `rpc/stream.rs:435`,
/// `rpc/bidi.rs:703`, `rpc/decoupled.rs:362`). The route path instead puts
/// `recv_chunk(deadline, idle)` — and both RAII guards — inside the response
/// body's `unfold` closure, and hyper only polls that closure when it can
/// write to the client. A client that reads the headers and then stops
/// reading therefore never re-enters the closure, so neither the idle budget
/// nor the client's own deadline can fire, and the admission slot, the
/// per-slot in-flight count and the worker-side generator stay pinned for as
/// long as the connection is held.
///
/// `StreamInflightGuard`'s own doc states the invariant this test enforces:
/// the guard "must live in the task/future that consumes the stream's
/// chunks … NOT in the handler scope".
#[tokio::test]
async fn route_stream_releases_its_guards_when_the_client_stops_reading() {
    use prost::Message;
    let sock = std::env::temp_dir().join(format!("route-stall-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sock);
    let endpoint = format!("ipc://{}", sock.display());

    // Fake worker: Start, then silence (a long generator).
    std::thread::spawn({
        let endpoint = endpoint.clone();
        move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(10000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                if let Some(pb::request::Payload::RouteCall(_)) = req.payload {
                    let resp = pb::Response {
                        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                            stream_id: req.uid.clone(),
                            payload: Some(pb::stream_response::Payload::Start(pb::StreamStart {
                                media_type: "application/octet-stream".to_string(),
                                ..Default::default()
                            })),
                        })),
                        ..Default::default()
                    };
                    if s.send(resp.encode_to_vec(), 0).is_err() {
                        return;
                    }
                }
            }
        }
    });

    let client = std::sync::Arc::new(crate::transport::zmq::WorkerZmqClient::new(
        endpoint.clone(),
    ));
    let uid = format!("route_m_1-stall-{}", uuid::Uuid::new_v4());
    let request = pb::Request {
        uid: uid.clone(),
        meta: None,
        payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
            data: bytes::Bytes::new(),
        })),
    };
    let (resp_rx, mut chunk_rx) = client.send_route_or_stream(request).await.unwrap();
    let start = match tokio::time::timeout(std::time::Duration::from_secs(5), chunk_rx.recv()).await
    {
        Ok(Some(f)) => match f.payload {
            Some(pb::stream_response::Payload::Start(s)) => s,
            other => panic!("expected Start, got {other:?}"),
        },
        r => panic!("no Start frame: {r:?}"),
    };
    drop(resp_rx);

    // The resources a stalled reader would pin, made observable.
    let counter = crate::admission::AdmissionCounter::new(4);
    let admission = counter.try_acquire().expect("admission slot");
    assert_eq!(counter.current(), 1, "precondition: the slot is held");
    let outlier = std::sync::Arc::new(crate::inference_queue::OutlierState::new(1));
    let inflight = crate::streaming::StreamInflightGuard::new(outlier.clone(), 0);
    assert_eq!(
        outlier.stream_inflight(0),
        1,
        "precondition: the slot's stream count is 1"
    );

    let resp = build_route_stream_http_response(
        start,
        chunk_rx,
        None,
        // A short idle so the test does not wait 300s.
        Some(std::time::Duration::from_millis(200)),
        None,
        std::sync::Arc::new(crate::callback::CallbackRunner::new()),
        crate::callback::InferenceContext {
            model_name: "m".to_string(),
            version: "1".to_string(),
            route: "/stream".to_string(),
            protocol: crate::callback::Protocol::Http,
            request_id: "rid".to_string(),
            client_ip: "127.0.0.1".to_string(),
            elapsed_us: None,
        },
        std::time::Instant::now(),
        Some(admission),
        client.clone(),
        uid.clone(),
        Some(inflight),
    )
    .expect("stream response builds");

    // The client holds the body but never reads it: hyper stops polling the
    // body future, so the closure holding the guards never runs again.
    let held_body = resp.into_body();
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    let slot_still_held = counter.current();
    let count_still_held = outlier.stream_inflight(0);
    drop(held_body);
    let _ = std::fs::remove_file(&sock);

    assert_eq!(
        slot_still_held, 0,
        "the admission slot must be released once the idle budget elapses, even though \
         the client never read the body"
    );
    assert_eq!(
        count_still_held, 0,
        "the stream's in-flight count must be released once the idle budget elapses"
    );
}

/// A streaming route whose client goes away mid-stream must CANCEL the
/// worker-side generator. Every other streaming adapter (SSE/WS/gRPC
/// stream/decoupled/h2 bidi) sends build_stream_cancel on every non-terminal
/// exit; the route path had no cancel at all — hyper dropping the body just
/// made the ZMQ actor reap the dead route channel while the worker kept
/// generating.
#[tokio::test]
async fn route_stream_sends_cancel_when_response_body_dropped() {
    use prost::Message;
    let sock = std::env::temp_dir().join(format!("route-cancel-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sock);
    let endpoint = format!("ipc://{}", sock.display());

    // Fake worker: replies Start to the RouteCall, then stays silent (a
    // long generator); records any incoming stream Cancel.
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn({
        let endpoint = endpoint.clone();
        move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(10000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                match req.payload {
                    Some(pb::request::Payload::Stream(st)) => {
                        if matches!(st.action, Some(pb::stream_request::Action::Cancel(_))) {
                            let _ = tx.send(st.stream_id.clone());
                        }
                    }
                    Some(pb::request::Payload::RouteCall(_)) => {
                        let resp = pb::Response {
                            payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                                stream_id: req.uid.clone(),
                                payload: Some(pb::stream_response::Payload::Start(
                                    pb::StreamStart {
                                        media_type: "application/octet-stream".to_string(),
                                        ..Default::default()
                                    },
                                )),
                            })),
                            ..Default::default()
                        };
                        if s.send(resp.encode_to_vec(), 0).is_err() {
                            return;
                        }
                    }
                    _ => {
                        let _ = s.send(
                            pb::Response {
                                uid: req.uid,
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            0,
                        );
                    }
                }
            }
        }
    });

    let client = std::sync::Arc::new(crate::transport::zmq::WorkerZmqClient::new(
        endpoint.clone(),
    ));
    let uid = format!("route_m_1-test-{}", uuid::Uuid::new_v4());
    let request = pb::Request {
        uid: uid.clone(),
        meta: None,
        payload: Some(pb::request::Payload::RouteCall(pb::SingleRequest {
            data: bytes::Bytes::new(),
        })),
    };
    let (resp_rx, mut chunk_rx) = client.send_route_or_stream(request).await.unwrap();
    let start = match tokio::time::timeout(std::time::Duration::from_secs(5), chunk_rx.recv()).await
    {
        Ok(Some(f)) => match f.payload {
            Some(pb::stream_response::Payload::Start(s)) => s,
            other => panic!("expected Start, got {other:?}"),
        },
        r => panic!("no Start frame: {r:?}"),
    };
    drop(resp_rx);

    let resp = build_route_stream_http_response(
        start,
        chunk_rx,
        None,
        None,
        None,
        std::sync::Arc::new(crate::callback::CallbackRunner::new()),
        crate::callback::InferenceContext {
            model_name: "m".to_string(),
            version: "1".to_string(),
            route: "/stream".to_string(),
            protocol: crate::callback::Protocol::Http,
            request_id: "rid".to_string(),
            client_ip: "127.0.0.1".to_string(),
            elapsed_us: None,
        },
        std::time::Instant::now(),
        None,
        client.clone(),
        uid.clone(),
        None,
    )
    .expect("stream response builds");

    // Client disconnect = drop the body without reading it out.
    drop(resp.into_body());

    // The cancel rides a spawned task + the actor — poll, don't block the
    // runtime (current-thread test runtime).
    let mut cancelled = None;
    for _ in 0..40 {
        if let Ok(id) = rx.try_recv() {
            cancelled = Some(id);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let _ = std::fs::remove_file(&sock);
    assert_eq!(
        cancelled.as_deref(),
        Some(uid.as_str()),
        "the worker must receive a Cancel for the route uid when the body drops mid-stream"
    );
}

/// The RouteCall wire request carries the body only in `RouteCall.data`:
/// the legacy `RequestMeta.payload` is stripped while every real meta field
/// (route, method, query, path_params) is preserved.
#[test]
fn route_call_request_sends_the_body_exactly_once() {
    let body = bytes::Bytes::from_static(br#"{"x": 1}"#);
    let meta = pb::RequestMeta {
        route: "/items/:id".to_string(),
        method: "PUT".to_string(),
        request_id: "rid-9".to_string(),
        client_ip: "10.0.0.7".to_string(),
        query: [("q".to_string(), "1".to_string())].into_iter().collect(),
        path_params: [("id".to_string(), "42".to_string())].into_iter().collect(),
        payload: body.clone(),
        ..Default::default()
    };

    let req = build_route_call_request("route-m-1-uuid".to_string(), meta, body.clone());

    let meta = req.meta.as_ref().expect("route call carries meta");
    assert!(
        meta.payload.is_empty(),
        "the legacy meta payload must not ride the RouteCall wire request"
    );
    assert_eq!(meta.route, "/items/:id");
    assert_eq!(meta.method, "PUT");
    assert_eq!(meta.request_id, "rid-9");
    assert_eq!(meta.client_ip, "10.0.0.7");
    assert_eq!(
        meta.query.get("q").map(String::as_str),
        Some("1"),
        "query params ride the meta unchanged"
    );
    assert_eq!(
        meta.path_params.get("id").map(String::as_str),
        Some("42"),
        "path params ride the meta unchanged"
    );
    match req.payload {
        Some(pb::request::Payload::RouteCall(single)) => {
            assert_eq!(single.data, body, "the body rides RouteCall.data");
        }
        other => panic!("expected RouteCall payload, got {other:?}"),
    }
}
