// Wire-meta mapping tests for the runtime's `request_meta` projection,
// split out of mod.rs to keep it under the line ratchet. Included by
// `mod tests` there.

#[test]
fn request_meta_projects_every_wire_field() {
    let mut headers = HashMap::new();
    headers.insert("traceparent".to_string(), "00-abc-def-01".to_string());
    let mut query = HashMap::new();
    query.insert("q".to_string(), "1".to_string());
    let mut path_params = HashMap::new();
    path_params.insert("model".to_string(), "echo".to_string());
    let raw = pb::RequestMeta {
        request_id: "req-1".to_string(),
        route: "/v2/models/echo/infer".to_string(),
        headers,
        client_ip: "127.0.0.1".to_string(),
        timestamp_ns: 42,
        method: "PATCH".to_string(),
        query,
        path_params,
        sequence_id: Some("seq-7".to_string()),
        deadline_unix_ns: Some(1234),
        operation: Some("chat".to_string()),
        sequence_start: Some(true),
        sequence_end: Some(false),
        ..Default::default()
    };
    let config = worker_sdk::context::WorkerConfig {
        model: "echo".to_string(),
        version: Some("1".to_string()),
        ..Default::default()
    };

    let meta = request_meta(&config, Some(&raw));
    assert_eq!(meta.request_id, "req-1");
    assert_eq!(meta.model, "echo");
    assert_eq!(meta.version.as_deref(), Some("1"));
    assert_eq!(meta.route, "/v2/models/echo/infer");
    assert_eq!(
        meta.headers.get("traceparent"),
        Some("00-abc-def-01"),
        "traceparent must ride the header map"
    );
    assert_eq!(meta.method, Method::Patch);
    assert_eq!(meta.query.get("q").map(String::as_str), Some("1"));
    assert_eq!(
        meta.path_params.get("model").map(String::as_str),
        Some("echo")
    );
    assert_eq!(meta.sequence_id.as_deref(), Some("seq-7"));
    assert_eq!(meta.deadline_unix_ns, Some(1234));
    assert_eq!(meta.operation.as_deref(), Some("chat"));
    assert_eq!(
        meta.sequence_start, Some(true),
        "sequence_start must map by wire presence"
    );
    assert_eq!(
        meta.sequence_end, Some(false),
        "an explicit sequence_end=false is a real value, not absent"
    );
}

#[test]
fn request_meta_sequence_markers_default_to_absent() {
    let config = worker_sdk::context::WorkerConfig {
        model: "echo".to_string(),
        version: Some("1".to_string()),
        ..Default::default()
    };

    let without = request_meta(&config, Some(&pb::RequestMeta::default()));
    assert_eq!(without.sequence_id, None);
    assert_eq!(without.sequence_start, None);
    assert_eq!(without.sequence_end, None);

    let without_meta = request_meta(&config, None);
    assert_eq!(without_meta.sequence_id, None);
    assert_eq!(without_meta.sequence_start, None);
    assert_eq!(without_meta.sequence_end, None);
}
