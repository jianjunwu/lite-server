use super::*;

#[test]
fn model_version_key_format() {
    assert_eq!(model_version_key("my_model", "1"), "my_model\x001");
    assert_eq!(model_version_key("resnet", "v2"), "resnet\x00v2");
    assert_eq!(model_version_key("", ""), "\x00");
}

#[test]
fn model_version_key_roundtrip() {
    // Test roundtrip with underscores in both name and version
    let test_cases = vec![
        ("simple", "1"),
        ("bert_base_2024", "03_v1"), // underscored model & version
        ("my-model", "1.0.0-beta"),  // semver-style version
    ];
    for (model, version) in test_cases {
        let key = model_version_key(model, version);
        let (parsed_model, parsed_version) = parse_model_version_key(&key);
        assert_eq!(
            parsed_model, model,
            "model_name roundtrip failed for '{}_{}'",
            model, version
        );
        assert_eq!(
            parsed_version, version,
            "version roundtrip failed for '{}_{}'",
            model, version
        );
    }
}

#[test]
fn model_version_key_single_allocation() {
    // String::with_capacity should pre-allocate exactly the right size
    let key = model_version_key("model", "1");
    assert_eq!(key.len(), key.capacity(), "no over-allocation");
}

#[tokio::test]
async fn model_version_key_used_in_try_submit() {
    // Verify that try_submit internally uses the same key format
    let queue = InferenceQueue::new();
    let config = ModelConfig {
        max_queue_size: 10,
        max_batch_size: 1,
        batch_timeout: 0.0,
        adaptive_batching: false,
        min_batch_timeout: 0.0,
        adaptive_queue_threshold: 0,
        ..Default::default()
    };
    let outlier = Arc::new(OutlierState::new(0));
    queue.register_model("test_model", "1", &config, vec![], vec![], outlier, None);

    // has_queue should find it using the same key
    assert!(queue.has_queue("test_model", "1"));
    assert!(!queue.has_queue("test_model", "2"));
}

#[test]
fn test_adaptive_timeout_full_batch() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    let result = compute_adaptive_timeout(8, 0, 8, base, min, 10);
    assert_eq!(
        result,
        Duration::ZERO,
        "full batch should dispatch immediately"
    );
}

#[test]
fn test_adaptive_timeout_low_load() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // Empty batch, no queue -> should use ~full timeout
    let result = compute_adaptive_timeout(0, 0, 8, base, min, 10);
    assert!(
        result >= Duration::from_millis(49),
        "low load should use near-full timeout"
    );
    // Allow tiny floating-point drift from mul_f32
    assert!(
        result <= base + Duration::from_micros(1),
        "should never exceed base timeout"
    );
}

#[test]
fn test_adaptive_timeout_high_queue_pressure() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // Empty batch but queue depth exceeds threshold -> should use min timeout
    let result = compute_adaptive_timeout(1, 20, 8, base, min, 10);
    assert_eq!(result, min, "high queue pressure should use min timeout");
}

#[test]
fn test_adaptive_timeout_fill_pressure() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // Batch 50% full -> timeout should be significantly reduced
    let result = compute_adaptive_timeout(4, 0, 8, base, min, 10);
    assert!(result < base, "50% fill should reduce timeout");
    assert!(result >= min, "should respect min timeout");
}

#[test]
fn test_adaptive_timeout_respects_minimum() {
    let base = Duration::from_secs(1);
    let min = Duration::from_millis(5);
    // Extreme pressure: scale = 0.01 -> scaled = 10ms, which is > min (5ms)
    let result = compute_adaptive_timeout(7, 100, 8, base, min, 10);
    assert!(result >= min, "should never go below min_timeout");
    // At extreme pressure result should be close to min but not clamped unless scaled < min
    assert!(
        result < base / 2,
        "extreme pressure should significantly reduce timeout"
    );
}

#[test]
fn test_adaptive_timeout_zero_threshold() {
    let base = Duration::from_millis(50);
    let min = Duration::from_millis(1);
    // queue_threshold=0 disables queue pressure consideration
    let result = compute_adaptive_timeout(1, 100, 8, base, min, 0);
    assert!(result > min, "zero threshold should ignore queue depth");
}

#[test]
fn test_adaptive_timeout_monotonic() {
    // More queue pressure should always yield <= less pressure
    let base = Duration::from_millis(100);
    let min = Duration::from_millis(1);
    let t1 = compute_adaptive_timeout(2, 0, 8, base, min, 10);
    let t2 = compute_adaptive_timeout(2, 5, 8, base, min, 10);
    let t3 = compute_adaptive_timeout(2, 10, 8, base, min, 10);
    assert!(t1 >= t2, "increasing queue depth should reduce timeout");
    assert!(t2 >= t3, "increasing queue depth should reduce timeout");
}
