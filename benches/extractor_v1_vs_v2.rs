// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Acceptance bench for the tensor/bytes v2 change:
//! the "extractor + payload preparation" segment (body already aggregated →
//! `meta.payload` ready), v1 (`from_slice::<Value>` + `to_vec`) vs v2
//! (`&RawValue` zero-copy validation + `Bytes` refcount clone).
//!
//! Acceptance: 8 MiB JSON — v2 wall-time must drop ≥40% vs v1; 1 KiB / 1 MiB
//! must not regress. Allocation counts are reported alongside (v2 must
//! eliminate the Value DOM and the re-serialization buffer).

use bytes::Bytes;
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use serde_json::Value;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

// ----- counting global allocator (alloc-count reporting, not timing) -----
static ALLOCS: AtomicUsize = AtomicUsize::new(0);

struct Counting;
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static A: Counting = Counting;

fn allocs_per_call<F: FnMut() -> Bytes>(mut f: F, iters: usize) -> usize {
    // Warm up (lazy statics, thread-locals), then measure.
    for _ in 0..3 {
        black_box(f());
    }
    let start = ALLOCS.load(Ordering::Relaxed);
    for _ in 0..iters {
        black_box(f());
    }
    (ALLOCS.load(Ordering::Relaxed) - start) / iters
}

/// Realistic batch numeric payload: `{"data":[0,1,2,...]}` — the worst case
/// for a Value DOM (every element is an allocated AST node).
fn json_payload(target: usize) -> Vec<u8> {
    let mut s = String::from(r#"{"data":["#);
    let mut i = 0usize;
    while s.len() < target.saturating_sub(2) {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&i.to_string());
        i += 1;
    }
    s.push_str("]}");
    s.into_bytes()
}

/// v1: full DOM materialization + re-serialization into a fresh buffer.
fn v1_round_trip(body: &Bytes) -> Bytes {
    let v: Value = serde_json::from_slice(black_box(body)).unwrap();
    Bytes::from(serde_json::to_vec(black_box(&v)).unwrap())
}

/// v2: zero-allocation syntax validation, original bytes forwarded (O(1)
/// refcount clone into meta.payload).
fn v2_validate_forward(body: &Bytes) -> Bytes {
    serde_json::from_slice::<&serde_json::value::RawValue>(black_box(body)).unwrap();
    black_box(body.clone())
}

/// Triton Binary body (stage 1): JSON header (a single input declares
/// size == target) + target bytes as the binary tail.
fn triton_binary_body(target: usize) -> (Bytes, usize) {
    let head = format!(
        r#"{{"inputs":[{{"name":"x","shape":[1],"datatype":"FP32","parameters":{{"binary_data_size":{target}}}}}]}}"#,
    );
    let mut v = head.as_bytes().to_vec();
    v.extend(std::iter::repeat_n(0u8, target));
    (Bytes::from(v), head.len())
}

/// Stage 1 split path: `&RawValue` validates the JSON header + `Bytes::slice`
/// view split (zero-copy). Same cost shape as the extractor's TritonBinary branch.
fn triton_binary_split(body: &Bytes, head_len: usize) -> (Bytes, Bytes) {
    serde_json::from_slice::<&serde_json::value::RawValue>(black_box(&body[..head_len])).unwrap();
    let head = body.slice(..head_len);
    let tail = body.slice(head_len..);
    (black_box(head), black_box(tail))
}

/// Envelope-shaped body (stage 2):
/// `{"inputs":[{"name","shape","datatype","data"}]}` — the cost shape of the T2
/// detection hit path.
fn envelope_payload(target: usize) -> Bytes {
    let inner = json_payload(target); // {"data":[0,1,...]}
    let inner_str = String::from_utf8(inner).unwrap();
    // Strip the outer {} and embed the members as an input object
    let inner_members = &inner_str[1..inner_str.len() - 1];
    Bytes::from(format!(
        r#"{{"inputs":[{{"name":"a","shape":[1],"datatype":"FP32",{inner_members}}}]}}"#
    ))
}

/// T2 envelope two-condition probe (replicates the partial-deserialization
/// structure in src/protocol/detect.rs; benches are a separate crate and cannot
/// reference pub(crate) items). Gate: < 2x the existing &RawValue validation
/// (full DOM materialization is the new cost; partial deserialization is nearly
/// allocation-free).
#[derive(serde::Deserialize)]
struct BenchEnvelopeProbe<'a> {
    #[serde(borrow, default)]
    inputs: Vec<BenchEnvelopeInput<'a>>,
}

#[derive(serde::Deserialize)]
struct BenchEnvelopeInput<'a> {
    #[serde(borrow, default)]
    name: Option<&'a serde_json::value::RawValue>,
    #[serde(default)]
    shape: Option<&'a serde_json::value::RawValue>,
    #[serde(default)]
    datatype: Option<&'a serde_json::value::RawValue>,
}

fn t2_envelope_check(body: &Bytes) -> bool {
    let Ok(head) = serde_json::from_slice::<BenchEnvelopeProbe>(body) else {
        return false;
    };
    !head.inputs.is_empty()
        && head
            .inputs
            .iter()
            .all(|i| i.name.is_some() && i.shape.is_some() && i.datatype.is_some())
}

fn bench_extractor(c: &mut Criterion) {
    let sizes = [
        ("1KiB", 1usize << 10),
        ("1MiB", 1usize << 20),
        ("8MiB", 8usize << 20),
    ];
    let mut group = c.benchmark_group("extractor");
    // Keep the 8 MiB DOM case tractable: fewer samples, short warm-up.
    group
        .sample_size(20)
        .warm_up_time(std::time::Duration::from_secs(1))
        .measurement_time(std::time::Duration::from_secs(4));
    for (label, size) in sizes {
        let body = Bytes::from(json_payload(size));
        group.throughput(Throughput::Bytes(body.len() as u64));
        group.bench_with_input(
            BenchmarkId::new("v1_value_round_trip", label),
            &body,
            |b, body| {
                b.iter(|| v1_round_trip(body));
            },
        );
        group.bench_with_input(
            BenchmarkId::new("v2_rawvalue_forward", label),
            &body,
            |b, body| {
                b.iter(|| v2_validate_forward(body));
            },
        );
    }
    group.finish();

    // Stage 1 (batch 1): Triton Binary split — no regression at the 8 MB tier
    // plus the zero-copy assertion.
    let mut triton = c.benchmark_group("triton_binary");
    triton
        .sample_size(20)
        .warm_up_time(std::time::Duration::from_secs(1))
        .measurement_time(std::time::Duration::from_secs(4));
    for (label, size) in sizes {
        let (body, head_len) = triton_binary_body(size);
        triton.throughput(Throughput::Bytes(body.len() as u64));
        triton.bench_with_input(
            BenchmarkId::new("split_validate", label),
            &(body, head_len),
            |b, (body, head_len)| {
                b.iter(|| black_box(triton_binary_split(body, *head_len)));
            },
        );
    }
    triton.finish();

    // Stage 2 (batch 2): T2 envelope detection cost gate — < 2x the existing
    // &RawValue validation.
    let mut t2 = c.benchmark_group("t2_envelope");
    t2.sample_size(20)
        .warm_up_time(std::time::Duration::from_secs(1))
        .measurement_time(std::time::Duration::from_secs(4));
    for (label, size) in sizes {
        let body = envelope_payload(size);
        t2.throughput(Throughput::Bytes(body.len() as u64));
        t2.bench_with_input(
            BenchmarkId::new("rawvalue_validate", label),
            &body,
            |b, body| {
                b.iter(|| {
                    serde_json::from_slice::<&serde_json::value::RawValue>(black_box(body))
                        .unwrap();
                });
            },
        );
        t2.bench_with_input(
            BenchmarkId::new("t2_envelope_check", label),
            &body,
            |b, body| {
                b.iter(|| black_box(t2_envelope_check(body)));
            },
        );
    }
    t2.finish();

    // Zero-copy assertion (structural, once): the 8 MB slice views must share
    // the original buffer pointer.
    {
        let (body, head_len) = triton_binary_body(8usize << 20);
        let (head, tail) = triton_binary_split(&body, head_len);
        assert_eq!(head.as_ptr(), body.as_ptr(), "JSON 头必须是同一缓冲的视图");
        assert_eq!(
            tail.as_ptr(),
            unsafe { body.as_ptr().add(head_len) },
            "二进制尾必须是同一缓冲的视图"
        );
        println!("zero-copy ok: head/tail slices share the original buffer");
    }

    // Allocation-count report (separate from criterion timing).
    println!("\n=== allocations per call (warm) ===");
    for (label, size) in [
        ("1KiB", 1usize << 10),
        ("1MiB", 1usize << 20),
        ("8MiB", 8usize << 20),
    ] {
        let body = Bytes::from(json_payload(size));
        let v1 = allocs_per_call(|| v1_round_trip(&body), 10);
        let v2 = allocs_per_call(|| v2_validate_forward(&body), 10);
        let (triton_body, triton_head_len) = triton_binary_body(size);
        let triton_allocs =
            allocs_per_call(|| triton_binary_split(&triton_body, triton_head_len).0, 10);
        println!("{label:>6}: v1={v1:>8} allocs/call   v2={v2:>3} allocs/call   triton_split={triton_allocs:>3} allocs/call");
    }
}

criterion_group!(benches, bench_extractor);
criterion_main!(benches);
