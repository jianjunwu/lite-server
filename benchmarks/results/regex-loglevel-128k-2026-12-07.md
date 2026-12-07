# Regex worker backend comparison

> Generated: 2026-12-07 16:52 | git: `4e610ee1`
> Machine: Intel(R) Core(TM) i9-9880H CPU @ 2.30GHz, 8P/16L cores, 64GB RAM, Darwin 25.6.0
> Python: 3.12.14 | pattern: `log_level` | loops=1 | corpus: 128 KiB text, 129.3 KiB JSON body
> workers=[1] | concurrency=[8, 32] | duration=15s x3 | warmup=2s | cooldown=2s
> Python worker uses stdlib `re`; Rust worker uses the `regex` crate. This compares the realistic stacks, including engine and concurrency differences.
> `python_ffi` is the same-engine control: the Python worker calls the Rust `regex` cdylib via ctypes.

## Reproduce

```bash
cargo build --release
cargo build --release --manifest-path benchmarks/workers/regex_worker/Cargo.toml
.venv/bin/python benchmarks/scripts/compare_regex_backends.py --pattern log_level --text-kb 128 --loops 1 --workers 1 --concurrency 8 32 --variants python rust_single rust_default --duration 15 --repeats 3
```

## Throughput and latency

`rps_vs_py` is the throughput ratio against the Python worker at the same (workers, concurrency).
`runs` is valid runs / total runs; flagged measurement failures are excluded (see below).

| variant | workers | conc | rps | p50 (ms) | p99 (ms) | MB/s | rps_vs_py | runs | requests | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| python | 1 | 8 | 296.5 | 27.04 | 37.82 | 37.1 | 1.00x | 3/3 | 4466 | 0 |
| python | 1 | 32 | 307.2 | 103.30 | 145.65 | 38.4 | 1.00x | 3/3 | 4633 | 0 |
| rust_single | 1 | 8 | 1830.0 | 3.33 | 16.37 | 228.8 | 6.17x | 3/3 | 27490 | 0 |
| rust_single | 1 | 32 | 2221.8 | 13.14 | 37.61 | 277.7 | 7.23x | 3/3 | 33585 | 0 |
| rust_default | 1 | 8 | 1851.2 | 3.47 | 14.23 | 231.4 | 6.24x | 3/3 | 27828 | 0 |
| rust_default | 1 | 32 | 1602.7 | 19.03 | 45.54 | 200.3 | 5.22x | 3/3 | 24088 | 0 |

## Resource use

`w_cpu/req` is worker-process-tree CPU per request; `c_cpu/req` is the core process.
`core_share` is core CPU as a fraction of core+worker CPU; above ~60% the core is the bottleneck.
`worker_rss` excludes the core process; `core_rss` is the core alone.

| variant | workers | conc | w_cpu/req | c_cpu/req | core_share | worker_rss (MiB) | core_rss (MiB) | startup (ms) |
|---|---|---|---|---|---|---|---|---|
| python | 1 | 8 | 3.546 | 0.890 | 20% | 106.0 | 65.5 | 295 |
| python | 1 | 32 | 3.414 | 0.843 | 20% | 133.6 | 75.3 | 295 |
| rust_single | 1 | 8 | 0.860 | 1.016 | 54% | 161.5 | 330.0 | 206 |
| rust_single | 1 | 32 | 0.780 | 0.983 | 56% | 140.7 | 366.6 | 206 |
| rust_default | 1 | 8 | 1.172 | 1.053 | 47% | 461.3 | 259.7 | 208 |
| rust_default | 1 | 32 | 1.837 | 1.186 | 39% | 817.4 | 310.1 | 208 |

## Excluded runs

None.
