# Regex worker backend comparison

> Generated: 2026-12-07 16:24 | git: `4e610ee1`
> Machine: Intel(R) Core(TM) i9-9880H CPU @ 2.30GHz, 8P/16L cores, 64GB RAM, Darwin 25.6.0
> Python: 3.12.14 | pattern: `email` | corpus: 128 KiB text, 129.3 KiB JSON body
> workers=[1, 2] | concurrency=[8, 32] | duration=15s x3 | warmup=2s | cooldown=2s
> Python worker uses stdlib `re`; Rust worker uses the `regex` crate. This compares the realistic stacks, including engine and concurrency differences.

## Reproduce

```bash
cargo build --release
cargo build --release --manifest-path benchmarks/workers/regex_worker/Cargo.toml
.venv/bin/python benchmarks/scripts/compare_regex_backends.py --pattern email --text-kb 128 --workers 1 2 --concurrency 8 32 --duration 15 --repeats 3
```

## Throughput and latency

`rps_vs_py` is the throughput ratio against the Python worker at the same (workers, concurrency).
`runs` is valid runs / total runs; flagged measurement failures are excluded (see below).

| variant | workers | conc | rps | p50 (ms) | p99 (ms) | MB/s | rps_vs_py | runs | requests | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| python | 1 | 8 | 271.7 | 29.40 | 39.80 | 34.0 | 1.00x | 3/3 | 4094 | 0 |
| python | 1 | 32 | 289.0 | 109.10 | 149.36 | 36.1 | 1.00x | 3/3 | 4357 | 0 |
| python | 2 | 8 | 504.1 | 15.39 | 22.18 | 63.0 | 1.00x | 3/3 | 7608 | 0 |
| python | 2 | 32 | 522.7 | 60.37 | 96.00 | 65.3 | 1.00x | 3/3 | 7876 | 0 |
| rust_single | 1 | 8 | 1910.6 | 3.31 | 14.62 | 238.8 | 7.03x | 3/3 | 28723 | 0 |
| rust_single | 1 | 32 | 1864.7 | 15.64 | 51.31 | 233.1 | 6.45x | 3/3 | 28065 | 0 |
| rust_single | 2 | 8 | 2397.3 | 2.58 | 12.93 | 299.7 | 4.76x | 3/3 | 36030 | 0 |
| rust_single | 2 | 32 | 2922.1 | 9.81 | 26.91 | 365.3 | 5.59x | 3/3 | 43860 | 0 |
| rust_default | 1 | 8 | 2133.8 | 3.20 | 12.71 | 266.7 | 7.85x | 3/3 | 32082 | 0 |
| rust_default | 1 | 32 | 1543.0 | 19.76 | 45.66 | 192.9 | 5.34x | 3/3 | 23218 | 0 |
| rust_default | 2 | 8 | 2391.7 | 2.58 | 12.84 | 299.0 | 4.74x | 3/3 | 35933 | 0 |
| rust_default | 2 | 32 | 2757.5 | 10.65 | 24.85 | 344.7 | 5.28x | 3/3 | 41570 | 0 |

## Resource use

`w_cpu/req` is worker-process-tree CPU per request; `c_cpu/req` is the core process.
`core_share` is core CPU as a fraction of core+worker CPU; above ~60% the core is the bottleneck.
`worker_rss` excludes the core process; `core_rss` is the core alone.

| variant | workers | conc | w_cpu/req | c_cpu/req | core_share | worker_rss (MiB) | core_rss (MiB) | startup (ms) |
|---|---|---|---|---|---|---|---|---|
| python | 1 | 8 | 3.850 | 0.900 | 19% | 111.4 | 61.3 | 261 |
| python | 1 | 32 | 3.616 | 0.829 | 19% | 135.7 | 73.3 | 261 |
| python | 2 | 8 | 4.129 | 1.018 | 20% | 168.1 | 75.3 | 479 |
| python | 2 | 32 | 4.008 | 0.952 | 19% | 200.4 | 87.3 | 479 |
| rust_single | 1 | 8 | 0.788 | 0.971 | 55% | 164.0 | 267.3 | 208 |
| rust_single | 1 | 32 | 0.979 | 1.018 | 51% | 356.9 | 355.4 | 208 |
| rust_single | 2 | 8 | 0.771 | 1.404 | 65% | 54.9 | 811.0 | 209 |
| rust_single | 2 | 32 | 0.976 | 1.095 | 53% | 244.7 | 688.1 | 209 |
| rust_default | 1 | 8 | 0.830 | 0.982 | 54% | 288.7 | 277.9 | 207 |
| rust_default | 1 | 32 | 2.047 | 1.155 | 36% | 1048.6 | 334.0 | 207 |
| rust_default | 2 | 8 | 0.786 | 1.412 | 64% | 62.2 | 785.2 | 205 |
| rust_default | 2 | 32 | 1.134 | 1.167 | 51% | 389.3 | 666.5 | 205 |

## Excluded runs

None.
