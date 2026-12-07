# Regex worker backend comparison

> Generated: 2026-12-07 16:54 | git: `4e610ee1`
> Machine: Intel(R) Core(TM) i9-9880H CPU @ 2.30GHz, 8P/16L cores, 64GB RAM, Darwin 25.6.0
> Python: 3.12.14 | pattern: `pathological` | loops=1 | corpus: 4 KiB text, 4.0 KiB JSON body
> workers=[1] | concurrency=[1, 8] | duration=10s x2 | warmup=2s | cooldown=2s
> Python worker uses stdlib `re`; Rust worker uses the `regex` crate. This compares the realistic stacks, including engine and concurrency differences.
> `python_ffi` is the same-engine control: the Python worker calls the Rust `regex` cdylib via ctypes.

## Reproduce

```bash
cargo build --release
cargo build --release --manifest-path benchmarks/workers/regex_worker/Cargo.toml
.venv/bin/python benchmarks/scripts/compare_regex_backends.py --pattern pathological --text-kb 4 --loops 1 --workers 1 --concurrency 1 8 --variants python rust_single rust_default --duration 10 --repeats 2
```

## Throughput and latency

`rps_vs_py` is the throughput ratio against the Python worker at the same (workers, concurrency).
`runs` is valid runs / total runs; flagged measurement failures are excluded (see below).

| variant | workers | conc | rps | p50 (ms) | p99 (ms) | MB/s | rps_vs_py | runs | requests | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| python | 1 | 1 | 131.1 | 7.26 | 17.09 | 0.5 | 1.00x | 2/2 | 1316 | 0 |
| python | 1 | 8 | 144.2 | 54.37 | 78.05 | 0.6 | 1.00x | 2/2 | 1449 | 0 |
| rust_single | 1 | 1 | 1832.6 | 0.50 | 1.90 | 7.2 | 13.98x | 2/2 | 18335 | 0 |
| rust_single | 1 | 8 | 9667.8 | 0.79 | 2.10 | 37.8 | 67.07x | 2/2 | 96805 | 0 |
| rust_default | 1 | 1 | 1811.6 | 0.51 | 1.16 | 7.1 | 13.82x | 2/2 | 18296 | 0 |
| rust_default | 1 | 8 | 9551.2 | 0.80 | 1.56 | 37.3 | 66.26x | 2/2 | 96118 | 0 |

## Resource use

`w_cpu/req` is worker-process-tree CPU per request; `c_cpu/req` is the core process.
`core_share` is core CPU as a fraction of core+worker CPU; above ~60% the core is the bottleneck.
`worker_rss` excludes the core process; `core_rss` is the core alone.

| variant | workers | conc | w_cpu/req | c_cpu/req | core_share | worker_rss (MiB) | core_rss (MiB) | startup (ms) |
|---|---|---|---|---|---|---|---|---|
| python | 1 | 1 | 6.899 | 0.569 | 8% | 33.6 | 12.7 | 282 |
| python | 1 | 8 | 6.873 | 0.667 | 9% | 33.7 | 13.0 | 282 |
| rust_single | 1 | 1 | 0.137 | 0.338 | 71% | 4.4 | 14.2 | 207 |
| rust_single | 1 | 8 | 0.125 | 0.367 | 75% | 4.5 | 14.7 | 207 |
| rust_default | 1 | 1 | 0.148 | 0.341 | 70% | 4.7 | 14.0 | 208 |
| rust_default | 1 | 8 | 0.137 | 0.372 | 73% | 4.8 | 14.4 | 208 |

## Excluded runs

None.
