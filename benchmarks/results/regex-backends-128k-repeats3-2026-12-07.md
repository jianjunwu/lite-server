# Regex worker backend comparison

> Generated: 2026-12-07 16:12 | git: `4e610ee1`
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

| variant | workers | conc | rps | p50 (ms) | p99 (ms) | MB/s | rps_vs_py | requests | errors |
|---|---|---|---|---|---|---|---|---|---|
| python | 1 | 8 | 272.6 | 29.33 | 37.49 | 34.1 | 1.00x | 4105 | 0 |
| python | 1 | 32 | 279.8 | 112.88 | 154.55 | 35.0 | 1.00x | 4225 | 0 |
| python | 2 | 8 | 511.1 | 15.23 | 20.49 | 63.9 | 1.00x | 7699 | 0 |
| python | 2 | 32 | 519.7 | 60.37 | 99.42 | 65.0 | 1.00x | 7842 | 0 |
| rust_single | 1 | 8 | 1629.1 | 3.10 | 12.14 | 203.6 | 5.98x | 25251 | 0 |
| rust_single | 1 | 32 | 1986.6 | 14.88 | 43.44 | 248.3 | 7.10x | 29864 | 0 |
| rust_single | 2 | 8 | 2372.8 | 2.65 | 12.07 | 296.6 | 4.64x | 35679 | 0 |
| rust_single | 2 | 32 | 2871.1 | 10.04 | 25.97 | 358.9 | 5.52x | 43207 | 0 |
| rust_default | 1 | 8 | 2144.4 | 3.20 | 13.07 | 268.1 | 7.87x | 32253 | 0 |
| rust_default | 1 | 32 | 1572.6 | 19.57 | 40.22 | 196.6 | 5.62x | 23653 | 0 |
| rust_default | 2 | 8 | 2376.6 | 2.60 | 12.02 | 297.1 | 4.65x | 35710 | 0 |
| rust_default | 2 | 32 | 2918.3 | 10.14 | 19.97 | 364.8 | 5.62x | 44071 | 0 |

## Resource use

`w_cpu/req` is worker-process-tree CPU per request; `c_cpu/req` is the core process.
`core_share` is core CPU as a fraction of core+worker CPU; above ~60% the core is the bottleneck.
`worker_rss` excludes the core process; `core_rss` is the core alone.

| variant | workers | conc | w_cpu/req | c_cpu/req | core_share | worker_rss (MiB) | core_rss (MiB) | startup (ms) |
|---|---|---|---|---|---|---|---|---|
| python | 1 | 8 | 3.815 | 0.915 | 19% | 105.4 | 64.0 | 269 |
| python | 1 | 32 | 3.732 | 0.855 | 19% | 135.7 | 75.4 | 269 |
| python | 2 | 8 | 4.067 | 0.981 | 19% | 168.9 | 72.1 | 490 |
| python | 2 | 32 | 4.014 | 0.939 | 19% | 200.3 | 89.1 | 490 |
| rust_single | 1 | 8 | 0.730 | 0.989 | 58% | 135.7 | 232.7 | 209 |
| rust_single | 1 | 32 | 0.941 | 0.987 | 51% | 319.7 | 459.1 | 209 |
| rust_single | 2 | 8 | 0.791 | 1.413 | 64% | 61.6 | 772.9 | 208 |
| rust_single | 2 | 32 | 0.984 | 1.157 | 54% | 327.2 | 731.7 | 208 |
| rust_default | 1 | 8 | 0.800 | 1.031 | 56% | 265.3 | 313.7 | 209 |
| rust_default | 1 | 32 | 2.037 | 1.161 | 36% | 1130.1 | 364.6 | 209 |
| rust_default | 2 | 8 | 0.806 | 1.425 | 64% | 63.2 | 781.0 | 207 |
| rust_default | 2 | 32 | 1.047 | 1.118 | 52% | 352.0 | 675.5 | 207 |
