# Regex worker backend comparison

> Generated: 2026-12-07 15:39 | git: `4e610ee1`
> Machine: Intel(R) Core(TM) i9-9880H CPU @ 2.30GHz, 8P/16L cores, 64GB RAM, Darwin 25.6.0
> Python: 3.12.14 | pattern: `email` | corpus: 32 KiB text, 32.3 KiB JSON body
> workers=[1, 2] | concurrency=[1, 8, 32] | duration=15s x1 | warmup=2s | cooldown=2s
> Python worker uses stdlib `re`; Rust worker uses the `regex` crate. This compares the realistic stacks, including engine and concurrency differences.

## Reproduce

```bash
cargo build --release
cargo build --release --manifest-path benchmarks/workers/regex_worker/Cargo.toml
.venv/bin/python benchmarks/scripts/compare_regex_backends.py --pattern email --text-kb 32 --workers 1 2 --concurrency 1 8 32 --duration 15 --repeats 1
```

## Results

`rps_vs_py` is the throughput ratio against the Python worker at the same (workers, concurrency).
`w_cpu/req` is worker-tree CPU milliseconds per completed request; `c_cpu/req` is core CPU.

| variant | workers | conc | rps | p50 (ms) | p99 (ms) | MB/s | rps_vs_py | w_cpu/req | c_cpu/req | rss_peak (MiB) | requests | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| python | 1 | 1 | 528.4 | 1.77 | 3.76 | 16.5 | 1.00x | 1.278 | 0.538 | 98.3 | 7937 | 0 |
| python | 1 | 8 | 840.7 | 9.21 | 15.28 | 26.3 | 1.00x | 1.199 | 0.509 | 101.0 | 12649 | 0 |
| python | 1 | 32 | 867.1 | 36.13 | 46.03 | 27.1 | 1.00x | 1.166 | 0.502 | 109.9 | 13067 | 0 |
| rust_single | 1 | 1 | 1290.2 | 0.73 | 1.75 | 40.3 | 2.44x | 0.249 | 0.466 | 48.6 | 19362 | 0 |
| rust_single | 1 | 8 | 5895.1 | 1.18 | 4.62 | 184.2 | 7.01x | 0.237 | 0.550 | 263.8 | 88554 | 0 |
| rust_single | 1 | 32 | 6342.9 | 4.76 | 10.86 | 198.2 | 7.32x | 0.243 | 0.546 | 332.6 | 95223 | 0 |
| rust_default | 1 | 1 | 1347.4 | 0.69 | 1.71 | 42.1 | 2.55x | 0.244 | 0.439 | 48.0 | 20347 | 0 |
| rust_default | 1 | 8 | 5732.6 | 1.20 | 4.71 | 179.1 | 6.82x | 0.253 | 0.560 | 269.6 | 86138 | 0 |
| rust_default | 1 | 32 | 6442.5 | 4.58 | 11.39 | 201.3 | 7.43x | 0.249 | 0.536 | 337.5 | 96703 | 0 |
| python | 2 | 1 | 592.7 | 1.58 | 3.37 | 18.5 | 1.00x | 1.127 | 0.479 | 135.3 | 8900 | 0 |
| python | 2 | 8 | 1558.2 | 4.99 | 11.09 | 48.7 | 1.00x | 1.288 | 0.534 | 144.9 | 23415 | 0 |
| python | 2 | 32 | 1605.7 | 19.62 | 33.13 | 50.2 | 1.00x | 1.259 | 0.542 | 160.3 | 24161 | 0 |
| rust_single | 2 | 1 | 1369.8 | 0.67 | 1.65 | 42.8 | 2.31x | 0.232 | 0.430 | 62.9 | 20562 | 0 |
| rust_single | 2 | 8 | 5628.6 | 1.20 | 5.26 | 175.9 | 3.61x | 0.335 | 0.652 | 287.7 | 84513 | 0 |
| rust_single | 2 | 32 | 7653.9 | 3.51 | 10.29 | 239.2 | 4.77x | 0.362 | 0.687 | 390.8 | 115015 | 0 |
| rust_default | 2 | 1 | 1366.5 | 0.68 | 1.53 | 42.7 | 2.31x | 0.244 | 0.425 | 63.4 | 20503 | 0 |
| rust_default | 2 | 8 | 5602.6 | 1.20 | 5.13 | 175.1 | 3.60x | 0.351 | 0.649 | 285.6 | 84263 | 0 |
| rust_default | 2 | 32 | 7635.4 | 3.57 | 10.58 | 238.6 | 4.76x | 0.384 | 0.688 | 388.7 | 114720 | 0 |
