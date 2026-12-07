# Regex worker backend comparison

> Generated: 2026-12-07 15:48 | git: `4e610ee1`
> Machine: Intel(R) Core(TM) i9-9880H CPU @ 2.30GHz, 8P/16L cores, 64GB RAM, Darwin 25.6.0
> Python: 3.12.14 | pattern: `email` | corpus: 128 KiB text, 129.3 KiB JSON body
> workers=[1, 2] | concurrency=[1, 8, 32] | duration=15s x1 | warmup=2s | cooldown=2s
> Python worker uses stdlib `re`; Rust worker uses the `regex` crate. This compares the realistic stacks, including engine and concurrency differences.

## Reproduce

```bash
cargo build --release
cargo build --release --manifest-path benchmarks/workers/regex_worker/Cargo.toml
.venv/bin/python benchmarks/scripts/compare_regex_backends.py --pattern email --text-kb 128 --workers 1 2 --concurrency 1 8 32 --duration 15 --repeats 1
```

## Results

`rps_vs_py` is the throughput ratio against the Python worker at the same (workers, concurrency).
`w_cpu/req` is worker-tree CPU milliseconds per completed request; `c_cpu/req` is core CPU.

| variant | workers | conc | rps | p50 (ms) | p99 (ms) | MB/s | rps_vs_py | w_cpu/req | c_cpu/req | rss_peak (MiB) | requests | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| python | 1 | 1 | 206.4 | 4.78 | 7.21 | 25.8 | 1.00x | 3.891 | 0.898 | 154.2 | 3103 | 0 |
| python | 1 | 8 | 279.2 | 28.60 | 35.91 | 34.9 | 1.00x | 3.732 | 0.881 | 166.9 | 4209 | 0 |
| python | 1 | 32 | 282.9 | 112.32 | 149.29 | 35.4 | 1.00x | 3.694 | 0.841 | 202.8 | 4260 | 0 |
| rust_single | 1 | 1 | 765.4 | 1.22 | 2.80 | 95.7 | 3.71x | 0.495 | 0.790 | 102.5 | 11493 | 0 |
| rust_single | 1 | 8 | 1612.7 | 3.82 | 17.00 | 201.6 | 5.78x | 0.950 | 1.050 | 439.1 | 24358 | 0 |
| rust_single | 1 | 32 | 1477.0 | 19.39 | 70.42 | 184.6 | 5.22x | 1.164 | 1.115 | 656.3 | 22205 | 0 |
| rust_default | 1 | 1 | 759.9 | 1.23 | 3.03 | 95.0 | 3.68x | 0.507 | 0.789 | 95.9 | 11415 | 0 |
| rust_default | 1 | 8 | 2378.3 | 3.05 | 8.70 | 297.3 | 8.52x | 0.577 | 0.980 | 390.2 | 35917 | 0 |
| rust_default | 1 | 32 | 1916.0 | 15.54 | 35.21 | 239.5 | 6.77x | 1.208 | 1.035 | 997.6 | 28790 | 0 |
| python | 2 | 1 | 218.5 | 4.42 | 7.45 | 27.3 | 1.00x | 3.655 | 0.871 | 227.1 | 3285 | 0 |
| python | 2 | 8 | 509.7 | 15.23 | 22.53 | 63.7 | 1.00x | 4.077 | 1.004 | 248.1 | 7678 | 0 |
| python | 2 | 32 | 521.0 | 60.31 | 99.64 | 65.1 | 1.00x | 3.996 | 0.940 | 287.0 | 7861 | 0 |
| rust_single | 2 | 1 | 748.8 | 1.24 | 3.54 | 93.6 | 3.43x | 0.505 | 0.808 | 130.8 | 11239 | 0 |
| rust_single | 2 | 8 | 2292.8 | 2.66 | 14.57 | 286.6 | 4.50x | 0.774 | 1.470 | 847.9 | 34451 | 0 |
| rust_single | 2 | 32 | 3180.7 | 9.23 | 25.26 | 397.6 | 6.11x | 0.924 | 0.997 | 701.2 | 47887 | 0 |
| rust_default | 2 | 1 | 769.5 | 1.20 | 5.85 | 96.2 | 3.52x | 0.513 | 0.758 | 146.3 | 11551 | 0 |
| rust_default | 2 | 8 | 2270.8 | 2.82 | 15.65 | 283.8 | 4.45x | 0.806 | 1.455 | 841.5 | 34094 | 0 |
| rust_default | 2 | 32 | 2777.4 | 10.39 | 26.18 | 347.2 | 5.33x | 0.929 | 1.206 | 904.4 | 41767 | 0 |
