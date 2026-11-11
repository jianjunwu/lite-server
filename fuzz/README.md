# Fuzz targets

The targets exercise the untrusted-input parsers in the client-protocol codecs.
Run them with a nightly toolchain:

```sh
cargo install cargo-fuzz --locked
cargo +nightly fuzz run codec_parsers
```

The corpus is kept out of git under `fuzz/corpus/`; seed it from
`tests/parity/fixtures/` and `proptest-regressions/` when reproducing a
failure. Fuzzing is a scheduled signal, not a per-commit gate.
