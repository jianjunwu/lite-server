# Agent Note: One rustls version and the ring provider only

Status: implemented

## Problem

TLS/mTLS is used by the HTTP and gRPC listeners and by e2e clients. Two failure
modes are structural rather than local:

- rustls 0.23 and a second rustls version in the same graph produce different
  `ServerConfig`/`ClientConfig` types, so a config built for one cannot be passed
  to the other; the failure appears at the mTLS wiring, far from the dependency
  that introduced it.
- aws-lc-rs and ring in the same process make rustls' `builder()` provider
  selection ambiguous and can panic at runtime.

The dependency graph is large (tonic, axum-server, reqwest), so a single
transitive dependency can reintroduce either condition without any direct
dependency change.

## Decision

The tree keeps exactly one rustls version (0.23) and the ring provider:

- `rustls` and `tokio-rustls` use `default-features = false` with the `ring`
  feature;
- `tonic` enables `tls-ring`;
- `axum-server` is built with `default-features = false` and TLS is served
  through a hand-built acceptor/incoming path, because its `tls-rustls` feature
  pulls aws-lc-rs;
- the e2e `reqwest` client uses `rustls-tls-manual-roots`, so tests exercise the
  same stack;
- the `rustls-guard` CI job asserts exactly one rustls version and no aws-lc-rs
  in the graph.

## Alternatives considered

**Allow aws-lc-rs.** It is faster on some platforms and is the upstream default
for some crates, but mixing providers makes `builder()` ambiguous and can panic.
Rejected: process stability beats TLS throughput for this server.

**Allow multiple rustls versions and adapt at the boundary.** The versions have
incompatible config types; bridging them means either a trait layer or
duplicated TLS setup. Rejected: the failure is silent until the mTLS path is
exercised, and the bridge would be permanent complexity.

**Use native-tls for clients.** Rejected: on macOS native-tls cannot import the
EC PKCS#8 identities used by the e2e fixtures, so the test stack would diverge
from production.

## Consequences

The TLS stack is deterministic across server, gRPC, and tests. Dependency bumps
must preserve the single-version and ring-only constraints; a new crate that
drags aws-lc-rs or a second rustls is a CI failure, not a review comment. The
cost is that aws-lc-rs performance is unavailable, and axum-server's convenience
TLS feature cannot be used; the custom acceptor is retained for hot certificate
rotation.

## Verification

- `.github/workflows/checks.yml` job `rustls-guard`:
  `cargo tree -i rustls --all-features` reports one version;
  `cargo tree -i aws-lc-rs --all-features` reports nothing.
- `Cargo.toml` feature declarations for `rustls`, `tokio-rustls`, `tonic`,
  `axum-server`, and `reqwest`.
