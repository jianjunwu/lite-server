# W7 SDK spike (risk probe)

This crate is the Phase 0 risk probe from
[0.9.0 implementation order](../../.agents/notes/implemented/process/2026-11-10-0-9-0-implementation-order.md).
It exists to answer one question before W13-W19 are scheduled: **does the
proposed `Backend` trait surface compile, stay generic on the hot path, and
remain object-safe at the dynamic edges?**

It is not the production worker. The production crates (`lite-server-worker-protocol`,
`lite-server-worker`, `lite-server-testkit`) land in W6/W7 with the real protobuf
handshake and ZMQ transport.

## Running

The crate is deliberately outside the root cargo workspace; keep its build
artifacts inside the repository's ignored `target/`:

```sh
CARGO_TARGET_DIR=target/w7-spike cargo test --manifest-path spikes/w7-sdk/Cargo.toml
```

The crate has no `axum`, `tonic`, `zmq`, or `lite-server` dependency. Do not add
one; the SDK boundary is part of what the spike verifies.
