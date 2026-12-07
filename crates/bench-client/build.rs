// The proto is the source of truth under `src/proto/`; messages come from the
// prost-only `liteserver-proto` crate. This crate generates both the tonic
// client the binary drives and the server stub the integration tests stand up.
#![allow(clippy::expect_used)]

fn main() {
    println!("cargo:rerun-if-changed=../../src/proto/liteserver.proto");
    tonic_build::configure()
        .bytes(["."])
        .extern_path(".liteserver", "::liteserver_proto::liteserver")
        .build_client(true)
        .build_server(true)
        .compile_protos(&["../../src/proto/liteserver.proto"], &["../../src/proto"])
        .expect("Failed to compile protos");
}
