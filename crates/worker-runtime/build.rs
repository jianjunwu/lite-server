// A failed proto generation must abort the build; there is no runtime path.
#![allow(clippy::expect_used)]

fn main() {
    // Same schema as the core, message types only: the worker speaks the
    // protobuf data plane over ZMQ and never serves gRPC. Regenerating the
    // messages here keeps the SDK free of a dependency on the core crate.
    println!("cargo:rerun-if-changed=../../src/proto/liteserver.proto");
    prost_build::Config::new()
        .bytes(["."])
        .compile_protos(&["../../src/proto/liteserver.proto"], &["../../src/proto"])
        .expect("Failed to compile worker protos");
}
