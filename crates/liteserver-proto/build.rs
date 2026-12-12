// The proto is the source of truth under `src/proto/`; regeneration is owned
// by `tools/regen_proto.sh`. This crate generates messages only so the engine
// can depend on them without pulling tonic.
#![allow(clippy::expect_used)]

fn main() {
    // The proto lives outside this package, so Cargo cannot infer the
    // dependency. Without this directive a proto edit does not rebuild the
    // generated Rust and consumers silently compile against stale messages.
    println!("cargo:rerun-if-changed=../../src/proto/liteserver.proto");
    tonic_build::configure()
        .build_server(false)
        .build_client(false)
        .bytes(["."])
        .compile_protos(&["../../src/proto/liteserver.proto"], &["../../src/proto"])
        .expect("Failed to compile protos");
}
