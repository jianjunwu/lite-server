// The proto is the source of truth under `src/proto/`; regeneration is owned
// by `tools/regen_proto.sh`. Messages come from the prost-only
// `liteserver-proto` crate; this crate adds the tonic service stubs.
#![allow(clippy::expect_used)]

fn main() {
    let descriptor_path =
        std::path::PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR is set by cargo"))
            .join("liteserver_descriptor.bin");
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .bytes(["."])
        .extern_path(".liteserver", "::liteserver_proto::liteserver")
        .file_descriptor_set_path(&descriptor_path)
        .compile_protos(&["../../src/proto/liteserver.proto"], &["../../src/proto"])
        .expect("Failed to compile protos");
}
