//! Generated protobuf messages for the liteserver gRPC surface.
//!
//! Messages live in this prost-only crate so the engine can share the wire
//! types without depending on tonic. The generated service stubs stay in the
//! composition root, which re-exports these messages under
//! `lite_server::proto::liteserver`.

#![allow(clippy::large_enum_variant)]

pub mod liteserver {
    include!(concat!(env!("OUT_DIR"), "/liteserver.rs"));
}
