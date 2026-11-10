//! Worker-protocol protobuf messages.
//!
//! Generated from the same schema the core uses; the worker never serves gRPC,
//! so only the data-plane messages are compiled here.

#[allow(clippy::large_enum_variant)]
pub mod liteserver {
    include!(concat!(env!("OUT_DIR"), "/liteserver.rs"));
}
