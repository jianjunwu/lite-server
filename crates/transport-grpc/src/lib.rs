//! gRPC transport adapter: tonic server stack and its TLS incoming stream.
//!
//! Engine modules are re-exported so adapter code keeps its historical
//! `crate::...` paths. The composition root re-exports this crate as
//! `lite_server::grpc` and `lite_server::proto`.

pub use engine::{
    access_control, application, audit, callback, client_ip, config, deadline, domain, ensemble,
    error, inference_queue, metrics, net, registry, request_context, streaming, telemetry,
    transport, validation, worker,
};
pub use transport_common::{admission, rate_limit};

pub mod grpc;
pub mod tls;

/// Composition-state paths used by the admin handlers.
pub mod app {
    pub use transport_common::state;
    pub use transport_common::AppState;
}

/// Shutdown-state path used by the server entry points.
pub mod server {
    pub use transport_common::shutdown::ShutdownState;
}

/// Native codec path used when a request carries no explicit protocol hint.
pub mod protocol {
    pub use codec_native as native;
}

/// Protobuf messages plus the tonic service stubs and reflection descriptor.
pub mod proto {
    pub mod liteserver {
        pub use liteserver_proto::liteserver::*;
        // Generated tonic stubs: every RPC client method returns
        // `Result<_, Status>`; the per-method error contract is tonic's
        // (transport or server-status failure), so the missing-docs lint is
        // allowed on the generated code rather than documented by hand.
        #[allow(clippy::missing_errors_doc)]
        mod generated {
            include!(concat!(env!("OUT_DIR"), "/liteserver.rs"));
        }
        pub use generated::*;
    }

    pub const FILE_DESCRIPTOR_SET: &[u8] =
        include_bytes!(concat!(env!("OUT_DIR"), "/liteserver_descriptor.bin"));
}

#[cfg(test)]
pub(crate) mod python {
    pub(crate) use engine::worker::interpreter::resolve_python_interpreter;
}
