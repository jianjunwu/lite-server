//! HTTP transport adapter: axum server, routes, middleware, protocol
//! rendering, and TLS termination.
//!
//! Engine modules are re-exported so adapter code keeps its historical
//! `crate::...` paths while the crate graph stays acyclic. The composition
//! root re-exports this crate as `lite_server::http` / `lite_server::protocol`.

pub use engine::{
    access_control, application, audit, callback, client_ip, config, deadline, domain, ensemble,
    error, inference_queue, metrics, net, registry, request_context, streaming, telemetry,
    transport, validation, worker,
};
pub use transport_common::rate_limit;

pub mod admission;
pub mod http;
pub mod protocol;
pub mod tls;

/// Composition-state paths used by the handlers and their tests.
pub mod app {
    pub use transport_common::state;
    pub use transport_common::AppState;
}

/// Shutdown-state path used by the server entry points.
pub mod server {
    pub use transport_common::shutdown::ShutdownState;
}

/// Protobuf messages used by the streaming handlers.
pub mod proto {
    pub mod liteserver {
        pub use liteserver_proto::liteserver::*;
    }
}

#[cfg(test)]
pub(crate) mod python {
    pub(crate) use engine::worker::interpreter::resolve_python_interpreter;
}
