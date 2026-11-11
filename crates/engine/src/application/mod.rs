//! Application layer: use cases, the boundary IR, ports, and dependency
//! handles.
//!
//! This module is transport-pure: `tools/check_architecture.py` forbids
//! `axum`/`tonic`/`zmq`/`tower`/`hyper`/`http` and the `http`/`grpc`/
//! `transport` modules here. Codecs and transport adapters depend downward on
//! the types defined here; the composition root (`app`) wires them together.

pub mod admin;
pub mod capability_gate;
pub mod deps;
pub mod execution_context;
pub mod infer_use_case;
pub mod ir;
pub mod model_repository;
pub mod ports;
pub mod request_meta;
pub mod resolved_request;
pub mod stream_port;
pub mod stream_use_case;

pub use deps::InferenceDeps;
pub use ports::{prometheus_metrics, MetricsSink, PrometheusMetrics};
