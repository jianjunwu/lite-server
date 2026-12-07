//! Custom route declarations and their handler context.
//!
//! The loopback client a route handler uses to reach the core lives in
//! [`crate::server_proxy`], matching Python's `route.py` / `server_proxy.py`
//! boundary.

use std::collections::BTreeMap;

use bytes::Bytes;
use futures::stream::BoxStream;

use crate::context::{Cancellation, RequestState};
use crate::error::BackendError;
use crate::metrics::MetricsHandle;
use crate::server_proxy::ServerProxy;
use crate::wire::{Headers, Method, RequestMeta, WorkerResponse};

/// A route declared after setup and advertised in the handshake.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteDef {
    pub method: Method,
    pub path: &'static str,
}

/// Inbound custom-route request.
#[derive(Clone, Debug, PartialEq)]
pub struct RouteRequest {
    pub method: Method,
    pub path: String,
    pub path_params: BTreeMap<String, String>,
    pub query: BTreeMap<String, String>,
    pub headers: Headers,
    pub body: Bytes,
    pub meta: RequestMeta,
}

/// Route result: one response or an owned stream of encoded responses.
pub enum RouteResponse {
    Unary(WorkerResponse),
    Stream(BoxStream<'static, Result<WorkerResponse, BackendError>>),
}

/// Context for `Backend::handle_route`.
pub struct RouteContext {
    pub meta: RequestMeta,
    pub path_params: BTreeMap<String, String>,
    pub query: BTreeMap<String, String>,
    pub headers: Headers,
    pub server: ServerProxy,
    pub metrics: MetricsHandle,
    pub cancellation: Cancellation,
    /// The request's typed state bag, shared with the callback chain that
    /// ran before the handler (Python `ctx.state` parity for routes).
    pub state: RequestState,
}
