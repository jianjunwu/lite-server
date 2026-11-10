//! Custom route declarations and the loopback `ServerProxy`.

use std::collections::BTreeMap;

use bytes::Bytes;
use futures::stream::BoxStream;

use crate::context::Cancellation;
use crate::error::BackendError;
use crate::metrics::MetricsHandle;
use crate::wire::{Headers, Method, RequestMeta, WorkerResponse};

/// A route declared after setup and advertised in the handshake.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteSpec {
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
}

/// Loopback client over the core's `--server-http` base.
///
/// The SDK does not import core types, so this is a plain HTTP-shaped API.
/// W15 wires the production transport; until then the methods return
/// `unsupported` instead of pretending to work.
#[derive(Clone, Debug)]
pub struct ServerProxy {
    base: String,
}

/// Model metadata returned by the loopback API.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelInfo {
    pub name: String,
    pub version: Option<String>,
}

impl ServerProxy {
    pub fn new(base: impl Into<String>) -> Self {
        Self { base: base.into() }
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub async fn infer(
        &self,
        _model: &str,
        _version: Option<&str>,
        _body: Bytes,
    ) -> Result<WorkerResponse, BackendError> {
        Err(BackendError::unsupported("server_proxy.infer"))
    }

    pub async fn list_models(&self) -> Result<Vec<ModelInfo>, BackendError> {
        Err(BackendError::unsupported("server_proxy.list_models"))
    }

    pub async fn get_model(&self, _model: &str) -> Result<ModelInfo, BackendError> {
        Err(BackendError::unsupported("server_proxy.get_model"))
    }
}
