//! Custom route declarations and the loopback `ServerProxy`.

use std::collections::BTreeMap;

use bytes::Bytes;
use futures::stream::BoxStream;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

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
/// Route handlers may only reach the server this way (the worker process has
/// no other channel); the client speaks HTTP/1.1 over loopback.
#[derive(Clone, Debug)]
pub struct ServerProxy {
    base: String,
    /// The model/version this worker serves. Cross-model inference is allowed,
    /// but self-inference would deadlock a single-worker version, so it is
    /// rejected before the request is sent (Python parity).
    model: String,
    version: Option<String>,
}

/// Model metadata returned by the loopback API.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelInfo {
    pub name: String,
    pub version: Option<String>,
}

/// One raw loopback reply.
struct HttpReply {
    status: u16,
    media_type: Option<String>,
    headers: Headers,
    body: Bytes,
}

impl ServerProxy {
    #[must_use]
    pub fn new(base: impl Into<String>) -> Self {
        Self {
            base: base.into(),
            model: String::new(),
            version: None,
        }
    }

    /// Bind the proxy to the worker's own model so self-inference can be
    /// rejected with an actionable error instead of deadlocking.
    pub fn for_model(mut self, model: impl Into<String>, version: Option<String>) -> Self {
        self.model = model.into();
        self.version = version;
        self
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    /// Run inference on another model through the core's public HTTP surface.
    ///
    /// # Errors
    ///
    /// - `invalid_request` when the target is this worker's own model version
    ///   (rejected before sending to avoid a single-worker deadlock);
    /// - `unavailable` when the loopback connection or request fails;
    /// - `internal` for a non-http:// base, a request-build failure, or a
    ///   non-2xx reply from the core (the message carries the status and a
    ///   truncated body excerpt).
    pub async fn infer(
        &self,
        model: &str,
        version: Option<&str>,
        body: Bytes,
    ) -> Result<WorkerResponse, BackendError> {
        if model == self.model && (version.is_none() || version == self.version.as_deref()) {
            return Err(BackendError::invalid_request(
                "server_proxy.infer: a route handler must not infer its own model version \
                 (single-worker deadlock); call the backend method directly",
            ));
        }
        let path = match version {
            Some(version) => format!("/v2/models/{model}/versions/{version}/infer"),
            None => format!("/v2/models/{model}/infer"),
        };
        let mut reply = self
            .request("POST", &path, Some(body), "application/json")
            .await?;
        let media_type = reply
            .media_type
            .take()
            .or_else(|| Some("application/json".to_string()));
        Ok(WorkerResponse {
            data: reply.body,
            status_code: reply.status,
            headers: reply.headers,
            media_type,
        })
    }

    /// List the models the core reports over the loopback API.
    ///
    /// # Errors
    ///
    /// `unavailable` when the loopback connection or request fails;
    /// `internal` when the core replies with a non-2xx status or a body that
    /// is not the expected `{"models": [...]}` JSON shape.
    pub async fn list_models(&self) -> Result<Vec<ModelInfo>, BackendError> {
        let reply = self.request("GET", "/v2/models", None, "").await?;
        let value: serde_json::Value = serde_json::from_slice(&reply.body).map_err(|error| {
            BackendError::internal(format!("server_proxy.list_models: invalid JSON: {error}"))
        })?;
        let models = value
            .get("models")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| {
                BackendError::internal("server_proxy.list_models: missing models array")
            })?;
        Ok(models
            .iter()
            .filter_map(|model| {
                Some(ModelInfo {
                    name: model.get("name")?.as_str()?.to_string(),
                    version: model
                        .get("version")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                })
            })
            .collect())
    }

    /// Look up one loaded model by name.
    ///
    /// # Errors
    ///
    /// `not_found` when no loaded model has the given name; otherwise the same
    /// loopback and parsing errors as [`Self::list_models`].
    pub async fn get_model(&self, model: &str) -> Result<ModelInfo, BackendError> {
        self.list_models()
            .await?
            .into_iter()
            .find(|candidate| candidate.name == model)
            .ok_or_else(|| BackendError::not_found(format!("model {model:?} is not loaded")))
    }

    /// One HTTP request over a fresh loopback connection.
    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Bytes>,
        content_type: &str,
    ) -> Result<HttpReply, BackendError> {
        let (authority, prefix) = split_base(&self.base)?;
        let uri = format!(
            "http://{authority}{prefix}{}",
            if path.starts_with('/') {
                path.to_string()
            } else {
                format!("/{path}")
            }
        );
        let stream = TcpStream::connect(&authority).await.map_err(|error| {
            BackendError::unavailable(format!("server proxy unreachable at {uri}: {error}"))
        })?;
        let io = TokioIo::new(stream);
        let (mut sender, connection) = hyper::client::conn::http1::handshake(io)
            .await
            .map_err(|error| BackendError::internal(format!("server proxy handshake: {error}")))?;
        tokio::spawn(async move {
            // The connection future drives the exchange; a closed server simply
            // ends the request with the error the caller observes.
            let _ = connection.await;
        });

        let mut builder = Request::builder()
            .method(method)
            .uri(&uri)
            .header("host", authority.as_str());
        if body.is_some() {
            builder = builder.header("content-type", content_type);
        }
        let request = builder
            .body(Full::new(body.unwrap_or_default()))
            .map_err(|error| BackendError::internal(format!("server proxy request: {error}")))?;

        let response: Response<Incoming> = sender.send_request(request).await.map_err(|error| {
            BackendError::unavailable(format!("server proxy request to {uri} failed: {error}"))
        })?;
        let status = response.status();
        let media_type = response
            .headers()
            .get(hyper::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let headers = Headers::from_pairs(response.headers().iter().map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().unwrap_or_default().to_string(),
            )
        }));
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|error| BackendError::unavailable(format!("server proxy body: {error}")))?
            .to_bytes();

        if !status.is_success() {
            let detail = String::from_utf8_lossy(&body);
            let detail = detail.chars().take(500).collect::<String>();
            return Err(BackendError::internal(format!(
                "server returned {} for {uri}: {detail}",
                status.as_u16()
            )));
        }
        Ok(HttpReply {
            status: status.as_u16(),
            media_type,
            headers,
            body,
        })
    }
}

/// Split an `http://host[:port][/prefix]` base into `(authority, prefix)`.
fn split_base(base: &str) -> Result<(String, String), BackendError> {
    let rest = base.strip_prefix("http://").ok_or_else(|| {
        BackendError::internal(format!(
            "server proxy requires an http:// base, got {base:?}"
        ))
    })?;
    let rest = rest.trim_end_matches('/');
    let (authority, prefix) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        return Err(BackendError::internal(
            "server proxy base has no authority".to_string(),
        ));
    }
    Ok((authority.to_string(), prefix.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_splits_into_authority_and_prefix() {
        assert_eq!(
            split_base("http://127.0.0.1:8000").unwrap(),
            ("127.0.0.1:8000".to_string(), String::new())
        );
        assert_eq!(
            split_base("http://127.0.0.1:8000/").unwrap(),
            ("127.0.0.1:8000".to_string(), String::new())
        );
        assert_eq!(
            split_base("http://example/base/").unwrap(),
            ("example".to_string(), "/base".to_string())
        );
        assert!(split_base("https://example").is_err());
        assert!(split_base("http://").is_err());
    }

    #[tokio::test]
    async fn self_inference_is_rejected_before_the_request() {
        let proxy = ServerProxy::new("http://127.0.0.1:1").for_model("m", Some("1".into()));
        let error = proxy.infer("m", Some("1"), Bytes::new()).await.unwrap_err();
        assert_eq!(error.status_code(), Some(400));
        // Another version is allowed through (and fails on connect here).
        let error = proxy.infer("m", Some("2"), Bytes::new()).await.unwrap_err();
        assert_ne!(error.status_code(), Some(400));
    }
}
