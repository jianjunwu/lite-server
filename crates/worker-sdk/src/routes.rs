//! Custom route declarations and the loopback `ServerProxy`.

use std::collections::BTreeMap;

use bytes::Bytes;
use futures::stream::BoxStream;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

use crate::context::{Cancellation, RequestState};
use crate::error::BackendError;
use crate::metrics::MetricsHandle;
use crate::scrape::{parse_prometheus_text, MetricSample};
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
    /// The request's typed state bag, shared with the callback chain that
    /// ran before the handler (Python `ctx.state` parity for routes).
    pub state: RequestState,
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
    /// False when the worker was launched without `--server-http`: every
    /// operation fails fast with an actionable error instead of issuing a
    /// request against an empty base.
    available: bool,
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
            available: true,
        }
    }

    /// Proxy for a worker that has no loopback base because the core did not
    /// pass `--server-http`. Every operation returns a clear
    /// [`BackendError::unavailable`] before any network call.
    #[must_use]
    pub fn unavailable() -> Self {
        Self {
            base: String::new(),
            model: String::new(),
            version: None,
            available: false,
        }
    }

    /// Whether the proxy has a loopback base to talk to.
    #[must_use]
    pub fn is_available(&self) -> bool {
        self.available
    }

    fn ensure_available(&self, operation: &str) -> Result<(), BackendError> {
        if self.available {
            return Ok(());
        }
        Err(BackendError::unavailable(format!(
            "server_proxy.{operation} requires the core's loopback address, \
             but the worker was launched without --server-http"
        )))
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
    /// - `unavailable` when the worker has no loopback base or the loopback
    ///   connection or request fails;
    /// - `internal` for a non-http:// base, a request-build failure, or a
    ///   non-2xx reply from the core (the message carries the status and a
    ///   truncated body excerpt).
    pub async fn infer(
        &self,
        model: &str,
        version: Option<&str>,
        body: Bytes,
    ) -> Result<WorkerResponse, BackendError> {
        self.ensure_available("infer")?;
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
    /// `unavailable` when the worker has no loopback base or the loopback
    /// connection or request fails; `internal` when the core replies with a
    /// non-2xx status or a body that is not the expected `{"models": [...]}`
    /// JSON shape.
    pub async fn list_models(&self) -> Result<Vec<ModelInfo>, BackendError> {
        self.ensure_available("list_models")?;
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

    /// Scrape the core's `/metrics` endpoint into typed Prometheus samples.
    ///
    /// # Errors
    ///
    /// `unavailable` when the worker has no loopback base or the loopback
    /// connection or request fails; `internal` when the core replies with a
    /// non-2xx status.
    pub async fn scrape_metrics(&self) -> Result<Vec<MetricSample>, BackendError> {
        self.ensure_available("scrape_metrics")?;
        let reply = self.request("GET", "/metrics", None, "").await?;
        Ok(parse_prometheus_text(&String::from_utf8_lossy(&reply.body)))
    }

    /// Current value of metric `name`, or `None` when absent — Python
    /// `MetricsProxy.query` parity.
    ///
    /// With `labels`, returns the first sample whose label set matches
    /// (exact value equality on each given label). Suited to counters and
    /// gauges; histograms appear as separate `<name>_bucket` / `_sum` /
    /// `_count` samples. Scrapes are live — no caching.
    ///
    /// # Errors
    ///
    /// The same loopback errors as [`Self::scrape_metrics`].
    pub async fn query_metric(
        &self,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Option<f64>, BackendError> {
        let samples = self.scrape_metrics().await?;
        Ok(samples
            .into_iter()
            .find(|sample| {
                sample.name == name
                    && labels.iter().all(|(key, value)| {
                        sample.labels.get(*key).map(String::as_str) == Some(*value)
                    })
            })
            .map(|sample| sample.value))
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
    use crate::error::ErrorKind;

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

    /// Loopback HTTP server answering every request with `body`; the proxy
    /// opens one fresh connection per call, so the listener loops.
    async fn serve_body(body: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    // GET requests carry no body: the end of the headers is
                    // the end of the request.
                    let mut request = Vec::new();
                    let mut chunk = [0u8; 1024];
                    loop {
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(read) => {
                                request.extend_from_slice(&chunk[..read]);
                                if request.windows(4).any(|w| w == b"\r\n\r\n") {
                                    break;
                                }
                            }
                        }
                    }
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/plain; version=0.0.4\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        format!("http://{address}")
    }

    const METRICS_BODY: &str = "\
# HELP lite_requests_total Requests served.
# TYPE lite_requests_total counter
lite_requests_total{model=\"echo\",version=\"1\"} 12
lite_requests_total{model=\"other\",version=\"2\"} 3
lite_queue_depth 4.5
";

    #[tokio::test]
    async fn query_metric_returns_the_first_matching_sample() {
        let proxy = ServerProxy::new(serve_body(METRICS_BODY).await);
        assert!(proxy.is_available());

        let value = proxy
            .query_metric(
                "lite_requests_total",
                &[("model", "echo"), ("version", "1")],
            )
            .await
            .unwrap();
        assert_eq!(value, Some(12.0));

        // Without labels the first sample of that name wins (Python parity).
        let value = proxy
            .query_metric("lite_requests_total", &[])
            .await
            .unwrap();
        assert_eq!(value, Some(12.0));

        let value = proxy.query_metric("lite_queue_depth", &[]).await.unwrap();
        assert_eq!(value, Some(4.5));
    }

    #[tokio::test]
    async fn query_metric_returns_none_when_absent() {
        let proxy = ServerProxy::new(serve_body(METRICS_BODY).await);
        assert_eq!(proxy.query_metric("missing", &[]).await.unwrap(), None);
        assert_eq!(
            proxy
                .query_metric("lite_requests_total", &[("model", "nope")])
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn scrape_metrics_returns_typed_samples() {
        let proxy = ServerProxy::new(serve_body(METRICS_BODY).await);
        let samples = proxy.scrape_metrics().await.unwrap();
        assert_eq!(samples.len(), 3);
        assert_eq!(samples[0].name, "lite_requests_total");
        assert_eq!(
            samples[0].labels.get("model").map(String::as_str),
            Some("echo")
        );
        assert_eq!(samples[0].value, 12.0);
        assert!(samples[2].labels.is_empty());
    }

    #[tokio::test]
    async fn unavailable_proxy_rejects_every_operation_before_the_network() {
        let proxy = ServerProxy::unavailable().for_model("m", Some("1".into()));
        assert!(!proxy.is_available());

        let error = proxy.list_models().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert!(
            error.message().contains("--server-http"),
            "{}",
            error.message()
        );

        let error = proxy.get_model("m").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);

        let error = proxy.infer("other", None, Bytes::new()).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);

        let error = proxy.scrape_metrics().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);

        let error = proxy.query_metric("anything", &[]).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
    }
}
