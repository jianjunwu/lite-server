//! Loopback `ServerProxy` used by custom route handlers.
//!
//! The SDK does not import core types, so this is a plain HTTP-shaped API.
//! Route handlers may only reach the server this way (the worker process has
//! no other channel); the client speaks HTTP/1.1 over loopback.
//!
//! The operations are grouped by concern, matching Python's
//! `ctx.server.registry` / `ctx.server.metrics` / `ctx.server.inference`
//! views.

use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

use crate::error::BackendError;
use crate::scrape::{parse_prometheus_text, MetricSample};
use crate::wire::{Headers, WorkerResponse};

/// Correlation headers copied from the inbound request onto every loopback
/// call, mirroring Python `server_proxy._propagation_headers`. Only these
/// names may cross the loopback boundary: the builder filters against this
/// list so a handler can never forward arbitrary client headers.
pub const PROPAGATION_HEADERS: [&str; 4] = [
    "x-request-id",
    "x-client-request-id",
    "traceparent",
    "tracestate",
];

/// Python `server_proxy.REGISTRY_TIMEOUT_S` parity: registry and metrics
/// lookups should resolve fast, so a wedged or queued core cannot park a
/// route handler indefinitely.
const DEFAULT_REGISTRY_TIMEOUT: Duration = Duration::from_secs(10);
/// Python `server_proxy.INFER_TIMEOUT_S` parity: cross-model inference may
/// legitimately take long (LLM generation); the core still bounds it by its
/// own request timeout.
const DEFAULT_INFER_TIMEOUT: Duration = Duration::from_secs(600);

/// Environment variable the core sets per worker process with a 256-bit
/// loopback credential. It is never placed in argv, logs, or error bodies.
pub const WORKER_TOKEN_ENV: &str = "LITESERVER_WORKER_TOKEN";
/// Header carrying [`WORKER_TOKEN_ENV`] on loopback calls.
pub const WORKER_TOKEN_HEADER: &str = "x-lite-worker-token";

/// Where a [`ServerProxy`] finds its worker credential.
#[derive(Clone, Debug)]
enum WorkerTokenSource {
    /// Read the process environment on every call, so a re-exec'd or
    /// long-lived proxy observes the current value (production).
    Environment,
    /// Explicit value supplied through [`ServerProxy::with_worker_token`]
    /// (tests, or a caller that already resolved the credential).
    Fixed(Option<String>),
}

impl WorkerTokenSource {
    fn resolve(&self) -> Option<String> {
        let value = match self {
            Self::Environment => std::env::var(WORKER_TOKEN_ENV).ok(),
            Self::Fixed(value) => value.clone(),
        };
        value.filter(|token| !token.is_empty())
    }
}

/// Loopback client over the core's `--server-http` base.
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
    /// Bounds registry/metrics calls; see [`DEFAULT_REGISTRY_TIMEOUT`].
    registry_timeout: Duration,
    /// Bounds cross-model inference; see [`DEFAULT_INFER_TIMEOUT`].
    infer_timeout: Duration,
    /// Trusted correlation headers applied to every loopback request. Only
    /// [`PROPAGATION_HEADERS`] survive construction.
    propagation: Headers,
    /// Credential presented on every loopback call; see [`WorkerTokenSource`].
    worker_token: WorkerTokenSource,
}

/// Model metadata returned by the loopback API.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelInfo {
    pub name: String,
    pub version: Option<String>,
}

/// Registry view: the loaded-model listing the core reports.
pub struct RegistryProxy<'a> {
    proxy: &'a ServerProxy,
}

/// Metrics view: typed Prometheus samples from the core's `/metrics`.
pub struct MetricsProxy<'a> {
    proxy: &'a ServerProxy,
}

/// Inference view: call another model through the core's public HTTP surface.
pub struct InferenceProxy<'a> {
    proxy: &'a ServerProxy,
}

/// One raw loopback reply.
struct HttpReply {
    status: u16,
    media_type: Option<String>,
    headers: Headers,
    body: Bytes,
}

/// Preserve the upstream status on a non-2xx loopback reply so a route
/// handler can tell an upstream 404/429 from a real server fault. A 5xx is
/// still an internal failure: the only loopback peer is this server. The
/// caller passes an already bounded/desensitized detail.
fn upstream_error(status: u16, detail: String) -> BackendError {
    match status {
        400 => BackendError::bad_request(detail),
        401 => BackendError::unauthorized(detail),
        403 => BackendError::forbidden(detail),
        404 => BackendError::not_found(detail),
        500..=599 => BackendError::internal(detail),
        other => BackendError::model_error(other, detail),
    }
}

impl ServerProxy {
    #[must_use]
    pub fn new(base: impl Into<String>) -> Self {
        Self {
            base: base.into(),
            model: String::new(),
            version: None,
            available: true,
            registry_timeout: DEFAULT_REGISTRY_TIMEOUT,
            infer_timeout: DEFAULT_INFER_TIMEOUT,
            propagation: Headers::new(),
            worker_token: WorkerTokenSource::Environment,
        }
    }

    /// Override the worker credential resolved for loopback calls.
    ///
    /// Production uses [`WorkerTokenSource::Environment`] (the core's
    /// per-worker variable, read per call); this builder lets tests pin a
    /// value, or force `None` so the ambient environment cannot leak in.
    #[must_use]
    pub fn with_worker_token(mut self, token: Option<String>) -> Self {
        self.worker_token = WorkerTokenSource::Fixed(token.filter(|t| !t.is_empty()));
        self
    }

    /// Attach trusted correlation headers to every loopback call.
    ///
    /// Callers hand over the current request's request id and W3C trace
    /// context; the filter against [`PROPAGATION_HEADERS`] is the security
    /// boundary, so an inbound header set can be passed as-is and only those
    /// names travel. Duplicate names keep the last value.
    #[must_use]
    pub fn with_propagation<I, K, V>(mut self, headers: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut pairs: Vec<(String, String)> = Vec::new();
        for (name, value) in headers {
            let name = name.into();
            if !PROPAGATION_HEADERS
                .iter()
                .any(|allowed| name.eq_ignore_ascii_case(allowed))
            {
                continue;
            }
            let value = value.into();
            if let Some(existing) = pairs
                .iter_mut()
                .find(|(key, _)| key.eq_ignore_ascii_case(&name))
            {
                existing.1 = value;
            } else {
                pairs.push((name, value));
            }
        }
        self.propagation = Headers::from_pairs(pairs);
        self
    }

    /// Override the per-call bounds. Registry and metrics share the first
    /// value, cross-model inference uses the second (the same split Python's
    /// `REGISTRY_TIMEOUT_S` / `INFER_TIMEOUT_S` constants expose). Kept as a
    /// builder so tests can inject short bounds without changing
    /// [`Self::new`].
    #[must_use]
    pub fn with_timeouts(mut self, registry: Duration, inference: Duration) -> Self {
        self.registry_timeout = registry;
        self.infer_timeout = inference;
        self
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
            registry_timeout: DEFAULT_REGISTRY_TIMEOUT,
            infer_timeout: DEFAULT_INFER_TIMEOUT,
            propagation: Headers::new(),
            worker_token: WorkerTokenSource::Environment,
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

    /// Registry operations: list loaded models and look one up by name.
    #[must_use]
    pub fn registry(&self) -> RegistryProxy<'_> {
        RegistryProxy { proxy: self }
    }

    /// Metrics operations: scrape and query the core's Prometheus surface.
    #[must_use]
    pub fn metrics(&self) -> MetricsProxy<'_> {
        MetricsProxy { proxy: self }
    }

    /// Inference operations: call another model through the core.
    #[must_use]
    pub fn inference(&self) -> InferenceProxy<'_> {
        InferenceProxy { proxy: self }
    }

    /// One HTTP request over a fresh loopback connection.
    ///
    /// Connect, response headers, and body are each bounded by `timeout`: a
    /// core loopback that accepts the connection but never replies (overloaded,
    /// queued, or wedged) must fail the route handler instead of parking it
    /// indefinitely. Dropping the future on timeout drops the socket, so the
    /// connection closes with it.
    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Bytes>,
        content_type: &str,
        timeout: Duration,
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
        let stream = tokio::time::timeout(timeout, TcpStream::connect(&authority))
            .await
            .map_err(|_| {
                BackendError::unavailable(format!(
                    "server proxy timed out after {timeout:?} connecting to {uri}"
                ))
            })?
            .map_err(|error| {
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
        // Trusted correlation travels on every call so the core can tie a
        // route handler's loopback traffic to the originating request.
        for (name, value) in self.propagation.iter() {
            builder = builder.header(name, value);
        }
        // The worker credential is added from its sole source, after the
        // propagation filter, so a handler cannot smuggle a different value
        // through the inbound headers. An absent/empty token sends nothing.
        if let Some(token) = self.worker_token.resolve() {
            builder = builder.header(WORKER_TOKEN_HEADER, token);
        }
        if body.is_some() {
            builder = builder.header("content-type", content_type);
        }
        let request = builder
            .body(Full::new(body.unwrap_or_default()))
            .map_err(|error| BackendError::internal(format!("server proxy request: {error}")))?;

        let response: Response<Incoming> =
            tokio::time::timeout(timeout, sender.send_request(request))
                .await
                .map_err(|_| {
                    BackendError::unavailable(format!(
                        "server proxy timed out after {timeout:?} waiting for a response from {uri}"
                    ))
                })?
                .map_err(|error| {
                    BackendError::unavailable(format!(
                        "server proxy request to {uri} failed: {error}"
                    ))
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
        let body = tokio::time::timeout(timeout, response.into_body().collect())
            .await
            .map_err(|_| {
                BackendError::unavailable(format!(
                    "server proxy timed out after {timeout:?} reading the body from {uri}"
                ))
            })?
            .map_err(|error| BackendError::unavailable(format!("server proxy body: {error}")))?
            .to_bytes();

        if !status.is_success() {
            let detail = String::from_utf8_lossy(&body);
            let detail = detail.chars().take(500).collect::<String>();
            return Err(upstream_error(
                status.as_u16(),
                format!("server returned {} for {uri}: {detail}", status.as_u16()),
            ));
        }
        Ok(HttpReply {
            status: status.as_u16(),
            media_type,
            headers,
            body,
        })
    }
}

impl RegistryProxy<'_> {
    /// List the models the core reports over the loopback API.
    ///
    /// # Errors
    ///
    /// `unavailable` when the worker has no loopback base or the loopback
    /// connection or request fails; the upstream status class when the core
    /// replies with a non-2xx status (a 4xx keeps its code); `internal` for a
    /// body that is not the expected `{"models": [...]}` JSON shape.
    pub async fn list_loaded(&self) -> Result<Vec<ModelInfo>, BackendError> {
        self.proxy.ensure_available("registry.list_loaded")?;
        let reply = self
            .proxy
            .request("GET", "/v2/models", None, "", self.proxy.registry_timeout)
            .await?;
        let value: serde_json::Value = serde_json::from_slice(&reply.body).map_err(|error| {
            BackendError::internal(format!(
                "server_proxy.registry.list_loaded: invalid JSON: {error}"
            ))
        })?;
        let models = value
            .get("models")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| {
                BackendError::internal("server_proxy.registry.list_loaded: missing models array")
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
    /// loopback and parsing errors as [`Self::list_loaded`].
    pub async fn get(&self, name: &str) -> Result<ModelInfo, BackendError> {
        self.list_loaded()
            .await?
            .into_iter()
            .find(|candidate| candidate.name == name)
            .ok_or_else(|| BackendError::not_found(format!("model {name:?} is not loaded")))
    }
}

impl MetricsProxy<'_> {
    /// Scrape the core's `/metrics` endpoint into typed Prometheus samples.
    ///
    /// # Errors
    ///
    /// `unavailable` when the worker has no loopback base or the loopback
    /// connection or request fails; the upstream status class when the core
    /// replies with a non-2xx status (a 4xx keeps its code).
    pub async fn scrape(&self) -> Result<Vec<MetricSample>, BackendError> {
        self.proxy.ensure_available("metrics.scrape")?;
        let reply = self
            .proxy
            .request("GET", "/metrics", None, "", self.proxy.registry_timeout)
            .await?;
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
    /// The same loopback errors as [`Self::scrape`].
    pub async fn query(
        &self,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Option<f64>, BackendError> {
        let samples = self.scrape().await?;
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
}

impl InferenceProxy<'_> {
    /// Run inference on another model through the core's public HTTP surface.
    ///
    /// # Errors
    ///
    /// - `bad_request` when the target is this worker's own model version
    ///   (rejected before sending to avoid a single-worker deadlock);
    /// - `unavailable` when the worker has no loopback base or the loopback
    ///   connection or request fails;
    /// - the upstream status class for a non-2xx reply from the core (a 4xx
    ///   keeps its code, a 5xx is [`BackendError::internal`]); the message
    ///   carries a truncated, desensitized body excerpt;
    /// - `internal` for a non-http:// base or a request-build failure.
    pub async fn infer(
        &self,
        model: &str,
        version: Option<&str>,
        body: Bytes,
    ) -> Result<WorkerResponse, BackendError> {
        let proxy = self.proxy;
        proxy.ensure_available("inference.infer")?;
        if model == proxy.model && (version.is_none() || version == proxy.version.as_deref()) {
            return Err(BackendError::bad_request(
                "server_proxy.infer: a route handler must not infer its own model version \
                 (single-worker deadlock); call the backend method directly",
            ));
        }
        let path = match version {
            Some(version) => format!("/v2/models/{model}/versions/{version}/infer"),
            None => format!("/v2/models/{model}/infer"),
        };
        let mut reply = proxy
            .request(
                "POST",
                &path,
                Some(body),
                "application/json",
                proxy.infer_timeout,
            )
            .await?;
        let media_type = reply
            .media_type
            .take()
            .or_else(|| Some("application/json".to_string()));
        Ok(WorkerResponse {
            content: reply.body,
            status_code: reply.status,
            headers: reply.headers,
            media_type,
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
    use std::time::Duration;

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
        let error = proxy
            .inference()
            .infer("m", Some("1"), Bytes::new())
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(400));
        // Another version is allowed through (and fails on connect here).
        let error = proxy
            .inference()
            .infer("m", Some("2"), Bytes::new())
            .await
            .unwrap_err();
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

    /// Loopback server answering every request with an arbitrary status and
    /// body, so tests can assert how the proxy maps non-2xx replies.
    async fn serve_status(status: u16, body: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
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
                    let reason = match status {
                        404 => "Not Found",
                        429 => "Too Many Requests",
                        500 => "Internal Server Error",
                        _ => "Error",
                    };
                    let response = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: text/plain\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        format!("http://{address}")
    }

    #[tokio::test]
    async fn upstream_404_keeps_its_status_and_kind() {
        let proxy = ServerProxy::new(serve_status(404, "no such model").await)
            .with_worker_token(Some("secret-worker-token".to_string()));

        let error = proxy.registry().get("missing").await.unwrap_err();
        assert_eq!(error.status_code(), Some(404));
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert!(error.detail().contains("no such model"), "{error}");
        assert!(
            !error.detail().contains("secret-worker-token")
                && !error.detail().contains("x-lite-worker-token"),
            "the error must not leak the worker credential or request headers: {error}"
        );
    }

    #[tokio::test]
    async fn upstream_429_is_distinguishable_from_a_server_fault() {
        let proxy = ServerProxy::new(serve_status(429, "slow down").await).with_worker_token(None);

        let error = proxy.registry().list_loaded().await.unwrap_err();
        assert_eq!(error.status_code(), Some(429));
        assert_ne!(error.kind(), ErrorKind::Internal);
        assert!(error.detail().contains("slow down"), "{error}");
    }

    #[tokio::test]
    async fn upstream_500_still_maps_to_an_internal_failure() {
        let proxy = ServerProxy::new(serve_status(500, "boom").await);

        let error = proxy.metrics().scrape().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
        assert_eq!(error.status_code(), Some(500));
    }

    const METRICS_BODY: &str = "\
# HELP lite_requests_total Requests served.
# TYPE lite_requests_total counter
lite_requests_total{model=\"echo\",version=\"1\"} 12
lite_requests_total{model=\"other\",version=\"2\"} 3
lite_queue_depth 4.5
";

    /// Loopback server that reports the lowercased request head for every call
    /// and then answers with an empty 200, so a test can inspect the exact
    /// headers the proxy sent.
    async fn serve_capturing_headers() -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let sender = sender.clone();
                tokio::spawn(async move {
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
                    let _ = sender.send(String::from_utf8_lossy(&request).to_lowercase());
                    let response = "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\n\
                                    content-length: 0\r\nconnection: close\r\n\r\n";
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        (format!("http://{address}"), receiver)
    }

    #[tokio::test]
    async fn propagation_headers_are_applied_to_every_loopback_call() {
        let (base, mut captured) = serve_capturing_headers().await;
        let proxy = ServerProxy::new(base)
            .with_propagation([
                ("x-request-id", "req-1"),
                ("x-client-request-id", "req-1"),
                (
                    "traceparent",
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                ),
                ("tracestate", "vendor=one"),
                ("x-untrusted", "must-not-forward"),
                // A route handler must not be able to smuggle a different worker
                // credential through the inbound header set.
                ("x-lite-worker-token", "smuggled"),
            ])
            .with_worker_token(Some("proxy-token".to_string()));

        proxy.metrics().scrape().await.unwrap();
        let head = captured.recv().await.unwrap();
        assert!(head.contains("x-request-id: req-1"), "{head}");
        assert!(head.contains("x-client-request-id: req-1"), "{head}");
        assert!(
            head.contains("traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            "{head}"
        );
        assert!(head.contains("tracestate: vendor=one"), "{head}");
        assert!(
            !head.contains("x-untrusted"),
            "only the trusted propagation names may cross the loopback: {head}"
        );
        assert!(
            head.contains("x-lite-worker-token: proxy-token"),
            "the proxy's own credential is sent: {head}"
        );
        assert!(
            !head.contains("smuggled"),
            "a propagation header must never override the worker credential: {head}"
        );
    }

    #[tokio::test]
    async fn worker_token_is_omitted_when_absent_or_empty() {
        for label in ["absent", "empty"] {
            let (base, mut captured) = serve_capturing_headers().await;
            let token = if label == "empty" {
                Some(String::new())
            } else {
                None
            };
            let proxy = ServerProxy::new(base).with_worker_token(token);

            proxy.metrics().scrape().await.unwrap();
            let head = captured.recv().await.unwrap();
            assert!(
                !head.contains("x-lite-worker-token"),
                "an {label} token must send no credential header: {head}"
            );
        }
    }

    /// The production path (`new`) reads the variable per call, so a worker
    /// that re-execs or sets it later is observed without rebuilding the
    /// proxy. Serialized through a module-local lock because the environment
    /// is process-global; the guard is intentionally held across awaits so no
    /// other env-mutating test can interleave.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn worker_token_is_read_from_the_environment_per_call() {
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        std::env::set_var(WORKER_TOKEN_ENV, "env-token");
        let (base, mut captured) = serve_capturing_headers().await;
        let proxy = ServerProxy::new(base);
        proxy.metrics().scrape().await.unwrap();
        let head = captured.recv().await.unwrap();
        assert!(
            head.contains("x-lite-worker-token: env-token"),
            "the environment credential must be sent: {head}"
        );

        std::env::remove_var(WORKER_TOKEN_ENV);
        let (base, mut captured) = serve_capturing_headers().await;
        let proxy = ServerProxy::new(base);
        proxy.metrics().scrape().await.unwrap();
        let head = captured.recv().await.unwrap();
        assert!(
            !head.contains("x-lite-worker-token"),
            "an unset environment variable must send no credential header: {head}"
        );
    }

    #[tokio::test]
    async fn a_proxy_without_propagation_sends_no_correlation_headers() {
        let (base, mut captured) = serve_capturing_headers().await;
        let proxy = ServerProxy::new(base);

        proxy.metrics().scrape().await.unwrap();
        let head = captured.recv().await.unwrap();
        assert!(!head.contains("x-request-id"), "{head}");
        assert!(!head.contains("x-client-request-id"), "{head}");
        assert!(!head.contains("traceparent"), "{head}");
        assert!(!head.contains("tracestate"), "{head}");
    }

    #[tokio::test]
    async fn query_metric_returns_the_first_matching_sample() {
        let proxy = ServerProxy::new(serve_body(METRICS_BODY).await);
        assert!(proxy.is_available());

        let value = proxy
            .metrics()
            .query(
                "lite_requests_total",
                &[("model", "echo"), ("version", "1")],
            )
            .await
            .unwrap();
        assert_eq!(value, Some(12.0));

        // Without labels the first sample of that name wins (Python parity).
        let value = proxy
            .metrics()
            .query("lite_requests_total", &[])
            .await
            .unwrap();
        assert_eq!(value, Some(12.0));

        let value = proxy
            .metrics()
            .query("lite_queue_depth", &[])
            .await
            .unwrap();
        assert_eq!(value, Some(4.5));
    }

    #[tokio::test]
    async fn query_metric_returns_none_when_absent() {
        let proxy = ServerProxy::new(serve_body(METRICS_BODY).await);
        assert_eq!(proxy.metrics().query("missing", &[]).await.unwrap(), None);
        assert_eq!(
            proxy
                .metrics()
                .query("lite_requests_total", &[("model", "nope")])
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn scrape_metrics_returns_typed_samples() {
        let proxy = ServerProxy::new(serve_body(METRICS_BODY).await);
        let samples = proxy.metrics().scrape().await.unwrap();
        assert_eq!(samples.len(), 3);
        assert_eq!(samples[0].name, "lite_requests_total");
        assert_eq!(
            samples[0].labels.get("model").map(String::as_str),
            Some("echo")
        );
        assert_eq!(samples[0].value, 12.0);
        assert!(samples[2].labels.is_empty());
    }

    /// Loopback server that accepts connections and then never reads or
    /// answers: the client connects, sends, and then waits for a response
    /// forever unless its own timeout fires.
    async fn serve_silence() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            // Hold every accepted socket open without servicing it.
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        format!("http://{address}")
    }

    /// Loopback server that sends response headers promising a body, then
    /// stalls without ever sending it.
    async fn serve_headers_without_body() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut chunk = [0u8; 1024];
                    let _ = socket.read(&mut chunk).await;
                    let _ = socket
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 64\r\n\r\n")
                        .await;
                    // Keep the connection open with a body that never arrives.
                    std::future::pending::<()>().await;
                });
            }
        });
        format!("http://{address}")
    }

    #[tokio::test]
    async fn registry_request_times_out_when_the_loopback_peer_never_responds() {
        let proxy = ServerProxy::new(serve_silence().await)
            .with_timeouts(Duration::from_millis(50), Duration::from_millis(50));

        let outcome = tokio::time::timeout(Duration::from_secs(2), proxy.metrics().scrape())
            .await
            .expect("the loopback call must be bounded by its timeout, not hang");
        let error = outcome.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert!(error.detail().contains("timed out"), "{}", error.detail());
    }

    #[tokio::test]
    async fn inference_times_out_when_the_loopback_peer_never_responds() {
        let proxy = ServerProxy::new(serve_silence().await)
            .with_timeouts(Duration::from_millis(50), Duration::from_millis(50));

        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            proxy.inference().infer("other", None, Bytes::new()),
        )
        .await
        .expect("inference must be bounded by its timeout, not hang");
        let error = outcome.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert!(error.detail().contains("timed out"), "{}", error.detail());
    }

    #[tokio::test]
    async fn body_read_times_out_when_the_peer_stalls_mid_response() {
        let proxy = ServerProxy::new(serve_headers_without_body().await)
            .with_timeouts(Duration::from_millis(50), Duration::from_millis(50));

        let outcome = tokio::time::timeout(Duration::from_secs(2), proxy.metrics().scrape())
            .await
            .expect("body collection must be bounded by its timeout, not hang");
        let error = outcome.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert!(error.detail().contains("timed out"), "{}", error.detail());
    }

    #[tokio::test]
    async fn short_timeouts_do_not_affect_a_prompt_response() {
        let proxy = ServerProxy::new(serve_body(METRICS_BODY).await)
            .with_timeouts(Duration::from_millis(500), Duration::from_millis(500));
        let samples = proxy.metrics().scrape().await.unwrap();
        assert_eq!(samples.len(), 3);
    }

    #[tokio::test]
    async fn unavailable_proxy_rejects_every_operation_before_the_network() {
        let proxy = ServerProxy::unavailable().for_model("m", Some("1".into()));
        assert!(!proxy.is_available());

        let error = proxy.registry().list_loaded().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert!(
            error.detail().contains("--server-http"),
            "{}",
            error.detail()
        );
        assert!(
            error.detail().contains("server_proxy.registry.list_loaded"),
            "{}",
            error.detail()
        );

        let error = proxy.registry().get("m").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);

        let error = proxy
            .inference()
            .infer("other", None, Bytes::new())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);

        let error = proxy.metrics().scrape().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);

        let error = proxy.metrics().query("anything", &[]).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unavailable);
    }
}
