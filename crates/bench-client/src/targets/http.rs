//! Unary HTTP target backed by a shared `reqwest` client.

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;

use crate::runner::{RequestError, UnaryTarget};
use crate::spec::Target;
use crate::targets::TargetError;

/// Sends each payload as a JSON POST and waits for the full response body.
pub struct HttpTarget {
    client: reqwest::Client,
    url: String,
}

impl HttpTarget {
    /// Build a client with the target's timeouts and default headers.
    ///
    /// # Errors
    ///
    /// Returns [`TargetError::Build`] when the header map is invalid or the
    /// client cannot be constructed.
    pub fn new(target: &Target) -> Result<Self, TargetError> {
        Ok(Self {
            client: build_client(target, true)?,
            url: target.url.clone(),
        })
    }
}

/// Build a `reqwest` client carrying the target's headers and connect timeout.
///
/// `read_timeout` controls whether the per-request total timeout is applied.
/// Unary requests want it; long-lived SSE streams must not have one, so they
/// enforce an idle timeout while consuming events instead.
pub(crate) fn build_client(
    target: &Target,
    read_timeout: bool,
) -> Result<reqwest::Client, TargetError> {
    let mut headers = HeaderMap::with_capacity(target.headers.len());
    for (name, value) in &target.headers {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
            TargetError::Build(format!("invalid header name {name:?}: {error}"))
        })?;
        let value = HeaderValue::from_str(value).map_err(|error| {
            TargetError::Build(format!("invalid header value {value:?}: {error}"))
        })?;
        headers.insert(name, value);
    }

    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(target.connect_timeout_ms))
        .default_headers(headers);
    if read_timeout {
        builder = builder.timeout(Duration::from_millis(target.read_timeout_ms));
    }
    builder
        .build()
        .map_err(|error| TargetError::Build(format!("failed to build HTTP client: {error}")))
}

#[async_trait::async_trait]
impl UnaryTarget for HttpTarget {
    async fn send(&self, payload: &Value) -> Result<(), RequestError> {
        let response = self
            .client
            .post(&self.url)
            .json(payload)
            .send()
            .await
            .map_err(map_reqwest_error)?;

        // Read the body before classifying the response so the measured time
        // covers the complete response, not just the headers.
        let status = response.status();
        let body = response.bytes().await;

        // The Python engine classifies only 200 as success; match it so
        // parity comparisons do not diverge on other 2xx statuses.
        if status.as_u16() != 200 {
            return Err(RequestError::Status(status.as_u16()));
        }
        body.map_err(map_reqwest_error)?;
        Ok(())
    }
}

pub(crate) fn map_reqwest_error(error: reqwest::Error) -> RequestError {
    if error.is_timeout() {
        RequestError::Timeout
    } else if error.is_connect() {
        RequestError::Connect
    } else {
        RequestError::Transport
    }
}
