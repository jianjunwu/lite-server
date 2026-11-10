//! Shared fixture loader and the C1/C2 drivers.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;
use serde_json::Value;

use crate::backend::Backend;
use crate::context::RequestContext;
use crate::runtime::handle;
use crate::testkit::fake_core::FakeCore;
use crate::wire::{InboundPayload, InboundRequest, RequestMeta, WorkerResponse};

/// One shared parity fixture document.
#[derive(Clone, Debug, Deserialize)]
pub struct Fixture {
    pub id: String,
    pub kind: String,
    pub capability: String,
    pub request: FixtureRequest,
    pub expect: FixtureExpect,
    #[serde(default)]
    pub normalize: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct FixtureRequest {
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

#[derive(Clone, Debug, Deserialize)]
pub struct FixtureExpect {
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

impl Fixture {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let raw = std::fs::read_to_string(path.as_ref())
            .map_err(|err| format!("read {}: {err}", path.as_ref().display()))?;
        serde_json::from_str(&raw)
            .map_err(|err| format!("parse {}: {err}", path.as_ref().display()))
    }

    /// Worker-level projection of the fixture request.
    ///
    /// The example `unary_json` fixture is HTTP-shaped; C1/C2 consume the
    /// request body and headers directly, which is what C3 would produce after
    /// transport decoding.
    pub fn to_inbound(&self) -> InboundRequest {
        InboundRequest {
            payload: InboundPayload::Json(self.request.body.clone()),
            meta: RequestMeta {
                request_id: format!("fixture-{}", self.id),
                model: "echo".to_string(),
                ..RequestMeta::default()
            },
        }
    }

    /// Capability flag named by the fixture.
    pub fn capability_set(&self) -> Option<crate::capability::CapabilitySet> {
        crate::capability::CapabilitySet::from_flag(&self.capability)
    }
}

/// Drives a fixture and compares the observable wire projection.
pub struct FixtureRunner;

impl FixtureRunner {
    /// C1: call the backend pipeline directly, no core, no channels.
    pub async fn run_c1<B: Backend>(fixture: &Fixture, backend: &B) -> Result<(), String> {
        let ctx = RequestContext::new(fixture.to_inbound().meta);
        let request = fixture.to_inbound();
        let response = handle(backend, request, &ctx)
            .await
            .map_err(|err| format!("{} (C1): backend error: {err}", fixture.id))?;
        compare(fixture, &response)
    }

    /// C2: same fixture through the in-process fake core.
    pub async fn run_c2(fixture: &Fixture, core: &mut FakeCore) -> Result<(), String> {
        let response = core
            .infer(fixture.to_inbound())
            .await
            .map_err(|err| format!("{} (C2): worker error: {err}", fixture.id))?;
        compare(fixture, &response)
    }
}

fn compare(fixture: &Fixture, response: &WorkerResponse) -> Result<(), String> {
    let mut normalizer = Normalizer::new(&fixture.normalize);

    if response.status_code != fixture.expect.status {
        return Err(format!(
            "{}: status {} != {}",
            fixture.id, response.status_code, fixture.expect.status
        ));
    }

    let mut actual_body: Value = serde_json::from_slice(&response.data)
        .map_err(|err| format!("{}: response body is not JSON: {err}", fixture.id))?;
    let mut expected_body = fixture.expect.body.clone();
    normalizer.normalize(&mut actual_body);
    normalizer.normalize(&mut expected_body);
    if actual_body != expected_body {
        return Err(format!(
            "{}: body {actual_body} != {expected_body}",
            fixture.id
        ));
    }

    for (name, expected) in &fixture.expect.headers {
        let actual = response.headers.get(name).map(str::to_string).or_else(|| {
            (name == "content-type")
                .then(|| response.media_type.clone())
                .flatten()
        });
        if actual.as_deref() != Some(expected.as_str()) {
            return Err(format!(
                "{}: header {name} {actual:?} != {expected:?}",
                fixture.id
            ));
        }
    }

    Ok(())
}

/// Removes fixture-declared non-deterministic fields before comparison.
pub struct Normalizer {
    fields: Vec<String>,
}

impl Normalizer {
    pub fn new(fields: &[String]) -> Self {
        Self {
            fields: fields.to_vec(),
        }
    }

    pub fn normalize(&mut self, value: &mut Value) {
        match value {
            Value::Object(map) => {
                for field in &self.fields {
                    map.remove(field);
                }
                for child in map.values_mut() {
                    self.normalize(child);
                }
            }
            Value::Array(values) => {
                for child in values {
                    self.normalize(child);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::BackendError;
    use serde_json::json;

    #[test]
    fn normalizer_removes_declared_fields_recursively() {
        let mut value = json!({"request_id": "x", "nested": {"trace_id": "y", "keep": 1}});
        Normalizer::new(&["request_id".to_string(), "trace_id".to_string()]).normalize(&mut value);
        assert_eq!(value, json!({"nested": {"keep": 1}}));
    }

    #[test]
    fn unsupported_backend_error_keeps_status() {
        let err = BackendError::unsupported("stream");
        assert_eq!(err.status_code(), Some(501));
    }
}
