//! Standalone codec contract runner.
//!
//! Every shared parity fixture is either checked against the codec registry or
//! explicitly skipped with a reason. A fixture that no codec claims, a codec
//! that decodes into the wrong IR shape, and an encode that differs from the
//! fixture's expected body all fail the contract. The runner is transport-free
//! and process-free, so it runs in the fast test tier.

use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use client_protocol::{
    ClientProtocol, CodecRegistry, EnvelopeMeta, EnvelopePayload, InferOutput, OutputPayload,
    ProtocolBody, ProtocolHeaders,
};
use serde_json::Value;

use crate::fixture::Fixture;
use crate::scripted::ScriptedOpenAiBackend;

/// Outcome of one contract run.
#[derive(Debug, Default, Clone)]
pub struct ContractReport {
    /// Fixture ids that were checked.
    pub checked: Vec<String>,
    /// Fixture ids skipped, with the reason.
    pub skipped: Vec<String>,
    /// Human-readable contract violations.
    pub failures: Vec<String>,
}

impl ContractReport {
    /// Panic with every violation when the contract failed.
    ///
    /// # Panics
    /// Panics when the report contains at least one contract violation in
    /// `failures`; the panic message lists every violation.
    pub fn assert_ok(&self) {
        if !self.failures.is_empty() {
            panic!(
                "codec contract failed ({} checked, {} skipped):\n - {}",
                self.checked.len(),
                self.skipped.len(),
                self.failures.join("\n - ")
            );
        }
    }
}

/// Fixture capabilities that belong to the worker or transport contract
/// rather than a client codec. They are reported as skipped, never silently
/// dropped.
fn skip_reason(fixture: &Fixture) -> Option<&'static str> {
    // Case-table fixtures enumerate per-case requests for their e2e drivers
    // and name no single endpoint, so the codec registry has no path to
    // claim. Worker-contract kinds are skipped below on their own merits.
    if fixture.request_path().is_empty() && !fixture.cases.is_empty() {
        return Some("case-table fixture");
    }
    match fixture.kind.as_str() {
        "callback" | "lifecycle" | "route" | "worker" => Some("worker-contract fixture"),
        _ => match fixture.capability.as_str() {
            "STREAM" => Some("transport streaming-frame fixture"),
            "CUSTOM_ROUTES" | "CALLBACKS" | "FILE_CHANGED" | "lifecycle" => {
                Some("worker-contract fixture")
            }
            _ => None,
        },
    }
}

/// Run the codec contract over `fixtures` using `registry`.
pub fn run_codec_contract(fixtures: &[Fixture], registry: &CodecRegistry) -> ContractReport {
    let mut report = ContractReport::default();
    for fixture in fixtures {
        if let Some(reason) = skip_reason(fixture) {
            report.skipped.push(format!("{}: {reason}", fixture.id));
            continue;
        }
        report.checked.push(fixture.id.clone());
        check_fixture(fixture, registry, &mut report.failures);
    }
    report
}

fn check_fixture(fixture: &Fixture, registry: &CodecRegistry, failures: &mut Vec<String>) {
    let path = fixture.request_path();
    if path.is_empty() {
        failures.push(format!("{}: fixture has no request path", fixture.id));
        return;
    }
    let headers = protocol_headers(fixture);
    let body = request_bytes(fixture);
    let Some(codec) = registry.detect(path, &headers, &body) else {
        failures.push(format!("{}: no codec claims {path}", fixture.id));
        return;
    };
    if let Some(expected) = expected_protocol(path) {
        if codec.protocol() != expected {
            failures.push(format!(
                "{}: {path} claimed by {:?}, expected {:?}",
                fixture.id,
                codec.protocol(),
                expected
            ));
            return;
        }
    }

    if fixture.capability.starts_with("OPENAI.") {
        check_openai_decode(fixture, codec, body, headers, failures);
        check_openai_encode(fixture, registry, failures);
    }
}

fn check_openai_decode(
    fixture: &Fixture,
    codec: &dyn client_protocol::ProtocolCodec,
    body: Vec<u8>,
    headers: ProtocolHeaders,
    failures: &mut Vec<String>,
) {
    let envelope = match codec.decode(
        Bytes::from(body),
        EnvelopeMeta {
            path: fixture.request_path().to_string(),
            protocol: ClientProtocol::OpenAi,
            headers,
            ..EnvelopeMeta::default()
        },
    ) {
        Ok(envelope) => envelope,
        Err(error) => {
            failures.push(format!("{}: decode failed: {error:?}", fixture.id));
            return;
        }
    };
    let ok = match fixture.capability.as_str() {
        "OPENAI.CHAT" | "OPENAI.STREAM" => {
            matches!(envelope.payload, EnvelopePayload::OpenAiChat(_))
        }
        "OPENAI.COMPLETIONS" => matches!(envelope.payload, EnvelopePayload::OpenAiCompletion(_)),
        "OPENAI.EMBEDDINGS" => matches!(envelope.payload, EnvelopePayload::OpenAiEmbedding(_)),
        _ => return,
    };
    if !ok {
        failures.push(format!("{}: decoded into the wrong IR shape", fixture.id));
    }
}

fn check_openai_encode(fixture: &Fixture, registry: &CodecRegistry, failures: &mut Vec<String>) {
    // The streaming fixture's expected frames are a transport concern; only
    // unary OpenAI responses are encoded here.
    if fixture.capability == "OPENAI.STREAM" {
        return;
    }
    let Some(codec) = registry.get(ClientProtocol::OpenAi) else {
        failures.push(format!("{}: OpenAI codec is not registered", fixture.id));
        return;
    };
    let backend = ScriptedOpenAiBackend::new(fixture.clone());
    let payload = match fixture.capability.as_str() {
        "OPENAI.CHAT" => backend.expected_chat().map(OutputPayload::OpenAiChat),
        "OPENAI.COMPLETIONS" => backend
            .expected_completion()
            .map(OutputPayload::OpenAiCompletion),
        "OPENAI.EMBEDDINGS" => backend
            .expected_embeddings()
            .map(OutputPayload::OpenAiEmbedding),
        _ => return,
    };
    let payload = match payload {
        Ok(payload) => payload,
        Err(error) => {
            failures.push(format!(
                "{}: expected body is not typed: {error}",
                fixture.id
            ));
            return;
        }
    };
    let encoded = codec.encode(InferOutput {
        meta: EnvelopeMeta::default(),
        status: 200,
        headers: ProtocolHeaders::default(),
        media_type: None,
        payload,
    });
    let ProtocolBody::Json(value) = encoded.body else {
        failures.push(format!("{}: encoded body is not JSON", fixture.id));
        return;
    };
    if fixture.normalize_value(value) != fixture.normalize_value(fixture.expect["body"].clone()) {
        failures.push(format!(
            "{}: encoded body differs from the fixture expectation",
            fixture.id
        ));
    }
}

fn expected_protocol(path: &str) -> Option<ClientProtocol> {
    // The /v1 surface is unambiguous. A /v2 path alone does not select KServe:
    // its codec requires a Triton binary header or a complete KServe envelope,
    // so a plain JSON body legitimately falls through to the native codec.
    path.starts_with("/v1/").then_some(ClientProtocol::OpenAi)
}

fn protocol_headers(fixture: &Fixture) -> ProtocolHeaders {
    let entries = fixture.request["headers"]
        .as_object()
        .map(|headers| {
            headers
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .as_str()
                        .map(|value| (name.clone(), value.to_string()))
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    ProtocolHeaders::new(entries)
}

fn request_bytes(fixture: &Fixture) -> Vec<u8> {
    if let Some(encoded) = fixture.request["body_base64"].as_str() {
        return STANDARD.decode(encoded).unwrap_or_default();
    }
    let body = fixture.request.get("body").cloned().unwrap_or(Value::Null);
    serde_json::to_vec(&body).unwrap_or_default()
}
