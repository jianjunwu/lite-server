//! Regex-scan benchmark backend.
//!
//! The model compiles one pattern at setup and scans an ASCII `text` field on
//! every request. It returns the match count plus a checksum of match start
//! offsets, which keeps the response tiny while still proving both runtimes
//! saw the same matches.

use lite_server_worker::{
    Backend, BackendError, CapabilitySet, InboundPayload, InboundRequest, ProtocolCapabilities,
    RequestContext, SetupContext, StageOutcome, WorkerBuilder, WorkerResponse,
};
use regex::Regex;
use serde_json::{json, Value};

#[derive(Debug)]
struct RegexScan {
    pattern: Option<Regex>,
    /// Full-text scans per request. The core-side per-request cost stays
    /// constant, so a larger value moves the bottleneck into the worker.
    loops: usize,
}

impl Default for RegexScan {
    fn default() -> Self {
        Self {
            pattern: None,
            loops: 1,
        }
    }
}

impl RegexScan {
    fn text_from_value(value: &Value) -> Result<String, BackendError> {
        value
            .get("text")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| BackendError::bad_request("`text` must be a string"))
    }

    fn scan(&self, text: &str) -> Result<Value, BackendError> {
        let pattern = self
            .pattern
            .as_ref()
            .ok_or_else(|| BackendError::internal("regex pattern was not configured"))?;
        let mut count = 0u64;
        let mut checksum = 0u64;
        for _ in 0..self.loops {
            for hit in pattern.find_iter(text) {
                count += 1;
                checksum = checksum.wrapping_add(hit.start() as u64);
            }
        }
        Ok(json!({
            "count": count,
            "checksum": checksum & 0xFFFF_FFFF,
        }))
    }
}

impl Backend for RegexScan {
    type Input = String;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();

    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        protocols: ProtocolCapabilities {
            native: true,
            kserve: true,
            openai: false,
        },
        ..CapabilitySet::none()
    };

    async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
        let source = ctx
            .config
            .get("pattern")
            .and_then(Value::as_str)
            .unwrap_or("ERROR");
        self.pattern = Some(
            Regex::new(source)
                .map_err(|error| BackendError::internal(format!("invalid regex: {error}")))?,
        );
        self.loops = ctx
            .config
            .get("loops")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            .clamp(1, 10_000) as usize;
        Ok(())
    }

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Self::text_from_value(&value),
            InboundPayload::Raw { bytes, .. } => {
                let value: Value = serde_json::from_slice(&bytes).map_err(|error| {
                    BackendError::bad_request(format!("payload must be JSON: {error}"))
                })?;
                Self::text_from_value(&value)
            }
            InboundPayload::TritonBinary { head, .. } => Self::text_from_value(&head),
        }
        .map(StageOutcome::Value)
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        self.scan(&input).map(StageOutcome::Value)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output)
            .map_err(|error| BackendError::internal(format!("encode response: {error}")))
    }
}

fn main() -> Result<(), lite_server_worker::WorkerError> {
    WorkerBuilder::new(RegexScan::default()).run()
}

#[cfg(test)]
mod tests {
    use super::RegexScan;
    use regex::Regex;
    use serde_json::json;

    fn model(pattern: &str) -> RegexScan {
        RegexScan {
            pattern: Some(Regex::new(pattern).expect("test pattern")),
            loops: 1,
        }
    }

    #[test]
    fn counts_matches_and_checksums_offsets() {
        let output = model("ab").scan("ab x ab").expect("scan");
        assert_eq!(output, json!({"count": 2, "checksum": 5}));
    }

    #[test]
    fn rejects_a_missing_text_field() {
        let error =
            RegexScan::text_from_value(&json!({"input": "no text"})).expect_err("text is required");
        assert_eq!(error.detail(), "`text` must be a string");
    }
}
