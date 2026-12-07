//! Minimal native Rust backend for lite-server.
//!
//! The runtime owns argument parsing, the ZMQ/protobuf wire, and the ready
//! handshake. The model implements only its request pipeline and configuration.

use lite_server_worker::{
    Backend, BackendError, CapabilitySet, InboundPayload, InboundRequest, ProtocolCapabilities,
    RequestContext, SetupContext, WorkerBuilder, WorkerResponse,
};

#[derive(Debug)]
struct RustEcho {
    multiplier: i64,
}

impl Default for RustEcho {
    fn default() -> Self {
        Self { multiplier: 1 }
    }
}

impl RustEcho {
    fn input_from_value(value: &serde_json::Value) -> Result<i64, BackendError> {
        value
            .get("input")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| BackendError::invalid_request("`input` must be an integer"))
    }

    fn evaluate(&self, input: i64) -> Result<i64, BackendError> {
        input
            .checked_mul(self.multiplier)
            .ok_or_else(|| BackendError::invalid_request("multiplication exceeds the i64 range"))
    }
}

impl Backend for RustEcho {
    type Input = i64;
    type Output = i64;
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
        if let Some(value) = ctx.config.settings.get("multiplier") {
            self.multiplier = value.as_i64().ok_or_else(|| {
                BackendError::internal("model config `multiplier` must be an integer")
            })?;
        }
        Ok(())
    }

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        let value = match request.payload {
            InboundPayload::Json(value) => value,
            InboundPayload::Raw { bytes, .. } => {
                serde_json::from_slice(&bytes).map_err(|error| {
                    BackendError::invalid_request(format!("payload must be JSON: {error}"))
                })?
            }
            InboundPayload::TritonBinary { head, .. } => head,
        };
        Self::input_from_value(&value)
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        self.evaluate(input)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&serde_json::json!({ "output": output }))
            .map_err(|error| BackendError::internal(format!("encode response: {error}")))
    }
}

fn main() -> Result<(), lite_server_worker::WorkerError> {
    WorkerBuilder::new(RustEcho::default()).run()
}

#[cfg(test)]
mod tests {
    use super::RustEcho;

    #[test]
    fn default_is_identity_until_setup_loads_config() {
        let model = RustEcho::default();
        assert_eq!(model.evaluate(21).expect("identity result fits"), 21);
    }

    #[test]
    fn reads_an_integer_input() {
        let input = RustEcho::input_from_value(&serde_json::json!({ "input": 21 }))
            .expect("integer input is valid");
        assert_eq!(input, 21);
    }

    #[test]
    fn rejects_a_non_integer_input() {
        let error = RustEcho::input_from_value(&serde_json::json!({ "input": 2.5 }))
            .expect_err("fractional input is invalid");
        assert_eq!(error.message(), "`input` must be an integer");
    }

    #[test]
    fn multiplies_by_the_configured_value() {
        let model = RustEcho { multiplier: 3 };
        assert_eq!(model.evaluate(7).expect("result fits"), 21);
    }

    #[test]
    fn rejects_overflow() {
        let model = RustEcho { multiplier: 2 };
        let error = model
            .evaluate(i64::MAX)
            .expect_err("overflow is a request error");
        assert_eq!(error.message(), "multiplication exceeds the i64 range");
    }
}
