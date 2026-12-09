//! Built-in JSON Schema validator callback.
//!
//! Rust counterpart of Python's `lite_server.callbacks.JsonSchemaValidator`:
//! the schemas describe the **wire payload** — what the client sends and what
//! the client receives — and both are compiled once at construction, so the
//! request hot path never re-compiles. An invalid request is rejected with
//! the same structured 400 Python raises (`invalid_request_error`, `param` is
//! the JSON Pointer to the failing location prefixed `body/`); an invalid
//! unary/batch/route response fails the same way after `encode_response`.
//! Streaming chunks (stream/bidi/decoupled/continuous batching) are partial
//! payloads and are never validated, mirroring Python's `ctx.mode` check.
//!
//! Available with the `json-schema` feature; the schema draft is detected
//! from `$schema` (default Draft 7, like Python) and a malformed schema fails
//! loudly at construction — a silent skip would mean validation never ran.

use async_trait::async_trait;
use serde_json::Value;

use crate::backend::Backend;
use crate::callbacks::{Callback, CallbackFlow};
use worker_sdk::context::{RequestContext, RequestMode};
use worker_sdk::error::BackendError;
use worker_sdk::wire::{InboundPayload, InboundRequest, WorkerResponse};

/// Construction-time failure: the schema is malformed for its draft.
///
/// Python parity: `JsonSchemaValidator` runs `check_schema` at construction,
/// so an invalid schema is a load-time error, never a per-request surprise.
#[derive(Debug)]
pub struct JsonSchemaError {
    message: String,
}

impl JsonSchemaError {
    fn new(side: &str, message: impl std::fmt::Display) -> Self {
        Self {
            message: format!("invalid {side} schema: {message}"),
        }
    }
}

impl std::fmt::Display for JsonSchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JsonSchemaError {}

/// One compiled schema plus the root-`type` facts the non-JSON rules need.
struct CompiledSchema {
    validator: jsonschema::Validator,
    /// Top-level `type` values declared by the schema (empty when untyped).
    root_types: Vec<String>,
}

impl CompiledSchema {
    /// Compile one optional schema. Python truthiness parity: an empty
    /// object (or `false`) schema means "no validation", not "reject
    /// everything" — the constructor skips it like a missing one.
    fn compile(schema: Option<&Value>, side: &str) -> Result<Option<Self>, JsonSchemaError> {
        let Some(schema) = schema else {
            return Ok(None);
        };
        match schema {
            Value::Object(map) if map.is_empty() => return Ok(None),
            Value::Bool(false) => return Ok(None),
            _ => {}
        }
        // `check_schema` parity: validate against the draft's meta-schema
        // before compiling. Without `$schema` the default draft is Draft 7
        // (Python `validator_for(schema, default=Draft7Validator)`); the
        // jsonschema crate would default to 2020-12, so both the meta check
        // and the compile pin Draft 7 explicitly in that case.
        let meta_result = if schema.get("$schema").is_some() {
            jsonschema::meta::validate(schema)
        } else {
            jsonschema::draft7::meta::validate(schema)
        };
        if let Err(error) = meta_result {
            return Err(JsonSchemaError::new(side, error));
        }
        let validator = if schema.get("$schema").is_some() {
            jsonschema::validator_for(schema)
        } else {
            jsonschema::options()
                .with_draft(jsonschema::Draft::Draft7)
                .build(schema)
        }
        .map_err(|error| JsonSchemaError::new(side, error))?;
        let root_types = match schema.get("type") {
            Some(Value::String(single)) => vec![single.clone()],
            Some(Value::Array(list)) => list
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect(),
            _ => Vec::new(),
        };
        Ok(Some(Self {
            validator,
            root_types,
        }))
    }

    fn root_declares_object_or_array(&self) -> bool {
        self.root_types
            .iter()
            .any(|t| t == "object" || t == "array")
    }

    /// Validate a parsed JSON value and map the best-match error to the
    /// structured 400 Python raises. `skip_non_json` is the response-side
    /// rule: an object/array schema does not apply to a scalar payload
    /// (Python `isinstance(value, (dict, list))` check).
    fn validate_json(&self, value: &Value, skip_non_json: bool) -> Result<(), BackendError> {
        if skip_non_json
            && self.root_declares_object_or_array()
            && !value.is_object()
            && !value.is_array()
        {
            return Ok(());
        }
        match best_error(&self.validator, value) {
            None => Ok(()),
            Some((path, message)) => Err(reject(&message, &path)),
        }
    }

    /// Validate a UTF-8 text body (Python `str` passthrough): object/array
    /// schemas skip it; anything else validates it as a JSON string.
    fn validate_text(&self, text: &str) -> Result<(), BackendError> {
        if self.root_declares_object_or_array() {
            return Ok(());
        }
        self.validate_json(&Value::String(text.to_string()), false)
    }

    /// A body that is not JSON at all (a raw request payload, or a non-UTF-8
    /// response body — Python `bytes`). Bytes are never any JSON type, so a
    /// typed schema rejects them; type-scoped keywords of an untyped schema
    /// do not apply. On the response side an object/array schema skips the
    /// body entirely (Python's passthrough rule).
    fn validate_opaque(&self, response_side: bool) -> Result<(), BackendError> {
        if response_side && self.root_declares_object_or_array() {
            return Ok(());
        }
        let Some(first) = self.root_types.first() else {
            return Ok(());
        };
        let message = if self.root_types.len() == 1 {
            format!("\"<non-JSON body>\" is not of type \"{first}\"")
        } else {
            let types = self
                .root_types
                .iter()
                .map(|t| format!("\"{t}\""))
                .collect::<Vec<_>>()
                .join(", ");
            format!("\"<non-JSON body>\" is not of any of the types [{types}]")
        };
        Err(reject(&message, ""))
    }
}

/// Pick the error Python's `best_match` would surface and render its
/// instance path: the shallowest error wins (a top-level `required` beats a
/// nested leaf), and among same-depth siblings the lexicographically last
/// path wins (`max` semantics in `jsonschema.exceptions.relevance`).
fn best_error(validator: &jsonschema::Validator, value: &Value) -> Option<(String, String)> {
    let mut best: Option<(usize, String, String)> = None;
    for error in validator.iter_errors(value) {
        let path = error.instance_path().as_str().to_string();
        let depth = path.matches('/').count();
        let candidate = (depth, path, error.to_string());
        best = Some(match best {
            None => candidate,
            Some(current) => {
                if candidate.0 < current.0 || (candidate.0 == current.0 && candidate.1 > current.1)
                {
                    candidate
                } else {
                    current
                }
            }
        });
    }
    best.map(|(_, path, message)| (path, message))
}

/// Structured 400 with Python's `param` convention: `body` for a root-level
/// failure, otherwise `body/` plus the pointer segments. Python joins the
/// raw segments without RFC 6901 escaping (a key `a/b` renders `body/a/b`),
/// so the crate's escaped pointer is unescaped segment by segment.
fn reject(message: &str, path: &str) -> BackendError {
    BackendError::bad_request(message).with_param(param_for(path))
}

fn param_for(path: &str) -> String {
    if path.is_empty() {
        return "body".to_string();
    }
    let joined = path
        .split('/')
        .skip(1)
        .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
        .collect::<Vec<_>>()
        .join("/");
    format!("body/{joined}")
}

/// The response body projected back to a validatable value.
enum ResponseBody {
    /// A parsed JSON body (JSON media type, or a media-type-less response).
    Json(Value),
    /// A UTF-8 non-JSON body (Python `str` passthrough).
    Text(String),
    /// A non-UTF-8 body (Python `bytes` passthrough).
    Opaque,
}

fn response_body(response: &WorkerResponse) -> ResponseBody {
    let json_media = match response.media_type.as_deref() {
        // A media-type-less response is JSON on the wire.
        None => true,
        Some(media) => {
            let essence = media
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();
            essence == "application/json"
                || (essence.starts_with("application/") && essence.ends_with("+json"))
        }
    };
    if json_media {
        if let Ok(value) = serde_json::from_slice::<Value>(&response.content) {
            return ResponseBody::Json(value);
        }
    }
    match std::str::from_utf8(&response.content) {
        Ok(text) => ResponseBody::Text(text.to_string()),
        Err(_) => ResponseBody::Opaque,
    }
}

/// Validate the request body / response body against JSON Schemas.
///
/// Register through the runtime builder's callback list
/// (`WorkerBuilder::new(backend).callbacks(vec![Arc::new(validator)])`); the
/// schemas are compiled once in [`JsonSchemaValidator::new`], so the request
/// hot path never re-compiles:
///
/// ```no_run
/// # fn main() -> Result<(), worker_backend::JsonSchemaError> {
/// let input_schema = serde_json::json!({
///     "type": "object",
///     "required": ["prompt"],
///     "properties": {"prompt": {"type": "string"}},
/// });
/// let validator = worker_backend::JsonSchemaValidator::new(Some(&input_schema), None)?;
/// # let _ = validator;
/// # Ok(())
/// # }
/// ```
pub struct JsonSchemaValidator {
    input: Option<CompiledSchema>,
    output: Option<CompiledSchema>,
}

impl std::fmt::Debug for JsonSchemaValidator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonSchemaValidator")
            .field("input", &self.input.is_some())
            .field("output", &self.output.is_some())
            .finish()
    }
}

impl JsonSchemaValidator {
    /// Compile the optional input/output schemas.
    ///
    /// # Errors
    ///
    /// Returns [`JsonSchemaError`] when a schema is malformed for its draft
    /// (unknown `$schema`, a keyword with an invalid value, ...), mirroring
    /// Python's construction-time `check_schema` failure.
    pub fn new(
        input_schema: Option<&Value>,
        output_schema: Option<&Value>,
    ) -> Result<Self, JsonSchemaError> {
        Ok(Self {
            input: CompiledSchema::compile(input_schema, "input")?,
            output: CompiledSchema::compile(output_schema, "output")?,
        })
    }
}

#[async_trait]
impl<B: Backend> Callback<B> for JsonSchemaValidator {
    async fn before_decode_request(
        &self,
        request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        if let Some(input) = &self.input {
            // `ctx.request` is the parsed JSON body on every Python path, so
            // a scalar body is a schema violation like any other; a Triton
            // binary request validates its JSON head. A raw body is bytes,
            // which fail any typed schema and pass an untyped one.
            match &request.payload {
                InboundPayload::Json(value) => input.validate_json(value, false)?,
                InboundPayload::TritonBinary { head, .. } => input.validate_json(head, false)?,
                InboundPayload::Raw { .. } => input.validate_opaque(false)?,
            }
        }
        Ok(CallbackFlow::Continue)
    }

    async fn after_encode_response(
        &self,
        response: &mut WorkerResponse,
        ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        let Some(output) = &self.output else {
            return Ok(());
        };
        // Python `ctx.mode` parity: unary, batch, and route responses are
        // complete payloads; stream/bidi/decoupled/CB chunks are partial
        // JSON and never match a full schema, so they are skipped.
        if !matches!(
            ctx.mode,
            RequestMode::Unary | RequestMode::Batch | RequestMode::Route
        ) {
            return Ok(());
        }
        match response_body(response) {
            ResponseBody::Json(value) => output.validate_json(&value, true),
            ResponseBody::Text(text) => output.validate_text(&text),
            ResponseBody::Opaque => output.validate_opaque(true),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::StageOutcome;
    use serde_json::json;
    use worker_sdk::wire::{Headers, InboundPayload, RequestMeta};

    struct Probe;

    impl Backend for Probe {
        type Input = Value;
        type Output = Value;
        type BatchedInput = ();
        type BatchedOutput = ();
        const CAPABILITIES: worker_protocol::CapabilitySet = worker_protocol::CapabilitySet::none();

        async fn decode_request(
            &self,
            _request: InboundRequest,
            _ctx: &RequestContext,
        ) -> Result<StageOutcome<Self::Input>, BackendError> {
            Ok(StageOutcome::Value(Value::Null))
        }

        async fn predict(
            &self,
            _input: Self::Input,
            _ctx: &RequestContext,
        ) -> Result<StageOutcome<Self::Output>, BackendError> {
            Ok(StageOutcome::Value(Value::Null))
        }

        async fn encode_response(
            &self,
            _output: Self::Output,
            _ctx: &RequestContext,
        ) -> Result<WorkerResponse, BackendError> {
            Ok(WorkerResponse::new(bytes::Bytes::new(), 200))
        }
    }

    const INPUT_SCHEMA: &str = r#"{
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "dependentRequired": {"schema_probe": ["prompt"]},
        "properties": {
            "prompt": {"type": "string", "minLength": 1},
            "probe_nested": {
                "type": "object",
                "properties": {
                    "tags": {"type": "array", "items": {"type": "string"}}
                }
            }
        }
    }"#;

    const OUTPUT_SCHEMA: &str = r#"{
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"probe_result": {"type": "string"}}
    }"#;

    fn validator() -> JsonSchemaValidator {
        let input: Value = serde_json::from_str(INPUT_SCHEMA).unwrap();
        let output: Value = serde_json::from_str(OUTPUT_SCHEMA).unwrap();
        JsonSchemaValidator::new(Some(&input), Some(&output)).unwrap()
    }

    fn ctx(mode: RequestMode) -> RequestContext {
        let mut ctx = RequestContext::new(RequestMeta::default());
        ctx.mode = mode;
        ctx
    }

    fn json_request(body: Value) -> InboundRequest {
        InboundRequest {
            payload: InboundPayload::Json(body),
            meta: RequestMeta::default(),
        }
    }

    fn before(
        validator: &JsonSchemaValidator,
        request: &mut InboundRequest,
    ) -> Result<(), BackendError> {
        futures::executor::block_on(Callback::<Probe>::before_decode_request(
            validator,
            request,
            &mut ctx(RequestMode::Unary),
        ))
        .map(|flow| {
            assert!(
                matches!(flow, CallbackFlow::Continue),
                "the validator never short-circuits with a response"
            );
        })
    }

    fn after(
        validator: &JsonSchemaValidator,
        response: &mut WorkerResponse,
        mode: RequestMode,
    ) -> Result<(), BackendError> {
        let mut ctx = ctx(mode);
        futures::executor::block_on(Callback::<Probe>::after_encode_response(
            validator, response, &mut ctx,
        ))
    }

    #[test]
    fn valid_input_passes_unchanged() {
        let validator = validator();
        let mut request = json_request(json!({"schema_probe": true, "prompt": "ok"}));
        before(&validator, &mut request).unwrap();
        assert_eq!(
            request.payload,
            InboundPayload::Json(json!({"schema_probe": true, "prompt": "ok"})),
            "validation never mutates the payload"
        );
    }

    #[test]
    fn invalid_input_is_a_structured_400_at_body() {
        let validator = validator();
        let mut request = json_request(json!({"schema_probe": true}));
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.status_code(), Some(400));
        assert_eq!(error.kind(), worker_sdk::error::ErrorKind::BadRequest);
        assert_eq!(error.code(), None);
        assert_eq!(error.param(), Some("body"));
        assert!(error.detail().contains("prompt"), "{}", error.detail());
    }

    #[test]
    fn nested_array_pointer_names_the_failing_index() {
        let validator = validator();
        let mut request = json_request(
            json!({"schema_probe": true, "prompt": "ok", "probe_nested": {"tags": ["a", 7]}}),
        );
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body/probe_nested/tags/1"));
    }

    #[test]
    fn min_length_violation_points_at_the_property() {
        let validator = validator();
        let mut request = json_request(json!({"schema_probe": true, "prompt": ""}));
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body/prompt"));
    }

    #[test]
    fn pointer_segments_are_unescaped_like_python() {
        // Python joins the raw path segments with "/" (no RFC 6901 escaping),
        // so keys containing `~` and `/` render as-is.
        let schema = json!({
            "properties": {"a/b": {"type": "integer"}, "c~d": {"type": "integer"}}
        });
        let validator = JsonSchemaValidator::new(Some(&schema), None).unwrap();
        let mut request = json_request(json!({"a/b": "x"}));
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body/a/b"));
        let mut request = json_request(json!({"c~d": "x"}));
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body/c~d"));
    }

    #[test]
    fn scalar_body_violates_an_object_schema() {
        let schema = json!({"type": "object"});
        let validator = JsonSchemaValidator::new(Some(&schema), None).unwrap();
        let mut request = json_request(json!("plain text"));
        assert!(before(&validator, &mut request).is_err());
        let mut request = json_request(Value::Null);
        assert!(before(&validator, &mut request).is_err());
    }

    #[test]
    fn triton_binary_head_is_validated() {
        let validator = validator();
        let mut request = InboundRequest {
            payload: InboundPayload::TritonBinary {
                head: json!({"schema_probe": true}),
                inputs: Default::default(),
            },
            meta: RequestMeta::default(),
        };
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body"));
    }

    #[test]
    fn raw_body_fails_a_typed_schema_and_passes_an_untyped_one() {
        let raw = || InboundRequest {
            payload: InboundPayload::Raw {
                bytes: bytes::Bytes::from_static(b"\x00\x01"),
                content_type: Some("application/octet-stream".to_string()),
            },
            meta: RequestMeta::default(),
        };
        let typed = json!({"type": "object"});
        let validator = JsonSchemaValidator::new(Some(&typed), None).unwrap();
        let mut request = raw();
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body"));

        // Python: bytes skip every type-scoped keyword of an untyped schema.
        let untyped = json!({"properties": {"a": {"type": "integer"}}});
        let validator = JsonSchemaValidator::new(Some(&untyped), None).unwrap();
        let mut request = raw();
        assert!(before(&validator, &mut request).is_ok());
    }

    #[test]
    fn invalid_output_is_rejected_in_unary_batch_and_route_modes() {
        let validator = validator();
        for mode in [RequestMode::Unary, RequestMode::Batch, RequestMode::Route] {
            let mut response = WorkerResponse::json(&json!({"probe_result": 42})).unwrap();
            let error = after(&validator, &mut response, mode).unwrap_err();
            assert_eq!(error.status_code(), Some(400), "{mode:?}");
            assert_eq!(error.param(), Some("body/probe_result"), "{mode:?}");
        }
    }

    #[test]
    fn streaming_modes_never_validate_output() {
        let validator = validator();
        for mode in [
            RequestMode::Stream,
            RequestMode::Bidi,
            RequestMode::Decoupled,
            RequestMode::ContinuousBatching,
        ] {
            let mut response = WorkerResponse::json(&json!({"probe_result": 42})).unwrap();
            after(&validator, &mut response, mode)
                .unwrap_or_else(|error| panic!("{mode:?} must skip output validation: {error}"));
        }
    }

    #[test]
    fn text_passthrough_skips_an_object_schema() {
        let validator = validator();
        let mut response = WorkerResponse::text("plain text");
        after(&validator, &mut response, RequestMode::Unary).unwrap();
        let mut response = WorkerResponse::new(bytes::Bytes::from_static(b"\x89PNG"), 200)
            .with_media_type("application/octet-stream");
        after(&validator, &mut response, RequestMode::Unary).unwrap();
    }

    #[test]
    fn text_body_validates_against_a_string_schema() {
        // Python: a `str` passthrough is validated as a string by a
        // non-object schema.
        let schema = json!({"type": "string", "minLength": 5});
        let validator = JsonSchemaValidator::new(None, Some(&schema)).unwrap();
        let mut response = WorkerResponse::text("hello");
        after(&validator, &mut response, RequestMode::Unary).unwrap();
        let mut response = WorkerResponse::text("hi");
        let error = after(&validator, &mut response, RequestMode::Unary).unwrap_err();
        assert_eq!(error.param(), Some("body"));

        // A non-UTF-8 body is bytes: it fails any typed schema.
        let mut response = WorkerResponse::new(bytes::Bytes::from_static(b"\xff\xfe"), 200)
            .with_media_type("application/octet-stream");
        assert!(after(&validator, &mut response, RequestMode::Unary).is_err());
    }

    #[test]
    fn json_scalar_output_skips_an_object_schema() {
        // Python skips a non-dict/list response under an object/array schema.
        let validator = validator();
        let mut response = WorkerResponse::json(&json!(42)).unwrap();
        after(&validator, &mut response, RequestMode::Unary).unwrap();
    }

    #[test]
    fn success_leaves_status_media_type_and_headers_untouched() {
        let validator = validator();
        let mut response = WorkerResponse::json(&json!({"output": 42}))
            .unwrap()
            .with_header("x-custom", "val")
            .with_header("set-cookie", "a=1")
            .with_header("set-cookie", "b=2");
        after(&validator, &mut response, RequestMode::Unary).unwrap();
        assert_eq!(response.status_code, 200);
        assert_eq!(response.media_type.as_deref(), Some("application/json"));
        assert_eq!(response.headers.get("x-custom"), Some("val"));
        assert_eq!(
            response.headers.getlist("set-cookie").collect::<Vec<_>>(),
            vec!["a=1", "b=2"]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&response.content).unwrap(),
            json!({"output": 42})
        );
    }

    #[test]
    fn no_schemas_validate_nothing() {
        let validator = JsonSchemaValidator::new(None, None).unwrap();
        let mut request = json_request(json!({"anything": 1}));
        assert!(before(&validator, &mut request).is_ok());
        let mut response = WorkerResponse::json(&json!({"too": 2})).unwrap();
        assert!(after(&validator, &mut response, RequestMode::Unary).is_ok());
    }

    #[test]
    fn empty_and_false_schemas_mean_no_validation() {
        // Python truthiness: `{}` / `False` skip the validator entirely.
        for schema in [json!({}), json!(false)] {
            let validator = JsonSchemaValidator::new(Some(&schema), Some(&schema)).unwrap();
            assert!(validator.input.is_none());
            assert!(validator.output.is_none());
        }
    }

    #[test]
    fn malformed_schema_fails_at_construction() {
        let bad = json!({"type": "not-a-real-type"});
        let error = JsonSchemaValidator::new(Some(&bad), None).unwrap_err();
        assert!(error.to_string().contains("input schema"), "{error}");
        let error = JsonSchemaValidator::new(None, Some(&bad)).unwrap_err();
        assert!(error.to_string().contains("output schema"), "{error}");
        let bad_keyword = json!({"properties": {"a": {"type": 7}}});
        assert!(JsonSchemaValidator::new(Some(&bad_keyword), None).is_err());
    }

    #[test]
    fn draft_defaults_to_seven_and_follows_dollar_schema() {
        // `dependentRequired` is a 2019-09+ keyword: ignored under the
        // Draft 7 default, enforced when `$schema` selects 2020-12.
        let draft7 = json!({"dependentRequired": {"a": ["b"]}});
        let validator = JsonSchemaValidator::new(Some(&draft7), None).unwrap();
        let mut request = json_request(json!({"a": 1}));
        assert!(before(&validator, &mut request).is_ok());

        let mut draft2020 = draft7.clone();
        draft2020["$schema"] = json!("https://json-schema.org/draft/2020-12/schema");
        let validator = JsonSchemaValidator::new(Some(&draft2020), None).unwrap();
        let mut request = json_request(json!({"a": 1}));
        assert!(before(&validator, &mut request).is_err());
    }

    #[test]
    fn best_match_prefers_the_shallowest_error() {
        // Python `best_match`: a top-level `required` beats a nested leaf.
        let schema = json!({
            "required": ["x"],
            "properties": {"y": {"type": "integer"}}
        });
        let validator = JsonSchemaValidator::new(Some(&schema), None).unwrap();
        let mut request = json_request(json!({"y": "s"}));
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body"));

        // Among same-depth siblings the lexicographically last path wins,
        // matching `max` over `jsonschema.exceptions.relevance`.
        let schema = json!({
            "properties": {"a": {"type": "integer"}, "c": {"type": "integer"}}
        });
        let validator = JsonSchemaValidator::new(Some(&schema), None).unwrap();
        let mut request = json_request(json!({"a": "x", "c": "y"}));
        let error = before(&validator, &mut request).unwrap_err();
        assert_eq!(error.param(), Some("body/c"));
    }

    #[test]
    fn headers_on_the_validator_error_are_empty_like_python() {
        // The 400 carries only the param; ctx/header merging is the
        // pipeline's job, unchanged by this callback.
        let validator = validator();
        let mut request = json_request(json!({"schema_probe": true}));
        let error = before(&validator, &mut request).unwrap_err();
        let headers: &Headers = error.headers();
        assert!(headers.is_empty());
    }
}
