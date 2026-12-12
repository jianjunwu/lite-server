//! KServe V2 / Triton client-protocol codec.
//!
//! Owns detection (the `Inference-Header-Content-Length` strong signal and the
//! envelope probe), Triton-binary request de-framing/validation, and the
//! binary-tensor response encoding. The HTTP layer keeps only transport
//! concerns (body limits, compression, `RequestBody` classification) and calls
//! these pure functions.

pub mod error;
pub mod parameters;
pub mod render;

use crate::error::CodecError;
use bytes::Bytes;
use client_protocol::CanonicalError;
use client_protocol::CapabilitySet;
use client_protocol::{
    ClientProtocol, EnvelopeMeta, EnvelopePayload, InferEnvelope, InferOutput, KserveEnvelope,
    KserveOutput, OutputBody, OutputPayload, ProtocolBody, ProtocolErrorResponse, ProtocolFrame,
    ProtocolHeaders, ProtocolResponse, ProtocolStart, RouteSpec, StreamCodec,
};
use serde_json::{json, Value};

/// The single KServe codec instance; it is stateless.
pub static KSERVE_CODEC: KserveCodec = KserveCodec;

/// KServe/Triton dataplane codec.
#[derive(Debug, Default, Clone, Copy)]
pub struct KserveCodec;

impl client_protocol::ProtocolCodec for KserveCodec {
    fn protocol(&self) -> ClientProtocol {
        ClientProtocol::Kserve
    }

    fn detect(
        &self,
        _path: &str,
        headers: &ProtocolHeaders,
        body: &[u8],
    ) -> Option<ClientProtocol> {
        if headers.get(INFERENCE_HEADER_CONTENT_LENGTH).is_some() {
            return Some(ClientProtocol::Kserve);
        }
        self.detect_body(body).then_some(ClientProtocol::Kserve)
    }

    fn routes(&self) -> Vec<RouteSpec> {
        // The KServe V2 dataplane paths. Native requests share these paths —
        // the request-level protocol is resolved by detection, so the path
        // vocabulary is declared once, here. Streaming endpoints are gated by
        // the transport's feature table, not by the codec.
        use client_protocol::{RouteHandler, RouteMethod};
        let post = |path: &str, handler: RouteHandler| RouteSpec {
            path: path.to_string(),
            methods: vec![RouteMethod::Post],
            handler,
        };
        vec![
            post("/v2/models/{model_name}/infer", RouteHandler::Infer),
            post(
                "/v2/models/{model_name}/versions/{version}/infer",
                RouteHandler::InferVersion,
            ),
            post("/v2/models/{model_name}/generate", RouteHandler::Generate),
            post(
                "/v2/models/{model_name}/versions/{version}/generate",
                RouteHandler::GenerateVersion,
            ),
            post(
                "/v2/models/{model_name}/generate_stream",
                RouteHandler::GenerateStream,
            ),
            post(
                "/v2/models/{model_name}/versions/{version}/generate_stream",
                RouteHandler::GenerateStreamVersion,
            ),
        ]
    }

    fn decode(&self, body: Bytes, meta: EnvelopeMeta) -> Result<InferEnvelope, CanonicalError> {
        let header_len = meta
            .headers
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let (head, tail) = if header_len > 0 && header_len <= body.len() {
            let head = body.slice(..header_len);
            let tail = body.slice(header_len..);
            let total = validate_triton_binary_head(&head)
                .map_err(|message| invalid_request("invalid_triton_binary_head", message))?;
            if total as usize != tail.len() {
                return Err(invalid_request(
                    "invalid_triton_binary_head",
                    format!(
                        "binary_data_size sum {total} does not match binary tail length {}",
                        tail.len()
                    ),
                ));
            }
            (head, Some(tail))
        } else {
            (body, None)
        };
        Ok(InferEnvelope::new(
            meta,
            EnvelopePayload::Kserve(KserveEnvelope { head, tail }),
        ))
    }

    fn encode(&self, output: InferOutput) -> ProtocolResponse {
        match output.payload {
            OutputPayload::Kserve(KserveOutput { head, tail }) => {
                let bytes = match tail {
                    Some(tail) => {
                        let mut combined = Vec::with_capacity(head.len() + tail.len());
                        combined.extend_from_slice(&head);
                        combined.extend_from_slice(&tail);
                        Bytes::from(combined)
                    }
                    None => head,
                };
                ProtocolResponse {
                    status: output.status,
                    headers: output.headers,
                    media_type: output
                        .media_type
                        .or_else(|| Some("application/json".to_string())),
                    body: ProtocolBody::Bytes {
                        bytes,
                        media_type: None,
                    },
                }
            }
            OutputPayload::Native(OutputBody::Bytes {
                bytes,
                content_type,
            }) => ProtocolResponse {
                status: output.status,
                headers: output.headers,
                media_type: output.media_type.or(content_type),
                body: ProtocolBody::Bytes {
                    bytes,
                    media_type: None,
                },
            },
            OutputPayload::Native(OutputBody::Json(value)) => ProtocolResponse {
                status: output.status,
                headers: output.headers,
                media_type: output
                    .media_type
                    .or_else(|| Some("application/json".to_string())),
                body: ProtocolBody::Json(value),
            },
            OutputPayload::OpenAiChat(_)
            | OutputPayload::OpenAiCompletion(_)
            | OutputPayload::OpenAiEmbedding(_) => ProtocolResponse {
                status: output.status,
                headers: output.headers,
                media_type: output.media_type,
                body: ProtocolBody::Empty,
            },
        }
    }

    fn encode_error(&self, error: CanonicalError) -> ProtocolErrorResponse {
        let headers = error
            .headers()
            .map(|headers| {
                ProtocolHeaders::new(
                    headers
                        .iter()
                        .map(|(name, value)| (name.clone(), value.clone())),
                )
            })
            .unwrap_or_default();
        ProtocolErrorResponse {
            status: error.status().as_u16(),
            headers,
            body: ProtocolBody::Json(client_protocol::kserve_error_value(&error)),
        }
    }

    fn stream_frames(&self) -> &dyn StreamCodec {
        &KSERVE_STREAM_CODEC
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            unary: true,
            batch: true,
            stream: true,
            protocols: client_protocol::ProtocolCapabilities {
                native: false,
                kserve: true,
                openai: false,
            },
            ..CapabilitySet::none()
        }
    }
}

impl KserveCodec {
    /// Envelope probe: a non-empty `inputs` array whose elements all
    /// carry `name`/`shape`/`datatype`. The double condition keeps LiteServer's
    /// own free-form JSON schema from being mistaken for KServe.
    pub fn detect_body(&self, body: &[u8]) -> bool {
        let Ok(head) = serde_json::from_slice::<EnvelopeProbe>(body) else {
            return false;
        };
        !head.inputs.is_empty() && head.inputs.iter().all(EnvelopeInputProbe::is_complete)
    }
}

fn invalid_request(code: &str, message: String) -> CanonicalError {
    CanonicalError::new(
        client_protocol::ErrorStatus::BAD_REQUEST,
        "invalid_request_error",
        message.clone(),
    )
    .with_code(code)
    .with_log_detail(message)
}

/// Triton binary split header (KServe V2 dataplane, constants.py:108).
pub const INFERENCE_HEADER_CONTENT_LENGTH: &str = "inference-header-content-length";

// ===== Triton binary request head =====

#[derive(serde::Deserialize)]
struct EnvelopeProbe<'a> {
    #[serde(borrow, default)]
    inputs: Vec<EnvelopeInputProbe<'a>>,
}

#[derive(serde::Deserialize)]
struct EnvelopeInputProbe<'a> {
    #[serde(borrow, default)]
    name: Option<&'a serde_json::value::RawValue>,
    #[serde(default)]
    shape: Option<&'a serde_json::value::RawValue>,
    #[serde(default)]
    datatype: Option<&'a serde_json::value::RawValue>,
}

impl EnvelopeInputProbe<'_> {
    fn is_complete(&self) -> bool {
        self.name.is_some() && self.shape.is_some() && self.datatype.is_some()
    }
}

/// Partial deserialization of the Triton binary JSON head: only
/// `inputs[].name / data / parameters.binary_data_size` are read, borrowing
/// from the head bytes (near-zero allocation).
#[derive(serde::Deserialize)]
struct TritonBinaryHead<'a> {
    #[serde(borrow, default)]
    inputs: Vec<TritonBinaryInput<'a>>,
}

#[derive(serde::Deserialize)]
struct TritonBinaryInput<'a> {
    #[serde(borrow, default)]
    name: Option<&'a str>,
    /// Whether JSON data is present (mixed inputs are legal: undeclared
    /// entries travel as JSON `data`).
    #[serde(default)]
    data: Option<&'a serde_json::value::RawValue>,
    #[serde(default)]
    parameters: Option<TritonBinaryParams>,
}

#[derive(serde::Deserialize)]
struct TritonBinaryParams {
    #[serde(rename = "binary_data_size", default)]
    binary_data_size: Option<u64>,
}

/// Σ `inputs[].parameters.binary_data_size` structural validation.
///
/// The declared order is also the tail-slicing order. Negative/float/non-numeric
/// sizes fail deserialization; overflow, duplicate names across *any* inputs,
/// a sized input without a name, an input with neither `data` nor a size, and
/// an input declaring both `data` and `binary_data_size` are all 400s.
///
/// # Errors
///
/// Returns a client-facing message when the head is not valid JSON, an input
/// declares neither `data` nor `binary_data_size` or declares both, a sized
/// input has no `name`, any two named inputs share a name, or the size sum
/// overflows `u64`.
pub fn triton_binary_tail_sum(json_head: &[u8]) -> Result<u64, String> {
    let head: TritonBinaryHead =
        serde_json::from_slice(json_head).map_err(|e| format!("invalid JSON head: {e}"))?;
    let mut seen = std::collections::HashSet::new();
    let mut total: u64 = 0;
    for input in &head.inputs {
        let size = input.parameters.as_ref().and_then(|p| p.binary_data_size);
        if input.data.is_some() && size.is_some() {
            return Err("input cannot declare both data and binary_data_size".to_string());
        }
        if input.data.is_none() && size.is_none() {
            return Err("input must declare data or binary_data_size".to_string());
        }
        // The name set spans every input, not just sized ones: a data-only
        // entry can otherwise shadow a sized entry (or another data entry).
        if let Some(name) = input.name {
            if !seen.insert(name) {
                return Err(format!("duplicate input name: {name}"));
            }
        }
        let Some(size) = size else { continue };
        if input.name.is_none() {
            return Err("input with binary_data_size must declare name".to_string());
        }
        total = total
            .checked_add(size)
            .ok_or_else(|| "binary_data_size sum overflow".to_string())?;
    }
    Ok(total)
}

/// Validate a Triton binary request head and return the declared tail size.
///
/// # Errors
///
/// Returns the same client-facing validation messages as
/// [`triton_binary_tail_sum`].
pub fn validate_triton_binary_head(json_head: &[u8]) -> Result<u64, String> {
    let total = triton_binary_tail_sum(json_head)?;
    Ok(total)
}

// ===== binary_data_output response feature =====

/// A `binary_data_output` request.
#[derive(Debug)]
pub struct BinaryOutputRequest {
    /// Request id echoed back (omitted when absent).
    pub id: Option<String>,
    pub model_name: String,
    /// Present with a versioned route (the spec allows omission).
    pub model_version: Option<String>,
    /// None = convert every output (top-level flag); Some = convert by name.
    pub binary_outputs: Option<Vec<String>>,
}

/// Parse the `binary_data_output` feature from a KServe JSON head.
///
/// Returns `None` for a raw body, a non-envelope shape, or when no flag is
/// set — the double envelope check keeps LiteServer's own schema out.
pub fn parse_binary_output_request_head(
    json_head: Option<&[u8]>,
    model_name: &str,
    model_version: Option<String>,
) -> Option<BinaryOutputRequest> {
    let json_head = json_head?;
    if !KSERVE_CODEC.detect_body(json_head) {
        return None;
    }
    let Ok(v) = serde_json::from_slice::<Value>(json_head) else {
        return None;
    };
    if !is_kserve_envelope(&v) {
        return None;
    }
    parse_binary_output_request_value(&v, model_name, model_version)
}

/// Value-level counterpart of [`KserveCodec::detect_body`] for callers that
/// already decoded the head. Null fields are incomplete, matching the
/// `Option<RawValue>` probe exactly.
pub fn is_kserve_envelope(value: &Value) -> bool {
    let complete = |input: &Value| {
        ["name", "shape", "datatype"]
            .iter()
            .all(|key| input.get(*key).is_some_and(|v| !v.is_null()))
    };
    value
        .get("inputs")
        .and_then(Value::as_array)
        .is_some_and(|inputs| !inputs.is_empty() && inputs.iter().all(complete))
}

/// Parse `binary_data_output` from an already-decoded KServe envelope.
///
/// The caller has already established the envelope shape. Sharing this
/// value-level entry point lets the unary adapter read scheduling parameters
/// and binary-output flags from one JSON parse instead of decoding the head
/// twice on every request.
pub fn parse_binary_output_request_value(
    v: &Value,
    model_name: &str,
    model_version: Option<String>,
) -> Option<BinaryOutputRequest> {
    let top_flag = v
        .get("parameters")
        .and_then(|p| p.get("binary_data_output"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let per_output: Vec<String> = v
        .get("outputs")
        .and_then(Value::as_array)
        .map(|outputs| {
            outputs
                .iter()
                .filter_map(|output| {
                    let name = output.get("name")?.as_str()?;
                    let binary = output.get("parameters")?.get("binary_data")?.as_bool()?;
                    binary.then(|| name.to_string())
                })
                .collect()
        })
        .unwrap_or_default();
    if !top_flag && per_output.is_empty() {
        return None;
    }
    let id = v.get("id").and_then(Value::as_str).map(String::from);
    Some(BinaryOutputRequest {
        id,
        model_name: model_name.to_string(),
        model_version,
        binary_outputs: if top_flag { None } else { Some(per_output) },
    })
}

/// Encode a KServe JSON envelope into the binary-tensor response shape.
///
/// The returned neutral response carries the JSON head plus the binary tail,
/// `Inference-Header-Content-Length`, and `application/octet-stream`; the HTTP
/// adapter renders it.
///
/// # Errors
///
/// Returns `CodecError::invalid` when the value is not a KServe envelope, a
/// converted output lacks `datatype`/`shape`/a JSON `data` array or has a
/// non-object `parameters` field, or a data element does not fit its declared
/// datatype; `CodecError::Serialization` when the rewritten head fails to
/// serialize.
pub fn encode_binary_output(
    value: &Value,
    req: &BinaryOutputRequest,
    status: u16,
    headers: ProtocolHeaders,
) -> Result<ProtocolResponse, CodecError> {
    let Some(outputs) = value.get("outputs").and_then(Value::as_array) else {
        return Err(CodecError::invalid(
            "binary_data_output requested but response is not a KServe envelope".to_string(),
        ));
    };

    let mut new_outputs = Vec::with_capacity(outputs.len());
    let mut binary_tail: Vec<u8> = Vec::new();
    for out in outputs {
        let name = out.get("name").and_then(Value::as_str).unwrap_or("");
        let hit = match &req.binary_outputs {
            None => true,
            Some(names) => names.iter().any(|candidate| candidate == name),
        };
        if !hit {
            new_outputs.push(out.clone());
            continue;
        }
        let datatype = out.get("datatype").and_then(Value::as_str).ok_or_else(|| {
            CodecError::invalid(format!(
                "binary_data_output: output {name} is missing datatype"
            ))
        })?;
        if out.get("shape").is_none() {
            return Err(CodecError::invalid(format!(
                "binary_data_output: output {name} is missing shape"
            )));
        }
        let data = out.get("data").and_then(Value::as_array).ok_or_else(|| {
            CodecError::invalid(format!(
                "binary_data_output: output {name} is missing a JSON data array"
            ))
        })?;
        let mut block = Vec::new();
        for element in data {
            block.extend(encode_value(datatype, element)?);
        }
        binary_tail.extend_from_slice(&block);

        // Rewrite the header entry: drop `data`, record the byte size.
        let mut new_out = out.clone();
        if let Value::Object(map) = &mut new_out {
            map.remove("data");
            let params = map.entry("parameters").or_insert_with(|| json!({}));
            let Value::Object(params) = params else {
                return Err(CodecError::invalid(format!(
                    "binary_data_output: output {name} has a non-object parameters field"
                )));
            };
            params.insert("binary_data_size".into(), json!(block.len()));
        }
        new_outputs.push(new_out);
    }

    let mut head = serde_json::Map::new();
    head.insert("model_name".into(), json!(req.model_name));
    if let Some(version) = &req.model_version {
        head.insert("model_version".into(), json!(version));
    }
    if let Some(id) = &req.id {
        head.insert("id".into(), json!(id));
    }
    head.insert("outputs".into(), json!(new_outputs));
    let head_bytes = serde_json::to_vec(&Value::Object(head)).map_err(CodecError::Serialization)?;
    let head_len = head_bytes.len();

    let mut full = head_bytes;
    full.extend_from_slice(&binary_tail);

    let mut headers = ProtocolHeaders::new(
        headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string())),
    );
    headers.insert(INFERENCE_HEADER_CONTENT_LENGTH, head_len.to_string());

    Ok(ProtocolResponse {
        status,
        headers,
        media_type: Some("application/octet-stream".to_string()),
        body: ProtocolBody::Bytes {
            bytes: Bytes::from(full),
            media_type: None,
        },
    })
}

// ===== datatype encoding =====

/// Encode one JSON data element as little-endian bytes for `datatype`.
///
/// # Errors
///
/// Returns `CodecError::invalid` when `datatype` is unknown or a value does
/// not fit it (non-numeric element, out-of-range integer, non-string `BYTES`
/// element).
pub fn encode_value(datatype: &str, v: &Value) -> Result<Vec<u8>, CodecError> {
    match datatype {
        "BOOL" => Ok(vec![if boolish(v) { 1 } else { 0 }]),
        "INT8" => int_le::<1>(v),
        "UINT8" => uint_le::<1>(v),
        "INT16" => int_le::<2>(v),
        "UINT16" => uint_le::<2>(v),
        "INT32" => int_le::<4>(v),
        "UINT32" => uint_le::<4>(v),
        "INT64" => int_le::<8>(v),
        "UINT64" => uint_le::<8>(v),
        "FP16" => Ok(f64_to_f16_bits(float_of(v)?.into()).to_le_bytes().to_vec()),
        "FP32" => Ok(float_of(v)?.to_le_bytes().to_vec()),
        "FP64" => Ok(float_of64(v)?.to_le_bytes().to_vec()),
        "BF16" => Ok(f64_to_bf16_bits(float_of(v)?.into()).to_le_bytes().to_vec()),
        "BYTES" => {
            let s = v.as_str().ok_or_else(|| {
                CodecError::invalid(
                    "binary_data_output: BYTES data elements must be JSON strings".to_string(),
                )
            })?;
            let content = s.as_bytes();
            let len = checked_u32_len(content.len())?;
            let mut out = Vec::with_capacity(4 + content.len());
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(content);
            Ok(out)
        }
        other => Err(CodecError::invalid(format!(
            "binary_data_output: unknown datatype {other}"
        ))),
    }
}

/// Narrow a byte length to the little-endian `u32` prefix that `BYTES`
/// elements use in the binary tail.
///
/// The tail has no 64-bit length form, so a length that does not fit must
/// fail rather than wrap and misalign every following element.
fn checked_u32_len(len: usize) -> Result<u32, CodecError> {
    u32::try_from(len).map_err(|_| {
        CodecError::invalid(format!(
            "binary_data_output: BYTES element length {len} exceeds the u32 prefix"
        ))
    })
}

fn boolish(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|f| f != 0.0).unwrap_or(false),
        _ => false,
    }
}

fn float_of(v: &Value) -> Result<f32, CodecError> {
    v.as_f64().map(|f| f as f32).ok_or_else(|| {
        CodecError::invalid("binary_data_output: data element is not a JSON number".to_string())
    })
}

fn float_of64(v: &Value) -> Result<f64, CodecError> {
    v.as_f64().ok_or_else(|| {
        CodecError::invalid("binary_data_output: data element is not a JSON number".to_string())
    })
}

fn int_le<const N: usize>(v: &Value) -> Result<Vec<u8>, CodecError> {
    let i = v.as_i64().ok_or_else(|| {
        CodecError::invalid("binary_data_output: data element is not a JSON integer".to_string())
    })?;
    // Out of range → 400 (numpy/KServe parity: np.array(300, int8) raises
    // OverflowError); never silently truncate. N=8 accepts the whole i64 range.
    if N < 8 {
        let bits = N * 8;
        let min = -(1i64 << (bits - 1));
        let max = (1i64 << (bits - 1)) - 1;
        if i < min || i > max {
            return Err(CodecError::invalid(format!(
                "binary_data_output: value {i} out of range for {bits}-bit signed integer"
            )));
        }
    }
    Ok(i.to_le_bytes()[..N].to_vec())
}

fn uint_le<const N: usize>(v: &Value) -> Result<Vec<u8>, CodecError> {
    let u = v.as_u64().ok_or_else(|| {
        CodecError::invalid(
            "binary_data_output: data element is not a JSON unsigned integer".to_string(),
        )
    })?;
    // Same overflow guard as the signed path. N=8 accepts the whole u64 range.
    if N < 8 {
        let bits = N * 8;
        let max = (1u64 << bits) - 1;
        if u > max {
            return Err(CodecError::invalid(format!(
                "binary_data_output: value {u} out of range for {bits}-bit unsigned integer"
            )));
        }
    }
    Ok(u.to_le_bytes()[..N].to_vec())
}

/// f64 → IEEE 754 half-precision bits (FP16, round-to-nearest-even).
pub fn f64_to_f16_bits(v: f64) -> u16 {
    let bits = v.to_bits();
    let sign = ((bits >> 48) & 0x8000) as u16;
    let exp = ((bits >> 52) & 0x7FF) as i32;
    let mant = bits & 0xF_FFFF_FFFF_FFFF;
    if exp == 0x7FF {
        // inf / nan → half inf / quiet nan
        let mant_q = if mant != 0 { 0x200 } else { 0 };
        return sign | 0x7C00 | mant_q;
    }
    if exp == 0 {
        return sign; // ±0 (and tiny denormals → 0, defensive path)
    }
    let new_exp = exp - 1023 + 15;
    if new_exp >= 0x1F {
        return sign | 0x7C00; // overflow → inf
    }
    if new_exp <= 0 {
        // half denormal: RNE at 2^-24 granularity.
        let shift = 43 - new_exp;
        if shift >= 54 {
            return sign;
        }
        let m = (mant | 0x10_0000_0000_0000) as u128; // implicit 1
        let shift = shift as u32;
        let round = (m >> (shift - 1)) & 1;
        let sticky = if shift >= 2 {
            m & ((1u128 << (shift - 1)) - 1)
        } else {
            0
        };
        let mut hm = (m >> shift) as u32;
        if round == 1 && (sticky != 0 || hm & 1 == 1) {
            hm += 1;
        }
        return sign | hm as u16;
    }
    // normal: truncate the mantissa to 42 bits + RNE
    let hm = (mant >> 42) as u32;
    let round = (mant >> 41) & 1;
    let sticky = mant & ((1 << 41) - 1);
    if round == 1 && (sticky != 0 || hm & 1 == 1) {
        if hm + 1 == 0x400 {
            return sign | (((new_exp + 1) as u16) << 10);
        }
        return sign | (((new_exp as u16) << 10) | (hm + 1) as u16);
    }
    sign | (((new_exp as u16) << 10) | hm as u16)
}

/// f64 → BF16 bits (round-to-nearest-even, via f32 rounding).
pub fn f64_to_bf16_bits(v: f64) -> u16 {
    let bits = (v as f32).to_bits();
    let round = (bits >> 16) & 1;
    let sticky = bits & 0xFFFF;
    let mut out = bits >> 16;
    if round == 1 && (sticky != 0 || out & 1 == 1) {
        out += 1;
    }
    out as u16
}

/// Neutral KServe SSE framing: full JSON per chunk, no `[DONE]` (Triton
/// generate style).
pub static KSERVE_STREAM_CODEC: KserveStreamCodec = KserveStreamCodec;

#[derive(Debug, Default, Clone, Copy)]
pub struct KserveStreamCodec;

impl StreamCodec for KserveStreamCodec {
    fn start(&self, _meta: &EnvelopeMeta) -> ProtocolFrame {
        ProtocolFrame::Start(ProtocolStart {
            status: 200,
            headers: ProtocolHeaders::default(),
            media_type: Some("text/event-stream".to_string()),
        })
    }

    fn chunk(&self, data: Bytes) -> ProtocolFrame {
        ProtocolFrame::Chunk(data)
    }

    fn end(&self) -> ProtocolFrame {
        ProtocolFrame::End
    }

    fn error(&self, error: CanonicalError) -> ProtocolFrame {
        ProtocolFrame::Error(ProtocolErrorResponse {
            status: error.status().as_u16(),
            headers: ProtocolHeaders::default(),
            body: ProtocolBody::Json(client_protocol::kserve_error_value(&error)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use client_protocol::ProtocolCodec;

    #[test]
    fn envelope_probe_requires_complete_inputs() {
        assert!(
            KSERVE_CODEC.detect_body(br#"{"inputs":[{"name":"x","shape":[1],"datatype":"FP32"}]}"#)
        );
        assert!(!KSERVE_CODEC.detect_body(br#"{"inputs":[]}"#));
        assert!(!KSERVE_CODEC.detect_body(br#"{"inputs":[{"name":"x","shape":[1]}]}"#));
        assert!(!KSERVE_CODEC.detect_body(br#"{"input":21}"#));
        assert!(!KSERVE_CODEC.detect_body(b"not-json"));
    }

    #[test]
    fn value_envelope_probe_matches_the_byte_probe() {
        for head in [
            &br#"{"inputs":[{"name":"x","shape":[1],"datatype":"FP32"}]}"#[..],
            &br#"{"inputs":[]}"#[..],
            &br#"{"inputs":[{"name":"x","shape":[1]}]}"#[..],
            &br#"{"inputs":[{"name":null,"shape":[1],"datatype":"FP32"}]}"#[..],
            &br#"{"inputs":[{"name":"x","shape":null,"datatype":"FP32"}]}"#[..],
            &br#"{"input":21}"#[..],
        ] {
            let value: Value = serde_json::from_slice(head).unwrap();
            assert_eq!(
                is_kserve_envelope(&value),
                KSERVE_CODEC.detect_body(head),
                "value probe must match byte probe for {head:?}"
            );
        }
    }

    #[test]
    fn triton_head_validation_matches_the_extractor_contract() {
        let ok = br#"{"inputs":[
            {"name":"a","parameters":{"binary_data_size":2}},
            {"name":"b","data":[1]},
            {"name":"c","parameters":{"binary_data_size":3}}
        ]}"#;
        assert_eq!(triton_binary_tail_sum(ok).unwrap(), 5);

        let no_data = br#"{"inputs":[{"name":"a"}]}"#;
        assert_eq!(
            triton_binary_tail_sum(no_data).unwrap_err(),
            "input must declare data or binary_data_size"
        );

        let unnamed = br#"{"inputs":[{"parameters":{"binary_data_size":2}}]}"#;
        assert_eq!(
            triton_binary_tail_sum(unnamed).unwrap_err(),
            "input with binary_data_size must declare name"
        );

        let duplicate = br#"{"inputs":[
            {"name":"a","parameters":{"binary_data_size":1}},
            {"name":"a","parameters":{"binary_data_size":1}}
        ]}"#;
        assert!(triton_binary_tail_sum(duplicate)
            .unwrap_err()
            .contains("duplicate"));
    }

    #[test]
    fn triton_head_dedupes_every_named_input_and_rejects_ambiguous_entries() {
        // Data-only inputs bypassed the binary-size check and slipped through
        // duplicates; the name set now spans every input.
        let duplicate_data_only = br#"{"inputs":[
            {"name":"a","data":[1]},
            {"name":"a","data":[2]}
        ]}"#;
        assert!(triton_binary_tail_sum(duplicate_data_only)
            .unwrap_err()
            .contains("duplicate"));

        // A sized input and a data-only input may not share a name either.
        let duplicate_mixed = br#"{"inputs":[
            {"name":"a","parameters":{"binary_data_size":1}},
            {"name":"a","data":[1]}
        ]}"#;
        assert!(triton_binary_tail_sum(duplicate_mixed)
            .unwrap_err()
            .contains("duplicate"));

        // `data` and `binary_data_size` on one input are mutually exclusive.
        let both = br#"{"inputs":[
            {"name":"a","data":[1],"parameters":{"binary_data_size":1}}
        ]}"#;
        assert!(triton_binary_tail_sum(both).unwrap_err().contains("both"));
    }

    #[test]
    fn decode_splits_the_binary_tail_without_copying() {
        let head = br#"{"inputs":[{"name":"a","parameters":{"binary_data_size":2}}]}"#;
        let mut headers = ProtocolHeaders::default();
        headers.insert(INFERENCE_HEADER_CONTENT_LENGTH, head.len().to_string());
        let mut body = head.to_vec();
        body.extend_from_slice(b"hi");
        let body = Bytes::from(body);

        let envelope = KSERVE_CODEC
            .decode(
                body.clone(),
                EnvelopeMeta {
                    headers,
                    ..EnvelopeMeta::default()
                },
            )
            .unwrap();
        let EnvelopePayload::Kserve(kserve) = envelope.payload else {
            panic!("expected kserve payload");
        };
        assert_eq!(kserve.head, Bytes::from_static(head));
        assert_eq!(kserve.tail.as_deref(), Some(b"hi".as_slice()));
    }

    #[test]
    fn checked_u32_len_accepts_the_maximum_and_rejects_overflow() {
        assert_eq!(checked_u32_len(u32::MAX as usize).unwrap(), u32::MAX);
        let err = checked_u32_len(u32::MAX as usize + 1).unwrap_err();
        match err {
            CodecError::Invalid(message) => {
                assert!(message.contains("u32"), "unexpected message: {message}");
            }
            other => panic!("expected an invalid error, got {other:?}"),
        }
    }

    #[test]
    fn bytes_encoding_keeps_the_little_endian_length_prefix() {
        assert_eq!(
            encode_value("BYTES", &json!("hi")).unwrap(),
            vec![2, 0, 0, 0, b'h', b'i']
        );
    }

    #[test]
    fn binary_output_encodes_head_and_tail() {
        let req = BinaryOutputRequest {
            id: Some("r1".to_string()),
            model_name: "m".to_string(),
            model_version: Some("1".to_string()),
            binary_outputs: None,
        };
        let value = json!({
            "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
            "outputs": [
                {"name": "y", "shape": [2], "datatype": "INT32", "data": [1, 2]}
            ]
        });
        let response = encode_binary_output(&value, &req, 200, ProtocolHeaders::default()).unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(
            response.media_type.as_deref(),
            Some("application/octet-stream")
        );
        let head_len: usize = response
            .headers
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .parse()
            .unwrap();
        let ProtocolBody::Bytes { bytes, .. } = response.body else {
            panic!("expected bytes body");
        };
        assert_eq!(bytes.len(), head_len + 8);
        let head: Value = serde_json::from_slice(&bytes[..head_len]).unwrap();
        assert_eq!(head["model_name"], "m");
        assert_eq!(head["model_version"], "1");
        assert_eq!(head["id"], "r1");
        assert!(head["outputs"][0].get("data").is_none());
        assert_eq!(
            head["outputs"][0]["parameters"]["binary_data_size"],
            json!(8)
        );
        assert_eq!(&bytes[head_len..], &[1, 0, 0, 0, 2, 0, 0, 0]);
    }

    #[test]
    fn binary_output_by_name_leaves_other_outputs_json() {
        let req = BinaryOutputRequest {
            id: None,
            model_name: "m".to_string(),
            model_version: None,
            binary_outputs: Some(vec!["a".to_string()]),
        };
        let value = json!({
            "inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}],
            "outputs": [
                {"name": "a", "shape": [1], "datatype": "UINT8", "data": [7]},
                {"name": "b", "shape": [1], "datatype": "FP32", "data": [0.5]}
            ]
        });
        let response = encode_binary_output(&value, &req, 200, ProtocolHeaders::default()).unwrap();
        let head_len: usize = response
            .headers
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .parse()
            .unwrap();
        let ProtocolBody::Bytes { bytes, .. } = response.body else {
            panic!("expected bytes body");
        };
        let head: Value = serde_json::from_slice(&bytes[..head_len]).unwrap();
        assert!(head["outputs"][0].get("data").is_none());
        assert_eq!(head["outputs"][1]["data"], json!([0.5]));
        assert_eq!(&bytes[head_len..], &[7]);
    }
}
