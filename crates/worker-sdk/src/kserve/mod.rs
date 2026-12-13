//! KServe V2 tensor helpers for Triton binary-extension payloads.
//!
//! Python parity: `lite_server.kserve` (`parse_inputs` / `build_response`).
//! [`parse_inputs`] turns an [`InboundPayload::TritonBinary`] JSON head and
//! its binary inputs into typed [`TensorView`]s — zero-copy [`Bytes`] for the
//! fixed-width datatypes, decoded zero-copy element slices for `BYTES` — and
//! [`build_response`] assembles the `{id?, outputs: [...]}` envelope with
//! flat row-major data for the core's response conversion layer.
//!
//! Two datatypes have no Rust scalar: `BF16` views expose the raw `u16` bit
//! patterns (Python exposes a `uint16` view), and `FP16` views widen to `f32`
//! (std has no `f16`; every half is exactly representable in `f32`).

use std::collections::BTreeMap;
use std::marker::PhantomData;

use bytes::Bytes;
use serde_json::Value;

use crate::error::BackendError;
use crate::wire::InboundPayload;

#[cfg(test)]
mod tests;

/// Error code carried by every head/parse failure (Python `parse_inputs`
/// parity).
pub const INVALID_TRITON_BINARY_HEAD: &str = "invalid_triton_binary_head";

/// Error code carried by a malformed response envelope (Python
/// `build_response` parity).
pub const INVALID_ENVELOPE: &str = "invalid_envelope";

fn invalid_head(message: String) -> BackendError {
    BackendError::bad_request(message).with_code(INVALID_TRITON_BINARY_HEAD)
}

fn invalid_envelope(message: String) -> BackendError {
    BackendError::bad_request(message).with_code(INVALID_ENVELOPE)
}

/// KServe V2 tensor datatype (the Python `_NP_DTYPE` key set).
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TensorDatatype {
    Bool,
    Int8,
    UInt8,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Fp16,
    Fp32,
    Fp64,
    Bf16,
    Bytes,
}

impl TensorDatatype {
    /// Parse the datatype string from a Triton JSON head; `None` for anything
    /// outside the KServe V2 set.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "BOOL" => Self::Bool,
            "INT8" => Self::Int8,
            "UINT8" => Self::UInt8,
            "INT16" => Self::Int16,
            "UINT16" => Self::UInt16,
            "INT32" => Self::Int32,
            "UINT32" => Self::UInt32,
            "INT64" => Self::Int64,
            "UINT64" => Self::UInt64,
            "FP16" => Self::Fp16,
            "FP32" => Self::Fp32,
            "FP64" => Self::Fp64,
            "BF16" => Self::Bf16,
            "BYTES" => Self::Bytes,
            _ => return None,
        })
    }

    /// The KServe wire name (`"FP32"`, `"BYTES"`, ...).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bool => "BOOL",
            Self::Int8 => "INT8",
            Self::UInt8 => "UINT8",
            Self::Int16 => "INT16",
            Self::UInt16 => "UINT16",
            Self::Int32 => "INT32",
            Self::UInt32 => "UINT32",
            Self::Int64 => "INT64",
            Self::UInt64 => "UINT64",
            Self::Fp16 => "FP16",
            Self::Fp32 => "FP32",
            Self::Fp64 => "FP64",
            Self::Bf16 => "BF16",
            Self::Bytes => "BYTES",
        }
    }

    /// Bytes per element; `None` for `BYTES` (variable-length, 4-byte LE
    /// length-prefixed elements).
    pub const fn itemsize(self) -> Option<usize> {
        Some(match self {
            Self::Bool | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 | Self::Fp16 | Self::Bf16 => 2,
            Self::Int32 | Self::UInt32 | Self::Fp32 => 4,
            Self::Int64 | Self::UInt64 | Self::Fp64 => 8,
            Self::Bytes => return None,
        })
    }
}

/// A typed, zero-copy view over one Triton binary input.
///
/// The raw little-endian block is retained as a shared [`Bytes`] handle, so
/// cloning a view or slicing `BYTES` elements never copies tensor data.
#[derive(Clone, Debug)]
pub struct TensorView {
    name: String,
    datatype: TensorDatatype,
    shape: Option<Vec<usize>>,
    raw: Bytes,
    /// Decoded `BYTES` elements (zero-copy slices of `raw`); `Some` only for
    /// the `BYTES` datatype.
    elements: Option<Vec<Bytes>>,
}

impl TensorView {
    /// The input name from the JSON head.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn datatype(&self) -> TensorDatatype {
        self.datatype
    }

    /// The declared shape; `None` when the head omitted it (Python leaves the
    /// view 1-D in that case).
    pub fn shape(&self) -> Option<&[usize]> {
        self.shape.as_deref()
    }

    /// The raw little-endian block, sharing the wire allocation (zero-copy).
    pub fn raw(&self) -> &Bytes {
        &self.raw
    }

    /// Element count: decoded `BYTES` elements, or `raw.len() / itemsize`
    /// for the fixed-width datatypes (validated at parse time).
    pub fn element_count(&self) -> usize {
        match &self.elements {
            Some(elements) => elements.len(),
            None => self
                .datatype
                .itemsize()
                .map(|itemsize| self.raw.len() / itemsize)
                .unwrap_or_default(),
        }
    }

    /// The decoded `BYTES` elements (each a zero-copy slice of [`Self::raw`]);
    /// `None` for the fixed-width datatypes.
    pub fn bytes_elements(&self) -> Option<&[Bytes]> {
        self.elements.as_deref()
    }

    /// Iterate the elements decoded as `T`, little-endian and by value, so
    /// unaligned wire buffers cannot fault.
    ///
    /// # Errors
    ///
    /// Returns an internal [`BackendError`] when `T` does not decode this
    /// view's datatype (a backend programming error, not a client error) —
    /// e.g. `elements::<f32>()` on an `INT32` tensor, or any numeric accessor
    /// on a `BYTES` tensor.
    pub fn elements<T: TensorElement>(&self) -> Result<TensorIter<'_, T>, BackendError> {
        let itemsize = if self.elements.is_none() && T::matches(self.datatype) {
            self.datatype.itemsize()
        } else {
            None
        };
        let Some(itemsize) = itemsize else {
            return Err(BackendError::internal(format!(
                "tensor {} has datatype {}; the requested element type does not decode it",
                self.name,
                self.datatype.as_str()
            )));
        };
        Ok(TensorIter {
            chunks: self.raw.chunks_exact(itemsize),
            datatype: self.datatype,
            marker: PhantomData,
        })
    }
}

mod sealed {
    pub trait Sealed {}
}

/// A Rust scalar decodable from a tensor's little-endian element bytes.
///
/// Sealed: the impls in this module are the complete set. `u16` also decodes
/// `BF16` (bit patterns — Python `uint16` view parity) and `f32` also decodes
/// `FP16` (exact widening; std has no `f16`).
pub trait TensorElement: sealed::Sealed + Sized {
    /// Whether a tensor of `datatype` decodes into this scalar.
    fn matches(datatype: TensorDatatype) -> bool;

    /// Decode one element from a `datatype.itemsize()`-byte chunk. `None`
    /// only when the chunk length violates that contract, which chunks from
    /// [`TensorView::elements`] never do.
    fn decode_le(datatype: TensorDatatype, chunk: &[u8]) -> Option<Self>;
}

macro_rules! impl_plain_element {
    ($ty:ty, $datatype:ident, $size:expr) => {
        impl sealed::Sealed for $ty {}
        impl TensorElement for $ty {
            fn matches(datatype: TensorDatatype) -> bool {
                datatype == TensorDatatype::$datatype
            }
            fn decode_le(_datatype: TensorDatatype, chunk: &[u8]) -> Option<Self> {
                let bytes: [u8; $size] = chunk.try_into().ok()?;
                Some(<$ty>::from_le_bytes(bytes))
            }
        }
        impl TensorOutputElement for $ty {
            const DATATYPE: TensorDatatype = TensorDatatype::$datatype;
            fn to_data_value(&self) -> Value {
                Value::from(*self)
            }
        }
    };
}

impl_plain_element!(i8, Int8, 1);
impl_plain_element!(u8, UInt8, 1);
impl_plain_element!(i16, Int16, 2);
impl_plain_element!(i32, Int32, 4);
impl_plain_element!(u32, UInt32, 4);
impl_plain_element!(i64, Int64, 8);
impl_plain_element!(u64, UInt64, 8);

impl sealed::Sealed for bool {}
impl TensorElement for bool {
    fn matches(datatype: TensorDatatype) -> bool {
        datatype == TensorDatatype::Bool
    }
    fn decode_le(_datatype: TensorDatatype, chunk: &[u8]) -> Option<Self> {
        chunk.first().map(|byte| *byte != 0)
    }
}
impl TensorOutputElement for bool {
    const DATATYPE: TensorDatatype = TensorDatatype::Bool;
    fn to_data_value(&self) -> Value {
        Value::Bool(*self)
    }
}

impl sealed::Sealed for u16 {}
impl TensorElement for u16 {
    fn matches(datatype: TensorDatatype) -> bool {
        matches!(datatype, TensorDatatype::UInt16 | TensorDatatype::Bf16)
    }
    fn decode_le(_datatype: TensorDatatype, chunk: &[u8]) -> Option<Self> {
        let bytes: [u8; 2] = chunk.try_into().ok()?;
        Some(u16::from_le_bytes(bytes))
    }
}
impl TensorOutputElement for u16 {
    // Output maps u16 to UINT16 (Python `_NP_DTYPE_INV` parity); BF16 outputs
    // go through `TensorOutput::bf16`.
    const DATATYPE: TensorDatatype = TensorDatatype::UInt16;
    fn to_data_value(&self) -> Value {
        Value::from(*self)
    }
}

impl sealed::Sealed for f32 {}
impl TensorElement for f32 {
    fn matches(datatype: TensorDatatype) -> bool {
        matches!(datatype, TensorDatatype::Fp32 | TensorDatatype::Fp16)
    }
    fn decode_le(datatype: TensorDatatype, chunk: &[u8]) -> Option<Self> {
        match datatype {
            TensorDatatype::Fp16 => {
                let bytes: [u8; 2] = chunk.try_into().ok()?;
                Some(f16_bits_to_f32(u16::from_le_bytes(bytes)))
            }
            _ => {
                let bytes: [u8; 4] = chunk.try_into().ok()?;
                Some(f32::from_le_bytes(bytes))
            }
        }
    }
}
impl TensorOutputElement for f32 {
    const DATATYPE: TensorDatatype = TensorDatatype::Fp32;
    fn to_data_value(&self) -> Value {
        f64_data_value(f64::from(*self))
    }
}

impl sealed::Sealed for f64 {}
impl TensorElement for f64 {
    fn matches(datatype: TensorDatatype) -> bool {
        datatype == TensorDatatype::Fp64
    }
    fn decode_le(_datatype: TensorDatatype, chunk: &[u8]) -> Option<Self> {
        let bytes: [u8; 8] = chunk.try_into().ok()?;
        Some(f64::from_le_bytes(bytes))
    }
}
impl TensorOutputElement for f64 {
    const DATATYPE: TensorDatatype = TensorDatatype::Fp64;
    fn to_data_value(&self) -> Value {
        f64_data_value(*self)
    }
}

/// Iterator over decoded tensor elements; see [`TensorView::elements`].
#[derive(Debug)]
pub struct TensorIter<'a, T> {
    chunks: std::slice::ChunksExact<'a, u8>,
    datatype: TensorDatatype,
    marker: PhantomData<T>,
}

impl<T: TensorElement> Iterator for TensorIter<'_, T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        let chunk = self.chunks.next()?;
        T::decode_le(self.datatype, chunk)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.chunks.size_hint()
    }
}

impl<T: TensorElement> ExactSizeIterator for TensorIter<'_, T> {}
impl<T: TensorElement> std::iter::FusedIterator for TensorIter<'_, T> {}

/// Widen IEEE 754 half-precision bits to `f32`. Exact: every half, subnormal
/// included, is representable in `f32` (the `f64` intermediate is exact too).
fn f16_bits_to_f32(bits: u16) -> f32 {
    let sign = if bits & 0x8000 != 0 {
        -1.0_f64
    } else {
        1.0_f64
    };
    let exponent = (bits >> 10) & 0x1F;
    let mantissa = f64::from(bits & 0x03FF);
    let value = match exponent {
        0 => sign * mantissa * f64::powi(2.0, -24),
        0x1F if mantissa == 0.0 => sign * f64::INFINITY,
        0x1F => f64::NAN,
        e => sign * (1.0 + mantissa / 1024.0) * f64::powi(2.0, i32::from(e) - 15),
    };
    value as f32
}

/// JSON has no NaN/inf representation; map non-finite floats to `null`
/// rather than panicking (serde_json's own convention).
fn f64_data_value(value: f64) -> Value {
    serde_json::Number::from_f64(value).map_or(Value::Null, Value::Number)
}

/// Parse a whole request payload: a Triton binary payload yields typed
/// views; any other payload yields an empty map (Python `parse_inputs` with
/// `binary_data is None` parity).
///
/// # Errors
///
/// Same as [`parse_inputs`].
pub fn parse_payload(
    payload: &InboundPayload,
) -> Result<BTreeMap<String, TensorView>, BackendError> {
    match payload {
        InboundPayload::TritonBinary { head, inputs } => parse_inputs(head, inputs),
        InboundPayload::Json(_) | InboundPayload::Raw { .. } => Ok(BTreeMap::new()),
    }
}

/// Build typed views over `inputs` from the JSON `head` metadata
/// (`inputs[].datatype/shape`), zero-copy over the wire buffers. Binary
/// inputs with no matching head entry fail the datatype check; head entries
/// with no binary input are ignored (Python parity).
///
/// # Errors
///
/// Returns `BackendError::bad_request` (400) with code
/// [`INVALID_TRITON_BINARY_HEAD`] when an input is missing its datatype, the
/// datatype is unknown, the shape is not an array of non-negative integers,
/// the byte length is not a multiple of the itemsize, the shape product
/// overflows or mismatches the element count, or a `BYTES` block is
/// truncated or overrun. Malformed client input never panics and never
/// escapes as a 500.
pub fn parse_inputs(
    head: &Value,
    inputs: &BTreeMap<String, Bytes>,
) -> Result<BTreeMap<String, TensorView>, BackendError> {
    let mut views = BTreeMap::new();
    for (name, raw) in inputs {
        let meta = input_meta(head, name);
        let datatype_name = meta
            .and_then(|entry| entry.get("datatype"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                invalid_head(format!("input {name} is missing datatype in the JSON head"))
            })?;
        let datatype = TensorDatatype::parse(datatype_name).ok_or_else(|| {
            invalid_head(format!(
                "unsupported datatype {datatype_name:?} for input {name}"
            ))
        })?;
        let shape = match meta.and_then(|entry| entry.get("shape")) {
            None | Some(Value::Null) => None,
            Some(value) => Some(parse_shape(name, value)?),
        };
        let elements = if datatype == TensorDatatype::Bytes {
            let elements = decode_bytes_elements(name, raw)?;
            check_shape_count(name, shape.as_deref(), elements.len())?;
            Some(elements)
        } else {
            check_numeric_length(name, datatype, shape.as_deref(), raw.len())?;
            None
        };
        views.insert(
            name.clone(),
            TensorView {
                name: name.clone(),
                datatype,
                shape,
                raw: raw.clone(),
                elements,
            },
        );
    }
    Ok(views)
}

/// The head's `inputs[]` entry for `name`; non-object entries never match
/// (Python builds the same name → entry map from dict items only).
fn input_meta<'a>(head: &'a Value, name: &str) -> Option<&'a Value> {
    head.get("inputs")?
        .as_array()?
        .iter()
        .find(|entry| entry.get("name").and_then(Value::as_str) == Some(name))
}

fn parse_shape(name: &str, value: &Value) -> Result<Vec<usize>, BackendError> {
    let invalid = || {
        invalid_head(format!(
            "input {name}: shape must be an array of integers, got {value}"
        ))
    };
    let dims = value.as_array().ok_or_else(invalid)?;
    dims.iter()
        .map(|dim| {
            // JSON bools, floats, and strings fail `as_u64` (Python rejects
            // them via the int-not-bool check); negative dimensions are
            // rejected outright — stricter than numpy's `-1` inference, a
            // request declares concrete dimensions.
            dim.as_u64()
                .and_then(|dim| usize::try_from(dim).ok())
                .ok_or_else(invalid)
        })
        .collect()
}

fn shape_product(dims: &[usize]) -> Option<usize> {
    dims.iter()
        .try_fold(1usize, |acc, dim| acc.checked_mul(*dim))
}

fn check_numeric_length(
    name: &str,
    datatype: TensorDatatype,
    shape: Option<&[usize]>,
    byte_len: usize,
) -> Result<(), BackendError> {
    let mismatch = |detail: String| {
        invalid_head(format!(
            "input {name} data does not match declared datatype/shape: {detail}"
        ))
    };
    // The caller matched the BYTES datatype away; a missing itemsize here is
    // an SDK bug, not client input.
    let Some(itemsize) = datatype.itemsize() else {
        return Err(BackendError::internal(format!(
            "datatype {} has no fixed itemsize",
            datatype.as_str()
        )));
    };
    if !byte_len.is_multiple_of(itemsize) {
        return Err(mismatch(format!(
            "byte length {byte_len} is not a multiple of itemsize {itemsize}"
        )));
    }
    check_shape_count(name, shape, byte_len / itemsize)
}

/// Reject a declared shape whose product differs from the element count.
/// Both the fixed-width and `BYTES` paths share this rule; an absent shape
/// leaves the count derived from the payload, and an empty shape has product
/// one (the scalar case).
fn check_shape_count(
    name: &str,
    shape: Option<&[usize]>,
    count: usize,
) -> Result<(), BackendError> {
    let Some(dims) = shape else {
        return Ok(());
    };
    let mismatch = |detail: String| {
        invalid_head(format!(
            "input {name} data does not match declared datatype/shape: {detail}"
        ))
    };
    let product = shape_product(dims)
        .ok_or_else(|| mismatch(format!("shape {dims:?} product overflows usize")))?;
    if product != count {
        return Err(mismatch(format!(
            "shape {dims:?} implies {product} elements, got {count}"
        )));
    }
    Ok(())
}

/// `BYTES` datatype: each element is a 4-byte LE length prefix plus content
/// (symmetric with the BYTES arm of the core's response `encode_value`).
/// Elements are zero-copy slices of `raw`; truncation/overrun is a 400.
fn decode_bytes_elements(name: &str, raw: &Bytes) -> Result<Vec<Bytes>, BackendError> {
    let mut elements = Vec::new();
    let mut offset = 0usize;
    while offset < raw.len() {
        let prefix = offset
            .checked_add(4)
            .and_then(|end| raw.get(offset..end))
            .and_then(|chunk| <[u8; 4]>::try_from(chunk).ok())
            .map(u32::from_le_bytes);
        let Some(element_len) = prefix else {
            return Err(invalid_head(format!(
                "input {name}: truncated BYTES length prefix"
            )));
        };
        offset += 4;
        let element = (element_len as usize)
            .checked_add(offset)
            .and_then(|end| raw.get(offset..end).map(|slice| (end, slice)));
        let Some((end, element)) = element else {
            return Err(invalid_head(format!(
                "input {name}: BYTES element overruns the binary block"
            )));
        };
        // Zero-copy: the element shares `raw`'s allocation.
        elements.push(raw.slice_ref(element));
        offset = end;
    }
    Ok(elements)
}

/// A Rust scalar encodable as KServe envelope JSON data.
///
/// Sealed; the impls are the Python `_NP_DTYPE_INV` parity set. There is
/// deliberately no `u16` → `BF16` mapping (Python maps `uint16` to `UINT16`);
/// use [`TensorOutput::bf16`] for BF16 outputs.
pub trait TensorOutputElement: sealed::Sealed {
    /// The KServe datatype emitted for this scalar.
    const DATATYPE: TensorDatatype;

    /// The JSON data element for this scalar.
    fn to_data_value(&self) -> Value;
}

/// One output tensor in a [`build_response`] envelope.
#[derive(Clone, Debug, PartialEq)]
pub struct TensorOutput {
    name: String,
    shape: Vec<usize>,
    datatype: TensorDatatype,
    data: Vec<Value>,
}

impl TensorOutput {
    /// Full-control constructor: explicit datatype, shape, and flat row-major
    /// JSON data. Prefer the typed helpers ([`Self::typed`], [`Self::fp16`],
    /// [`Self::bf16`], [`Self::bytes`]) over hand-written JSON.
    ///
    /// # Errors
    ///
    /// Returns `BackendError::bad_request` (400) with code
    /// [`INVALID_ENVELOPE`] when the shape product overflows or does not
    /// match the flat data length, or a `BYTES` element is not a JSON string
    /// (the core's binary encoder accepts only strings for `BYTES`).
    pub fn new(
        name: impl Into<String>,
        datatype: TensorDatatype,
        shape: Vec<usize>,
        data: Vec<Value>,
    ) -> Result<Self, BackendError> {
        let name = name.into();
        let invalid = |detail: String| invalid_envelope(format!("output {name}: {detail}"));
        let product = shape_product(&shape)
            .ok_or_else(|| invalid(format!("shape {shape:?} product overflows usize")))?;
        if product != data.len() {
            return Err(invalid(format!(
                "shape {shape:?} implies {product} elements, got {}",
                data.len()
            )));
        }
        if datatype == TensorDatatype::Bytes && data.iter().any(|element| !element.is_string()) {
            return Err(invalid(
                "BYTES data elements must be JSON strings".to_string(),
            ));
        }
        Ok(Self {
            name,
            shape,
            datatype,
            data,
        })
    }

    /// Typed helper: the datatype comes from `T`, `values` is the flat
    /// row-major data.
    ///
    /// # Errors
    ///
    /// Same as [`Self::new`].
    pub fn typed<T: TensorOutputElement>(
        name: impl Into<String>,
        shape: Vec<usize>,
        values: impl IntoIterator<Item = T>,
    ) -> Result<Self, BackendError> {
        Self::new(
            name,
            T::DATATYPE,
            shape,
            values
                .into_iter()
                .map(|value| value.to_data_value())
                .collect(),
        )
    }

    /// FP16 output: `f32` values the core's response encoder narrows to half
    /// precision (Python's `float16` inverse mapping parity).
    ///
    /// # Errors
    ///
    /// Same as [`Self::new`].
    pub fn fp16(
        name: impl Into<String>,
        shape: Vec<usize>,
        values: impl IntoIterator<Item = f32>,
    ) -> Result<Self, BackendError> {
        Self::new(
            name,
            TensorDatatype::Fp16,
            shape,
            values
                .into_iter()
                .map(|value| f64_data_value(f64::from(value)))
                .collect(),
        )
    }

    /// BF16 output: `f32` values the core's response encoder narrows with
    /// round-to-nearest-even.
    ///
    /// # Errors
    ///
    /// Same as [`Self::new`].
    pub fn bf16(
        name: impl Into<String>,
        shape: Vec<usize>,
        values: impl IntoIterator<Item = f32>,
    ) -> Result<Self, BackendError> {
        Self::new(
            name,
            TensorDatatype::Bf16,
            shape,
            values
                .into_iter()
                .map(|value| f64_data_value(f64::from(value)))
                .collect(),
        )
    }

    /// BYTES output: string elements (the core's binary encoder accepts only
    /// JSON strings for `BYTES`).
    ///
    /// # Errors
    ///
    /// Same as [`Self::new`].
    pub fn bytes<S: Into<String>>(
        name: impl Into<String>,
        shape: Vec<usize>,
        values: impl IntoIterator<Item = S>,
    ) -> Result<Self, BackendError> {
        Self::new(
            name,
            TensorDatatype::Bytes,
            shape,
            values
                .into_iter()
                .map(|value| Value::String(value.into()))
                .collect(),
        )
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn datatype(&self) -> TensorDatatype {
        self.datatype
    }

    pub fn shape(&self) -> &[usize] {
        &self.shape
    }

    pub fn data(&self) -> &[Value] {
        &self.data
    }

    fn to_json(&self) -> Value {
        serde_json::json!({
            "name": self.name,
            "shape": self.shape,
            "datatype": self.datatype.as_str(),
            "data": self.data,
        })
    }
}

/// Assemble the KServe envelope `{id?, outputs: [{name, shape, datatype,
/// data}]}` (Python `build_response` parity). `data` is flat row-major —
/// KServe JSON data is 1-D; the core's response conversion layer rejects
/// nesting. An empty `request_id` is omitted, matching Python's truthiness
/// check.
pub fn build_response(outputs: &[TensorOutput], request_id: Option<&str>) -> Value {
    let mut envelope = serde_json::Map::new();
    envelope.insert(
        "outputs".to_string(),
        Value::Array(outputs.iter().map(TensorOutput::to_json).collect()),
    );
    if let Some(id) = request_id.filter(|id| !id.is_empty()) {
        envelope.insert("id".to_string(), Value::from(id));
    }
    Value::Object(envelope)
}
