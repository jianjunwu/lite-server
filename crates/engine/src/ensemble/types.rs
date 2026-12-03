use bytes::Bytes;
use indexmap::IndexMap;
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

// ===== EnsembleValue: typed step input/output =====

/// A worker's response metadata for one step. Only the
/// OUTPUT step's copy has client-visible semantics — it rides
/// `EnsembleOutcome::Unary` to the transport, which injects it the same way
/// the direct unary path injects a worker's response headers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StepResponseMeta {
    /// The worker's HTTP status; 0 = none supplied (keep the transport's own).
    pub status_code: u16,
    pub headers: HashMap<String, String>,
}

impl StepResponseMeta {
    /// Build from a worker's `SingleResponse` fields. `None` when the
    /// worker supplied nothing — so the transport keeps its own default
    /// rather than having it overwritten with an empty value.
    pub fn from_worker(status_code: i32, headers: &HashMap<String, String>) -> Option<Self> {
        let status_code = u16::try_from(status_code).unwrap_or(0);
        if status_code == 0 && headers.is_empty() {
            return None;
        }
        Some(Self {
            status_code,
            headers: headers.clone(),
        })
    }
}

/// The materialized outputs of one step — `(context key, value)` pairs
/// (MIMO: `step.alias` keys; undeclared steps yield the single `step` key)
/// plus the response metadata collected on the way.
#[derive(Debug, PartialEq)]
pub struct StepResults {
    pub values: Vec<(String, EnsembleValue)>,
    pub meta: Option<StepResponseMeta>,
}

impl StepResults {
    /// A single unnamed output (the historical undeclared-steps shape).
    pub fn single(key: String, value: EnsembleValue) -> Self {
        Self {
            values: vec![(key, value)],
            meta: None,
        }
    }
}

/// A value flowing through an ensemble DAG edge.
///
/// `Json` is the historical path — all steps participate in field-level
/// `$ref` resolution and merge into JSON objects. `Binary` is the
/// passthrough path; MIMO boundedly opens binary flow between internal
/// steps: whole-value references only, declared types, sole-input
/// consumption. Binary also carries optional shape/datatype
/// metadata (carried from the KServe envelope head).
///
/// `Envelope` is the MIMO request-side wire form: a KServe JSON
/// head plus the binary tail — internal only, produced by the transport
/// de-framing shims and consumed by `parse_root_inputs`; it NEVER flows
/// on a DAG edge (every step output is Json or Binary).
#[derive(Debug, PartialEq)]
pub enum EnsembleValue {
    Json(serde_json::Value),
    /// A raw-resident step output — the worker's JSON bytes
    /// kept unparsed in the context. Whole references splice the original
    /// bytes into downstream payloads (zero parse/re-serialize); a field
    /// access parses ONCE and caches the shared `Arc<Value>`.
    RawJson(Arc<RawJsonValue>),
    Binary(
        Bytes,
        String,           /* content_type */
        Option<Vec<i64>>, /* shape */
        Option<String>,   /* datatype */
    ),
    Envelope {
        head: serde_json::Value,
        tail: Bytes,
    },
}

/// Raw-resident JSON bytes + a lazy once-parsed cache. The
/// cache holds the shared `Arc<Value>` so field accesses parse once and every
/// consumer shares one allocation.
#[derive(Debug)]
pub struct RawJsonValue {
    pub bytes: Bytes,
    parsed: std::sync::OnceLock<Arc<Value>>,
}

impl PartialEq for RawJsonValue {
    /// Equality on the BYTES (the parse cache is derived state).
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl RawJsonValue {
    pub fn new(bytes: Bytes) -> Self {
        Self {
            bytes,
            parsed: std::sync::OnceLock::new(),
        }
    }

    /// Parse once (racing parses discard the loser — equivalent values).
    ///
    /// # Errors
    ///
    /// Returns the `serde_json` error when `bytes` is not valid JSON; the
    /// cache stays unpopulated, so a later call retries the parse.
    pub fn parse(&self) -> Result<&Arc<Value>, serde_json::Error> {
        if let Some(v) = self.parsed.get() {
            return Ok(v);
        }
        let v = Arc::new(serde_json::from_slice(&self.bytes)?);
        // A racing parse may have won the slot; either value is equivalent.
        Ok(self.parsed.get_or_init(|| v))
    }
}

impl EnsembleValue {
    /// The media type this value carries, if any — the content-type a
    /// `passthrough` step re-states alongside the verbatim bytes. Only the
    /// Binary form has one; JSON (and raw JSON) is a JSON payload by
    /// construction, and an envelope never reaches a step payload.
    pub fn content_type(&self) -> Option<String> {
        match self {
            EnsembleValue::Binary(_, ct, ..) => Some(ct.clone()),
            _ => None,
        }
    }
}

impl Clone for EnsembleValue {
    fn clone(&self) -> Self {
        match self {
            EnsembleValue::Json(v) => EnsembleValue::Json(v.clone()),
            EnsembleValue::RawJson(r) => EnsembleValue::RawJson(Arc::clone(r)),
            EnsembleValue::Binary(b, ct, shape, dt) => {
                EnsembleValue::Binary(b.clone(), ct.clone(), shape.clone(), dt.clone())
            }
            EnsembleValue::Envelope { head, tail } => EnsembleValue::Envelope {
                head: head.clone(),
                tail: tail.clone(),
            },
        }
    }
}

// ===== Config parsing =====

// The ensemble schema denies unknown fields — keys from a newer release
// (params/when/outputs/dags/inputs/step.outputs, 0.9.0) or plain typos must
// fail fast at load, never be silently ignored (a swallowed `stream:` typo
// would silently disable streaming). NOTE: only the ensemble section denies —
// the top-level file shares space with model-config keys (max_batch_size …),
// so EnsembleConfig itself must stay open.
#[derive(Debug, Clone, Deserialize)]
pub struct EnsembleConfig {
    pub ensemble: EnsembleBlock,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnsembleBlock {
    /// Required in the single-set form; FORBIDDEN (empty)
    /// in the dags form — everything lives inside the sets.
    #[serde(default)]
    pub steps: Vec<EnsembleStepRaw>,
    /// Explicit DAG output — `$stepN` or `$stepN.field`.
    /// Omitted = `steps.last()` (historical semantics).
    #[serde(default)]
    pub output: Option<String>,
    /// MIMO: request-level named inputs — the static type
    /// environment's root. None = the historical single anonymous input
    /// (`$request`); Some = the KServe-envelope wire, `$inputs.NAME`
    /// refs, and no anonymous root.
    #[serde(default)]
    pub inputs: Option<IndexMap<String, InputDecl>>,
    /// Multi-sink outputs `{alias: $ref}` — mutually
    /// exclusive with `output`; the response is a KServe envelope
    /// (JSON head outputs[] + binary tail). Absent = the historical
    /// single-output contract.
    #[serde(default)]
    pub outputs: Option<IndexMap<String, String>>,
    /// Named DAG sets selected via `x-lite-dag` — each set
    /// carries its own steps/output/outputs/inputs and validates
    /// independently. Present = the dags form (top-level fields
    /// forbidden); absent = the historical single-set form.
    #[serde(default)]
    pub dags: Option<IndexMap<String, EnsembleDagSet>>,
    /// Optional `$request.<path>` ref naming the request-body field
    /// whose string value selects the DAG set when the `x-lite-dag`
    /// header/metadata is absent. Dags form only; the path is
    /// validated at load and rejected alongside declared-inputs sets
    /// (MIMO envelopes carry no anonymous `$request` root).
    #[serde(default)]
    pub dag_selector: Option<String>,
}

/// A named DAG set — the same field surface as the
/// single-set form (steps/output/outputs/inputs), validated through the
/// same pipeline (independent per-set validation).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnsembleDagSet {
    pub steps: Vec<EnsembleStepRaw>,
    #[serde(default)]
    pub output: Option<String>,
    #[serde(default)]
    pub outputs: Option<IndexMap<String, String>>,
    #[serde(default)]
    pub inputs: Option<IndexMap<String, InputDecl>>,
}

/// MIMO: a named root input's declaration — the static type of
/// `$inputs.NAME`. `type` is mandatory (the static type environment's
/// foundation); the shape/datatype fields are carried onto the Binary value
/// (hint-only, never enforced).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputDecl {
    #[serde(rename = "type")]
    pub ty: InputType,
    /// Required (default true) means the envelope must carry the input.
    #[serde(default = "default_true")]
    pub required: bool,
    /// json only; a default makes the input never-absent (not
    /// conditional).
    pub default: Option<serde_json::Value>,
    /// binary only: expected MIME — documentation/hint, not enforced.
    pub content_type: Option<String>,
    /// binary only: expected shape — hint, carried onto the value.
    pub shape: Option<Vec<i64>>,
    /// binary only: expected datatype — hint, carried onto the value.
    pub datatype: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputType {
    Json,
    Binary,
}

fn default_true() -> bool {
    true
}

/// MIMO: a step's named output projection against its single worker
/// response. `type: binary` + no `path` = the whole response (non-JSON
/// media_type); `type: binary` + `path` = a `$binary_b64` marker object at
/// that JSON path (secondary in-JSON path); `type: json` = a `$.a.b`-style
/// projection.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepOutputDecl {
    #[serde(rename = "type")]
    pub ty: InputType,
    pub path: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnsembleStepRaw {
    pub name: String,
    pub model: String,
    /// Omitted or "latest" resolves at EXECUTION time via the
    /// request-scoped snapshot (registry active); explicit versions keep
    /// the historical behavior. Stored unresolved in the plan — the cache
    /// never invalidates on active-version drift.
    #[serde(default)]
    pub version: Option<String>,
    /// `None` = the key was omitted. Only `passthrough` steps may
    /// omit it — the combination is rejected at load, so a forgotten
    /// `inputs:` keeps failing fast (with a rule id, not a bare serde
    /// message) instead of silently posting an empty object.
    #[serde(default)]
    pub inputs: Option<HashMap<String, String>>,
    /// Tail streaming. The streaming step must be the DAG output
    /// (config `steps.last()`, or the explicit `output`).
    #[serde(default)]
    pub stream: bool,
    /// Request-header forwarding — an explicit per-step allowlist
    /// of parent-request header names. Empty (default) = nothing is
    /// forwarded; headers never leak implicitly. Names are lowercased at
    /// load because HTTP/gRPC header lookup is case-insensitive.
    #[serde(default)]
    pub forward_headers: Vec<String>,
    /// Body passthrough — the step's outbound payload is the
    /// request root's raw bytes, byte-identical (no parse → re-serialize).
    /// Mutually exclusive with `inputs` / `params`.
    #[serde(default)]
    pub passthrough: bool,
    /// Constant step parameters merged into the assembled JSON
    /// payload (params win on key conflicts). Binary assembly has no params
    /// semantics — a non-empty params on a Binary step is rejected at
    /// assembly time.
    #[serde(default)]
    pub params: HashMap<String, Value>,
    /// Per-step wall-clock cap (seconds); None = parent
    /// deadline only.
    #[serde(default)]
    pub timeout_secs: Option<f64>,
    /// Fault tolerance — `fail` (default, historical) or
    /// `skip` (the step's absence must be parse-provable: no downstream
    /// references, no ensemble.output, never on a streaming step).
    #[serde(default)]
    pub on_error: Option<OnErrorKind>,
    /// Worker-inference retries (5xx/timeouts only, exponential
    /// backoff; 4xx is a client contract and never retries). For streaming
    /// steps the window is build-limited (send_stream → first non-Error
    /// frame). Default 0 = historical single attempt.
    #[serde(default)]
    pub retries: Option<u32>,
    /// MIMO: step-level named outputs — projections against
    /// the single worker response. None = the historical single output
    /// (`$stepX`, static type json). Streaming steps must not declare
    /// outputs (chunks have no named-output semantics).
    #[serde(default)]
    pub outputs: Option<IndexMap<String, StepOutputDecl>>,
    /// A when condition — false skips the step at runtime
    /// (the skip channel; streaming × when is forbidden).
    #[serde(default)]
    pub when: Option<String>,
}

/// Step fault tolerance modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnErrorKind {
    #[default]
    Fail,
    Skip,
}

/// When-expression operators — the whitelisted set only
/// (no arbitrary expression evaluation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenOp {
    Eq,
    Neq,
    Contains,
    In,
}

/// The when-expression target — the whitelist:
/// `$request.dag` / `$request.client_ip` / `$inputs.NAME[.path]`.
#[derive(Debug, Clone, PartialEq)]
pub enum WhenTarget {
    Dag,
    ClientIp,
    Input { name: String, path: Option<String> },
}

/// A parsed `when: "<ref> <op> <literal>"` expression.
#[derive(Debug, Clone)]
pub struct WhenExpr {
    pub target: WhenTarget,
    pub op: WhenOp,
    pub literal: serde_json::Value,
}

#[derive(Debug, Clone)]
pub struct EnsembleStep {
    pub name: String,
    pub model: String,
    /// Unresolved form — None = omitted/"latest" (execution-time
    /// resolution via the snapshot).
    pub version: Option<String>,
    pub inputs: HashMap<String, String>,
    pub stream: bool,
    /// The validated, lowercased forwarding allowlist (see the
    /// raw field).
    pub forward_headers: Vec<String>,
    /// Payload-free step — the outbound body is the request root
    /// verbatim (see the raw field).
    pub passthrough: bool,
    pub params: HashMap<String, Value>,
    pub timeout_secs: Option<f64>,
    /// Fault tolerance — `fail` (default) or `skip`.
    pub on_error: OnErrorKind,
    /// Worker-inference retry budget (see the raw field).
    pub retries: u32,
    /// MIMO: named output declarations (see the raw field).
    pub outputs_decl: Option<IndexMap<String, StepOutputDecl>>,
    /// The parsed when condition (parse-validated against
    /// the whitelist; evaluated per request).
    pub when: Option<WhenExpr>,
}

lazy_static::lazy_static! {
    pub(crate) static ref REF_RE: Regex = Regex::new(r"^\$(\w+)(?:\.(.+))?$")
        .expect("invalid ensemble ref regex");
    /// Input/alias names — `[A-Za-z_][A-Za-z0-9_]*` (the `$inputs.NAME`
    /// grammar's first segment depends on it).
    pub(crate) static ref IDENT_RE: Regex = Regex::new(r"^[A-Za-z_][A-Za-z0-9_]*$")
        .expect("invalid ident regex");
    /// Projection paths for `step.outputs` — `$.a.b` dot segments only, no
    /// array subscripts or filters.
    pub(crate) static ref JSON_PATH_RE: Regex =
        Regex::new(r"^\$(\.[A-Za-z_][A-Za-z0-9_]*)+$").expect("invalid json path regex");
    /// `when: "$ref OP literal"` — OP in the whitelisted set.
    pub(crate) static ref WHEN_RE: Regex =
        // `\s+` before the operator: a glued token (`$request.dagin [...]`)
        // must fail fast, not backtrack into target `dag` + op `in`.
        Regex::new(r"^\$(\S+)\s+(==|!=|contains|in)\s*(.+)$").expect("invalid when regex");
}
