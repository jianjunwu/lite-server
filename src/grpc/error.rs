//! Error mapping: worker/AppError error signals → gRPC status codes, with
//! graded severity logging (P1-1) and retry-after metadata (§4.0.9).

use crate::error::AppError;
use tonic::metadata::MetadataValue;
use tonic::Status;

/// Map an HTTP status code (from the worker's Status.message) to a gRPC code.
pub(super) fn http_status_to_grpc_code(http_status: u16) -> tonic::Code {
    match http_status {
        400 | 422 => tonic::Code::InvalidArgument,
        401 => tonic::Code::Unauthenticated,
        403 => tonic::Code::PermissionDenied,
        404 => tonic::Code::NotFound,
        // F-30: 405 Method Not Allowed — gRPC has no analogue; Unimplemented
        // ("this operation shape is not supported") is the conventional
        // mapping. It deliberately does NOT join is_client_class (locked by
        // test_server_fault_codes_log_at_error).
        405 => tonic::Code::Unimplemented,
        409 => tonic::Code::AlreadyExists,
        // A backend that did not advertise the requested capability: the
        // operation shape is unsupported, not an internal fault.
        501 => tonic::Code::Unimplemented,
        // F11b: upload size cap — align with tonic's own oversized-decode
        // behavior (ResourceExhausted) rather than falling through to Internal.
        413 => tonic::Code::ResourceExhausted,
        429 => tonic::Code::ResourceExhausted,
        // F-18: 502 Bad Gateway (upstream crash/malformed response) is
        // "upstream unavailable", not an internal server bug.
        502 => tonic::Code::Unavailable,
        503 => tonic::Code::Unavailable,
        504 => tonic::Code::DeadlineExceeded,
        _ => tonic::Code::Internal,
    }
}

/// Map an [`AppError`] to a gRPC [`Status`] for the Admin service (D4:
/// centralized mapping — admin RPCs reuse this instead of inlining). Derives
/// the gRPC code from the same HTTP status the REST path returns
/// ([`AppError::IntoResponse`]) and carries only the sanitized public message
/// (no internal detail / path leak, D4 details 白名单). Used by P6 Admin RPCs.
pub(crate) fn app_error_to_grpc_status(e: &AppError) -> Status {
    // ModelError carries its own status_code + model-author-facing detail.
    if let AppError::ModelError(d) = e {
        let code = http_status_to_grpc_code(d.status_code);
        return Status::new(code, format!("[{}] {}", d.error_type, d.detail));
    }
    // E3/E5: deleting an active version without force is a state-precondition
    // failure (client must force or activate another version first), not a
    // resource-existence conflict — map it independently of the generic 409
    // (which stays AlreadyExists for worker-signalled conflicts).
    if let AppError::Conflict(_) = e {
        return Status::new(tonic::Code::FailedPrecondition, e.client_message());
    }
    let http_status: u16 = match e {
        AppError::ModelNotFound(_) | AppError::VersionNotFound(_, _) | AppError::RouteNotFound => {
            404
        }
        AppError::ModelNotReady(_) | AppError::QueueFull(_) => 503,
        AppError::VersionAlreadyLoaded(_, _) => 409,
        AppError::InferenceTimeout(_) | AppError::IdleTimeout(_) => 504,
        AppError::BadGateway(_) => 502,
        AppError::Validation(_)
        | AppError::Config(_)
        | AppError::Serialization(_)
        | AppError::InvalidRequestBody(_)
        | AppError::InvalidQueryParam(_) => 400,
        AppError::FrameTooLarge | AppError::PayloadTooLarge { .. } => 413,
        AppError::RateLimitExceeded { .. } => 429,
        AppError::StreamingCapacityExceeded(_) => 429,
        AppError::Unauthorized(_) => 401,
        AppError::MethodNotAllowed => 405,
        AppError::NotImplemented(_) => 501,
        _ => 500,
    };
    // client_message, not pub_error_message: the passthrough variants
    // (InvalidRequestBody / InvalidQueryParam / Conflict / PayloadTooLarge /
    // UnsupportedMediaType / Unauthorized) carry client-safe detail — the
    // same message contract as the HTTP JSON `error` field.
    let status = Status::new(http_status_to_grpc_code(http_status), e.client_message());
    // §4.0.9 收口:瞬态错误 → retry-after(对齐 HTTP 侧 Retry-After: 1 的同一
    // 集合,src/error.rs AppError::canonical:QueueFull / BadGateway /
    // WorkerRecycling / StreamingCapacityExceeded,以及直连路径的
    // with_retry_after)。这几个变体在 HTTP 与 gRPC 上是同一个瞬态事件,客户端的
    // 退避决策不能因协议而异。
    if matches!(
        e,
        AppError::QueueFull(_)
            | AppError::BadGateway(_)
            | AppError::WorkerRecycling(_)
            | AppError::StreamingCapacityExceeded(_)
    ) {
        with_retry_after(status, 1)
    } else {
        status
    }
}

/// Map an error_type string (from a structured stream error) to a gRPC code.
///
/// The stream error frame carries only `error_type` (no status code), so these
/// arms must agree with the unary face's `http_status_to_grpc_code` for the
/// same exception class (see the `model_error` arm below).
pub(super) fn error_type_to_grpc_code(error_type: &str) -> tonic::Code {
    match error_type {
        "invalid_request_error" => tonic::Code::InvalidArgument,
        // Parity with the unary face: the documented base `HTTPException`
        // (python/lite_server/exceptions.py) defaults to `error_type =
        // "model_error"` and its canonical use is a client-side 400, which
        // unary maps to InvalidArgument via `http_status_to_grpc_code(400)`.
        // Falling through to `Internal` made a plain client rejection look
        // like a non-retryable server bug (and counted it in the 5xx family)
        // as soon as the model raised the base class on a streaming path.
        "model_error" => tonic::Code::InvalidArgument,
        "authentication_error" => tonic::Code::Unauthenticated,
        "permission_denied_error" => tonic::Code::PermissionDenied,
        "not_found_error" => tonic::Code::NotFound,
        "service_unavailable" | "model_not_ready" => tonic::Code::Unavailable,
        // P9-1: a decoupled stream on a model without predict_decoupled.
        "not_implemented" => tonic::Code::FailedPrecondition,
        // B2 (2026-08-28 audit, cluster A): a worker-side cooperative
        // deadline cut must classify like the gateway-side deadline, not as
        // an internal server fault (clients branch retries on the code; the
        // metrics family derives from it too).
        "deadline_exceeded" => tonic::Code::DeadlineExceeded,
        // B2: a recycle-evicted stream is a retryable transient (Q3 parity).
        "worker_recycling" => tonic::Code::Unavailable,
        _ => tonic::Code::Internal,
    }
}

/// Parsed fields from a structured model error JSON payload.
pub(super) struct ParsedModelError {
    pub error_type: String,
    pub message: String,
    pub code: Option<String>,
    pub param: Option<String>,
}

/// Extract structured error fields from a model error JSON payload.
pub(super) fn try_parse_model_error(data: &serde_json::Value) -> Option<ParsedModelError> {
    let err = data.get("error")?;
    let error_type = err.get("type")?.as_str()?.to_string();
    let message = err.get("message")?.as_str()?.to_string();
    let code = err.get("code").and_then(|c| c.as_str()).map(String::from);
    let param = err.get("param").and_then(|p| p.as_str()).map(String::from);
    Some(ParsedModelError {
        error_type,
        message,
        code,
        param,
    })
}

/// Build a gRPC Status from a parsed model error. The message keeps the
/// legacy `[error_type] message` format; code/param are attached as standard
/// gRPC ErrorInfo details so clients can read them programmatically.
pub(super) fn model_error_status(code: tonic::Code, parsed: &ParsedModelError) -> Status {
    use tonic_types::{ErrorDetails, StatusExt};

    let mut metadata = std::collections::HashMap::new();
    metadata.insert("error_type".to_string(), parsed.error_type.clone());
    if let Some(p) = &parsed.param {
        metadata.insert("param".to_string(), p.clone());
    }
    // Same fallback as AppError::error_code() for ModelError
    let reason = parsed.code.as_deref().unwrap_or(&parsed.error_type);
    Status::with_error_details(
        code,
        format!("[{}] {}", parsed.error_type, parsed.message),
        ErrorDetails::with_error_info(reason, "lite-server", metadata),
    )
}

/// Whether a gRPC status code is a client-class error (P1-1). Mirrors the
/// HTTP 4xx/5xx split in error.rs: client-class codes log at info, server
/// faults at error. ResourceExhausted (429) is client-class so a saturated
/// rate limiter doesn't flood error logs; Cancelled is client-initiated.
pub(super) fn is_client_class(code: tonic::Code) -> bool {
    use tonic::Code::*;
    matches!(
        code,
        InvalidArgument
            | FailedPrecondition
            | NotFound
            | OutOfRange
            | Unauthenticated
            | PermissionDenied
            | ResourceExhausted
            | Cancelled
    )
}

/// gRPC 状态码 → 请求指标 status 族（P2-1，蓝图 §4.3 P2-1）：成功 → "2xx"；
/// 客户端类（与 `is_client_class` 同集——InvalidArgument/NotFound/OutOfRange/
/// Unauthenticated/PermissionDenied/ResourceExhausted(限流)/Cancelled）→ "4xx"；
/// 其余服务端故障（Internal/Unavailable/DeadlineExceeded 等）→ "5xx"。
/// queue-full/过载返 Unavailable 天然落 "5xx"（§4.0.9 收口，D5：无 protocol label）。
pub(super) fn grpc_code_to_status_family(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "2xx",
        c if is_client_class(c) => "4xx",
        _ => "5xx",
    }
}

/// Classify a pre-open rejection of a gRPC STREAMING rpc for
/// `liteserver_stream_rejected_total`. Both capacity gates surface as
/// `ResourceExhausted`: the ensemble P10 slot (`StreamingCapacityExceeded`)
/// and the per-model stream-concurrency permit (G4) — both are genuinely
/// concurrency rejections. Everything else that fails before the response
/// opens (auth, unknown model, validation, ...) is an early reject, matching
/// the HTTP adapter's `reject_reason` semantics.
pub(super) fn grpc_stream_reject_reason(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::ResourceExhausted => "concurrency_limit",
        _ => "early_reject",
    }
}

/// Log a gRPC error status with graded severity, then return it (P1-1 parity
/// with HTTP error.rs:256-270 — gRPC handlers previously logged nothing).
pub(crate) fn err(status: Status) -> Status {
    if is_client_class(status.code()) {
        tracing::info!(
            code = ?status.code(),
            message = %status.message(),
            "grpc request error"
        );
    } else {
        tracing::error!(
            code = ?status.code(),
            message = %status.message(),
            "grpc request error"
        );
    }
    status
}

/// Attach a `retry-after` trailing metadata (seconds) to a Status — the gRPC
/// analogue of HTTP's `Retry-After` header for load-shedding / admission
/// rejection (§4.0.9; same metadata key the rate limiter uses).
pub(crate) fn with_retry_after(mut status: Status, secs: u32) -> Status {
    if let Ok(v) = MetadataValue::try_from(secs.to_string().as_str()) {
        status.metadata_mut().insert("retry-after", v);
    }
    status
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic_types::StatusExt;

    /// BUG: `app_error_to_grpc_status` attaches `retry-after` for `QueueFull`
    /// only, while the HTTP sibling (`AppError::canonical`'s header map in
    /// src/error.rs) attaches `Retry-After: 1` for `QueueFull | BadGateway |
    /// WorkerRecycling | StreamingCapacityExceeded` — with a comment claiming
    /// that set exists precisely to "align with gRPC Unavailable +
    /// retry-after metadata".
    ///
    /// So the same transient condition (worker recycled, ensemble DAG
    /// capacity valve exhausted) tells an HTTP client to back off and leaves
    /// a gRPC client with no retry hint at all.
    #[test]
    fn transient_errors_carry_retry_after_on_grpc_like_they_do_on_http() {
        for e in [
            AppError::BadGateway("upstream worker gone".into()),
            AppError::WorkerRecycling("worker recycling".into()),
            AppError::StreamingCapacityExceeded("ensemble dag valve".into()),
            AppError::QueueFull("queue full".into()),
        ] {
            let status = app_error_to_grpc_status(&e);
            assert_eq!(
                status
                    .metadata()
                    .get("retry-after")
                    .map(|v| v.to_str().unwrap()),
                Some("1"),
                "{e:?} must carry retry-after metadata on gRPC (HTTP sends \
                 Retry-After: 1 for the same condition)"
            );
        }
    }

    // --- P1-1: graded error logging (client-class → info, server faults → error) ---

    #[test]
    fn test_is_client_class_codes_log_at_info() {
        use tonic::Code;
        // Client-class codes (HTTP 4xx analogues) — including ResourceExhausted
        // (429): a saturated rate limiter must not flood error logs.
        for code in [
            Code::InvalidArgument,
            Code::NotFound,
            Code::OutOfRange,
            Code::Unauthenticated,
            Code::PermissionDenied,
            Code::ResourceExhausted,
            Code::Cancelled,
        ] {
            assert!(is_client_class(code), "{code:?} should be client-class");
        }
    }

    #[test]
    fn test_server_fault_codes_log_at_error() {
        use tonic::Code;
        for code in [
            Code::Internal,
            Code::Unavailable,
            Code::DeadlineExceeded,
            Code::Unknown,
            Code::DataLoss,
            Code::Unimplemented,
        ] {
            assert!(!is_client_class(code), "{code:?} should be a server fault");
        }
    }

    // --- grpc_code_to_status_family ---

    #[test]
    fn should_classify_stream_reject_reason() {
        // Both capacity gates (ensemble P10 slot, per-model G4 permit) map
        // StreamingCapacityExceeded → 429 → ResourceExhausted; rate limiting
        // is rejected in the interceptor before these wrappers and never
        // reaches this classifier.
        assert_eq!(
            grpc_stream_reject_reason(tonic::Code::ResourceExhausted),
            "concurrency_limit"
        );
        for code in [
            tonic::Code::InvalidArgument,
            tonic::Code::Unauthenticated,
            tonic::Code::NotFound,
            tonic::Code::Unavailable,
            tonic::Code::Internal,
        ] {
            assert_eq!(
                grpc_stream_reject_reason(code),
                "early_reject",
                "{code:?} is not a capacity rejection"
            );
        }
    }

    #[test]
    fn should_map_success_to_2xx() {
        assert_eq!(grpc_code_to_status_family(tonic::Code::Ok), "2xx");
    }

    #[test]
    fn should_map_client_error_codes_to_4xx() {
        // 蓝图映射: InvalidArgument/NotFound/OutOfRange/Unauthenticated/
        // PermissionDenied/ResourceExhausted → "4xx"（ResourceExhausted
        // 专给限流，§4.0.9）。Cancelled 是客户端主动断开，同类。
        for code in [
            tonic::Code::InvalidArgument,
            tonic::Code::NotFound,
            tonic::Code::OutOfRange,
            tonic::Code::Unauthenticated,
            tonic::Code::PermissionDenied,
            tonic::Code::ResourceExhausted,
            tonic::Code::Cancelled,
        ] {
            assert_eq!(grpc_code_to_status_family(code), "4xx", "{code:?}");
        }
    }

    #[test]
    fn should_map_server_fault_codes_to_5xx() {
        // 蓝图映射: Internal/Unavailable/DeadlineExceeded → "5xx"；
        // queue-full/过载返 Unavailable 天然落此族（§4.0.9）。
        for code in [
            tonic::Code::Internal,
            tonic::Code::Unavailable,
            tonic::Code::DeadlineExceeded,
        ] {
            assert_eq!(grpc_code_to_status_family(code), "5xx", "{code:?}");
        }
    }

    // --- worker error signal → gRPC code ---

    #[test]
    fn test_http_status_to_grpc_code() {
        assert_eq!(http_status_to_grpc_code(400), tonic::Code::InvalidArgument);
        assert_eq!(http_status_to_grpc_code(422), tonic::Code::InvalidArgument);
        assert_eq!(http_status_to_grpc_code(401), tonic::Code::Unauthenticated);
        assert_eq!(http_status_to_grpc_code(403), tonic::Code::PermissionDenied);
        assert_eq!(http_status_to_grpc_code(404), tonic::Code::NotFound);
        // F-30: 405 Method Not Allowed is a client-class "this RPC shape is
        // not supported" signal, not an internal server fault — gRPC has no
        // 405 analogue; Unimplemented is the conventional mapping.
        assert_eq!(http_status_to_grpc_code(405), tonic::Code::Unimplemented);
        assert_eq!(
            http_status_to_grpc_code(429),
            tonic::Code::ResourceExhausted
        );
        assert_eq!(http_status_to_grpc_code(503), tonic::Code::Unavailable);
        assert_eq!(http_status_to_grpc_code(504), tonic::Code::DeadlineExceeded);
        // Unknown HTTP status falls back to Internal
        assert_eq!(http_status_to_grpc_code(418), tonic::Code::Internal);
        assert_eq!(http_status_to_grpc_code(500), tonic::Code::Internal);
    }

    #[test]
    fn test_error_type_to_grpc_code() {
        assert_eq!(
            error_type_to_grpc_code("invalid_request_error"),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            error_type_to_grpc_code("authentication_error"),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            error_type_to_grpc_code("permission_denied_error"),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            error_type_to_grpc_code("not_found_error"),
            tonic::Code::NotFound
        );
        assert_eq!(
            error_type_to_grpc_code("service_unavailable"),
            tonic::Code::Unavailable
        );
        assert_eq!(
            error_type_to_grpc_code("model_not_ready"),
            tonic::Code::Unavailable
        );
        // Parity: the base `HTTPException`'s default error_type is the same
        // client-side 400 the unary face maps via http_status_to_grpc_code.
        assert_eq!(
            error_type_to_grpc_code("model_error"),
            tonic::Code::InvalidArgument
        );
        // P9-1: decoupled stream on a model without predict_decoupled.
        assert_eq!(
            error_type_to_grpc_code("not_implemented"),
            tonic::Code::FailedPrecondition
        );
        // Unknown falls back to Internal
        assert_eq!(
            error_type_to_grpc_code("UNKNOWN_CODE"),
            tonic::Code::Internal
        );
    }

    /// Stream/unary parity: raising the documented base `HTTPException` on a
    /// streaming path must not be classified differently from the unary face.
    /// `python/lite_server/exceptions.py` defaults the base class to
    /// `error_type = "model_error"` with a 400 status; unary maps that 400 to
    /// `InvalidArgument` (`http_status_to_grpc_code`), so the stream face must
    /// too — before this arm it fell through to `Internal` (a non-retryable
    /// "server bug", counted in the 5xx family).
    #[test]
    fn model_error_type_has_stream_unary_parity() {
        let unary = http_status_to_grpc_code(400);
        assert_eq!(unary, tonic::Code::InvalidArgument);
        let stream = error_type_to_grpc_code("model_error");
        assert_eq!(
            stream, unary,
            "a base HTTPException(400) must reach a streaming client as the same \
             code the unary face produces, not Internal"
        );
        assert_eq!(
            grpc_code_to_status_family(stream),
            "4xx",
            "and it must be counted client-side, not in the 5xx family"
        );
    }

    #[test]
    fn test_model_error_status_carries_error_info() {
        let parsed = ParsedModelError {
            error_type: "invalid_request_error".into(),
            message: "bad input".into(),
            code: Some("invalid_input".into()),
            param: Some("temperature".into()),
        };
        let status = model_error_status(tonic::Code::InvalidArgument, &parsed);
        // Message format unchanged for backward compatibility
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "[invalid_request_error] bad input");
        // Structured details: standard gRPC ErrorInfo
        let info = status
            .get_details_error_info()
            .expect("should carry ErrorInfo");
        assert_eq!(info.reason, "invalid_input");
        assert_eq!(info.domain, "lite-server");
        assert_eq!(
            info.metadata.get("error_type").map(String::as_str),
            Some("invalid_request_error")
        );
        assert_eq!(
            info.metadata.get("param").map(String::as_str),
            Some("temperature")
        );
    }

    #[test]
    fn test_model_error_status_reason_falls_back_to_error_type() {
        let parsed = ParsedModelError {
            error_type: "model_error".into(),
            message: "boom".into(),
            code: None,
            param: None,
        };
        let status = model_error_status(tonic::Code::Internal, &parsed);
        let info = status
            .get_details_error_info()
            .expect("should carry ErrorInfo");
        assert_eq!(info.reason, "model_error");
        assert!(!info.metadata.contains_key("param"));
    }

    #[test]
    fn test_try_parse_model_error_valid() {
        let data = serde_json::json!({
            "error": {
                "type": "INVALID_INPUT",
                "message": "input must be non-negative",
                "code": "invalid_input",
                "param": "temperature",
            }
        });
        let result = try_parse_model_error(&data);
        assert!(result.is_some());
        let p = result.unwrap();
        assert_eq!(p.error_type, "INVALID_INPUT");
        assert_eq!(p.message, "input must be non-negative");
        assert_eq!(p.code.as_deref(), Some("invalid_input"));
        assert_eq!(p.param.as_deref(), Some("temperature"));
    }

    #[test]
    fn test_try_parse_model_error_minimal() {
        // Only required fields (type + message), no code/param — still valid
        let data = serde_json::json!({
            "error": {"type": "X", "message": "Y"}
        });
        let result = try_parse_model_error(&data);
        assert!(result.is_some());
        let p = result.unwrap();
        assert_eq!(p.error_type, "X");
        assert_eq!(p.message, "Y");
        assert_eq!(p.code, None);
        assert_eq!(p.param, None);
    }

    #[test]
    fn test_try_parse_model_error_legacy_format() {
        // Legacy format: {"error": "plain string"} — not parsable as model error
        let data = serde_json::json!({"error": "TypeError: something"});
        let result = try_parse_model_error(&data);
        assert!(result.is_none());
    }

    #[test]
    fn test_try_parse_model_error_missing_fields() {
        let data = serde_json::json!({"error": {"type": "X"}});
        assert!(try_parse_model_error(&data).is_none());

        let data = serde_json::json!({"error": {"message": "X"}});
        assert!(try_parse_model_error(&data).is_none());

        let data = serde_json::json!({"other": "stuff"});
        assert!(try_parse_model_error(&data).is_none());
    }
}

#[cfg(test)]
mod audit_tests {
    //! /audit 举证(P-ENSEMBLE-GRPC 面,蓝图 §4.0.9 + §4.1):ensemble 子步骤
    //! queue-full 的错误映射缺口。子模型队列满 → execute_step 产
    //! `AppError::QueueFull` → rpc/infer.rs:124 经 `app_error_to_grpc_status`
    //! 映射。§4.0.9 收口:queue-full/过载 → Unavailable(落 5xx)**+ retry-after**
    //! (对齐 HTTP `Retry-After`,error.rs HTTP 侧 QueueFull 恒挂 Retry-After: 1;
    //! gRPC 直连路径 rpc/infer.rs queue-full 也经 `with_retry_after` 兑现)。
    //! 但此集中映射不挂 retry-after → gRPC ensemble 客户端拿不到退避信号。
    use super::app_error_to_grpc_status;
    use crate::error::AppError;

    #[test]
    fn test_audit_control_ensemble_queue_full_status_carries_retry_after() {
        let status = app_error_to_grpc_status(&AppError::QueueFull("sub 1".to_string()));
        assert_eq!(
            status.code(),
            tonic::Code::Unavailable,
            "§4.0.9: queue-full → Unavailable(落 5xx,ResourceExhausted 专给限流)"
        );
        assert!(
            status.metadata().get("retry-after").is_some(),
            "parity 缺陷:HTTP QueueFull 响应恒挂 Retry-After(error.rs HTTP 侧),gRPC 直连 \
             queue-full 也经 with_retry_after 挂 retry-after;ensemble 子步骤 QueueFull 经 \
             app_error_to_grpc_status 丢失该 metadata,gRPC 客户端无法退避"
        );
    }

    /// /audit 举证(流式面,数据假设维度):worker 在 `meta.deadline_unix_ns`
    /// 到期时协作式截断流,发 `StreamError{error_type: "deadline_exceeded"}`
    /// (python/lite_server/worker/streaming.py `_consume_stream` 的
    /// deadline_cut 分支)。同一事件由 gateway 侧 recv_chunk 触发时产
    /// `Status::deadline_exceeded` + `StreamCloseReason::Deadline`;由 worker
    /// 侧触发时也必须同类——客户端按 code 做重试决策,指标 family 也由
    /// `grpc_code_to_status_family(grpc_err.code())` 派生。当前映射表无此
    /// 臂,落 `_ => Internal`:截断被误报为服务器故障(reason=worker_error)。
    #[test]
    fn test_audit_data_worker_deadline_cut_must_map_to_deadline_exceeded() {
        assert_eq!(
            super::error_type_to_grpc_code("deadline_exceeded"),
            tonic::Code::DeadlineExceeded,
            "worker-side deadline cut (error_type=deadline_exceeded) must classify like the \
             gateway-side deadline (DeadlineExceeded), not as an internal server fault"
        );
    }

    /// B2 (cluster A): a recycle eviction frame is a retryable transient —
    /// Unavailable (Q3 parity), never an internal server fault.
    #[test]
    fn test_audit_data_worker_recycling_maps_to_unavailable() {
        assert_eq!(
            super::error_type_to_grpc_code("worker_recycling"),
            tonic::Code::Unavailable,
            "worker_recycling is a retryable transient eviction (Q3 parity), not Internal"
        );
    }

    #[test]
    fn capability_gate_maps_to_unimplemented() {
        let status = super::app_error_to_grpc_status(&AppError::NotImplemented(
            "backend does not support streaming".to_string(),
        ));
        assert_eq!(status.code(), tonic::Code::Unimplemented);
    }
}
