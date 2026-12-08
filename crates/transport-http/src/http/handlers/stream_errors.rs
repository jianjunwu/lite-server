//! Shared pre-dispatch policy gate and worker stream-error rendering for the
//! streaming transports (SSE, WS, h2 bidi).
//!
//! Keeping both in one place means every streaming protocol answers an
//! unknown (model, version) pair the same way the unary path does (401 when
//! auth is configured anywhere), and every protocol withholds unstructured
//! worker exception text the same way the unary path does.

use axum::http::HeaderMap;
use serde_json::Value;
use std::borrow::Cow;
use std::sync::Arc;

use crate::application::infer_use_case::InferUseCase;
use crate::error::AppError;
use crate::http::state::AppState;

/// Unknown-model auth gate. When the target model cannot be resolved,
/// an unauthenticated probe must not be able to distinguish "no such model"
/// (404) from "no credentials" (401) — the differential leaks which models
/// exist. If ANY registered model declares `policies.auth`, a request that
/// fails model resolution is gated: credentials valid for at least one
/// declared policy see the original resolution error; anything else gets
/// 401. With no auth configured anywhere the original error is unchanged.
pub(crate) fn auth_gate_for_unknown_model(
    state: &AppState,
    headers: &HeaderMap,
    original: AppError,
) -> AppError {
    let policies = state.admin().all_auth_policies();
    if policies.is_empty() {
        return original;
    }
    let authenticated = policies.iter().any(|p| {
        let value = headers
            .get(&p.header)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        !value.is_empty()
            && (p.keys.is_empty() || crate::access_control::ct_contains(&p.keys, value))
    });
    if authenticated {
        original
    } else {
        AppError::Unauthorized("missing or invalid API key".to_string())
    }
}

fn gate_unknown_version(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    model_name: &str,
    version: &str,
) -> AppError {
    auth_gate_for_unknown_model(
        state,
        headers,
        AppError::ModelNotFound(format!("{model_name} version {version} not found")),
    )
}

/// SSE/WS policy gate: an unknown resolved pair is gated before readiness, so
/// a nonexistent explicit version is indistinguishable from a missing model.
pub(super) async fn enforce_stream_policies_or_gate(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    model_name: &str,
    version: &str,
    client_ip: &str,
) -> Result<(), AppError> {
    let Some(policies) = state.stream_use_case.policies(model_name, version) else {
        return Err(gate_unknown_version(state, headers, model_name, version));
    };
    super::enforce_auth(policies.auth.as_ref(), headers)?;
    super::enforce_rate_limit(state, policies.rate_limit.as_ref(), model_name, client_ip).await
}

/// h2 bidi policy gate over the unary use case (version resolution there can
/// hand back a pair the registry does not contain).
pub(super) async fn enforce_infer_policies_or_gate(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    model_name: &str,
    version: &str,
    client_ip: &str,
) -> Result<(), AppError> {
    let Some(mv) =
        InferUseCase::new(state.inference_deps()).model_version(model_name, Some(version))
    else {
        return Err(gate_unknown_version(state, headers, model_name, version));
    };
    super::enforce_auth(mv.policies.auth.as_ref(), headers)?;
    super::enforce_rate_limit(
        state,
        mv.policies.rate_limit.as_ref(),
        model_name,
        client_ip,
    )
    .await
}

/// Parsed terminal stream-error fields. `structured` is the worker's
/// `HTTPException` object (author message passes through); an unstructured
/// payload is sanitized like the unary face, with the raw detail logged here.
pub(super) struct StreamErrorFields<'a> {
    pub structured: Option<Value>,
    pub message: Cow<'a, str>,
}

/// Rendering-only variant for transports whose error frame has no structured
/// slot (h2 bidi carries a flat message). A structured error contributes its
/// authored message, never the raw JSON envelope; unstructured text is
/// sanitized like the unary face.
pub(super) fn stream_error_message(message: &str) -> Cow<'_, str> {
    if let Ok(val) = serde_json::from_str::<Value>(message) {
        let error = val.get("error");
        if error
            .and_then(|err| err.get("type"))
            .and_then(Value::as_str)
            .is_some()
        {
            if let Some(text) = error
                .and_then(|err| err.get("message"))
                .and_then(Value::as_str)
            {
                // The parsed JSON owns the string; the borrow cannot outlive
                // this function.
                return Cow::Owned(text.to_string());
            }
        }
    }
    stream_error_fields(message).message
}

pub(super) fn stream_error_fields(message: &str) -> StreamErrorFields<'_> {
    match serde_json::from_str::<Value>(message) {
        Ok(val)
            if val
                .get("error")
                .and_then(|err| err.get("type"))
                .and_then(Value::as_str)
                .is_some() =>
        {
            StreamErrorFields {
                structured: Some(val["error"].clone()),
                message: Cow::Borrowed(message),
            }
        }
        _ => {
            tracing::error!(worker_error = %message, "worker stream error");
            StreamErrorFields {
                structured: None,
                message: Cow::Owned(AppError::WorkerCrashed(message.to_string()).client_message()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unstructured_worker_exception_is_sanitized() {
        let rendered = stream_error_fields("secret internal detail");
        assert!(rendered.structured.is_none());
        assert_eq!(rendered.message, "service temporarily unavailable");
        assert!(!rendered.message.contains("secret internal detail"));
    }

    #[test]
    fn structured_http_exception_keeps_the_author_message() {
        let payload = r#"{"error":{"type":"invalid_request_error","message":"bad input"}}"#;
        let rendered = stream_error_fields(payload);
        assert_eq!(
            rendered.structured,
            Some(serde_json::json!({
                "type": "invalid_request_error",
                "message": "bad input"
            }))
        );
        assert_eq!(rendered.message, payload);
    }

    #[test]
    fn json_without_an_error_type_is_unstructured() {
        for payload in [r#"{"message":"boom"}"#, r#"{"error":{"type":7}}"#] {
            let rendered = stream_error_fields(payload);
            assert!(rendered.structured.is_none(), "{payload}");
            assert_eq!(rendered.message, "service temporarily unavailable");
        }
    }

    #[test]
    fn flat_message_uses_the_structured_author_message() {
        let payload =
            r#"{"error":{"type":"service_unavailable","message":"server shutting down"}}"#;
        assert_eq!(stream_error_message(payload), "server shutting down");
        assert_eq!(
            stream_error_message("secret internal detail"),
            "service temporarily unavailable"
        );
    }
}
