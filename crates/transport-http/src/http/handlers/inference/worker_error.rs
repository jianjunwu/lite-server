//! Translate one error-shaped worker response into the shared application
//! error type.

use crate::error::AppError;
use crate::error::ModelErrorData;
use crate::metrics::prometheus;
use crate::proto::liteserver as pb;
use serde_json::json;
use tracing::error;

/// Translate one error-shaped `SingleResponse` from a worker into the shared
/// application error type.
///
/// A 4xx status is always forwarded verbatim, as is any status from a legacy
/// worker that does not stamp `error_origin`. For 5xx responses the origin
/// decides: `model` and `cancel` are author-declared outcomes that pass
/// through unchanged, while `internal` and `worker` are sanitized to a worker
/// failure so an unexpected exception's detail never crosses the client
/// boundary.
pub(super) fn worker_error(
    single: pb::SingleResponse,
    model_name: &str,
    resolved_version: &str,
    duration: f64,
) -> AppError {
    let data = if single.data.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&single.data).unwrap_or(json!({}))
    };
    let msg = single
        .status
        .as_ref()
        .and_then(|status| {
            if status.message.is_empty() {
                None
            } else {
                Some(status.message.clone())
            }
        })
        .unwrap_or_else(|| "unknown worker error".to_string());
    let origin = single.error_origin.as_deref();
    let http_status = msg.parse::<u16>().ok();

    let passes_through = match http_status {
        Some(status) if (400..500).contains(&status) => true,
        Some(_) => matches!(origin, None | Some("model") | Some("cancel")),
        None => matches!(origin, Some("model") | Some("cancel")),
    };
    if passes_through {
        let status = http_status
            .or_else(|| {
                u16::try_from(single.status_code)
                    .ok()
                    .filter(|code| (400..=599).contains(code))
            })
            .unwrap_or_else(|| if origin == Some("cancel") { 504 } else { 500 });
        return model_error(
            &single,
            &data,
            status,
            model_name,
            resolved_version,
            duration,
        );
    }

    error!(
        worker_error = %msg,
        worker_error_origin = ?origin,
        duration_ms = %(duration * 1000.0) as u64,
        "Worker returned error"
    );
    prometheus::record_request_end(model_name, resolved_version, "5xx", duration);
    AppError::WorkerCrashed(msg)
}

/// Forward the author-declared error body, type, code, param, and headers.
fn model_error(
    single: &pb::SingleResponse,
    data: &serde_json::Value,
    status: u16,
    model_name: &str,
    resolved_version: &str,
    duration: f64,
) -> AppError {
    let err_obj = data.get("error");
    let error_type = err_obj
        .and_then(|error| error.get("type"))
        .and_then(|value| value.as_str())
        .unwrap_or("model_error")
        .to_string();
    let error_message = err_obj
        .and_then(|error| error.get("message"))
        .and_then(|value| value.as_str())
        .unwrap_or("model error")
        .to_string();
    let error_code = err_obj
        .and_then(|error| error.get("code"))
        .and_then(|value| value.as_str())
        .map(str::to_string);
    let error_param = err_obj
        .and_then(|error| error.get("param"))
        .and_then(|value| value.as_str())
        .map(str::to_string);
    let family = if status / 100 == 4 { "4xx" } else { "5xx" };
    prometheus::record_request_end(model_name, resolved_version, family, duration);
    AppError::ModelError(Box::new(ModelErrorData {
        status_code: status,
        error_type,
        detail: error_message,
        code: error_code,
        param: error_param,
        headers: if single.headers.is_empty() {
            None
        } else {
            Some(single.headers.clone())
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(status_code: i32, origin: Option<&str>) -> pb::SingleResponse {
        let body = json!({
            "error": {
                "type": "model_error",
                "message": "model said no",
                "code": "nope",
                "param": "inputs[0]",
            }
        });
        pb::SingleResponse {
            data: serde_json::to_vec(&body).unwrap().into(),
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: status_code.to_string(),
            }),
            status_code,
            media_type: "application/json".to_string(),
            error_origin: origin.map(str::to_string),
            ..Default::default()
        }
    }

    fn model_error_status(error: AppError) -> u16 {
        match error {
            AppError::ModelError(data) => data.status_code,
            other => panic!("expected ModelError, got {other:?}"),
        }
    }

    #[test]
    fn model_origin_passes_status_body_and_headers_through() {
        let mut single = error(422, Some("model"));
        single
            .headers
            .insert("x-reason".to_string(), "bad".to_string());
        let app = worker_error(single, "m", "v", 0.0);
        let AppError::ModelError(data) = app else {
            panic!("expected ModelError");
        };
        assert_eq!(data.status_code, 422);
        assert_eq!(data.detail, "model said no");
        assert_eq!(data.code.as_deref(), Some("nope"));
        assert_eq!(data.param.as_deref(), Some("inputs[0]"));
        assert_eq!(
            data.headers
                .and_then(|headers| headers.get("x-reason").cloned()),
            Some("bad".to_string())
        );
    }

    #[test]
    fn cancel_origin_keeps_its_504_shape() {
        let mut single = error(504, Some("cancel"));
        single.status.as_mut().unwrap().message = "cancelled".to_string();
        let app = worker_error(single, "m", "v", 0.0);
        let AppError::ModelError(data) = app else {
            panic!("expected ModelError");
        };
        assert_eq!(data.status_code, 504);
        assert_eq!(data.detail, "model said no");
    }

    #[test]
    fn internal_origin_is_sanitized_even_with_a_numeric_status() {
        let app = worker_error(error(500, Some("internal")), "m", "v", 0.0);
        assert!(matches!(app, AppError::WorkerCrashed(_)));
    }

    #[test]
    fn worker_origin_is_sanitized() {
        let app = worker_error(error(502, Some("worker")), "m", "v", 0.0);
        assert!(matches!(app, AppError::WorkerCrashed(_)));
    }

    #[test]
    fn explicit_4xx_is_verbatim_even_without_an_origin() {
        assert_eq!(
            model_error_status(worker_error(error(400, Some("internal")), "m", "v", 0.0)),
            400
        );
        assert_eq!(
            model_error_status(worker_error(error(404, None), "m", "v", 0.0)),
            404
        );
    }

    #[test]
    fn legacy_5xx_keeps_todays_pass_through() {
        assert_eq!(
            model_error_status(worker_error(error(500, None), "m", "v", 0.0)),
            500
        );
    }
}
