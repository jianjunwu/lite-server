//! gRPC metadata adapters for the engine's ensemble selectors and header pool.

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::AppError;

/// Extract and validate the `x-lite-dag` metadata selector (same key as
/// the HTTP channel, matching the deadline-metadata precedent).
///
/// # Errors
/// Returns `AppError::InvalidRequestBody` when the metadata value is not
/// valid ASCII or fails DAG selector validation.
pub fn dag_selector_from_grpc(
    metadata: &tonic::metadata::MetadataMap,
) -> Result<Option<String>, AppError> {
    match metadata.get("x-lite-dag") {
        None => Ok(None),
        Some(v) => v
            .to_str()
            .map_err(|_| {
                AppError::InvalidRequestBody("x-lite-dag metadata is not valid ASCII".to_string())
            })
            .and_then(crate::ensemble::validate_dag_selector)
            .map(Some),
    }
}

/// Build the forwarding pool from gRPC request metadata. Keys are
/// lowercased explicitly — unlike `HeaderName`, `MetadataMap` does not
/// normalize case on its own.
pub fn header_pool_from_grpc(
    metadata: &tonic::metadata::MetadataMap,
) -> Arc<HashMap<String, String>> {
    let mut pool = HashMap::with_capacity(metadata.len());
    for kv in metadata.iter() {
        // Binary-valued keys (`-bin`) are not String-representable and are
        // never valid forwarded headers — skipped.
        if let tonic::metadata::KeyAndValueRef::Ascii(key, value) = kv {
            if let Ok(v) = value.to_str() {
                pool.insert(key.as_str().to_ascii_lowercase(), v.to_string());
            }
        }
    }
    Arc::new(pool)
}
