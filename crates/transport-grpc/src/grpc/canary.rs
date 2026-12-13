//! Canary pin (`x-lite-version`) extraction/validation and bidi version
//! resolution (explicit > pin > routing_pick > active).

use super::error::err;
use crate::registry::ModelRegistry;
use crate::request_context::header_value_ci;
use std::collections::HashMap;
use tonic::metadata::MetadataMap;
use tonic::Status;

/// Extract and validate the `x-lite-version` canary pin — metadata first,
/// falling back to the proto headers map (bidi has no headers map, so callers
/// pass an empty map → metadata only).
///
/// - `canary_override=false` (the default) → `Ok(None)` + debug log: the pin is
///   not involved in resolution at all (even invalid values are not validated,
///   matching the HTTP side when the switch is off).
/// - Switch on: an invalid pin → InvalidArgument (the same guard as HTTP
///   validate_version, for parity); a pin to an unregistered version → NotFound.
/// - A pin hit records `pinned_version` on the current span (the bidi span is
///   created after resolution, so the caller records it itself).
pub(super) fn canary_pin(
    registry: &ModelRegistry,
    canary_override: bool,
    model_name: &str,
    metadata: &MetadataMap,
    proto_headers: &HashMap<String, String>,
) -> Result<Option<String>, Status> {
    let pin = metadata
        .get("x-lite-version")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            header_value_ci(proto_headers, "x-lite-version")
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
    let Some(pin) = pin else { return Ok(None) };
    if !canary_override {
        tracing::debug!(
            model = %model_name,
            pinned_version = %pin,
            "x-lite-version pin ignored (features.canary_override=false)"
        );
        return Ok(None);
    }
    if let Err(e) = crate::validation::version_id(&pin) {
        return Err(err(Status::invalid_argument(e.to_string())));
    }
    if registry.get(model_name, Some(&pin)).is_none() {
        return Err(err(Status::not_found(format!(
            "{} version {} not found",
            model_name, pin
        ))));
    }
    tracing::Span::current().record("pinned_version", pin.as_str());
    Ok(Some(pin))
}

/// Resolve the serving version for `bidi_stream` (parity with
/// unary/batch/stream): version="" → canary pin (provided by [`canary_pin`]
/// when the switch is on) → weighted routing pick, falling back to the active
/// version; an explicit version passes through. Stamps `last_used_at` for LRU
/// eviction on the resolved version.
///
/// The protocol layer only passes parameters — the actual routing decision
/// is delegated to the registry (`routing_pick` / `active_version`).
pub(super) fn resolve_bidi_version(
    registry: &ModelRegistry,
    model_name: &str,
    version: Option<&str>,
    pin: Option<String>,
) -> Result<String, Status> {
    let resolved = match version {
        Some(v) => v.to_string(),
        None => match pin {
            Some(p) => p,
            None => registry
                .routing_pick(model_name)
                .or_else(|| registry.active_version(model_name))
                .ok_or_else(|| {
                    err(Status::not_found(format!(
                        "{} has no active version",
                        model_name
                    )))
                })?,
        },
    };
    registry.touch_last_used(model_name, &resolved);
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ModelConfig;
    use crate::registry::types::ModelType;

    // --- bidi version resolution parity (routing_pick + touch_last_used) ---

    fn bidi_test_registry() -> ModelRegistry {
        let reg = ModelRegistry::new();
        let dir =
            std::env::temp_dir().join(format!("lite-server-grpc-test-{}", std::process::id()));
        for v in ["1", "2"] {
            reg.register(
                "m1",
                v,
                ModelConfig {
                    max_batch_size: 1,
                    ..Default::default()
                },
                ModelType::LitAPI,
                dir.clone(),
            )
            .unwrap();
            reg.mark_ready("m1", v).unwrap();
        }
        reg
    }

    #[test]
    fn test_bidi_resolve_version_uses_weighted_routing() {
        let reg = bidi_test_registry();
        reg.activate_version("m1", "1").unwrap();
        // Weight 100/0 → deterministic pick of the weighted version, even
        // though "1" is the active version.
        reg.set_weights(
            "m1",
            &HashMap::from([("1".into(), 0u32), ("2".into(), 100)]),
        )
        .unwrap();

        let resolved = resolve_bidi_version(&reg, "m1", None, None).unwrap();
        assert_eq!(resolved, "2");
    }

    #[test]
    fn test_bidi_resolve_version_falls_back_to_active_without_routing() {
        let reg = bidi_test_registry();
        reg.activate_version("m1", "1").unwrap();

        let resolved = resolve_bidi_version(&reg, "m1", None, None).unwrap();
        assert_eq!(resolved, "1");
    }

    #[test]
    fn test_bidi_resolve_version_touches_last_used() {
        let reg = bidi_test_registry();
        reg.activate_version("m1", "1").unwrap();
        assert!(reg.get("m1", Some("1")).unwrap().last_used_at.is_none());

        let resolved = resolve_bidi_version(&reg, "m1", None, None).unwrap();
        assert!(
            reg.get("m1", Some(&resolved))
                .unwrap()
                .last_used_at
                .is_some(),
            "bidi version resolution must stamp last_used_at like unary/batch/stream"
        );
    }

    #[test]
    fn test_bidi_resolve_version_explicit_passthrough() {
        let reg = bidi_test_registry();
        reg.activate_version("m1", "1").unwrap();

        // Explicit version bypasses routing/active resolution entirely.
        let resolved = resolve_bidi_version(&reg, "m1", Some("2"), None).unwrap();
        assert_eq!(resolved, "2");
    }

    // --- canary_override switch + x-lite-version pin ---

    fn canary_metadata(pin: &str) -> MetadataMap {
        let mut md = MetadataMap::new();
        md.insert("x-lite-version", pin.parse().unwrap());
        md
    }

    #[test]
    fn test_canary_pin_absent_is_none() {
        let reg = bidi_test_registry();
        let pin = canary_pin(&reg, true, "m1", &MetadataMap::new(), &HashMap::new()).unwrap();
        assert_eq!(pin, None);
    }

    #[test]
    fn test_canary_pin_prefers_metadata_over_proto_headers() {
        let reg = bidi_test_registry();
        let headers = HashMap::from([("x-lite-version".to_string(), "2".to_string())]);
        let pin = canary_pin(&reg, true, "m1", &canary_metadata("1"), &headers).unwrap();
        assert_eq!(
            pin.as_deref(),
            Some("1"),
            "metadata 优先于 proto headers map"
        );
    }

    #[test]
    fn test_canary_pin_falls_back_to_proto_headers() {
        let reg = bidi_test_registry();
        let headers = HashMap::from([("x-lite-version".to_string(), "2".to_string())]);
        let pin = canary_pin(&reg, true, "m1", &MetadataMap::new(), &headers).unwrap();
        assert_eq!(pin.as_deref(), Some("2"));
    }

    #[test]
    fn test_canary_pin_proto_headers_case_insensitive() {
        let reg = bidi_test_registry();
        let headers = HashMap::from([("X-Lite-Version".to_string(), "2".to_string())]);
        let pin = canary_pin(&reg, true, "m1", &MetadataMap::new(), &headers).unwrap();
        assert_eq!(pin.as_deref(), Some("2"));

        // Metadata precedence is unchanged: a metadata pin still wins over a
        // canonical-cased proto header.
        let pin = canary_pin(&reg, true, "m1", &canary_metadata("1"), &headers).unwrap();
        assert_eq!(pin.as_deref(), Some("1"));
    }

    #[test]
    fn test_canary_pin_switch_off_ignores_pin() {
        let reg = bidi_test_registry();
        let pin = canary_pin(&reg, false, "m1", &canary_metadata("1"), &HashMap::new()).unwrap();
        assert_eq!(pin, None, "canary_override=false → pin 被忽略");
        // An invalid pin is likewise not validated or reported when the switch is off.
        let pin = canary_pin(&reg, false, "m1", &canary_metadata("a b"), &HashMap::new()).unwrap();
        assert_eq!(pin, None);
    }

    #[test]
    fn test_canary_pin_invalid_is_invalid_argument() {
        let reg = bidi_test_registry();
        let err =
            canary_pin(&reg, true, "m1", &canary_metadata("a b"), &HashMap::new()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn test_canary_pin_unknown_version_is_not_found() {
        let reg = bidi_test_registry();
        let err = canary_pin(&reg, true, "m1", &canary_metadata("9"), &HashMap::new()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
    }

    #[test]
    fn test_bidi_resolve_version_pin_beats_weights() {
        let reg = bidi_test_registry();
        reg.activate_version("m1", "1").unwrap();
        reg.set_weights("m1", &HashMap::from([("1".into(), 100u32)]))
            .unwrap();

        let resolved = resolve_bidi_version(&reg, "m1", None, Some("2".to_string())).unwrap();
        assert_eq!(resolved, "2", "pin（开关开）优先级高于 routing_pick");
    }

    #[test]
    fn test_bidi_resolve_version_explicit_beats_pin() {
        let reg = bidi_test_registry();
        let resolved = resolve_bidi_version(&reg, "m1", Some("1"), Some("2".to_string())).unwrap();
        assert_eq!(resolved, "1", "显式 version 优先级高于 pin");
    }
}
