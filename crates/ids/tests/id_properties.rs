//! Property tests for the typed ID boundary vocabulary.
//!
//! Each string ID has a validation rule enforced by `try_new`; the properties
//! assert the exact "accepted iff invariant holds" equivalence plus an
//! unchanged round-trip through `as_str`. Numeric IDs must round-trip every
//! value of their backing integer type. The rules themselves are never
//! weakened to make a property pass; a counterexample is a validator bug.

use ids::{ModelId, RequestId, RouteId, SequenceId, StreamId, VersionId, WorkerId};
use proptest::prelude::*;

/// Bounded arbitrary strings: long enough to cross the largest length limit
/// (512 bytes) even with multi-byte characters, small enough to keep each
/// case cheap. `any::<char>()` also covers control characters and non-ASCII.
fn arbitrary_strings() -> impl Strategy<Value = String> {
    prop::collection::vec(any::<char>(), 0..600_usize).prop_map(|chars| chars.into_iter().collect())
}

fn request_id_invariant(value: &str) -> bool {
    !value.is_empty() && value.len() <= 512 && value.is_ascii()
}

fn model_id_invariant(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn version_id_invariant(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && !value.contains("..")
        && !value.starts_with('.')
        && !value.ends_with('.')
        && value
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
}

fn stream_id_invariant(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.is_ascii()
        && !value.bytes().any(|b| b < 0x20 || b == 0x7f)
}

fn route_id_invariant(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 512
        && value.is_ascii()
        && !value.bytes().any(|b| b < 0x20 || b == 0x7f)
}

/// Versions built from alphanumeric-led segments joined by single dots, plus
/// flat alphanumeric-led strings; both shapes are always valid and stay well
/// under the 64-byte limit.
fn valid_version_ids() -> impl Strategy<Value = String> {
    let alnum = prop::char::ranges(vec!['a'..='z', 'A'..='Z', '0'..='9'].into());
    let tail_char =
        prop::char::ranges(vec!['a'..='z', 'A'..='Z', '0'..='9', '-'..='-', '_'..='_'].into());
    let led_string = move |max_tail: usize| {
        (
            alnum.clone(),
            prop::collection::vec(tail_char.clone(), 0..max_tail),
        )
            .prop_map(|(first, tail)| {
                let mut value = String::from(first);
                value.extend(tail);
                value
            })
    };
    let dotted = prop::collection::vec(led_string(4), 1..5_usize).prop_map(|parts| parts.join("."));
    let flat = led_string(63);
    prop_oneof![dotted, flat]
}

proptest! {
    #[test]
    fn request_id_valid_values_round_trip(value in "[\\x00-\\x7f]{1,512}") {
        let id = RequestId::try_new(value.clone()).expect("ASCII within bound is valid");
        prop_assert_eq!(id.as_str(), value.as_str());
    }

    #[test]
    fn request_id_arbitrary_inputs_match_invariant(value in arbitrary_strings()) {
        match RequestId::try_new(value.clone()) {
            Ok(id) => {
                prop_assert!(request_id_invariant(&value));
                prop_assert_eq!(id.as_str(), value.as_str());
            }
            Err(_) => prop_assert!(!request_id_invariant(&value)),
        }
    }

    #[test]
    fn model_id_valid_values_round_trip(value in "[A-Za-z0-9_-]{1,64}") {
        let id = ModelId::try_new(value.clone()).expect("charset within bound is valid");
        prop_assert_eq!(id.as_str(), value.as_str());
    }

    #[test]
    fn model_id_arbitrary_inputs_match_invariant(value in arbitrary_strings()) {
        match ModelId::try_new(value.clone()) {
            Ok(id) => {
                prop_assert!(model_id_invariant(&value));
                prop_assert_eq!(id.as_str(), value.as_str());
            }
            Err(_) => prop_assert!(!model_id_invariant(&value)),
        }
    }

    #[test]
    fn version_id_valid_values_round_trip(value in valid_version_ids()) {
        let id = VersionId::try_new(value.clone()).expect("generated version is valid");
        prop_assert_eq!(id.as_str(), value.as_str());
    }

    #[test]
    fn version_id_arbitrary_inputs_match_invariant(value in arbitrary_strings()) {
        match VersionId::try_new(value.clone()) {
            Ok(id) => {
                prop_assert!(version_id_invariant(&value));
                prop_assert_eq!(id.as_str(), value.as_str());
            }
            Err(_) => prop_assert!(!version_id_invariant(&value)),
        }
    }

    #[test]
    fn stream_id_valid_values_round_trip(value in "[\\x20-\\x7e]{1,128}") {
        let id = StreamId::try_new(value.clone()).expect("printable ASCII within bound is valid");
        prop_assert_eq!(id.as_str(), value.as_str());
    }

    #[test]
    fn stream_id_arbitrary_inputs_match_invariant(value in arbitrary_strings()) {
        match StreamId::try_new(value.clone()) {
            Ok(id) => {
                prop_assert!(stream_id_invariant(&value));
                prop_assert_eq!(id.as_str(), value.as_str());
            }
            Err(_) => prop_assert!(!stream_id_invariant(&value)),
        }
    }

    #[test]
    fn route_id_valid_values_round_trip(value in "[\\x20-\\x7e]{1,512}") {
        let id = RouteId::try_new(value.clone()).expect("printable ASCII within bound is valid");
        prop_assert_eq!(id.as_str(), value.as_str());
    }

    #[test]
    fn route_id_arbitrary_inputs_match_invariant(value in arbitrary_strings()) {
        match RouteId::try_new(value.clone()) {
            Ok(id) => {
                prop_assert!(route_id_invariant(&value));
                prop_assert_eq!(id.as_str(), value.as_str());
            }
            Err(_) => prop_assert!(!route_id_invariant(&value)),
        }
    }

    #[test]
    fn worker_id_round_trips_every_u32(value in any::<u32>()) {
        prop_assert_eq!(WorkerId::new(value).as_u32(), value);
        prop_assert_eq!(u32::from(WorkerId::from(value)), value);
    }

    #[test]
    fn sequence_id_round_trips_every_u64(value in any::<u64>()) {
        prop_assert_eq!(SequenceId::new(value).as_u64(), value);
        prop_assert_eq!(u64::from(SequenceId::from(value)), value);
    }
}

#[test]
fn numeric_ids_round_trip_boundaries() {
    for value in [0_u32, 1, u32::MAX / 2, u32::MAX - 1, u32::MAX] {
        assert_eq!(WorkerId::new(value).as_u32(), value);
    }
    for value in [0_u64, 1, u64::MAX / 2, u64::MAX - 1, u64::MAX] {
        assert_eq!(SequenceId::new(value).as_u64(), value);
    }
}

#[test]
fn request_id_length_and_charset_edges() {
    assert!(RequestId::try_new("x".repeat(512)).is_ok());
    assert!(RequestId::try_new("x".repeat(513)).is_err());
    assert!(RequestId::try_new("").is_err());
    assert!(RequestId::try_new("trace-中").is_err());
}

#[test]
fn model_id_length_and_charset_edges() {
    assert!(ModelId::try_new("x".repeat(64)).is_ok());
    assert!(ModelId::try_new("x".repeat(65)).is_err());
    assert!(ModelId::try_new("").is_err());
    for value in ["model/name", "model.name", "model name", "模型"] {
        assert!(
            ModelId::try_new(value).is_err(),
            "{value:?} must be rejected"
        );
    }
}

#[test]
fn version_id_traversal_length_and_charset_edges() {
    assert!(VersionId::try_new("x".repeat(64)).is_ok());
    assert!(VersionId::try_new("x".repeat(65)).is_err());
    assert!(VersionId::try_new("").is_err());
    for value in [
        "..", "../etc", "a..b", ".1", "1.", ".", "_1", "-1", "v@1", "v 1", "模型",
    ] {
        assert!(
            VersionId::try_new(value).is_err(),
            "{value:?} must be rejected"
        );
    }
}

#[test]
fn stream_id_length_and_charset_edges() {
    assert!(StreamId::try_new("x".repeat(128)).is_ok());
    assert!(StreamId::try_new("x".repeat(129)).is_err());
    assert!(StreamId::try_new("").is_err());
    for value in ["s\n", "s\r", "s\x00", "s\x7f", "s\t", "流"] {
        assert!(
            StreamId::try_new(value).is_err(),
            "{value:?} must be rejected"
        );
    }
}

#[test]
fn route_id_length_and_charset_edges() {
    assert!(RouteId::try_new("x".repeat(512)).is_ok());
    assert!(RouteId::try_new("x".repeat(513)).is_err());
    assert!(RouteId::try_new("").is_err());
    // A leading slash is optional: both shapes are valid.
    assert!(RouteId::try_new("/predict").is_ok());
    assert!(RouteId::try_new("predict").is_ok());
    for value in ["/r\n", "/r\r", "/r\x00", "/r\x7f", "/路由"] {
        assert!(
            RouteId::try_new(value).is_err(),
            "{value:?} must be rejected"
        );
    }
}
