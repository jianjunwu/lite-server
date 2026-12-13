//! Error frames carry the origin the core's retry and scoring policy keys on.

use super::*;

#[test]
fn error_frames_emit_the_origin() {
    // A declared model error is the model's failure.
    let response = error_response("u".to_string(), &BackendError::model_error(422, "nope"));
    let Some(pb::response::Payload::Single(single)) = response.payload else {
        panic!("expected single");
    };
    assert_eq!(single.error_origin.as_deref(), Some("model"));

    // An unexpected backend failure is internal, on both frame shapes.
    let internal = BackendError::internal("boom");
    let response = error_response("u".to_string(), &internal);
    let Some(pb::response::Payload::Single(single)) = response.payload else {
        panic!("expected single");
    };
    assert_eq!(single.error_origin.as_deref(), Some("internal"));
    let item = batch_item_error("i".to_string(), &internal, None);
    assert_eq!(item.error_origin.as_deref(), Some("internal"));

    // A spent deadline is a cancellation, not a model fault.
    let response = error_response(
        "u".to_string(),
        &BackendError::deadline_exceeded("deadline elapsed"),
    );
    let Some(pb::response::Payload::Single(single)) = response.payload else {
        panic!("expected single");
    };
    assert_eq!(single.error_origin.as_deref(), Some("cancel"));

    // Successful frames carry no origin.
    let ok = ok_response(
        "u".to_string(),
        worker_sdk::wire::WorkerResponse::new(Bytes::new(), 200),
        None,
    );
    let Some(pb::response::Payload::Single(single)) = ok.payload else {
        panic!("expected single");
    };
    assert_eq!(single.error_origin, None);
}
