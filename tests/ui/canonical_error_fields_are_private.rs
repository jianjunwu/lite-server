// CanonicalError fields are private: construct with `CanonicalError::new` and
// the builder methods instead of a struct literal.
fn main() {
    let _ = lite_server::protocol::CanonicalError {
        status: lite_server::protocol::ErrorStatus::BAD_REQUEST,
    };
}
