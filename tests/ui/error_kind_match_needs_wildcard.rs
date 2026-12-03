// The backend error class is non-exhaustive: adding a variant must not break
// downstream code, so a wildcard is required.
fn main() {
    let kind = worker_sdk::ErrorKind::Internal;
    match kind {
        worker_sdk::ErrorKind::InvalidRequest => {}
        worker_sdk::ErrorKind::NotFound => {}
        worker_sdk::ErrorKind::Unavailable => {}
        worker_sdk::ErrorKind::Internal => {}
        worker_sdk::ErrorKind::Unsupported => {}
        worker_sdk::ErrorKind::ModelError => {}
    }
}
