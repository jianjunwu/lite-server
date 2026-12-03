// The worker lifecycle status is non-exhaustive: adding a variant must not
// break downstream code, so a wildcard is required.
fn main() {
    let status = lite_server::registry::types::WorkerStatus::Ready;
    match status {
        lite_server::registry::types::WorkerStatus::Starting => {}
        lite_server::registry::types::WorkerStatus::Ready => {}
        lite_server::registry::types::WorkerStatus::Busy => {}
        lite_server::registry::types::WorkerStatus::Stopped => {}
    }
}
