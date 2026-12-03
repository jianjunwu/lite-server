// The public API protocol is non-exhaustive: adding a variant must not break
// downstream code, so a wildcard is required.
fn main() {
    let protocol = lite_server::protocol::ApiProtocol::Legacy;
    match protocol {
        lite_server::protocol::ApiProtocol::Legacy => {}
        lite_server::protocol::ApiProtocol::Kserve => {}
        lite_server::protocol::ApiProtocol::OpenaiCompact => {}
    }
}
