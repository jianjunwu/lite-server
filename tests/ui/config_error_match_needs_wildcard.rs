// The public config error is non-exhaustive: adding a variant must not break
// downstream code, so a wildcard is required.
fn main() {
    let error = lite_server::config::ConfigError::invalid("boom");
    match error {
        lite_server::config::ConfigError::Read { .. } => {}
        lite_server::config::ConfigError::Parse { .. } => {}
        lite_server::config::ConfigError::Invalid { .. } => {}
    }
}
