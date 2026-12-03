#![deny(unused_must_use)]

// ServerConfigBuilder setters are `#[must_use]`: dropping the returned
// builder silently discards the value, so it must be used (chained or built).
fn main() {
    lite_server::config::ServerConfig::builder().http_port(9000);
}
