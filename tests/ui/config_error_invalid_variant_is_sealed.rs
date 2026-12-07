// The Invalid variant is non-exhaustive: future structured fields must not
// break downstream code, so it can only be built through its constructors.
fn main() {
    let _ = lite_server::config::ConfigError::Invalid {
        field: None,
        message: String::new(),
    };
}
