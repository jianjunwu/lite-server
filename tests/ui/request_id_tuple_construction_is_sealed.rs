// RequestId's field is private: construction must go through the checked
// `try_new` constructor, never through tuple-struct syntax.
fn main() {
    let _ = lite_server::ids::RequestId(String::from("rid"));
}
