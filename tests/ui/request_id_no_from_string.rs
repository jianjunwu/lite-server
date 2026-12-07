// There is deliberately no `From<String>` for RequestId: an unchecked
// conversion would bypass the length/ASCII validation in `try_new`.
fn main() {
    let _id: lite_server::ids::RequestId = String::from("rid").into();
}
