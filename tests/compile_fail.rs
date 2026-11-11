//! Compile-fail tier: public API evolution and illegal-state checks.
//!
//! These snippets must keep failing to compile. They are the executable form
//! of the `#[non_exhaustive]` contract on the public config error, so adding
//! variants or fields stays source-compatible while exhaustive downstream
//! matching stays impossible.

#[test]
fn public_api_compile_failures() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
