//! Compatibility path for Python interpreter resolution.
//!
//! The resolver moved into the worker module so the engine does not depend on
//! this composition-root module. Keep the old path working for the HTTP and
//! gRPC adapters that shell out to the `lite_server` Python CLI.

#[cfg(test)]
pub(crate) use crate::worker::interpreter::resolve_python_interpreter;
