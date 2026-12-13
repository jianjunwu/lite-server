// The parser validates each reference shape before these accessors run; the
// regex capture groups are part of that validated grammar, and a few accessors
// index a plan validated at construction. Threading `Result` through every
// executor call site would add no reachable failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod analysis;
mod assemble;
mod bidi;
mod config;
mod envelope;
mod exec;
mod plan_cache;
mod refs;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod step_meta_tests;
mod stream_bounds;
#[cfg(test)]
mod tests;
mod types;

pub use analysis::*;
pub(crate) use assemble::*;
pub use bidi::*;
pub use config::*;
pub use envelope::*;
pub use exec::*;
pub use plan_cache::*;
pub use refs::*;
pub use types::*;
