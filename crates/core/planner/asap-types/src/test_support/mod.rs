//! Helpers that only tests call (this crate's integration tests and other
//! crates' tests), exposed under the `test-support` feature so the normal
//! public API stays as narrow as its production users need.

/// Forwards to this crate's private functions, plus fixtures the executor's
/// tests build.
pub mod forwarders;
/// Building and reading IR with free variables in tests.
pub mod free_variables;
