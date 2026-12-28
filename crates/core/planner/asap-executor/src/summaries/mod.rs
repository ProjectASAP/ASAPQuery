//! The summary layer: how each summary is maintained at run time. Kernels
//! over `asap_sketchlib` and exact Planner state take in samples, merge and
//! answer statistics; state columns hold a column's states; the factory
//! builds a kernel for a summary type; `evaluation` reads merged exact
//! states; `supported_summaries` and
//! `capability` declare and check what this executor can build.
//!
//! It reads only the values ([`crate::values`]) and `asap-types`, never the
//! operators, the runtime or the batches above it.
pub mod capability;
pub mod evaluation;
pub mod factory;
pub(crate) mod float_reductions;
pub(crate) mod mapped_states;
pub(crate) mod state_column;
pub(crate) mod state_column_updater;
pub mod summary_kernels;
mod supported_summaries;

pub use mapped_states::family_has_view_layout;
pub use state_column::StateColumn;
pub use state_column_updater::StateColumnUpdater;
pub use supported_summaries::supported_summary_families;
