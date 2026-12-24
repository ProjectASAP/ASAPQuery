//! The types with no single owner (docs/design/repo-layout.md): the
//! installed plan both engines install, and one rule the planner and the
//! ingest engine both apply ([`holds_order_sensitive_state`]). A type with
//! an owner lives in that crate: the query types in `query_engine`, the
//! sample builder and collector view metrics in `ingest_engine`.

#![warn(unreachable_pub)]

mod plan;
mod summary_state;

pub use plan::{InstallError, InstalledPlan, PlanId};
// In common: the planner and the ingest engine both apply it, and neither owns it.
pub use summary_state::holds_order_sensitive_state;
