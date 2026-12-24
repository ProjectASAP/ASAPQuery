//! The types with no single owner (docs/design/repo-layout.md): the
//! installed plan both engines install, with the parallelism plan the
//! planner decides for it, and the rules the planner and the
//! ingest engine both apply ([`holds_order_sensitive_state`],
//! [`computes_each_series_alone`], [`carries_state_across_windows`]). A type with
//! an owner lives in that crate: the query types in `query_engine`, the
//! sample builder and collector view metrics in `ingest_engine`.

#![warn(unreachable_pub)]

mod parallelism;
mod plan;
mod summary_state;

pub use parallelism::{
    carries_state_across_windows, computes_each_series_alone, BuildTiming, DataParallelism,
    IngestParallelism, IngestTask, ParallelismPlan,
};
pub use plan::{InstallError, InstalledPlan, PlanId};
// In common: the planner and the ingest engine both apply it, and neither owns it.
pub use summary_state::holds_order_sensitive_state;
