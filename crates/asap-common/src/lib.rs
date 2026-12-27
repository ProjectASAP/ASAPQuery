//! The types with no single owner (docs/developer-guide/architecture.md): the
//! installed plan both engines install, with the parallelism plan the
//! planner decides for it, and the rules the planner and an
//! engine both apply ([`holds_order_sensitive_state`],
//! [`computes_each_series_alone`], [`carries_state_across_windows`] with
//! the ingest engine; [`DagInputs::query_run`], [`shareable_at_query_time`] with the
//! query engine). A type with
//! an owner lives in that crate: the query types in `asap_query_engine`, the
//! sample builder and collector view metrics in `asap_ingest_engine`.

#![warn(unreachable_pub)]

mod parallelism;
mod plan;
mod summary_state;

pub use parallelism::{
    carries_state_across_windows, computes_each_series_alone, shareable_at_query_time, BuildTiming,
    DagInputs, DataParallelism, IngestParallelism, IngestTask, ParallelismPlan, QueryParallelism,
    QueryRun, QueryTask,
};
pub use plan::{InstallError, InstalledPlan, PlanId};
// In common: the planner and the ingest engine both apply it, and neither owns it.
pub use summary_state::holds_order_sensitive_state;
