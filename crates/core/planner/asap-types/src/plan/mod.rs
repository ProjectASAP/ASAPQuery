//! Stage 3's output: the plan, one physical ASAP DAG
//! ([`physical_asap_dag`]), and the materialized views it installs
//! ([`materialized_view`]); the time windows its nodes read
//! ([`time_window`]); the plan a runtime installs ([`installable_plan`]);
//! how the engines parallelize it ([`parallelism_plan`]).
mod content_id;
pub mod installable_plan;
pub mod materialized_view;
pub mod parallelism_plan;
pub mod physical_asap_dag;
pub mod time_window;
mod view_coverage;

pub use time_window::{AbsoluteWindow, TimeWindow};
pub use view_coverage::view_coverage;

/// The version of the plan-file format: the DAG, its nodes' fields
/// (sketch families by `asap_sketchlib`'s full `SketchAlgorithm` names,
/// `{"Sketch": "KLL"}`), the query texts and the free variables its queries read
/// (`free_variables`: each free variable's id, domain, binder and reader nodes; a runtime
/// refuses a binding outside the domain, e.g. more rows than `max_rows`).
/// Bump it on any change to that format or to what a runtime must do with
/// it: 19 added views refreshed once over an absolute window
/// (`IngestionRefresh::Once`), kept until the plan is removed. A plan file's `wire_version` must
/// equal it. Lives here so a runtime that depends only on the types crate
/// can check it.
pub const INSTALLABLE_PLAN_WIRE_VERSION: u32 = 19;
