//! Stage 3's output: the plan, one physical ASAP DAG
//! ([`physical_asap_dag`]), and the materialized views it installs
//! ([`materialized_view`]); the time windows its nodes read
//! ([`time_window`]); the plan a runtime installs ([`installable_plan`]);
//! how the engines parallelize it ([`parallelism_plan`]). Also the
//! plan-level properties its nodes carry, which the executor and the data
//! plane read too: a node's physical properties ([`PhysicalProperties`]:
//! timing and [`Lifetime`], stored on a [`StorageMedium`]), its logical
//! properties ([`LogicalProperties`]: θ), the [`EvaluationGrid`] a result is
//! evaluated or stored on, and the [`ValueSign`] of a column.
mod content_id;
mod evaluation_grid;
pub mod installable_plan;
mod logical_properties;
pub mod materialized_view;
pub mod parallelism_plan;
pub mod physical_asap_dag;
mod physical_candidate_id;
mod physical_properties;
pub mod time_window;
mod value_sign;

pub use content_id::content_id;
pub use evaluation_grid::EvaluationGrid;
pub use logical_properties::LogicalProperties;
pub use physical_candidate_id::PhysicalCandidateId;
pub use physical_properties::{
    Lifetime, PhysicalProperties, PhysicalPropertiesError, StorageMedium,
};
pub use time_window::{AbsoluteWindow, TimeWindow};
pub use value_sign::ValueSign;

/// The version of the plan-file format: the DAG, its nodes' fields
/// (sketch families by `asap_sketchlib`'s full `SketchAlgorithm` names,
/// `{"Sketch": "KLL"}`), the query texts and the free variables its queries read
/// (`free_variables`: each free variable's id, domain, binder and reader nodes; a runtime
/// refuses a binding outside the domain, e.g. more rows than `max_rows`).
/// Bump it on any change to that format or to what a runtime must do with
/// it: 20 added the signs of the scanned metrics (`metric_signs`), which a
/// runtime checks the samples it ingests against; 21 added the time between
/// two evaluations of each query (`evaluation_intervals_ms`), which a runtime
/// moves a requested time back to a multiple of. A plan file's `wire_version` must
/// equal it. Lives here so a runtime that depends only on the types crate
/// can check it.
pub const INSTALLABLE_PLAN_WIRE_VERSION: u32 = 21;
