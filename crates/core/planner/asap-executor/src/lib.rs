#![doc = include_str!("../README.md")]

// Three layers, each reading only the layers below it (checked by
// `tests/layering.rs`): `values` (the data that flows at run time),
// `summaries` (how each summary is maintained), then execution (batches,
// expressions, operators, the physical planner, the plan, the runtime and
// sources). This file only declares them and re-exports their public paths.

pub mod values;

mod summaries;
pub use summaries::{
    capability, factory, family_has_view_layout, summary_kernels, supported_summary_families,
    StateColumn, StateColumnUpdater,
};
pub use summary_kernels::traits;
pub use traits::{AggregateCore, KernelError};
pub use values::error::Error;

mod arrow_columns;
mod batch;
pub use batch::{Batch, BatchColumn};
pub use expressions::arithmetic;

/// The exact Planner contract used by these kernels.
pub use planner_types as planner;

/// The Arrow version batches are built with, for runtimes that build or read
/// columns ([`Batch::try_from_columns`], [`Batch::column`]).
pub use arrow;

pub mod evaluation;
pub mod expressions;
pub mod operators;
pub mod physical_planner;
pub mod plan;
pub mod runtime;
mod series_identity;
pub mod sources;
