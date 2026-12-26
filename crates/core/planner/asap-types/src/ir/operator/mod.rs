//! The operators of the unified DAG and the parameter types their
//! payloads are built from.
//!
//! - [`node`] — [`OperatorNode`](node::OperatorNode): an operator plus the
//!   planning properties every traversal needs.
//! - [`non_asap`] / [`asap`] — ordinary query operators and ASAP operators.
//! - [`input`] — how the derivation rules read an operator's inputs
//!   ([`OperatorInput`](input::OperatorInput)).
//! - [`arguments`] — operator argument types ([`GroupKeys`],
//!   [`Reduction`], [`Source`], …).
//! - [`agg_intent`] — the aggregation-intent vocabulary ([`AggIntent`]).
//! - [`kind`] — an operator's kind without its arguments ([`OperatorKind`]).
//! - [`maintained_population`] — maintained populations and their evaluations.
//! - [`mergeability`](mod@mergeability) — how the outputs of an operator's data-parallel copies
//!   join ([`Mergeability`]).
//! - [`parallel_execution`] — whether a copy over a subset of the series is
//!   exact, and whether an operator carries state across windows.
//! - [`tumbling_window_chain`] — what a tumbling-window chain computes.
//! - [`query`] — a query root: an operator result or a standalone scalar.
pub mod agg_intent;
pub mod arguments;
pub mod asap;
pub mod free_variable_join;
pub mod input;
pub mod kind;
pub mod maintained_population;
pub mod mergeability;
pub mod node;
pub mod non_asap;
pub mod parallel_execution;
pub mod query;
pub mod tumbling_window_chain;

pub use agg_intent::{default_cardinality, default_quantile, AggIntent, MathFunc, TimeFunc};
pub use arguments::{
    AtModifier, BinaryOpKind, ColState, GroupKeys, GroupSide, InfoMatcher, JoinKind,
    PromQLVectorSetOpKind, Reduction, RelationalSetOpKind, SampleKind, Source, TimeShift,
    VectorGrouping, VectorMatch, VectorMatchKind, WindowFrame, WindowFrameBound, WindowFrameOffset,
    WindowFrameUnits, WindowFuncKind,
};
pub use free_variable_join::{
    free_variable_join_commutes_with_window, free_variable_key_columns, FreeVariableJoin,
};
pub use kind::OperatorKind;
pub use mergeability::{
    mergeability, FinalAggregate, FinalStep, MergeClass, Mergeability, NotMergeableReason,
    PartitionKey,
};
