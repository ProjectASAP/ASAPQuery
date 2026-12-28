//! The types one planning stage hands the next, so that stage crates never
//! depend on each other:
//!
//! - `logical` — Stage 0's and Stage 1's memo ([`Memo`]: groups, queries,
//!   candidates and their edges), and Stage 1's output
//!   ([`LogicalASAPMemoCandidates`]) that Stage 2 implements.
//! - `physical` — Stage 2's output ([`PhysicalASAPMemoCandidates`]): the
//!   physical candidates and edges Stage 3 selects from.
//! - `pruning` — what each stage removed and why ([`PrunedCandidate`],
//!   [`PruneReason`]), one shape for every stage.
//! - `view_coverage` — a memo group's coverage as the plan names it
//!   ([`view_coverage`]).
//!
//! The plan-level properties a candidate carries and the plan keeps
//! (`Lifetime`, `StorageMedium`, `PhysicalProperties`, `LogicalProperties`,
//! `EvaluationGrid`, `ValueSign`, `PhysicalCandidateId`) are in
//! [`crate::plan`]: the executor and the data plane read them too.

mod free_variable_serving;
mod logical;
mod physical;
mod pruning;
mod search_space_pruning;
mod view_coverage;

pub use free_variable_serving::FreeVariableServing;
pub use logical::{
    listed_build_parameters, ranked_column_of_group, AggregateCoverage, AggregateDefinition,
    BindingTime, CandidateError, CandidateExpression, CandidateForMemoGroup,
    CandidateForMemoGroupId, ColumnLineage, CoverageError, GroupProperties,
    LogicalASAPMemoCandidates, LogicalEdge, LogicalPropertiesError, LogicalRequirements, Memo,
    MemoGroup, MemoGroupError, MemoGroupId, MemoQuery, OriginOfCandidateForMemoGroup,
    RequiredAccuracy,
};
pub use physical::{
    anchor_is_evaluation_time, producer_satisfies_physical_requirements, queries_of_context,
    query_reads, ExecutionContext, ExecutionContextId, PhysicalASAPMemoCandidates,
    PhysicalCandidate, PhysicalEdge, PhysicalEdgeId,
};
pub use pruning::{
    PruneCause, PruneReason, PrunedCandidate, PrunedLogicalCandidate, RootPruneReason,
};
pub use search_space_pruning::SearchSpacePruning;
pub use view_coverage::view_coverage;
