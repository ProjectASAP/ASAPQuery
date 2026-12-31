//! `asap-memo` — the planner's memo and the types one planning stage hands
//! the next. It is the planner's internal working state: only planner
//! crates depend on it. The plan contract that the executor, the data plane
//! and the collector read is in `asap-types` ([`asap_types::plan`]). Stage
//! crates never depend on each other, and Stage 1's output is read by
//! Stage 2, so these types live in a crate every stage can depend on.
//!
//! - `logical` — the memo ([`Memo`]: groups, queries, candidates and their
//!   edges), which Stage 0 builds by copying each query node in
//!   ([`Memo::from_queries`]) and Stage 1 adds candidates to, and Stage 1's
//!   output ([`LogicalASAPMemoCandidates`]) that Stage 2 implements.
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
//! [`asap_types::plan`], because other components read them too: the
//! executor reads `Lifetime`, `StorageMedium` and `PhysicalProperties`, and
//! the data plane reads `Lifetime` and `ValueSign`.

mod free_variable_serving;
mod logical;
mod physical;
mod pruning;
mod search_space_pruning;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
mod view_coverage;

pub use free_variable_serving::FreeVariableServing;
pub use logical::{
    listed_build_parameters, ranked_column_of_group, AggregateCoverage, AggregateDefinition,
    BindingTime, CandidateError, CandidateExpression, CandidateForMemoGroup,
    CandidateForMemoGroupId, ColumnLineage, CoverageError, GroupProperties, InvariantCheck,
    InvariantOrigin, InvariantViolation, LogicalASAPMemoCandidates, LogicalEdge,
    LogicalPropertiesError, LogicalRequirements, Memo, MemoGroup, MemoGroupError, MemoGroupId,
    MemoQuery, MemoSize, OriginOfCandidateForMemoGroup, RequiredAccuracy,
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
