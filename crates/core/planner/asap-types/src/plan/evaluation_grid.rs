//! An evaluation grid ([`EvaluationGrid`]): the times a query is
//! evaluated at, or a result materialized across evaluations is stored at.

/// The times `phase_ms + k · period_ms`: the evaluation times of a
/// context, or the times a result materialized across evaluations is
/// stored at (`PhysicalASAPMemoCandidates::stored_times`).
///
/// Example: a query every 60 s is evaluated on `{ period_ms: 60_000,
/// phase_ms: 0 }`; a chain of 60 s windows over `TimeShift(30s)` is stored
/// on `{ period_ms: 60_000, phase_ms: 30_000 }`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EvaluationGrid {
    pub period_ms: u64,
    pub phase_ms: u64,
}
