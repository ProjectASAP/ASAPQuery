//! Which candidates may compute a memo group that reads a free variable: the switch
//! the planning modes of a SIL intent differ by.

/// Which candidates may compute a group that reads a free variable: what a SIL
/// intent's planning mode sets (`PlanningModels::free_variable_serving`).
///
/// Example: `SELECT user, count(*) FROM auth WHERE host IN $Y … GROUP BY
/// user`. Under `QueryTimeOnly` it is computed over the bound rows at query
/// time; under `StaticStates` it may also select the bound hosts from a
/// count per (host, user) kept at ingestion time (key selection).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FreeVariableServing {
    /// Only computations over the bound rows, at query time: Pass 2 adds no
    /// candidate of origin `Lift`.
    QueryTimeOnly,
    /// Also states kept without the free variable: key selection (R4) and
    /// per-binding readouts (R3), Pass 2's `Lift` candidates.
    #[default]
    StaticStates,
}
