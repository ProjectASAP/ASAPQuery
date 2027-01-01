use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_installed_plan::PlanId;

use crate::QueryResult;

/// What answers a query, as the dispatcher resolved it: the engine runs it
/// without matching the query again.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AnswerSource {
    /// The query is the plan's query `i`, answered by `dag.roots[i]`.
    /// `plan` is the plan it was resolved against.
    Planned {
        plan: PlanId,
        root: PhysicalASAPNodeId,
    },
    // `CapabilityMatched { plan, matched }` goes here once capability
    // matching (answering an unplanned query from the stored views) is
    // designed.
}

/// What the query engine reports for one query.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum EngineQueryResult {
    /// The answer.
    Ready { result: QueryResult },
    /// The stored data does not cover the whole query, or the plan changed
    /// since the query was resolved: why; the query falls back.
    NotReady(String),
}

/// A query the engine failed to run; the query falls back, with `message`
/// as the reason.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct QueryEngineError {
    pub(crate) message: String,
}

impl QueryEngineError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}
