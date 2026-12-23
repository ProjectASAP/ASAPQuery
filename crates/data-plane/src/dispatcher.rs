//! [`QueryDispatcher`]: resolves each query against the installed plan's
//! query texts, runs it on the query engine, and says how a query the plan
//! does not answer falls back ([`Fallback`]).
//!
//! The Prometheus routes run queries through the query engine's own
//! answers ([`common::Answer`]: labels shared with the
//! interned series and the result cache), not through
//! [`ExecutorQueryEngine::execute`]'s [`common::QueryResult`], which would
//! copy every series' labels per query. The other protocols' routes
//! ([`QueryDispatcher::dispatch`]) go through `execute`.

use std::sync::{Arc, OnceLock};

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use common::{
    Answer, AnswerSource, EngineQueryResult, InstalledPlan, PlanId, QueryEngineError, QueryEval,
    QueryLanguage, QueryRequest, QueryResult, SqlDialect,
};
use query_engine::{ExecutorQueryEngine, Unanswered};

use crate::sql_window::WindowedSql;

/// Why the plan did not answer a query (the dispatcher's `Err`); the query
/// falls back.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum NotAnswerableReason {
    /// No plan is installed, or its query texts hold no such query.
    Unmatched,
    /// The stored data does not cover the query, or the plan changed since
    /// it was resolved: why.
    NotReady(String),
    /// The engine failed to run the query.
    EngineError(QueryEngineError),
    /// The client asked for its answer in a format the route does not
    /// write the plan's answers in: which.
    Format(String),
}

impl NotAnswerableReason {
    /// Why `unanswered` was not answered, as the dispatcher reports it.
    pub(crate) fn new(unanswered: Unanswered) -> Self {
        if unanswered.is_not_ready() {
            Self::NotReady(unanswered.to_string())
        } else {
            Self::EngineError(QueryEngineError::new(unanswered.to_string()))
        }
    }

    /// What a client is told: `query` was not answered because of this.
    pub(crate) fn into_message(self, query: &str) -> String {
        match self {
            Self::Unmatched => format!("the installed plan has no query {:?}", query.trim()),
            Self::NotReady(reason) => reason,
            Self::EngineError(error) => error.message,
            Self::Format(format) => {
                format!("the plan's answers are written as TabSeparated, not {format}")
            }
        }
    }
}

/// How a query the plan does not answer is answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Fallback {
    /// Forwarded to the backend (Prometheus, or the raw store in forward
    /// mode), with why the plan did not answer when it planned the query.
    Forward { reason: Option<String> },
    /// Refused (`--no-forward`), with why.
    Refuse { reason: String },
}

impl Fallback {
    /// For `query`, not answered because of `reason`, when the data plane
    /// may forward or not (`no_forward`).
    pub(crate) fn new(reason: NotAnswerableReason, query: &str, no_forward: bool) -> Self {
        match reason {
            _ if no_forward => Self::Refuse {
                reason: reason.into_message(query),
            },
            NotAnswerableReason::Unmatched => Self::Forward { reason: None },
            NotAnswerableReason::NotReady(_)
            | NotAnswerableReason::EngineError(_)
            | NotAnswerableReason::Format(_) => Self::Forward {
                reason: Some(reason.into_message(query)),
            },
        }
    }
}

/// The installed plan as the dispatcher matches it.
struct Planned {
    id: PlanId,
    /// Each query text, trimmed, and its root, in plan order.
    queries: Vec<(String, PhysicalASAPNodeId)>,
    /// Each query text that parses as SQL, with its time bounds taken out,
    /// and its root, in plan order.
    sql_queries: Vec<(WindowedSql, PhysicalASAPNodeId)>,
    /// Each query text that parses as PromQL, by its normal form
    /// ([`prometheus_http::promql_normal_form`]), in plan order.
    promql_normal_forms: Vec<(String, String)>,
}

/// Resolves and runs queries; set up by the plan installer.
pub(crate) struct QueryDispatcher {
    engine: Arc<ExecutorQueryEngine>,
    plan: OnceLock<Planned>,
}

impl QueryDispatcher {
    pub(crate) fn new(engine: Arc<ExecutorQueryEngine>) -> Self {
        Self {
            engine,
            plan: OnceLock::new(),
        }
    }

    /// Matches queries against `plan` from now on (v1: the first plan).
    pub(crate) fn install(&self, plan: &InstalledPlan) {
        let queries: Vec<_> = plan
            .plan
            .query_texts
            .iter()
            .zip(&plan.plan.dag.roots)
            .map(|(query, &root)| (query.trim().to_string(), root))
            .collect();
        let sql_queries = queries
            .iter()
            .filter_map(|(query, root)| Some((WindowedSql::parse(query)?, *root)))
            .collect();
        let promql_normal_forms = queries
            .iter()
            .filter_map(|(query, _)| {
                Some((prometheus_http::promql_normal_form(query)?, query.clone()))
            })
            .collect();
        let _ = self.plan.set(Planned {
            id: plan.id,
            queries,
            sql_queries,
            promql_normal_forms,
        });
    }

    /// The plan root answering `query`: the first query text equal to it,
    /// both trimmed.
    pub(crate) fn resolve(&self, query: &str) -> Option<AnswerSource> {
        let plan = self.plan.get()?;
        let query = query.trim();
        let (_, root) = plan.queries.iter().find(|(planned, _)| planned == query)?;
        Some(AnswerSource::Planned {
            plan: plan.id,
            root: *root,
        })
    }

    /// The planned query text that asks what the PromQL `query` asks: the
    /// first with the same normal form, however each is spelled.
    pub(crate) fn planned_promql(&self, query: &str) -> Option<&str> {
        let plan = self.plan.get()?;
        let normal_form = prometheus_http::promql_normal_form(query)?;
        plan.promql_normal_forms
            .iter()
            .find(|(planned, _)| *planned == normal_form)
            .map(|(_, query)| query.as_str())
    }

    /// The plan root answering the ClickHouse SQL `query`, received at
    /// `now_ms`, and the time to evaluate it at: the first planned SQL
    /// query that is `query` but for its window's time
    /// ([`WindowedSql::evaluation_time_ms`]).
    fn resolve_sql(&self, query: &str, now_ms: i64) -> Option<(AnswerSource, i64)> {
        let plan = self.plan.get()?;
        let request = WindowedSql::parse(query)?;
        plan.sql_queries.iter().find_map(|(planned, root)| {
            let time_ms = planned.evaluation_time_ms(&request, now_ms)?;
            let source = AnswerSource::Planned {
                plan: plan.id,
                root: *root,
            };
            Some((source, time_ms))
        })
    }

    /// `query` at `time_ms`.
    pub(crate) async fn instant(
        &self,
        query: &str,
        time_ms: i64,
    ) -> Result<Answer, NotAnswerableReason> {
        let (Some(source), Some(engine)) = (self.resolve(query), self.engine.installed()) else {
            return Err(NotAnswerableReason::Unmatched);
        };
        engine
            .instant(&source, query, time_ms)
            .await
            .map_err(NotAnswerableReason::new)
    }

    /// `query` at each of `times_ms`: every step's answer, or why some step
    /// has none.
    pub(crate) async fn range(
        &self,
        query: &str,
        times_ms: impl Iterator<Item = i64>,
    ) -> Result<Vec<(i64, Answer)>, NotAnswerableReason> {
        let (Some(source), Some(engine)) = (self.resolve(query), self.engine.installed()) else {
            return Err(NotAnswerableReason::Unmatched);
        };
        engine
            .range(&source, query, times_ms)
            .await
            .map_err(NotAnswerableReason::new)
    }

    /// `request` through [`ExecutorQueryEngine::execute`]. A PromQL query
    /// is the plan's when its text is a planned one; an instant ClickHouse
    /// SQL query when it is a planned SQL query but for its window's time,
    /// and runs at its window's end ([`Self::resolve_sql`]). Any other
    /// query is unmatched, even when its text equals a planned query's.
    pub async fn dispatch(
        &self,
        request: &QueryRequest,
    ) -> Result<QueryResult, NotAnswerableReason> {
        let resolved = match (&request.language, request.eval) {
            (QueryLanguage::PromQL, _) => self
                .resolve(&request.query)
                .map(|source| (source, request.clone())),
            (QueryLanguage::SQL(SqlDialect::ClickhouseSQL), QueryEval::Instant { time_ms }) => self
                .resolve_sql(&request.query, time_ms)
                .map(|(source, time_ms)| {
                    let eval = QueryEval::Instant { time_ms };
                    (
                        source,
                        QueryRequest {
                            eval,
                            ..request.clone()
                        },
                    )
                }),
            _ => None,
        };
        let Some((source, request)) = resolved else {
            return Err(NotAnswerableReason::Unmatched);
        };
        match self.engine.execute(&source, &request).await {
            Ok(EngineQueryResult::Ready { result }) => Ok(result),
            Ok(EngineQueryResult::NotReady) => Err(NotAnswerableReason::NotReady(
                "the stored data does not cover the query, or the plan changed".into(),
            )),
            Err(error) => Err(NotAnswerableReason::EngineError(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use asap_executor::planner::ir::{NonASAPOp, Operator, Predicate, ScalarExpr};

    use super::*;
    use crate::engine::EngineHandle;
    use crate::test_support;
    use planner::test_support::one_query_plan;

    const QUERY: &str = "sum_over_time(data[10s])";

    /// An engine with `plan` installed and samples through 30 s committed.
    async fn engine(
        plan: &asap_executor::planner::plan::installable_plan::InstallablePlan,
    ) -> EngineHandle {
        let plan_json = serde_json::to_string(plan).unwrap();
        let (engine, _) = EngineHandle::spawn(plan_json, test_support::options()).unwrap();
        engine
            .try_ingest(test_support::samples(30_000, 1.0))
            .unwrap();
        engine.advance_watermark(30_000).await.unwrap();
        engine
    }

    /// A planned query is answered from its views, and its text is matched
    /// trimmed; another text is unmatched, and forwarded without a reason.
    #[tokio::test]
    async fn answers_a_planned_query_and_leaves_others_unmatched() {
        let engine = engine(&one_query_plan(QUERY, false)).await;
        let dispatcher = engine.dispatcher();
        let Ok(answer) = dispatcher.instant(&format!(" {QUERY} "), 30_000).await else {
            panic!("not answered");
        };
        let values: Vec<f64> = answer.iter().map(|sample| sample.value).collect();
        assert_eq!(values, [10.0]);
        let unmatched = dispatcher.instant("up", 30_000).await;
        assert_eq!(unmatched, Err(NotAnswerableReason::Unmatched));
        assert_eq!(
            Fallback::new(NotAnswerableReason::Unmatched, "up", false),
            Fallback::Forward { reason: None }
        );
    }

    /// A planned query at a time whose window is not stored yet is not
    /// ready; a range with such a step is not ready either.
    #[tokio::test]
    async fn a_window_not_stored_yet_is_not_ready() {
        let engine = engine(&one_query_plan(QUERY, false)).await;
        let dispatcher = engine.dispatcher();
        let outcome = dispatcher.instant(QUERY, 60_000).await;
        let Err(reason @ NotAnswerableReason::NotReady(_)) = outcome else {
            panic!("expected not ready, got {outcome:?}");
        };
        assert_eq!(
            Fallback::new(reason.clone(), QUERY, false),
            Fallback::Forward {
                reason: Some(reason.into_message(QUERY))
            }
        );
        let range = dispatcher.range(QUERY, [30_000, 40_000].into_iter()).await;
        assert!(matches!(range, Err(NotAnswerableReason::NotReady(_))));
    }

    /// A planned query whose run does not compile is an engine error:
    /// forwarded with the error, or refused with it under `--no-forward`.
    #[tokio::test]
    async fn a_query_the_engine_cannot_run_is_an_engine_error() {
        // Raw data kept, so the query runs read the `Scan`, and a predicate
        // on a column it does not have.
        let mut plan = one_query_plan(QUERY, true);
        let scan = plan
            .dag
            .nodes
            .iter_mut()
            .find(|n| matches!(n.payload, Operator::NonASAP(NonASAPOp::Scan { .. })))
            .unwrap();
        let Operator::NonASAP(NonASAPOp::Scan { predicates, .. }) = &mut scan.payload else {
            unreachable!();
        };
        predicates.push(Predicate(ScalarExpr::Column(99)));
        let engine = engine(&plan).await;
        let outcome = engine.dispatcher().instant(QUERY, 30_000).await;
        let Err(reason @ NotAnswerableReason::EngineError(_)) = outcome else {
            panic!("expected an engine error, got {outcome:?}");
        };
        let message = reason.clone().into_message(QUERY);
        assert!(
            message.starts_with("the data plane cannot run this query"),
            "{message}"
        );
        assert_eq!(
            Fallback::new(reason, QUERY, true),
            Fallback::Refuse { reason: message }
        );
    }

    /// Through `ExecutorQueryEngine::execute`, a planned PromQL query is answered as
    /// an instant vector with the values the Prometheus path gives, and is
    /// not ready where that path is not; the same text in ClickHouse SQL is
    /// unmatched.
    #[tokio::test]
    async fn dispatches_a_query_request_by_language() {
        let engine = engine(&one_query_plan(QUERY, false)).await;
        let dispatcher = engine.dispatcher();
        let request = |language, time_ms| QueryRequest {
            language,
            query: QUERY.into(),
            eval: common::QueryEval::Instant { time_ms },
        };
        let Ok(QueryResult::Vector(vector)) = dispatcher
            .dispatch(&request(QueryLanguage::PromQL, 30_000))
            .await
        else {
            panic!("not answered");
        };
        let values: Vec<f64> = vector.series.iter().map(|series| series.value).collect();
        assert_eq!((vector.timestamp_ms, values), (30_000, vec![10.0]));
        assert!(matches!(
            dispatcher
                .dispatch(&request(QueryLanguage::PromQL, 60_000))
                .await,
            Err(NotAnswerableReason::NotReady(_))
        ));
        let sql = QueryLanguage::SQL(common::SqlDialect::ClickhouseSQL);
        assert_eq!(
            dispatcher.dispatch(&request(sql, 30_000)).await,
            Err(NotAnswerableReason::Unmatched)
        );
    }

    /// Under `--no-forward` an unmatched query is refused, naming it.
    #[test]
    fn an_unmatched_query_is_refused_without_forwarding() {
        assert_eq!(
            Fallback::new(NotAnswerableReason::Unmatched, " up ", true),
            Fallback::Refuse {
                reason: "the installed plan has no query \"up\"".into()
            }
        );
    }
}
