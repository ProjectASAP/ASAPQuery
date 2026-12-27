//! [`QueryEngine`]: resolves each query against the installed plan's query
//! texts, runs it on the executor engine, and says how a query the plan does
//! not answer falls back ([`Fallback`]).
//!
//! The Prometheus routes run queries through [`QueryEngine::instant`] and
//! [`QueryEngine::range`], the engine's own answers ([`Answer`]: labels
//! shared with the interned series and the result cache), not through
//! [`QueryEngine::answer`]'s [`QueryResult`], which would copy every
//! series' labels per query. The other protocols' routes go through
//! `answer`.

use std::sync::OnceLock;

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_installed_plan::{InstallError, InstalledPlan, PlanId};
use asap_storage_engine::Snapshots;

use crate::sql_window::WindowedSql;
use crate::workers::{InstalledQueries, QueryThreads};
use crate::{
    Answer, AnswerSource, EngineQueryResult, ExecutorQueryEngine, QueryEngineError, QueryEval,
    QueryLanguage, QueryOptions, QueryRequest, QueryResult, QueryRunError, SqlDialect,
};

/// Why the plan did not answer a query ([`QueryEngine::answer`]'s `Err`);
/// the query falls back ([`QueryEngine::fallback`]).
#[derive(Debug, Clone, PartialEq)]
pub enum NotAnswered {
    /// No plan is installed, or its query texts hold no such query.
    Unmatched,
    /// The stored data does not cover the query, or the plan changed since
    /// it was resolved: why.
    NotReady(String),
    /// The engine failed to run the query.
    EngineError(QueryEngineError),
}

impl NotAnswered {
    /// Why `unanswered` was not answered, as the dispatcher reports it.
    pub fn new(unanswered: QueryRunError) -> Self {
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
        }
    }
}

/// How a query the plan does not answer is answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fallback {
    /// Forwarded to the backend (Prometheus, or the raw store in forward
    /// mode), with why the plan did not answer when it planned the query.
    Forward { reason: Option<String> },
    /// Refused (`--no-forward`), with why.
    Refuse { reason: String },
}

impl Fallback {
    /// For `query`, not answered because of `reason`, when the data plane
    /// may forward or not (`no_forward`).
    pub(crate) fn new(reason: NotAnswered, query: &str, no_forward: bool) -> Self {
        match reason {
            NotAnswered::Unmatched if !no_forward => Self::Forward { reason: None },
            reason => Self::because(reason.into_message(query), no_forward),
        }
    }

    /// Forwarded with `reason`, or refused with it when `no_forward`.
    fn because(reason: String, no_forward: bool) -> Self {
        match no_forward {
            true => Self::Refuse { reason },
            false => Self::Forward {
                reason: Some(reason),
            },
        }
    }
}

/// The installed plan as the query engine matches it.
struct Planned {
    id: PlanId,
    /// Each query text, trimmed, and its root, in plan order.
    queries: Vec<(String, PhysicalASAPNodeId)>,
    /// Each query text that parses as SQL, with its time bounds taken out,
    /// and its root, in plan order.
    sql_queries: Vec<(WindowedSql, PhysicalASAPNodeId)>,
}

/// The query engine: matches each query to the installed plan's roots, runs
/// it on the executor engine, and decides how a query the plan does not
/// answer falls back. v1 installs one plan.
pub struct QueryEngine {
    engine: ExecutorQueryEngine,
    plan: OnceLock<Planned>,
    /// Every answer must come from the plan (`--no-forward`).
    no_forward: bool,
}

impl QueryEngine {
    /// An engine with `options` over the store's `snapshots` (staged: the
    /// fallback client comes with a later step).
    pub fn new(options: QueryOptions, snapshots: Snapshots) -> Self {
        let no_forward = options.no_forward;
        Self {
            engine: ExecutorQueryEngine::new(options, snapshots),
            plan: OnceLock::new(),
            no_forward,
        }
    }

    /// Whether [`Self::install`] would take `plan`, without starting
    /// anything: the install step checks this before the ingest engine,
    /// whose start writes to the view directory, gets the plan.
    pub fn check(&self, plan: &InstalledPlan) -> Result<(), InstallError> {
        self.engine.check(plan)
    }

    /// Installs `plan`: compiles its queries and starts the query workers,
    /// then matches queries against it, and returns the workers' owner
    /// ([`QueryThreads`]). A query reaches the plan only once both
    /// succeeded. v1 installs once: a second plan is refused.
    pub fn install(&self, plan: &InstalledPlan) -> Result<QueryThreads, InstallError> {
        let threads = self.engine.install(plan.clone())?;
        self.match_queries(plan);
        Ok(threads)
    }

    /// The installed plan's compiled queries and workers, if a plan is
    /// installed.
    pub fn installed(&self) -> Option<&InstalledQueries> {
        self.engine.installed()
    }

    /// How a query the plan did not answer (`reason`) is answered: forwarded
    /// when the route can forward (`can_forward`, it has a server to
    /// forward to) and `--no-forward` is off, else refused.
    pub fn fallback(&self, reason: NotAnswered, query: &str, can_forward: bool) -> Fallback {
        Fallback::new(reason, query, self.no_forward || !can_forward)
    }

    /// [`Self::fallback`] for a reason a route found itself (a format it
    /// cannot write the plan's answers in), with its message.
    pub fn fallback_because(&self, reason: String, can_forward: bool) -> Fallback {
        Fallback::because(reason, self.no_forward || !can_forward)
    }

    /// Whether every answer must come from the plan (`--no-forward`).
    pub fn no_forward(&self) -> bool {
        self.no_forward
    }

    /// Matches queries against `plan` from now on (v1: the first plan).
    fn match_queries(&self, plan: &InstalledPlan) {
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
        let _ = self.plan.set(Planned {
            id: plan.id,
            queries,
            sql_queries,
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
    pub async fn instant(&self, query: &str, time_ms: i64) -> Result<Answer, NotAnswered> {
        let (Some(source), Some(engine)) = (self.resolve(query), self.engine.installed()) else {
            return Err(NotAnswered::Unmatched);
        };
        engine
            .instant(&source, query, time_ms)
            .await
            .map_err(NotAnswered::new)
    }

    /// `query` at each of `times_ms`: every step's answer, or why some step
    /// has none.
    pub async fn range(
        &self,
        query: &str,
        times_ms: impl Iterator<Item = i64>,
    ) -> Result<Vec<(i64, Answer)>, NotAnswered> {
        let (Some(source), Some(engine)) = (self.resolve(query), self.engine.installed()) else {
            return Err(NotAnswered::Unmatched);
        };
        engine
            .range(&source, query, times_ms)
            .await
            .map_err(NotAnswered::new)
    }

    /// `request` answered from the plan, through
    /// [`ExecutorQueryEngine::execute`]; `Err` says why it was not, for
    /// [`Self::fallback`]. A PromQL query is the plan's when its text is a
    /// planned one; an instant ClickHouse SQL query when it is a planned SQL
    /// query but for its window's time, and runs at its window's end
    /// ([`Self::resolve_sql`]). Any other query is unmatched, even when its
    /// text equals a planned query's.
    pub async fn answer(&self, request: &QueryRequest) -> Result<QueryResult, NotAnswered> {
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
            return Err(NotAnswered::Unmatched);
        };
        match self.engine.execute(&source, &request).await {
            Ok(EngineQueryResult::Ready { result }) => Ok(result),
            Ok(EngineQueryResult::NotReady) => Err(NotAnswered::NotReady(
                "the stored data does not cover the query, or the plan changed".into(),
            )),
            Err(error) => Err(NotAnswered::EngineError(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An unmatched query is forwarded without a reason; under
    /// `--no-forward` it is refused, naming it.
    #[test]
    fn an_unmatched_query_is_forwarded_or_refused() {
        assert_eq!(
            Fallback::new(NotAnswered::Unmatched, "up", false),
            Fallback::Forward { reason: None }
        );
        assert_eq!(
            Fallback::new(NotAnswered::Unmatched, " up ", true),
            Fallback::Refuse {
                reason: "the installed plan has no query \"up\"".into()
            }
        );
    }

    /// A query is refused under `--no-forward`, and also when the route has
    /// no server to forward to; forwarded only when neither holds.
    #[test]
    fn the_engine_refuses_under_no_forward_or_without_a_server() {
        let engine = |no_forward| {
            let options = QueryOptions {
                run_memory_limit_bytes: 1 << 20,
                query_time_results_retention_ms: 60_000,
                query_time_results_max_bytes: 1 << 20,
                result_cache: false,
                result_cache_max_bytes: 0,
                view_retention_margin_ms: 0,
                no_forward,
            };
            QueryEngine::new(
                options,
                asap_storage_engine::open(asap_storage_engine::StorageConfig::default()).2,
            )
        };
        let reason = || NotAnswered::NotReady("not yet".into());
        for (no_forward, can_forward, forwarded) in [
            (false, true, true),
            (false, false, false),
            (true, true, false),
            (true, false, false),
        ] {
            let fallback = engine(no_forward).fallback(reason(), "q", can_forward);
            assert_eq!(
                matches!(fallback, Fallback::Forward { .. }),
                forwarded,
                "no_forward {no_forward}, can_forward {can_forward}: {fallback:?}"
            );
        }
        assert_eq!(
            engine(false).fallback_because("TabSeparated only".into(), true),
            Fallback::Forward {
                reason: Some("TabSeparated only".into())
            }
        );
    }
}
