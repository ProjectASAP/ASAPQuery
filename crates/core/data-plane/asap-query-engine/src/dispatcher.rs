//! [`QueryEngine`]: resolves each query against the installed plan's query
//! texts, runs it on the executor engine, and says why a query was
//! not answered. [`Fallback`] is what becomes of it then.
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
use crate::workers::{at_or_before, InstalledQueries};
use crate::{
    Answer, AnswerSource, EngineQueryResult, ExecutorQueryEngine, QueryEngineError, QueryEval,
    QueryLanguage, QueryOptions, QueryRequest, QueryResult, QueryRunError, SqlDialect,
};

/// Why the plan did not answer a query ([`QueryEngine::answer`]'s `Err`);
/// the query falls back ([`Fallback::new`]).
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
    /// Forwarded to the existing database, with why the plan did not answer
    /// when it planned the query.
    Forward { reason: Option<String> },
    /// Refused, without an existing database, with why.
    Refuse { reason: String },
}

impl Fallback {
    /// For `query`, not answered because of `reason`: forwarded when the
    /// route has a database to forward to (`can_forward`), else refused.
    pub fn new(reason: NotAnswered, query: &str, can_forward: bool) -> Self {
        match reason {
            NotAnswered::Unmatched if can_forward => Self::Forward { reason: None },
            reason => Self::because(reason.into_message(query), can_forward),
        }
    }

    /// [`Self::new`] for a reason a route found itself (a format it cannot
    /// write the plan's answers in), with its message.
    pub fn because(reason: String, can_forward: bool) -> Self {
        match can_forward {
            true => Self::Forward {
                reason: Some(reason),
            },
            false => Self::Refuse { reason },
        }
    }
}

/// The installed plan as the query engine matches it.
struct Planned {
    id: PlanId,
    queries: Vec<PlannedQuery>,
    /// Each query text that parses as SQL, with its time bounds taken out,
    /// and its root, in plan order.
    sql_queries: Vec<(WindowedSql, PhysicalASAPNodeId)>,
}

/// One query of the plan, in plan order.
struct PlannedQuery {
    /// Its text, trimmed.
    text: String,
    root: PhysicalASAPNodeId,
    /// The plan prepares it at the multiples of this; `None` for a query
    /// without a fixed interval.
    interval_ms: Option<i64>,
}

/// Where a PromQL request is evaluated.
struct Evaluation<'a> {
    engine: &'a InstalledQueries,
    source: AnswerSource,
    interval_ms: Option<i64>,
    /// The time of an instant query, or the end of a range query: the last
    /// ready evaluation time at or before the one asked for, or that time
    /// itself for a query without an interval.
    time_ms: i64,
}

/// The query engine: matches each query to the installed plan's roots and
/// runs it on the executor engine. v1 installs one plan.
pub struct QueryEngine {
    engine: ExecutorQueryEngine,
    plan: OnceLock<Planned>,
}

impl QueryEngine {
    /// An engine with `options` over the store's `snapshots`.
    pub fn new(options: QueryOptions, snapshots: Snapshots) -> Self {
        Self {
            engine: ExecutorQueryEngine::new(options, snapshots),
            plan: OnceLock::new(),
        }
    }

    /// Whether [`Self::install`] would take `plan`, without starting
    /// anything: the install step checks this before the ingest engine,
    /// whose start writes to the view directory, gets the plan.
    pub fn check(&self, plan: &InstalledPlan) -> Result<(), InstallError> {
        self.engine.check(plan)
    }

    /// Installs `plan`: compiles its queries and starts the query workers,
    /// then matches queries against it. A query reaches the plan only once
    /// both succeeded. v1 installs once: a second plan is refused.
    pub fn install(&self, plan: &InstalledPlan) -> Result<(), InstallError> {
        self.engine.install(plan.clone())?;
        self.match_queries(plan);
        Ok(())
    }

    /// The installed plan's compiled queries and workers, if a plan is
    /// installed.
    pub fn installed(&self) -> Option<&InstalledQueries> {
        self.engine.installed()
    }

    /// Matches queries against `plan` from now on (v1: the first plan).
    fn match_queries(&self, plan: &InstalledPlan) {
        let queries: Vec<_> = plan
            .plan
            .query_texts
            .iter()
            .zip(&plan.plan.dag.roots)
            .zip(&plan.plan.evaluation_intervals_ms)
            .map(|((query, &root), interval_ms)| PlannedQuery {
                text: query.trim().to_string(),
                root,
                interval_ms: interval_ms.and_then(|ms| i64::try_from(ms).ok()),
            })
            .collect();
        let sql_queries = queries
            .iter()
            .filter_map(|query| Some((WindowedSql::parse(&query.text)?, query.root)))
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
        let planned = plan.queries.iter().find(|planned| planned.text == query)?;
        Some(AnswerSource::Planned {
            plan: plan.id,
            root: planned.root,
        })
    }

    /// Where `query` is evaluated when asked for `time_ms`. A range query
    /// passes its start, its end as `time_ms` and its step; an instant query
    /// passes `time_ms` as the start and the step 0.
    ///
    /// The workload may list one text with several intervals. An instant query
    /// uses the one with the latest ready time (the first of them on a tie). A
    /// range query always uses the first one that divides its step: each entry
    /// keeps the older steps of its own range requests only, in its views and
    /// in the result cache, so switching between them would leave gaps in
    /// both. An entry without an interval answers only when no entry has one.
    fn evaluation(
        &self,
        query: &str,
        start_ms: i64,
        time_ms: i64,
        step_ms: i64,
    ) -> Result<Evaluation<'_>, NotAnswered> {
        let (Some(plan), Some(engine)) = (self.plan.get(), self.engine.installed()) else {
            return Err(NotAnswered::Unmatched);
        };
        let text = query.trim();
        let mut entries: Vec<(AnswerSource, i64)> = plan
            .queries
            .iter()
            .filter(|planned| planned.text == text)
            .filter_map(|planned| {
                let source = AnswerSource::Planned {
                    plan: plan.id,
                    root: planned.root,
                };
                Some((source, planned.interval_ms?))
            })
            .collect();
        let Some(&(_, first_interval_ms)) = entries.first() else {
            return Ok(Evaluation {
                engine,
                source: self.resolve(query).ok_or(NotAnswered::Unmatched)?,
                interval_ms: None,
                time_ms,
            });
        };
        if step_ms != 0 {
            entries.retain(|(_, interval_ms)| step_ms % interval_ms == 0);
            entries.truncate(1);
            if entries.is_empty() {
                return Err(NotAnswered::NotReady(format!(
                    "AsapDB prepares this query every {} s, so the step of a range query must be \
                     a multiple of that, and {} s is not",
                    seconds(first_interval_ms),
                    seconds(step_ms)
                )));
            }
        }
        let mut latest: Option<Evaluation<'_>> = None;
        for (source, interval_ms) in entries {
            let ready_ms = engine
                .last_ready_time_ms(&source, interval_ms, time_ms)
                .map_err(NotAnswered::new)?;
            if let Some(ready_ms) = ready_ms {
                if latest.as_ref().is_none_or(|l| l.time_ms < ready_ms) {
                    latest = Some(Evaluation {
                        engine,
                        source,
                        interval_ms: Some(interval_ms),
                        time_ms: ready_ms,
                    });
                }
            }
        }
        let Some(latest) = latest else {
            return Err(NotAnswered::NotReady(format!(
                "AsapDB prepares this query every {} s, and does not have all the samples for any \
                 of these times yet",
                seconds(first_interval_ms)
            )));
        };
        let interval_ms = latest.interval_ms.unwrap_or(first_interval_ms);
        let oldest_ms = time_ms
            .min(crate::wall_clock_ms())
            .saturating_sub(interval_ms)
            .saturating_sub(self.engine.max_answer_delay_ms());
        // A range that the samples stopped in still has its older steps. An
        // existing database may have the newer ones too, so it answers.
        let has_older_steps = latest.time_ms >= start_ms && !self.engine.has_existing_database();
        if latest.time_ms < oldest_ms && !has_older_steps {
            return Err(NotAnswered::NotReady(format!(
                "AsapDB prepares this query every {} s, and the last time it has all the samples \
                 for, {}, is too long before the time asked for",
                seconds(interval_ms),
                seconds(latest.time_ms)
            )));
        }
        Ok(latest)
    }

    /// `error`, why `evaluation` has no answer, as the client is told it: for
    /// missing data, with the interval and the last time that is ready. The
    /// first time that works is not searched for: that would run the query
    /// many times.
    fn why_not_answered(evaluation: &Evaluation<'_>, error: QueryRunError) -> NotAnswered {
        let (QueryRunError::MissingRows(missing), Some(interval_ms)) =
            (&error, evaluation.interval_ms)
        else {
            return NotAnswered::new(error);
        };
        let mut message = format!(
            "AsapDB prepares this query every {} s, and does not have all the data for the time \
             asked for: {missing}",
            seconds(interval_ms)
        );
        let ready = evaluation
            .engine
            .last_ready_time_ms(&evaluation.source, interval_ms, i64::MAX);
        if let Ok(Some(ready_ms)) = ready {
            message += &format!(
                ". The newest time with all samples is {}; a time whose whole window is after the \
                 start of the data can be answered",
                seconds(ready_ms)
            );
        }
        NotAnswered::NotReady(message)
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

    /// The PromQL `query` at the last ready evaluation time at or before
    /// `time_ms`: that time and the answer.
    pub async fn instant(&self, query: &str, time_ms: i64) -> Result<(i64, Answer), NotAnswered> {
        let evaluation = self.evaluation(query, time_ms, time_ms, 0)?;
        let time_ms = evaluation.time_ms;
        let answer = evaluation
            .engine
            .instant(&evaluation.source, query, time_ms);
        match answer.await {
            Ok(answer) => Ok((time_ms, answer)),
            Err(error) => Err(Self::why_not_answered(&evaluation, error)),
        }
    }

    /// The PromQL `query` every `step_ms` (positive) from `start_ms` through
    /// `end_ms`, both moved back to a ready evaluation time, so without the
    /// steps that are not ready: each step's time and answer, at least one, or
    /// why some step has none.
    pub async fn range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<Vec<(i64, Answer)>, NotAnswered> {
        let evaluation = self.evaluation(query, start_ms, end_ms, step_ms)?;
        let end_ms = evaluation.time_ms;
        // A range that starts after the last ready time has that one step,
        // like an instant query: a panel over the last few seconds shows the
        // newest answer.
        let start_ms = evaluation.interval_ms.map_or(start_ms, |interval_ms| {
            at_or_before(start_ms.min(end_ms), interval_ms)
        });
        let times_ms = (0..)
            .map_while(|i: i64| i.checked_mul(step_ms)?.checked_add(start_ms))
            .take_while(|time_ms| *time_ms <= end_ms);
        let steps = evaluation.engine.range(&evaluation.source, query, times_ms);
        match steps.await {
            Ok(steps) => Ok(steps),
            Err(error) => Err(Self::why_not_answered(&evaluation, error)),
        }
    }

    /// `request` answered from the plan, through
    /// [`ExecutorQueryEngine::execute`]; `Err` says why it was not, for
    /// [`Fallback::new`]. A PromQL query is the plan's when its text is a
    /// planned one, and is evaluated at exactly the time asked for, unlike
    /// [`Self::instant`] and [`Self::range`]; an instant ClickHouse SQL query
    /// when it is a planned SQL query but for its window's time, and runs at
    /// its window's end ([`Self::resolve_sql`]). Any other query is unmatched, even when its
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

/// `ms` in seconds, as the Prometheus HTTP API takes times and durations.
fn seconds(ms: i64) -> f64 {
    ms as f64 / 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without a database to forward to, a query is refused with why; with
    /// one it is forwarded, with why unless the plan has no such query.
    #[test]
    fn a_query_not_answered_is_forwarded_or_refused() {
        let not_ready = || NotAnswered::NotReady("not yet".into());
        let refused = |reason: &str| Fallback::Refuse {
            reason: reason.into(),
        };
        let forwarded = |reason: Option<&str>| Fallback::Forward {
            reason: reason.map(str::to_owned),
        };
        for (fallback, expected) in [
            (
                Fallback::new(NotAnswered::Unmatched, "up", true),
                forwarded(None),
            ),
            (
                Fallback::new(NotAnswered::Unmatched, " up ", false),
                refused("the installed plan has no query \"up\""),
            ),
            (
                Fallback::new(not_ready(), "q", true),
                forwarded(Some("not yet")),
            ),
            (Fallback::new(not_ready(), "q", false), refused("not yet")),
            (
                Fallback::because("TabSeparated only".into(), true),
                forwarded(Some("TabSeparated only")),
            ),
        ] {
            assert_eq!(fallback, expected);
        }
    }
}
