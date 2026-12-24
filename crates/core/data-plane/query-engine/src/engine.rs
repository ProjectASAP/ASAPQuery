//! [`ExecutorQueryEngine`]: the query engine over the Planner's executor.
//! It is created before any plan; its install compiles the plan's queries
//! and starts the query workers.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::{
    Answer, AnswerSource, EngineQueryResult, InstantVector, InstantVectorElement, LabelSet,
    QueryEngineError, QueryEval, QueryRequest, QueryResult, RangeVector, RangeVectorElement,
    Sample, MAX_RANGE_STEPS,
};
use asap_executor::runtime::Limits;
use common::{InstallError, InstalledPlan};
use storage_engine::PublishedStore;

use crate::QueryTimeResults;

use crate::result_cache::ResultCache;
use crate::workers::InstalledQueries;
use crate::CompiledQueries;

/// How the query engine compiles and runs the plan's queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryOptions {
    /// The most bytes one query run may hold.
    pub run_memory_limit_bytes: usize,
    /// Query worker threads: the most query runs at once.
    pub threads: usize,
    /// Compute each query-time `OneEvaluation` node several queries read
    /// once per evaluation time; `false` computes it in every query's run.
    pub share_one_evaluation_results: bool,
    /// How long a query-time result is kept after its evaluation time.
    pub query_time_results_retention_ms: u64,
    /// The most bytes of query-time results kept.
    pub query_time_results_max_bytes: usize,
    /// Keep each planned query's final answer at each evaluation time.
    pub result_cache: bool,
    /// The most bytes of answers the result cache keeps.
    pub result_cache_max_bytes: usize,
    /// How much longer than the plan's retention views are kept, which
    /// bounds how far back the result cache keeps answers.
    pub view_retention_margin_ms: u64,
    /// Every answer must come from the plan (`--no-forward`): a plan with a
    /// query the engine cannot run is refused at install, and a query the
    /// plan does not answer is refused, not forwarded.
    pub no_forward: bool,
}

/// The query engine: answers the installed plan's queries on the `query-N`
/// workers, over the snapshots the precompute engine publishes. v1
/// installs one plan.
pub(crate) struct ExecutorQueryEngine {
    options: QueryOptions,
    published: Arc<PublishedStore>,
    /// Held while a plan is installed, so two installs do not both start.
    installing: Mutex<()>,
    installed: OnceLock<InstalledQueries>,
}

impl ExecutorQueryEngine {
    /// An engine with no plan, which will read what `published` holds.
    pub fn new(options: QueryOptions, published: Arc<PublishedStore>) -> Self {
        Self {
            options,
            published,
            installing: Mutex::new(()),
            installed: OnceLock::new(),
        }
    }

    /// The installed plan's queries and workers; `None` before the install.
    pub fn installed(&self) -> Option<&InstalledQueries> {
        self.installed.get()
    }

    /// Compiles `plan`'s queries and starts the workers.
    /// `plan`'s queries compiled, refused under `--no-forward` when the
    /// engine cannot run one; nothing started.
    fn compile(&self, plan: &InstalledPlan) -> anyhow::Result<CompiledQueries> {
        let options = &self.options;
        let views = plan.plan.materialized_views()?;
        let limits = Limits {
            max_bytes: options.run_memory_limit_bytes,
        };
        let results = QueryTimeResults::new(
            storage_engine::millis(options.query_time_results_retention_ms),
            options.query_time_results_max_bytes,
        );
        let compiled = CompiledQueries::new(
            &plan.plan,
            &views,
            limits,
            results,
            options.share_one_evaluation_results,
            options.result_cache.then(|| {
                ResultCache::new(
                    ResultCache::horizon_ms(&plan.plan.dag, options.view_retention_margin_ms),
                    options.result_cache_max_bytes,
                )
            }),
        )?;
        tracing::info!(
            shared = ?compiled.shared_nodes(),
            "query-time OneEvaluation nodes shared across queries"
        );
        let unexecutable = compiled.unexecutable();
        if options.no_forward && !unexecutable.is_empty() {
            let reasons: Vec<String> = unexecutable
                .iter()
                .map(|(query, reason)| format!("{query:?}: {reason}"))
                .collect();
            anyhow::bail!(
                "--no-forward refuses a plan with queries the data plane cannot run: {}",
                reasons.join("; ")
            );
        }
        Ok(compiled)
    }

    fn start(&self, plan: &InstalledPlan) -> anyhow::Result<InstalledQueries> {
        let compiled = self.compile(plan)?;
        Ok(InstalledQueries::start(
            plan.id,
            compiled,
            self.published.clone(),
            self.options.threads,
        )?)
    }

    /// One query's answer, resolved by [`crate::QueryEngine`] to `source`: not
    /// ready before the install, for another plan, or while its data is
    /// not stored yet. A range whose step is not positive, or with more
    /// than [`MAX_RANGE_STEPS`] steps after its start, is an error.
    pub async fn execute(
        &self,
        source: &AnswerSource,
        request: &QueryRequest,
    ) -> Result<EngineQueryResult, QueryEngineError> {
        if let QueryEval::Range {
            start_ms,
            end_ms,
            step_ms,
        } = request.eval
        {
            if step_ms <= 0 {
                return Err(QueryEngineError::new(format!(
                    "range step {step_ms} ms is not positive"
                )));
            }
            // As the Prometheus routes refuse it (`RangeQuery::parse`).
            if end_ms.saturating_sub(start_ms) / step_ms > MAX_RANGE_STEPS {
                return Err(QueryEngineError::new(format!(
                    "exceeded maximum resolution of {MAX_RANGE_STEPS} points per timeseries"
                )));
            }
        }
        let Some(workers) = self.installed() else {
            return Ok(EngineQueryResult::NotReady);
        };
        let result = match request.eval {
            QueryEval::Instant { time_ms } => workers
                .instant(source, &request.query, time_ms)
                .await
                .map(|answer| QueryResult::Vector(instant_vector(time_ms, &answer))),
            QueryEval::Range {
                start_ms,
                end_ms,
                step_ms,
            } => {
                let times = (0..)
                    .map_while(|i: i64| i.checked_mul(step_ms)?.checked_add(start_ms))
                    .take_while(|time_ms| *time_ms <= end_ms);
                workers
                    .range(source, &request.query, times)
                    .await
                    .map(|steps| QueryResult::Matrix(range_vector(&steps)))
            }
        };
        match result {
            Ok(result) => Ok(EngineQueryResult::Ready { result }),
            Err(unanswered) if unanswered.is_not_ready() => Ok(EngineQueryResult::NotReady),
            Err(error) => Err(QueryEngineError::new(error.to_string())),
        }
    }

    /// Whether [`Self::install`] would take `plan`, without starting
    /// anything: no plan installed yet, and its queries compile (and, under
    /// `--no-forward`, the engine can run every one).
    pub fn check(&self, plan: &InstalledPlan) -> Result<(), InstallError> {
        self.refuse_a_second_plan()?;
        self.compile(plan)
            .map(|_| ())
            .map_err(|error| InstallError::new(format!("{error:#}")))
    }

    /// `Err` once a plan is installed: v1 installs one.
    fn refuse_a_second_plan(&self) -> Result<(), InstallError> {
        match self.installed() {
            Some(installed) => Err(InstallError::new(format!(
                "the query engine has plan {} installed and installs one plan",
                installed.plan().0
            ))),
            None => Ok(()),
        }
    }

    /// Compiles `plan`'s queries and starts the workers. v1 installs one
    /// plan: a second is refused and the first stays.
    pub fn install(&self, plan: InstalledPlan) -> Result<(), InstallError> {
        let _installing = self.installing.lock().unwrap_or_else(|e| e.into_inner());
        self.refuse_a_second_plan()?;
        let workers = self
            .start(&plan)
            .map_err(|error| InstallError::new(format!("{error:#}")))?;
        let _ = self.installed.set(workers);
        Ok(())
    }
}

/// `answer` as an instant vector at `time_ms`.
fn instant_vector(time_ms: i64, answer: &Answer) -> InstantVector {
    InstantVector {
        timestamp_ms: time_ms,
        series: answer
            .iter()
            .map(|sample| InstantVectorElement {
                labels: (*sample.labels).clone(),
                value: sample.value,
            })
            .collect(),
    }
}

/// Each series' value at each step it has one, series sorted by labels.
fn range_vector(steps: &[(i64, Answer)]) -> RangeVector {
    let mut series: BTreeMap<&LabelSet, Vec<Sample>> = BTreeMap::new();
    for (time_ms, answer) in steps {
        for sample in answer.iter() {
            series.entry(&*sample.labels).or_default().push(Sample {
                timestamp_ms: *time_ms,
                value: sample.value,
            });
        }
    }
    RangeVector {
        series: series
            .into_iter()
            .map(|(labels, samples)| RangeVectorElement {
                labels: labels.clone(),
                samples,
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use crate::QueryLanguage;
    use common::PlanId;
    use planner::test_support::one_query_plan;

    use super::*;

    const QUERY: &str = "sum_over_time(data[10s])";

    /// Nothing is ready before the install, the plan
    /// installs once, a query resolved against another plan is not ready,
    /// and neither is one whose views are not stored yet. Its measurements
    /// are found by its trimmed text.
    #[tokio::test]
    async fn the_query_engine_installs_once_and_reports_not_ready() {
        let options = QueryOptions {
            run_memory_limit_bytes: 1 << 30,
            threads: 1,
            share_one_evaluation_results: true,
            query_time_results_retention_ms: 60_000,
            query_time_results_max_bytes: 1 << 20,
            result_cache: true,
            result_cache_max_bytes: 1 << 20,
            view_retention_margin_ms: 60_000,
            no_forward: false,
        };
        let engine =
            ExecutorQueryEngine::new(options, Arc::new(PublishedStore::new(Arc::default())));
        let plan = one_query_plan(QUERY, false);
        let root = plan.dag.roots[0];
        let source = |id| AnswerSource::Planned {
            plan: PlanId(id),
            root,
        };
        let request = |eval| QueryRequest {
            language: QueryLanguage::PromQL,
            query: QUERY.into(),
            eval,
        };
        let instant = request(QueryEval::Instant { time_ms: 30_000 });
        assert_eq!(
            engine.execute(&source(1), &instant).await,
            Ok(EngineQueryResult::NotReady)
        );
        let parallelism =
            planner::plan_parallelism(&plan, &planner::ParallelismInputs::default()).unwrap();
        let installed = |id| InstalledPlan {
            id: PlanId(id),
            plan: plan.clone(),
            parallelism: parallelism.clone(),
        };
        assert_eq!(engine.install(installed(1)), Ok(()));
        assert!(engine.install(installed(2)).is_err());
        // The query's measurements are found by its text, trimmed.
        let compiled = engine.installed().unwrap().compiled();
        assert_eq!(compiled.metrics_index(&format!(" {QUERY} ")), Some(0));
        assert_eq!(compiled.metrics_index("up"), None);
        let range = request(QueryEval::Range {
            start_ms: 10_000,
            end_ms: 30_000,
            step_ms: 10_000,
        });
        for (plan, request) in [(2, &instant), (1, &instant), (1, &range)] {
            assert_eq!(
                engine.execute(&source(plan), request).await,
                Ok(EngineQueryResult::NotReady)
            );
        }
        // At most `MAX_RANGE_STEPS` steps after the start, as the Prometheus
        // routes allow: a longer range is refused, not evaluated.
        let steps = |steps: i64| {
            request(QueryEval::Range {
                start_ms: 0,
                end_ms: steps * 1_000,
                step_ms: 1_000,
            })
        };
        assert_eq!(
            engine
                .execute(&source(1), &steps(crate::MAX_RANGE_STEPS))
                .await,
            Ok(EngineQueryResult::NotReady)
        );
        let refused = engine
            .execute(&source(1), &steps(crate::MAX_RANGE_STEPS + 1))
            .await
            .unwrap_err();
        assert!(
            refused
                .message
                .contains("exceeded maximum resolution of 11000 points"),
            "{}",
            refused.message
        );
    }

    /// Answers become an instant vector, and steps a matrix of each
    /// series' samples, series sorted by labels.
    #[test]
    fn answers_convert_to_boundary_results() {
        let labels = |job: &str| Arc::new(LabelSet::from([("job".to_string(), job.to_string())]));
        let (a, b) = (labels("a"), labels("b"));
        let sample = |labels: &Arc<LabelSet>, value| crate::ResultSample {
            labels: labels.clone(),
            value,
        };
        let first: Answer = Arc::new(vec![sample(&b, 1.0), sample(&a, 2.0)]);
        let second: Answer = Arc::new(vec![sample(&a, 3.0)]);
        assert_eq!(
            instant_vector(10, &first),
            InstantVector {
                timestamp_ms: 10,
                series: vec![
                    InstantVectorElement {
                        labels: (*b).clone(),
                        value: 1.0
                    },
                    InstantVectorElement {
                        labels: (*a).clone(),
                        value: 2.0
                    },
                ],
            }
        );
        let point = |timestamp_ms, value| Sample {
            timestamp_ms,
            value,
        };
        assert_eq!(
            range_vector(&[(10, first), (20, second)]),
            RangeVector {
                series: vec![
                    RangeVectorElement {
                        labels: (*a).clone(),
                        samples: vec![point(10, 2.0), point(20, 3.0)],
                    },
                    RangeVectorElement {
                        labels: (*b).clone(),
                        samples: vec![point(10, 1.0)],
                    },
                ],
            }
        );
    }
}
