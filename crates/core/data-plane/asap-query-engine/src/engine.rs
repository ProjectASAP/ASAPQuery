//! [`ExecutorQueryEngine`]: the query engine over the Planner's executor.
//! It is created before any plan; its install compiles the plan's queries
//! and starts the query workers.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

use crate::{
    Answer, AnswerSource, EngineQueryResult, InstantVector, InstantVectorElement, LabelSet,
    QueryEngineError, QueryEval, QueryLanguage, QueryRequest, QueryResult, RangeVector,
    RangeVectorElement, ResultColumn, Sample, Table, TableValue, MAX_RANGE_STEPS,
};
use asap_executor::runtime::Limits;
use asap_installed_plan::{InstallError, InstalledPlan};
use asap_storage_engine::Snapshots;

use crate::QueryTimeResults;

use crate::result_cache::ResultCache;
use crate::workers::InstalledQueries;
use crate::CompiledQueries;

/// How the query engine compiles and runs the plan's queries. How many
/// workers run them and which runs are shared is the installed plan's
/// parallelism plan ([`QueryParallelism`](asap_executor::planner::plan::parallelism_plan::QueryParallelism)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryOptions {
    /// The most bytes one query run may hold.
    pub run_memory_limit_bytes: usize,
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
    snapshots: Snapshots,
    /// Held while a plan is installed, so two installs do not both start.
    installing: Mutex<()>,
    installed: OnceLock<InstalledQueries>,
}

impl ExecutorQueryEngine {
    /// An engine with no plan, which will read `snapshots`.
    pub(crate) fn new(options: QueryOptions, snapshots: Snapshots) -> Self {
        Self {
            options,
            snapshots,
            installing: Mutex::new(()),
            installed: OnceLock::new(),
        }
    }

    /// The installed plan's queries and workers; `None` before the install.
    pub(crate) fn installed(&self) -> Option<&InstalledQueries> {
        self.installed.get()
    }

    /// `plan`'s queries compiled, one run per task of its parallelism
    /// plan; refused when the tasks disagree with the DAG, and under
    /// `--no-forward` when the engine cannot run one; nothing started.
    fn compile(&self, plan: &InstalledPlan) -> anyhow::Result<CompiledQueries> {
        let options = &self.options;
        let views = plan.plan.materialized_views()?;
        let limits = Limits {
            max_bytes: options.run_memory_limit_bytes,
        };
        let results = QueryTimeResults::new(
            asap_storage_engine::millis(options.query_time_results_retention_ms),
            options.query_time_results_max_bytes,
        );
        let compiled = CompiledQueries::new(
            &plan.plan,
            &views,
            &plan.parallelism.query,
            limits,
            results,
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
            self.snapshots.clone(),
            &plan.parallelism.query,
        )?)
    }

    /// One query's answer, resolved by [`crate::QueryEngine`] to `source`: not
    /// ready before the install, for another plan, or while its data is
    /// not stored yet. A range whose step is not positive, or with more
    /// than [`MAX_RANGE_STEPS`] steps after its start, is an error. An
    /// instant SQL query is answered as a table whose columns are its
    /// root's output schema, in `SELECT` order ([`table`]), and is an error
    /// (forwarded) when that schema has a column a table cannot hold
    /// (`CompiledQueries::result_columns`); any other instant query as an
    /// instant vector.
    pub(crate) async fn execute(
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
            QueryEval::Instant { time_ms } => match request.language {
                // Its columns first: a query whose answer is no table is
                // not run.
                QueryLanguage::SQL(_) => match workers.result_columns(source) {
                    Ok(columns) => workers
                        .instant(source, &request.query, time_ms)
                        .await
                        .map(|answer| QueryResult::Table(table(&columns, &answer))),
                    Err(error) => Err(error),
                },
                _ => workers
                    .instant(source, &request.query, time_ms)
                    .await
                    .map(|answer| QueryResult::Vector(instant_vector(time_ms, &answer))),
            },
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
    pub(crate) fn check(&self, plan: &InstalledPlan) -> Result<(), InstallError> {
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
    pub(crate) fn install(&self, plan: InstalledPlan) -> Result<(), InstallError> {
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

/// `answer` as a SQL result set: one row per answer row, one cell per
/// column of `columns` in its order (the query's `SELECT` order), whether or
/// not any row carries that label.
fn table(columns: &[ResultColumn], answer: &Answer) -> Table {
    let rows = answer
        .iter()
        .map(|sample| {
            columns
                .iter()
                .map(|column| match column {
                    ResultColumn::Label(name) => {
                        TableValue::String(sample.labels.get(name).cloned().unwrap_or_default())
                    }
                    ResultColumn::Value(_) => TableValue::Float(sample.value),
                })
                .collect()
        })
        .collect();
    let columns = columns
        .iter()
        .map(|(ResultColumn::Label(name) | ResultColumn::Value(name))| name.clone())
        .collect();
    Table { columns, rows }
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
    use std::sync::Arc;

    use crate::test_planning::one_query_plan;
    use asap_installed_plan::PlanId;

    use super::*;

    /// A SQL answer's cells follow the columns' order, not the labels'
    /// names, with the value wherever its column is; a label no row
    /// carries is an empty cell in every row.
    #[test]
    fn a_table_follows_the_column_order() {
        let sample = |labels: &[(&str, &str)], value| crate::ResultSample {
            labels: Arc::new(
                labels
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect(),
            ),
            value,
        };
        let answer: Answer = Arc::new(vec![
            sample(&[("host", "h0"), ("user", "u0")], 3.0),
            sample(&[("user", "u1")], 4.0),
        ]);
        let columns = [
            ResultColumn::Value("count".into()),
            ResultColumn::Label("user".into()),
            ResultColumn::Label("host".into()),
            ResultColumn::Label("zone".into()),
        ];
        let text = |cell: &str| TableValue::String(cell.into());
        assert_eq!(
            table(&columns, &answer),
            Table {
                columns: vec!["count".into(), "user".into(), "host".into(), "zone".into()],
                rows: vec![
                    vec![TableValue::Float(3.0), text("u0"), text("h0"), text("")],
                    vec![TableValue::Float(4.0), text("u1"), text(""), text("")],
                ],
            }
        );
    }

    const QUERY: &str = "sum_over_time(data[10s])";

    /// Nothing is ready before the install, the plan
    /// installs once, a query resolved against another plan is not ready,
    /// and neither is one whose views are not stored yet. Its measurements
    /// are found by its trimmed text.
    #[tokio::test]
    async fn the_query_engine_installs_once_and_reports_not_ready() {
        let options = QueryOptions {
            run_memory_limit_bytes: 1 << 30,
            query_time_results_retention_ms: 60_000,
            query_time_results_max_bytes: 1 << 20,
            result_cache: true,
            result_cache_max_bytes: 1 << 20,
            view_retention_margin_ms: 60_000,
            no_forward: false,
        };
        let engine = ExecutorQueryEngine::new(
            options,
            asap_storage_engine::open(asap_storage_engine::StorageConfig::default()).2,
        );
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
            asap_planner::plan_parallelism(&plan, &asap_planner::ParallelismInputs::default())
                .unwrap();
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

    /// An engine with no plan, with the result cache off.
    fn engine() -> ExecutorQueryEngine {
        let options = QueryOptions {
            run_memory_limit_bytes: 1 << 30,
            query_time_results_retention_ms: 60_000,
            query_time_results_max_bytes: 1 << 20,
            result_cache: false,
            result_cache_max_bytes: 0,
            view_retention_margin_ms: 0,
            no_forward: false,
        };
        ExecutorQueryEngine::new(
            options,
            asap_storage_engine::open(asap_storage_engine::StorageConfig::default()).2,
        )
    }

    /// #509 Example 1 with raw data kept, installed as plan 1 with the
    /// planner's parallelism plan for `inputs`: `sum by (job)
    /// (rate(m[1m]))` and `topk by (job) (10, sum_over_time(m[1m]))`, both
    /// reading one query-time `OneEvaluation` `TimeRange` over the scan of
    /// `m` (with sharing on, task 0, which tasks 1 and 2 wait for).
    fn example1(inputs: &asap_planner::ParallelismInputs) -> InstalledPlan {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../../docs/examples/planner-layering-example1.json"
        );
        let workload = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let plan = crate::test_planning::plan(
            &workload,
            asap_planner::FrontendInput::Promql,
            |capabilities| capabilities.raw_data_retained = true,
        );
        InstalledPlan {
            id: PlanId(1),
            parallelism: asap_planner::plan_parallelism(&plan, inputs).unwrap(),
            plan,
        }
    }

    /// The engine runs the plan's query parallelism, deciding none of it:
    /// the plan's workers and range steps in flight (here set apart by
    /// hand), and the plan's shared tasks: the same DAG installed with the
    /// planner's plan for sharing on and for sharing off shares one node,
    /// then none, with no engine option saying so.
    #[test]
    fn the_engine_executes_the_plans_query_parallelism() {
        let sharing = asap_planner::ParallelismInputs::default();
        let mut installed = example1(&sharing);
        installed.parallelism.query.workers = 3;
        installed.parallelism.query.range_steps_in_flight = 2;
        let shared = installed.parallelism.query.tasks[0].output;
        let sharing_on = engine();
        sharing_on.install(installed).unwrap();
        let queries = sharing_on.installed().unwrap();
        assert_eq!((queries.workers(), queries.range_steps_in_flight()), (3, 2));
        assert_eq!(
            queries.compiled().shared_nodes(),
            &std::collections::BTreeSet::from([shared])
        );

        let off = asap_planner::ParallelismInputs {
            share_one_evaluation_results: false,
            ..sharing
        };
        let sharing_off = engine();
        sharing_off.install(example1(&off)).unwrap();
        let queries = sharing_off.installed().unwrap();
        assert!(queries.compiled().shared_nodes().is_empty());
        assert_eq!((queries.workers(), queries.range_steps_in_flight()), (1, 1));
    }

    /// The engine checks the plan's query tasks against the DAG at install
    /// and refuses a plan they disagree with, saying why: each case is the
    /// planner's plan for Example 1 changed by hand. A plan without the
    /// shared task is not among them: every run then computes the node, as
    /// with sharing off (slower, not wrong).
    #[test]
    fn install_refuses_a_plan_whose_query_tasks_disagree_with_the_dag() {
        let sharing = asap_planner::ParallelismInputs::default();
        type Change = Box<dyn Fn(&mut InstalledPlan)>;
        let cases: Vec<(&str, InstalledPlan, Change, &str)> = vec![
            (
                "a root's nodes missing a node its run computes",
                example1(&sharing),
                Box::new(|plan| {
                    plan.parallelism.query.tasks[1].nodes.pop();
                }),
                "but its run computes",
            ),
            (
                "a root's nodes holding the shared node it reads",
                example1(&sharing),
                Box::new(|plan| {
                    let query = &mut plan.parallelism.query;
                    let shared = query.tasks[0].output;
                    query.tasks[1].nodes.push(shared);
                    query.tasks[1].nodes.sort_unstable();
                }),
                "but its run computes",
            ),
            (
                "a root not waiting for the shared task it reads",
                example1(&sharing),
                Box::new(|plan| plan.parallelism.query.tasks[1].waits_for.clear()),
                "waits for tasks [], but reads the shared outputs of tasks [0]",
            ),
            (
                "a shared task after a task waiting for it",
                example1(&sharing),
                Box::new(|plan| {
                    let tasks = &mut plan.parallelism.query.tasks;
                    let shared = tasks.remove(0);
                    tasks.push(shared);
                    tasks[0].waits_for = vec![2];
                    tasks[1].waits_for = vec![2];
                }),
                "waits for task 2, not before it",
            ),
            (
                "a shared task over a node the plan computes per run",
                example1(&sharing),
                Box::new(|plan| {
                    let shared = plan.parallelism.query.tasks[0].output;
                    let node = plan
                        .plan
                        .dag
                        .nodes
                        .iter_mut()
                        .find(|n| n.id == shared)
                        .unwrap();
                    node.lifetime = asap_executor::planner::stages::Lifetime::None;
                }),
                "but only query-time OneEvaluation nodes are shared",
            ),
            (
                "a root with no task",
                example1(&sharing),
                Box::new(|plan| {
                    plan.parallelism.query.tasks.pop();
                }),
                "runs no query task for root",
            ),
            (
                "a task outputting a node that is neither a root nor shared",
                example1(&sharing),
                Box::new(|plan| plan.parallelism.query.tasks[0].shared = false),
                "neither a query root nor shared",
            ),
            (
                "two tasks with one output",
                example1(&sharing),
                Box::new(|plan| {
                    let tasks = &mut plan.parallelism.query.tasks;
                    tasks.push(tasks[1].clone());
                }),
                "both output node",
            ),
        ];
        let mut wrong = Vec::new();
        for (case, mut installed, change, refusal) in cases {
            change(&mut installed);
            let installing = std::panic::AssertUnwindSafe(|| engine().install(installed));
            match std::panic::catch_unwind(installing) {
                Err(_) => wrong.push(format!("{case}: the install panicked")),
                Ok(Ok(())) => wrong.push(format!("{case}: installed")),
                Ok(Err(error)) if !error.message.contains(refusal) => {
                    wrong.push(format!("{case}: refused for another reason: {error}"))
                }
                Ok(Err(_)) => {}
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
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
