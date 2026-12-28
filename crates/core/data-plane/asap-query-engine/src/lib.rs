//! Query engine: answers a planned query at evaluation time `T` with
//! query runs of its root of the plan's DAG, over the store.
//!
//! What runs once and what is shared is the plan's decision, by each
//! query-time node's `Lifetime`: a `None` node runs in each run that reads
//! it; a `OneEvaluation` node runs once per evaluation time and its
//! consumers share it; an `AcrossEvaluations` node is a materialized view.
//! Which runs there are is the parallelism plan's decision
//! ([`QueryParallelism`], decided by the planner): one task per
//! query root and per shared `OneEvaluation` node. A shared node's task is
//! compiled on its own, and its output at `T` is stored in the query-time
//! results ([`QueryTimeResults`]): every run at `T` that reads it binds it
//! as a materialized view slot. At install the engine checks the tasks
//! against the DAG and refuses a plan they disagree with.
//!
//! Each run is compiled once, with the materialized views it reaches
//! (without passing another view) and the shared nodes below it as view
//! slots, and each `Scan` it reaches outside them as a raw data slot. A
//! query the engine cannot answer returns [`QueryRunError`]; the caller then
//! forwards it to Prometheus (or refuses it).
//!
//! [`ExecutorQueryEngine`] runs the compiled queries ([`CompiledQueries`])
//! on the plan's `query-N` workers ([`InstalledQueries`]).
//!
//! This file is the crate's public API; every module is private.
//! `#[doc(hidden)]` items (test accessors) are left out of `public-api.txt`.

#![warn(unreachable_pub)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use asap_executor::physical_planner::{compile, CompiledPhysicalDAG};
use asap_executor::planner::ir::schema::{Schema, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::ir::{NonASAPOp, Operator};
use asap_executor::planner::plan::installable_plan::InstallablePlan;
use asap_executor::planner::plan::materialized_view::{MaterializedView, STATE_FORMAT_VERSION};
use asap_executor::planner::plan::parallelism_plan::QueryParallelism;
use asap_executor::planner::plan::physical_asap_dag::{
    shareable_at_query_time, DagInputs, PhysicalASAPDAG, PhysicalASAPNodeId, QueryRun,
};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::values::{Batch, Value};
use asap_self_instrumentation::QueryMetrics;
use asap_storage_engine::{RawReads, Snapshots, ViewStore};
use futures::executor::block_on;
use futures::StreamExt;

use crate::reader_intervals::ReaderIntervals;

mod answer;
mod dispatcher;
mod engine;
mod fallback;
mod query_time_results;
mod reader_intervals;
mod request;
mod result;
mod result_cache;
mod sql_window;
#[cfg(test)]
mod test_planning;
mod workers;

pub(crate) use answer::{AnswerSource, EngineQueryResult};
pub(crate) use engine::ExecutorQueryEngine;
// The engine, its options, and how a query it does not answer falls back
// (the query adapters' routes and asapdb-server).
pub use dispatcher::{Fallback, NotAnswered, QueryEngine};
pub use engine::QueryOptions;
// Why the engine did not answer: in `NotAnswered`, which the Prometheus
// routes build from a `QueryRunError`.
pub use answer::QueryEngineError;
// The installed plan's handle and what asapdb-server reads from it: the
// compiled queries' measurements, the query-time results and the result
// cache (`/metrics`), and the snapshot its test accessor returns.
pub use query_time_results::QueryTimeResults;
pub use result_cache::ResultCache;
pub use workers::InstalledQueries;
// The forwarding seam the query adapters implement, and the headers the
// routes set on an answer.
pub use fallback::{
    forward_reason_header_text, FallbackClient, FallbackError, FallbackResponse, EXECUTION_HEADER,
    FORWARD_REASON_HEADER,
};
// Requests and results (the query adapters build and render them).
pub use request::{QueryEval, QueryRequest};
pub use result::{
    Answer, InstantVector, InstantVectorElement, QueryResult, RangeVector, RangeVectorElement,
    ResultSample, Sample, Table, TableValue,
};
// `QueryRequest`'s language, the time bound a request's times stay within
// and the clock a request without a time is evaluated at, re-exported so a
// query adapter needs only this crate.
pub use asap_executor::planner::workload::{QueryLanguage, SqlDialect};
pub use asap_storage_engine::{wall_clock_ms, MAX_TIME_MS};

/// The most steps after its start one range query may have, as Prometheus
/// allows (`(end - start) / step`). The plan never evaluates a longer
/// range: the Prometheus routes refuse it with 400, and
/// `ExecutorQueryEngine::execute` with an error (the ClickHouse route
/// sends it instant queries only today).
pub const MAX_RANGE_STEPS: i64 = 11_000;

/// One series' labels, name to value, `__name__` included, as query results
/// carry them.
pub type LabelSet = std::collections::BTreeMap<String, String>;

/// Why the engine does not answer a query.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum QueryRunError {
    /// The query was resolved against another plan than the one installed.
    #[error("the plan changed since the query was resolved")]
    PlanChanged,
    #[error("the data plane cannot run this query: {0}")]
    Unsupported(String),
    /// Rows the run reads are not stored: a view's window (e.g. the first
    /// window after startup, or one before its retention) or raw samples
    /// already evicted.
    #[error("{0}")]
    MissingRows(String),
    #[error("execution failed: {0}")]
    Execution(String),
}

impl QueryRunError {
    /// Whether the query only lacks data, or was resolved against another
    /// plan (the boundary's `NotReady`), rather than failing to run.
    pub(crate) fn is_not_ready(&self) -> bool {
        matches!(self, Self::MissingRows(_) | Self::PlanChanged)
    }
}

/// One compiled query run: of a query's root, or of a shared node.
struct Run {
    compiled: CompiledPhysicalDAG,
    /// The shared nodes it binds as view slots.
    reads: Vec<PhysicalASAPNodeId>,
}

/// The installed plan's queries, compiled.
pub struct CompiledQueries {
    /// Each planned query (trimmed) the engine cannot run, with why.
    unexecutable: Vec<(String, String)>,
    /// Each planned root: whether its run, and every shared node's run it
    /// reads, compiled.
    runnable: HashMap<PhysicalASAPNodeId, Result<(), String>>,
    /// Each planned query's measurements, by query text (trimmed), sorted.
    metrics: Vec<(String, QueryMetrics)>,
    /// The run of each query root and shared node.
    runs: BTreeMap<PhysicalASAPNodeId, Run>,
    /// The shared nodes: their outputs live in `results`.
    shared: BTreeSet<PhysicalASAPNodeId>,
    results: QueryTimeResults<QueryRunError>,
    limits: Limits,
    /// The query roots and shared nodes whose runs read raw data through a
    /// `Scan` (rather than only materialized views): their outputs at a
    /// time past the watermark are not final.
    reads_raw_data: BTreeSet<PhysicalASAPNodeId>,
    /// Final answers of the query roots by evaluation time; `None`: off.
    result_cache: Option<ResultCache>,
    /// The query roots' repeat intervals, which set how long the views
    /// they read stay decoded.
    reader_intervals: ReaderIntervals,
    /// Each compiled query root's answer columns as a table, or why its
    /// output schema has none ([`table_columns`]).
    result_columns: HashMap<PhysicalASAPNodeId, Result<Arc<[ResultColumn]>, String>>,
}

impl CompiledQueries {
    /// Compiles the run of each task of `parallelism`, the parallelism
    /// plan's query part for `plan`, whose views are `views`: each query
    /// root's, and each shared query-time `OneEvaluation` node's, whose
    /// outputs `results` keeps. Fails when the tasks disagree with the DAG
    /// ([`check_tasks`]).
    pub(crate) fn new(
        plan: &InstallablePlan,
        views: &[MaterializedView],
        parallelism: &QueryParallelism,
        limits: Limits,
        results: QueryTimeResults<QueryRunError>,
        result_cache: Option<ResultCache>,
    ) -> anyhow::Result<Self> {
        let dag = &plan.dag;
        let view_ids: HashSet<PhysicalASAPNodeId> = views.iter().map(|v| v.node_id).collect();
        let runs = check_tasks(dag, &view_ids.iter().copied().collect(), parallelism)?;
        let shared: BTreeSet<PhysicalASAPNodeId> = parallelism
            .tasks
            .iter()
            .filter(|task| task.shared)
            .map(|task| task.output)
            .collect();
        let reads_raw_data = dag
            .roots
            .iter()
            .chain(&shared)
            .copied()
            .filter(|&node| scans_below(dag, node, &view_ids))
            .collect();
        let mut slots: Vec<MaterializedView> = views.to_vec();
        if !shared.is_empty() {
            let plan_id = dag.plan_id();
            for &node in &shared {
                slots.push(query_time_slot(&plan_id, node)?);
            }
        }
        let mut compiled: BTreeMap<PhysicalASAPNodeId, Result<Run, String>> = BTreeMap::new();
        for (task, run) in parallelism.tasks.iter().zip(&runs) {
            let node = task.output;
            // The slots its run reads: the views and the shared outputs of
            // the tasks it waits for (a shared node's own run computes it).
            let read: Vec<MaterializedView> = slots
                .iter()
                .filter(|slot| run.reads.contains(&slot.node_id))
                .cloned()
                .collect();
            let reads = task
                .waits_for
                .iter()
                .map(|&index| parallelism.tasks[index].output)
                .collect();
            let run = compile(dag, &read, &[node as u64])
                .map(|compiled| Run { compiled, reads })
                .map_err(|e| e.to_string());
            compiled.insert(node, run);
        }
        let runnable_roots: HashMap<PhysicalASAPNodeId, Result<(), String>> = dag
            .roots
            .iter()
            .map(|&root| (root, runnable(root, &compiled)))
            .collect();
        let queries = || plan.query_texts.iter().map(|query| query.trim());
        let unexecutable = queries()
            .zip(&dag.roots)
            .filter_map(|(query, root)| {
                let reason = runnable_roots[root].as_ref().err()?;
                Some((query.to_string(), reason.clone()))
            })
            .collect();
        let metrics: BTreeSet<&str> = queries().collect();
        let metrics = metrics
            .into_iter()
            .map(|query| (query.to_string(), QueryMetrics::default()))
            .collect();
        let runs: BTreeMap<PhysicalASAPNodeId, Run> = compiled
            .into_iter()
            .filter_map(|(node, run)| Some((node, run.ok()?)))
            .collect();
        let result_columns = dag
            .roots
            .iter()
            .filter_map(|&root| {
                let schema = runs.get(&root)?.compiled.output_schema(root as u64);
                let columns = schema
                    .map_err(|e| e.to_string())
                    .and_then(|schema| table_columns(&schema));
                Some((root, columns))
            })
            .collect();
        let reader_intervals = ReaderIntervals::new(
            dag.roots
                .iter()
                .map(|&root| {
                    let read = slots_read(dag, views, root);
                    (root, read.iter().map(|view| view.node_id).collect())
                })
                .collect(),
        );
        Ok(Self {
            unexecutable,
            runnable: runnable_roots,
            metrics,
            runs,
            shared,
            results,
            limits,
            reads_raw_data,
            result_cache,
            reader_intervals,
            result_columns,
        })
    }

    /// Notes `root` evaluated at `time_ms` (an instant query's time, a
    /// range query's end), so that each view it reads keeps its decoded
    /// windows until after the next evaluation of the slowest query
    /// reading it ([`ReaderIntervals::note`],
    /// [`asap_storage_engine::WindowCache::set_view_idle`]).
    pub(crate) fn note_evaluation(
        &self,
        root: PhysicalASAPNodeId,
        time_ms: i64,
        views: &ViewStore,
    ) {
        let Some(cache) = views.window_cache() else {
            return;
        };
        self.reader_intervals
            .note(root, time_ms, |view, idle| cache.set_view_idle(view, idle));
    }

    /// The planned queries the engine cannot run, with why.
    pub(crate) fn unexecutable(&self) -> &[(String, String)] {
        &self.unexecutable
    }

    /// The query-time partition of the view store.
    pub fn query_time_results(&self) -> &QueryTimeResults<QueryRunError> {
        &self.results
    }

    /// The query-time `OneEvaluation` nodes several queries' runs share
    /// (outside this crate, read only by tests through asapdb-server's
    /// `EngineHandle::shared_nodes`).
    #[doc(hidden)]
    pub fn shared_nodes(&self) -> &BTreeSet<PhysicalASAPNodeId> {
        &self.shared
    }

    /// Each planned query's measurements, by query text, sorted.
    pub fn metrics(&self) -> &[(String, QueryMetrics)] {
        &self.metrics
    }

    /// Where the planned `query`'s measurements are in [`Self::metrics`].
    pub(crate) fn metrics_index(&self, query: &str) -> Option<usize> {
        let query = query.trim();
        self.metrics
            .binary_search_by(|(planned, _)| planned.as_str().cmp(query))
            .ok()
    }

    /// Planned root `root`, if its run compiled; `PlanChanged` if it is no
    /// root of this plan.
    fn root(&self, root: PhysicalASAPNodeId) -> Result<PhysicalASAPNodeId, QueryRunError> {
        match self.runnable.get(&root) {
            Some(Ok(())) => Ok(root),
            Some(Err(reason)) => Err(QueryRunError::Unsupported(reason.clone())),
            None => Err(QueryRunError::PlanChanged),
        }
    }

    /// The columns of the query planned at `root`'s answer rows as a table
    /// ([`table_columns`]), derived once at install. `Unsupported` (so the
    /// query is forwarded) when its output schema has a column a table
    /// cannot hold.
    pub(crate) fn result_columns(
        &self,
        root: PhysicalASAPNodeId,
    ) -> Result<Arc<[ResultColumn]>, QueryRunError> {
        let root = self.root(root)?;
        match self.result_columns.get(&root) {
            Some(Ok(columns)) => Ok(Arc::clone(columns)),
            Some(Err(reason)) => Err(QueryRunError::Unsupported(reason.clone())),
            None => Err(QueryRunError::PlanChanged),
        }
    }

    /// The result cache's answer at `time_ms` of the query planned at
    /// `root`, if it keeps one that `snapshot`'s views have not revised.
    pub(crate) fn cached(
        &self,
        root: PhysicalASAPNodeId,
        time_ms: i64,
        snapshot: &Snapshot,
    ) -> Option<Answer> {
        let cache = self.result_cache.as_ref()?;
        cache.get(
            self.root(root).ok()?,
            time_ms,
            snapshot.storage_snapshot.views(),
        )
    }

    /// The result cache, when it is on.
    pub fn result_cache(&self) -> Option<&ResultCache> {
        self.result_cache.as_ref()
    }

    /// What evaluations starting now read: the newest of `snapshots`
    /// ([`Snapshots::current`]). The evaluations of one range request
    /// share one, so each raw chunk they read whole is converted once.
    pub(crate) fn snapshot(&self, snapshots: &Snapshots) -> Snapshot {
        Snapshot {
            storage_snapshot: snapshots.current(),
            raw_reads: Arc::default(),
        }
    }

    /// Answers the query planned at `root` at `time_ms` from `snapshot`,
    /// and keeps the answer in the result cache when it is final: the run
    /// succeeded, so every view window it read was stored, and, when the
    /// root reads raw data through a `Scan`, `time_ms` is at or before the
    /// watermark the snapshot was published with (no sample at or before
    /// it is expected any more). A late merge that later revises a window
    /// it read makes the kept answer stale ([`ResultCache::get`]). The
    /// result cache is not read here: callers read it first
    /// ([`Self::cached`]).
    pub(crate) fn evaluate(
        &self,
        root: PhysicalASAPNodeId,
        time_ms: i64,
        snapshot: &Snapshot,
    ) -> Result<Answer, QueryRunError> {
        let root = self.root(root)?;
        let watermark_ms = snapshot.storage_snapshot.watermark_ms();
        let batches = self.output(root, time_ms, snapshot)?;
        let compiled = &self.runs[&root].compiled;
        let schema = compiled
            .output_schema(root as u64)
            .map_err(|e| QueryRunError::Execution(e.to_string()))?;
        let answer = Arc::new(result_samples(&schema, &batches)?);
        if let Some(cache) = &self.result_cache {
            let final_answer = !self.reads_raw_data.contains(&root)
                || watermark_ms.is_some_and(|watermark| time_ms <= watermark);
            if final_answer {
                cache.insert(
                    root,
                    time_ms,
                    answer.clone(),
                    watermark_ms,
                    snapshot.storage_snapshot.views().revision(),
                );
            }
        }
        Ok(answer)
    }

    /// `node`'s output at `time_ms`: from the query-time partition when it
    /// is shared (computed there by the first run that needs it), else
    /// from its own run.
    fn output(
        &self,
        node: PhysicalASAPNodeId,
        time_ms: i64,
        snapshot: &Snapshot,
    ) -> Result<Arc<Vec<Batch>>, QueryRunError> {
        if self.shared.contains(&node) {
            self.results.get_or_compute(
                node,
                time_ms,
                snapshot.storage_snapshot.watermark_ms(),
                self.reads_raw_data.contains(&node),
                snapshot.storage_snapshot.views(),
                || self.run(node, time_ms, snapshot),
            )
        } else {
            self.run(node, time_ms, snapshot).map(Arc::new)
        }
    }

    /// The batches of `node`'s run at `time_ms`, after the shared nodes it
    /// reads.
    fn run(
        &self,
        node: PhysicalASAPNodeId,
        time_ms: i64,
        snapshot: &Snapshot,
    ) -> Result<Vec<Batch>, QueryRunError> {
        let run = &self.runs[&node];
        let mut shared = HashMap::new();
        for &read in &run.reads {
            shared.insert(read, self.output(read, time_ms, snapshot)?);
        }
        let run_store = Arc::new(
            snapshot
                .storage_snapshot
                .for_run(Some(snapshot.raw_reads.clone()), shared),
        );
        run_compiled(&run.compiled, run_store.clone(), time_ms, &self.limits).map_err(|error| {
            match run_store.missing_rows() {
                Some(missing) => QueryRunError::MissingRows(missing),
                None => QueryRunError::Execution(error.to_string()),
            }
        })
    }
}

/// What crosses threads: the compiled queries and the store each run
/// reads.
#[allow(dead_code)]
fn assert_send_sync<T: Send + Sync>() {}
const _: fn() = || {
    assert_send_sync::<CompiledQueries>();
    assert_send_sync::<asap_storage_engine::Snapshot>();
};

/// What evaluations read: the raw data and views published when they
/// started and the watermark then ([`asap_storage_engine::Snapshot`]), and the
/// raw chunks they converted so far. Outside this crate, only tests name
/// it (asapdb-server's `EngineHandle::snapshot`).
#[doc(hidden)]
pub struct Snapshot {
    storage_snapshot: asap_storage_engine::Snapshot,
    raw_reads: Arc<RawReads>,
}

impl Snapshot {
    /// The views as of this snapshot.
    pub(crate) fn views(&self) -> &Arc<ViewStore> {
        self.storage_snapshot.views()
    }

    /// Every stored view's rows: per view, each window's `(start, end]`
    /// and batches, oldest first (for comparing two engines' views).
    #[doc(hidden)]
    pub fn view_rows(&self) -> asap_storage_engine::ViewRowsByView {
        self.storage_snapshot.views().rows()
    }
}

/// Whether `node`'s run, and every shared node's run it reads, compiled.
fn runnable(
    node: PhysicalASAPNodeId,
    compiled: &BTreeMap<PhysicalASAPNodeId, Result<Run, String>>,
) -> Result<(), String> {
    let run = compiled[&node].as_ref().map_err(Clone::clone)?;
    run.reads
        .iter()
        .try_for_each(|&read| runnable(read, compiled))
}

/// Checks `parallelism`'s tasks against `dag`, whose views are `views`,
/// and returns each task's run ([`DagInputs::query_run`]), which its
/// compilation binds the slots of: every query root has a task and every
/// task outputs a root or a shared node; a shared task outputs a query-time
/// `OneEvaluation` node; each task's `nodes` are the nodes its run computes
/// and it waits for exactly the earlier shared tasks whose outputs its run
/// reads. A node no task shares is computed by every run reading it: a
/// slower plan, not a wrong one (sharing off has no shared task).
fn check_tasks(
    dag: &PhysicalASAPDAG,
    views: &BTreeSet<PhysicalASAPNodeId>,
    parallelism: &QueryParallelism,
) -> anyhow::Result<Vec<QueryRun>> {
    let tasks = &parallelism.tasks;
    let nodes: HashMap<PhysicalASAPNodeId, _> = dag.nodes.iter().map(|n| (n.id, n)).collect();
    let shared: BTreeSet<PhysicalASAPNodeId> = tasks
        .iter()
        .filter(|task| task.shared)
        .map(|task| task.output)
        .collect();
    let mut task_of: HashMap<PhysicalASAPNodeId, usize> = HashMap::new();
    for (index, task) in tasks.iter().enumerate() {
        if let Some(other) = task_of.insert(task.output, index) {
            anyhow::bail!(
                "query tasks {other} and {index} both output node {}",
                task.output
            );
        }
    }
    if let Some(root) = dag.roots.iter().find(|root| !task_of.contains_key(root)) {
        anyhow::bail!("the parallelism plan runs no query task for root {root}");
    }
    let inputs = DagInputs::new(dag);
    let mut runs = Vec::with_capacity(tasks.len());
    for (index, task) in tasks.iter().enumerate() {
        let output = task.output;
        let Some(node) = nodes.get(&output) else {
            anyhow::bail!("query task {index} outputs node {output}, not in the plan");
        };
        if !task.shared && !dag.roots.contains(&output) {
            anyhow::bail!(
                "query task {index} outputs node {output}, which is neither a query root nor shared"
            );
        }
        if task.shared && !shareable_at_query_time(node) {
            anyhow::bail!(
                "query task {index} shares node {output} ({:?}, {:?}), but only query-time OneEvaluation nodes are shared",
                node.output_state.timing,
                node.lifetime
            );
        }
        let run = inputs.query_run(output, views, &shared);
        let computed: Vec<PhysicalASAPNodeId> = run.nodes.iter().copied().collect();
        if task.nodes != computed {
            anyhow::bail!(
                "query task {index} (output {output}) has nodes {:?}, but its run computes {computed:?}",
                task.nodes
            );
        }
        let mut reads: Vec<usize> = run
            .reads
            .iter()
            .filter(|id| shared.contains(id))
            .map(|id| task_of[id])
            .collect();
        reads.sort_unstable();
        if task.waits_for != reads {
            anyhow::bail!(
                "query task {index} (output {output}) waits for tasks {:?}, but reads the shared outputs of tasks {reads:?}",
                task.waits_for
            );
        }
        if let Some(later) = reads.iter().find(|&&read| read >= index) {
            anyhow::bail!("query task {index} waits for task {later}, not before it");
        }
        runs.push(run);
    }
    Ok(runs)
}

/// Whether a `Scan` is reachable from `root` without passing a view in
/// `views`: its query run reads raw data.
fn scans_below(
    dag: &PhysicalASAPDAG,
    root: PhysicalASAPNodeId,
    views: &HashSet<PhysicalASAPNodeId>,
) -> bool {
    let nodes: HashMap<PhysicalASAPNodeId, _> = dag.nodes.iter().map(|n| (n.id, n)).collect();
    let mut seen = HashSet::new();
    let mut pending = vec![root];
    while let Some(id) = pending.pop() {
        if views.contains(&id) || !seen.insert(id) {
            continue;
        }
        if matches!(
            nodes[&id].payload,
            Operator::NonASAP(NonASAPOp::Scan { .. })
        ) {
            return true;
        }
        pending.extend(
            dag.edges
                .iter()
                .filter(|e| e.consumer == id)
                .map(|e| e.producer),
        );
    }
    false
}

/// The view slot a shared node is bound as: its whole output at the run's
/// evaluation time, refreshed on first read and kept for that evaluation;
/// a view of plan `plan_id` (`PhysicalASAPDAG::plan_id`) whose state key
/// names only that node.
fn query_time_slot(plan_id: &str, node: PhysicalASAPNodeId) -> anyhow::Result<MaterializedView> {
    Ok(serde_json::from_value(serde_json::json!({
        "node_id": node,
        "refresh": "on_first_read",
        "plan_id": plan_id,
        "view_state_key": {"definition_id": format!("query-time-result-{node}"),
            "state_format_version": STATE_FORMAT_VERSION, "window": null,
            "logical_properties": {"parameters": null}},
        "coverage": {"definition_id": format!("query-time-result-{node}"), "selection": []},
        "inputs": {"materialized_views": []},
        "retention_ms": 0,
    }))?)
}

/// The batches of `compiled`'s one root in a query run at `time_ms`.
fn run_compiled(
    compiled: &CompiledPhysicalDAG,
    store: std::sync::Arc<asap_storage_engine::Snapshot>,
    time_ms: i64,
    limits: &Limits,
) -> Result<Vec<Batch>, asap_executor::Error> {
    let instance = compiled.instantiate(store)?;
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: time_ms,
        },
        limits.clone(),
    )?;
    block_on(async {
        let mut output = instance.execute(compiled.roots(), context)?.remove(0);
        let mut batches = Vec::new();
        while let Some(batch) = output.next().await {
            let batch = batch?;
            if batch.num_rows() > 0 {
                batches.push((*batch).clone());
            }
        }
        Ok(batches)
    })
}

/// The slots `root` reaches without passing another slot (itself
/// included, when it is one): the view slots of its query run.
fn slots_read(
    dag: &PhysicalASAPDAG,
    slots: &[MaterializedView],
    root: PhysicalASAPNodeId,
) -> Vec<MaterializedView> {
    let slot_ids: HashSet<PhysicalASAPNodeId> = slots.iter().map(|v| v.node_id).collect();
    let mut read = HashSet::new();
    let mut seen = HashSet::new();
    let mut pending = vec![root];
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        if slot_ids.contains(&id) {
            read.insert(id);
            continue;
        }
        pending.extend(
            dag.edges
                .iter()
                .filter(|e| e.consumer == id)
                .map(|e| e.producer),
        );
    }
    slots
        .iter()
        .filter(|v| read.contains(&v.node_id))
        .cloned()
        .collect()
}

/// A column of a query's answer rows ([`CompiledQueries::result_columns`]),
/// by its name in the output schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResultColumn {
    /// A text column: each row's label of this name, `''` where the row
    /// has none ([`result_samples`] keeps no empty label).
    Label(String),
    /// The value column.
    Value(String),
}

/// The columns of a query's answer rows as a table, its output schema
/// `schema`'s, in order (a SQL query's `SELECT` order): each text column
/// a label, the value column ([`value_column`]) the value. Every other
/// column (an `Int64` group key, a timestamp, a second number) is refused
/// with why: the answer rows ([`result_samples`]) do not carry it, and a
/// table without it would answer other columns than the query's.
/// Example: `SELECT user, COUNT(value), SUM(value) … GROUP BY user` has
/// the `Float64` sum as its value and an `Int64` count no row carries.
fn table_columns(schema: &Schema) -> Result<Arc<[ResultColumn]>, String> {
    use asap_executor::planner::ir::schema::{DataType, FieldDataType};
    let value_index = value_column(schema).map_err(|error| error.to_string())?;
    let text = FieldDataType::Plain(DataType::Utf8);
    schema
        .fields
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name != PROMQL_SERIES_IDENTITY)
        .map(|(index, field)| {
            if index == value_index {
                Ok(ResultColumn::Value(field.name.clone()))
            } else if field.dtype == text {
                Ok(ResultColumn::Label(field.name.clone()))
            } else {
                Err(format!(
                    "result column `{}` ({:?}) is neither text nor the value column `{}`",
                    field.name, field.dtype, schema.fields[value_index].name
                ))
            }
        })
        .collect()
}

/// The column holding a result row's value: the one `Float64` column, or,
/// with none, the one `Int64` column (a `count` answers in integers, e.g.
/// `count by (region) (... > 1000)`).
fn value_column(schema: &Schema) -> Result<usize, QueryRunError> {
    use asap_executor::planner::ir::schema::{DataType, FieldDataType};
    let columns = |dtype: DataType| -> Vec<usize> {
        schema
            .fields
            .iter()
            .enumerate()
            .filter(|(_, f)| f.dtype == FieldDataType::Plain(dtype.clone()))
            .map(|(index, _)| index)
            .collect()
    };
    match (
        columns(DataType::Float64).as_slice(),
        columns(DataType::Int64).as_slice(),
    ) {
        ([value], _) | ([], [value]) => Ok(*value),
        _ => Err(QueryRunError::Unsupported(
            "result rows: expected one Float64 or, with none, one Int64 value column".into(),
        )),
    }
}

/// PromQL vector samples from a root's result batches: labels from the
/// series identity and every other non-empty text column, the value from
/// the value column ([`value_column`]).
fn result_samples(schema: &Schema, batches: &[Batch]) -> Result<Vec<ResultSample>, QueryRunError> {
    let value_index = value_column(schema)?;
    // Sized exactly: the result cache keeps it, and its gauge counts rows.
    let mut samples = Vec::with_capacity(batches.iter().map(Batch::num_rows).sum());
    for row in batches.iter().flat_map(Batch::to_rows) {
        // An interned input series' shared labels, until another label
        // column (or a series the query built) needs a map of its own.
        let mut shared: Option<Arc<BTreeMap<String, String>>> = None;
        let mut own: Option<BTreeMap<String, String>> = None;
        let mut value = None;
        for (index, (field, cell)) in schema.fields.iter().zip(&row).enumerate() {
            match cell {
                Value::Utf8(text) if field.name == PROMQL_SERIES_IDENTITY => {
                    // An input series' identity is interned; parse only a
                    // series the query built.
                    match asap_storage_engine::by_identity(text) {
                        Some(series) => match own.as_mut() {
                            Some(own) => own.extend(
                                series
                                    .iter()
                                    .map(|(name, value)| (name.clone(), value.clone())),
                            ),
                            None => shared = Some(series.labels().clone()),
                        },
                        None => {
                            let identity =
                                asap_storage_engine::result_labels(text).map_err(|e| {
                                    QueryRunError::Execution(format!("series identity: {e}"))
                                })?;
                            match own.as_mut() {
                                Some(own) => own.extend(
                                    identity
                                        .iter()
                                        .map(|(name, value)| (name.clone(), value.clone())),
                                ),
                                None => shared = Some(identity),
                            }
                        }
                    }
                }
                Value::Utf8(text) if !text.is_empty() => {
                    own.get_or_insert_with(|| {
                        shared.take().map(|s| (*s).clone()).unwrap_or_default()
                    })
                    .insert(field.name.clone(), text.to_string());
                }
                Value::Float64(v) if index == value_index => value = Some(*v),
                Value::Int64(v) if index == value_index => value = Some(*v as f64),
                _ => {}
            }
        }
        let value =
            value.ok_or_else(|| QueryRunError::Execution("a result row without a value".into()))?;
        let labels = match (own, shared) {
            (Some(own), _) => Arc::new(own),
            (None, Some(shared)) => shared,
            (None, None) => Arc::default(),
        };
        samples.push(ResultSample { labels, value });
    }
    Ok(samples)
}

#[cfg(test)]
mod table_columns_tests {
    use super::*;
    use asap_executor::planner::ir::schema::{DataType, Field};

    fn schema(fields: &[(&str, DataType)]) -> Schema {
        Schema::new(
            fields
                .iter()
                .map(|(name, dtype)| Field::plain(*name, dtype.clone(), true))
                .collect(),
        )
    }

    /// A table's columns follow the output schema, aliases and computed
    /// items by their names: `SELECT COUNT(value) * 2 AS doubled, user AS
    /// u` answers `(doubled, u)`, the `Int64` product its value.
    #[test]
    fn table_columns_follow_the_output_schema() {
        let columns = table_columns(&schema(&[
            ("doubled", DataType::Int64),
            ("u", DataType::Utf8),
        ]))
        .unwrap();
        assert_eq!(
            columns.as_ref(),
            [
                ResultColumn::Value("doubled".into()),
                ResultColumn::Label("u".into()),
            ]
        );
    }

    /// A column that is neither text nor the value is refused, not
    /// dropped: `SELECT user, COUNT(value), SUM(value)` has the `Float64`
    /// sum as its value, and its `Int64` count, like an `Int64` group key
    /// or a timestamp, is no cell the answer rows carry.
    #[test]
    fn table_columns_refuse_a_column_the_answer_rows_do_not_carry() {
        let refused = |fields: &[(&str, DataType)]| table_columns(&schema(fields)).unwrap_err();
        assert_eq!(
            refused(&[
                ("user", DataType::Utf8),
                ("count", DataType::Int64),
                ("sum", DataType::Float64),
            ]),
            "result column `count` (Plain(Int64)) is neither text nor the value column `sum`"
        );
        assert!(
            refused(&[("ts", DataType::Timestamp), ("sum", DataType::Float64)]).contains("`ts`")
        );
    }
}
