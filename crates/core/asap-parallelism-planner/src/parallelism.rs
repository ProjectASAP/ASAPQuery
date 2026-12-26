//! The parallelism plan of an installed plan ([`plan_parallelism`]): how the
//! ingest engine cuts the plan's refresh groups into tasks (node
//! parallelism), runs each task's nodes as copies over disjoint series
//! (data parallelism by series), and when it builds each task's states; and
//! how the query engine cuts the queries' runs into tasks (a shared
//! query-time node's run of its own, node parallelism) and runs a range
//! query's steps (data parallelism by time).
//!
//! The engines execute the plan and decide none of it. The rules are the
//! ones the ingest engine applied itself before: the thread counts are the
//! server's flags, and no rule reads a cost. Where ASAPPlanner's operator
//! mergeability ([`mergeability`]) gives the same answer as those rules, the
//! rule asks it; the other operators keep the rule they had (listed at
//! [`computes_each_series_alone`],
//! [`carries_state_across_windows`] and
//! [`holds_order_sensitive_state`]).

use std::collections::{BTreeSet, HashMap, HashSet};

use asap_planner::InstallablePlan;
use asap_types::ir::operator::arguments::Source;
use asap_types::ir::operator::parallel_execution::{
    carries_state_across_windows, computes_each_series_alone,
};
use asap_types::ir::operator::{mergeability, Mergeability, NotMergeableReason, PartitionKey};
use asap_types::ir::schema::Schema;
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};
use asap_types::plan::materialized_view::{
    IngestionRefresh, IngestionRefreshGroup, MaterializedView,
};
use asap_types::plan::parallelism_plan::{
    BuildTiming, DataParallelism, IngestParallelism, IngestTask, ParallelismPlan, QueryParallelism,
    QueryTask,
};
use asap_types::plan::physical_asap_dag::{
    shareable_at_query_time, DagInputs, PhysicalASAPDAG, PhysicalASAPDAGNode, PhysicalASAPNodeId,
    QueryRun,
};
use asap_types::plan::time_window::{windows_computed_from, TimeWindow};

/// What the parallelism plan is decided for: the deployment's threads and
/// switches (the server's flags).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParallelismInputs {
    /// Ingest shard threads (`--ingest-threads`).
    pub ingest_shards: u32,
    /// Threads building tasks when their window closes
    /// (`--precompute-threads`).
    pub close_time_workers: u32,
    /// Whether a task may be built as samples arrive
    /// (`--precompute-mode=push`).
    pub build_as_samples_arrive: bool,
    /// The views a collector builds (`--collector-views`).
    pub collector_views: BTreeSet<PhysicalASAPNodeId>,
    /// Query worker threads (`--query-threads`).
    pub query_workers: u32,
    /// Whether a query-time `OneEvaluation` node several queries read is
    /// computed once per evaluation time (off: `--no-shared-results`).
    pub share_one_evaluation_results: bool,
}

impl Default for ParallelismInputs {
    /// One thread per pool, every task built when its window closes, no
    /// collector views, query-time nodes shared: the data plane library's
    /// defaults.
    fn default() -> Self {
        Self {
            ingest_shards: 1,
            close_time_workers: 1,
            build_as_samples_arrive: false,
            collector_views: BTreeSet::new(),
            query_workers: 1,
            share_one_evaluation_results: true,
        }
    }
}

impl ParallelismInputs {
    /// The server's defaults on a host with `cores` cores: a quarter of
    /// the cores (at least 1) for shards, a quarter (1 to 4) for close-time
    /// workers, one query worker per core, building as samples arrive
    /// allowed (`--precompute-mode push`), query-time nodes shared, no
    /// collector views. 16 cores: 4 shards, 4 close-time workers, 16 query
    /// workers.
    pub fn defaults_for_cores(cores: u32) -> Self {
        let cores = cores.max(1);
        Self {
            ingest_shards: (cores / 4).max(1),
            close_time_workers: (cores / 4).clamp(1, 4),
            build_as_samples_arrive: true,
            collector_views: BTreeSet::new(),
            query_workers: cores,
            share_one_evaluation_results: true,
        }
    }
}

/// Why no parallelism plan runs the plan: the ingest engine could not
/// execute it (bad input, not an internal error).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ParallelismError(pub String);

/// The parallelism plan of `plan` for `inputs`.
///
/// Example: `quantile_over_time(0.99, lat[1m])` over 16 series, with 4
/// shards, 4 close-time workers and building as samples arrive allowed: one
/// task over view 1 (a per-series KLL over 10 s windows), `BySeries {
/// copies: 4 }`, built as samples arrive, waiting for no task.
///
/// Its two queries' runs, for #509 Example 1 with raw data kept
/// (`sum by (job) (rate(m[1m]))` and `topk by (job) (10,
/// sum_over_time(m[1m]))`, both reading the `OneEvaluation` `TimeRange`
/// node 1 over the scan of `m`), with 4 query workers: a shared task
/// outputting node 1 (its nodes: the scan of `m` and the range), then one
/// task per root, each waiting for it; 4 range steps in flight.
///
/// Errs for a plan whose views or refresh groups do not derive, for a
/// collector view that is not refreshed at ingestion or whose windows do
/// not end on multiples of their width (a collector state's window does),
/// and, with sharing on, for a node other than a query-time `OneEvaluation`
/// one that several queries' runs would compute.
pub fn plan_parallelism(
    plan: &InstallablePlan,
    inputs: &ParallelismInputs,
) -> Result<ParallelismPlan, ParallelismError> {
    let error = |e: &dyn std::fmt::Display| ParallelismError(e.to_string());
    let dag = &plan.dag;
    let groups = plan.ingestion_refresh_groups().map_err(|e| error(&e))?;
    let index = DagIndex::new(dag);
    let groups = split_order_sensitive_views(&index, groups);
    let groups = split_collector_views(groups, &inputs.collector_views)?;
    let task_of: HashMap<PhysicalASAPNodeId, usize> = groups
        .iter()
        .enumerate()
        .flat_map(|(task, (group, _))| group.views.iter().map(move |v| (v.node_id, task)))
        .collect();
    let mut tasks = Vec::with_capacity(groups.len());
    for (group, from_collector) in &groups {
        tasks.push(task(&index, group, *from_collector, &task_of, inputs));
    }
    let views: BTreeSet<PhysicalASAPNodeId> = plan
        .materialized_views()
        .map_err(|e| error(&e))?
        .iter()
        .map(|view| view.node_id)
        .collect();
    Ok(ParallelismPlan {
        ingest: IngestParallelism {
            shards: inputs.ingest_shards,
            close_time_workers: inputs.close_time_workers,
            tasks,
        },
        query: query_parallelism(&index, &views, inputs)?,
    })
}

/// How the query engine runs `dag`'s queries, whose materialized views are
/// `views`: the workers, as many range steps in flight, and one task per
/// query root and per shared node ([`shared_nodes`]), the shared ones first,
/// each after the shared tasks it reads.
fn query_parallelism(
    index: &DagIndex,
    views: &BTreeSet<PhysicalASAPNodeId>,
    inputs: &ParallelismInputs,
) -> Result<QueryParallelism, ParallelismError> {
    let dag = index.dag;
    let shared = if inputs.share_one_evaluation_results {
        shared_nodes(index, views)?
    } else {
        BTreeSet::new()
    };
    let runs: HashMap<PhysicalASAPNodeId, QueryRun> = shared
        .iter()
        .chain(&dag.roots)
        .map(|&output| (output, index.inputs.query_run(output, views, &shared)))
        .collect();
    // The shared outputs, each after the shared outputs its run reads.
    fn after_reads(
        output: PhysicalASAPNodeId,
        shared: &BTreeSet<PhysicalASAPNodeId>,
        runs: &HashMap<PhysicalASAPNodeId, QueryRun>,
        order: &mut Vec<PhysicalASAPNodeId>,
    ) {
        if order.contains(&output) {
            return;
        }
        for read in runs[&output].reads.iter().filter(|id| shared.contains(id)) {
            after_reads(*read, shared, runs, order);
        }
        order.push(output);
    }
    let mut order = Vec::with_capacity(shared.len() + dag.roots.len());
    for &output in &shared {
        after_reads(output, &shared, &runs, &mut order);
    }
    for &root in &dag.roots {
        if !order.contains(&root) {
            order.push(root);
        }
    }
    let tasks = order
        .iter()
        .map(|output| {
            let run = &runs[output];
            QueryTask {
                output: *output,
                nodes: run.nodes.iter().copied().collect(),
                shared: shared.contains(output),
                waits_for: order
                    .iter()
                    .enumerate()
                    .filter(|(_, id)| shared.contains(id) && run.reads.contains(id))
                    .map(|(index, _)| index)
                    .collect(),
            }
        })
        .collect();
    Ok(QueryParallelism {
        workers: inputs.query_workers,
        range_steps_in_flight: inputs.query_workers,
        tasks,
    })
}

/// The query-time `OneEvaluation` nodes that more than one query's run
/// reaches: each is cut out of the runs above it into a run of its own,
/// the topmost first, until no node is computed in two runs. A node other
/// than a query-time `OneEvaluation` one that two runs would compute is an
/// error: the plan does not share it. A `Scan` is a read, not a
/// computation, and is never cut.
fn shared_nodes(
    index: &DagIndex,
    views: &BTreeSet<PhysicalASAPNodeId>,
) -> Result<BTreeSet<PhysicalASAPNodeId>, ParallelismError> {
    let dag = index.dag;
    let is_scan = |id: PhysicalASAPNodeId| {
        matches!(
            index.operator(id),
            Operator::NonASAP(NonASAPOp::Scan { .. })
        )
    };
    let mut cut: BTreeSet<PhysicalASAPNodeId> = BTreeSet::new();
    loop {
        // How many runs compute each node.
        let run_roots: BTreeSet<PhysicalASAPNodeId> =
            dag.roots.iter().chain(&cut).copied().collect();
        let mut runs_of: HashMap<PhysicalASAPNodeId, usize> = HashMap::new();
        for &run_root in &run_roots {
            for id in index.inputs.query_run(run_root, views, &cut).nodes {
                *runs_of.entry(id).or_default() += 1;
            }
        }
        let several: HashSet<PhysicalASAPNodeId> = runs_of
            .into_iter()
            .filter(|&(id, runs)| runs > 1 && !is_scan(id))
            .map(|(id, _)| id)
            .collect();
        if several.is_empty() {
            return Ok(cut);
        }
        // The topmost: no input path from another of them reaches them.
        let below: HashSet<PhysicalASAPNodeId> = several
            .iter()
            .flat_map(|id| index.inputs.of(*id).iter().copied())
            .collect();
        for &id in several.iter().filter(|id| !below.contains(id)) {
            let node = index.nodes[&id];
            if !shareable_at_query_time(node) {
                return Err(ParallelismError(format!(
                    "node {id} ({:?}, {:?}) would be computed in several queries' runs, but the plan shares only query-time OneEvaluation nodes",
                    node.output_state.timing, node.lifetime
                )));
            }
            cut.insert(id);
        }
    }
}

/// The task running `group` (`from_collector`: a collector view's group).
fn task(
    index: &DagIndex,
    group: &IngestionRefreshGroup,
    from_collector: bool,
    task_of: &HashMap<PhysicalASAPNodeId, usize>,
    inputs: &ParallelismInputs,
) -> IngestTask {
    let views: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
    // The views of other tasks it reads. A collector view reads none: its
    // inputs are on the collector.
    let in_task: HashSet<PhysicalASAPNodeId> = views.iter().copied().collect();
    let read: HashSet<PhysicalASAPNodeId> = group
        .views
        .iter()
        .flat_map(|v| v.inputs.materialized_views.iter().copied())
        .filter(|id| !in_task.contains(id) && !from_collector)
        .collect();
    let waits_for: BTreeSet<usize> = read
        .iter()
        .filter_map(|id| task_of.get(id).copied())
        .collect();
    let nodes = index.below(&views, &read);
    let one_window_at_a_time = nodes
        .iter()
        .any(|id| carries_state_across_windows(index.operator(*id)));
    let by_series = !from_collector
        && read.is_empty()
        && nodes
            .iter()
            .all(|id| computes_each_series_alone(index.operator(*id), index.schema(*id)));
    let order_sensitive = views
        .iter()
        .any(|id| holds_order_sensitive_state(index.operator(*id), index.schema(*id)));
    // Why the task is not built as samples arrive, first reason first.
    let not_as_samples_arrive = match () {
        _ if !read.is_empty() => Some("reads other views"),
        _ if !by_series => Some("a node combines series"),
        _ if one_window_at_a_time => Some("one window at a time"),
        _ if order_sensitive => Some("order-sensitive, computed again on late data"),
        _ if !scans_exactly_its_window(index, group) => {
            Some("a Scan reads outside the window, or none reads a metric")
        }
        _ => None,
    };
    let (built, data_parallelism, reason) = if from_collector {
        (
            BuildTiming::BySource,
            DataParallelism::None,
            "built by the collector".to_string(),
        )
    } else {
        let copies = |copies| match by_series {
            true => DataParallelism::BySeries { copies },
            false => DataParallelism::None,
        };
        match (inputs.build_as_samples_arrive, not_as_samples_arrive) {
            (true, None) => (
                BuildTiming::AsSamplesArrive,
                copies(inputs.ingest_shards),
                "every node computes each series alone and every Scan reads exactly the window"
                    .to_string(),
            ),
            (true, Some(why)) => (
                BuildTiming::WhenWindowCloses,
                copies(inputs.close_time_workers),
                format!("not a candidate to build as samples arrive: {why}"),
            ),
            (false, _) => (
                BuildTiming::WhenWindowCloses,
                copies(inputs.close_time_workers),
                "building as samples arrive is off".to_string(),
            ),
        }
    };
    IngestTask {
        views,
        nodes: nodes.into_iter().collect(),
        data_parallelism,
        built,
        waits_for: waits_for.into_iter().collect(),
        one_window_at_a_time,
        reason,
    }
}

/// Whether every window `group`'s views are computed from is exactly the
/// group's refresh window, and some `Scan` below them reads a metric: a run
/// built as samples arrive gets exactly the window's samples, and some.
/// The ingest engine checks the same with a dry run at install and refuses
/// a plan it disagrees with.
fn scans_exactly_its_window(index: &DagIndex, group: &IngestionRefreshGroup) -> bool {
    let IngestionRefresh::Periodic(refresh) = group.refresh else {
        return false;
    };
    let window = TimeWindow {
        ends_before_evaluation_ms: 0,
        length_ms: refresh.width_ms,
    };
    let views: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
    let scans_a_metric = index.below(&views, &HashSet::new()).iter().any(|id| {
        matches!(
            index.operator(*id),
            Operator::NonASAP(NonASAPOp::Scan {
                source: Source::TimeSeries { .. },
                ..
            })
        )
    });
    scans_a_metric
        && views.iter().all(|&view| {
            windows_computed_from(index.dag, view)
                .is_some_and(|windows| windows.iter().all(|w| *w == window))
        })
}

/// Whether a view computed by `operator`, of output `schema`, holds a state
/// whose value depends on the order of its samples: its windows are
/// computed again from raw samples when late ones come. For a summary
/// state's build or wider window, ASAPPlanner's mergeability by time
/// (`NotMergeable { OrderSensitive }`: a counter or instant-rate state).
/// For every other operator, [`asap_types::ir::schema::holds_order_sensitive_state`] of its
/// output schema, as before, where mergeability differs: it calls a
/// `Filter`, `TimeRange` or `TimeShift` over such states, or a rollup
/// `SummaryMerge` of them, not order-sensitive, and a plain per-series
/// `rate` or `changes` `Aggregate` order-sensitive.
fn holds_order_sensitive_state(operator: &Operator<PhysicalASAPNodeId>, schema: &Schema) -> bool {
    match operator {
        Operator::ASAP(
            ASAPOp::SummaryAgg { .. }
            | ASAPOp::SummaryTumblingWindowChain { .. }
            | ASAPOp::SummaryMergeWindows { .. },
        ) => matches!(
            mergeability(operator, schema, PartitionKey::ByTime),
            Mergeability::NotMergeable {
                reason: NotMergeableReason::OrderSensitive
            }
        ),
        _ => asap_types::ir::schema::holds_order_sensitive_state(schema),
    }
}

/// `groups` with each group that mixes order-sensitive views with others
/// run as two tasks of the same window: the order-sensitive views, whose
/// windows are computed again from raw samples kept for them, and the
/// others, which can then be built as samples arrive and keep no raw
/// samples. The part read by the other comes first; a group whose two
/// parts read each other stays whole.
fn split_order_sensitive_views(
    index: &DagIndex,
    groups: Vec<IngestionRefreshGroup>,
) -> Vec<IngestionRefreshGroup> {
    let mut split = Vec::with_capacity(groups.len());
    for group in groups {
        if group.views.len() < 2 {
            split.push(group);
            continue;
        }
        let ids: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
        let (sensitive, others): (Vec<MaterializedView>, Vec<MaterializedView>) =
            group.views.into_iter().partition(|view| {
                holds_order_sensitive_state(
                    index.operator(view.node_id),
                    index.schema(view.node_id),
                )
            });
        let reads_from = |readers: &[MaterializedView], read: &[MaterializedView]| {
            readers.iter().any(|reader| {
                reader
                    .inputs
                    .materialized_views
                    .iter()
                    .any(|id| read.iter().any(|view| view.node_id == *id))
            })
        };
        let part = |views: Vec<MaterializedView>| IngestionRefreshGroup {
            refresh: group.refresh,
            views,
        };
        let sensitive_reads_others = reads_from(&sensitive, &others);
        let others_read_sensitive = reads_from(&others, &sensitive);
        if sensitive.is_empty() || others.is_empty() {
            split.push(part(sensitive.into_iter().chain(others).collect()));
        } else if sensitive_reads_others && others_read_sensitive {
            // Each part reads the other: kept whole, in the plan's order.
            let mut views: Vec<MaterializedView> = sensitive.into_iter().chain(others).collect();
            views.sort_by_key(|view| ids.iter().position(|id| *id == view.node_id));
            split.push(part(views));
        } else if others_read_sensitive {
            split.push(part(sensitive));
            split.push(part(others));
        } else {
            split.push(part(others));
            split.push(part(sensitive));
        }
    }
    split
}

/// `groups` with each of `collector`'s views taken out as a task of its
/// own (`true`), before the rest of its group (which may read it). Errs for
/// a collector view that is not in a group, or whose windows do not end on
/// multiples of their width (a collector state's window does).
fn split_collector_views(
    groups: Vec<IngestionRefreshGroup>,
    collector: &BTreeSet<PhysicalASAPNodeId>,
) -> Result<Vec<(IngestionRefreshGroup, bool)>, ParallelismError> {
    if collector.is_empty() {
        return Ok(groups.into_iter().map(|group| (group, false)).collect());
    }
    let mut split = Vec::with_capacity(groups.len() + collector.len());
    let mut found = BTreeSet::new();
    for group in groups {
        let (on_collector, here): (Vec<MaterializedView>, Vec<MaterializedView>) = group
            .views
            .into_iter()
            .partition(|view| collector.contains(&view.node_id));
        for view in on_collector {
            if !matches!(group.refresh, IngestionRefresh::Periodic(window) if window.phase_ms == 0)
            {
                return Err(ParallelismError(format!(
                    "collector view {}: its windows do not end on multiples of their width",
                    view.node_id
                )));
            }
            found.insert(view.node_id);
            let views = vec![view];
            split.push((
                IngestionRefreshGroup {
                    refresh: group.refresh,
                    views,
                },
                true,
            ));
        }
        if !here.is_empty() {
            split.push((
                IngestionRefreshGroup {
                    refresh: group.refresh,
                    views: here,
                },
                false,
            ));
        }
    }
    if let Some(missing) = collector.iter().find(|id| !found.contains(id)) {
        return Err(ParallelismError(format!(
            "collector view {missing} is not a materialized view refreshed at ingestion"
        )));
    }
    Ok(split)
}

/// The DAG's nodes by id and each node's inputs.
struct DagIndex<'a> {
    dag: &'a PhysicalASAPDAG,
    nodes: HashMap<PhysicalASAPNodeId, &'a PhysicalASAPDAGNode>,
    inputs: DagInputs,
}

impl<'a> DagIndex<'a> {
    fn new(dag: &'a PhysicalASAPDAG) -> Self {
        Self {
            dag,
            nodes: dag.nodes.iter().map(|n| (n.id, n)).collect(),
            inputs: DagInputs::new(dag),
        }
    }

    fn operator(&self, id: PhysicalASAPNodeId) -> &'a Operator<PhysicalASAPNodeId> {
        &self.nodes[&id].payload
    }

    fn schema(&self, id: PhysicalASAPNodeId) -> &'a Schema {
        &self.nodes[&id].output_schema
    }

    /// The nodes reachable down from `from`, not passing a node of
    /// `stop_at` (other than `from` itself).
    fn below(
        &self,
        from: &[PhysicalASAPNodeId],
        stop_at: &HashSet<PhysicalASAPNodeId>,
    ) -> BTreeSet<PhysicalASAPNodeId> {
        let mut seen = BTreeSet::new();
        let mut pending: Vec<PhysicalASAPNodeId> = from.to_vec();
        let starts: HashSet<PhysicalASAPNodeId> = from.iter().copied().collect();
        while let Some(id) = pending.pop() {
            if (stop_at.contains(&id) && !starts.contains(&id)) || !seen.insert(id) {
                continue;
            }
            pending.extend_from_slice(self.inputs.of(id));
        }
        seen
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{plan_workload, DeploymentInputs};

    /// The server's default pools on 1, 2, 4, 16 and 64 cores: (shards,
    /// close-time workers, query workers). The only source of the
    /// server's defaults, so pinned here.
    #[test]
    fn defaults_for_cores_are_the_servers_pool_sizes() {
        for (cores, pools) in [
            (1, (1, 1, 1)),
            (2, (1, 1, 2)),
            (4, (1, 1, 4)),
            (16, (4, 4, 16)),
            (64, (16, 4, 64)),
        ] {
            let inputs = ParallelismInputs::defaults_for_cores(cores);
            assert_eq!(
                (
                    inputs.ingest_shards,
                    inputs.close_time_workers,
                    inputs.query_workers
                ),
                pools,
                "{cores} cores"
            );
            assert!(inputs.build_as_samples_arrive && inputs.share_one_evaluation_results);
            assert!(inputs.collector_views.is_empty());
        }
    }

    /// The plan of PromQL `queries`, each evaluated every 10 s, over
    /// `metrics` (`*_total` counters, the others gauges) of 16 series
    /// sampled every second, for a deployment that keeps no raw data.
    fn plan(queries: &[&str], metrics: &[&str]) -> InstallablePlan {
        let sources: serde_json::Map<String, serde_json::Value> = metrics
            .iter()
            .map(|metric| {
                let kind = if metric.ends_with("_total") {
                    "counter"
                } else {
                    "gauge"
                };
                let source = serde_json::json!({"series_count": 16, "sample_interval": 1000,
                    "metric_type": kind, "column_signs": {"value": "non_negative"}});
                (metric.to_string(), source)
            })
            .collect();
        let queries: Vec<serde_json::Value> = queries
            .iter()
            .map(|query| {
                serde_json::json!({
                    "query": query,
                    "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                    "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                        "accuracy_scope": "whole_result"}},
                    "predictability": {"predictable": {"known_at": null}},
                })
            })
            .collect();
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": "promql", "repeating_queries": queries},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 16.0 * metrics.len() as f64}},
              "sources": sources},
        }))
        .unwrap();
        let mut inputs = DeploymentInputs::default();
        inputs.deployment_capabilities.raw_data_retained = false;
        plan_workload(&workload, &inputs).unwrap().0
    }

    /// 4 shards and 4 close-time workers, building as samples arrive
    /// allowed.
    fn four_threads() -> ParallelismInputs {
        ParallelismInputs {
            ingest_shards: 4,
            close_time_workers: 4,
            build_as_samples_arrive: true,
            collector_views: BTreeSet::new(),
            query_workers: 4,
            share_one_evaluation_results: true,
        }
    }

    /// #509 Example 1 with raw data kept: `sum by (job) (rate(m[1m]))` and
    /// `topk by (job) (10, sum_over_time(m[1m]))`, both reading one
    /// query-time `OneEvaluation` `TimeRange` over the scan of `m`.
    fn example1() -> InstallablePlan {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docs/examples/planner-layering-example1.json"
        );
        let workload = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut inputs = DeploymentInputs::default();
        inputs.deployment_capabilities.raw_data_retained = true;
        plan_workload(&workload, &inputs).unwrap().0
    }

    /// Two queries reading one query-time `OneEvaluation` node: it is a
    /// shared task of its own, first; each root's task leaves it out of its
    /// nodes and waits for it. The workers and range steps in flight are
    /// the query workers.
    #[test]
    fn a_node_two_queries_read_is_a_shared_task_they_wait_for() {
        let plan = example1();
        let query = plan_parallelism(&plan, &four_threads()).unwrap().query;
        assert_eq!((query.workers, query.range_steps_in_flight), (4, 4));
        let [shared, first, second] = query.tasks.as_slice() else {
            panic!("{query:?}");
        };
        assert!(
            shared.shared && !first.shared && !second.shared,
            "{query:?}"
        );
        assert_eq!([first.output, second.output], plan.dag.roots.as_slice());
        let node = plan
            .dag
            .nodes
            .iter()
            .find(|node| node.id == shared.output)
            .unwrap();
        assert!(shareable_at_query_time(node));
        assert!(shared.nodes.contains(&shared.output));
        for root in [first, second] {
            assert_eq!(root.waits_for, [0]);
            assert!(!root.nodes.contains(&shared.output), "{root:?}");
            assert!(root.nodes.contains(&root.output), "{root:?}");
        }
        // No node but a `Scan` is computed by two tasks.
        for id in &shared.nodes {
            let scan = matches!(
                plan.dag.nodes.iter().find(|n| n.id == *id).unwrap().payload,
                Operator::NonASAP(NonASAPOp::Scan { .. })
            );
            assert!(scan || !first.nodes.contains(id), "node {id}");
        }
    }

    /// Sharing off: no shared task, each root's run computes the node both
    /// read, and no task waits.
    #[test]
    fn with_sharing_off_every_run_computes_the_nodes_it_reads() {
        let plan = example1();
        let inputs = ParallelismInputs {
            share_one_evaluation_results: false,
            ..four_threads()
        };
        let query = plan_parallelism(&plan, &inputs).unwrap().query;
        assert_eq!(query.tasks.len(), plan.dag.roots.len());
        let shared = plan_parallelism(&plan, &four_threads())
            .unwrap()
            .query
            .tasks[0]
            .output;
        for task in &query.tasks {
            assert!(!task.shared && task.waits_for.is_empty(), "{task:?}");
            assert!(task.nodes.contains(&shared), "{task:?}");
        }
    }

    /// A node two queries' runs would compute that the plan computes per
    /// run (`Lifetime::None`) contradicts the plan: refused with sharing
    /// on, computed twice with it off.
    #[test]
    fn a_node_two_runs_compute_that_the_plan_does_not_share_is_refused() {
        let mut plan = example1();
        let shared = plan_parallelism(&plan, &four_threads())
            .unwrap()
            .query
            .tasks[0]
            .output;
        let node = plan.dag.nodes.iter_mut().find(|n| n.id == shared).unwrap();
        node.lifetime = asap_types::stages::Lifetime::None;
        let error = plan_parallelism(&plan, &four_threads()).unwrap_err();
        assert!(
            error
                .0
                .starts_with(&format!("node {shared} (QueryTime, None)"))
                && error
                    .0
                    .contains("shares only query-time OneEvaluation nodes"),
            "{error}"
        );
        let off = ParallelismInputs {
            share_one_evaluation_results: false,
            ..four_threads()
        };
        assert!(plan_parallelism(&plan, &off).is_ok());
    }

    /// A query over views only: its one task computes the nodes above the
    /// views and reads the views, which are in no task's nodes.
    #[test]
    fn a_query_task_stops_at_the_views() {
        let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
        let views: BTreeSet<PhysicalASAPNodeId> = plan
            .materialized_views()
            .unwrap()
            .iter()
            .map(|view| view.node_id)
            .collect();
        let query = plan_parallelism(&plan, &four_threads()).unwrap().query;
        let [task] = query.tasks.as_slice() else {
            panic!("{query:?}");
        };
        assert!(!task.shared && task.waits_for.is_empty());
        assert!(
            task.nodes.iter().all(|node| !views.contains(node)),
            "{task:?}"
        );
        assert!(!task.nodes.is_empty());
    }

    /// A per-series quantile sketch: every node computes each series alone,
    /// so its one task is split by series, one copy per shard, and built as
    /// samples arrive; with building as samples arrive off, one copy per
    /// close-time worker, built when the window closes.
    #[test]
    fn a_per_series_task_is_split_by_series_and_built_as_samples_arrive() {
        let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
        let parallelism = plan_parallelism(&plan, &four_threads()).unwrap().ingest;
        assert_eq!((parallelism.shards, parallelism.close_time_workers), (4, 4));
        let [task] = parallelism.tasks.as_slice() else {
            panic!("{parallelism:?}");
        };
        assert_eq!(
            task.data_parallelism,
            DataParallelism::BySeries { copies: 4 }
        );
        assert_eq!(task.built, BuildTiming::AsSamplesArrive);
        assert!(task.waits_for.is_empty() && !task.one_window_at_a_time);
        assert!(task.nodes.len() > task.views.len(), "{task:?}");

        let off = ParallelismInputs {
            ingest_shards: 2,
            close_time_workers: 3,
            build_as_samples_arrive: false,
            ..four_threads()
        };
        let task = &plan_parallelism(&plan, &off).unwrap().ingest.tasks[0];
        assert_eq!(
            task.data_parallelism,
            DataParallelism::BySeries { copies: 3 }
        );
        assert_eq!(task.built, BuildTiming::WhenWindowCloses);
    }

    /// A long quantile over a chain of windows: each wider level reads the
    /// narrower level's views, so it waits for that task, runs as one copy,
    /// and (a `SummaryMergeWindows`, not classified) one window at a time.
    #[test]
    fn a_task_reading_another_waits_for_it_and_is_not_split() {
        let plan = plan(&["quantile_over_time(0.99, lat[1h])"], &["lat"]);
        let tasks = plan_parallelism(&plan, &four_threads())
            .unwrap()
            .ingest
            .tasks;
        assert!(tasks.len() > 1, "{tasks:?}");
        assert_eq!(tasks[0].built, BuildTiming::AsSamplesArrive);
        for (index, task) in tasks.iter().enumerate().skip(1) {
            assert_eq!(task.waits_for, [index - 1], "{task:?}");
            assert_eq!(task.data_parallelism, DataParallelism::None);
            assert_eq!(task.built, BuildTiming::WhenWindowCloses);
            assert!(task.one_window_at_a_time);
            assert_eq!(
                task.reason,
                "not a candidate to build as samples arrive: reads other views"
            );
            // Its nodes stop at the views it reads.
            assert!(task
                .nodes
                .iter()
                .all(|node| !tasks[index - 1].views.contains(node)));
        }
    }

    /// A counter's rate and a plain sum planned in one refresh group: the
    /// order-sensitive rate is cut into a task of its own, built when the
    /// window closes, so the sum can be built as samples arrive.
    #[test]
    fn an_order_sensitive_view_is_cut_into_a_task_of_its_own() {
        let plan = plan(
            &["sum_over_time(data[30s])", "rate(data_total[30s])"],
            &["data", "data_total"],
        );
        assert_eq!(plan.ingestion_refresh_groups().unwrap().len(), 1);
        let tasks = plan_parallelism(&plan, &four_threads())
            .unwrap()
            .ingest
            .tasks;
        let built: Vec<BuildTiming> = tasks.iter().map(|task| task.built).collect();
        assert_eq!(
            built,
            [BuildTiming::AsSamplesArrive, BuildTiming::WhenWindowCloses]
        );
        assert_eq!(
            tasks[1].reason,
            "not a candidate to build as samples arrive: order-sensitive, computed again on late data"
        );
        assert_eq!(
            tasks[1].data_parallelism,
            DataParallelism::BySeries { copies: 4 }
        );
    }

    /// A collector view is a task of its own, built by the collector, as
    /// one copy; a collector view the plan does not refresh at ingestion
    /// is refused.
    #[test]
    fn a_collector_view_is_a_task_built_by_the_collector() {
        let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
        let view = plan.materialized_views().unwrap()[0].node_id;
        let inputs = ParallelismInputs {
            collector_views: BTreeSet::from([view]),
            ..four_threads()
        };
        let tasks = plan_parallelism(&plan, &inputs).unwrap().ingest.tasks;
        assert_eq!(tasks[0].views, [view]);
        assert_eq!(tasks[0].built, BuildTiming::BySource);
        assert_eq!(tasks[0].data_parallelism, DataParallelism::None);

        let inputs = ParallelismInputs {
            collector_views: BTreeSet::from([10_000]),
            ..four_threads()
        };
        assert_eq!(
            plan_parallelism(&plan, &inputs),
            Err(ParallelismError(
                "collector view 10000 is not a materialized view refreshed at ingestion".into()
            ))
        );
    }

    /// Mergeability by series gives the same answer as the rule it
    /// replaces for a summary build: per entity it concatenates.
    #[test]
    fn a_per_entity_build_concatenates_by_series() {
        let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
        let node = plan
            .dag
            .nodes
            .iter()
            .find(|node| {
                matches!(
                    node.payload,
                    Operator::ASAP(
                        ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }
                    )
                )
            })
            .unwrap();
        assert!(computes_each_series_alone(
            &node.payload,
            &node.output_schema
        ));
        assert!(!holds_order_sensitive_state(
            &node.payload,
            &node.output_schema
        ));
    }
}
