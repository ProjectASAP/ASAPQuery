//! The parallelism plan of an installed plan ([`plan_parallelism`]): how the
//! ingest engine cuts the plan's refresh groups into tasks (node
//! parallelism), runs each task's nodes as copies over disjoint series
//! (data parallelism by series), and when it builds each task's states; and
//! how the query engine cuts the queries' runs into tasks (a shared
//! query-time node's run of its own, node parallelism) and runs a range
//! query's steps (data parallelism by time).
//!
//! The planner's parallelism phase, after plan selection: the second phase
//! of two-phase optimization (choose the plan, then parallelize it). It runs
//! when a deployment installs a selected plan, for that deployment's
//! threads, after the source phase decided which views a source builds
//! ([`ParallelismInputs::source_views`]).
//!
//! The engines execute the plan and decide none of it. The rules are the
//! ones the ingest engine applied itself before: the thread counts are the
//! server's flags, and no rule reads a cost. Where ASAPPlanner's operator
//! mergeability gives the same answer as those rules, the rule asks it; the
//! other operators keep the rule they had (listed at
//! [`computes_each_series_alone`] and
//! [`carries_state_across_windows`]). Whether a view's windows are computed
//! again when late samples come is not a mergeability question (see
//! `PartitionKey::ByTime`): it is [`needs_consecutive_samples`], by the kind
//! of state the view holds, the rule the ingest engine checks again at
//! install.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::num::NonZeroU32;

use asap_types::ir::operator::arguments::Source;
use asap_types::ir::operator::parallel_execution::{
    carries_state_across_windows, computes_each_series_alone,
};
use asap_types::ir::schema::{needs_consecutive_samples, Schema};
use asap_types::ir::{NonASAPOp, Operator};
use asap_types::plan::installable_plan::InstallablePlan;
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

/// What the parallelism plan is decided for: the deployment's threads, two
/// execution switches, and the views the source builds.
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
    /// The views the source builds before ingest (the roots of the source
    /// phase's sub-DAG, `SourceAssignment::dag`).
    pub source_views: BTreeSet<PhysicalASAPNodeId>,
    /// Query worker threads (`--query-threads`).
    pub query_workers: u32,
    /// Whether a query-time `OneEvaluation` node several queries read is
    /// computed once per evaluation time (off: `--no-shared-results`).
    pub share_one_evaluation_results: bool,
    /// The most views one ingest task computes (`--max-views-per-task`);
    /// `None`: no limit.
    pub max_views_per_task: Option<NonZeroU32>,
}

impl Default for ParallelismInputs {
    /// One thread per pool, every task built when its window closes, no
    /// source views, query-time nodes shared, no limit on a task's views.
    fn default() -> Self {
        Self {
            ingest_shards: 1,
            close_time_workers: 1,
            build_as_samples_arrive: false,
            source_views: BTreeSet::new(),
            query_workers: 1,
            share_one_evaluation_results: true,
            max_views_per_task: None,
        }
    }
}

/// Why no parallelism plan runs the plan: the ingest engine could not
/// execute it (bad input, not an internal error).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ParallelismError(pub String);

/// The parallelism plan of the selected `plan` for `inputs`.
///
/// Example: `quantile_over_time(0.99, lat[1m])` over 16 series, with 4
/// shards, 4 close-time workers and building as samples arrive allowed: one
/// task over view 1 (a per-series KLL over 10 s windows), `BySeries {
/// copies: 4 }`, built as samples arrive, waiting for no task.
///
/// Its two queries' runs, for ProjectASAP/ASAPPlanner#509 Example 1 with raw data kept
/// (`sum by (job) (rate(m[1m]))` and `topk by (job) (10,
/// sum_over_time(m[1m]))`, both reading the `OneEvaluation` `TimeRange`
/// node 1 over the scan of `m`), with 4 query workers: a shared task
/// outputting node 1 (its nodes: the scan of `m` and the range), then one
/// task per root, each waiting for it; 4 range steps in flight.
///
/// Errs for a plan whose views or refresh groups do not derive, for a
/// source view that is not refreshed at ingestion or whose windows do
/// not end on multiples of their width (a source state's window does),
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
    let groups = split_view_readers(groups);
    let groups = split_large_groups(groups, inputs.max_views_per_task);
    let groups = split_source_views(groups, &inputs.source_views)?;
    let task_of: HashMap<PhysicalASAPNodeId, usize> = groups
        .iter()
        .enumerate()
        .flat_map(|(task, (group, _))| group.views.iter().map(move |v| (v.node_id, task)))
        .collect();
    let mut tasks = Vec::with_capacity(groups.len());
    for (group, from_source) in &groups {
        tasks.push(task(&index, group, *from_source, &task_of, inputs));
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

/// The task running `group` (`from_source`: a source view's group).
fn task(
    index: &DagIndex,
    group: &IngestionRefreshGroup,
    from_source: bool,
    task_of: &HashMap<PhysicalASAPNodeId, usize>,
    inputs: &ParallelismInputs,
) -> IngestTask {
    let views: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
    // The views of other tasks it reads. A source view reads none: its
    // inputs are on the source.
    let in_task: HashSet<PhysicalASAPNodeId> = views.iter().copied().collect();
    let read: HashSet<PhysicalASAPNodeId> = group
        .views
        .iter()
        .flat_map(|v| v.inputs.materialized_views.iter().copied())
        .filter(|id| !in_task.contains(id) && !from_source)
        .collect();
    let waits_for: BTreeSet<usize> = read
        .iter()
        .filter_map(|id| task_of.get(id).copied())
        .collect();
    let nodes = index.below(&views, &read);
    let one_window_at_a_time = nodes
        .iter()
        .any(|id| carries_state_across_windows(index.operator(*id)));
    let by_series = !from_source
        && read.is_empty()
        && nodes
            .iter()
            .all(|id| computes_each_series_alone(index.operator(*id), index.schema(*id)));
    let order_sensitive = views
        .iter()
        .any(|id| needs_consecutive_samples(index.schema(*id)));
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
    let (built, data_parallelism, reason) = if from_source {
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
        let (sensitive, others): (Vec<MaterializedView>, Vec<MaterializedView>) = group
            .views
            .into_iter()
            .partition(|view| needs_consecutive_samples(index.schema(view.node_id)));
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

/// `groups` with each group that mixes views reading another group's views
/// with views that read none run as two tasks of the same window: one
/// reader of another group's views would otherwise keep the whole group from
/// being split by series or built as samples arrive. A view reading a reader
/// in its own group is a reader too, so the others never wait for the
/// readers and come first.
fn split_view_readers(groups: Vec<IngestionRefreshGroup>) -> Vec<IngestionRefreshGroup> {
    let mut split = Vec::with_capacity(groups.len());
    for group in groups {
        let in_group: HashSet<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
        let mut readers: HashSet<PhysicalASAPNodeId> = HashSet::new();
        loop {
            let found = readers.len();
            for view in &group.views {
                let mut reads = view.inputs.materialized_views.iter();
                if reads.any(|id| !in_group.contains(id) || readers.contains(id)) {
                    readers.insert(view.node_id);
                }
            }
            if readers.len() == found {
                break;
            }
        }
        let refresh = group.refresh;
        let (reading, others): (Vec<MaterializedView>, Vec<MaterializedView>) = group
            .views
            .into_iter()
            .partition(|view| readers.contains(&view.node_id));
        for views in [others, reading] {
            if !views.is_empty() {
                split.push(IngestionRefreshGroup { refresh, views });
            }
        }
    }
    split
}

/// `groups` with each group of more than `most` views run as several tasks
/// of the same window. A group whose views read each other stays whole.
fn split_large_groups(
    groups: Vec<IngestionRefreshGroup>,
    most: Option<NonZeroU32>,
) -> Vec<IngestionRefreshGroup> {
    let Some(most) = most else {
        return groups;
    };
    let mut split = Vec::with_capacity(groups.len());
    for group in groups {
        let ids: HashSet<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
        let mut reads = group
            .views
            .iter()
            .flat_map(|v| &v.inputs.materialized_views);
        if reads.any(|id| ids.contains(id)) {
            split.push(group);
            continue;
        }
        let refresh = group.refresh;
        split.extend(
            group
                .views
                .chunks(most.get() as usize)
                .map(|views| IngestionRefreshGroup {
                    refresh,
                    views: views.to_vec(),
                }),
        );
    }
    split
}

/// `groups` with each of the source's views (`source_views`) taken out as a task of its
/// own (`true`), before the rest of its group (which may read it). Errs for
/// a source view that is not in a group, or whose windows do not end on
/// multiples of their width (a source state's window does).
fn split_source_views(
    groups: Vec<IngestionRefreshGroup>,
    source_views: &BTreeSet<PhysicalASAPNodeId>,
) -> Result<Vec<(IngestionRefreshGroup, bool)>, ParallelismError> {
    if source_views.is_empty() {
        return Ok(groups.into_iter().map(|group| (group, false)).collect());
    }
    let mut split = Vec::with_capacity(groups.len() + source_views.len());
    let mut found = BTreeSet::new();
    for group in groups {
        let (on_source, here): (Vec<MaterializedView>, Vec<MaterializedView>) = group
            .views
            .into_iter()
            .partition(|view| source_views.contains(&view.node_id));
        for view in on_source {
            if !matches!(group.refresh, IngestionRefresh::Periodic(window) if window.phase_ms == 0)
            {
                return Err(ParallelismError(format!(
                    "source view {}: its windows do not end on multiples of their width",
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
    if let Some(missing) = source_views.iter().find(|id| !found.contains(id)) {
        return Err(ParallelismError(format!(
            "source view {missing} is not a materialized view refreshed at ingestion"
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

/// The parallelism viewer: the parallelism plan as text, JSON or one HTML
/// page.
pub mod view;
