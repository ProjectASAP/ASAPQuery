//! The parallelism viewer ([`parallelism_view`]): each node of an installed
//! plan colored by how its parallelism plan runs it, printed as text, JSON
//! (schema [`SCHEMA`]) or one self-contained HTML page.
//!
//! The parallelism plan is task-level (each task with its node list); the
//! viewer derives each node's marks from it:
//!
//! - **data parallelism**: a node of a `BySeries` task runs as one copy per
//!   partition (`×4 by series`); a query node runs one copy per range step in
//!   flight (by time);
//! - **node parallelism**: the task a node belongs to (a box around its nodes);
//! - **mix**: node parallelism between a lane's tasks, data parallelism
//!   inside some of them;
//! - **merge point**: the views of a task split by series, with the merge
//!   rule ASAPPlanner's [`mergeability`] gives the view's operator;
//! - **reads all ×N**: the `Scan` of a task split by series built when the
//!   window closes: each copy scans every sample of the window, keeps 1/N;
//! - **duplicated**: a node in several tasks, computed or read once per task;
//! - **on the collector**: the nodes of a task the collector builds;
//! - edges: inside a task, `waits` (a task reads another task's output: data
//!   crosses threads with synchronization), `via store` (a query reads a
//!   stored view) and `duplicates` (the same node in several tasks).
//!
//! When a task's states are built is an attribute of the task (its label),
//! not a kind of parallelism.
//!
//! The [`timeline`] places the same tasks on the threads that run them over
//! a few windows of schematic time: which runs overlap, which wait for
//! which, and what passes between threads.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

use asap_types::ir::operator::arguments::Source;
use asap_types::ir::operator::{mergeability, Mergeability, PartitionKey};
use asap_types::ir::{NonASAPOp, Operator};
use asap_types::plan::installable_plan::InstallablePlan;
use asap_types::plan::materialized_view::IngestionRefresh;
use asap_types::plan::parallelism_plan::{BuildTiming, DataParallelism, ParallelismPlan};
use asap_types::plan::physical_asap_dag::{DagInputs, PhysicalASAPDAGNode, PhysicalASAPNodeId};
use serde::{Deserialize, Serialize};

pub mod timeline;

pub use timeline::TimelineView;

/// The JSON schema name and version of [`ParallelismView`].
pub const SCHEMA: &str = "asapdb-parallelism/v1";

/// Each legend entry's label and colors (light, dark), keyed by
/// [`LegendKey`]: the one table the HTML page colors by.
pub const LEGEND_JSON: &str = include_str!("view/legend.json");

const PAGE_TEMPLATE: &str = include_str!("view/page.html");
const VIEWER_JS: &str = include_str!("view/viewer.js");

/// An installed plan as its parallelism plan runs it: one lane per engine,
/// each task with its nodes and their marks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParallelismView {
    /// [`SCHEMA`].
    pub schema: String,
    /// The plan's queries, query `i` answered by root `roots[i]`.
    pub queries: Vec<QueryView>,
    pub ingest: IngestLane,
    pub query: QueryLane,
    /// Every node placed in some task, by id.
    pub nodes: Vec<NodeView>,
    pub edges: Vec<EdgeView>,
    /// The tasks on the threads that run them, over schematic time.
    pub timeline: TimelineView,
}

/// One query of the plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryView {
    /// `q1`, `q2`, … in the plan's order.
    pub name: String,
    pub root: PhysicalASAPNodeId,
    pub text: String,
}

/// The ingest engine's lane.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestLane {
    pub shards: u32,
    pub close_time_workers: u32,
    pub kind: LaneParallelism,
    /// `T0`, `T1`, … in the plan's task order.
    pub tasks: Vec<TaskView>,
}

/// The query engine's lane.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryLane {
    pub workers: u32,
    pub range_steps_in_flight: u32,
    /// The most threads one aggregate of a run uses.
    pub aggregate_threads: u32,
    pub kind: LaneParallelism,
    /// `Q0`, `Q1`, … in the plan's task order.
    pub tasks: Vec<TaskView>,
}

/// Which kinds of parallelism one lane has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaneParallelism {
    /// One task, one copy.
    None,
    /// One task, with data parallelism.
    Data,
    /// Several tasks, none with data parallelism.
    Node,
    /// Several tasks (node parallelism), data parallelism inside some.
    Mix,
}

/// One task: a box around its part of the DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskView {
    /// `T<i>` (ingest) or `Q<i>` (query), `i` its index in the plan.
    pub id: String,
    /// The box label, such as `T0 · data ×4 · as samples arrive`.
    pub label: String,
    pub data_parallelism: DataParallelismView,
    /// When an ingest task's states are built; `None` for a query task.
    pub built: Option<BuiltView>,
    /// An ingest task's refresh window width, such as `5m`.
    pub refresh: Option<String>,
    /// The same in milliseconds; `None` for a query task or a view with no
    /// window.
    pub refresh_ms: Option<u64>,
    /// The nodes it outputs: an ingest task's views, a query task's output.
    pub outputs: Vec<PhysicalASAPNodeId>,
    pub one_window_at_a_time: bool,
    /// The most threads one aggregate of a run of the task uses.
    pub aggregate_threads: u32,
    /// A query task computed once per evaluation time for several queries'
    /// runs (single flight).
    pub shared: bool,
    /// The tasks it waits for, by id.
    pub waits_for: Vec<String>,
    /// Why it runs as it does.
    pub why: String,
    /// Its nodes, leaves first (data flows down): by layer (longest path
    /// down to the task's inputs), lowest first, then by id.
    pub nodes: Vec<PlacementView>,
}

/// Data parallelism inside a task, or of one node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum DataParallelismView {
    /// One copy.
    None,
    /// `copies` copies, copy `i` over the series with `series_id % copies == i`.
    BySeries { copies: u32 },
    /// A range request's steps on different workers, at most
    /// `steps_in_flight` at once (range queries only).
    ByTime { steps_in_flight: u32 },
    /// Built by the source before ingest (the collector): no copy runs in
    /// this engine. JSON `on_collector` (the view format's name).
    #[serde(rename = "on_collector")]
    OnSource,
}

/// When an ingest task's states are built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltView {
    AsSamplesArrive,
    WhenWindowCloses,
    /// Built by the source before ingest. JSON `by_collector` (the view
    /// format's name).
    #[serde(rename = "by_collector")]
    BySource,
}

/// One node in one task, with its marks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementView {
    pub node: PhysicalASAPNodeId,
    /// Longest path down to the task's inputs: 0 for a scan or a node
    /// reading only other tasks' outputs.
    pub layer: u32,
    pub data: DataParallelismView,
    /// A merge point: the merge rule joining the copies' outputs.
    pub merge_point: Option<String>,
    /// A `Scan` of a task split by series built when the window closes:
    /// each of these many copies scans every sample of the window and
    /// keeps its 1/N of the series.
    pub reads_all: Option<u32>,
    /// In several tasks: computed or read once per task.
    pub duplicated: Option<DuplicationView>,
}

/// A node placed in several tasks of one lane.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DuplicationView {
    pub times: u32,
    pub why: String,
}

/// One node of the plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeView {
    pub id: PhysicalASAPNodeId,
    /// The operator kind, such as `SummaryAgg`.
    pub operator: String,
    /// The metric a `Scan` reads; empty otherwise.
    pub metric: String,
    /// The queries it is the root of, such as `q1`.
    pub root_of: Vec<String>,
    /// ASAPPlanner's mergeability of the operator under a by-series
    /// partition, such as `concatenate`.
    pub mergeability_by_series: String,
    /// The same under a by-time partition.
    pub mergeability_by_time: String,
}

/// One end of an edge: a node in a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeEnd {
    pub task: String,
    pub node: PhysicalASAPNodeId,
}

/// Data flowing from one placed node to another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeView {
    pub from: EdgeEnd,
    pub to: EdgeEnd,
    pub kind: EdgeKind,
}

/// How data crosses an edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeKind {
    /// Inside one task, on one thread.
    Within,
    /// Across tasks: the reader waits for the producer (synchronization).
    Waits,
    /// From a view the ingest engine stored to a query run reading it.
    ViaStore,
    /// The same node, computed or read again in another task.
    Duplicates,
}

/// A legend entry: every variant the viewer draws has one, with a color.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegendKey {
    Data(DataParallelism),
    DataByTime,
    DataOnSource,
    Built(BuildTiming),
    Edge(EdgeKind),
    MergePoint,
    ReadsAll,
    Duplicated,
    // The timeline's own marks.
    /// A query's run at one evaluation time.
    QueryRun,
    /// A shared task's run (single flight).
    SharedRun,
    /// A run blocked until another thread's result is ready.
    Waiting,
    /// A range request's steps queued until a step finishes.
    QueuedSteps,
    /// One window at a time: the next window on the same thread.
    NextWindow,
    WindowClose,
    Commit,
    /// A task run's copies side by side.
    Copies,
    /// Threads or copies folded into one lane or bar.
    Folded,
    QueryArrival,
    /// A task's next window, after this one on the same thread.
    NextWindowRun,
}

impl LegendKey {
    /// The key in [`LEGEND_JSON`].
    pub fn name(self) -> &'static str {
        match self {
            LegendKey::Data(DataParallelism::None) => "data_none",
            LegendKey::Data(DataParallelism::BySeries { .. }) => "data_by_series",
            LegendKey::DataByTime => "data_by_time",
            LegendKey::DataOnSource => "data_on_collector",
            LegendKey::Built(BuildTiming::AsSamplesArrive) => "built_as_samples_arrive",
            LegendKey::Built(BuildTiming::WhenWindowCloses) => "built_when_window_closes",
            LegendKey::Built(BuildTiming::BySource) => "built_by_collector",
            LegendKey::Edge(EdgeKind::Within) => "edge_within",
            LegendKey::Edge(EdgeKind::Waits) => "edge_waits",
            LegendKey::Edge(EdgeKind::ViaStore) => "edge_via_store",
            LegendKey::Edge(EdgeKind::Duplicates) => "edge_duplicates",
            LegendKey::MergePoint => "merge_point",
            LegendKey::ReadsAll => "reads_all",
            LegendKey::Duplicated => "duplicated",
            LegendKey::QueryRun => "tl_query_run",
            LegendKey::SharedRun => "tl_shared_run",
            LegendKey::Waiting => "tl_waiting",
            LegendKey::QueuedSteps => "tl_queued_steps",
            LegendKey::NextWindow => "tl_next_window",
            LegendKey::WindowClose => "tl_window_close",
            LegendKey::Commit => "tl_commit",
            LegendKey::Copies => "tl_copies",
            LegendKey::Folded => "tl_folded",
            LegendKey::QueryArrival => "tl_query_arrival",
            LegendKey::NextWindowRun => "tl_next_window_run",
        }
    }
}

/// The view of `plan` run by `parallelism`.
///
/// Example: `quantile_over_time(0.99, lat[1m])` with 4 shards, built as
/// samples arrive: one ingest task `T0 · data ×4 · as samples arrive`, its
/// scan and KLL build `×4 by series`, the KLL view a merge point
/// (`concatenate`); the query task reads the view `via store`.
pub fn parallelism_view(plan: &InstallablePlan, parallelism: &ParallelismPlan) -> ParallelismView {
    let dag = &plan.dag;
    let nodes: HashMap<PhysicalASAPNodeId, &PhysicalASAPDAGNode> =
        dag.nodes.iter().map(|node| (node.id, node)).collect();
    let inputs = DagInputs::new(dag);
    let queries: Vec<QueryView> = dag
        .roots
        .iter()
        .enumerate()
        .map(|(i, &root)| QueryView {
            name: format!("q{}", i + 1),
            root,
            text: plan.query_texts.get(i).cloned().unwrap_or_default(),
        })
        .collect();
    let width: HashMap<PhysicalASAPNodeId, (String, Option<u64>)> = plan
        .ingestion_refresh_groups()
        .unwrap_or_default()
        .iter()
        .flat_map(|group| {
            let width = match group.refresh {
                IngestionRefresh::Periodic(window) => {
                    (duration(window.width_ms), Some(window.width_ms))
                }
                IngestionRefresh::Once(window) => {
                    (duration(window.width_ms()), Some(window.width_ms()))
                }
                IngestionRefresh::NoWindow => ("no window".to_string(), None),
            };
            group
                .views
                .iter()
                .map(move |view| (view.node_id, width.clone()))
        })
        .collect();

    // ── Ingest ──────────────────────────────────────────────────────────
    let ingest = &parallelism.ingest;
    let ingest_holders = holders(ingest.tasks.iter().map(|task| &task.nodes));
    let mut ingest_tasks = Vec::with_capacity(ingest.tasks.len());
    for (index, task) in ingest.tasks.iter().enumerate() {
        let data = match (task.built, task.data_parallelism) {
            (BuildTiming::BySource, _) => DataParallelismView::OnSource,
            (_, DataParallelism::BySeries { copies }) if copies > 1 => {
                DataParallelismView::BySeries { copies }
            }
            (_, DataParallelism::BySeries { .. } | DataParallelism::None) => {
                DataParallelismView::None
            }
        };
        let built = match task.built {
            BuildTiming::AsSamplesArrive => BuiltView::AsSamplesArrive,
            BuildTiming::WhenWindowCloses => BuiltView::WhenWindowCloses,
            BuildTiming::BySource => BuiltView::BySource,
        };
        let member: BTreeSet<PhysicalASAPNodeId> = task.nodes.iter().copied().collect();
        let placements = layered(&task.nodes, &member, &inputs)
            .into_iter()
            .map(|(node, layer)| {
                let is_scan = nodes.get(&node).is_some_and(|n| is_scan(&n.payload));
                // Built when the window closes, each copy scans every
                // sample of the window and keeps 1/N of the series.
                let reads_all = match data {
                    DataParallelismView::BySeries { copies }
                        if is_scan && built == BuiltView::WhenWindowCloses =>
                    {
                        Some(copies)
                    }
                    _ => None,
                };
                let duplicated = duplication(&ingest_holders, node, is_scan, "refresh tasks");
                let merge_point = match data {
                    DataParallelismView::BySeries { .. } if task.views.contains(&node) => {
                        nodes.get(&node).map(|n| {
                            describe(&mergeability(
                                &n.payload,
                                &n.output_schema,
                                PartitionKey::BySeries,
                            ))
                        })
                    }
                    _ => None,
                };
                PlacementView {
                    node,
                    layer,
                    data,
                    merge_point,
                    reads_all,
                    duplicated,
                }
            })
            .collect();
        let (refresh, refresh_ms) = task
            .views
            .first()
            .and_then(|view| width.get(view).cloned())
            .map_or((None, None), |(text, ms)| (Some(text), ms));
        ingest_tasks.push(TaskView {
            id: format!("T{index}"),
            label: format!("T{index} · {} · {}", data_label(data), built_label(built)),
            data_parallelism: data,
            built: Some(built),
            refresh,
            refresh_ms,
            outputs: task.views.clone(),
            one_window_at_a_time: task.one_window_at_a_time,
            aggregate_threads: task.aggregate_threads,
            shared: false,
            waits_for: task.waits_for.iter().map(|t| format!("T{t}")).collect(),
            why: task.reason.clone(),
            nodes: placements,
        });
    }

    // ── Query ───────────────────────────────────────────────────────────
    let query = &parallelism.query;
    let by_time = if query.range_steps_in_flight > 1 {
        DataParallelismView::ByTime {
            steps_in_flight: query.range_steps_in_flight,
        }
    } else {
        DataParallelismView::None
    };
    let query_holders = holders(query.tasks.iter().map(|task| &task.nodes));
    let mut query_tasks = Vec::with_capacity(query.tasks.len());
    for (index, task) in query.tasks.iter().enumerate() {
        let member: BTreeSet<PhysicalASAPNodeId> = task.nodes.iter().copied().collect();
        let placements = layered(&task.nodes, &member, &inputs)
            .into_iter()
            .map(|(node, layer)| {
                let scan = nodes.get(&node).is_some_and(|n| is_scan(&n.payload));
                PlacementView {
                    node,
                    layer,
                    data: by_time,
                    merge_point: None,
                    reads_all: None,
                    duplicated: duplication(&query_holders, node, scan, "query runs"),
                }
            })
            .collect();
        let answers: Vec<&str> = queries
            .iter()
            .filter(|q| q.root == task.output)
            .map(|q| q.name.as_str())
            .collect();
        let (label, why) = if task.shared {
            (
                format!("Q{index} · shared, single flight"),
                format!(
                    "node {} is read by several queries' runs: the first run at an evaluation time computes it, the others wait",
                    task.output
                ),
            )
        } else {
            (
                format!("Q{index} · {}", answers.join(", ")),
                format!("the run of {}", answers.join(", ")),
            )
        };
        query_tasks.push(TaskView {
            id: format!("Q{index}"),
            label,
            data_parallelism: by_time,
            built: None,
            refresh: None,
            refresh_ms: None,
            outputs: vec![task.output],
            one_window_at_a_time: false,
            aggregate_threads: query.aggregate_threads,
            shared: task.shared,
            waits_for: task.waits_for.iter().map(|t| format!("Q{t}")).collect(),
            why,
            nodes: placements,
        });
    }

    let edges = edges(&ingest_tasks, &query_tasks, &inputs);
    let placed: BTreeSet<PhysicalASAPNodeId> = ingest_tasks
        .iter()
        .chain(&query_tasks)
        .flat_map(|task| task.nodes.iter().map(|p| p.node))
        .collect();
    let node_views: Vec<NodeView> = placed
        .into_iter()
        .filter_map(|id| nodes.get(&id))
        .map(|node| NodeView {
            id: node.id,
            operator: node.payload.kind_name().to_string(),
            metric: match &node.payload {
                Operator::NonASAP(NonASAPOp::Scan {
                    source: Source::TimeSeries { metric },
                    ..
                }) => metric.clone(),
                _ => String::new(),
            },
            root_of: queries
                .iter()
                .filter(|q| q.root == node.id)
                .map(|q| q.name.clone())
                .collect(),
            mergeability_by_series: describe(&mergeability(
                &node.payload,
                &node.output_schema,
                PartitionKey::BySeries,
            )),
            mergeability_by_time: describe(&mergeability(
                &node.payload,
                &node.output_schema,
                PartitionKey::ByTime,
            )),
        })
        .collect();

    let ingest = IngestLane {
        shards: ingest.shards,
        close_time_workers: ingest.close_time_workers,
        kind: lane_kind(&ingest_tasks),
        tasks: ingest_tasks,
    };
    let query = QueryLane {
        workers: query.workers,
        range_steps_in_flight: query.range_steps_in_flight,
        aggregate_threads: query.aggregate_threads,
        kind: lane_kind(&query_tasks),
        tasks: query_tasks,
    };
    let timeline = timeline::timeline(&queries, &ingest, &query, &edges, &node_views);
    ParallelismView {
        schema: SCHEMA.to_string(),
        queries,
        ingest,
        query,
        nodes: node_views,
        edges,
        timeline,
    }
}

/// How many of a lane's tasks hold each node.
fn holders<'a>(
    tasks: impl Iterator<Item = &'a Vec<PhysicalASAPNodeId>>,
) -> HashMap<PhysicalASAPNodeId, u32> {
    let mut holders: HashMap<PhysicalASAPNodeId, u32> = HashMap::new();
    for nodes in tasks {
        for node in nodes {
            *holders.entry(*node).or_default() += 1;
        }
    }
    holders
}

/// `node`'s duplication when more than one of the lane's `tasks` hold it.
fn duplication(
    holders: &HashMap<PhysicalASAPNodeId, u32>,
    node: PhysicalASAPNodeId,
    scan: bool,
    tasks: &str,
) -> Option<DuplicationView> {
    let times = holders.get(&node).copied().unwrap_or(1);
    (times > 1).then(|| DuplicationView {
        times,
        why: if scan {
            format!("read by {times} {tasks}")
        } else {
            format!("computed by {times} {tasks}")
        },
    })
}

fn is_scan(operator: &Operator<PhysicalASAPNodeId>) -> bool {
    matches!(operator, Operator::NonASAP(NonASAPOp::Scan { .. }))
}

/// `nodes` with each one's layer (longest path down through `member`),
/// lowest first, then by id.
fn layered(
    nodes: &[PhysicalASAPNodeId],
    member: &BTreeSet<PhysicalASAPNodeId>,
    inputs: &DagInputs,
) -> Vec<(PhysicalASAPNodeId, u32)> {
    fn layer(
        node: PhysicalASAPNodeId,
        member: &BTreeSet<PhysicalASAPNodeId>,
        inputs: &DagInputs,
        memo: &mut HashMap<PhysicalASAPNodeId, u32>,
    ) -> u32 {
        if let Some(&layer_of) = memo.get(&node) {
            return layer_of;
        }
        let below = inputs
            .of(node)
            .iter()
            .filter(|input| member.contains(input))
            .map(|&input| layer(input, member, inputs, memo) + 1)
            .max()
            .unwrap_or(0);
        memo.insert(node, below);
        below
    }
    let mut memo = HashMap::new();
    let mut out: Vec<(PhysicalASAPNodeId, u32)> = nodes
        .iter()
        .map(|&node| (node, layer(node, member, inputs, &mut memo)))
        .collect();
    out.sort_by_key(|&(node, layer)| (layer, node));
    out
}

/// Every edge between placed nodes: an input in the same task (`Within`),
/// another task's output (`Waits`; a stored view read by a query: `ViaStore`),
/// and from a node's first placement in a lane to its others (`Duplicates`).
fn edges(ingest: &[TaskView], query: &[TaskView], inputs: &DagInputs) -> Vec<EdgeView> {
    let end = |task: &TaskView, node| EdgeEnd {
        task: task.id.clone(),
        node,
    };
    // The task outputting each view, and each shared query output.
    let view_task: HashMap<PhysicalASAPNodeId, &TaskView> = ingest
        .iter()
        .flat_map(|task| task.outputs.iter().map(move |&view| (view, task)))
        .collect();
    let shared_task: HashMap<PhysicalASAPNodeId, &TaskView> = query
        .iter()
        .filter(|task| task.shared)
        .map(|task| (task.outputs[0], task))
        .collect();
    let mut edges = Vec::new();
    for (lane, tasks) in [(Lane::Ingest, ingest), (Lane::Query, query)] {
        let mut first: BTreeMap<PhysicalASAPNodeId, &TaskView> = BTreeMap::new();
        for task in tasks {
            let member: BTreeSet<PhysicalASAPNodeId> = task.nodes.iter().map(|p| p.node).collect();
            for placement in &task.nodes {
                let node = placement.node;
                match first.get(&node) {
                    Some(earlier) => edges.push(EdgeView {
                        from: end(earlier, node),
                        to: end(task, node),
                        kind: EdgeKind::Duplicates,
                    }),
                    None => {
                        first.insert(node, task);
                    }
                }
                for &input in inputs.of(node) {
                    let (from, kind) = if member.contains(&input) {
                        (end(task, input), EdgeKind::Within)
                    } else if let Some(producer) = view_task.get(&input) {
                        let kind = match lane {
                            Lane::Ingest => EdgeKind::Waits,
                            Lane::Query => EdgeKind::ViaStore,
                        };
                        (end(producer, input), kind)
                    } else if let Some(producer) =
                        shared_task.get(&input).filter(|_| lane == Lane::Query)
                    {
                        (end(producer, input), EdgeKind::Waits)
                    } else {
                        continue;
                    };
                    edges.push(EdgeView {
                        from,
                        to: end(task, node),
                        kind,
                    });
                }
            }
        }
    }
    edges
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lane {
    Ingest,
    Query,
}

/// Whether `data` runs copies in this engine.
fn has_copies(data: DataParallelismView) -> bool {
    matches!(
        data,
        DataParallelismView::BySeries { .. } | DataParallelismView::ByTime { .. }
    )
}

fn lane_kind(tasks: &[TaskView]) -> LaneParallelism {
    let data = tasks.iter().any(|task| has_copies(task.data_parallelism));
    match (tasks.len() > 1, data) {
        (true, true) => LaneParallelism::Mix,
        (true, false) => LaneParallelism::Node,
        (false, true) => LaneParallelism::Data,
        (false, false) => LaneParallelism::None,
    }
}

/// `mergeability` in a few words: `concatenate`, `merge (Distributive,
/// SummaryMerge)`, `not mergeable (OrderSensitive)`.
fn describe(mergeability: &Mergeability) -> String {
    match mergeability {
        Mergeability::Concatenate => "concatenate".to_string(),
        Mergeability::Merge { class, final_step } => {
            let step = format!("{final_step:?}");
            let step = step.split([' ', '{', '(']).next().unwrap_or_default();
            format!("merge ({class:?}, {step})")
        }
        Mergeability::NotMergeable { reason } => format!("not mergeable ({reason:?})"),
    }
}

fn data_label(data: DataParallelismView) -> String {
    match data {
        DataParallelismView::None => "no data parallelism".to_string(),
        DataParallelismView::BySeries { copies } => format!("data ×{copies}"),
        DataParallelismView::ByTime { steps_in_flight } => {
            format!("range queries only: up to {steps_in_flight} steps in flight")
        }
        DataParallelismView::OnSource => "on the collector".to_string(),
    }
}

fn built_label(built: BuiltView) -> &'static str {
    match built {
        BuiltView::AsSamplesArrive => "as samples arrive",
        BuiltView::WhenWindowCloses => "when the window closes",
        BuiltView::BySource => "by the collector",
    }
}

/// `ms` as the shortest of `1h`, `5m`, `10s`, `250ms`.
fn duration(ms: u64) -> String {
    match ms {
        _ if ms > 0 && ms.is_multiple_of(3_600_000) => format!("{}h", ms / 3_600_000),
        _ if ms > 0 && ms.is_multiple_of(60_000) => format!("{}m", ms / 60_000),
        _ if ms > 0 && ms.is_multiple_of(1_000) => format!("{}s", ms / 1_000),
        _ => format!("{ms}ms"),
    }
}

fn lane_kind_line(kind: LaneParallelism, tasks: &[TaskView]) -> String {
    let with_data = tasks
        .iter()
        .filter(|task| has_copies(task.data_parallelism))
        .count();
    match kind {
        LaneParallelism::None if tasks.is_empty() => "no task".to_string(),
        LaneParallelism::None => "no parallelism: one task, one copy".to_string(),
        LaneParallelism::Data => "data parallelism inside its one task".to_string(),
        LaneParallelism::Node => format!(
            "node parallelism between {} tasks, no data parallelism",
            tasks.len()
        ),
        LaneParallelism::Mix => format!(
            "mix: node parallelism between {} tasks, data parallelism inside {with_data}",
            tasks.len()
        ),
    }
}

impl ParallelismView {
    /// The view as text: per lane its pools and kind, per task its line and
    /// nodes (leaves first), then the edges crossing tasks and the legend.
    pub fn to_text(&self) -> String {
        let operator: HashMap<PhysicalASAPNodeId, &NodeView> =
            self.nodes.iter().map(|node| (node.id, node)).collect();
        let mut out = String::new();
        let w = &mut out;
        writeln!(w, "{}", self.schema).unwrap();
        for query in &self.queries {
            writeln!(w, "{} (root {}): {}", query.name, query.root, query.text).unwrap();
        }
        let ingest = &self.ingest;
        writeln!(
            w,
            "\ningest: shards {}, close-time workers {}",
            ingest.shards, ingest.close_time_workers
        )
        .unwrap();
        writeln!(w, "  {}", lane_kind_line(ingest.kind, &ingest.tasks)).unwrap();
        for task in &ingest.tasks {
            let data = match task.data_parallelism {
                DataParallelismView::BySeries { copies } => format!(
                    "data parallelism ×{copies} by series_id % {copies}, merge: {} at window close",
                    merge_rules(task)
                ),
                _ => "no data parallelism".to_string(),
            };
            let views: Vec<String> = task.outputs.iter().map(ToString::to_string).collect();
            writeln!(
                w,
                "  {} [{} views: {}]: {data}; built: {}; one window at a time: {}; threads per aggregate: up to {}; waits for: {}",
                task.id,
                task.refresh.as_deref().unwrap_or("-"),
                views.join(","),
                task.built.map_or("-", built_label),
                if task.one_window_at_a_time {
                    "yes"
                } else {
                    "no"
                },
                task.aggregate_threads,
                list_or_dash(&task.waits_for),
            )
            .unwrap();
            write_task_body(w, task, &operator);
        }
        let query = &self.query;
        writeln!(
            w,
            "\nquery: workers {}, data parallelism by time: up to {} range steps in flight (range queries only), threads per aggregate: up to {}",
            query.workers, query.range_steps_in_flight, query.aggregate_threads
        )
        .unwrap();
        writeln!(w, "  {}", lane_kind_line(query.kind, &query.tasks)).unwrap();
        for task in &query.tasks {
            writeln!(
                w,
                "  {} output {}: {}; waits for: {}",
                task.id,
                task.outputs[0],
                if task.shared {
                    "shared, single flight"
                } else {
                    "not shared"
                },
                list_or_dash(&task.waits_for),
            )
            .unwrap();
            write_task_body(w, task, &operator);
        }
        writeln!(w, "\nedges between tasks:").unwrap();
        let crossing: Vec<&EdgeView> = self
            .edges
            .iter()
            .filter(|edge| edge.kind != EdgeKind::Within)
            .collect();
        if crossing.is_empty() {
            writeln!(w, "  none").unwrap();
        }
        for edge in crossing {
            let arrow = match edge.kind {
                EdgeKind::Waits => "==waits==>",
                EdgeKind::ViaStore => ": via store :>",
                EdgeKind::Duplicates => "~~dup~~>",
                EdgeKind::Within => "->",
            };
            writeln!(
                w,
                "  {}.{} {arrow} {}.{}",
                edge.from.task, edge.from.node, edge.to.task, edge.to.node
            )
            .unwrap();
        }
        writeln!(
            w,
            "\nlegend: task = node parallelism (one task)   [xN by series] [by time xN] data parallelism   <MERGE merge point\n        [reads all xN] each copy scans every sample of the window, keeps 1/N   [dup xN] in N tasks\n        ==waits==> waits (sync)   : via store :> via store   ~~dup~~> same node in another task"
        )
        .unwrap();
        out
    }

    /// The view as one HTML page that opens offline: the viewer's script,
    /// styles, legend and this view's JSON inline, no external URL.
    pub fn to_html(&self) -> String {
        let json = serde_json::to_string(self).expect("the view serializes");
        // The view last: its text (query texts) is never searched for a
        // placeholder.
        PAGE_TEMPLATE
            .replace("/*VIEWER_JS*/", VIEWER_JS)
            .replace("/*LEGEND_JSON*/", &script_safe(LEGEND_JSON))
            .replace("/*VIEW_JSON*/", &script_safe(&json))
    }
}

/// `json` safe inside a `<script>` element: no `</script>` or `<!--`.
fn script_safe(json: &str) -> String {
    json.replace('<', "\\u003c")
}

/// The merge rules at a split task's views (ASAPPlanner's mergeability by
/// series), distinct, comma-separated.
fn merge_rules(task: &TaskView) -> String {
    let rules: BTreeSet<&str> = task
        .nodes
        .iter()
        .filter_map(|p| p.merge_point.as_deref())
        .collect();
    rules.into_iter().collect::<Vec<_>>().join(", ")
}

fn list_or_dash(items: &[String]) -> String {
    if items.is_empty() {
        "-".to_string()
    } else {
        items.join(",")
    }
}

fn write_task_body(
    w: &mut String,
    task: &TaskView,
    nodes: &HashMap<PhysicalASAPNodeId, &NodeView>,
) {
    writeln!(w, "    why: {}", task.why).unwrap();
    for placement in &task.nodes {
        let node = nodes.get(&placement.node);
        let mut line = format!(
            "    {}{} {}",
            "  ".repeat(placement.layer as usize),
            placement.node,
            node.map_or("?", |n| n.operator.as_str())
        );
        if let Some(node) = node {
            if !node.metric.is_empty() {
                write!(line, " {}", node.metric).unwrap();
            }
        }
        match placement.data {
            DataParallelismView::None => line.push_str("  [serial]"),
            DataParallelismView::BySeries { copies } => {
                write!(line, "  [x{copies} by series]").unwrap()
            }
            DataParallelismView::ByTime { steps_in_flight } => {
                write!(line, "  [by time x{steps_in_flight}]").unwrap()
            }
            DataParallelismView::OnSource => line.push_str("  [on the collector]"),
        }
        if let Some(copies) = placement.reads_all {
            write!(line, " [reads all x{copies}]").unwrap();
        }
        if let Some(duplicated) = &placement.duplicated {
            write!(line, " [dup x{}]", duplicated.times).unwrap();
        }
        if let Some(rule) = &placement.merge_point {
            write!(line, " <MERGE {rule}").unwrap();
        }
        if let Some(node) = node {
            if !node.root_of.is_empty() {
                write!(line, "  ({} root)", node.root_of.join(", ")).unwrap();
            }
        }
        writeln!(w, "{line}").unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every `DataParallelism` and `BuildTiming` variant, the by-time data
    /// parallelism, every edge kind and the two node marks has a legend
    /// entry with a light and a dark color. The exhaustive matches in
    /// [`LegendKey::name`] fail to compile for a new variant until it has a
    /// key; this test fails until the key has colors.
    #[test]
    fn every_variant_and_edge_kind_has_a_legend_color() {
        let legend: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(LEGEND_JSON).unwrap();
        let keys = [
            LegendKey::Data(DataParallelism::None),
            LegendKey::Data(DataParallelism::BySeries { copies: 2 }),
            LegendKey::DataByTime,
            LegendKey::DataOnSource,
            LegendKey::Built(BuildTiming::AsSamplesArrive),
            LegendKey::Built(BuildTiming::WhenWindowCloses),
            LegendKey::Built(BuildTiming::BySource),
            LegendKey::Edge(EdgeKind::Within),
            LegendKey::Edge(EdgeKind::Waits),
            LegendKey::Edge(EdgeKind::ViaStore),
            LegendKey::Edge(EdgeKind::Duplicates),
            LegendKey::MergePoint,
            LegendKey::ReadsAll,
            LegendKey::Duplicated,
            LegendKey::QueryRun,
            LegendKey::SharedRun,
            LegendKey::Waiting,
            LegendKey::QueuedSteps,
            LegendKey::NextWindow,
            LegendKey::WindowClose,
            LegendKey::Commit,
            LegendKey::Copies,
            LegendKey::Folded,
            LegendKey::QueryArrival,
            LegendKey::NextWindowRun,
        ];
        let is_color = |value: Option<&serde_json::Value>| {
            value
                .and_then(serde_json::Value::as_str)
                .is_some_and(|c| c.len() == 7 && c.starts_with('#'))
        };
        let mut names = BTreeSet::new();
        for key in keys {
            let entry = &legend[key.name()];
            assert!(
                entry["label"].as_str().is_some_and(|l| !l.is_empty()),
                "{key:?}"
            );
            assert!(
                is_color(entry.get("light")) && is_color(entry.get("dark")),
                "{key:?}"
            );
            names.insert(key.name().to_string());
        }
        // No stale entry the viewer would never draw.
        let listed: BTreeSet<String> = legend.keys().cloned().collect();
        assert_eq!(listed, names);
    }

    /// Every bar kind, arrow kind and mark the timeline draws has a legend
    /// entry the timeline's legend shows (`"views"` holds `"timeline"`).
    #[test]
    fn every_timeline_bar_arrow_and_mark_has_a_legend_entry() {
        let legend: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(LEGEND_JSON).unwrap();
        let keys = timeline::BarKind::ALL
            .iter()
            .map(|kind| kind.legend())
            .chain(timeline::ArrowKind::ALL.iter().map(|kind| kind.legend()))
            .chain(timeline::NoteKind::ALL.iter().map(|kind| kind.legend()))
            .chain(timeline::MARKS)
            // A bar's fill: the data parallelism of its task.
            .chain([
                LegendKey::Data(DataParallelism::None),
                LegendKey::Data(DataParallelism::BySeries { copies: 2 }),
                LegendKey::DataByTime,
                LegendKey::DataOnSource,
                LegendKey::ReadsAll,
            ]);
        for key in keys {
            let entry = legend
                .get(key.name())
                .unwrap_or_else(|| panic!("{key:?} has no legend entry"));
            let views = entry["views"].as_array().unwrap();
            assert!(
                views.iter().any(|v| v == "timeline"),
                "{key:?} is not in the timeline's legend"
            );
        }
        // Every entry names the views whose legend shows it.
        for (name, entry) in &legend {
            let views = entry["views"].as_array();
            assert!(
                views.is_some_and(
                    |v| !v.is_empty() && v.iter().all(|v| v == "tasks" || v == "timeline")
                ),
                "{name}"
            );
        }
    }

    /// The page names no external script or style: it opens offline.
    #[test]
    fn the_page_template_and_script_name_no_url() {
        for text in [PAGE_TEMPLATE, VIEWER_JS, LEGEND_JSON] {
            assert!(
                !text.contains("http://") && !text.contains("https://"),
                "{text}"
            );
        }
    }
}
