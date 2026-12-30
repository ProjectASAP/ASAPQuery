//! Ingestion: stores raw samples and refreshes the plan's materialized
//! views at ingestion time, by refresh group, one ingestion run per
//! refresh window.
//!
//! The plan lists its views refreshed at ingestion by refresh group
//! (`InstallablePlan::ingestion_refresh_groups`): the views whose windows
//! have one width `W` and end at one phase `p` modulo `W`. A group's window
//! `(e - W, e]` (`e ≡ p mod W`) closes when the watermark (the newest
//! sample time minus the allowed lateness, or a producer's barrier) reaches
//! `e`; the engine then runs the group's views in one ingestion run over
//! that window and appends each view's rows to the store. A window with no
//! sample is refreshed too, so its rows are stored as empty, not missing.
//!
//! The first window a group sees may have started before the data plane
//! did, so it is never refreshed and queries that read it are not
//! answered, unless the producer declares where its stream starts
//! (`stream_start_ms`): nothing arrives before it, so the window holding it
//! is complete and is the group's first.
//! When the watermark jumps past a view's retention, the windows that would
//! already be dropped are skipped.
//!
//! A group refreshed once over an absolute window `(start, end]`
//! (`IngestionRefresh::Once`: a fixed range, such as `m[w] @ T` or a SQL
//! range between two constant bounds) has that one window. It is refreshed
//! when the watermark reaches `end`, and its rows are kept until the plan is
//! removed. Late samples have it computed again from the raw samples until
//! the watermark is the retention margin past `end`; after that they are
//! dropped, as the raw samples are. It is complete only if no sample of it
//! can have arrived before the data plane did: a plan whose window starts
//! before the declared stream start is refused at install; without a
//! declared start, the window is refreshed only when the group's first
//! sample is at or before `start`.
//! Until it is refreshed, its queries are not ready.
//!
//! When no sample arrives, the watermark also follows the idle watermark:
//! event time taken to advance with the wall clock from the newest sample,
//! so the last windows of a stream that stopped close without a barrier.
//!
//! Raw samples are kept while a window still to be closed reads them, or
//! for as long as the plan's raw-data retention says (the Planner's
//! `raw_data_retention()`, plus the retention margin).
//!
//! A sample in a closed window still within its views' retention is merged
//! into the committed window. For an order-sensitive group, the window is
//! computed again from raw samples kept compressed for that retention.
//!
//! A view a collector builds ([`CollectorViewOptions`]) is a refresh group
//! of its own that no run computes: its windows close through the newest
//! one a collector request staged states of, when that request ends, and
//! its rows are the states the collector sent for it
//! ([`crate::collector`]). Its `Scan`s keep no raw
//! samples unless another reader needs them, and a group reading it closes
//! a window only once that view's window has closed.
//!
//! [`Ingestion`] (the ingest coordinator) keeps the watermark and closes
//! windows, and the ingest shards store the samples ([`Routing`]); each
//! closed window is refreshed by [`Precompute`] (the precompute pool) over
//! the raw data as it was when the window closed, so the samples it reads
//! are those a serial engine would read.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use asap_executor::physical_planner::{compile, CompiledPhysicalDAG};
use asap_executor::planner::ir::operator::parallel_execution::{
    carries_state_across_windows, computes_each_series_alone,
};
use asap_executor::planner::ir::schema::needs_consecutive_samples;
use asap_executor::planner::plan::materialized_view::{
    IngestionRefresh, IngestionRefreshGroup, MaterializedView, MaterializedViewRefresh,
    ViewRetention,
};
use asap_executor::planner::plan::parallelism_plan::{BuildTiming, DataParallelism, IngestTask};
use asap_executor::planner::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::values::SchemaRef;
use asap_executor::Batch;
use asap_self_instrumentation::RawReadCounts;
use asap_storage_engine::{
    kept_ms, millis, window_end, PanesToCompress, RawData, RawSample, RawShards, SeriesPartition,
    Snapshot, ViewStore, MAX_TIME_MS,
};
use futures::executor::block_on;

use crate::collector::CollectorViewOptions;

/// How ingestion treats sample times.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestionOptions {
    /// A window closes when the newest routed sample is this far past its end.
    pub allowed_lateness_ms: u64,
    /// Samples further ahead of the wall clock than this are dropped.
    pub max_future_ms: u64,
    /// Where the producer's stream starts: every raw sample at or after it
    /// reaches the data plane, so a group's first window that starts at or
    /// after it is complete and is refreshed. `None`: the first window may
    /// have started before the data plane did, so it is never refreshed.
    pub stream_start_ms: Option<i64>,
    /// How much longer than its `retention_ms` a view's rows, and a
    /// metric's raw samples (its raw-data retention), are kept. The plan's retention
    /// counts back from the newest evaluation, but ingestion runs ahead of
    /// the queries it answers: a query at `T` reads windows ending up to
    /// `retention_ms` before `T` while newer windows have already been
    /// refreshed. With this margin a query up to `view_retention_margin_ms`
    /// behind the newest refreshed window is still answered.
    pub view_retention_margin_ms: u64,
    /// The metrics whose raw samples are stored.
    pub raw_metrics: RawMetrics,
}

/// Which metrics' raw samples the data plane stores.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum RawMetrics {
    /// Every metric a `Scan` of the plan reads: no collector builds a view.
    #[default]
    AllScanned,
    /// The metrics the collector-views file marks `backend_reads_raw`; the
    /// other metrics reach the data plane only as collector states. The
    /// plan is refused when a node the data plane runs scans a metric not
    /// listed, as its windows would be built from no samples.
    Listed(BTreeSet<String>),
}

impl RawMetrics {
    /// The metrics `file` marks read raw.
    pub fn of_views_file(file: &asap_collector_contract::views_file::CollectorViewsFile) -> Self {
        Self::Listed(
            file.backend_reads_raw
                .iter()
                .filter(|(_, read_raw)| **read_raw)
                .map(|(metric, _)| metric.clone())
                .collect(),
        )
    }
}

impl Default for IngestionOptions {
    fn default() -> Self {
        Self {
            allowed_lateness_ms: 15_000,
            max_future_ms: 5 * 60_000,
            stream_start_ms: None,
            view_retention_margin_ms: 60_000,
            raw_metrics: RawMetrics::AllScanned,
        }
    }
}

/// Counters of what happened to samples and to each group's refresh
/// windows. A late sample is counted once per group window it is routed to.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct IngestionStats {
    /// Samples stored as raw data.
    pub samples_accepted: u64,
    /// Samples at a time their series already has a sample: the same
    /// sample sent again (a retry), or another value at that time. The
    /// first is kept, as Prometheus does; these are dropped.
    pub samples_duplicate: u64,
    /// Samples with nowhere to go: older than every window still to be
    /// refreshed and their metric's raw-data retention, and in no
    /// committed window still within its views' retention; or routed to a
    /// committed window whose merge changed nothing or failed.
    pub samples_dropped_late: u64,
    /// Samples more than `max_future_ms` ahead of the wall clock.
    pub samples_dropped_future: u64,
    /// Samples of a metric no `Scan` reads.
    pub samples_unrouted: u64,
    /// Samples merged into a window already committed (late, within its
    /// views' retention), counted once per group window they changed.
    pub samples_merged_late: u64,
    /// Ingestion runs that refreshed a group's window and stored its rows.
    pub windows_refreshed: u64,
    /// Ingestion runs that failed; their window is not stored.
    pub windows_failed: u64,
    /// First windows not refreshed because they may have started before the
    /// data plane did.
    pub windows_skipped_first: u64,
    /// Windows not refreshed because they would already be dropped.
    pub windows_skipped_expired: u64,
    /// Windows closed by wall-clock time while no sample arrived, ahead of
    /// the samples and barriers.
    pub windows_closed_by_wall_clock: u64,
    /// Windows not refreshed because every view of the group already
    /// stores them (loaded from the view files at startup).
    pub windows_already_stored: u64,
}

/// Why a plan cannot be ingested.
#[derive(Debug, thiserror::Error)]
pub(crate) enum IngestionError {
    #[error("{0}")]
    Unsupported(String),
    #[error("refresh group of views {views:?}: {error}")]
    Compile {
        views: Vec<PhysicalASAPNodeId>,
        error: asap_executor::Error,
    },
}

/// Raw-data panes are never wider than this, so eviction frees memory at
/// least this often.
const MAX_PANE_WIDTH_MS: i64 = 60_000;

/// How much longer than the allowed lateness past a window's end the idle
/// watermark waits before closing it ([`Ingestion::idle_watermark_at`]): for
/// samples sent before the stream went idle that are still in flight.
const IN_FLIGHT_SAMPLES_WAIT_MS: i64 = 1_000;

/// A refresh group's window `(end_ms - W, end_ms]` that the watermark has
/// passed, to refresh; `group` indexes the plan's ingestion refresh groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ClosedWindow {
    pub group: usize,
    pub end_ms: i64,
}

/// The newest window a collector view's group staged states for, and when
/// they arrived: its windows close through `newest_end_ms`, and on the
/// clock from `at` while no state arrives.
#[derive(Debug, Clone, Copy)]
struct CollectorArrival {
    newest_end_ms: i64,
    at: ClockReading,
}

/// One refresh group, compiled once: what its ingestion runs execute.
struct RefreshGroupRun {
    /// The group's views, with `retention_ms` extended by
    /// `view_retention_margin_ms`: how long the store keeps their rows.
    views: Vec<MaterializedView>,
    compiled: CompiledPhysicalDAG,
    width_ms: i64,
    phase_ms: i64,
    /// The views of other groups its runs read.
    reads: Vec<PhysicalASAPNodeId>,
    /// For each of its views, the groups that read it.
    readers: Vec<Vec<usize>>,
    /// Its windows are computed again, not merged, when late samples come
    /// ([`needs_consecutive_samples`]).
    recomputes: bool,
    /// Its runs scan raw samples, not only other groups' views.
    scans_raw: bool,
}

/// The one window of a group refreshed once (`IngestionRefresh::Once`).
#[derive(Debug, Clone, Copy)]
struct OnceWindow {
    start_ms: i64,
    end_ms: i64,
    /// It started before the group's first sample, so it is never refreshed.
    skipped: bool,
}

impl OnceWindow {
    /// The end after which the window, closed, still takes late samples: its
    /// start until the watermark is `margin_ms` past its end, then its end.
    /// Its rows are kept for the plan's life, but they are answers, not
    /// states to merge into: a late sample needs its raw samples again, and
    /// those cannot be kept as long.
    fn kept_after_ms(&self, watermark_ms: Option<i64>, margin_ms: i64) -> i64 {
        let past = watermark_ms.is_some_and(|w| w.saturating_sub(self.end_ms) >= margin_ms);
        if self.skipped || past {
            self.end_ms
        } else {
            self.start_ms
        }
    }
}

/// One refresh group's windows.
struct RefreshGroup {
    width_ms: i64,
    phase_ms: i64,
    /// `Some` when it is refreshed once: it closes this window and no other.
    once: Option<OnceWindow>,
    /// Its windows are computed again from the raw samples when late
    /// samples come, so it keeps them for its views' retention.
    recomputes: bool,
    /// The metrics its runs scan: their raw samples it needs kept.
    metrics: BTreeSet<String>,
    /// The groups whose views its runs read.
    reads: Vec<usize>,
    /// The metrics whose first sample starts it: those its runs scan and
    /// those scanned below the views it reads. A wider level of a window
    /// chain (`SummaryMergeWindows`) scans nothing; it starts with the
    /// chain it is built from.
    started_by: BTreeSet<String>,
    /// The longest retention of its views.
    retention_ms: i64,
    /// End of the newest window closed or skipped; `None` before the
    /// first sample of a metric it scans (a collector view's group: before
    /// its first state).
    refreshed_through: Option<i64>,
    /// A collector view's group: its windows close as states arrive.
    collector: bool,
    /// A collector view's group: its newest staged window and when its
    /// states arrived.
    collector_arrived: Option<CollectorArrival>,
    /// A collector view's group: the end its windows close through on the
    /// clock ([`Ingestion::advance_idle`]); it never goes back.
    collector_idle_through: Option<i64>,
    /// It reads a collector view's group, directly or through other
    /// groups: its windows close only once those groups closed them.
    reads_collector: bool,
    /// A collector view's group, or one reading it: the end of the window
    /// before its first, once it started.
    collector_start: Option<i64>,
}

impl RefreshGroupRun {
    /// The end of the group's window holding `timestamp_ms`.
    fn window_end(&self, timestamp_ms: i64) -> i64 {
        window_end(timestamp_ms - self.phase_ms, self.width_ms) + self.phase_ms
    }
}

impl RefreshGroup {
    /// The end of the group's window holding `timestamp_ms`.
    fn window_end(&self, timestamp_ms: i64) -> i64 {
        window_end(timestamp_ms - self.phase_ms, self.width_ms) + self.phase_ms
    }

    /// Whether it is refreshed once and has closed or skipped its window:
    /// it closes no other.
    fn finished(&self) -> bool {
        self.refreshed_through
            .is_some_and(|through| self.once.is_some_and(|once| through >= once.end_ms))
    }
}

pub(crate) struct Ingestion {
    groups: Vec<RefreshGroup>,
    /// Every metric a `Scan` reads; samples of others are not stored.
    scanned_metrics: Arc<BTreeSet<String>>,
    /// Raw-data pane width: the gcd of every group's window width and
    /// phase (and of `MAX_PANE_WIDTH_MS`), so panes tile every window.
    pane_width_ms: i64,
    /// For each metric whose raw data the plan's queries read back (the
    /// Planner's `raw_data_retention()`), how far back its samples are kept,
    /// plus the retention margin (`None`: every sample).
    raw_data_retention_ms: HashMap<String, Option<i64>>,
    options: IngestionOptions,
    newest_sample_ms: Option<i64>,
    /// The newest wall-clock time an ingest ran at: the watermark never
    /// passes it, so a series stamped ahead of the others cannot close
    /// windows early.
    newest_clock_ms: Option<i64>,
    /// The newest event-time barrier a producer declared.
    barrier_ms: Option<i64>,
    /// When the newest flush that ran a sample was sent: a sample last
    /// arrived at or before it.
    arrived: Option<ClockReading>,
    /// The newest idle watermark ([`Self::advance_idle`]).
    idle_watermark_ms: Option<i64>,
    /// Groups whose windows the ingest shards build by push: they read no
    /// raw data, so they keep none.
    push_groups: Vec<bool>,
    /// How long after a collector view's window end, with no state
    /// arriving, it closes on the clock
    /// ([`CollectorViewOptions::close_wait_ms`]).
    collector_close_wait_ms: i64,
    pub stats: IngestionStats,
}

impl Ingestion {
    /// Compiles one ingestion run per task of the parallelism plan
    /// (`tasks`: `dag`'s refresh `groups` as run), for the [`Precompute`]
    /// returned with the ingestion; a task built by the collector is
    /// compiled only for its output schema. Refuses views refreshed on
    /// first read, which the data plane does not refresh yet, groups
    /// without a bounded window, and tasks that do not run exactly the
    /// refresh groups' views.
    pub(crate) fn new(
        dag: &PhysicalASAPDAG,
        views: &[MaterializedView],
        groups: Vec<IngestionRefreshGroup>,
        tasks: &[IngestTask],
        options: IngestionOptions,
        limits: Limits,
        collector: &CollectorViewOptions,
    ) -> Result<(Self, Precompute), IngestionError> {
        if let Some(view) = views
            .iter()
            .find(|v| v.refresh() == MaterializedViewRefresh::OnFirstRead)
        {
            return Err(IngestionError::Unsupported(format!(
                "materialized view {} is refreshed on first read, which the data plane does not do yet",
                view.node_id
            )));
        }
        let by_collector: BTreeSet<PhysicalASAPNodeId> = tasks
            .iter()
            .filter(|task| task.built == BuildTiming::BySource)
            .flat_map(|task| task.views.iter().copied())
            .collect();
        if by_collector != collector.views {
            return Err(IngestionError::Unsupported(format!(
                "the parallelism plan has the collector build views {by_collector:?}, the collector views are {:?}",
                collector.views
            )));
        }
        let index = DagIndex::new(dag);
        let groups = refresh_groups_of_tasks(groups, tasks)?;
        let task_of: HashMap<PhysicalASAPNodeId, usize> = tasks
            .iter()
            .enumerate()
            .flat_map(|(index, task)| task.views.iter().map(move |&view| (view, index)))
            .collect();
        let mut runs = Vec::new();
        let mut clocks = Vec::new();
        let mut graph = RefreshTaskGraph::default();
        for (group, task) in groups.into_iter().zip(tasks) {
            let built_by_source = task.built == BuildTiming::BySource;
            let ids: Vec<PhysicalASAPNodeId> = group.views.iter().map(|v| v.node_id).collect();
            // A plan is refused with this message prefix and `why`.
            let refused = |why: String| {
                IngestionError::Unsupported(format!(
                    "the parallelism plan's task {} (views {ids:?}) {why}",
                    clocks.len()
                ))
            };
            // A group refreshed once over `(start, end]` is the window
            // ending at `end` on the grid of its width.
            let (width_ms, phase_ms, once) = match group.refresh {
                IngestionRefresh::Periodic(window) => {
                    (millis(window.width_ms), millis(window.phase_ms), None)
                }
                IngestionRefresh::Once(window) => {
                    if let Some(stream_start) =
                        options.stream_start_ms.filter(|&s| window.start_ms < s)
                    {
                        return Err(IngestionError::Unsupported(format!(
                            "views {ids:?} are refreshed once over ({}, {}], which starts \
                             before the stream ({stream_start}): its earlier samples never \
                             reach the data plane",
                            window.start_ms, window.end_ms
                        )));
                    }
                    let width_ms = millis(window.width_ms());
                    if width_ms == 0 {
                        return Err(refused("is refreshed once over an empty window".into()));
                    }
                    let once = OnceWindow {
                        start_ms: window.start_ms,
                        end_ms: window.end_ms,
                        skipped: false,
                    };
                    (width_ms, window.end_ms.rem_euclid(width_ms), Some(once))
                }
                IngestionRefresh::NoWindow => {
                    return Err(IngestionError::Unsupported(format!(
                        "views {ids:?} are refreshed over an unbounded window"
                    )))
                }
            };
            // The views of other groups it reads are view slots. A
            // collector view reads none: its inputs are on the collector.
            let in_group: HashSet<PhysicalASAPNodeId> = ids.iter().copied().collect();
            let read: BTreeSet<PhysicalASAPNodeId> = group
                .views
                .iter()
                .flat_map(|v| v.inputs.materialized_views.iter().copied())
                .filter(|id| !in_group.contains(id) && !built_by_source)
                .collect();
            let read_views: Vec<MaterializedView> = views
                .iter()
                .filter(|v| read.contains(&v.node_id))
                .cloned()
                .collect();
            if let Some(later) = task.waits_for.iter().find(|&&t| t >= clocks.len()) {
                return Err(refused(format!("waits for task {later}, not before it")));
            }
            let reads_tasks: BTreeSet<usize> = read
                .iter()
                .filter_map(|id| task_of.get(id).copied())
                .collect();
            if task.waits_for.iter().copied().collect::<BTreeSet<_>>() != reads_tasks {
                return Err(refused(format!(
                    "waits for tasks {:?}, but reads the views of tasks {:?}",
                    task.waits_for,
                    reads_tasks.into_iter().collect::<Vec<_>>()
                )));
            }
            // Its nodes are exactly the walk down from its views, stopping
            // at scans and at the views it reads.
            let stop: HashSet<PhysicalASAPNodeId> = read.iter().copied().collect();
            let below = index.below(&ids, &stop);
            let nodes: BTreeSet<PhysicalASAPNodeId> = task.nodes.iter().copied().collect();
            if nodes != below {
                let extra: Vec<_> = nodes.difference(&below).collect();
                let missing: Vec<_> = below.difference(&nodes).collect();
                return Err(refused(format!(
                    "lists nodes {extra:?} not below its views and leaves out nodes {missing:?} below them"
                )));
            }
            let carries_state = nodes
                .iter()
                .any(|id| carries_state_across_windows(&index.nodes[id].payload));
            if carries_state && !task.one_window_at_a_time {
                return Err(refused(
                    "has a node that carries state across windows, but runs its windows in parallel"
                        .into(),
                ));
            }
            if built_by_source
                && !matches!(group.refresh, IngestionRefresh::Periodic(window) if window.phase_ms == 0)
            {
                return Err(IngestionError::Unsupported(format!(
                    "collector view {:?}: its windows do not end on multiples of their width",
                    ids
                )));
            }
            graph.reads.push(task.waits_for.clone());
            graph.serial.push(task.one_window_at_a_time);
            let copies = match task.data_parallelism {
                DataParallelism::BySeries { copies } => copies,
                DataParallelism::None => 1,
            };
            graph.copies.push(copies);
            tracing::info!(
                views = ?ids,
                split_by_series = matches!(task.data_parallelism, DataParallelism::BySeries { .. }),
                copies,
                serial = task.one_window_at_a_time,
                reads = ?task.waits_for,
                built = ?task.built,
                reason = %task.reason,
                "refresh group as the parallelism plan runs it"
            );
            let roots: Vec<u64> = ids.iter().map(|&id| id as u64).collect();
            let compiled =
                compile(dag, &read_views, &roots).map_err(|error| IngestionError::Compile {
                    views: ids.clone(),
                    error,
                })?;
            // A collector view's group scans nothing here and starts with
            // its first state; a group reading one is not started by the
            // metrics scanned below it.
            let (metrics, started_by) = if built_by_source {
                (BTreeSet::new(), BTreeSet::new())
            } else {
                (
                    asap_storage_engine::scanned_metrics(nodes.iter().map(|id| index.nodes[id])),
                    index.metrics_below(&ids, &collector.views),
                )
            };
            let margin_ms = options.view_retention_margin_ms;
            let views = group
                .views
                .iter()
                .map(|view| with_retention_margin(view, margin_ms))
                .collect::<Result<Vec<_>, _>>()?;
            let retention_ms = views.iter().map(kept_ms).max().unwrap_or(0);
            // A group refreshed once stores answers, which do not merge.
            let recomputes = once.is_some()
                || ids.iter().any(|&id| {
                    compiled
                        .output_schema(id as u64)
                        .is_ok_and(|schema| needs_consecutive_samples(&schema))
                });
            // What the planner checked before building a task as samples
            // arrive, or splitting it by series, checked again on the
            // compiled plan: a disagreement refuses the plan.
            if task.built == BuildTiming::AsSamplesArrive {
                let why = match () {
                    _ if !read.is_empty() => Some("reads other tasks' views"),
                    _ if task.one_window_at_a_time => Some("runs one window at a time"),
                    _ if once.is_some() => Some("is refreshed once"),
                    _ if recomputes => Some("is order-sensitive, computed again on late data"),
                    _ => None,
                };
                if let Some(why) = why {
                    return Err(refused(format!("is built as samples arrive, but {why}")));
                }
            }
            if matches!(task.data_parallelism, DataParallelism::BySeries { .. }) {
                if !read.is_empty() {
                    return Err(refused(
                        "is split by series, but reads other tasks' views".into(),
                    ));
                }
                if let Some(node) = nodes.iter().find(|&&id| {
                    let node = index.nodes[&id];
                    !computes_each_series_alone(&node.payload, &node.output_schema)
                }) {
                    return Err(refused(format!(
                        "is split by series, but node {node} combines series"
                    )));
                }
            }
            runs.push(RefreshGroupRun {
                views,
                compiled,
                width_ms,
                phase_ms,
                reads: read.iter().copied().collect(),
                readers: Vec::new(),
                recomputes,
                scans_raw: !metrics.is_empty(),
            });
            clocks.push(RefreshGroup {
                width_ms,
                phase_ms,
                once,
                recomputes,
                metrics,
                reads: task.waits_for.clone(),
                reads_collector: task.waits_for.iter().any(|&read| {
                    let read: &RefreshGroup = &clocks[read];
                    read.collector || read.reads_collector
                }),
                started_by,
                retention_ms,
                refreshed_through: None,
                collector: built_by_source,
                collector_arrived: None,
                collector_idle_through: None,
                collector_start: None,
            });
        }
        let pane_width_ms = clocks
            .iter()
            .flat_map(|g| [g.width_ms, g.phase_ms])
            .fold(MAX_PANE_WIDTH_MS, gcd);
        let scanned_metrics = match &options.raw_metrics {
            RawMetrics::AllScanned => asap_storage_engine::scanned_metrics(&dag.nodes),
            RawMetrics::Listed(listed) => {
                let needed = index.metrics_scanned_off(dag, &collector.views);
                if let Some(missing) = needed.difference(listed).next() {
                    return Err(IngestionError::Unsupported(format!(
                        "a node the data plane runs scans {missing}, which the \
                         collector-views file does not mark backend_reads_raw"
                    )));
                }
                listed.clone()
            }
        };
        let margin_ms = millis(options.view_retention_margin_ms);
        let raw_data_retention_ms = dag
            .raw_data_retention()
            .map_err(|e| IngestionError::Unsupported(e.to_string()))?
            .iter()
            .map(|retained| {
                let lookback_ms = retained
                    .lookback_ms()
                    .map(|lookback| millis(lookback).saturating_add(margin_ms));
                let metric = asap_storage_engine::stored_metric(retained.source());
                (metric.to_string(), lookback_ms)
            })
            .collect();
        let mut ingestion = Self {
            groups: clocks,
            scanned_metrics: Arc::new(scanned_metrics),
            pane_width_ms,
            raw_data_retention_ms,
            options,
            newest_sample_ms: None,
            newest_clock_ms: None,
            barrier_ms: None,
            arrived: None,
            idle_watermark_ms: None,
            push_groups: Vec::new(),
            collector_close_wait_ms: millis(collector.close_wait_ms),
            stats: IngestionStats::default(),
        };
        // Each view's readers: the groups whose runs read it.
        let mut readers: HashMap<PhysicalASAPNodeId, Vec<usize>> = HashMap::new();
        for (reader, run) in runs.iter().enumerate() {
            for &view in &run.reads {
                readers.entry(view).or_default().push(reader);
            }
        }
        for run in &mut runs {
            run.readers = run
                .views
                .iter()
                .map(|view| readers.get(&view.node_id).cloned().unwrap_or_default())
                .collect();
        }
        // A window computed again from late samples, and every window read
        // from it, is computed again from the windows it reads: a group
        // such a reader reads keeps its windows as long as that reader's
        // windows (its retention plus its width), so a late sample within
        // the widest level's retention can always be taken.
        let mut computed_again = vec![false; runs.len()];
        for group in 0..runs.len() {
            computed_again[group] = runs[group].recomputes
                || graph.reads[group].iter().any(|&read| computed_again[read]);
        }
        let mut needed: Vec<i64> = ingestion.groups.iter().map(|g| g.retention_ms).collect();
        for reader in (0..runs.len()).rev().filter(|&g| computed_again[g]) {
            // A group refreshed once is computed again only this soon after
            // its window, though its rows are kept for the plan's life.
            let again_ms = match ingestion.groups[reader].once {
                Some(_) => millis(ingestion.options.view_retention_margin_ms),
                None => needed[reader],
            };
            for &read in &graph.reads[reader] {
                needed[read] = needed[read].max(again_ms.saturating_add(runs[reader].width_ms));
            }
        }
        for (group, run) in runs.iter_mut().enumerate() {
            if needed[group] <= ingestion.groups[group].retention_ms {
                continue;
            }
            run.views = run
                .views
                .iter()
                .map(|view| {
                    let extra = needed[group].saturating_sub(kept_ms(view));
                    with_retention_margin(view, extra.max(0) as u64)
                })
                .collect::<Result<Vec<_>, _>>()?;
            ingestion.groups[group].retention_ms = needed[group];
        }
        Ok((
            ingestion,
            Precompute {
                runs,
                tasks: graph,
                limits,
                label_pushdown: true,
                raw_read_counts: None,
            },
        ))
    }

    /// After a restart (any start on a view directory that ever held view
    /// data, [`asap_storage_engine::ViewPersistence::restarted`]): the raw
    /// samples before the restart are gone, so a declared stream start no
    /// longer makes a group's first window complete; it is skipped, as
    /// without one.
    pub(crate) fn restarted(&mut self) {
        self.options.stream_start_ms = None;
    }

    /// An empty raw store for the metrics the plan scans, in this
    /// ingestion's panes: with push groups, only the metrics with a
    /// raw-data retention or read by a group built from raw data.
    pub(crate) fn raw_data(&self) -> RawData {
        let kept: Vec<&String> = self
            .scanned_metrics
            .iter()
            .filter(|metric| {
                self.raw_data_retention_ms.contains_key(*metric)
                    || self
                        .groups
                        .iter()
                        .enumerate()
                        .any(|(index, g)| !self.is_push(index) && g.metrics.contains(*metric))
            })
            .collect();
        RawData::for_metrics(kept, self.pane_width_ms)
    }

    /// An empty raw store for every metric the plan scans, push groups'
    /// included: what a late merge's run reads its late samples from.
    pub(crate) fn late_raw_data(&self) -> RawData {
        RawData::for_metrics(self.scanned_metrics.iter(), self.pane_width_ms)
    }

    /// Builds groups `push` (by index) by push: their windows read no raw
    /// data. Call before [`Self::raw_data`].
    pub(crate) fn set_push_groups(&mut self, push: Vec<bool>) {
        self.push_groups = push;
    }

    fn is_push(&self, group: usize) -> bool {
        self.push_groups.get(group).copied().unwrap_or(false)
    }

    /// Each group's window width and phase.
    pub(crate) fn group_windows(&self) -> Vec<(i64, i64)> {
        self.groups
            .iter()
            .map(|g| (g.width_ms, g.phase_ms))
            .collect()
    }

    /// Each group's metrics.
    pub(crate) fn group_metrics(&self) -> Vec<BTreeSet<String>> {
        self.groups.iter().map(|g| g.metrics.clone()).collect()
    }

    /// Each group's newest window closed or skipped.
    pub(crate) fn refreshed_through(&self) -> Vec<Option<i64>> {
        self.groups.iter().map(|g| g.refreshed_through).collect()
    }

    /// Whether group `group`'s windows are computed again, not merged,
    /// when late samples come: its late merges read the raw data whole.
    pub(crate) fn recomputes(&self, group: usize) -> bool {
        self.groups[group].recomputes
    }

    /// Whether the plan keeps raw samples for its queries (a raw-data
    /// retention); if not, only the refresh windows read them.
    pub(crate) fn queries_read_raw_data(&self) -> bool {
        !self.raw_data_retention_ms.is_empty()
    }

    /// The raw-data pane width.
    pub(crate) fn pane_width_ms(&self) -> i64 {
        self.pane_width_ms
    }

    /// The watermark: no sample at or before this is expected any more, so
    /// a window ending at or before it closes. From samples, one
    /// millisecond before the newest routed sample (capped at the wall
    /// clock) less the allowed lateness: other series' samples at that very
    /// time may still come in a later request, as a scraper sends one
    /// timestamp over several requests, and a window ending there waits
    /// for them. A barrier states every sample at or before it was written,
    /// so it counts whole when later. The idle watermark counts when
    /// later.
    pub(crate) fn watermark_ms(&self) -> Option<i64> {
        self.event_watermark_ms().max(self.idle_watermark_ms)
    }

    /// The watermark from the samples and barriers alone.
    fn event_watermark_ms(&self) -> Option<i64> {
        let newest = match self.newest_clock_ms {
            Some(clock) => self.newest_sample_ms.map(|newest| newest.min(clock)),
            None => self.newest_sample_ms,
        };
        let lateness = millis(self.options.allowed_lateness_ms);
        let from_samples = newest.map(|newest| newest.saturating_sub(lateness).saturating_sub(1));
        from_samples.max(self.barrier_ms)
    }

    /// The idle watermark at monotonic `now_monotonic_ms`: while no sample
    /// arrives, event time is taken to advance with real time, so it is
    /// the newest sample time (capped at the wall-clock time of the flush
    /// that ran it) plus the time since a sample last arrived, less the
    /// allowed lateness and [`IN_FLIGHT_SAMPLES_WAIT_MS`]. That time is measured on the
    /// monotonic clock, so a step of the wall clock does not move it.
    /// Counted from the newest sample, not from the wall clock, a stream
    /// behind the wall clock (a replay) closes no window earlier than if it
    /// kept sending. `None` before the first sample.
    fn idle_watermark_at(&self, now_monotonic_ms: i64) -> Option<i64> {
        let arrived = self.arrived?;
        let newest = self.newest_sample_ms?.min(arrived.wall_ms);
        let lateness = millis(self.options.allowed_lateness_ms);
        Some(
            newest
                .saturating_add(now_monotonic_ms.saturating_sub(arrived.monotonic_ms))
                .saturating_sub(lateness)
                .saturating_sub(IN_FLIGHT_SAMPLES_WAIT_MS),
        )
    }

    /// Whether the idle watermark at monotonic `now_monotonic_ms` would
    /// close a window: the coordinator then flushes every shard and moves it
    /// at that flush ([`Self::advance_idle`]), so samples still queued
    /// count first.
    pub(crate) fn idle_closes_at(&self, now_monotonic_ms: i64) -> bool {
        let idle = self.idle_watermark_at(now_monotonic_ms);
        self.groups.iter().filter(|g| !g.finished()).any(|group| {
            let idle = if group.collector {
                self.collector_idle_at(group, now_monotonic_ms)
            } else {
                idle
            };
            match (group.refreshed_through, idle) {
                (Some(through), Some(idle)) => through.saturating_add(group.width_ms) <= idle,
                _ => false,
            }
        })
    }

    /// Collector view group `group`'s idle watermark at monotonic
    /// `now_monotonic_ms`: as [`Self::idle_watermark_at`], from the newest
    /// state's window end and when it arrived, less the collector's close
    /// delay and skew allowance. `None` before its first states.
    fn collector_idle_at(&self, group: &RefreshGroup, now_monotonic_ms: i64) -> Option<i64> {
        let CollectorArrival {
            newest_end_ms: end,
            at: arrived,
        } = group.collector_arrived?;
        Some(
            end.min(arrived.wall_ms)
                .saturating_add(now_monotonic_ms.saturating_sub(arrived.monotonic_ms))
                .saturating_sub(self.collector_close_wait_ms),
        )
    }

    /// Notes that the flush sent at `flushed` ran a sample.
    pub(crate) fn sample_arrived(&mut self, flushed: ClockReading) {
        self.arrived = Some(flushed);
    }

    /// Moves the idle watermark to the flush sent at monotonic
    /// `flushed_monotonic_ms` (it never goes back); call after the flush's
    /// samples are taken in.
    pub(crate) fn advance_idle(&mut self, flushed_monotonic_ms: i64) {
        self.idle_watermark_ms = self
            .idle_watermark_ms
            .max(self.idle_watermark_at(flushed_monotonic_ms));
        for index in 0..self.groups.len() {
            let idle = self.collector_idle_at(&self.groups[index], flushed_monotonic_ms);
            let group = &mut self.groups[index];
            group.collector_idle_through = group.collector_idle_through.max(idle);
        }
    }

    /// What the ingest shards need to route samples now: the metrics a
    /// `Scan` reads, each one's eviction cutoff and the time at or before
    /// which its samples are late, and whether a group still waits for its
    /// first sample.
    ///
    /// A metric with a raw-data retention is late at or before the
    /// watermark: an answer at a time the watermark has passed is final
    /// (kept in the result cache and the query-time results), so a sample
    /// it did not see must not change what a later run answers. Any other
    /// metric is late at or before its eviction cutoff (only windows still
    /// to be closed read it), unless a push group scans it: push shards
    /// drop the samples of sealed windows themselves.
    pub(crate) fn routing(&self) -> Routing {
        let kept = self.kept_windows();
        let cutoffs: HashMap<String, Option<i64>> = self
            .scanned_metrics
            .iter()
            .map(|metric| (metric.clone(), self.oldest_kept_ms(metric, &kept, true)))
            .collect();
        // Behind this, a metric's samples are only for windows computed
        // again: they are kept compressed.
        let compress_through: HashMap<String, i64> = self
            .scanned_metrics
            .iter()
            .filter_map(|metric| {
                let through = self.oldest_kept_ms(metric, &kept, false)?;
                (cutoffs[metric].is_none_or(|cutoff| cutoff < through))
                    .then(|| (metric.clone(), through))
            })
            .collect();
        let watermark_ms = self.watermark_ms();
        let late_through = cutoffs
            .iter()
            .map(|(metric, &cutoff)| {
                // A push group's open windows still read samples the
                // eviction cutoff (window-path groups only) has passed;
                // its shards drop the samples of its sealed windows.
                let pushed = self
                    .groups
                    .iter()
                    .enumerate()
                    .any(|(index, g)| self.is_push(index) && g.metrics.contains(metric));
                let cutoff = if pushed { None } else { cutoff };
                let late = if self.raw_data_retention_ms.contains_key(metric) {
                    cutoff.max(watermark_ms)
                } else {
                    cutoff
                };
                (metric.clone(), late)
            })
            .collect();
        Routing {
            scanned_metrics: self.scanned_metrics.clone(),
            max_future_ms: millis(self.options.max_future_ms),
            cutoffs,
            compress_through,
            late_through,
            groups_waiting: self
                .groups
                .iter()
                .any(|g| g.refreshed_through.is_none() && !g.collector),
            committed: self
                .scanned_metrics
                .iter()
                .map(|metric| {
                    let groups = self
                        .groups
                        .iter()
                        .enumerate()
                        .filter(|(index, g)| !self.is_push(*index) && g.metrics.contains(metric))
                        .filter_map(|(index, g)| {
                            Some(CommittedWindows {
                                group: index,
                                width_ms: g.width_ms,
                                phase_ms: g.phase_ms,
                                through_ms: g.refreshed_through?,
                                kept_after_ms: kept.after_ms(index)?,
                            })
                        })
                        .collect();
                    (metric.clone(), groups)
                })
                .collect(),
            kept,
        }
    }

    /// Per group, the end after which a closed window of it still changes
    /// a stored window when late samples merge into it: its views keep
    /// their windows ending after their longest retention back from its
    /// newest closed one, and the groups reading them (transitively) keep
    /// theirs, which the change reaches though the group's own window is
    /// gone. A group refreshed once: [`OnceWindow::kept_after_ms`].
    pub(crate) fn kept_windows(&self) -> KeptWindows {
        let watermark = self.watermark_ms();
        let margin_ms = millis(self.options.view_retention_margin_ms);
        let mut kept: Vec<Option<i64>> = self
            .groups
            .iter()
            .map(|g| {
                let through = g.refreshed_through?;
                Some(match g.once {
                    Some(once) => once.kept_after_ms(watermark, margin_ms),
                    None => through.saturating_sub(g.retention_ms),
                })
            })
            .collect();
        // Readers come after the groups they read.
        for reader in (0..self.groups.len()).rev() {
            for &read in &self.groups[reader].reads {
                if let (Some(own), Some(theirs)) = (kept[read], kept[reader]) {
                    kept[read] = Some(own.min(theirs));
                }
            }
        }
        KeptWindows { after_ms: kept }
    }

    /// Takes in what a shard routed: each metric's first sample starts
    /// the groups scanning it.
    pub(crate) fn observe(&mut self, first_seen: &[(Arc<str>, i64)]) {
        for (metric, timestamp_ms) in first_seen {
            self.start_groups(metric, *timestamp_ms);
        }
    }

    /// Sets the wall clock the watermark is capped at (it never goes
    /// back): the time every shard was last flushed. A request admitted
    /// after that time holds samples stamped after it, and a request
    /// admitted before it was run by every shard.
    pub(crate) fn advance_clock(&mut self, now_ms: i64) {
        self.newest_clock_ms = self.newest_clock_ms.max(Some(now_ms));
    }

    /// Sets the newest sample time the watermark follows (it never goes
    /// back): the newest sample any shard ran by the last flush.
    pub(crate) fn advance_newest_sample(&mut self, newest_ms: Option<i64>) {
        self.newest_sample_ms = self.newest_sample_ms.max(newest_ms);
    }

    /// Whether group `group` is a collector view's.
    pub(crate) fn is_collector_group(&self, group: usize) -> bool {
        self.groups[group].collector
    }

    /// An event-time barrier: the producer states that every sample at or
    /// before `barrier_ms` has been written, so every window ending at or
    /// before it closes without a later sample. Capped at `now_ms`; a
    /// repeated or lower barrier does nothing. Returns the barrier in force
    /// and the windows it closed, as [`Self::close`] does.
    pub(crate) fn advance_watermark_at(
        &mut self,
        barrier_ms: i64,
        now_ms: i64,
    ) -> (i64, Vec<ClosedWindow>) {
        // The barrier is capped at the wall clock, but does not move the
        // clock the samples' watermark is capped at: only a flush does.
        let barrier_ms = barrier_ms.min(now_ms);
        if let Some(current) = self.barrier_ms.filter(|current| *current >= barrier_ms) {
            return (current, Vec::new());
        }
        self.barrier_ms = Some(barrier_ms);
        (barrier_ms, self.close())
    }

    /// Starts each group scanning `metric` at its first sample, and each
    /// group it reads (transitively) not started yet: those have had no
    /// sample, so their windows from here on are empty, not missing, and
    /// the windows reading them do not fail. A group's first window is
    /// skipped unless it starts at or after the declared stream start.
    fn start_groups(&mut self, metric: &str, timestamp_ms: i64) {
        let mut starting: Vec<bool> = self
            .groups
            .iter()
            .map(|group| group.refreshed_through.is_none() && group.started_by.contains(metric))
            .collect();
        // Readers come after the groups they read.
        for reader in (0..self.groups.len()).rev() {
            if !starting[reader] {
                continue;
            }
            for &read in &self.groups[reader].reads {
                let read_group = &self.groups[read];
                starting[read] |= read_group.refreshed_through.is_none() && !read_group.collector;
            }
        }
        for (index, starts) in starting.into_iter().enumerate() {
            if !starts {
                continue;
            }
            let group = &mut self.groups[index];
            if let Some(once) = group.once.as_mut() {
                // Complete when it starts at or after the declared stream
                // start (checked at install) or this first sample.
                once.skipped =
                    self.options.stream_start_ms.is_none() && timestamp_ms > once.start_ms;
                group.refreshed_through = Some(if once.skipped {
                    self.stats.windows_skipped_first += 1;
                    once.end_ms
                } else {
                    once.start_ms
                });
                self.align_to_collector_reads(index);
                continue;
            }
            let first_end = group.window_end(timestamp_ms);
            group.refreshed_through = Some(match self.options.stream_start_ms {
                // The window holding the stream start: nothing arrives
                // before it, so that window is complete too, and every
                // group (each level of a window chain included) starts at
                // the same instant.
                Some(start) => group.window_end(start) - group.width_ms,
                None => {
                    self.stats.windows_skipped_first += 1;
                    first_end
                }
            });
            self.align_to_collector_reads(index);
        }
    }

    /// Samples of `metric` at or before this are no longer read: older than
    /// every window still to be refreshed and than its raw-data retention
    /// back from the watermark (less the allowed lateness, for
    /// evaluations up to the newest sample). `None` while all are kept.
    /// With `for_recompute`, a group whose windows are computed again from
    /// late samples needs those of every window it, or a group reading it,
    /// keeps (`kept`, [`Self::kept_windows`]); without, only
    /// those of its windows still to close, as any group.
    fn oldest_kept_ms(&self, metric: &str, kept: &KeptWindows, for_recompute: bool) -> Option<i64> {
        let mut cutoff: Option<i64> = None;
        let mut lower = |bound: Option<i64>| {
            cutoff = Some(match (cutoff, bound) {
                (_, None) => return false,
                (None, Some(b)) => b,
                (Some(a), Some(b)) => a.min(b),
            });
            true
        };
        for (index, group) in self
            .groups
            .iter()
            .enumerate()
            .filter(|(index, g)| !self.is_push(*index) && g.metrics.contains(metric))
        {
            // A group not started yet needs every sample; one refreshed
            // once, those of its window, until it is closed (or takes no
            // more late samples). None ahead of the watermark is evicted.
            let needed_after =
                if let (Some(once), Some(through)) = (group.once, group.refreshed_through) {
                    let done_with = if for_recompute {
                        kept.after_ms(index).unwrap_or(once.start_ms)
                    } else {
                        through
                    };
                    self.watermark_ms().map(|watermark| {
                        if done_with < once.end_ms {
                            watermark.min(once.start_ms)
                        } else {
                            watermark
                        }
                    })
                } else if group.recomputes && for_recompute {
                    group
                        .refreshed_through
                        .and(kept.after_ms(index))
                        .map(|kept_after| kept_after.saturating_sub(group.width_ms))
                } else {
                    group.refreshed_through
                };
            if !lower(needed_after) {
                return None;
            }
        }
        if let Some(lookback) = self.raw_data_retention_ms.get(metric) {
            let watermark = self.watermark_ms()?;
            let lateness = millis(self.options.allowed_lateness_ms);
            if !lower(lookback.map(|l| watermark.saturating_sub(l).saturating_sub(lateness))) {
                return None;
            }
        }
        cutoff
    }

    /// Starts collector view group `group` at its first states, the oldest
    /// of the window ending at `end_ms`: that window is its first. Then
    /// aligns the groups reading it ([`Self::align_to_collector_reads`]),
    /// in plan order.
    pub(crate) fn start_collector_group(&mut self, group: usize, end_ms: i64) {
        let started = &mut self.groups[group];
        if started.refreshed_through.is_some() {
            return;
        }
        let start = end_ms - started.width_ms;
        started.refreshed_through = Some(start);
        started.collector_start = Some(start);
        for reader in group + 1..self.groups.len() {
            self.align_to_collector_reads(reader);
        }
    }

    /// For group `reader`, reading collector views' groups (directly or
    /// through other groups): once each of those started, its windows start
    /// at its first boundary after all of them; it starts there if no
    /// metric starts it, and skips there if it started earlier (its windows
    /// before would read collector windows that never come).
    fn align_to_collector_reads(&mut self, reader: usize) {
        let waiting = &self.groups[reader];
        if !waiting.reads_collector {
            return;
        }
        let starts: Option<Vec<i64>> = waiting
            .reads
            .iter()
            .filter(|&&read| self.groups[read].reads_collector || self.groups[read].collector)
            .map(|&read| self.groups[read].collector_start)
            .collect();
        let Some(first) = starts.and_then(|starts| starts.into_iter().max()) else {
            return;
        };
        let waiting = &mut self.groups[reader];
        let first = waiting.window_end(first);
        match waiting.refreshed_through {
            None if waiting.started_by.is_empty() => waiting.refreshed_through = Some(first),
            Some(through) if through < first => {
                self.stats.windows_skipped_first += ((first - through) / waiting.width_ms) as u64;
                waiting.refreshed_through = Some(first);
            }
            _ => {}
        }
        if waiting.collector_start.is_none() {
            waiting.collector_start = waiting.refreshed_through;
        }
    }

    /// Collector view group `group` staged states of its window ending
    /// `end_ms` at `now`: its windows close through it at the next close,
    /// and on the clock from then while no state arrives.
    pub(crate) fn collector_arrived(&mut self, group: usize, end_ms: i64, now: ClockReading) {
        let group = &mut self.groups[group];
        let newest_end_ms = group
            .collector_arrived
            .map_or(end_ms, |arrival| arrival.newest_end_ms.max(end_ms));
        group.collector_arrived = Some(CollectorArrival {
            newest_end_ms,
            at: now,
        });
    }

    /// Closes and returns every window the watermark has passed (a
    /// collector view's: through the newest its states were staged for),
    /// oldest first within each group, groups in plan order (a group may
    /// read the views of an earlier one).
    pub(crate) fn close(&mut self) -> Vec<ClosedWindow> {
        let watermark = self.watermark_ms();
        // Per group, the time its windows close through.
        let closes_through: Vec<Option<i64>> = self
            .groups
            .iter()
            .map(|group| {
                if group.collector {
                    group
                        .collector_arrived
                        .map(|arrival| arrival.newest_end_ms)
                        .max(group.collector_idle_through)
                } else {
                    watermark
                }
            })
            .collect();
        if closes_through.iter().all(Option::is_none) {
            return Vec::new();
        }
        // Windows ending after this close only by the idle watermark.
        let event_watermark = self.event_watermark_ms();
        // Per group, the windows ending at or before this would already be
        // dropped (they are past its retention). A group whose views
        // another group reads (a narrower level of a window chain) keeps
        // building the windows its readers still need: it skips at most to
        // the latest of its window boundaries at or before where each
        // reader skips to. Readers come after the groups they read, so in
        // reverse plan order every reader's bound is known first.
        let mut expired: Vec<i64> = self
            .groups
            .iter()
            .zip(&closes_through)
            .map(|(group, through)| match through {
                // A window refreshed once is never dropped.
                Some(through) if group.once.is_none() => {
                    group.window_end(through.saturating_sub(group.retention_ms)) - group.width_ms
                }
                _ => i64::MIN,
            })
            .collect();
        for reader in (0..self.groups.len()).rev() {
            if self.groups[reader].finished() {
                continue;
            }
            if expired[reader] == i64::MIN {
                // A reader that closes nothing yet keeps every window it
                // reads.
                for &read in &self.groups[reader].reads {
                    expired[read] = i64::MIN;
                }
                continue;
            }
            for &read in &self.groups[reader].reads {
                let group = &self.groups[read];
                // The latest boundary of `group` at or before the reader's.
                let needed = group.window_end(expired[reader] - group.width_ms + 1);
                expired[read] = expired[read].min(needed);
            }
        }
        let mut closed = Vec::new();
        // Per group, how far this pass skipped its expired windows.
        let mut skipped_to: Vec<Option<i64>> = vec![None; self.groups.len()];
        for index in 0..self.groups.len() {
            // A group reading a collector view's group closes a window only
            // once every group it reads closed it: they close by different
            // clocks. One that scans no raw data itself follows them alone.
            let mut closes_through = closes_through[index];
            let group = &self.groups[index];
            if group.reads_collector {
                if group.metrics.is_empty() {
                    closes_through = Some(i64::MAX);
                }
                for &read in &group.reads {
                    closes_through = closes_through.min(self.groups[read].refreshed_through);
                }
            }
            let group = &mut self.groups[index];
            if let Some(once) = group.once {
                closes_through = closes_through.map(|through| through.min(once.end_ms));
            }
            let (Some(mut through), Some(closes_through)) =
                (group.refreshed_through, closes_through)
            else {
                continue;
            };
            let mut expired_through = expired[index];
            // A group reading the views of groups that skipped further
            // skips at least as far, to its next window boundary: its
            // windows before that would read windows never built.
            for read in &group.reads {
                if let Some(skipped) = skipped_to[*read] {
                    expired_through = expired_through.max(group.window_end(skipped));
                }
            }
            if through < expired_through {
                skipped_to[index] = Some(expired_through);
                self.stats.windows_skipped_expired +=
                    ((expired_through - through) / group.width_ms) as u64;
                through = expired_through;
            }
            while let Some(end) = through
                .checked_add(group.width_ms)
                .filter(|e| *e <= closes_through)
            {
                if !group.collector && event_watermark.is_none_or(|w| end > w) {
                    self.stats.windows_closed_by_wall_clock += 1;
                }
                closed.push(ClosedWindow {
                    group: index,
                    end_ms: end,
                });
                through = end;
            }
            group.refreshed_through = Some(through);
        }
        closed
    }
}

/// What an ingest shard routes samples by: a snapshot of the ingestion's
/// state, published after every change.
#[derive(Debug, Clone, Default)]
pub(crate) struct Routing {
    scanned_metrics: Arc<BTreeSet<String>>,
    max_future_ms: i64,
    /// Each scanned metric's eviction cutoff (`None`: all are kept).
    cutoffs: HashMap<String, Option<i64>>,
    /// Each metric whose samples behind its newest closed windows are kept
    /// only for windows computed again: compressed at or before this.
    compress_through: HashMap<String, i64>,
    /// Each scanned metric's samples at or before this are late (`None`:
    /// none are).
    late_through: HashMap<String, Option<i64>>,
    /// Some group has not seen its first sample: report each metric's
    /// first sample.
    groups_waiting: bool,
    /// Each scanned metric's groups (built from raw data, not by push) with
    /// windows closed: a sample in one of their closed windows still kept
    /// is merged into it ([`Precompute::merge_late`]).
    committed: HashMap<String, Vec<CommittedWindows>>,
    /// Which closed windows still change a stored window.
    kept: KeptWindows,
}

/// Per group, the closed windows still kept: a late change to one still
/// changes a stored window ([`Ingestion::kept_windows`]). The one rule the
/// routing of late samples and the staging of late collector states use.
#[derive(Debug, Clone, Default)]
pub(crate) struct KeptWindows {
    /// Per group, its windows ending after this are kept; `None` before
    /// the group's first window, when none has expired.
    after_ms: Vec<Option<i64>>,
}

impl KeptWindows {
    /// Whether group `group`'s window ending `end_ms` is kept: it ends
    /// after the group's kept end, or the group has no window yet.
    pub(crate) fn keeps(&self, group: usize, end_ms: i64) -> bool {
        self.after_ms
            .get(group)
            .copied()
            .flatten()
            .is_none_or(|after| end_ms > after)
    }

    /// Group `group`'s windows ending after this are kept; `None` before
    /// its first window.
    pub(crate) fn after_ms(&self, group: usize) -> Option<i64> {
        self.after_ms.get(group).copied().flatten()
    }
}

/// How one metric's samples are routed, looked up once per batch.
struct MetricRoute<'a> {
    metric: Arc<str>,
    /// Some `Scan` reads it.
    routed: bool,
    late_through: Option<i64>,
    /// Its first sample of the batch was reported.
    seen: bool,
    committed: &'a [CommittedWindows],
}

/// A refresh group's closed windows, as the ingest shards route by them.
#[derive(Debug, Clone)]
struct CommittedWindows {
    group: usize,
    width_ms: i64,
    phase_ms: i64,
    /// Its windows ending at or before this are closed.
    through_ms: i64,
    /// A closed window ending after this changes a stored window
    /// ([`Ingestion::kept_windows`]).
    kept_after_ms: i64,
}

/// One batch of samples routed by a shard.
#[derive(Debug, Default)]
pub(crate) struct Routed {
    pub accepted: Vec<RawSample>,
    /// The sample counters of the batch.
    pub stats: IngestionStats,
    /// The newest accepted sample.
    pub newest_ms: Option<i64>,
    /// Each metric's first routed sample, while a group waits for one.
    pub first_seen: Vec<(Arc<str>, i64)>,
    /// Samples of windows already closed and still kept, by window: to
    /// merge into them.
    pub late: Vec<(ClosedWindow, RawSample)>,
}

impl Routing {
    /// Routes `samples` at `now_ms`: drops samples of metrics no `Scan`
    /// reads, and samples more than `max_future_ms` ahead of `now_ms` or
    /// further from the epoch than [`MAX_TIME_MS`]. A sample in a closed
    /// window still kept is routed to that window's late merge; one at or
    /// before its metric's `late_through` is not stored as raw data, and
    /// is dropped when no window takes it either.
    pub(crate) fn route(&self, samples: Vec<RawSample>, now_ms: i64) -> Routed {
        let latest_allowed_ms = now_ms.saturating_add(self.max_future_ms);
        let mut routed = Routed {
            accepted: Vec::with_capacity(samples.len()),
            ..Routed::default()
        };
        // Samples of one metric usually come together: the last metric is
        // checked first. Metric names are interned, so they compare by
        // pointer.
        let mut metrics: Vec<MetricRoute<'_>> = Vec::new();
        let mut last: Option<usize> = None;
        for sample in samples {
            let metric = &sample.labels.metric;
            let known = last
                .filter(|&i| Arc::ptr_eq(&metrics[i].metric, metric))
                .or_else(|| metrics.iter().position(|m| Arc::ptr_eq(&m.metric, metric)));
            let index = match known {
                Some(index) => index,
                None => {
                    let routed = self.scanned_metrics.contains(&**metric);
                    let late_through = self.late_through.get(&**metric).copied().flatten();
                    let committed = self.committed.get(&**metric).map_or(&[][..], Vec::as_slice);
                    metrics.push(MetricRoute {
                        metric: metric.clone(),
                        routed,
                        late_through,
                        seen: false,
                        committed,
                    });
                    metrics.len() - 1
                }
            };
            last = Some(index);
            let MetricRoute {
                routed: is_routed,
                late_through,
                seen,
                committed,
                ..
            } = &mut metrics[index];
            if !*is_routed {
                routed.stats.samples_unrouted += 1;
                continue;
            }
            // Beyond the times the data plane evaluates, window arithmetic
            // could overflow.
            if sample.timestamp_ms > latest_allowed_ms.min(MAX_TIME_MS) {
                routed.stats.samples_dropped_future += 1;
                continue;
            }
            if sample.timestamp_ms < -MAX_TIME_MS {
                routed.stats.samples_dropped_late += 1;
                continue;
            }
            if self.groups_waiting && !*seen {
                *seen = true;
                routed
                    .first_seen
                    .push((metric.clone(), sample.timestamp_ms));
            }
            let mut merged = false;
            for group in committed.iter() {
                let end = window_end(sample.timestamp_ms - group.phase_ms, group.width_ms)
                    + group.phase_ms;
                if end <= group.through_ms && end > group.kept_after_ms {
                    let window = ClosedWindow {
                        group: group.group,
                        end_ms: end,
                    };
                    routed.late.push((window, sample.clone()));
                    merged = true;
                }
            }
            if late_through.is_some_and(|late| sample.timestamp_ms <= late) {
                if !merged {
                    routed.stats.samples_dropped_late += 1;
                }
                continue;
            }
            routed.newest_ms = routed.newest_ms.max(Some(sample.timestamp_ms));
            routed.accepted.push(sample);
            routed.stats.samples_accepted += 1;
        }
        routed
    }

    /// Whether late samples of `window`, closed, still change a stored
    /// window, so they are merged.
    pub(crate) fn keeps(&self, window: ClosedWindow) -> bool {
        self.kept.keeps(window.group, window.end_ms)
    }

    /// Seals and evicts `raw_data` as the ingestion stands: compacts the
    /// panes the watermark has passed and drops the panes at or before
    /// each metric's cutoff. Returns the panes kept only for windows
    /// computed again, to compress off the ingest thread
    /// ([`RawData::install_compressed`]).
    pub(crate) fn maintain(
        &self,
        raw_data: &mut RawData,
        watermark_ms: Option<i64>,
    ) -> Vec<PanesToCompress> {
        if let Some(watermark_ms) = watermark_ms {
            raw_data.seal_through(watermark_ms);
        }
        for (metric, cutoff) in &self.cutoffs {
            if let Some(cutoff) = cutoff {
                raw_data.evict_through(metric, *cutoff);
            }
        }
        self.compress_through
            .iter()
            .filter_map(|(metric, through)| raw_data.panes_to_compress(metric, *through))
            .collect()
    }
}

/// A committed window late samples changed ([`Precompute::merge_late`]).
#[derive(Debug)]
pub(crate) struct LateMerged {
    pub group: usize,
    pub range_ms: (i64, i64),
    /// The window's revision after the change.
    pub revision: u64,
    /// Each of its views' merged rows, as now stored.
    pub rows: Vec<(PhysicalASAPNodeId, Vec<Batch>)>,
    /// Each of its views' change, when merged: the rows of the run over
    /// the change alone.
    late: Vec<(PhysicalASAPNodeId, Vec<Batch>)>,
    /// Its window was computed again (replaced), not merged.
    recomputed: bool,
}

/// What a refresh did.
#[derive(Debug)]
pub(crate) enum Refreshed {
    /// Ran the window and stored its rows: each view appended to, with its
    /// rows, for the view files.
    Ran(Vec<(PhysicalASAPNodeId, Vec<Batch>)>),
    /// Every view of the group already stores the window.
    AlreadyStored,
}

/// A window's ingestion run, computed and not yet stored.
#[derive(Debug)]
pub(crate) enum Computed {
    /// The rows of each view of the group that did not store the window
    /// yet, by its index in the group.
    Ran(Vec<(usize, Vec<Batch>)>),
    /// Every view of the group already stores the window.
    AlreadyStored,
}

/// Which refresh windows may be computed at once: the parallelism plan's
/// tasks ([`IngestTask`]), as the window scheduler reads them.
///
/// A window's task (group `G`, window `(e - W, e]`) is a pure function of
/// immutable inputs: the raw data as it was when the window closed (every
/// ingest shard flushed up to `e`, panes shared by `Arc` and never changed
/// in place, including the earlier panes a `Scan`'s lookback reads), and
/// the committed views of the groups `G` reads. Its output, `G`'s views for
/// that window, is disjoint from every other task's and invisible until
/// committed. An `execute_ingestion` run starts with fresh state, so no
/// state passes from one window to the next. Hence tasks run in parallel,
/// with two orders kept:
///
/// - `(H, windows covering (e - W, e])` before `(G, (e - W, e])` when `G`
///   reads `H`'s views (`reads`);
/// - a group's windows commit in window order (the store is append-only).
///
/// A group whose runs contain an operator that may carry state from one
/// window to the next (`serial`) computes one window at a time, in order;
/// other groups stay parallel.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RefreshTaskGraph {
    /// For each refresh group, the other groups whose views its runs read.
    pub reads: Vec<Vec<usize>>,
    /// For each refresh group, whether its windows must be computed one at
    /// a time.
    pub serial: Vec<bool>,
    /// For each refresh group, the runs over disjoint sets of series
    /// (`series_id % copies`) a closed window's run is split into, whose
    /// rows, concatenated, are the whole run's; 1: one run.
    pub copies: Vec<u32>,
}

/// The ingestion runs of the plan's refresh groups.
pub(crate) struct Precompute {
    runs: Vec<RefreshGroupRun>,
    tasks: RefreshTaskGraph,
    limits: Limits,
    /// Whether the runs' raw reads return only the series the `Scan`'s
    /// label predicates select; default true.
    label_pushdown: bool,
    /// Where the runs count their raw reads' rows; `None`: not counted.
    raw_read_counts: Option<Arc<RawReadCounts>>,
}

impl Precompute {
    /// The runs' raw reads return only the series the `Scan`'s label
    /// predicates select when `label_pushdown`, and count their rows in
    /// `counts`.
    pub(crate) fn with_raw_reads(
        mut self,
        label_pushdown: bool,
        counts: Arc<RawReadCounts>,
    ) -> Self {
        self.label_pushdown = label_pushdown;
        self.raw_read_counts = Some(counts);
        self
    }

    /// Runs `window`'s group's views in one ingestion run over
    /// `(end - W, end]`, reading `raw_data` (as it was when the window
    /// closed) and `views`, without storing its rows ([`Self::commit`]
    /// stores them). Windows of one
    /// group may be computed at once on several threads ([`RefreshTaskGraph`]);
    /// their rows must be committed in window order, and a window must be
    /// computed over views that store the windows it reads.
    /// With `partition`, the run reads the raw samples of that part of the
    /// series only (for a group split by series); [`Self::merge`] joins the
    /// parts.
    pub(crate) fn compute(
        &self,
        window: ClosedWindow,
        raw_data: RawShards,
        views: Arc<ViewStore>,
        partition: Option<SeriesPartition>,
    ) -> Result<Computed, asap_executor::Error> {
        let group = &self.runs[window.group];
        let end = window.end_ms;
        // Views loaded from files may already store the window.
        let missing: Vec<usize> = (0..group.views.len())
            .filter(|&index| {
                views
                    .stored_through(group.views[index].node_id)
                    .is_none_or(|stored| stored < end)
            })
            .collect();
        if missing.is_empty() {
            return Ok(Computed::AlreadyStored);
        }
        let outputs = self.run(window.group, end, raw_data, views, partition)?;
        Ok(self.computed(window.group, missing, outputs))
    }

    /// Group `group`'s ingestion run over its window ending `end`, reading
    /// `raw_data` and `views`: one output per root.
    fn run(
        &self,
        group: usize,
        end: i64,
        raw_data: RawShards,
        views: Arc<ViewStore>,
        partition: Option<SeriesPartition>,
    ) -> Result<asap_executor::runtime::IngestionOutputs<Batch>, asap_executor::Error> {
        let group = &self.runs[group];
        let mut store = Snapshot::for_partition(raw_data, views, partition);
        if !self.label_pushdown {
            store = store.without_label_pushdown();
        }
        if let Some(counts) = &self.raw_read_counts {
            store = store.with_raw_read_counts(counts.clone());
        }
        let store = Arc::new(store);
        let instance = group.compiled.instantiate(store)?;
        let context = RunContext::new(
            Scope::Ingestion {
                window_start_ms: end - group.width_ms,
                window_end_ms: end,
            },
            self.limits.clone(),
        )?;
        let outputs = block_on(instance.execute_ingestion(group.compiled.roots(), context)?)?;
        Ok(outputs)
    }

    /// The rows of views `missing` (by index in the group) from a run's
    /// outputs, one per root.
    fn computed<B: std::ops::Deref<Target = Batch>>(
        &self,
        group: usize,
        missing: Vec<usize>,
        outputs: impl IntoIterator<Item = Vec<B>>,
    ) -> Computed {
        let group = &self.runs[group];
        let mut by_root: BTreeMap<u64, Vec<B>> = group
            .compiled
            .roots()
            .iter()
            .copied()
            .zip(outputs)
            .collect();
        Computed::Ran(
            missing
                .into_iter()
                .map(|index| {
                    let batches = by_root
                        .remove(&(group.views[index].node_id as u64))
                        .map(|batches| batches.iter().map(|batch| (**batch).clone()).collect())
                        .unwrap_or_default();
                    (index, batches)
                })
                .collect(),
        )
    }

    /// A push run of group `group`'s window (`context`'s), over `store`,
    /// whose raw data slots are fed as samples arrive: it finishes once
    /// every slot's stream ends (the window is sealed), with the rows of
    /// every view of the group.
    pub(crate) fn push_run(
        self: &Arc<Self>,
        group: usize,
        store: Arc<dyn asap_executor::sources::DataStore>,
        context: RunContext,
    ) -> impl std::future::Future<Output = Result<Computed, asap_executor::Error>> + 'static {
        let this = self.clone();
        async move {
            let run = &this.runs[group];
            let instance = run.compiled.instantiate(store)?;
            let outputs = instance
                .execute_ingestion(run.compiled.roots(), context)?
                .await?;
            Ok(this.computed(group, (0..run.views.len()).collect(), outputs))
        }
    }

    /// A pushed window's rows less those of views that already store the
    /// window (loaded from files at startup).
    pub(crate) fn missing_only(
        &self,
        window: ClosedWindow,
        computed: Computed,
        views: &ViewStore,
    ) -> Computed {
        let Computed::Ran(rows) = computed else {
            return computed;
        };
        let group = &self.runs[window.group];
        let rows: Vec<_> = rows
            .into_iter()
            .filter(|(index, _)| {
                views
                    .stored_through(group.views[*index].node_id)
                    .is_none_or(|stored| stored < window.end_ms)
            })
            .collect();
        if rows.is_empty() {
            Computed::AlreadyStored
        } else {
            Computed::Ran(rows)
        }
    }

    /// The run limits.
    pub(crate) fn limits(&self) -> &Limits {
        &self.limits
    }

    /// The whole run of a window split by series, from its parts' runs: each
    /// view's rows of every part, as the parts' own batches in part order.
    /// The parts hold disjoint series, so no two rows share a key. The
    /// batches are kept as they are (no row is decoded or re-encoded), so
    /// a sealed window keeps its compact state columns (exact records at
    /// their family's size, shrunk sketches); a window's rows are a set,
    /// read by series, so their order across batches is not significant.
    pub(crate) fn merge(&self, parts: Vec<Computed>) -> Result<Computed, asap_executor::Error> {
        let mut ran = Vec::new();
        for part in parts {
            match part {
                Computed::AlreadyStored => return Ok(Computed::AlreadyStored),
                Computed::Ran(rows) => ran.push(rows),
            }
        }
        let Some(first) = ran.first() else {
            return Ok(Computed::AlreadyStored);
        };
        let views: Vec<usize> = first.iter().map(|(index, _)| *index).collect();
        let merged = views
            .into_iter()
            .enumerate()
            .map(|(position, view)| {
                let batches: Vec<Batch> = ran
                    .iter()
                    .flat_map(|part| part[position].1.iter())
                    .filter(|batch| batch.num_rows() > 0)
                    .cloned()
                    .collect();
                if batches.is_empty() {
                    (view, ran[0][position].1.clone())
                } else {
                    (view, batches)
                }
            })
            .collect();
        Ok(Computed::Ran(merged))
    }

    /// After [`Self::compute`]: appends a computed window's rows to
    /// `views`.
    pub(crate) fn commit(
        &self,
        window: ClosedWindow,
        computed: Computed,
        views: &mut Arc<ViewStore>,
    ) -> Result<Refreshed, asap_executor::Error> {
        let Computed::Ran(rows) = computed else {
            return Ok(Refreshed::AlreadyStored);
        };
        let group = &self.runs[window.group];
        let range = (window.end_ms - group.width_ms, window.end_ms);
        let views = Arc::make_mut(views);
        let mut appended = Vec::with_capacity(rows.len());
        for (index, batches) in rows {
            let view = &group.views[index];
            views.hold_for_readers(view.node_id, &group.readers[index]);
            views.append(view, range, batches.clone())?;
            appended.push((view.node_id, batches));
        }
        // The narrower windows this window read may now go.
        for &read in &group.reads {
            views.reader_committed(read, window.group, window.end_ms);
        }
        Ok(Refreshed::Ran(appended))
    }

    /// Whether late samples of `window` may be merged now: no window of
    /// its group, or of a group reading its views (transitively), holding
    /// it is closed and not yet committed (`pending`), so no run in flight
    /// read the window before the merge. A reader's window not closed yet
    /// reads the merged window when it closes.
    pub(crate) fn late_ready(
        &self,
        window: ClosedWindow,
        pending: impl Fn(ClosedWindow) -> bool,
    ) -> bool {
        self.readers_of(window.group).into_iter().all(|group| {
            !pending(ClosedWindow {
                group,
                end_ms: self.runs[group].window_end(window.end_ms),
            })
        })
    }

    /// `group` and the groups reading its views, transitively, in plan
    /// order (a reader comes after what it reads).
    fn readers_of(&self, group: usize) -> BTreeSet<usize> {
        let mut found = BTreeSet::from([group]);
        let mut pending = vec![group];
        while let Some(group) = pending.pop() {
            for &reader in self.runs[group].readers.iter().flatten() {
                if found.insert(reader) {
                    pending.push(reader);
                }
            }
        }
        found
    }

    /// The windows built from collector view window `window`: by group,
    /// `window` itself and the window of each group reading its views,
    /// transitively, that covers it, in plan order.
    fn windows_built_from(&self, window: ClosedWindow) -> impl Iterator<Item = (usize, i64)> + '_ {
        self.readers_of(window.group)
            .into_iter()
            .map(move |group| (group, self.runs[group].window_end(window.end_ms)))
    }

    /// Marks the collector view window `window` incomplete in `views`, and
    /// the windows built from it: a query reading any of them is not
    /// answered from the plan (§8). Returns the marks by group, window
    /// range and views, for the view files to keep them across a restart.
    pub(crate) fn mark_incomplete(
        &self,
        window: ClosedWindow,
        views: &mut Arc<ViewStore>,
    ) -> Vec<(usize, (i64, i64), Vec<PhysicalASAPNodeId>)> {
        let store = Arc::make_mut(views);
        let mut marked = Vec::new();
        for (group, end) in self.windows_built_from(window) {
            let run = &self.runs[group];
            for view in &run.views {
                store.mark_incomplete(view.node_id, end);
            }
            let nodes = run.views.iter().map(|view| view.node_id).collect();
            marked.push((group, (end - run.width_ms, end), nodes));
        }
        marked
    }

    /// Takes the late samples `raw_data` of the committed `window` into it,
    /// and the change into the committed windows of the groups reading its
    /// views, transitively ([`Self::late_ready`] must hold), in plan order
    /// (a reader after what it reads). A group's change is one of:
    ///
    /// - **merged**: its run over the change alone (its late samples, or
    ///   the rows the windows it reads gained, with nothing else in its raw
    ///   data or views), whose rows [`ViewStore::merge_late`] merges into
    ///   the window's: the window ends as if the samples had come on time
    ///   when every state's merge is a fold of its samples;
    /// - **computed again**: for a group whose states depend on the order
    ///   of their samples ([`needs_consecutive_samples`]), and every group reading a
    ///   window computed again, its run over the views as they now stand
    ///   and `raw_data`, which is then the raw data whole (late samples
    ///   included), replacing the window ([`ViewStore::replace_window`]).
    ///
    /// A reader's window not closed yet (past `closed_through`, by group)
    /// takes no change: it reads the changed window when it closes. A
    /// collector view's group runs nothing: its change is `late_rows`, the
    /// rows of its late states. With `insert` (a collector view's window),
    /// the window not stored, such as one before its group's first, is
    /// stored with the change; a reader's window not stored (it closed
    /// while a window it reads was marked incomplete) is computed whole
    /// from the views as they now stand when its runs read views alone,
    /// and is left not stored otherwise or when that run fails. With
    /// `repairs`, the window's marks for held records that have now all
    /// applied: once its change is stored, that many marks are taken back
    /// from it, and from each window built from it once that window's
    /// change is stored or skipped. Returns each changed window, to write
    /// again; a view whose window is no longer stored takes no change (a
    /// merged change still reaches its readers).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn merge_late(
        &self,
        window: ClosedWindow,
        raw_data: RawShards,
        late_rows: Vec<Batch>,
        views: &mut Arc<ViewStore>,
        insert: bool,
        closed_through: &[Option<i64>],
        repairs: u32,
    ) -> Result<Vec<LateMerged>, asap_executor::Error> {
        let empty_raw: RawShards =
            Arc::new(raw_data.iter().map(|r| Arc::new(r.emptied())).collect());
        let mut changed: Vec<LateMerged> = Vec::new();
        let mut source_repaired = false;
        for (group, end) in self.windows_built_from(window) {
            let run = &self.runs[group];
            let range = (end - run.width_ms, end);
            let source = group == window.group;
            let merged = 'group: {
                // The changes of windows it reads, inside its window.
                let reads: Vec<&LateMerged> = changed
                    .iter()
                    .filter(|c| {
                        range.0 < c.range_ms.1
                            && c.range_ms.1 <= end
                            && self.runs[c.group]
                                .views
                                .iter()
                                .any(|view| run.reads.contains(&view.node_id))
                    })
                    .collect();
                let closed = closed_through
                    .get(group)
                    .copied()
                    .flatten()
                    .is_some_and(|through| end <= through);
                if !source && (reads.is_empty() || !closed) {
                    break 'group None;
                }
                let not_stored = !source
                    && run
                        .views
                        .iter()
                        .any(|view| views.window_revision(view.node_id, end).is_none());
                let fill = not_stored && insert && !run.scans_raw;
                if not_stored && !fill {
                    break 'group None;
                }
                let recompute = fill || run.recomputes || reads.iter().any(|c| c.recomputed);
                let late: Vec<(PhysicalASAPNodeId, Vec<Batch>)> = if recompute {
                    let outputs = match self.run(group, end, raw_data.clone(), views.clone(), None)
                    {
                        Ok(outputs) => outputs,
                        // A window it reads is still marked or missing.
                        Err(_) if fill => break 'group None,
                        Err(error) => return Err(error),
                    };
                    let Computed::Ran(rows) =
                        self.computed(group, (0..run.views.len()).collect(), outputs)
                    else {
                        break 'group None;
                    };
                    rows.into_iter()
                        .map(|(index, batches)| (run.views[index].node_id, batches))
                        .collect()
                } else {
                    // The windows it reads, as the change left them: the rows
                    // each gained, empty elsewhere.
                    let mut read = ViewStore::default();
                    for &view_id in &run.reads {
                        let Some((source_view, width_ms)) = self.view(view_id) else {
                            continue;
                        };
                        read.hold_for_readers(view_id, &[group]);
                        let mut window_start = range.0;
                        while window_start < end {
                            let window_end = window_start + width_ms;
                            let rows = reads
                                .iter()
                                .filter(|c| c.range_ms.1 == window_end)
                                .flat_map(|c| &c.late)
                                .find(|(v, _)| *v == view_id)
                                .map(|(_, rows)| rows.clone())
                                .unwrap_or_default();
                            read.append(source_view, (window_start, window_end), rows)?;
                            window_start = window_end;
                        }
                    }
                    if source && !late_rows.is_empty() {
                        vec![(run.views[0].node_id, late_rows.clone())]
                    } else {
                        let raw = if source {
                            raw_data.clone()
                        } else {
                            empty_raw.clone()
                        };
                        let outputs = self.run(group, end, raw, Arc::new(read), None)?;
                        let Computed::Ran(rows) =
                            self.computed(group, (0..run.views.len()).collect(), outputs)
                        else {
                            break 'group None;
                        };
                        rows.into_iter()
                            .map(|(index, batches)| (run.views[index].node_id, batches))
                            .filter(|(_, batches)| batches.iter().any(|b| b.num_rows() > 0))
                            .collect()
                    }
                };
                if late.is_empty() {
                    break 'group None;
                }
                let revision = late
                    .iter()
                    .filter_map(|(view, _)| views.window_revision(*view, end))
                    .max()
                    .map_or(0, |revision| revision + 1);
                let store = Arc::make_mut(views);
                let insert = (source && insert) || fill;
                let mut rows = Vec::new();
                for (view_id, batches) in &late {
                    let view = run
                        .views
                        .iter()
                        .find(|view| view.node_id == *view_id)
                        .expect("a view of the group");
                    let stored = if recompute {
                        store.replace_window(view, range, revision, batches.clone(), insert)?
                    } else {
                        store.merge_late(view, range, revision, batches.clone(), insert)?
                    };
                    if let Some(stored) = stored {
                        rows.push((*view_id, stored));
                    }
                }
                Some(LateMerged {
                    group,
                    range_ms: range,
                    revision,
                    rows,
                    late: if recompute { Vec::new() } else { late },
                    recomputed: recompute,
                })
            };
            if source {
                source_repaired = merged.is_some();
            }
            if source_repaired {
                let store = Arc::make_mut(views);
                for view in &run.views {
                    for _ in 0..repairs {
                        store.unmark_incomplete(view.node_id, end);
                    }
                }
            }
            changed.extend(merged);
        }
        Ok(changed)
    }

    /// Whether group `group`'s windows are computed again, not merged, when
    /// late samples come ([`Self::merge_late`]).
    pub(crate) fn recomputes(&self, group: usize) -> bool {
        self.runs[group].recomputes
    }

    /// View `id` of some group, with that group's window width.
    fn view(&self, id: PhysicalASAPNodeId) -> Option<(&MaterializedView, i64)> {
        self.runs.iter().find_map(|run| {
            run.views
                .iter()
                .find(|view| view.node_id == id)
                .map(|view| (view, run.width_ms))
        })
    }

    /// Which windows may be computed at once.
    pub(crate) fn tasks(&self) -> &RefreshTaskGraph {
        &self.tasks
    }

    /// Each refresh group's views (with their retention margin) and their
    /// output schemas, in plan order, to load them from files.
    pub(crate) fn views(&self) -> Vec<Vec<(MaterializedView, SchemaRef)>> {
        self.runs
            .iter()
            .map(|run| {
                run.views
                    .iter()
                    .filter_map(|view| {
                        let schema = run.compiled.output_schema(view.node_id as u64).ok()?;
                        Some((view.clone(), schema))
                    })
                    .collect()
            })
            .collect()
    }

    /// Refresh group `group`'s window width.
    pub(crate) fn width_ms(&self, group: usize) -> i64 {
        self.runs[group].width_ms
    }

    /// Each refresh group's window width and views, in plan order.
    pub(crate) fn groups(&self) -> Vec<(i64, Vec<PhysicalASAPNodeId>)> {
        self.runs
            .iter()
            .map(|run| (run.width_ms, run.views.iter().map(|v| v.node_id).collect()))
            .collect()
    }
}

/// The DAG's nodes by id and each node's inputs.
pub(crate) struct DagIndex<'a> {
    pub nodes: HashMap<
        PhysicalASAPNodeId,
        &'a asap_executor::planner::plan::physical_asap_dag::PhysicalASAPDAGNode,
    >,
    inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
}

impl<'a> DagIndex<'a> {
    pub(crate) fn new(dag: &'a PhysicalASAPDAG) -> Self {
        let mut inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
        for edge in &dag.edges {
            inputs.entry(edge.consumer).or_default().push(edge.producer);
        }
        Self {
            nodes: dag.nodes.iter().map(|n| (n.id, n)).collect(),
            inputs,
        }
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
            pending.extend(self.inputs.get(&id).into_iter().flatten().copied());
        }
        seen
    }

    /// The metrics a `Scan` of `dag` reads for a node off the collector:
    /// not those only `collector_views` (and the nodes below them) read.
    fn metrics_scanned_off(
        &self,
        dag: &PhysicalASAPDAG,
        collector_views: &BTreeSet<PhysicalASAPNodeId>,
    ) -> BTreeSet<String> {
        let on_collector = self.below(
            &collector_views.iter().copied().collect::<Vec<_>>(),
            &HashSet::new(),
        );
        let here: Vec<PhysicalASAPNodeId> = dag
            .nodes
            .iter()
            .map(|node| node.id)
            .filter(|id| !on_collector.contains(id))
            .collect();
        let stop: HashSet<PhysicalASAPNodeId> = collector_views.iter().copied().collect();
        asap_storage_engine::scanned_metrics(
            self.below(&here, &stop).iter().map(|id| self.nodes[id]),
        )
    }

    /// The metrics scanned below `views`, not reading through `read_views`.
    pub(crate) fn metrics_below(
        &self,
        views: &[PhysicalASAPNodeId],
        read_views: &BTreeSet<PhysicalASAPNodeId>,
    ) -> BTreeSet<String> {
        let stop: HashSet<PhysicalASAPNodeId> = read_views.iter().copied().collect();
        asap_storage_engine::scanned_metrics(
            self.below(views, &stop).iter().map(|id| self.nodes[id]),
        )
    }
}

/// `view` with its `retention_ms` extended by `margin_ms`, for the store
/// to keep its rows that much longer. The retention is not settable on a
/// `MaterializedView`, so the copy goes through its plan-file form. A view
/// kept until the plan is removed stays so.
fn with_retention_margin(
    view: &MaterializedView,
    margin_ms: u64,
) -> Result<MaterializedView, IngestionError> {
    let ViewRetention::BackFromNewestEvaluationMs(retention_ms) = view.retention() else {
        return Ok(view.clone());
    };
    let error = |e: serde_json::Error| {
        IngestionError::Unsupported(format!("materialized view {}: {e}", view.node_id))
    };
    let mut value = serde_json::to_value(view).map_err(error)?;
    value["retention_ms"] = retention_ms.saturating_add(margin_ms).into();
    serde_json::from_value(value).map_err(error)
}

/// `groups`' views as the parallelism plan's `tasks` run them: one group
/// per task, of its views in its order, refreshed as their planner group
/// is. Refuses tasks that leave out a view of `groups`, run one twice, or
/// run one that no group refreshes.
fn refresh_groups_of_tasks(
    groups: Vec<IngestionRefreshGroup>,
    tasks: &[IngestTask],
) -> Result<Vec<IngestionRefreshGroup>, IngestionError> {
    let mut planned: HashMap<PhysicalASAPNodeId, (IngestionRefresh, MaterializedView)> = groups
        .into_iter()
        .flat_map(|group| {
            let refresh = group.refresh;
            group
                .views
                .into_iter()
                .map(move |view| (view.node_id, (refresh, view)))
        })
        .collect();
    let mut run = Vec::with_capacity(tasks.len());
    for task in tasks {
        let mut refresh = None;
        let mut views = Vec::with_capacity(task.views.len());
        for id in &task.views {
            let (view_refresh, view) = planned.remove(id).ok_or_else(|| {
                IngestionError::Unsupported(format!(
                    "the parallelism plan runs view {id}, which no refresh group refreshes or another task runs"
                ))
            })?;
            if refresh.is_some_and(|refresh| refresh != view_refresh) {
                return Err(IngestionError::Unsupported(format!(
                    "the parallelism plan's task of views {:?} mixes views of different refreshes",
                    task.views
                )));
            }
            refresh = Some(view_refresh);
            views.push(view);
        }
        let refresh = refresh.ok_or_else(|| {
            IngestionError::Unsupported("the parallelism plan has a task of no view".into())
        })?;
        run.push(IngestionRefreshGroup { refresh, views });
    }
    if let Some(id) = planned.keys().min() {
        return Err(IngestionError::Unsupported(format!(
            "the parallelism plan runs no task for view {id}"
        )));
    }
    Ok(run)
}

fn gcd(a: i64, b: i64) -> i64 {
    if b == 0 {
        a.abs()
    } else {
        gcd(b, a.rem_euclid(b))
    }
}

/// One reading of both clocks of a [`WallClock`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ClockReading {
    pub wall_ms: i64,
    pub monotonic_ms: i64,
}

/// The clocks the precompute engine reads: the system's wall clock and a
/// monotonic clock (`Instant`), or for tests ones they set.
#[derive(Debug, Clone, Default)]
pub struct WallClock(Option<Arc<ManualClock>>);

/// A test's clocks, in milliseconds.
#[derive(Debug)]
struct ManualClock {
    wall_ms: AtomicI64,
    monotonic_ms: AtomicI64,
}

/// Two clocks are equal when both are the system's or one manual clock.
impl PartialEq for WallClock {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl Eq for WallClock {}

impl WallClock {
    /// For tests: clocks at `now_ms` that move only by [`Self::set`] and
    /// `Self::step_wall_clock`.
    pub fn manual(now_ms: i64) -> Self {
        Self(Some(Arc::new(ManualClock {
            wall_ms: AtomicI64::new(now_ms),
            monotonic_ms: AtomicI64::new(now_ms),
        })))
    }

    /// For tests that replay past event times as fast as they can: the
    /// time now, stopped, so a pause under load between their writes is
    /// never taken for an idle stream.
    pub fn stopped() -> Self {
        Self::manual(asap_storage_engine::wall_clock_ms())
    }

    /// Moves a manual wall clock to `now_ms`, and its monotonic clock by
    /// as much; the system clocks ignore it.
    pub fn set(&self, now_ms: i64) {
        if let Some(manual) = &self.0 {
            let before = manual.wall_ms.swap(now_ms, Ordering::SeqCst);
            manual
                .monotonic_ms
                .fetch_add(now_ms - before, Ordering::SeqCst);
        }
    }

    /// Moves a manual wall clock alone to `now_ms`, as a step of the system
    /// clock (NTP, a resumed VM) does; the system clocks ignore it. For
    /// tests.
    #[cfg(feature = "test-support")]
    pub fn step_wall_clock(&self, now_ms: i64) {
        if let Some(manual) = &self.0 {
            manual.wall_ms.store(now_ms, Ordering::SeqCst);
        }
    }

    /// Both clocks now.
    pub(crate) fn read(&self) -> ClockReading {
        ClockReading {
            wall_ms: self.now_ms(),
            monotonic_ms: self.monotonic_ms(),
        }
    }

    /// Milliseconds since the Unix epoch.
    pub fn now_ms(&self) -> i64 {
        match &self.0 {
            Some(manual) => manual.wall_ms.load(Ordering::SeqCst),
            None => asap_storage_engine::wall_clock_ms(),
        }
    }

    /// Milliseconds on a clock that only moves forward, at the rate of real
    /// time, whatever steps the wall clock takes: only differences of two
    /// readings mean anything.
    pub fn monotonic_ms(&self) -> i64 {
        match &self.0 {
            Some(manual) => manual.monotonic_ms.load(Ordering::SeqCst),
            None => {
                static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
                let start = *START.get_or_init(std::time::Instant::now);
                i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::test_planning::one_query_plan;
    use asap_executor::planner::ir::{NonASAPOp, Operator};

    use super::*;

    /// A raw-data `Scan` read both through a `TimeRange` and whole (here,
    /// as a root of its own) keeps every sample, as the Planner's
    /// `raw_data_retention()` says, whatever `retention_ms` its bounded
    /// reader gave it.
    #[test]
    fn raw_data_retention_is_the_planners() {
        let mut plan = one_query_plan("quantile_over_time(0.99, data[5m])", true);
        let scan = plan
            .dag
            .nodes
            .iter()
            .find(|node| matches!(node.payload, Operator::NonASAP(NonASAPOp::Scan { .. })))
            .expect("a query-time Scan");
        assert!(scan.retention_ms.is_some());
        plan.dag.roots.push(scan.id);
        plan.query_texts.push("data".into());
        let retention = plan.dag.raw_data_retention().unwrap();
        assert_eq!(retention.len(), 1);
        assert_eq!(retention[0].lookback_ms(), None);

        let (ingestion, _) = Ingestion::new(
            &plan.dag,
            &plan.materialized_views().unwrap(),
            plan.ingestion_refresh_groups().unwrap(),
            &asap_planner::plan_parallelism(&plan, &Default::default())
                .unwrap()
                .ingest
                .tasks,
            IngestionOptions::default(),
            Limits { max_bytes: 1 << 30 },
            &CollectorViewOptions::default(),
        )
        .unwrap();
        assert_eq!(
            ingestion.raw_data_retention_ms,
            HashMap::from([("data".to_string(), None)])
        );
    }

    /// The ingestion of `query` over `data` with no raw data retained, which
    /// must plan one group refreshed once over `(60 s, 120 s]`, its stream
    /// declared to start at 0.
    fn refreshed_once(query: &str) -> Ingestion {
        let plan = one_query_plan(query, false);
        let groups = plan.ingestion_refresh_groups().unwrap();
        let once = |group: &IngestionRefreshGroup| {
            matches!(group.refresh, IngestionRefresh::Once(window)
                if (window.start_ms, window.end_ms) == (60_000, 120_000))
        };
        assert!(groups.iter().all(once), "{groups:?}");
        let (ingestion, _) = Ingestion::new(
            &plan.dag,
            &plan.materialized_views().unwrap(),
            groups,
            &asap_planner::plan_parallelism(&plan, &Default::default())
                .unwrap()
                .ingest
                .tasks,
            IngestionOptions {
                allowed_lateness_ms: 0,
                stream_start_ms: Some(0),
                ..IngestionOptions::default()
            },
            Limits { max_bytes: 1 << 30 },
            &CollectorViewOptions::default(),
        )
        .unwrap();
        ingestion
    }

    /// Routes a sample of `data` at each second of `seconds`, and takes in
    /// what was routed with the clock at the newest: what was routed, and
    /// the ends of the windows that closed.
    fn sample_seconds(
        ingestion: &mut Ingestion,
        seconds: impl Iterator<Item = i64>,
    ) -> (Routed, Vec<i64>) {
        let labels = asap_storage_engine::intern_pairs(&[("__name__", "data")]);
        let samples: Vec<RawSample> = seconds
            .map(|s| RawSample {
                labels,
                timestamp_ms: s * 1_000,
                value: 1.0,
            })
            .collect();
        let now_ms = samples.last().expect("a sample").timestamp_ms;
        let routed = ingestion.routing().route(samples, now_ms);
        ingestion.observe(&routed.first_seen);
        ingestion.advance_clock(now_ms);
        ingestion.advance_newest_sample(routed.newest_ms);
        ingestion.sample_arrived(ClockReading {
            wall_ms: now_ms,
            monotonic_ms: now_ms,
        });
        let closed = ingestion.close().iter().map(|w| w.end_ms).collect();
        (routed, closed)
    }

    /// The raw-sample cutoff of `data`: at most the watermark, 1 ms before the
    /// newest sample.
    fn cutoff_ms(ingestion: &Ingestion) -> Option<i64> {
        ingestion.routing().cutoffs["data"]
    }

    /// A group refreshed once keeps the raw samples of its window, and takes
    /// late ones, until the watermark is the retention margin past its end:
    /// none before the window, and none after. Samples before the window
    /// are not late, so the watermark follows them. It closes its window
    /// once, and an idle stream does not close it again.
    #[test]
    fn a_group_refreshed_once_keeps_raw_samples_until_the_margin_past_its_end() {
        let mut ingestion = refreshed_once("sum_over_time(data[1m] @ 120)");
        assert_eq!(ingestion.options.view_retention_margin_ms, 60_000);
        let (routed, closed) = sample_seconds(&mut ingestion, 1..=30);
        assert_eq!((routed.stats.samples_accepted, closed.len()), (30, 0));
        let (routed, _) = sample_seconds(&mut ingestion, 31..=40);
        assert_eq!(routed.stats.samples_accepted, 10);
        assert!(routed.late.is_empty(), "{:?}", routed.late);
        assert_eq!(cutoff_ms(&ingestion), Some(39_999));

        let (_, closed) = sample_seconds(&mut ingestion, 41..=119);
        assert!(closed.is_empty(), "{closed:?}");
        assert_eq!(cutoff_ms(&ingestion), Some(60_000));

        let (_, closed) = sample_seconds(&mut ingestion, 120..=180);
        assert_eq!(closed, [120_000]);
        assert_eq!(cutoff_ms(&ingestion), Some(60_000));
        let (routed, _) = sample_seconds(&mut ingestion, [50, 100, 181].into_iter());
        let late: Vec<i64> = routed.late.iter().map(|(_, s)| s.timestamp_ms).collect();
        assert_eq!(late, [100_000]);
        assert_eq!(cutoff_ms(&ingestion), Some(180_999));

        let (routed, closed) = sample_seconds(&mut ingestion, [100, 1_000].into_iter());
        assert!(routed.late.is_empty(), "{:?}", routed.late);
        assert_eq!(routed.stats.samples_dropped_late, 1);
        assert!(closed.is_empty(), "{closed:?}");
        assert_eq!(cutoff_ms(&ingestion), Some(999_999));
        assert!(!ingestion.idle_closes_at(10_000_000));
    }
}
