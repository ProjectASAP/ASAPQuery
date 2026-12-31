//! What a deployment runtime keeps for an installed physical ASAP DAG: its
//! materialized views ([`PhysicalASAPDAG::materialized_views`]) and how far
//! back it keeps each raw-data source for raw-data scans
//! ([`PhysicalASAPDAG::raw_data_retention`]), derived from the DAG and the
//! `retention_ms` Stage 3 sets on its materialized nodes and query-time
//! `Scan`s, which these functions check.
//!
//! A **materialized view** is a node whose output is materialized across
//! evaluations: its lifetime is `AcrossEvaluations`, at ingestion time or
//! at query time, and it carries its `retention_ms`. A node materialized for
//! `OneEvaluation` is not a view: its output is discarded after one
//! evaluation. A runtime that shares such a node among the query runs of
//! one evaluation binds it as the slot
//! [`MaterializedView::one_evaluation_result`].
//!
//! ## The time-indexed store
//!
//! A runtime keeps every view, and the raw data of every raw-data `Scan`,
//! in one time-indexed, append-only store: a `SummaryTumblingWindowChain`'s
//! rows by the end of their window, any other view's state by the interval
//! of data it summarizes, raw rows by their time. Each is read only through
//! the `TimeRange` and `TimeShift` nodes above it, which select rows by time:
//! over a chain, `TimeRange(W)` over shifts summing to `o` selects, at
//! evaluation time `T`, the windows ending in `(T - o - W, T - o]`. A node's
//! `retention_ms` is how far back from the newest evaluation time its rows
//! are kept; it covers what those `TimeRange`s and `TimeShift`s above it
//! read back (`o + W`), which [`PhysicalASAPDAG::materialized_views`] and
//! [`PhysicalASAPDAG::raw_data_retention`] check, and older rows are dropped.
//!
//! ## Refreshing a view
//!
//! The views are in dependency order: every view a refresh reads is listed
//! before it. A runtime refreshes a view once all of its inputs are
//! complete: each raw-data window's samples have arrived (sealed) and each
//! view it reads is refreshed. It compiles the DAG with the executor for
//! that view's node (for a view refreshed at ingestion, together with the
//! rest of its refresh group, below), with each view it reads that the run
//! does not refresh as a materialized view slot and raw data read by
//! `Source` at each `Scan`. It refreshes the view in an ingestion run
//! ([`MaterializedViewRefresh::AtIngestion`]) or in the query run of the
//! evaluation that first reads it ([`MaterializedViewRefresh::OnFirstRead`])
//! and appends the result to the store. An ingestion run over
//! `(window_start_ms, window_end_ms]` refreshes the windows ending at
//! `window_end_ms`: a chain builds its window ending there, each
//! `TimeRange(w)` keeps `(window_end_ms - w, window_end_ms]` whatever the
//! shifts below it, and each view it reads is read for the window ending
//! there. A view refreshed in an ingestion run therefore reads windows that
//! all end at one offset before the evaluation; a DAG with one that does
//! not is refused
//! ([`InstallableDagError::IngestionBuildReadsWindowsOfDifferentOffsets`]).
//! A query run binds the views it reaches from the roots without passing
//! another view; a view only other views read is read through them.
//!
//! ## Refresh groups
//!
//! Views refreshed in an ingestion run are refreshed by **refresh group**
//! ([`PhysicalASAPDAG::ingestion_refresh_groups`]): the views whose windows
//! have one width `W` and end at one offset `p` modulo `W` (their
//! [`RefreshWindow`]; a view with an unbounded window is a group of its
//! own). A chain's window is one of its tumbling windows. A runtime
//! refreshes a group with one ingestion run per window `(e - W, e]`, `e ≡ p
//! (mod W)`, whose roots are the views of the group; a view of the group a
//! root reads is computed in the run, and views of other groups are
//! materialized view slots. A node several roots share runs once per run,
//! so a `Scan` below two chains of equal width reads each window's raw data
//! once. Stage 3's cost assumes this grouping; a runtime that splits a group
//! computes the same states at a higher cost than priced.
//!
//! ## Identifying a view
//!
//! Within one installed plan a view is `(plan_id, node_id)`
//! ([`MaterializedView::plan_id`]). What its stored state is, in any plan,
//! is its [`ViewStateKey`] ([`MaterializedView::view_state_key`]): what it
//! computes, the format its state is written in ([`STATE_FORMAT_VERSION`]),
//! the view node's own window and its θ. Its `coverage` adds which rows
//! went in (the selection, with time relative to the evaluation time).
//! Two views with the same key and the same concrete selection (relative
//! time made absolute at an evaluation) hold the same state, so a runtime
//! may store it once.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::physical_asap_dag::{PhysicalASAPDAGValidationError, PhysicalASAPNodeId, ViewCoverage};
use super::time_window::{self, AbsoluteWindow, TimeIndexedPlan, TimeWindow};
use crate::ir::operator::arguments::Source;
use crate::plan::{EvaluationGrid, LogicalProperties};

/// One materialized view of a DAG: what its stored state is, what it is
/// refreshed from, when, and for how long it is retained.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializedView {
    /// The node whose output is materialized.
    pub node_id: PhysicalASAPNodeId,
    /// The plan it belongs to (`PhysicalASAPDAG::plan_id`): with
    /// `node_id`, its address in one installed plan.
    pub(crate) plan_id: String,
    /// What its stored state is, in any plan: from the view node alone.
    pub(crate) view_state_key: ViewStateKey,
    /// Which run refreshes it.
    pub(crate) refresh: MaterializedViewRefresh,
    /// What it computes and which rows went in: the node's logical
    /// aggregate coverage.
    pub(crate) coverage: ViewCoverage,
    /// What its refresh reads.
    pub inputs: MaterializedViewInputs,
    /// How far back from the newest evaluation time its stored rows are
    /// kept: the node's `retention_ms`, at least how far back the
    /// `TimeRange`s and `TimeShift`s above it read. `None` for a view
    /// refreshed once ([`IngestionRefresh::Once`]): kept until the plan is
    /// removed, whatever the node's `retention_ms`.
    pub(crate) retention_ms: Option<u64>,
}

impl MaterializedView {
    /// Which run refreshes it.
    pub fn refresh(&self) -> MaterializedViewRefresh {
        self.refresh
    }

    /// How long a runtime keeps its stored rows.
    pub fn retention(&self) -> ViewRetention {
        match self.retention_ms {
            Some(ms) => ViewRetention::BackFromNewestEvaluationMs(ms),
            None => ViewRetention::UntilPlanRemoved,
        }
    }

    /// The plan the view belongs to (`PhysicalASAPDAG::plan_id`): with
    /// `node_id`, its address in one installed plan.
    pub fn plan_id(&self) -> &str {
        &self.plan_id
    }

    /// What its stored state is, in any plan: a store keys states by it
    /// and the concrete selection.
    pub fn view_state_key(&self) -> &ViewStateKey {
        &self.view_state_key
    }

    /// What it computes and which rows went in.
    pub fn coverage(&self) -> &ViewCoverage {
        &self.coverage
    }

    /// The view with its rows kept `margin_ms` longer than its retention,
    /// for a runtime that answers evaluations slightly behind the newest
    /// one. A view kept until the plan is removed stays so.
    pub fn with_retention_extended_by(mut self, margin_ms: u64) -> Self {
        self.retention_ms = self
            .retention_ms
            .map(|retention_ms| retention_ms.saturating_add(margin_ms));
        self
    }

    /// The view slot a runtime binds a query-time `OneEvaluation` node of
    /// plan `plan_id` as, when several query runs of one evaluation read
    /// it: refreshed on first read, kept for that evaluation only
    /// (`retention_ms` 0), reading no view, with a state key and coverage
    /// that name only that node.
    pub fn one_evaluation_result(plan_id: &str, node_id: PhysicalASAPNodeId) -> Self {
        let definition_id = format!("one-evaluation-result-{node_id}");
        MaterializedView {
            node_id,
            plan_id: plan_id.to_owned(),
            view_state_key: ViewStateKey {
                definition_id: definition_id.clone(),
                state_format_version: STATE_FORMAT_VERSION,
                window: None,
                logical_properties: LogicalProperties::of_parameters(None),
            },
            refresh: MaterializedViewRefresh::OnFirstRead,
            coverage: ViewCoverage {
                definition_id,
                selection: Vec::new(),
            },
            inputs: MaterializedViewInputs {
                materialized_views: Vec::new(),
            },
            retention_ms: Some(0),
        }
    }
}

/// How long a runtime keeps a view's stored rows
/// ([`MaterializedView::retention`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewRetention {
    /// The rows ending in `(newest evaluation - ms, newest evaluation]`:
    /// the node's `retention_ms`.
    BackFromNewestEvaluationMs(u64),
    /// Its one state, until the plan is removed: a view refreshed once
    /// ([`IngestionRefresh::Once`]), which every evaluation reads whatever
    /// its time. A runtime ignores the node's `retention_ms` (the one output
    /// Stage 3 costs); the view's JSON has `retention_ms: null`.
    UntilPlanRemoved,
}

/// What a view's refresh reads, each bound as a source of the refresh;
/// the raw data it scans is read by `Source` through the windows below it
/// ([`PhysicalASAPDAG::refresh_window`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializedViewInputs {
    /// The views it reads, by node id, in node order; each is listed before
    /// it in [`PhysicalASAPDAG::materialized_views`].
    pub materialized_views: Vec<PhysicalASAPNodeId>,
}

/// Which run refreshes a materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaterializedViewRefresh {
    /// Refreshed at ingestion time (materialized at ingestion time): the runtime runs the
    /// node in an ingestion run once its inputs are complete (its windows'
    /// samples have arrived and the views it reads are refreshed), and
    /// keeps the result.
    AtIngestion,
    /// Refreshed at query time and materialized across evaluations
    /// (query-time `AcrossEvaluations`): when an evaluation reads this
    /// view for a selection it has not been refreshed for yet, the runtime
    /// runs the node in a query run over its inputs, keeps the result, and
    /// binds it like a view refreshed at ingestion.
    OnFirstRead,
}

/// The windows an ingestion run refreshes for a view
/// ([`PhysicalASAPDAG::refresh_window`]): those `width_ms` wide that end
/// `phase_ms` (`< width_ms`) after a multiple of `width_ms`, relative to the
/// evaluation time. Views refreshed at ingestion with one refresh window
/// are refreshed together, in one ingestion run per window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RefreshWindow {
    /// Width of each window.
    pub width_ms: u64,
    /// Where each window ends, modulo `width_ms`.
    pub phase_ms: u64,
}

impl RefreshWindow {
    /// The refresh window of `window`: `(length_ms,
    /// ends_before_evaluation_ms mod length_ms)`; `None` for an empty
    /// window.
    pub fn of_window(window: TimeWindow) -> Option<Self> {
        let phase_ms = window
            .ends_before_evaluation_ms
            .checked_rem(window.length_ms)?;
        Some(RefreshWindow {
            width_ms: window.length_ms,
            phase_ms,
        })
    }

    /// The refresh window of `node`, stored at ingestion time in `plan`:
    /// that of the smallest window holding every window its result is
    /// computed from ([`time_window::windows_computed_from`]). A
    /// `SummaryTumblingWindowChain` of width `w` over shifts summing to `s`
    /// is `(w, s mod w)`; any other node takes the union of the windows
    /// below it (each `TimeRange`'s, and each chain's reached without
    /// passing one). `None` when that window is unbounded (none below it,
    /// or an `@` anchor below a window) or empty. One rule for the
    /// installed plan ([`PhysicalASAPDAG::refresh_window`]), Stage 2's
    /// output (`PhysicalASAPMemoCandidates`, which Stage 3 selects from)
    /// and the cost model.
    ///
    /// Example: `sum(TimeRange(5m))` is `(5m, 0)` whatever grid reads it; a
    /// chain of 60 s windows over `TimeShift(30s)` is `(60s, 30s)`.
    pub fn computed_from<P: TimeIndexedPlan>(plan: &P, node: P::Node) -> Option<Self> {
        time_window::windows_computed_from(plan, node)?
            .into_iter()
            .reduce(TimeWindow::union)
            .and_then(Self::of_window)
    }
}

/// The time one ingestion-time execution of `node` in `plan` covers, by the
/// rule the installed plan refreshes it on
/// ([`PhysicalASAPDAG::ingestion_refresh`]): its refresh window's width
/// ([`RefreshWindow::computed_from`]), or, for a node refreshed once, its
/// absolute window's ([`time_window::absolute_window_computed_from`]).
/// `None` when neither bounds it. One rule for the cost model, Stage 3 and
/// the installed plan.
///
/// A node refreshed once keeps one output of this width, and runs its one
/// build once per plan lifetime
/// (`asap_cost::plan::execution_demand::once_build_executions_per_second`).
///
/// Example: `sum(TimeRange(5m))` 300,000; `sum(TimeRange(2m))` over
/// `TimeShift(@ 3420)` 120,000.
pub fn ingestion_window_ms<P: TimeIndexedPlan>(plan: &P, node: P::Node) -> Option<u64> {
    match IngestionRefresh::computed_from(plan, node) {
        IngestionRefresh::Periodic(window) => Some(window.width_ms),
        IngestionRefresh::Once(window) => Some(window.width_ms()),
        IngestionRefresh::NoWindow => None,
    }
}

/// The times a refresh window ends at: every `width_ms`, at `phase_ms`.
///
/// Example: `RefreshWindow { width_ms: 300_000, phase_ms: 0 }`, the
/// refresh of `sum(TimeRange(5m))`, ends every 5 min at phase 0.
impl From<RefreshWindow> for EvaluationGrid {
    fn from(window: RefreshWindow) -> Self {
        EvaluationGrid {
            period_ms: window.width_ms,
            phase_ms: window.phase_ms,
        }
    }
}

/// The ingestion runs that refresh a view ([`PhysicalASAPDAG::ingestion_refresh`]).
///
/// Example: `sum(TimeRange(5m))` is `Periodic((5m, 0))`; `sum(TimeRange(2m))`
/// over `TimeShift(@ 3420)` is `Once((3_300_000, 3_420_000])`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IngestionRefresh {
    /// One ingestion run per window of this refresh window, for as long as
    /// the plan is installed.
    Periodic(RefreshWindow),
    /// One ingestion run over this window, once ingestion has sealed its
    /// end (its rows have arrived); its state is never refreshed again and
    /// is kept until the plan is removed. A view read under an absolute `@`
    /// anchor. An evaluation before the run is not ready: there is no
    /// state to answer from, and a runtime does not answer from part of the
    /// window. A runtime refuses the plan at install when the window starts
    /// before the rows it ingests and it keeps no raw data covering the
    /// window: no ingestion run would see those rows
    /// ([`PhysicalASAPDAG::raw_data_retention`] keeps none for the build).
    Once(AbsoluteWindow),
    /// No ingestion run refreshes it: its window is unbounded, empty, or
    /// read under different anchors. A group of its own.
    NoWindow,
}

impl IngestionRefresh {
    /// The ingestion runs that refresh `node` in `plan`: one per window of
    /// its refresh window ([`RefreshWindow::computed_from`]), else one over
    /// the non-empty absolute window it is computed from
    /// ([`time_window::absolute_window_computed_from`]). One rule for the
    /// installed plan ([`PhysicalASAPDAG::ingestion_refresh`]), Stage 2's
    /// output and the cost model ([`ingestion_window_ms`]).
    pub fn computed_from<P: TimeIndexedPlan>(plan: &P, node: P::Node) -> Self {
        if let Some(window) = RefreshWindow::computed_from(plan, node) {
            return Self::Periodic(window);
        }
        match time_window::absolute_window_computed_from(plan, node) {
            Some(window) if window.width_ms() > 0 => Self::Once(window),
            Some(_) | None => Self::NoWindow,
        }
    }
}

/// The views refreshed at ingestion that share one refresh
/// ([`PhysicalASAPDAG::ingestion_refresh_groups`]). A runtime refreshes
/// them with one ingestion run per window `(e - W, e]` of a periodic
/// refresh, or one run over the window of a refresh once; the run's roots
/// are its views, and a view of the group a root reads is computed in the
/// run.
#[derive(Debug, Clone, PartialEq)]
pub struct IngestionRefreshGroup {
    /// The refresh of every view of the group; a `NoWindow` view is a
    /// group of its own.
    pub refresh: IngestionRefresh,
    /// The views, in dependency order.
    pub views: Vec<MaterializedView>,
}

/// How far back from the evaluation time a runtime keeps a raw-data source
/// for the DAG's raw-data scans ([`PhysicalASAPDAG::raw_data_retention`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawDataRetention {
    /// The source.
    pub(crate) source: Source,
    /// The longest `retention_ms` of a raw-data `Scan` of it; `None` when
    /// one reads it unbounded (every row the source holds).
    pub(crate) lookback_ms: Option<u64>,
}

#[cfg(any(test, feature = "test-support"))]
impl RawDataRetention {
    pub fn new(source: Source, lookback_ms: Option<u64>) -> Self {
        Self {
            source,
            lookback_ms,
        }
    }
}

impl RawDataRetention {
    /// The source.
    pub fn source(&self) -> &Source {
        &self.source
    }

    /// The longest `retention_ms` of a raw-data `Scan` of it; `None` when
    /// one reads it unbounded.
    pub fn lookback_ms(&self) -> Option<u64> {
        self.lookback_ms
    }
}

/// Why a runtime cannot install a DAG: a materialized view or a raw-data
/// window it cannot derive.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum InstallableDagError {
    /// Bad input: the DAG is not a valid physical ASAP DAG.
    #[error("invalid physical ASAP DAG: {0}")]
    InvalidDag(#[from] PhysicalASAPDAGValidationError),
    /// Unsatisfiable request: the DAG reads raw data through `TimeRange`
    /// `time_range_node_id` in a shape whose window is not a fixed offset
    /// from the evaluation time nor fixed by one `@ <t>` (`reason`: a
    /// subquery or a `TimeShift` above it, or an `@` anchor below a chain or
    /// a range read through a subquery), or that ends after the evaluation
    /// (a negative offset below it), which no ingestion run can refresh in
    /// time. Not supported yet.
    #[error("raw-data window of node {time_range_node_id} is unsupported: {reason}")]
    UnsupportedRawDataWindow {
        time_range_node_id: PhysicalASAPNodeId,
        reason: &'static str,
    },
    /// Unsatisfiable request: view `node_id`'s refresh reads a source
    /// `Scan` other than through a raw-data `TimeRange` (e.g. a whole SQL
    /// table), which a runtime cannot feed it.
    #[error("materialized view {node_id} reads a source outside a raw-data window")]
    ViewReadsUnwindowedSource { node_id: PhysicalASAPNodeId },
    /// Unsatisfiable request: view `node_id` is not a summary state with a
    /// coverage (`reason`), so a runtime cannot say what it stores.
    #[error("materialized view {node_id} has no aggregate coverage: {reason}")]
    ViewWithoutCoverage {
        node_id: PhysicalASAPNodeId,
        reason: String,
    },
    /// Unsatisfiable request: view `node_id` is refreshed in an ingestion
    /// run but reads windows that end at different offsets before the
    /// evaluation (`end_offsets_ms`): its raw-data windows and the windows
    /// the views it reads summarize. An ingestion run refreshes the windows
    /// ending at its `window_end_ms` (each `TimeRange(w)` keeps
    /// `(window_end_ms - w, window_end_ms]`, and each view it reads is
    /// read for the window ending there), so no one run refreshes them
    /// all; a runtime cannot build this plan.
    #[error(
        "materialized view {node_id} is built in an ingestion run from windows ending at \
         different offsets {end_offsets_ms:?} ms before the evaluation, which no one \
         ingestion run builds"
    )]
    IngestionBuildReadsWindowsOfDifferentOffsets {
        node_id: PhysicalASAPNodeId,
        end_offsets_ms: Vec<u64>,
    },
    /// Unsatisfiable request: view `node_id` is refreshed in an ingestion
    /// run but reads a window under an absolute `@` beside a window under
    /// another anchor or offset, or relative to the evaluation time: no one
    /// ingestion run, periodic or once, builds them all.
    #[error(
        "materialized view {node_id} is built in an ingestion run from a window under an @ \
         anchor and a window under another anchor or offset, or relative to the evaluation \
         time, which no one ingestion run builds"
    )]
    IngestionBuildReadsWindowsOfDifferentAnchors { node_id: PhysicalASAPNodeId },
    /// Bad input (a plan file): view `node_id` has no `retention_ms`.
    #[error("materialized view {node_id} has no retention_ms")]
    ViewWithoutRetention { node_id: PhysicalASAPNodeId },
    /// Bad input (a plan file): view `node_id` is retained for less than the
    /// `TimeRange`s and `TimeShift`s above it read back, so a later
    /// evaluation would miss its rows.
    #[error("materialized view {node_id} is retained for less than its consumers read back")]
    ViewRetentionTooShort { node_id: PhysicalASAPNodeId },
    /// Bad input (a plan file): raw-data `Scan` `node_id` reads a bounded
    /// window but has no `retention_ms`.
    #[error("query-time scan {node_id} reads a bounded window but has no retention_ms")]
    ScanWithoutRetention { node_id: PhysicalASAPNodeId },
    /// Bad input (a plan file): raw-data `Scan` `node_id` keeps its rows
    /// for less than its consumers' window reaches back.
    #[error("query-time scan {node_id} is retained for less than its window reaches back")]
    ScanRetentionTooShort { node_id: PhysicalASAPNodeId },
}

mod raw_data;
mod view_state_key;
mod views;

pub use view_state_key::{ViewStateKey, ViewWindow, STATE_FORMAT_VERSION};
