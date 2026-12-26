//! Collector views (docs/design/collector-sketch-ingest.md, §6): views of the
//! installed plan a collector builds, whose windowed states arrive over
//! OTLP ([`ViewStateBatch`], read from the OTLP adapter's view metrics by
//! [`view_states_of`]) instead of being computed here.
//!
//! A state goes through three steps:
//!
//! 1. [`CollectorViews::check`], on the HTTP thread: finds the view by its
//!    view state key (stable across plans: a collector still on an earlier
//!    plan feeds the views the installed plan kept; the state's plan id and
//!    node id are not matched), checks its metric name and window, interns
//!    the series as a raw sample's, and decodes the state bytes into the
//!    view's kernel: a sketch's ASAPv1 bytes, or an exact accumulator's
//!    record in the executor's view layout ([`StateDecoder`]). A state
//!    failing a check is rejected with a reason.
//! 2. [`Staging::stage`], on the ingest coordinator: each record is
//!    checked against its `(view, series, window)` state sequences (§8): a full
//!    of a new collector instance id starts a state sequence, a delta onto its state sequence's
//!    last applied record continues it, and either is merged into the
//!    series' state (staged, or, for a committed window still kept, merged
//!    into it later: [`crate::ingestion::Precompute::merge_late`]). A
//!    record already applied is a duplicate. A delta that comes before its
//!    base (a collector exporting concurrently, or retrying) is held,
//!    waiting for its base while its window is kept, and applied when its
//!    base is. A closed window with a held record (held after the window
//!    closed, or when it closes: [`Staging::mark_held_at_close`]) is marked
//!    incomplete ([`crate::ingestion::Precompute::mark_incomplete`], kept
//!    in the view files across a restart), so no query answers from it;
//!    once its held records have all applied, the mark is taken back after
//!    the window's late states merge. One instance holds at most a fixed
//!    number of records; one past that is dropped, and its window marked
//!    incomplete for good. So is the window of a state of an installed
//!    view rejected for its name or bytes, or one that does not merge; its
//!    later records are dropped. A state of a window past retention is
//!    dropped as late.
//! 3. The windows a request staged close when the request ends
//!    ([`crate::ingestion`]): their staged states become the window's rows
//!    ([`CollectorViews::rows`]), committed by the precompute committer as
//!    a computed window is, and the request is answered once they are. A
//!    window with no state is stored empty, and later states merge into
//!    it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use asap_collector_contract::exact_state::{frame_exact_state, unframe_exact_state};
use asap_collector_contract::view_match::{distinct_match_keys, ViewMatchKey};
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_executor::arrow::buffer::{Buffer, ScalarBuffer};
use asap_executor::planner::ir::schema::FieldDataType;
use asap_executor::planner::ir::{ASAPOp, Operator};
use asap_executor::planner::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_executor::planner::summary_type::ExactKind;
use asap_executor::summary_kernels::factory::create_planner_accumulator;
use asap_executor::values::{Batch, SchemaRef, StateColumn, Value};
use asap_executor::AggregateCore;
use asap_self_instrumentation::Metrics;
use asap_storage_engine::Asapv1Decoder;
use asap_storage_engine::{ColumnKind, Series, MAX_TIME_MS};

use crate::ingestion::{ClosedWindow, Computed, DagIndex, Ingestion, Precompute};

mod staging;
mod view_metrics;
mod view_states;

pub use view_metrics::{CollectorPointSeries, CollectorStatePoint, CollectorViewMetric};

pub use view_states::{
    view_states_of, CollectorSeriesStates, CollectorViewStates, ViewIdentityError, ViewStateBatch,
    WindowState,
};

pub(crate) use staging::{ArrivedState, StagedState, Staging};

/// Which views of the installed plan a collector builds, and how long after
/// a window's end, with no state arriving, it closes on the clock.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorViewOptions {
    /// The plan the views were cut from (`PhysicalASAPDAG::plan_id()`):
    /// installing another plan is refused. `None`: not checked.
    pub plan_id: Option<String>,
    pub views: BTreeSet<PhysicalASAPNodeId>,
    /// The collector's declared window close delay plus the clock-skew
    /// allowance, on the monotonic clock. While no state arrives, a window
    /// closes once its end plus this has passed, counted from the newest
    /// state's window (states of it coming later merge in).
    pub close_wait_ms: u64,
    /// The match keys of the collector views of the plan installed before
    /// this one: a collector instance that has not reloaded the plan still
    /// sends states under them. Empty: none known.
    pub previous_plan_match_keys: Vec<ViewMatchKey>,
}

/// The default collector's window close delay.
const DEFAULT_WINDOW_CLOSE_DELAY_MS: u64 = 6_000;

/// What the idle close allows for clock skew between the collector and
/// the data plane, on top of the collector's close delay.
const CLOCK_SKEW_ALLOWANCE_MS: u64 = 2_000;

impl Default for CollectorViewOptions {
    /// No collector views; today's collector closes a window 6 s after its
    /// end, plus the skew allowance.
    fn default() -> Self {
        Self {
            plan_id: None,
            views: BTreeSet::new(),
            close_wait_ms: DEFAULT_WINDOW_CLOSE_DELAY_MS + CLOCK_SKEW_ALLOWANCE_MS,
            previous_plan_match_keys: Vec::new(),
        }
    }
}

impl From<&CollectorViewsFile> for CollectorViewOptions {
    /// The collector views a collector-views file lists, of its plan;
    /// windows close on the clock after the collector's declared close
    /// delay plus the skew allowance.
    fn from(file: &CollectorViewsFile) -> Self {
        Self {
            plan_id: Some(file.plan_id.clone()),
            views: file.dag.roots.iter().copied().collect(),
            close_wait_ms: file
                .window_close_delay_ms
                .saturating_add(CLOCK_SKEW_ALLOWANCE_MS),
            previous_plan_match_keys: Vec::new(),
        }
    }
}

/// Why a state was rejected, as `asap_collector_states_rejected_total`'s
/// `reason`.
pub(crate) mod reject {
    /// No collector view of the installed plan has this view state key.
    pub(crate) const UNKNOWN_VIEW: &str = "unknown_view";
    /// The series' metric (`__name__`) is not the one the view's `Scan`
    /// reads.
    pub(crate) const NAME: &str = "name";
    /// The window is not one of the view's, or too far ahead of the clock.
    pub(crate) const WINDOW: &str = "window";
    /// The bytes are not a state of the view's kernel.
    pub(crate) const DECODE: &str = "decode";
    /// The state does not merge with the one staged for its series and
    /// window.
    pub(crate) const MERGE: &str = "merge";
}

/// What happened to a batch's states.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectorStateIngestReport {
    /// Rejected, by reason (`reject`). The other outcomes are counted
    /// only in the `asap_collector_states_total` metric.
    pub rejected: BTreeMap<&'static str, u64>,
}

impl CollectorStateIngestReport {
    /// States rejected for any reason.
    pub fn rejected_total(&self) -> u64 {
        self.rejected.values().sum()
    }
}

impl std::ops::AddAssign for CollectorStateIngestReport {
    fn add_assign(&mut self, other: Self) {
        for (reason, count) in other.rejected {
            *self.rejected.entry(reason).or_default() += count;
        }
    }
}

/// What happened to a staged state (`asap_collector_states_total`'s
/// `outcome`) or a window (`asap_collector_view_windows_total`'s `outcome`:
/// [`COMMITTED`](outcome::COMMITTED), [`EMPTY`](outcome::EMPTY)).
pub(crate) mod outcome {
    pub(crate) const STAGED: &str = "staged";
    pub(crate) const DUPLICATE: &str = "duplicate";
    pub(crate) const MERGED: &str = "merged";
    /// Of a closed window still kept: merged into it (or stored with it).
    pub(crate) const MERGED_LATE: &str = "merged_late";
    /// Its window was past its view's retention when it arrived.
    pub(crate) const DROPPED_LATE: &str = "dropped_late";
    /// Held for its base (counted again when applied or dropped).
    pub(crate) const HELD: &str = "held";
    /// Dropped for a broken state sequence: held past the byte cap,
    /// held for a window marked incomplete for good, or of such a window.
    pub(crate) const INCOMPLETE: &str = "incomplete";
    /// Staged for a window skipped as past the view's retention.
    pub(crate) const EXPIRED: &str = "expired";
    /// A window committed with its staged states.
    pub(crate) const COMMITTED: &str = "committed";
    /// A window with no state at commit: stored empty.
    pub(crate) const EMPTY: &str = "empty";
}

/// One installed collector view.
struct CollectorView {
    group: usize,
    /// The metric its `Scan` reads: its rows' `__name__`.
    source_metric: String,
    width_ms: i64,
    decoder: StateDecoder,
    /// Its rows' schema, and where the window end, the series identity
    /// and the state are.
    schema: SchemaRef,
    state_column: usize,
    /// Every other column, as [`asap_storage_engine::column_kind`] reads it: the
    /// window end (`Time`), the series identity, and the labels it keeps
    /// beside it (a grouped query's chain keeps its grouping labels).
    columns: Vec<(usize, ColumnKind)>,
}

/// The most windows of an installed view one state sent under an old key
/// marks incomplete: a state's window is at most this many of the view's
/// (a key change that narrowed the window that much), and a longer one,
/// which no collector sends, marks none.
const MAX_INCOMPLETE_WINDOWS_PER_STATE: i64 = 1024;

/// How a collector view's state bytes are read into its kernel.
enum StateDecoder {
    /// A sketch: `asap_sketchlib`'s ASAPv1 bytes.
    Asapv1(Asapv1Decoder),
    /// An exact accumulator (`Sum`, `Count`, `Min`, `Max`) of `family`:
    /// the shared contract's exact state header for `kind`
    /// ([`asap_collector_contract::exact_state`]), then its one record in
    /// the executor's view layout (`StateColumn::view_bytes`).
    ViewLayout {
        family: FieldDataType,
        kind: ExactKind,
    },
}

impl StateDecoder {
    /// The state `bytes` encode; `None` when they are not one state of the
    /// view's kernel (another sketch; for an exact state, another format
    /// version or kind, a record of another size, a presence word other
    /// than 0 or 1).
    fn decode(&self, bytes: &[u8]) -> Option<Arc<dyn AggregateCore>> {
        match self {
            Self::Asapv1(decoder) => decoder.decode(bytes),
            Self::ViewLayout { family, kind } => {
                let record = unframe_exact_state(*kind, bytes).ok()?;
                let end = u32::try_from(record.len()).ok()?;
                let column = StateColumn::from_views(
                    family.clone(),
                    Buffer::from(record.to_vec()),
                    ScalarBuffer::from(vec![0, end]),
                )
                .ok()?;
                (column.len() == 1).then(|| column.state(0))
            }
        }
    }
}

/// What [`CollectorViews::check`] makes of one request's states.
pub(crate) struct CheckedStates {
    /// The states that pass every check, decoded.
    pub(crate) arrived: Vec<ArrivedState>,
    /// The windows of installed views that the request's rejected states
    /// leave without a series: those sent under an old key
    /// ([`CollectorViews::incomplete_windows`]), and those of states of an
    /// installed view rejected for their name or bytes. They are marked
    /// incomplete.
    pub(crate) incomplete_windows: BTreeSet<ClosedWindow>,
    /// The rejected states, by reason.
    pub(crate) report: CollectorStateIngestReport,
}

/// The installed plan's collector views: what checks a state and turns
/// staged states into a window's rows.
pub(crate) struct CollectorViews {
    views: HashMap<PhysicalASAPNodeId, CollectorView>,
    /// Each collector view's node id, by its match key: how a state finds
    /// its view (a scan over the few views; no two share a match key).
    view_of_match_key: Vec<(ViewMatchKey, PhysicalASAPNodeId)>,
    /// Each match key of the previous plan's collector views that no
    /// installed view has, with the installed views it may have become: the
    /// views new in this plan with its selection. A collector instance that
    /// has not reloaded the plan sends their states under the old key.
    views_of_old_key: Vec<(ViewMatchKey, Vec<PhysicalASAPNodeId>)>,
    /// Each collector view's group's view.
    view_of_group: HashMap<usize, PhysicalASAPNodeId>,
    /// How far past the wall clock a state's window end may be before the
    /// state is rejected (the ingestion's `max_future_ms`).
    max_future_ms: i64,
    /// When each (view, reason) rejection was last logged.
    logged: Mutex<HashMap<(Option<PhysicalASAPNodeId>, &'static str), Instant>>,
}

/// How often a rejection of one view and reason is logged.
const LOG_INTERVAL: Duration = Duration::from_secs(60);

impl CollectorViews {
    /// The collector views of `dag`: the views of `ingestion`'s collector
    /// view groups (one view each, in `precompute`'s groups). Errs for a
    /// view that builds neither an exact accumulator nor a sketch with an
    /// ASAPv1 encoding, that does not
    /// read exactly one metric, or whose rows hold more than a window end,
    /// a series identity and a state. `previous_plan_match_keys` are the
    /// match keys of the previous plan's collector views
    /// ([`CollectorViewOptions::previous_plan_match_keys`]).
    pub(crate) fn new(
        dag: &PhysicalASAPDAG,
        ingestion: &Ingestion,
        precompute: &Precompute,
        max_future_ms: u64,
        previous_plan_match_keys: &[ViewMatchKey],
    ) -> anyhow::Result<Self> {
        let index = DagIndex::new(dag);
        let groups = precompute.views();
        let mut installed = HashMap::new();
        let mut match_keys = Vec::new();
        for group in (0..groups.len()).filter(|&group| ingestion.is_collector_group(group)) {
            let [(view, schema)] = groups[group].as_slice() else {
                unreachable!("a collector view's group holds that view alone")
            };
            let (id, schema) = (view.node_id, schema.clone());
            let fail = |why: String| anyhow::anyhow!("collector view {id}: {why}");
            let width_ms = precompute.width_ms(group);
            let node = index.nodes[&id];
            let (summary_type, input) = match &node.payload {
                Operator::ASAP(
                    ASAPOp::SummaryTumblingWindowChain {
                        summary_type,
                        input,
                        ..
                    }
                    | ASAPOp::SummaryAgg {
                        summary_type,
                        input,
                        ..
                    },
                ) => (summary_type, input),
                other => return Err(fail(format!("builds no summary: {other:?}"))),
            };
            let template =
                create_planner_accumulator(summary_type, node.parameters.as_ref(), input)
                    .map_err(fail)?
                    .snapshot_accumulator();
            // An order-sensitive state (a counter's, an instant rate's) is
            // not merged from collector partials.
            if asap_executor::planner::ir::schema::holds_order_sensitive_state(&node.output_schema)
            {
                return Err(fail(format!(
                    "its {summary_type:?} state depends on sample order"
                )));
            }
            let decoder = match summary_type {
                FieldDataType::ExactAggregate(kind, _) => {
                    // A kind the contract has no frame for: a collector
                    // never sends it.
                    if frame_exact_state(*kind, &[]).is_none() {
                        return Err(fail(format!("a collector sends no {kind:?} state")));
                    }
                    StateDecoder::ViewLayout {
                        family: summary_type.clone(),
                        kind: *kind,
                    }
                }
                _ => StateDecoder::Asapv1(
                    Asapv1Decoder::of_state(&*template)
                        .ok_or_else(|| fail("its state has no ASAPv1 encoding".into()))?,
                ),
            };
            let metrics = index.metrics_below(&[id], &BTreeSet::new());
            let [source_metric] = <[String; 1]>::try_from(metrics.into_iter().collect::<Vec<_>>())
                .map_err(|metrics| fail(format!("reads metrics {metrics:?}, not one")))?;
            // The schema says what each column holds, as for a raw-data
            // read: a row of a series' state carries the window end, the
            // series identity and its labels, but no sample value.
            let mut columns = Vec::new();
            let mut state_column = None;
            for (column, field) in schema.fields.iter().enumerate() {
                match asap_storage_engine::column_kind(&schema, column) {
                    Some(ColumnKind::Value) | None
                        if matches!(field.dtype, FieldDataType::Plain(_)) =>
                    {
                        return Err(fail(format!(
                            "its rows have column {}, which a collector state does not carry",
                            field.name
                        )))
                    }
                    Some(kind) => columns.push((column, kind)),
                    None => state_column = Some(column),
                }
            }
            let has_identity = columns
                .iter()
                .any(|(_, kind)| *kind == ColumnKind::SeriesIdentity);
            let (true, Some(state_column)) = (has_identity, state_column) else {
                return Err(fail(
                    "its rows are not a series identity and a state".into(),
                ));
            };
            match_keys.push((ViewMatchKey::of_view(view), id));
            installed.insert(
                id,
                CollectorView {
                    group,
                    source_metric,
                    width_ms,
                    decoder,
                    schema,
                    state_column,
                    columns,
                },
            );
        }
        let view_of_match_key = distinct_match_keys(match_keys)?;
        // A kept view (its key in both plans) took no old key: the states
        // of a view the reinstall removed then mark nothing.
        let new_views: Vec<&(ViewMatchKey, PhysicalASAPNodeId)> = view_of_match_key
            .iter()
            .filter(|(key, _)| !previous_plan_match_keys.contains(key))
            .collect();
        let views_of_old_key = previous_plan_match_keys
            .iter()
            .filter(|old| !view_of_match_key.iter().any(|(key, _)| key == *old))
            .map(|old| {
                let views = new_views
                    .iter()
                    .filter(|(key, _)| key.selection == old.selection)
                    .map(|&&(_, id)| id)
                    .collect();
                (old.clone(), views)
            })
            .collect();
        Ok(Self {
            view_of_match_key,
            views_of_old_key,
            view_of_group: installed
                .iter()
                .map(|(&id, view)| (view.group, id))
                .collect(),
            views: installed,
            max_future_ms: asap_storage_engine::millis(max_future_ms),
            logged: Mutex::new(HashMap::new()),
        })
    }

    /// What `batch` holds at wall-clock time `now_ms` ([`CheckedStates`]);
    /// each rejection is counted in `metrics`, and each view and reason is
    /// logged at most once a minute.
    pub(crate) fn check(
        &self,
        batch: ViewStateBatch<&'static Series>,
        now_ms: i64,
        metrics: &Metrics,
    ) -> CheckedStates {
        let mut report = CollectorStateIngestReport::default();
        let mut arrived = Vec::new();
        let mut incomplete_windows = BTreeSet::new();
        for states in batch.views {
            // The installed view of the state's key; `None` (counted and
            // logged as one view) when the installed plan has none.
            let installed = self.installed_view_of(&states.match_key);
            let collector_instance_id = states.collector_instance_id;
            let mut reject = |reason: &'static str, count: u64, detail: &dyn Fn() -> String| {
                if count == 0 {
                    return;
                }
                *report.rejected.entry(reason).or_default() += count;
                metrics.collector_states.rejected(installed, reason, count);
                self.log_rejection(installed, reason, detail);
            };
            let count = |series: &[CollectorSeriesStates<&'static Series>]| -> u64 {
                series.iter().map(|s| s.states.len() as u64).sum()
            };
            let Some(node_id) = installed else {
                reject(reject::UNKNOWN_VIEW, count(&states.series), &|| {
                    format!(
                        "no collector view of the installed plan has view state key {:?} \
                         and selection {:?} (sent as node {} of plan {})",
                        states.match_key.view_state_key,
                        states.match_key.selection,
                        states.node_id,
                        states.plan_id
                    )
                });
                incomplete_windows.extend(self.incomplete_windows(&states, now_ms));
                continue;
            };
            let view = &self.views[&node_id];
            // Whether `record` is of one of the view's windows up to now.
            let of_a_window = |record: &WindowState| {
                let end_ms = record.window_end_ms;
                end_ms.rem_euclid(view.width_ms) == 0
                    && record.window_start_ms == end_ms - view.width_ms
                    && end_ms <= now_ms.saturating_add(self.max_future_ms).min(MAX_TIME_MS)
                    && end_ms >= -MAX_TIME_MS
            };
            // A state rejected past the window check leaves its window
            // without its series: the window is incomplete.
            let window_of = |record: &WindowState| ClosedWindow {
                group: view.group,
                end_ms: record.window_end_ms,
            };
            for series in states.series {
                if series.series.labels().get("__name__") != Some(&view.source_metric) {
                    reject(reject::NAME, series.states.len() as u64, &|| {
                        format!("a series' __name__ is not {}", view.source_metric)
                    });
                    incomplete_windows.extend(
                        series
                            .states
                            .iter()
                            .filter(|record| of_a_window(record))
                            .map(window_of),
                    );
                    continue;
                }
                let interned = series.series;
                for record in series.states {
                    let end_ms = record.window_end_ms;
                    if !of_a_window(&record) {
                        reject(reject::WINDOW, 1, &|| {
                            format!(
                                "window ({}, {end_ms}] is not one of its {} ms windows up to now",
                                record.window_start_ms, view.width_ms
                            )
                        });
                        continue;
                    }
                    let Some(state) = view.decoder.decode(&record.state_bytes) else {
                        reject(reject::DECODE, 1, &|| {
                            "the bytes are not a state of the view's summary".into()
                        });
                        incomplete_windows.insert(window_of(&record));
                        continue;
                    };
                    metrics
                        .collector_states
                        .arrived(node_id, (now_ms - end_ms).max(0));
                    arrived.push(ArrivedState {
                        group: view.group,
                        node_id,
                        series: interned,
                        end_ms,
                        collector_instance_id,
                        sequence: record.sequence,
                        state,
                        encoded_state_len_bytes: record.state_bytes.len(),
                    });
                }
            }
        }
        CheckedStates {
            arrived,
            incomplete_windows,
            report,
        }
    }

    /// The installed view of states naming `match_key`, if any.
    fn installed_view_of(&self, match_key: &ViewMatchKey) -> Option<PhysicalASAPNodeId> {
        self.view_of_match_key
            .iter()
            .find(|(key, _)| key == match_key)
            .map(|&(_, id)| id)
    }

    /// The windows of installed views that `states`, of no installed view,
    /// were for: after a reinstall that changed a view's key, an instance
    /// that has not reloaded the plan sends the view's states under the old
    /// key, so the view's windows lack that instance's series. Only a known
    /// old key counts ([`Self::views_of_old_key`]), for the views it may
    /// have become whose source metric is the states' series' `__name__`;
    /// their windows overlapping each state's window up to now count.
    fn incomplete_windows(
        &self,
        states: &CollectorViewStates<&'static Series>,
        now_ms: i64,
    ) -> Vec<ClosedWindow> {
        let newest_ms = now_ms.saturating_add(self.max_future_ms).min(MAX_TIME_MS);
        let mut incomplete = Vec::new();
        let views = self
            .views_of_old_key
            .iter()
            .find(|(old, _)| *old == states.match_key)
            .map_or(&[][..], |(_, views)| &views[..]);
        for id in views {
            let view = &self.views[id];
            // Each distinct window once, however many series it has.
            let windows: BTreeSet<(i64, i64)> = states
                .series
                .iter()
                .filter(|series| {
                    series.series.labels().get("__name__") == Some(&view.source_metric)
                })
                .flat_map(|series| &series.states)
                .map(|record| (record.window_start_ms, record.window_end_ms))
                .filter(|&(start, end)| {
                    start < end
                        && start >= -MAX_TIME_MS
                        && end <= newest_ms
                        && (end - start) / view.width_ms < MAX_INCOMPLETE_WINDOWS_PER_STATE
                })
                .collect();
            for (start, end) in windows {
                // The view's windows `(e − width, e]` overlapping `(start, end]`.
                let mut window_end = (start.div_euclid(view.width_ms) + 1) * view.width_ms;
                while window_end - view.width_ms < end && window_end <= newest_ms {
                    incomplete.push(ClosedWindow {
                        group: view.group,
                        end_ms: window_end,
                    });
                    window_end += view.width_ms;
                }
            }
        }
        incomplete
    }

    fn log_rejection(
        &self,
        view: Option<PhysicalASAPNodeId>,
        reason: &'static str,
        detail: &dyn Fn() -> String,
    ) {
        let mut logged = self.logged.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if logged
            .get(&(view, reason))
            .is_some_and(|last| now.duration_since(*last) < LOG_INTERVAL)
        {
            return;
        }
        logged.insert((view, reason), now);
        tracing::warn!(?view, reason, detail = %detail(), "collector states rejected");
    }

    /// The view collector view group `group` builds.
    pub(crate) fn view_of_group(&self, group: usize) -> PhysicalASAPNodeId {
        self.view_of_group[&group]
    }

    /// The rows of `window` of a collector view's group holding `states`,
    /// one row per series, as the view's own run writes them: the states
    /// in their view layout, as a computed window seals its states, so a
    /// collector window takes the memory of a computed one.
    pub(crate) fn rows(
        &self,
        window: ClosedWindow,
        states: Vec<StagedState>,
    ) -> Result<Computed, String> {
        let group = window.group;
        let view = &self.views[&self.view_of_group(group)];
        let family = view.schema.fields[view.state_column].dtype.clone();
        // One text per distinct label value of the window: series share
        // their label values (a region, a service), so each is allocated once.
        let mut label_texts: HashMap<&'static str, Value> = HashMap::new();
        let rows = states
            .into_iter()
            .map(|staged| {
                let mut row = vec![Value::Null; view.schema.fields.len()];
                for (column, kind) in &view.columns {
                    row[*column] = match kind {
                        ColumnKind::Time => Value::Timestamp(window.end_ms),
                        ColumnKind::SeriesIdentity => Value::Utf8(staged.series.identity.clone()),
                        ColumnKind::Label(name) => {
                            let text = staged.series.labels().get(name).map_or("", String::as_str);
                            label_texts
                                .entry(text)
                                .or_insert_with(|| Value::Utf8(text.into()))
                                .clone()
                        }
                        // Refused by `CollectorViews::new`.
                        ColumnKind::Value => Value::Null,
                    };
                }
                row[view.state_column] = Value::Summary {
                    family: family.clone(),
                    state: staged.state,
                };
                row
            })
            .collect();
        let batch = Batch::try_new(view.schema.clone(), rows)
            .and_then(asap_storage_engine::with_view_layout_states)
            .map_err(|e| e.to_string())?;
        Ok(Computed::Ran(vec![(0, vec![batch])]))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use asap_executor::arrow::array::UInt32Array;
    use asap_executor::planner::plan::INSTALLABLE_PLAN_WIRE_VERSION;
    use asap_executor::planner::summary_type::{SketchAlgorithm, SketchParams};
    use asap_executor::values::BatchColumn;
    use asap_executor::StateColumnUpdater;
    use asap_parallelism_planner::test_support::one_query_plan;
    use asap_sketchlib::DdSketch;
    use asap_storage_engine::ViewStore;

    use super::staging::StateSequences;
    use super::*;
    use asap_storage_engine::intern_pairs;

    use crate::ingestion::{IngestionOptions, RawMetrics};

    /// The parallelism plan's tasks of `plan` with `collector`'s views built
    /// by the collector.
    fn tasks_of(
        plan: &asap_executor::planner::plan::installable_plan::InstallablePlan,
        collector: &CollectorViewOptions,
    ) -> Vec<asap_executor::planner::plan::parallelism_plan::IngestTask> {
        let inputs = asap_parallelism_planner::ParallelismInputs {
            collector_views: collector.views.clone(),
            ..Default::default()
        };
        asap_parallelism_planner::plan_parallelism(plan, &inputs)
            .unwrap()
            .ingest
            .tasks
    }

    /// The ingestion of a one-chain plan whose chain a collector builds,
    /// and the chain's window width.
    pub(crate) fn ingestion() -> (Ingestion, i64) {
        let plan = one_query_plan("sum_over_time(data[1m])", false);
        let views = plan.materialized_views().unwrap();
        let chain = views[0].node_id;
        let collector = CollectorViewOptions {
            plan_id: None,
            views: BTreeSet::from([chain]),
            ..CollectorViewOptions::default()
        };
        let (ingestion, precompute) = Ingestion::new(
            &plan.dag,
            &views,
            plan.ingestion_refresh_groups().unwrap(),
            &tasks_of(&plan, &collector),
            IngestionOptions::default(),
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &collector,
        )
        .unwrap();
        assert!(ingestion.is_collector_group(0));
        (ingestion, precompute.width_ms(0))
    }

    /// The plan of `quantile_over_time(0.99, data[1m])` within 5% over many
    /// series and no raw data: one DDSketch chain, one level.
    fn quantile_sketch_plan() -> asap_executor::planner::plan::installable_plan::InstallablePlan {
        sketch_plan("quantile_over_time(0.99, data[1m])")
    }

    /// The plan of `query` within 5% over many series and no raw data.
    fn sketch_plan(query: &str) -> asap_executor::planner::plan::installable_plan::InstallablePlan {
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": "promql", "repeating_queries": [{
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.3,
                    "accuracy_scope": "whole_result"}},
                "predictability": {"predictable": {"known_at": null}},
            }]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 100000.0}},
              "sources": {"data": {"series_count": 10000, "sample_interval": 100,
                "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
        }))
        .unwrap();
        let mut inputs = asap_parallelism_planner::DeploymentInputs::default();
        inputs.deployment_capabilities.raw_data_retained = false;
        inputs.deployment_capabilities.excluded_candidates = serde_json::from_value(
            serde_json::json!([{"operator": "SummaryMergeWindows"}, {"operator": "TimeRangeCover"}]),
        )
        .unwrap();
        asap_parallelism_planner::plan_workload(&workload, &inputs)
            .unwrap()
            .0
    }

    /// A window built from a collector's states holds them as the window
    /// the view's own run computes from the same samples does (sealed, in
    /// the sketch's view layout), so the view store charges both alike.
    #[test]
    fn a_collector_window_is_charged_as_the_computed_window_of_its_samples() {
        let plan = quantile_sketch_plan();
        let views = plan.materialized_views().unwrap();
        let chain = views[0].node_id;
        let options = CollectorViewOptions {
            plan_id: None,
            views: BTreeSet::from([chain]),
            ..CollectorViewOptions::default()
        };
        let (ingestion, precompute) = Ingestion::new(
            &plan.dag,
            &views,
            plan.ingestion_refresh_groups().unwrap(),
            &tasks_of(&plan, &options),
            IngestionOptions::default(),
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &options,
        )
        .unwrap();
        let collector = CollectorViews::new(&plan.dag, &ingestion, &precompute, 0, &[]).unwrap();
        let view = &collector.views[&chain];
        let family = view.schema.fields[view.state_column].dtype.clone();
        assert_eq!(family, FieldDataType::Sketch(SketchAlgorithm::DDSketch));
        let parameters = DagIndex::new(&plan.dag).nodes[&chain].parameters.clone();
        let Some(SketchParams::DDSketch { alpha }) = parameters else {
            panic!("a DDSketch chain has its alpha");
        };
        let end_ms = 100 * view.width_ms;
        // Each series' samples, into the state the view's run builds and
        // into the collector's sketch, whose ASAPv1 bytes are decoded as
        // `check` decodes them.
        let series_count = 50;
        let mut updater = StateColumnUpdater::new(&family, parameters.as_ref()).unwrap();
        let mut staged = Vec::new();
        for series in 0..series_count {
            let group = updater.add_group().unwrap();
            let mut sketch = DdSketch::new(alpha);
            for s in 0..60 {
                let value = ((series * 31 + s * 17) % 997) as f64 + 0.5;
                updater
                    .update(group, value, end_ms - view.width_ms + s * 1000 + 1)
                    .unwrap();
                sketch.try_add(&value).unwrap();
            }
            let job = format!("job-{series}");
            staged.push(StagedState {
                series: intern_pairs(&[("__name__", "data"), ("job", &job)]),
                state: view.decoder.decode(&sketch.to_asapv1().unwrap()).unwrap(),
                state_sequences: StateSequences::new(),
            });
        }
        let window = ClosedWindow {
            group: view.group,
            end_ms,
        };
        let Computed::Ran(mut ran) = collector.rows(window, staged).unwrap() else {
            unreachable!("a collector window is run");
        };
        let collected = ran.remove(0).1.remove(0);
        // The computed window: the same rows, with the states the run seals.
        let mut sealed = Some(updater.seal());
        let columns = (0..view.schema.fields.len())
            .map(
                |column| match sealed.take_if(|_| column == view.state_column) {
                    Some(states) => BatchColumn::States {
                        indices: UInt32Array::from_iter_values(0..series_count as u32),
                        states: Arc::new(states),
                    },
                    None => BatchColumn::Plain(collected.column(column).clone()),
                },
            )
            .collect();
        let computed = Batch::try_from_columns(view.schema.clone(), columns).unwrap();
        let charge = |batch: Batch| {
            let mut store = ViewStore::default();
            store
                .append(&views[0], (end_ms - view.width_ms, end_ms), vec![batch])
                .unwrap();
            store.bytes()
        };
        assert_eq!(charge(collected), charge(computed));
    }

    /// A collector-views file's declared close delay, plus the skew
    /// allowance, is the idle close.
    #[test]
    fn the_idle_close_is_the_files_close_delay_plus_skew() {
        let plan = one_query_plan("sum_over_time(data[1m])", false);
        let file = CollectorViewsFile {
            installable_plan_wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
            plan_id: plan.dag.plan_id(),
            backend_reads_raw: BTreeMap::new(),
            window_close_delay_ms: 3_000,
            promote_resource_attributes: Vec::new(),
            dag: plan.dag.clone(),
        };
        let options = CollectorViewOptions::from(&file);
        assert_eq!(options.close_wait_ms, 5_000);
        assert_eq!(CollectorViewOptions::default().close_wait_ms, 8_000);
    }

    /// With collector views, the metrics read raw are those the
    /// collector-views file says the backend reads raw, not recomputed
    /// from the plan: `data`, read only by the collector's chain, is read
    /// raw when the file says so, and not when it does not.
    #[test]
    fn the_metrics_read_raw_are_the_files() {
        let plan = one_query_plan("sum_over_time(data[1m])", false);
        let views = plan.materialized_views().unwrap();
        let chain = views[0].node_id;
        for read_raw in [true, false] {
            let file = CollectorViewsFile {
                installable_plan_wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
                plan_id: plan.dag.plan_id(),
                backend_reads_raw: BTreeMap::from([
                    ("data".to_string(), read_raw),
                    ("other".to_string(), false),
                ]),
                window_close_delay_ms: 3_000,
                promote_resource_attributes: Vec::new(),
                dag: {
                    let mut dag = plan.dag.clone();
                    dag.roots = vec![chain];
                    dag
                },
            };
            let (ingestion, _) = Ingestion::new(
                &plan.dag,
                &views,
                plan.ingestion_refresh_groups().unwrap(),
                &tasks_of(&plan, &CollectorViewOptions::from(&file)),
                IngestionOptions {
                    raw_metrics: RawMetrics::of_views_file(&file),
                    ..IngestionOptions::default()
                },
                asap_executor::runtime::Limits { max_bytes: 1 << 30 },
                &CollectorViewOptions::from(&file),
            )
            .unwrap();
            assert_eq!(ingestion.late_raw_data().reads("data"), read_raw);
            assert!(!ingestion.late_raw_data().reads("other"));
        }
    }

    /// A collector-views file that leaves out a metric a node off the
    /// collector scans is refused at install: that node's windows would be
    /// built from no samples.
    #[test]
    fn a_file_missing_a_metric_the_backend_scans_is_refused() {
        let plan = one_query_plan("sum_over_time(data[1m])", false);
        let views = plan.materialized_views().unwrap();
        let error = Ingestion::new(
            &plan.dag,
            &views,
            plan.ingestion_refresh_groups().unwrap(),
            &tasks_of(&plan, &CollectorViewOptions::default()),
            IngestionOptions {
                raw_metrics: RawMetrics::Listed(BTreeSet::new()),
                ..IngestionOptions::default()
            },
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &CollectorViewOptions::default(),
        )
        .err()
        .expect("refused");
        assert!(error.to_string().contains("data"), "{error}");
    }

    /// An exact collector view (`sum_over_time`'s `Sum` chain) is
    /// installed; its states are decoded from the executor's view layout
    /// (sum, compensation, seen as little-endian words), merge by addition,
    /// and commit as the same record. Bytes of another size are no state.
    #[test]
    fn an_exact_collector_view_decodes_its_view_layout_records() {
        let plan = one_query_plan("sum_over_time(data[1m])", false);
        let views = plan.materialized_views().unwrap();
        let chain = views[0].node_id;
        let options = CollectorViewOptions {
            plan_id: None,
            views: BTreeSet::from([chain]),
            ..CollectorViewOptions::default()
        };
        let (ingestion, precompute) = Ingestion::new(
            &plan.dag,
            &views,
            plan.ingestion_refresh_groups().unwrap(),
            &tasks_of(&plan, &options),
            IngestionOptions::default(),
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &options,
        )
        .unwrap();
        let collector = CollectorViews::new(&plan.dag, &ingestion, &precompute, 0, &[]).unwrap();
        let view = &collector.views[&chain];
        let record = |value: f64| -> Vec<u8> {
            [value.to_bits(), 0, 1]
                .iter()
                .flat_map(|w: &u64| w.to_le_bytes())
                .collect()
        };
        // The wire form: format version 1, kind 0 (`Sum`), the record.
        let framed = |version: u8, kind: u8, record: &[u8]| -> Vec<u8> {
            [&[version, kind][..], record].concat()
        };
        let sum = |value: f64| framed(1, 0, &record(value));
        let first = view.decoder.decode(&sum(7.5)).expect("a Sum record");
        let second = view.decoder.decode(&sum(2.5)).expect("a Sum record");
        assert!(view.decoder.decode(&sum(1.0)[..18]).is_none());
        assert!(view.decoder.decode(&[1, 2, 3]).is_none());
        assert!(view.decoder.decode(&record(1.0)).is_none(), "no header");
        assert!(
            view.decoder.decode(&framed(2, 0, &record(1.0))).is_none(),
            "version 2"
        );
        for kind in [1, 2, 3, 4] {
            assert!(
                view.decoder
                    .decode(&framed(1, kind, &record(1.0)))
                    .is_none(),
                "kind {kind}"
            );
        }
        let merged: Arc<dyn AggregateCore> = Arc::from(first.merge_with(&*second).unwrap());
        let staged = vec![StagedState {
            series: intern_pairs(&[("__name__", "data"), ("job", "exact-unit")]),
            state: merged,
            state_sequences: StateSequences::new(),
        }];
        let window = ClosedWindow {
            group: view.group,
            end_ms: 100 * view.width_ms,
        };
        let Computed::Ran(mut ran) = collector.rows(window, staged).unwrap() else {
            unreachable!("a collector window is run");
        };
        let batch = ran.remove(0).1.remove(0);
        let states = batch.state_column(view.state_column).unwrap();
        assert_eq!(
            states.view_bytes(0).unwrap().as_ref(),
            record(10.0).as_slice()
        );
    }

    /// A grouped query's chain keeps the grouping labels beside the series
    /// identity: as a collector view it is installed, and each row takes
    /// its labels from its state's series, empty when the series lacks
    /// one, as a raw-data read fills a label column.
    #[test]
    fn a_collector_view_fills_its_label_columns_from_the_series_labels() {
        let plan = sketch_plan("max by (region, service) (quantile_over_time(0.99, data[1m]))");
        let views = plan.materialized_views().unwrap();
        let [view] = views.as_slice() else {
            panic!("one chain: {views:?}");
        };
        let options = CollectorViewOptions {
            plan_id: None,
            views: BTreeSet::from([view.node_id]),
            ..CollectorViewOptions::default()
        };
        let (ingestion, precompute) = Ingestion::new(
            &plan.dag,
            &views,
            plan.ingestion_refresh_groups().unwrap(),
            &tasks_of(&plan, &options),
            IngestionOptions::default(),
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &options,
        )
        .unwrap();
        let collector = CollectorViews::new(&plan.dag, &ingestion, &precompute, 0, &[]).unwrap();
        let installed = &collector.views[&view.node_id];
        let column = |name: &str| {
            let at = installed.schema.fields.iter().position(|f| f.name == name);
            at.unwrap_or_else(|| panic!("the chain keeps no {name}: {:?}", installed.schema))
        };
        let (region, service) = (column("region"), column("service"));
        let identity = column(asap_executor::planner::ir::schema::PROMQL_SERIES_IDENTITY);
        let state = || {
            let mut sketch = DdSketch::new(0.01);
            sketch.try_add(&1.5).unwrap();
            installed
                .decoder
                .decode(&sketch.to_asapv1().unwrap())
                .unwrap()
        };
        let full = intern_pairs(&[("__name__", "data"), ("region", "eu"), ("service", "api")]);
        let partial = intern_pairs(&[("__name__", "data"), ("region", "us")]);
        let staged = [full, partial]
            .into_iter()
            .map(|series| StagedState {
                series,
                state: state(),
                state_sequences: StateSequences::new(),
            })
            .collect();
        let window = ClosedWindow {
            group: installed.group,
            end_ms: 10 * installed.width_ms,
        };
        let Computed::Ran(mut ran) = collector.rows(window, staged).unwrap() else {
            unreachable!("a collector window is run");
        };
        let rows = ran.remove(0).1.remove(0).to_rows();
        let text = |value: &Value| match value {
            Value::Utf8(text) => text.to_string(),
            other => panic!("not a text: {other:?}"),
        };
        let labels: Vec<[String; 3]> = rows
            .iter()
            .map(|row| [identity, region, service].map(|column| text(&row[column])))
            .collect();
        assert_eq!(
            labels,
            [
                [full.identity.to_string(), "eu".into(), "api".into()],
                [partial.identity.to_string(), "us".into(), String::new()],
            ]
        );
    }
}
