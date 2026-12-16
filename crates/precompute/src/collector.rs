//! Collector views (docs/design/collector-sketch-ingest.md, §6): views of the
//! installed plan a collector builds, whose windowed states arrive over
//! OTLP ([`common::ViewStateBatch`]) instead of being computed here.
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
//!    waiting for its base, and applied when its base is. Once one has waited the
//!    collector's declared close delay plus the skew allowance with its
//!    base still missing
//!    ([`Staging::expire_held`]), its window is marked incomplete
//!    ([`crate::ingestion::Precompute::mark_incomplete`], kept in the view
//!    files across a restart), so no query answers from it, and its later
//!    records are dropped. A state of a window past retention is dropped
//!    as late.
//! 3. The windows a request staged close when the request ends
//!    ([`crate::ingestion`]): their staged states become the window's rows
//!    ([`CollectorViews::rows`]), committed by the precompute committer as
//!    a computed window is, and the request is answered once they are. A
//!    window with no state is stored empty, and later states merge into
//!    it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use asap_collector_contract::exact_state::{exact_kind_byte, unframe_exact_state};
use asap_executor::arrow::buffer::{Buffer, ScalarBuffer};
use asap_executor::planner::ir::schema::FieldDataType;
use asap_executor::planner::ir::{ASAPOp, Operator};
use asap_executor::planner::plan::materialized_view::ViewStateKey;
use asap_executor::planner::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_executor::planner::summary_type::ExactKind;
use asap_executor::summary_kernels::factory::create_planner_accumulator;
use asap_executor::values::{Batch, SchemaRef, StateColumn, Value};
use asap_executor::AggregateCore;
use common::{ViewStateBatch, MAX_TIME_MS};
use internal_metrics::Metrics;
use storage::persist::Asapv1Decoder;
use storage::series_ids::{intern_pairs, Series};
use storage::store::ColumnKind;

use crate::ingestion::{
    ClockReading, ClosedWindow, Computed, DagIndex, Ingestion, KeptWindows, Precompute,
};

/// Which views of the installed plan a collector builds, and how long after
/// a window's end, with no state arriving, it closes on the clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectorViewOptions {
    /// The plan the views were cut from (`PhysicalASAPDAG::plan_id()`):
    /// installing another plan is refused. `None`: not checked.
    pub plan_id: Option<String>,
    pub views: BTreeSet<PhysicalASAPNodeId>,
    /// The collector's declared window close delay plus the clock-skew
    /// allowance, on the monotonic clock. While no state arrives, a window
    /// closes once its end plus this has passed, counted from the newest
    /// state's window (states of it coming later merge in); a record that
    /// came before its base is held this long before its window is marked
    /// incomplete.
    pub close_wait_ms: u64,
}

/// The default collector's window close delay.
const DEFAULT_WINDOW_CLOSE_DELAY_MS: u64 = 6_000;

/// What the idle close allows for clock skew between the collector and
/// the data plane, on top of the collector's close delay.
pub const CLOCK_SKEW_ALLOWANCE_MS: u64 = 2_000;

impl Default for CollectorViewOptions {
    /// No collector views; today's collector closes a window 6 s after its
    /// end, plus the skew allowance.
    fn default() -> Self {
        Self {
            plan_id: None,
            views: BTreeSet::new(),
            close_wait_ms: DEFAULT_WINDOW_CLOSE_DELAY_MS + CLOCK_SKEW_ALLOWANCE_MS,
        }
    }
}

impl TryFrom<&common::CollectorViewsFile> for CollectorViewOptions {
    type Error = anyhow::Error;

    /// The collector views a collector-views file lists, of its plan;
    /// windows close on the clock after the collector's declared close
    /// delay plus the skew allowance, and a record is held for its base
    /// as long.
    fn try_from(file: &common::CollectorViewsFile) -> anyhow::Result<Self> {
        Ok(Self {
            plan_id: Some(file.plan_id.clone()),
            views: file.dag.roots.iter().copied().collect(),
            close_wait_ms: file
                .window_close_delay_ms
                .saturating_add(CLOCK_SKEW_ALLOWANCE_MS),
        })
    }
}

/// Why a state was rejected, as `asap_collector_states_rejected_total`'s
/// `reason`.
pub mod reject {
    /// No collector view of the installed plan has this view state key.
    pub const UNKNOWN_VIEW: &str = "unknown_view";
    /// The series' metric (`__name__`) is not the one the view's `Scan`
    /// reads.
    pub const NAME: &str = "name";
    /// The window is not one of the view's, or too far ahead of the clock.
    pub const WINDOW: &str = "window";
    /// The bytes are not a state of the view's kernel.
    pub const DECODE: &str = "decode";
    /// The state does not merge with the one staged for its series and
    /// window.
    pub const MERGE: &str = "merge";
}

/// What happened to a batch's states.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectorStateIngestReport {
    /// Staged: the first state of its series and window.
    pub staged: u64,
    /// Ignored: its (instance id, sequence) was already applied or is already held.
    pub duplicate: u64,
    /// Merged into the state staged for its series and window.
    pub merged: u64,
    /// Of a closed window still kept: merged into it.
    pub merged_late: u64,
    /// Dropped: its window is past its view's retention.
    pub dropped_late: u64,
    /// Held for its base: a delta that came before its state sequence's previous
    /// record (or before its state sequence's full). It is applied when the base
    /// comes, or its window is marked incomplete once the base wait
    /// passes ([`CollectorViewOptions::close_wait_ms`]); either is
    /// counted then, in the outcome metric.
    pub held: u64,
    /// Not applied: a record of a window already incomplete.
    pub incomplete: u64,
    /// Rejected, by reason ([`reject`]).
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
        self.staged += other.staged;
        self.duplicate += other.duplicate;
        self.merged += other.merged;
        self.merged_late += other.merged_late;
        self.dropped_late += other.dropped_late;
        self.held += other.held;
        self.incomplete += other.incomplete;
        for (reason, count) in other.rejected {
            *self.rejected.entry(reason).or_default() += count;
        }
    }
}

/// What happened to a staged state (`asap_collector_states_total`'s
/// `outcome`) or a window (`asap_collector_view_windows_total`'s `outcome`:
/// [`COMMITTED`](outcome::COMMITTED), [`EMPTY`](outcome::EMPTY)).
pub mod outcome {
    pub const STAGED: &str = "staged";
    pub const DUPLICATE: &str = "duplicate";
    pub const MERGED: &str = "merged";
    /// Of a closed window still kept: merged into it (or stored with it).
    pub const MERGED_LATE: &str = "merged_late";
    /// Its window was past its view's retention when it arrived.
    pub const DROPPED_LATE: &str = "dropped_late";
    /// Held for its base (counted again when applied or not).
    pub const HELD: &str = "held";
    /// Not applied: its base never came within the base wait, or its
    /// window is incomplete.
    pub const INCOMPLETE: &str = "incomplete";
    /// Staged for a window skipped as past the view's retention.
    pub const EXPIRED: &str = "expired";
    /// A window committed with its staged states.
    pub const COMMITTED: &str = "committed";
    /// A window with no state at commit: stored empty.
    pub const EMPTY: &str = "empty";
}

/// One state that passed the checks, for the coordinator to stage.
pub(crate) struct ArrivedState {
    pub group: usize,
    pub node_id: PhysicalASAPNodeId,
    pub series: &'static Series,
    pub end_ms: i64,
    /// The collector instance that sent it.
    pub collector_instance_id: u64,
    /// Its place in its state sequence: 0 for a full, else a delta onto
    /// record `sequence - 1`.
    pub sequence: u64,
    pub state: Arc<dyn AggregateCore>,
}

/// One state sequence of a `(view, series, window)`: a collector instance's
/// records of it, applied through `last_sequence`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StateSequence {
    collector_instance_id: u64,
    last_sequence: u64,
}

/// What a record does to its `(view, series, window)`'s state sequences.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Applies {
    /// A full of a new instance id, or a delta onto its state sequence's last applied
    /// record: its state is merged in.
    Merged,
    /// Its `(instance id, sequence)` was applied already.
    Duplicate,
    /// A delta past its state sequence's next record, or of an instance id with no
    /// state sequence yet: its base has not come, so it waits for it.
    Ahead,
}

impl ArrivedState {
    /// Applies this record to `state_sequences` (the series' state sequences in its
    /// window), §8's receiver rules.
    fn apply_to(&self, state_sequences: &mut Vec<StateSequence>) -> Applies {
        match state_sequences
            .iter_mut()
            .find(|l| l.collector_instance_id == self.collector_instance_id)
        {
            Some(state_sequence) if self.sequence <= state_sequence.last_sequence => {
                Applies::Duplicate
            }
            Some(state_sequence) => match self.sequence.checked_sub(1) {
                Some(base_sequence) if base_sequence == state_sequence.last_sequence => {
                    state_sequence.last_sequence = self.sequence;
                    Applies::Merged
                }
                _ => Applies::Ahead,
            },
            None => match self.sequence.checked_sub(1) {
                None => {
                    let state_sequence = StateSequence {
                        collector_instance_id: self.collector_instance_id,
                        last_sequence: self.sequence,
                    };
                    // Almost always the series' one state sequence: exact
                    // capacity, not `push`'s first four.
                    if state_sequences.is_empty() {
                        *state_sequences = vec![state_sequence];
                    } else {
                        state_sequences.push(state_sequence);
                    }
                    Applies::Merged
                }
                Some(_) => Applies::Ahead,
            },
        }
    }

    /// Where it is held while it waits for its base.
    fn held_key(&self) -> HeldKey {
        (
            self.group,
            self.end_ms,
            self.series.id,
            self.collector_instance_id,
        )
    }
}

/// A held record's state sequence: `(group, window end, series id, instance id)`.
type HeldKey = (usize, i64, u32, u64);

/// A record held for its base, since monotonic `since_ms`.
struct Held {
    state: ArrivedState,
    since_ms: i64,
}

/// One installed collector view.
struct CollectorView {
    group: usize,
    view_state_key: ViewStateKey,
    /// The metric its `Scan` reads: its rows' `__name__`.
    source_metric: String,
    width_ms: i64,
    decoder: StateDecoder,
    /// Its rows' schema, and where the window end, the series identity
    /// and the state are.
    schema: SchemaRef,
    state_column: usize,
    /// Every other column, as [`storage::store::column_kind`] reads it: the
    /// window end (`Time`), the series identity, and the labels it keeps
    /// beside it (a grouped query's chain keeps its grouping labels).
    columns: Vec<(usize, ColumnKind)>,
}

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

/// The installed plan's collector views: what checks a state and turns
/// staged states into a window's rows.
pub(crate) struct CollectorViews {
    views: HashMap<PhysicalASAPNodeId, CollectorView>,
    /// Each collector view's node id, by its view state key: how a state
    /// finds its view.
    view_of_key: HashMap<ViewStateKey, PhysicalASAPNodeId>,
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
    /// a series identity and a state.
    pub fn new(
        dag: &PhysicalASAPDAG,
        ingestion: &Ingestion,
        precompute: &Precompute,
        max_future_ms: u64,
    ) -> anyhow::Result<Self> {
        let index = DagIndex::new(dag);
        let groups = precompute.views();
        let mut installed = HashMap::new();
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
            if common::holds_order_sensitive_state(&node.output_schema) {
                return Err(fail(format!(
                    "its {summary_type:?} state depends on sample order"
                )));
            }
            let decoder = match summary_type {
                FieldDataType::ExactAggregate(kind, _) => {
                    if exact_kind_byte(*kind).is_none() {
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
                match storage::store::column_kind(&schema, column) {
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
            installed.insert(
                id,
                CollectorView {
                    group,
                    view_state_key: view.view_state_key().clone(),
                    source_metric,
                    width_ms,
                    decoder,
                    schema,
                    state_column,
                    columns,
                },
            );
        }
        Ok(Self {
            view_of_key: installed
                .iter()
                .map(|(&id, view)| (view.view_state_key.clone(), id))
                .collect(),
            view_of_group: installed
                .iter()
                .map(|(&id, view)| (view.group, id))
                .collect(),
            views: installed,
            max_future_ms: storage::store::millis(max_future_ms),
            logged: Mutex::new(HashMap::new()),
        })
    }

    /// The states of `batch` that pass every check, decoded, at wall-clock
    /// time `now_ms`, and the report of those rejected (counted in
    /// `metrics`, each view and reason logged at most once a minute).
    pub fn check(
        &self,
        batch: ViewStateBatch,
        now_ms: i64,
        metrics: &Metrics,
    ) -> (Vec<ArrivedState>, CollectorStateIngestReport) {
        let mut report = CollectorStateIngestReport::default();
        let mut arrived = Vec::new();
        for states in batch.views {
            // The installed view of the state's key; `None` (counted and
            // logged as one view) when the installed plan has none.
            let installed = self.view_of_key.get(&states.view_state_key).copied();
            let collector_instance_id = states.collector_instance_id;
            let mut reject = |reason: &'static str, count: u64, detail: &dyn Fn() -> String| {
                if count == 0 {
                    return;
                }
                *report.rejected.entry(reason).or_default() += count;
                metrics.collector_states.rejected(installed, reason, count);
                self.log_rejection(installed, reason, detail);
            };
            let count = |series: &[common::CollectorSeriesStates]| -> u64 {
                series.iter().map(|s| s.states.len() as u64).sum()
            };
            let Some(node_id) = installed else {
                reject(reject::UNKNOWN_VIEW, count(&states.series), &|| {
                    format!(
                        "no collector view of the installed plan has view state key {:?} \
                         (sent as node {} of plan {})",
                        states.view_state_key, states.node_id, states.plan_id
                    )
                });
                continue;
            };
            let view = &self.views[&node_id];
            for series in states.series {
                if series.labels.get("__name__") != Some(&view.source_metric) {
                    reject(reject::NAME, series.states.len() as u64, &|| {
                        format!("a series' __name__ is not {}", view.source_metric)
                    });
                    continue;
                }
                let labels: Vec<(&str, &str)> = series
                    .labels
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect();
                let interned = intern_pairs(&labels);
                for record in series.states {
                    let end_ms = record.window_end_ms;
                    if end_ms.rem_euclid(view.width_ms) != 0
                        || record.window_start_ms != end_ms - view.width_ms
                        || end_ms > now_ms.saturating_add(self.max_future_ms).min(MAX_TIME_MS)
                        || end_ms < -MAX_TIME_MS
                    {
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
                    });
                }
            }
        }
        (arrived, report)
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
    pub fn view_of_group(&self, group: usize) -> PhysicalASAPNodeId {
        self.view_of_group[&group]
    }

    /// The rows of `window` of a collector view's group holding `states`,
    /// one row per series, as the view's own run writes them: the states
    /// in their view layout, as a computed window seals its states, so a
    /// collector window takes the memory of a computed one.
    pub fn rows(&self, window: ClosedWindow, states: Vec<StagedState>) -> Result<Computed, String> {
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
            .and_then(storage::segment::with_view_layout_states)
            .map_err(|e| e.to_string())?;
        Ok(Computed::Ran(vec![(0, vec![batch])]))
    }
}

/// One series' state of one window, staged until the window commits.
pub(crate) struct StagedState {
    series: &'static Series,
    state: Arc<dyn AggregateCore>,
    /// The state sequences merged into it: a record already applied is a
    /// duplicate, and a delta applies only onto its state sequence's last record.
    state_sequences: Vec<StateSequence>,
}

/// The collector states staged per window and series, on the ingest
/// coordinator, the state sequences of each committed window still kept, and the
/// windows marked incomplete.
#[derive(Default)]
pub(crate) struct Staging {
    /// By `(group, window end)`, then by series id.
    windows: BTreeMap<(usize, i64), BTreeMap<u32, StagedState>>,
    /// Per committed window still kept, by `(group, window end)`, its
    /// series' state sequences: `(series id, state_sequence)` sorted by series id, a
    /// series with several collector instance ids in adjacent entries (24 bytes a state sequence).
    committed_window_sequences: BTreeMap<(usize, i64), Vec<(u32, StateSequence)>>,
    /// The windows a broken state sequence made incomplete, while kept: their
    /// records are no longer applied.
    incomplete: BTreeSet<(usize, i64)>,
    /// The records that came before their base, by state sequence and sequence,
    /// waiting for their base. Each is applied when its base is, or marks its
    /// window incomplete once the base wait passes
    /// ([`Self::expire_held`]).
    held: BTreeMap<HeldKey, BTreeMap<u64, Held>>,
}

/// Where `series`' state sequences are in a committed window's sorted `state_sequences`.
fn series_range(state_sequences: &[(u32, StateSequence)], series: u32) -> std::ops::Range<usize> {
    let start = state_sequences.partition_point(|&(id, _)| id < series);
    start..start + state_sequences[start..].partition_point(|&(id, _)| id == series)
}

/// Sets `series`' state sequences in a committed window's sorted `state_sequences`.
fn set_state_sequences(
    state_sequences: &mut Vec<(u32, StateSequence)>,
    series: u32,
    of_series: &[StateSequence],
) {
    let range = series_range(state_sequences, series);
    state_sequences.splice(
        range,
        of_series
            .iter()
            .map(|&state_sequence| (series, state_sequence)),
    );
}

/// What [`Staging::stage`] did with a request's states.
#[derive(Default)]
pub(crate) struct StageOutcome {
    pub report: CollectorStateIngestReport,
    /// States of closed windows still kept, by window, to merge into them.
    pub late: BTreeMap<ClosedWindow, Vec<StagedState>>,
}

/// What applying one record needs of the ingestion, read once per request.
struct WindowsNow {
    /// Which windows are still kept.
    kept: KeptWindows,
    /// Per group, its windows ending at or before this are closed.
    closed_through: Vec<Option<i64>>,
}

impl WindowsNow {
    fn kept(&self, &(group, end): &(usize, i64)) -> bool {
        self.kept.keeps(group, end)
    }

    fn closed(&self, group: usize, end_ms: i64) -> bool {
        self.closed_through[group].is_some_and(|through| end_ms <= through)
    }
}

impl Staging {
    /// Stages `states`, applying each to its series' state sequences in its
    /// window (§8): a merged one is staged, merged into the staged state,
    /// or, for a closed window still kept, returned to merge into it; one
    /// of a window past retention is late; one that came before its base
    /// is held until the base comes, and applied then (with the records
    /// held after it), at `now`. A view's group starts at the oldest window
    /// of its first states, and each group with staged windows is to close
    /// through its newest. Counts each state's outcome in `metrics`.
    pub fn stage(
        &mut self,
        states: Vec<ArrivedState>,
        ingestion: &mut Ingestion,
        now: ClockReading,
        metrics: &Metrics,
    ) -> StageOutcome {
        let mut outcome = StageOutcome::default();
        let mut oldest: BTreeMap<usize, i64> = BTreeMap::new();
        for state in &states {
            let end = oldest.entry(state.group).or_insert(state.end_ms);
            *end = (*end).min(state.end_ms);
        }
        for (group, end_ms) in oldest {
            ingestion.start_collector_group(group, end_ms);
        }
        let windows = WindowsNow {
            kept: ingestion.kept_windows(),
            closed_through: ingestion.refreshed_through(),
        };
        // Committed windows no longer kept take no more states.
        self.committed_window_sequences
            .retain(|window, _| windows.kept(window));
        self.incomplete.retain(|window| windows.kept(window));
        let mut newest: BTreeMap<usize, i64> = BTreeMap::new();
        for arrived in states {
            if !windows.closed(arrived.group, arrived.end_ms) {
                let newest = newest.entry(arrived.group).or_insert(arrived.end_ms);
                *newest = (*newest).max(arrived.end_ms);
            }
            // Applied, it releases the record held after it, if any.
            let mut next = Some(arrived);
            while let Some(arrived) = next.take() {
                let (key, sequence) = (arrived.held_key(), arrived.sequence);
                let applies = self.apply(arrived, &windows, now, &mut outcome, metrics);
                if applies == Some(Applies::Merged) {
                    if let Some(held) = self.held.get_mut(&key) {
                        next = held.remove(&(sequence + 1)).map(|held| held.state);
                        if held.is_empty() {
                            self.held.remove(&key);
                        }
                    }
                }
            }
        }
        for (group, end_ms) in newest {
            ingestion.collector_arrived(group, end_ms, now);
        }
        outcome
    }

    /// Applies one record (see [`Self::stage`]); what it did to its
    /// state sequences, `None` when it was dropped before any state sequence rule (late,
    /// or of an incomplete window) or did not merge.
    fn apply(
        &mut self,
        arrived: ArrivedState,
        windows: &WindowsNow,
        now: ClockReading,
        outcome: &mut StageOutcome,
        metrics: &Metrics,
    ) -> Option<Applies> {
        let view = arrived.node_id;
        let key = (arrived.group, arrived.end_ms);
        let report = &mut outcome.report;
        let closed = windows.closed(arrived.group, arrived.end_ms);
        if closed && !windows.kept(&key) {
            report.dropped_late += 1;
            metrics
                .collector_states
                .outcome(view, outcome::DROPPED_LATE, 1);
            return None;
        }
        if self.incomplete.contains(&key) {
            report.incomplete += 1;
            metrics
                .collector_states
                .outcome(view, outcome::INCOMPLETE, 1);
            return None;
        }
        let series = arrived.series.id;
        let mut state_sequences_after = if closed {
            self.committed_window_sequences
                .get(&key)
                .map(|state_sequences| {
                    state_sequences[series_range(state_sequences, series)]
                        .iter()
                        .map(|&(_, state_sequence)| state_sequence)
                        .collect()
                })
        } else {
            self.windows
                .get(&key)
                .and_then(|staged| staged.get(&series))
                .map(|staged| staged.state_sequences.clone())
        }
        .unwrap_or_default();
        let applies = arrived.apply_to(&mut state_sequences_after);
        match applies {
            Applies::Duplicate => {
                report.duplicate += 1;
                metrics
                    .collector_states
                    .outcome(view, outcome::DUPLICATE, 1);
            }
            Applies::Ahead => {
                let held = self.held.entry(arrived.held_key()).or_default();
                match held.entry(arrived.sequence) {
                    std::collections::btree_map::Entry::Occupied(_) => {
                        report.duplicate += 1;
                        metrics
                            .collector_states
                            .outcome(view, outcome::DUPLICATE, 1);
                    }
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        report.held += 1;
                        metrics.collector_states.outcome(view, outcome::HELD, 1);
                        slot.insert(Held {
                            state: arrived,
                            since_ms: now.monotonic_ms,
                        });
                    }
                }
            }
            Applies::Merged if closed => {
                // A closed window still kept: merged in by the late path.
                set_state_sequences(
                    self.committed_window_sequences.entry(key).or_default(),
                    series,
                    &state_sequences_after,
                );
                report.merged_late += 1;
                metrics
                    .collector_states
                    .outcome(view, outcome::MERGED_LATE, 1);
                outcome
                    .late
                    .entry(ClosedWindow {
                        group: arrived.group,
                        end_ms: arrived.end_ms,
                    })
                    .or_default()
                    .push(StagedState {
                        series: arrived.series,
                        state: arrived.state,
                        state_sequences: Vec::new(),
                    });
            }
            Applies::Merged => {
                let series = self.windows.entry(key).or_default();
                match series.get_mut(&arrived.series.id) {
                    None => {
                        series.insert(
                            arrived.series.id,
                            StagedState {
                                series: arrived.series,
                                state: arrived.state,
                                state_sequences: state_sequences_after,
                            },
                        );
                        report.staged += 1;
                        metrics.collector_states.outcome(view, outcome::STAGED, 1);
                    }
                    Some(staged) => match staged.state.merge_with(&*arrived.state) {
                        Ok(merged) => {
                            staged.state = Arc::from(merged);
                            staged.state_sequences = state_sequences_after;
                            report.merged += 1;
                            metrics.collector_states.outcome(view, outcome::MERGED, 1);
                        }
                        Err(error) => {
                            *report.rejected.entry(reject::MERGE).or_default() += 1;
                            metrics
                                .collector_states
                                .rejected(Some(view), reject::MERGE, 1);
                            tracing::warn!(view, %error, "a collector state does not merge with the staged one");
                            return None;
                        }
                    },
                }
            }
        }
        Some(applies)
    }

    /// Gives up on the records held longer than the base wait at `now`
    /// (their base never came): each one's window, if still kept, is marked
    /// incomplete, and every record held for it is dropped, counted
    /// `incomplete` (or `dropped_late` for a window past retention).
    /// Returns the windows newly marked, for the view store.
    pub fn expire_held(
        &mut self,
        ingestion: &Ingestion,
        now: ClockReading,
        metrics: &Metrics,
    ) -> Vec<ClosedWindow> {
        let wait_ms = ingestion.collector_close_wait_ms();
        let expired: BTreeSet<(usize, i64)> = self
            .held
            .iter()
            .filter(|(_, held)| {
                held.values()
                    .any(|h| now.monotonic_ms.saturating_sub(h.since_ms) >= wait_ms)
            })
            .map(|(&(group, end_ms, ..), _)| (group, end_ms))
            .collect();
        if expired.is_empty() {
            return Vec::new();
        }
        let kept_windows = ingestion.kept_windows();
        let mut marked = Vec::new();
        for (group, end_ms) in expired {
            let kept = kept_windows.keeps(group, end_ms);
            let keys: Vec<HeldKey> = self
                .held
                .range((group, end_ms, 0, 0)..=(group, end_ms, u32::MAX, u64::MAX))
                .map(|(&key, _)| key)
                .collect();
            for key in keys {
                for held in self
                    .held
                    .remove(&key)
                    .into_iter()
                    .flat_map(|h| h.into_values())
                {
                    let what = if kept {
                        outcome::INCOMPLETE
                    } else {
                        outcome::DROPPED_LATE
                    };
                    metrics
                        .collector_states
                        .outcome(held.state.node_id, what, 1);
                }
            }
            if kept && self.incomplete.insert((group, end_ms)) {
                marked.push(ClosedWindow { group, end_ms });
            }
        }
        marked
    }

    /// The states staged for `window`, removed, for it to commit; empty
    /// when none is (it is then stored empty). Their state sequences are kept
    /// while the window is, so a record already applied is a duplicate and
    /// a delta finds its base.
    pub fn take(&mut self, window: ClosedWindow) -> Vec<StagedState> {
        let key = (window.group, window.end_ms);
        let staged: Vec<StagedState> = self
            .windows
            .remove(&key)
            .map(|series| series.into_values().collect())
            .unwrap_or_default();
        if !staged.is_empty() {
            // Kept for the view's retention: exact capacity. `staged` is
            // in series order, so the new window's list is sorted as built.
            let state_sequences = self
                .committed_window_sequences
                .entry(key)
                .or_insert_with(|| {
                    Vec::with_capacity(staged.iter().map(|state| state.state_sequences.len()).sum())
                });
            if state_sequences.is_empty() {
                state_sequences.extend(staged.iter().flat_map(|state| {
                    state
                        .state_sequences
                        .iter()
                        .map(|&state_sequence| (state.series.id, state_sequence))
                }));
            } else {
                for state in &staged {
                    let range = series_range(state_sequences, state.series.id);
                    let mut of_series: Vec<StateSequence> = state_sequences[range]
                        .iter()
                        .map(|&(_, state_sequence)| state_sequence)
                        .collect();
                    of_series.extend(&state.state_sequences);
                    set_state_sequences(state_sequences, state.series.id, &of_series);
                }
            }
        }
        staged
    }

    /// Drops the states staged for windows of `group` ending at or before
    /// `through` (windows skipped as expired), returning how many.
    pub fn drop_through(&mut self, group: usize, through: i64) -> u64 {
        let expired: Vec<(usize, i64)> = self
            .windows
            .range((group, i64::MIN)..=(group, through))
            .map(|(&window, _)| window)
            .collect();
        expired
            .into_iter()
            .filter_map(|window| self.windows.remove(&window))
            .map(|series| series.len() as u64)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use asap_executor::arrow::array::UInt32Array;
    use asap_executor::planner::summary_type::{SketchAlgorithm, SketchParams};
    use asap_executor::summary_kernels::DDSketchAccumulator;
    use asap_executor::values::BatchColumn;
    use asap_executor::StateColumnUpdater;
    use asap_sketchlib::DdSketch;
    use control_plane::test_support::one_query_plan;
    use storage::store::ViewStore;

    use super::*;
    use crate::ingestion::{IngestionOptions, RawMetrics};

    /// The ingestion of a one-chain plan whose chain a collector builds,
    /// and the chain's window width.
    fn ingestion() -> (Ingestion, i64) {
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
    fn quantile_sketch_plan() -> common::InstallablePlan {
        sketch_plan("quantile_over_time(0.99, data[1m])")
    }

    /// The plan of `query` within 5% over many series and no raw data.
    fn sketch_plan(query: &str) -> common::InstallablePlan {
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
        let mut inputs = control_plane::DeploymentInputs::default();
        inputs.deployment_capabilities.raw_data_retained = false;
        inputs.deployment_capabilities.excluded_candidates = serde_json::from_value(
            serde_json::json!([{"operator": "SummaryMergeWindows"}, {"operator": "TimeRangeCover"}]),
        )
        .unwrap();
        control_plane::plan_workload(&workload, &inputs).unwrap().0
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
            IngestionOptions::default(),
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &options,
        )
        .unwrap();
        let collector = CollectorViews::new(&plan.dag, &ingestion, &precompute, 0).unwrap();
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
                state_sequences: Vec::new(),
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

    /// A committed window's state sequences stay sorted by series, each series'
    /// state sequences adjacent, as series and collector instance ids are added and replaced.
    #[test]
    fn committed_state_sequences_stay_sorted_by_series() {
        let state_sequence = |collector_instance_id, last_sequence| StateSequence {
            collector_instance_id,
            last_sequence,
        };
        let mut state_sequences = vec![(3, state_sequence(1, 0)), (7, state_sequence(1, 2))];
        set_state_sequences(&mut state_sequences, 5, &[state_sequence(1, 0)]);
        set_state_sequences(
            &mut state_sequences,
            3,
            &[state_sequence(1, 1), state_sequence(2, 0)],
        );
        set_state_sequences(&mut state_sequences, 9, &[state_sequence(2, 0)]);
        assert_eq!(
            state_sequences,
            vec![
                (3, state_sequence(1, 1)),
                (3, state_sequence(2, 0)),
                (5, state_sequence(1, 0)),
                (7, state_sequence(1, 2)),
                (9, state_sequence(2, 0)),
            ]
        );
        assert_eq!(series_range(&state_sequences, 3), 0..2);
        assert_eq!(series_range(&state_sequences, 4), 2..2);
        assert_eq!(series_range(&state_sequences, 9), 4..5);
    }

    /// A record of the one series' state sequence of instance id `collector_instance_id` in the window
    /// ending `end_ms` of group `group`: sequence `sequence`, a full when 0,
    /// else a delta on the record before.
    fn record(
        group: usize,
        end_ms: i64,
        collector_instance_id: u64,
        sequence: u64,
    ) -> ArrivedState {
        ArrivedState {
            group,
            node_id: 0,
            series: intern_pairs(&[("__name__", "data"), ("job", "collector-unit")]),
            end_ms,
            collector_instance_id,
            sequence,
            state: Arc::new(DDSketchAccumulator::new(0.05)),
        }
    }

    /// A request's windows close through its newest when it ends, in any
    /// order within it. A later record of a closed window still kept is
    /// returned to merge into it (or to store it with) unless it was
    /// applied already; a record of a window past retention is late.
    #[test]
    fn windows_close_through_the_newest_staged_and_later_states_merge() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let earlier = 100 * width;
        let newest = earlier + width;
        // The newest window first, then the earlier one, a second instance id's
        // full of the newest (a restarted collector) and a repeat.
        let outcome = staging.stage(
            vec![
                record(0, newest, 1, 0),
                record(0, earlier, 1, 0),
                record(0, newest, 2, 0),
                record(0, newest, 1, 0),
            ],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        let report = outcome.report;
        assert_eq!((report.staged, report.merged, report.duplicate), (2, 1, 1));
        assert!(outcome.late.is_empty());
        let closed = ingestion.close();
        assert_eq!(
            closed.iter().map(|w| w.end_ms).collect::<Vec<_>>(),
            [earlier, newest]
        );
        for window in &closed {
            assert_eq!(staging.take(*window).len(), 1);
        }
        // Later records of the committed windows: a delta on its base
        // merges, records applied already (committed, or merged later)
        // are duplicates.
        let outcome = staging.stage(
            vec![
                record(0, earlier, 1, 1),
                record(0, earlier, 1, 1),
                record(0, earlier, 1, 0),
                record(0, newest, 2, 0),
            ],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!(
            (outcome.report.merged_late, outcome.report.duplicate),
            (1, 3)
        );
        let windows: Vec<i64> = outcome.late.keys().map(|w| w.end_ms).collect();
        assert_eq!(windows, [earlier]);
        // A request two windows on: the window between closes with no
        // state; its records coming later are to store it with, and a
        // repeat of one is a duplicate.
        let latest = newest + 2 * width;
        staging.stage(
            vec![record(0, latest, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        let closed = ingestion.close();
        assert_eq!(closed.len(), 2);
        for window in &closed {
            staging.take(*window);
        }
        let between = newest + width;
        let outcome = staging.stage(
            vec![record(0, between, 1, 0), record(0, between, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!(
            (outcome.report.merged_late, outcome.report.duplicate),
            (1, 1)
        );
        assert_eq!(
            outcome.late.keys().map(|w| w.end_ms).collect::<Vec<_>>(),
            [between]
        );
        // One past the view's retention is late.
        let outcome = staging.stage(
            vec![record(0, earlier - 100 * width, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!(outcome.report.dropped_late, 1);
        assert!(outcome.late.is_empty());
    }

    /// Two late states with equal bytes (two late samples of equal value)
    /// are two records, sequences 1 and 2: both merge. The old duplicate
    /// check by bytes kept only the first.
    #[test]
    fn late_states_with_equal_bytes_both_merge() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let end = 100 * width;
        staging.stage(
            vec![record(0, end, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        let outcome = staging.stage(
            vec![record(0, end, 1, 1), record(0, end, 1, 2)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!(
            (outcome.report.merged_late, outcome.report.duplicate),
            (2, 0)
        );
        assert_eq!(outcome.late.values().map(Vec::len).sum::<usize>(), 2);
    }

    /// Monotonic (and wall-clock) time `ms`.
    fn at(ms: i64) -> ClockReading {
        ClockReading {
            wall_ms: ms,
            monotonic_ms: ms,
        }
    }

    /// A collector exporting concurrently: a delta that comes before its
    /// state sequence's previous record, and a new instance id's delta before its full,
    /// are held, then applied in order once their bases come (in a closed
    /// window through the late merge path, in an open one staged). A
    /// repeat of a held record is a duplicate. Nothing is incomplete.
    #[test]
    fn records_before_their_base_wait_for_it() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let (first, second) = (100 * width, 101 * width);
        staging.stage(
            vec![record(0, first, 1, 0)],
            &mut ingestion,
            at(0),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        let outcome = staging.stage(
            vec![
                record(0, first, 1, 3),
                record(0, first, 1, 2),
                record(0, first, 2, 1),
                record(0, first, 1, 3),
            ],
            &mut ingestion,
            at(10),
            &metrics,
        );
        let report = &outcome.report;
        assert_eq!(
            (report.held, report.duplicate, report.merged_late),
            (3, 1, 0)
        );
        assert!(outcome.late.is_empty());
        let outcome = staging.stage(
            vec![record(0, first, 1, 1), record(0, first, 2, 0)],
            &mut ingestion,
            at(20),
            &metrics,
        );
        let report = &outcome.report;
        assert_eq!(
            (report.merged_late, report.held, report.incomplete),
            (5, 0, 0)
        );
        assert_eq!(
            outcome.late[&ClosedWindow {
                group: 0,
                end_ms: first
            }]
                .len(),
            5
        );
        assert!(staging.held.is_empty());
        assert_eq!(
            staging.committed_window_sequences[&(0, first)]
                .iter()
                .map(|&(_, state_sequence)| state_sequence)
                .collect::<Vec<_>>(),
            vec![
                StateSequence {
                    collector_instance_id: 1,
                    last_sequence: 3
                },
                StateSequence {
                    collector_instance_id: 2,
                    last_sequence: 1
                }
            ]
        );
        // An open window: the delta first, then its full, in one request.
        let outcome = staging.stage(
            vec![record(0, second, 1, 1), record(0, second, 1, 0)],
            &mut ingestion,
            at(30),
            &metrics,
        );
        let report = &outcome.report;
        assert_eq!((report.held, report.staged, report.merged), (1, 1, 1));
        assert!(staging
            .expire_held(&ingestion, at(1_000_000), &metrics)
            .is_empty());
    }

    /// A held record whose base has not come once the base wait (the
    /// collector's declared close delay plus the skew allowance) has passed
    /// marks its window
    /// incomplete, once, and the window's other held records are dropped;
    /// later records of the window are not applied. Before the wait,
    /// nothing is marked; other windows are untouched.
    #[test]
    fn a_base_missing_past_the_base_wait_marks_its_window_incomplete() {
        let (mut ingestion, width) = ingestion();
        let wait = CollectorViewOptions::default().close_wait_ms as i64;
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let (first, second, third) = (100 * width, 101 * width, 102 * width);
        staging.stage(
            vec![record(0, first, 1, 0), record(0, second, 1, 0)],
            &mut ingestion,
            at(0),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        // A gap in the first window (sequence 1 lost), and a new instance id's
        // delta whose full was lost.
        let outcome = staging.stage(
            vec![record(0, first, 1, 2), record(0, first, 2, 1)],
            &mut ingestion,
            at(100),
            &metrics,
        );
        assert_eq!(outcome.report.held, 2);
        assert!(staging
            .expire_held(&ingestion, at(100 + wait - 1), &metrics)
            .is_empty());
        assert_eq!(
            staging.expire_held(&ingestion, at(100 + wait), &metrics),
            [ClosedWindow {
                group: 0,
                end_ms: first
            }]
        );
        assert!(staging.held.is_empty());
        // Its base, late: the window is incomplete, nothing is applied.
        let outcome = staging.stage(
            vec![record(0, first, 1, 1), record(0, second, 1, 1)],
            &mut ingestion,
            at(200 + wait),
            &metrics,
        );
        let report = &outcome.report;
        assert_eq!((report.incomplete, report.merged_late), (1, 1));
        assert_eq!(
            outcome.late.keys().map(|w| w.end_ms).collect::<Vec<_>>(),
            [second]
        );
        // An open window's delta whose full never comes.
        staging.stage(
            vec![record(0, third, 1, 1)],
            &mut ingestion,
            at(300 + wait),
            &metrics,
        );
        assert_eq!(
            staging.expire_held(&ingestion, at(300 + 2 * wait), &metrics),
            [ClosedWindow {
                group: 0,
                end_ms: third
            }]
        );
        assert!(staging
            .expire_held(&ingestion, at(400 + 2 * wait), &metrics)
            .is_empty());
    }

    /// A collector-views file's declared close delay, plus the skew
    /// allowance, is the idle close and the base wait.
    #[test]
    fn the_idle_close_is_the_files_close_delay_plus_skew() {
        let plan = one_query_plan("sum_over_time(data[1m])", false);
        let file = common::CollectorViewsFile {
            installable_plan_wire_version: 16,
            plan_id: plan.dag.plan_id(),
            backend_reads_raw: BTreeMap::new(),
            window_close_delay_ms: 3_000,
            dag: plan.dag.clone(),
        };
        let options = CollectorViewOptions::try_from(&file).unwrap();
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
            let file = common::CollectorViewsFile {
                installable_plan_wire_version: 16,
                plan_id: plan.dag.plan_id(),
                backend_reads_raw: BTreeMap::from([
                    ("data".to_string(), read_raw),
                    ("other".to_string(), false),
                ]),
                window_close_delay_ms: 3_000,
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
                IngestionOptions {
                    raw_metrics: RawMetrics::of_views_file(&file),
                    ..IngestionOptions::default()
                },
                asap_executor::runtime::Limits { max_bytes: 1 << 30 },
                &CollectorViewOptions::try_from(&file).unwrap(),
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
            IngestionOptions::default(),
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &options,
        )
        .unwrap();
        let collector = CollectorViews::new(&plan.dag, &ingestion, &precompute, 0).unwrap();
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
            state_sequences: Vec::new(),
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
            IngestionOptions::default(),
            asap_executor::runtime::Limits { max_bytes: 1 << 30 },
            &options,
        )
        .unwrap();
        let collector = CollectorViews::new(&plan.dag, &ingestion, &precompute, 0).unwrap();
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
                state_sequences: Vec::new(),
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
