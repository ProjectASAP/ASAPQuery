//! Collector views (docs/design/collector-sketch-ingest.md, §6): views of the
//! installed plan a collector builds, whose windowed states arrive over
//! OTLP ([`common::ViewStateBatch`]) instead of being computed here.
//!
//! A state goes through three steps:
//!
//! 1. [`CollectorViews::check`], on the HTTP thread: finds the view by
//!    `(plan_id, node_id)`, checks its key, metric name and window, interns
//!    the series as a raw sample's, and decodes the ASAPv1 bytes into the
//!    view's kernel. A state failing a check is rejected with a reason.
//! 2. [`Staging::stage`], on the ingest coordinator: a state of a window
//!    not yet committed is staged per `(view, series, window)`, a repeat of
//!    a state seen (equal bytes) is a duplicate, and a different state of
//!    the same series and window is merged into the staged one. A state of
//!    a committed window still kept is merged into it later
//!    ([`crate::ingestion::Precompute::merge_late`]); one of a window past
//!    retention, or of one never stored, is dropped as late.
//! 3. The windows a request staged close when the request ends
//!    ([`crate::ingestion`]): their staged states become the window's rows
//!    ([`CollectorViews::rows`]), committed by the precompute committer as
//!    a computed window is, and the request is answered once they are. A
//!    window with no state is not stored, so a query reading it is not
//!    answered from the plan.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use asap_executor::planner::ir::schema::{FieldDataType, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::ir::{ASAPOp, Operator};
use asap_executor::planner::plan::materialized_view::ViewStateKey;
use asap_executor::planner::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_executor::summary_kernels::factory::create_planner_accumulator;
use asap_executor::values::{Batch, SchemaRef, Value};
use asap_executor::AggregateCore;
use common::{ViewStateBatch, MAX_TIME_MS};
use internal_metrics::Metrics;
use storage::persist::Asapv1Decoder;
use storage::series_ids::{intern_pairs, Series};

use crate::ingestion::{ClockReading, ClosedWindow, Computed, DagIndex, Ingestion, Precompute};

/// Which views of the installed plan a collector builds, and how long after
/// a window's end, with no state arriving, it closes on the clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectorViewOptions {
    /// The plan the views were cut from (`PhysicalASAPDAG::plan_id()`):
    /// installing another plan is refused. `None`: not checked.
    pub plan_id: Option<String>,
    pub views: BTreeSet<PhysicalASAPNodeId>,
    /// While no state arrives, a window closes once its end plus this has
    /// passed on the monotonic clock, counted from the newest state's
    /// window: the collector's window close delay and an allowance for
    /// clock skew. States of it coming later merge in.
    pub idle_close_ms: u64,
}

impl Default for CollectorViewOptions {
    /// No collector views; today's collector closes a window 6 s after its
    /// end, and 2 s are allowed for clock skew.
    fn default() -> Self {
        Self {
            plan_id: None,
            views: BTreeSet::new(),
            idle_close_ms: 8_000,
        }
    }
}

impl From<&common::CollectorViewsFile> for CollectorViewOptions {
    /// The collector views a collector-views file lists, of its plan.
    /// The file does not carry the collector's close delay: windows close
    /// on the clock after the default allowance.
    fn from(file: &common::CollectorViewsFile) -> Self {
        Self {
            plan_id: Some(file.plan_id.clone()),
            views: file.outputs.iter().copied().collect(),
            ..Self::default()
        }
    }
}

/// Why a state was rejected, as `asap_collector_states_rejected_total`'s
/// `reason`.
pub mod reject {
    /// Another plan's view.
    pub const OTHER_PLAN: &str = "other_plan";
    /// No collector view of the installed plan has this node id.
    pub const UNKNOWN_VIEW: &str = "unknown_view";
    /// The view's state key differs from the installed view's.
    pub const KEY_MISMATCH: &str = "key_mismatch";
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
    /// Ignored: equal to a state already staged for its series and window.
    pub duplicate: u64,
    /// Merged into the state staged for its series and window.
    pub merged: u64,
    /// Of a closed window still kept: merged into it, or stored with it
    /// when it closed without states.
    pub late_merged: u64,
    /// Dropped: its window is past its view's retention.
    pub late_dropped: u64,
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
        self.late_merged += other.late_merged;
        self.late_dropped += other.late_dropped;
        for (reason, count) in other.rejected {
            *self.rejected.entry(reason).or_default() += count;
        }
    }
}

/// What happened to a staged state or a window, as the
/// `asap_collector_states_*` series' `outcome`.
pub mod outcome {
    pub const STAGED: &str = "staged";
    pub const DUPLICATE: &str = "duplicate";
    pub const MERGED: &str = "merged";
    /// Of a closed window still kept: merged into it (or stored with it).
    pub const LATE_MERGED: &str = "late_merged";
    /// Its window was past its view's retention when it arrived.
    pub const LATE_DROPPED: &str = "late_dropped";
    /// Staged for a window skipped as past the view's retention.
    pub const EXPIRED: &str = "expired";
    /// A window committed with its staged states.
    pub const COMMITTED: &str = "committed";
    /// A window with no state at commit: not stored.
    pub const EMPTY: &str = "empty";
}

/// One state that passed the checks, for the coordinator to stage.
pub(crate) struct ArrivedState {
    pub group: usize,
    pub node_id: PhysicalASAPNodeId,
    pub series: &'static Series,
    pub end_ms: i64,
    /// The hash of its ASAPv1 bytes, which tells a repeat from a partial.
    pub hash: u64,
    pub state: Arc<dyn AggregateCore>,
}

/// One installed collector view.
struct CollectorView {
    group: usize,
    key: ViewStateKey,
    /// The metric its `Scan` reads: its rows' `__name__`.
    source_metric: String,
    width_ms: i64,
    decoder: Asapv1Decoder,
    /// Its rows' schema, and where the window end, the series identity
    /// and the state are.
    schema: SchemaRef,
    window_end_column: Option<usize>,
    identity_column: usize,
    state_column: usize,
}

/// The installed plan's collector views: what checks a state and turns
/// staged states into a window's rows.
pub(crate) struct CollectorViews {
    /// `PhysicalASAPDAG::plan_id()` of the installed plan.
    plan_id: String,
    views: HashMap<PhysicalASAPNodeId, CollectorView>,
    /// Each collector view's group's view.
    view_of_group: HashMap<usize, PhysicalASAPNodeId>,
    max_future_ms: i64,
    /// When each (view, reason) rejection was last logged.
    logged: Mutex<HashMap<(Option<PhysicalASAPNodeId>, &'static str), Instant>>,
}

/// How often a rejection of one view and reason is logged.
const LOG_INTERVAL: Duration = Duration::from_secs(60);

impl CollectorViews {
    /// The collector views of `dag`: the views of `ingestion`'s collector
    /// view groups (one view each, in `precompute`'s groups). Errs for a
    /// view that builds no sketch with an ASAPv1 encoding, that does not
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
        for group in (0..groups.len()).filter(|&group| ingestion.is_collector(group)) {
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
            let decoder = Asapv1Decoder::of_state(&*template)
                .ok_or_else(|| fail("its state has no ASAPv1 encoding".into()))?;
            let metrics = index.metrics_below(&[id], &BTreeSet::new());
            let [source_metric] = <[String; 1]>::try_from(metrics.into_iter().collect::<Vec<_>>())
                .map_err(|metrics| fail(format!("reads metrics {metrics:?}, not one")))?;
            let mut identity_column = None;
            let mut state_column = None;
            // A chain's rows start with their window's end, its time index.
            let window_end_column = schema.time_index;
            for (column, field) in schema.fields.iter().enumerate() {
                match &field.dtype {
                    _ if Some(column) == window_end_column => {}
                    _ if field.name == PROMQL_SERIES_IDENTITY => identity_column = Some(column),
                    FieldDataType::Plain(_) => {
                        return Err(fail(format!(
                            "its rows have column {}, which a collector state does not carry",
                            field.name
                        )))
                    }
                    _ => state_column = Some(column),
                }
            }
            let (Some(identity_column), Some(state_column)) = (identity_column, state_column)
            else {
                return Err(fail(
                    "its rows are not a series identity and a state".into(),
                ));
            };
            installed.insert(
                id,
                CollectorView {
                    group,
                    key: view.view_state_key().clone(),
                    source_metric,
                    width_ms,
                    decoder,
                    schema,
                    window_end_column,
                    identity_column,
                    state_column,
                },
            );
        }
        Ok(Self {
            plan_id: dag.plan_id(),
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
            let node_id = states.node_id;
            let mut reject = |reason: &'static str, count: u64, detail: &dyn Fn() -> String| {
                if count == 0 {
                    return;
                }
                *report.rejected.entry(reason).or_default() += count;
                // A view the installed plan has not is counted and logged
                // as one, whatever node id it names.
                let view = self.views.contains_key(&node_id).then_some(node_id);
                metrics.collector_states.rejected(view, reason, count);
                self.log_rejection(view, reason, detail);
            };
            let count = |series: &[common::CollectorSeriesStates]| -> u64 {
                series.iter().map(|s| s.records.len() as u64).sum()
            };
            let view = match self.views.get(&node_id) {
                _ if states.plan_id != self.plan_id => {
                    reject(reject::OTHER_PLAN, count(&states.series), &|| {
                        format!("plan {} is not the installed plan", states.plan_id)
                    });
                    continue;
                }
                None => {
                    reject(reject::UNKNOWN_VIEW, count(&states.series), &|| {
                        "no collector view of the installed plan has this node id".into()
                    });
                    continue;
                }
                Some(view) if view.key != states.key => {
                    reject(reject::KEY_MISMATCH, count(&states.series), &|| {
                        format!(
                            "view state key {:?} differs from the installed view's",
                            states.key
                        )
                    });
                    continue;
                }
                Some(view) => view,
            };
            for series in states.series {
                if series.labels.get("__name__") != Some(&view.source_metric) {
                    reject(reject::NAME, series.records.len() as u64, &|| {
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
                for record in series.records {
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
                    let Some(state) = view.decoder.decode(&record.asapv1) else {
                        reject(reject::DECODE, 1, &|| {
                            "the bytes are not a state of the view's sketch".into()
                        });
                        continue;
                    };
                    metrics
                        .collector_states
                        .arrived(node_id, (now_ms - end_ms).max(0));
                    let mut hasher = DefaultHasher::new();
                    record.asapv1.hash(&mut hasher);
                    arrived.push(ArrivedState {
                        group: view.group,
                        node_id,
                        series: interned,
                        end_ms,
                        hash: hasher.finish(),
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

    /// Whether group `group` is a collector view's.
    pub fn builds(&self, group: usize) -> bool {
        self.view_of_group.contains_key(&group)
    }

    /// The view collector view group `group` builds.
    pub fn view_of_group(&self, group: usize) -> PhysicalASAPNodeId {
        self.view_of_group[&group]
    }

    /// The rows of `window` of a collector view's group holding `states`,
    /// one row per series, as the view's own run writes them: the states
    /// in their view layout, as a computed window seals its states, so a
    /// collector window takes the memory of a computed one.
    pub fn rows(&self, window: ClosedWindow, states: Vec<Staged>) -> Result<Computed, String> {
        let group = window.group;
        let view = &self.views[&self.view_of_group(group)];
        let family = view.schema.fields[view.state_column].dtype.clone();
        let rows = states
            .into_iter()
            .map(|staged| {
                let mut row = vec![Value::Null; view.schema.fields.len()];
                if let Some(column) = view.window_end_column {
                    row[column] = Value::Timestamp(window.end_ms);
                }
                row[view.identity_column] = Value::Utf8(staged.series.identity.clone());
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
pub(crate) struct Staged {
    series: &'static Series,
    state: Arc<dyn AggregateCore>,
    /// The hashes of every state merged into it: a repeat of any is a
    /// duplicate, even after a later partial was merged.
    hashes: Vec<u64>,
}

/// The collector states staged per window and series, on the ingest
/// coordinator, and the hashes of the states of each committed window
/// still kept.
#[derive(Default)]
pub(crate) struct Staging {
    /// By `(group, window end)`, then by series id.
    windows: BTreeMap<(usize, i64), BTreeMap<u32, Staged>>,
    /// Per committed window still kept, by `(group, window end)`, the
    /// hashes of every state merged into each series' state: a repeat of
    /// one is a duplicate.
    committed: BTreeMap<(usize, i64), HashMap<u32, Vec<u64>>>,
}

impl Staging {
    /// Stages `states`, merging and deduplicating per series and window. A
    /// state of a closed window still kept that is no duplicate is
    /// returned, by window, to merge into it (or to store it with, when it
    /// closed without states); one of a window past retention is late. A view's group
    /// starts at the oldest window of its first states, and each group
    /// with staged windows is to close through its newest. Counts each
    /// state's outcome in `metrics`.
    pub fn stage(
        &mut self,
        states: Vec<ArrivedState>,
        ingestion: &mut Ingestion,
        now: ClockReading,
        metrics: &Metrics,
    ) -> (
        CollectorStateIngestReport,
        BTreeMap<ClosedWindow, Vec<Staged>>,
    ) {
        let mut report = CollectorStateIngestReport::default();
        let mut late: BTreeMap<ClosedWindow, Vec<Staged>> = BTreeMap::new();
        let mut oldest: BTreeMap<usize, i64> = BTreeMap::new();
        for state in &states {
            let end = oldest.entry(state.group).or_insert(state.end_ms);
            *end = (*end).min(state.end_ms);
        }
        for (group, end_ms) in oldest {
            ingestion.start_collector_group(group, end_ms);
        }
        // Committed windows no longer kept take no more states.
        let kept_after = ingestion.kept_after_ms();
        self.committed
            .retain(|&(group, end), _| kept_after[group].is_none_or(|kept_after| end > kept_after));
        let mut newest: BTreeMap<usize, i64> = BTreeMap::new();
        for arrived in states {
            let view = arrived.node_id;
            let key = (arrived.group, arrived.end_ms);
            if ingestion
                .closed_through(arrived.group)
                .is_some_and(|through| arrived.end_ms <= through)
            {
                // A window closed without states (its first come after a
                // later window's) is stored with them, if still kept.
                let kept =
                    kept_after[arrived.group].is_none_or(|kept_after| arrived.end_ms > kept_after);
                if !kept {
                    report.late_dropped += 1;
                    metrics
                        .collector_states
                        .outcome(view, outcome::LATE_DROPPED, 1);
                    continue;
                }
                let series = self.committed.entry(key).or_default();
                let hashes = series.entry(arrived.series.id).or_default();
                if hashes.contains(&arrived.hash) {
                    report.duplicate += 1;
                    metrics
                        .collector_states
                        .outcome(view, outcome::DUPLICATE, 1);
                    continue;
                }
                hashes.push(arrived.hash);
                report.late_merged += 1;
                metrics
                    .collector_states
                    .outcome(view, outcome::LATE_MERGED, 1);
                let window = ClosedWindow {
                    group: arrived.group,
                    end_ms: arrived.end_ms,
                };
                late.entry(window).or_default().push(Staged {
                    series: arrived.series,
                    state: arrived.state,
                    hashes: vec![arrived.hash],
                });
                continue;
            }
            let newest = newest.entry(arrived.group).or_insert(arrived.end_ms);
            *newest = (*newest).max(arrived.end_ms);
            let window = self.windows.entry(key).or_default();
            let Some(staged) = window.get_mut(&arrived.series.id) else {
                window.insert(
                    arrived.series.id,
                    Staged {
                        series: arrived.series,
                        state: arrived.state,
                        hashes: vec![arrived.hash],
                    },
                );
                report.staged += 1;
                metrics.collector_states.outcome(view, outcome::STAGED, 1);
                continue;
            };
            if staged.hashes.contains(&arrived.hash) {
                report.duplicate += 1;
                metrics
                    .collector_states
                    .outcome(view, outcome::DUPLICATE, 1);
                continue;
            }
            match staged.state.merge_with(&*arrived.state) {
                Ok(merged) => {
                    staged.state = Arc::from(merged);
                    staged.hashes.push(arrived.hash);
                    report.merged += 1;
                    metrics.collector_states.outcome(view, outcome::MERGED, 1);
                }
                Err(error) => {
                    *report.rejected.entry(reject::MERGE).or_default() += 1;
                    metrics
                        .collector_states
                        .rejected(Some(view), reject::MERGE, 1);
                    tracing::warn!(view, %error, "a collector state does not merge with the staged one");
                }
            }
        }
        for (group, end_ms) in newest {
            ingestion.collector_arrived(group, end_ms, now);
        }
        (report, late)
    }

    /// The states staged for `window`, removed, for it to commit; empty
    /// when none is (it is then not stored). Their hashes are kept while
    /// the window is, so a repeat is a duplicate.
    pub fn take(&mut self, window: ClosedWindow) -> Vec<Staged> {
        let key = (window.group, window.end_ms);
        let staged: Vec<Staged> = self
            .windows
            .remove(&key)
            .map(|series| series.into_values().collect())
            .unwrap_or_default();
        if !staged.is_empty() {
            let hashes = self.committed.entry(key).or_default();
            for state in &staged {
                hashes
                    .entry(state.series.id)
                    .or_default()
                    .extend(&state.hashes);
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
    use crate::ingestion::IngestionOptions;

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
        assert!(ingestion.is_collector(0));
        (ingestion, precompute.width_ms(0))
    }

    /// The plan of `quantile_over_time(0.99, data[1m])` within 5% over many
    /// series and no raw data: one DDSketch chain, one level.
    fn quantile_sketch_plan() -> common::InstallablePlan {
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": "promql", "repeating_queries": [{
                "query": "quantile_over_time(0.99, data[1m])",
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
            staged.push(Staged {
                series: intern_pairs(&[("__name__", "data"), ("job", &job)]),
                state: view.decoder.decode(&sketch.to_asapv1().unwrap()).unwrap(),
                hashes: Vec::new(),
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

    fn state(group: usize, end_ms: i64, hash: u64) -> ArrivedState {
        ArrivedState {
            group,
            node_id: 0,
            series: intern_pairs(&[("__name__", "data"), ("job", "collector-unit")]),
            end_ms,
            hash,
            state: Arc::new(DDSketchAccumulator::new(0.05)),
        }
    }

    /// A request's windows close through its newest when it ends, in any
    /// order within it. A later state of a closed window still kept is
    /// returned to merge into it (or to store it with) unless it repeats
    /// one seen; a state of a window past retention is late.
    #[test]
    fn windows_close_through_the_newest_staged_and_later_states_merge() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let earlier = 100 * width;
        let newest = earlier + width;
        // The newest window first, then the earlier one, and a partial and
        // a repeat of the newest.
        let (report, late) = staging.stage(
            vec![
                state(0, newest, 1),
                state(0, earlier, 2),
                state(0, newest, 4),
                state(0, newest, 1),
            ],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!((report.staged, report.merged, report.duplicate), (2, 1, 1));
        assert!(late.is_empty());
        let closed = ingestion.close();
        assert_eq!(
            closed.iter().map(|w| w.end_ms).collect::<Vec<_>>(),
            [earlier, newest]
        );
        for window in &closed {
            assert_eq!(staging.take(*window).len(), 1);
        }
        // Later states of the committed windows: new ones merge, repeats
        // (of a state committed, or merged later) are duplicates.
        let (report, late) = staging.stage(
            vec![
                state(0, earlier, 3),
                state(0, earlier, 3),
                state(0, earlier, 2),
                state(0, newest, 4),
            ],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!((report.late_merged, report.duplicate), (1, 3));
        let windows: Vec<i64> = late.keys().map(|w| w.end_ms).collect();
        assert_eq!(windows, [earlier]);
        // A request two windows on: the window between closes with no
        // state; its states coming later are to store it with, and a
        // repeat of one is a duplicate.
        let latest = newest + 2 * width;
        staging.stage(
            vec![state(0, latest, 5)],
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
        let (report, late) = staging.stage(
            vec![state(0, between, 6), state(0, between, 6)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!((report.late_merged, report.duplicate), (1, 1));
        assert_eq!(late.keys().map(|w| w.end_ms).collect::<Vec<_>>(), [between]);
        // One past the view's retention is late.
        let (report, late) = staging.stage(
            vec![state(0, earlier - 100 * width, 7)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        assert_eq!(report.late_dropped, 1);
        assert!(late.is_empty());
    }
}
