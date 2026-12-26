//! Collector view states: windowed summary states a collector built for a
//! materialized view of the installed plan, read from the view metrics the
//! OTLP adapter decoded ([`view_states_of`]; docs/design/collector-sketch-ingest.md,
//! §4 and §6). Nested as the OTAP tiers they travel in: view (Schema) →
//! series (Dictionary) → state (Record).

use std::collections::HashMap;
use std::hash::Hash;

use crate::CollectorViewMetric;
use asap_collector_contract::metadata::{
    view_metric_name, COLLECTOR_INSTANCE_ID, NODE_ID, PLAN_ID, STATE_ATTRIBUTE, VIEW_NAME_INFIX,
    VIEW_SELECTION, VIEW_STATE_KEY,
};
use asap_collector_contract::state_sequence::unframe_sequence;
use asap_collector_contract::view_match::ViewMatchKey;
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;

/// The collector states of one request, each series as `Series`, the
/// adapter's series handle (interned as a raw sample's series is).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
pub struct ViewStateBatch<Series> {
    pub views: Vec<CollectorViewStates<Series>>,
}

impl<Series> Default for ViewStateBatch<Series> {
    fn default() -> Self {
        Self { views: Vec::new() }
    }
}

/// One collector view's states (Schema tier): the view identity its
/// metric's metadata carries.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
pub struct CollectorViewStates<Series> {
    /// `PhysicalASAPDAG::plan_id()` of the plan the collector loaded; for logs only.
    pub plan_id: String,
    /// The view's node in that plan; for logs only (node ids change with the plan).
    pub node_id: PhysicalASAPNodeId,
    /// The view's state key and its coverage's selection, as the collector
    /// read them from its copy of the plan: what finds the installed view
    /// (two views of one key and different label matchers differ by their
    /// selections).
    pub match_key: ViewMatchKey,
    /// The collector instance that sent the states (`asap.collector_instance_id`):
    /// a restarted collector has a new instance id, and new state sequences (§8).
    pub collector_instance_id: u64,
    pub series: Vec<CollectorSeriesStates<Series>>,
}

/// One series' states (Dictionary tier).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
pub struct CollectorSeriesStates<Series> {
    /// The series as the adapter's builder interned it (in the data plane
    /// a `&'static Series`): its labels built as for a raw sample,
    /// `__name__` the source metric (the metric's name before
    /// `.asap_view.`).
    pub series: Series,
    pub states: Vec<WindowState>,
}

/// One state of one window `(window_start_ms, window_end_ms]` (Record tier):
/// a record of its `(view, series, window)` state sequence (§8).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
pub struct WindowState {
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    /// The view's state encoding: ASAPv1 for a sketch, `[version][kind]`
    /// then the executor's one-record view layout for an exact accumulator.
    /// For a full, the state sequence's state so far; for a delta, the state of
    /// the samples since its base.
    pub state_bytes: Vec<u8>,
    /// Its place in its state sequence: 0 for a full, else a delta onto
    /// record `sequence - 1`.
    pub sequence: u64,
}

/// A view metric whose metadata lacks or misstates the view identity, or
/// one of whose states has a missing or bad sequence frame: the whole
/// request is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("metric {metric}: view identity: {reason}")]
pub struct ViewIdentityError {
    pub metric: String,
    pub reason: String,
}

/// The view states of a request's view `metrics`: each metric's view
/// identity read from its metadata (`asap.plan_id`, `asap.node_id`,
/// `asap.view_state_key`, `asap.view_selection`,
/// `asap.collector_instance_id`) and its name checked to be
/// `<source metric>.asap_view.<node_id>`; each point's sequence frame
/// (§8: its sequence, full or delta) taken off its state bytes. Metrics of
/// one identity are one view, and a series' states in it one series, in
/// request order. `Err` on the first metric or point that does not parse.
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
pub fn view_states_of<Series: Copy + Eq + Hash>(
    metrics: Vec<CollectorViewMetric<Series>>,
) -> Result<ViewStateBatch<Series>, ViewIdentityError> {
    let mut batch = ViewStateBatch::default();
    // Each series' place in its view's series, by view index.
    let mut series_index: HashMap<(usize, Series), usize> = HashMap::new();
    for metric in metrics {
        let refused = |reason: String| ViewIdentityError {
            metric: metric.name.clone(),
            reason,
        };
        let (plan_id, node_id, match_key, collector_instance_id) =
            view_identity(&metric.name, &metric.metadata).map_err(refused)?;
        let view = match batch.views.iter().position(|view| {
            view.node_id == node_id
                && view.collector_instance_id == collector_instance_id
                && view.plan_id == plan_id
                && view.match_key == match_key
        }) {
            Some(view) => view,
            None => {
                batch.views.push(CollectorViewStates {
                    plan_id,
                    node_id,
                    match_key,
                    collector_instance_id,
                    series: Vec::new(),
                });
                batch.views.len() - 1
            }
        };
        let series = &mut batch.views[view].series;
        for points in metric.series {
            let index = *series_index
                .entry((view, points.series))
                .or_insert_with(|| {
                    series.push(CollectorSeriesStates {
                        series: points.series,
                        states: Vec::with_capacity(points.points.len()),
                    });
                    series.len() - 1
                });
            for point in points.points {
                let (sequence, state) = unframe_sequence(&point.framed_state)
                    .map_err(|reason| refused(format!("{STATE_ATTRIBUTE}: {reason}")))?;
                // The state is the frame's tail: drop the frame in place.
                let frame_bytes = point.framed_state.len() - state.len();
                let mut state_bytes = point.framed_state;
                state_bytes.drain(..frame_bytes);
                series[index].states.push(WindowState {
                    window_start_ms: point.window_start_ms,
                    window_end_ms: point.window_end_ms,
                    state_bytes,
                    sequence,
                });
            }
        }
    }
    Ok(batch)
}

/// The plan id, node id, match key and collector instance id view metric
/// `name`'s `metadata` names; `Err` with why not.
fn view_identity(
    name: &str,
    metadata: &[(String, String)],
) -> Result<(String, PhysicalASAPNodeId, ViewMatchKey, u64), String> {
    // A key given twice: the last one counts, as the adapter read metadata
    // before.
    let text = |key: &str| {
        metadata
            .iter()
            .rev()
            .find(|(entry_key, _)| entry_key == key)
            .map(|(_, value)| value.as_str())
            .ok_or_else(|| format!("no {key} in the metric's metadata"))
    };
    let plan_id = text(PLAN_ID)?;
    if plan_id.is_empty() {
        return Err(format!("no {PLAN_ID} in the metric's metadata"));
    }
    let node_id: PhysicalASAPNodeId = text(NODE_ID)?
        .parse()
        .map_err(|e| format!("{NODE_ID}: {e}"))?;
    let match_key =
        ViewMatchKey::from_metadata_texts(text(VIEW_STATE_KEY)?, text(VIEW_SELECTION)?)?;
    let collector_instance_id: u64 = text(COLLECTOR_INSTANCE_ID)?
        .parse()
        .map_err(|e| format!("{COLLECTOR_INSTANCE_ID}: {e}"))?;
    if !name
        .strip_suffix(&view_metric_name("", node_id as u64))
        .is_some_and(|source| !source.is_empty())
    {
        return Err(format!(
            "the name is not <source metric>{VIEW_NAME_INFIX}{node_id}"
        ));
    }
    Ok((
        plan_id.to_string(),
        node_id,
        match_key,
        collector_instance_id,
    ))
}

#[cfg(test)]
mod tests;
