//! Collector view states: windowed summary states a collector built for a
//! materialized view of the installed plan, as the ingest adapter decoded
//! them (docs/design/collector-sketch-ingest.md, §4 and §6). Nested as the
//! OTAP tiers they travel in: view (Schema) → series (Dictionary) → state
//! (Record).

pub use asap_types::plan::materialized_view::ViewStateKey;

use crate::{LabelSet, PhysicalASAPNodeId};

/// The collector states of one request: what an ingest adapter hands the
/// precompute engine. Here because the adapter depends only on `common`
/// and builds it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ViewStateBatch {
    pub views: Vec<CollectorViewStates>,
}

/// One collector view's states (Schema tier): the view identity its
/// metric's metadata carries.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorViewStates {
    /// `PhysicalASAPDAG::plan_id()` of the plan the collector loaded; for logs only.
    pub plan_id: String,
    /// The view's node in that plan; for logs only (node ids change with the plan).
    pub node_id: PhysicalASAPNodeId,
    /// The view's `MaterializedView::view_state_key()`, as the collector
    /// read it from its copy of the plan: what finds the installed view.
    pub key: ViewStateKey,
    /// The collector instance that sent the states (`asap.producer_epoch`):
    /// a restarted collector has a new epoch, and new state sequences (§8).
    pub producer_epoch: u64,
    pub series: Vec<CollectorSeriesStates>,
}

/// One series' states (Dictionary tier).
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorSeriesStates {
    /// Built by the adapter's label function for raw samples; `__name__`
    /// is the source metric (the metric's name before `.asap_view.`).
    pub labels: LabelSet,
    pub records: Vec<ViewStateRecord>,
}

/// One state of one window `(window_start_ms, window_end_ms]` (Record tier):
/// a record of its `(view, series, window)` state sequence (§8).
#[derive(Debug, Clone, PartialEq)]
pub struct ViewStateRecord {
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    /// The view's state encoding: ASAPv1 for a sketch, `[version][kind]`
    /// then the executor's one-record view layout for an exact accumulator.
    /// For a full, the state sequence's state so far; for a delta, the state of
    /// the samples since its base.
    pub state_bytes: Vec<u8>,
    /// Its place in its state sequence: 0 for a full.
    pub sequence: u64,
    /// Full or delta, with a delta's base.
    pub kind: StateKind,
}

/// Whether a record starts its state sequence or applies onto its base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateKind {
    /// Sequence 0: the state sequence's state so far.
    Full,
    /// The state of the samples since record `base_sequence`, which is
    /// `sequence - 1`.
    Delta { base_sequence: u64 },
}
