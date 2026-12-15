//! `collector-views.json`: the part of an installed plan the collector
//! runs, which the control plane writes and the collector and the data
//! plane load.

use std::collections::BTreeMap;

use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use serde::{Deserialize, Serialize};

/// `collector-views.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorViewsFile {
    /// The planner's `INSTALLABLE_PLAN_WIRE_VERSION` `dag` was written with.
    pub installable_plan_wire_version: u32,
    /// `PhysicalASAPDAG::plan_id()` of the installed plan (not of `dag`).
    pub plan_id: String,
    /// Per metric a `Scan` of the plan reads: whether the backend still
    /// reads its raw samples (a `Scan` of it feeds a node off the
    /// collector, or runs at query time). The collector drops the raw
    /// samples of the metrics marked `false`.
    pub backend_reads_raw: BTreeMap<String, bool>,
    /// The collector's declared `window_close_delay_ms`
    /// ([`crate::capabilities::CollectorCapabilities`]): the longest time after a
    /// window's end before the collector emits it. A receiver waits at
    /// least this long after a window's end before it closes a window the
    /// collector builds; the collector does not read it.
    pub window_close_delay_ms: u64,
    /// The resource attributes that are labels of every series of their
    /// resource, by their OTLP names (`deployment.environment`), as
    /// Prometheus' `otlp.promote_resource_attributes` (empty: none). The
    /// collector and the backend's OTLP path both read this list, so the
    /// collector keys and labels a series as the backend labels its raw
    /// samples ([`crate::prometheus_labels::ResourceLabels::new`]).
    pub promote_resource_attributes: Vec<String>,
    /// The collector sub-DAG, nodes and edges as in the installed plan. Its
    /// `roots` are the collector views, whose states leave the collector.
    pub dag: PhysicalASAPDAG,
}
