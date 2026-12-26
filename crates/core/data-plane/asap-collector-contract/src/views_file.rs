//! `collector-views.json`: the part of an installed plan the collector
//! runs, which the control plane writes and the collector and the data
//! plane load.

use std::collections::BTreeMap;

use asap_types::deployment_capabilities::source::SourceCapabilities;
use asap_types::plan::installable_plan::InstallablePlan;
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::plan::INSTALLABLE_PLAN_WIRE_VERSION;
use serde::{Deserialize, Serialize};

use crate::prometheus_labels::promoted_resource_attributes;
use crate::view_match::{distinct_match_keys, ViewMatchKey};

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
    /// ([`SourceCapabilities::window_close_delay_ms`]): the longest time after a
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

impl CollectorViewsFile {
    /// The collector-views file of the selected `plan` for the planner's
    /// source phase, as `asapdb-cli plan` writes it: the source's sub-DAG
    /// `dag` and its raw reads `backend_reads_raw` (the source assignment's),
    /// the plan's wire version and id, the collector's declared close delay,
    /// and the resource attributes promoted to labels, normalized as the OTLP
    /// label rules name them ([`promoted_resource_attributes`]).
    pub fn new(
        plan: &InstallablePlan,
        dag: PhysicalASAPDAG,
        backend_reads_raw: BTreeMap<String, bool>,
        capabilities: &SourceCapabilities,
        promote_resource_attributes: &[String],
    ) -> Self {
        Self {
            installable_plan_wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
            plan_id: plan.dag.plan_id(),
            backend_reads_raw,
            window_close_delay_ms: capabilities.window_close_delay_ms,
            promote_resource_attributes: promoted_resource_attributes(promote_resource_attributes),
            dag,
        }
    }

    /// Each materialized view of `dag` with its match key, sorted by node
    /// id. Errs when `dag` is not a valid installable DAG, or when two
    /// views share a match key ([`distinct_match_keys`]).
    pub fn views_by_match_key(&self) -> Result<Vec<(ViewMatchKey, PhysicalASAPNodeId)>, String> {
        let views = self
            .dag
            .materialized_views()
            .map_err(|error| error.to_string())?;
        distinct_match_keys(
            views
                .iter()
                .map(|view| (ViewMatchKey::of_view(view), view.node_id))
                .collect(),
        )
        .map_err(|shared| shared.to_string())
    }
}
