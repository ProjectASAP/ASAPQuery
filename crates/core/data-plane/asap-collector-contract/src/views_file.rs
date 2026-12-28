//! `collector-views.json`: the part of an installed plan the collector
//! runs, which the control plane writes and the collector and the data
//! plane load.

use std::collections::{BTreeMap, BTreeSet};

use asap_types::deployment_capabilities::source::SourceCapabilities;
use asap_types::ir::operator::arguments::Source;
use asap_types::ir::{NonASAPOp, Operator};
use asap_types::plan::installable_plan::InstallablePlan;
use asap_types::plan::materialized_view::{InstallableDagError, MaterializedView};
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::plan::INSTALLABLE_PLAN_WIRE_VERSION;
use serde::{Deserialize, Serialize};

use crate::prometheus_labels::promoted_resource_attributes;
use crate::view_match::{distinct_match_keys, SharedMatchKey, ViewMatchKey};

/// Each collector view's match key and node id, sorted by node id
/// ([`CollectorViewsFile::views_by_match_key`]).
type ViewsByMatchKey = Vec<(ViewMatchKey, PhysicalASAPNodeId)>;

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

    /// The collector views of the file: the materialized views of `dag`, in
    /// dependency order. The one check of a file the collector and the data
    /// plane load:
    ///
    /// - An empty `dag` ([`PhysicalASAPDAG::is_empty`]: the source phase
    ///   pushed nothing to the source) has no views.
    /// - Any other `dag` must be a valid installable DAG
    ///   ([`PhysicalASAPDAG::materialized_views`]); one with nodes but no
    ///   roots is not.
    /// - No metric is dropped without a view: a metric marked `false` in
    ///   `backend_reads_raw` (its raw samples are dropped) must be read by a
    ///   `Scan` of `dag`, which validation makes reach a view. So with an
    ///   empty `dag` every metric is read raw.
    /// - No two views have one match key ([`distinct_match_keys`]): a
    ///   receiver could not tell their states apart.
    pub fn materialized_views(&self) -> Result<Vec<MaterializedView>, CollectorViewsFileError> {
        self.checked_views().map(|(views, _)| views)
    }

    /// Each collector view's match key and node id, sorted by node id, of a
    /// file that passes [`Self::materialized_views`]' check.
    pub fn views_by_match_key(
        &self,
    ) -> Result<Vec<(ViewMatchKey, PhysicalASAPNodeId)>, CollectorViewsFileError> {
        self.checked_views().map(|(_, keys)| keys)
    }

    /// The views of [`Self::materialized_views`] and their match keys
    /// sorted by node id, once the file passes the check.
    fn checked_views(
        &self,
    ) -> Result<(Vec<MaterializedView>, ViewsByMatchKey), CollectorViewsFileError> {
        let views = if self.dag.is_empty() {
            Vec::new()
        } else {
            self.dag
                .materialized_views()
                .map_err(CollectorViewsFileError::InvalidDag)?
        };
        let scanned: BTreeSet<&str> = self
            .dag
            .nodes
            .iter()
            .filter_map(|node| match &node.payload {
                Operator::NonASAP(NonASAPOp::Scan {
                    source: Source::TimeSeries { metric },
                    ..
                }) => Some(metric.as_str()),
                _ => None,
            })
            .collect();
        if let Some((metric, _)) = self
            .backend_reads_raw
            .iter()
            .find(|(metric, read_raw)| !**read_raw && !scanned.contains(metric.as_str()))
        {
            return Err(CollectorViewsFileError::RawDroppedWithoutView {
                metric: metric.clone(),
            });
        }
        let keys = distinct_match_keys(
            views
                .iter()
                .map(|view| (ViewMatchKey::of_view(view), view.node_id))
                .collect(),
        )
        .map_err(CollectorViewsFileError::SharedMatchKey)?;
        Ok((views, keys))
    }
}

/// Why a collector-views file is refused ([`CollectorViewsFile::materialized_views`]).
/// Each is bad input: a file the planner does not write.
#[derive(Debug, Clone, PartialEq)]
pub enum CollectorViewsFileError {
    /// `dag` is neither empty nor a valid installable DAG.
    InvalidDag(InstallableDagError),
    /// `metric` is marked `false` in `backend_reads_raw` (its raw samples
    /// are dropped) but no `Scan` of `dag` reads it: its data would be lost.
    RawDroppedWithoutView {
        /// The metric's name.
        metric: String,
    },
    /// Two views of `dag` have one match key: a receiver could not tell
    /// their states apart.
    SharedMatchKey(SharedMatchKey),
}

impl std::fmt::Display for CollectorViewsFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidDag(error) => error.fmt(f),
            Self::RawDroppedWithoutView { metric } => write!(
                f,
                "backend_reads_raw marks metric {metric} false, but no collector view reads it: \
                 its samples would be dropped. Write the file again from its plan, or mark \
                 {metric} true"
            ),
            Self::SharedMatchKey(shared) => shared.fmt(f),
        }
    }
}

impl std::error::Error for CollectorViewsFileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidDag(error) => Some(error),
            Self::SharedMatchKey(shared) => Some(shared),
            Self::RawDroppedWithoutView { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The collector-views file `asapdb-cli plan` writes for the
    /// parallelism viewer's example (its golden file).
    const GOLDEN_FILE: &str =
        include_str!("../../../../../bins/asapdb-cli/tests/data/collector-views.json");
    /// The collector capabilities the tests use.
    const SOURCE_CAPABILITIES: &str = include_str!(
        "../../../../../crates/core/planner/asap-planner-integration-tests/tests/deployment_phases/data/source-capabilities.json"
    );

    /// A plan whose DAG is `dag` (the plan id `new` copies is its DAG's).
    fn plan_of(dag: &PhysicalASAPDAG) -> InstallablePlan {
        InstallablePlan {
            wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
            dag: dag.clone(),
            query_texts: Vec::new(),
            free_variables: Vec::new(),
        }
    }

    /// `new` fills in the wire version and the plan's id, carries the
    /// source's close delay over, keeps the sub-DAG and raw reads as given,
    /// and normalizes the promote list as a flag is read: each name
    /// trimmed, empty names left out, repeated names kept.
    #[test]
    fn new_fills_in_the_plan_fields_and_normalizes_the_promote_list() {
        let golden: CollectorViewsFile = serde_json::from_str(GOLDEN_FILE).unwrap();
        let mut capabilities = SourceCapabilities::from_json(SOURCE_CAPABILITIES).unwrap();
        capabilities.window_close_delay_ms = 1234;
        let plan = plan_of(&golden.dag);
        let promote = [" a ", "", "b", "a"].map(String::from);
        let file = CollectorViewsFile::new(
            &plan,
            golden.dag.clone(),
            golden.backend_reads_raw.clone(),
            &capabilities,
            &promote,
        );
        assert_eq!(
            file,
            CollectorViewsFile {
                installable_plan_wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
                plan_id: plan.dag.plan_id(),
                backend_reads_raw: golden.backend_reads_raw.clone(),
                window_close_delay_ms: 1234,
                promote_resource_attributes: ["a", "b", "a"].map(String::from).to_vec(),
                dag: golden.dag.clone(),
            }
        );
        assert!(file.views_by_match_key().is_ok());
    }

    /// The golden file with its sub-DAG emptied and every metric read raw,
    /// as the source phase writes it when nothing is pushed to the source.
    fn file_with_empty_dag() -> CollectorViewsFile {
        let mut file: CollectorViewsFile = serde_json::from_str(GOLDEN_FILE).unwrap();
        file.dag = PhysicalASAPDAG {
            nodes: Vec::new(),
            edges: Vec::new(),
            roots: Vec::new(),
            scalar_roots: Vec::new(),
        };
        for read_raw in file.backend_reads_raw.values_mut() {
            *read_raw = true;
        }
        file
    }

    /// An empty sub-DAG with a metric whose raw samples are dropped would
    /// lose that metric's data: refused, naming the metric.
    #[test]
    fn an_empty_dag_that_drops_a_metric_is_refused() {
        let mut file = file_with_empty_dag();
        file.backend_reads_raw.insert("data".into(), false);
        assert_eq!(
            file.materialized_views(),
            Err(CollectorViewsFileError::RawDroppedWithoutView {
                metric: "data".into()
            })
        );
        let err = file.materialized_views().unwrap_err().to_string();
        assert!(err.contains("metric data false"), "{err}");
        // The contract is shared by the collector and the data plane: its
        // message names no tool (the data plane adds how to write the file).
        assert!(!err.contains("asapdb-cli"), "{err}");
    }

    /// The golden file with views, plus a dropped metric no `Scan` of its
    /// sub-DAG reads: refused, though its views are valid.
    #[test]
    fn a_dropped_metric_no_view_reads_is_refused() {
        let mut file: CollectorViewsFile = serde_json::from_str(GOLDEN_FILE).unwrap();
        assert!(file.materialized_views().is_ok());
        file.backend_reads_raw.insert("not_scanned".into(), false);
        assert_eq!(
            file.materialized_views(),
            Err(CollectorViewsFileError::RawDroppedWithoutView {
                metric: "not_scanned".into()
            })
        );
    }

    /// A file whose sub-DAG is empty (nothing pushed to the source) has no
    /// views, and is not an error.
    #[test]
    fn views_by_match_key_gives_no_views_for_an_empty_dag() {
        assert_eq!(file_with_empty_dag().views_by_match_key(), Ok(Vec::new()));
    }

    /// A sub-DAG with nodes but no roots is not what the source phase
    /// writes: `views_by_match_key` still refuses it.
    #[test]
    fn views_by_match_key_refuses_nodes_without_roots() {
        let golden: CollectorViewsFile = serde_json::from_str(GOLDEN_FILE).unwrap();
        let mut file = file_with_empty_dag();
        file.dag.nodes = golden.dag.nodes.clone();
        file.dag.edges = golden.dag.edges.clone();
        let err = file.views_by_match_key().unwrap_err().to_string();
        assert!(err.contains("no query roots"), "{err}");
    }

    /// A sub-DAG with a root but no nodes names a missing node:
    /// `views_by_match_key` refuses it.
    #[test]
    fn views_by_match_key_refuses_a_root_without_nodes() {
        let golden: CollectorViewsFile = serde_json::from_str(GOLDEN_FILE).unwrap();
        let mut file = file_with_empty_dag();
        file.dag.roots = golden.dag.roots.clone();
        assert!(file.views_by_match_key().is_err());
    }

    /// The golden file with its view twice: a second node of the same
    /// definition (id 999999), a second edge into it, and a second root.
    fn file_with_its_view_twice() -> CollectorViewsFile {
        let mut text: serde_json::Value = serde_json::from_str(GOLDEN_FILE).unwrap();
        let dag = &mut text["dag"];
        let root = dag["roots"][0].clone();
        let node = |dag: &serde_json::Value| {
            dag["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|node| node["id"] == root)
                .unwrap()
                .clone()
        };
        let mut copy = node(dag);
        copy["id"] = 999_999.into();
        dag["nodes"].as_array_mut().unwrap().push(copy);
        let mut edge = dag["edges"]
            .as_array()
            .unwrap()
            .iter()
            .find(|edge| edge["consumer"] == root)
            .unwrap()
            .clone();
        edge["consumer"] = 999_999.into();
        dag["edges"].as_array_mut().unwrap().push(edge);
        dag["roots"].as_array_mut().unwrap().push(999_999.into());
        serde_json::from_value(text).unwrap()
    }

    /// A file with two views of one match key: a receiver could not tell
    /// their states apart, so `materialized_views` (the one check the
    /// collector and the data plane load the file with) refuses it,
    /// naming both nodes.
    #[test]
    fn materialized_views_refuses_two_views_of_one_match_key() {
        let file = file_with_its_view_twice();
        let golden: CollectorViewsFile = serde_json::from_str(GOLDEN_FILE).unwrap();
        assert_eq!(
            file.materialized_views(),
            Err(CollectorViewsFileError::SharedMatchKey(SharedMatchKey {
                first: golden.dag.roots[0],
                second: 999_999,
            }))
        );
        let err = file.materialized_views().unwrap_err().to_string();
        assert!(
            err.contains("999999") && err.contains("could not be told apart"),
            "{err}"
        );
        assert!(file.views_by_match_key().is_err());
    }
}
