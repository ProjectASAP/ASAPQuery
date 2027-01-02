//! The plan a deployment runtime installs ([`InstallablePlan`]): the
//! selected physical ASAP DAG and the query texts, as the planner returns
//! it and a runtime writes it as its plan file. A runtime reads the file
//! with [`InstallablePlan::from_json`] and derives from the DAG the views to
//! maintain ([`InstallablePlan::materialized_views`]), their refresh groups
//! and how far back each raw-data source is retained; it needs only this
//! crate to do so.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ir::properties::ExecutionTiming;
use crate::ir::FreeVariableId;
use crate::plan::materialized_view::{
    IngestionRefreshGroup, InstallableDagError, MaterializedView, RawDataRetention,
};
use crate::plan::physical_asap_dag::{
    PhysicalASAPDAG, PhysicalASAPDAGValidationError, PhysicalASAPNodeId,
};
use crate::plan::{Lifetime, ValueSign, INSTALLABLE_PLAN_WIRE_VERSION};
use crate::workload::bounds::{declared_sign, source_names};
use crate::workload::{
    DataWorkload, FreeVariable, FreeVariableDomain, FreeVariableSource, PrometheusMetricType,
    QueryWorkloadEntry,
};

/// The selected plan, ready to install and execute: what the planner's
/// `plan_installable` returns and a runtime writes as its plan file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallablePlan {
    /// [`INSTALLABLE_PLAN_WIRE_VERSION`] of the planner that wrote it.
    pub wire_version: u32,
    /// The selected physical ASAP DAG with Stage 3's timings and
    /// materialization, each materialized view and query-time `Scan`
    /// carrying its `retention_ms`; the executor compiles it as is.
    pub dag: PhysicalASAPDAG,
    /// One per workload query, in `QueryWorkload::entries()` order, as the
    /// workload gave it: query `i` is answered by `dag.roots[i]`.
    pub query_texts: Vec<String>,
    /// One per workload query, in the order of `query_texts`: the time in ms
    /// between two evaluations the plan prepares for the query, which are at
    /// the multiples of it ([`QueryRecurrence::evaluation_grid_ms`]). `None`
    /// for a query the workload gives no fixed interval.
    ///
    /// [`QueryRecurrence::evaluation_grid_ms`]: crate::workload::QueryRecurrence::evaluation_grid_ms
    pub evaluation_intervals_ms: Vec<Option<u64>>,
    /// The free variables the queries read, in the workload's free variable table order:
    /// each one's domain (what a binding may hold, e.g. at most
    /// `max_rows` rows), who binds it and the plan nodes that read it.
    /// Empty (and left out of the JSON) for a workload without free variables.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub free_variables: Vec<InstalledFreeVariable>,
    /// The metrics the DAG scans whose values have one sign, by name: the
    /// plan's accuracy guarantees rely on it, so a runtime checks the samples
    /// it ingests against it. Empty when the workload says no sign.
    pub metric_signs: Vec<MetricSign>,
}

/// The one sign of a scanned metric's values, as the planner took it from the
/// data workload ([`declared_sign`] of the metric's `value`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricSign {
    /// The metric, or the SQL table of the same name.
    pub metric: String,
    /// `non_negative` or `non_positive`; a metric of `Unknown` sign has no entry.
    pub sign: ValueSign,
    /// Whether the workload itself says the sign: in `column_signs`, or by
    /// `metric_type: "counter"`. `false` for a histogram or summary's `_sum`
    /// and `_count`, which the planner takes as counters though the data may
    /// break it (a `_sum` of negative observations).
    pub declared_by_workload: bool,
}

/// The [`MetricSign`]s `data` gives the metrics `dag` scans, by name.
fn metric_signs(dag: &PhysicalASAPDAG, data: &DataWorkload) -> Vec<MetricSign> {
    source_names(&dag.nodes)
        .into_iter()
        .filter_map(|metric| {
            let sign = declared_sign(data, metric, "value");
            let (facts, _) = data.series_facts(metric)?;
            let own_type = data.sources.get(metric).and_then(|own| own.metric_type);
            (sign != ValueSign::Unknown).then(|| MetricSign {
                metric: metric.to_owned(),
                sign,
                declared_by_workload: facts.column_signs.contains_key("value")
                    || own_type == Some(PrometheusMetricType::Counter),
            })
        })
        .collect()
}

/// A free variable of the installed plan: the values it may hold, who binds it, and
/// the query-time nodes that read it. A runtime binds the free variable's rows
/// before each run of a query reading it, as the input of these nodes, and
/// refuses a binding outside the domain: more rows than a relation's
/// `max_rows` would break the plan's accuracy split (a query's failure
/// probability is shared among at most `max_rows` selected keys).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstalledFreeVariable {
    pub id: FreeVariableId,
    /// The free variable table's domain of the free variable, as planned.
    pub domain: FreeVariableDomain,
    pub bound_by: FreeVariableSource,
    /// The nodes whose own expression reads the free variable (its `FreeVariableRelation`
    /// leaves); each runs at query time and is not kept across
    /// evaluations.
    pub reader_node_ids: Vec<PhysicalASAPNodeId>,
}

/// The installed free variables of `dag` for free variable table
/// `free_variables`: each free variable with the nodes whose own expression
/// reads it, in table order.
fn installed_free_variables(
    dag: &PhysicalASAPDAG,
    free_variables: &[FreeVariable],
) -> Vec<InstalledFreeVariable> {
    let mut readers: BTreeMap<FreeVariableId, Vec<PhysicalASAPNodeId>> = BTreeMap::new();
    for node in &dag.nodes {
        for free_variable in node.payload.own_free_variables() {
            readers.entry(free_variable).or_default().push(node.id);
        }
    }
    free_variables
        .iter()
        .map(|free_variable| InstalledFreeVariable {
            id: free_variable.id.clone(),
            domain: free_variable.domain.clone(),
            bound_by: free_variable.bound_by.clone(),
            reader_node_ids: readers.remove(&free_variable.id).unwrap_or_default(),
        })
        .collect()
}

/// Checks the installed free variables `free_variables` of `dag`: each is read by a node,
/// and every node reading a free variable, itself or through an input, runs at
/// query time and is not kept across evaluations (a kept or ingestion-time
/// state would hold one binding's rows for another's).
fn check_free_variable_readers(
    dag: &PhysicalASAPDAG,
    free_variables: &[InstalledFreeVariable],
) -> Result<(), InstallablePlanError> {
    let mut consumers: BTreeMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = BTreeMap::new();
    for edge in &dag.edges {
        consumers
            .entry(edge.producer)
            .or_default()
            .push(edge.consumer);
    }
    // Each node reading a free variable, itself or through an input, with one free variable
    // it reads.
    let mut free_variable_read_by: BTreeMap<PhysicalASAPNodeId, &FreeVariableId> = BTreeMap::new();
    let mut pending: Vec<(PhysicalASAPNodeId, &FreeVariableId)> = Vec::new();
    for installed in free_variables {
        if installed.reader_node_ids.is_empty() {
            return Err(InstallablePlanError::FreeVariableNotInPlan {
                free_variable: installed.id.clone(),
            });
        }
        pending.extend(
            installed
                .reader_node_ids
                .iter()
                .map(|&node| (node, &installed.id)),
        );
    }
    while let Some((node, free_variable)) = pending.pop() {
        if free_variable_read_by.insert(node, free_variable).is_none() {
            pending.extend(
                consumers
                    .get(&node)
                    .into_iter()
                    .flatten()
                    .map(|&c| (c, free_variable)),
            );
        }
    }
    for node in &dag.nodes {
        let Some(free_variable) = free_variable_read_by.get(&node.id) else {
            continue;
        };
        if node.output_state.timing != ExecutionTiming::QueryTime
            || matches!(node.lifetime, Lifetime::AcrossEvaluations(_))
        {
            return Err(InstallablePlanError::FreeVariableReadBeforeQueryTime {
                node: node.id,
                free_variable: (*free_variable).clone(),
            });
        }
    }
    Ok(())
}

/// Why an installable plan could not be built or is not consistent.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InstallablePlanError {
    /// Bad input (a plan file): written for another plan-file format; `None`
    /// for a file without `wire_version`, written before version 11.
    #[error(
        "unsupported installable plan wire version {} (expected {INSTALLABLE_PLAN_WIRE_VERSION}): plan the workload again with this version",
        .0.map_or_else(|| "none".to_string(), |version| version.to_string())
    )]
    UnsupportedWireVersion(Option<u32>),
    /// Bad input (a plan file): not JSON of an [`InstallablePlan`].
    #[error("plan file: {0}")]
    Json(#[from] serde_json::Error),
    /// Bad input (a plan file): the DAG is not a valid physical ASAP DAG.
    #[error("invalid physical ASAP DAG: {0}")]
    InvalidDag(#[from] PhysicalASAPDAGValidationError),
    /// Bad input (a plan file): `query_texts` has not one text per root of
    /// the DAG.
    #[error("query texts do not match the DAG's {roots} roots")]
    QueriesDoNotMatchRoots { roots: usize },
    /// Bad input (a plan file): `evaluation_intervals_ms` has not one entry
    /// per query, or an interval that is not a positive number of ms an `i64`
    /// holds.
    #[error(
        "the evaluation intervals are not one positive number of milliseconds, or null, per query"
    )]
    InvalidEvaluationIntervals,
    /// Unsatisfiable request: query `entry_index` is a standalone scalar
    /// query (e.g. `scalar(sum(m))`), which no node of the DAG answers, so
    /// a runtime cannot answer it through the executor's public API.
    #[error("query {entry_index} is a standalone scalar query, which is not supported yet")]
    UnsupportedQueryRoot { entry_index: usize },
    /// Unsatisfiable request, or bad input (a plan file): a runtime cannot
    /// derive the DAG's materialized views or raw-data windows (see
    /// [`InstallableDagError`]).
    #[error("{0}")]
    Uninstallable(InstallableDagError),
    /// Unsatisfiable request: the executor cannot refresh materialized view
    /// `node_id` from its inputs (`reason`); for a refresh group, `node_id`
    /// is its first view and `reason` names every view compiled with it.
    #[error("the executor cannot refresh materialized view {node_id} from its inputs: {reason}")]
    MaterializedViewNotExecutable {
        node_id: PhysicalASAPNodeId,
        reason: String,
    },
    /// Unsatisfiable request: the executor cannot compile the query run,
    /// the roots over the views they read and the raw data they scan
    /// (`reason`).
    #[error("the executor cannot compile the plan's query run: {reason}")]
    QueryRunNotExecutable { reason: String },
    /// Internal bug: the cost of the selected plan cannot be computed at
    /// node `node_id` (`reason`).
    #[error("the selected plan's cost at node {node_id}: {reason}")]
    PlanCostFailed {
        node_id: PhysicalASAPNodeId,
        reason: String,
    },
    /// Internal bug, or bad input (a plan file): no plan node reads a free variable
    /// of the workload.
    #[error("no plan node reads free variable {}", free_variable.0)]
    FreeVariableNotInPlan { free_variable: FreeVariableId },
    /// Internal bug, or bad input (a plan file): plan node `node` reads
    /// free variable `free_variable` (itself or through an input) and runs before query time
    /// or is kept across evaluations.
    #[error("plan node {node} reads free variable {} before query time or across evaluations", free_variable.0)]
    FreeVariableReadBeforeQueryTime {
        node: PhysicalASAPNodeId,
        free_variable: FreeVariableId,
    },
}

impl From<InstallableDagError> for InstallablePlanError {
    fn from(error: InstallableDagError) -> Self {
        match error {
            InstallableDagError::InvalidDag(e) => Self::InvalidDag(e),
            error => Self::Uninstallable(error),
        }
    }
}

impl InstallablePlan {
    /// Every materialized view of the DAG, in dependency order (each after
    /// the views it reads): its node, refresh mode, coverage, inputs and
    /// retention ([`PhysicalASAPDAG::materialized_views`]).
    pub fn materialized_views(&self) -> Result<Vec<MaterializedView>, InstallablePlanError> {
        Ok(self.dag.materialized_views()?)
    }

    /// The views refreshed at ingestion, by refresh group, each group after
    /// the groups it reads ([`PhysicalASAPDAG::ingestion_refresh_groups`]):
    /// a runtime refreshes each group in one ingestion run per window.
    pub fn ingestion_refresh_groups(
        &self,
    ) -> Result<Vec<IngestionRefreshGroup>, InstallablePlanError> {
        Ok(self.dag.ingestion_refresh_groups()?)
    }

    /// How far back each raw-data source is retained for query-time scans
    /// ([`PhysicalASAPDAG::raw_data_retention`]): the raw data a runtime
    /// keeps, the raw-data counterpart of each view's retention.
    pub fn raw_data_retention(&self) -> Result<Vec<RawDataRetention>, InstallablePlanError> {
        Ok(self.dag.raw_data_retention()?)
    }

    /// Reads a plan file: its `wire_version` first, so a file of another
    /// format is refused as [`InstallablePlanError::UnsupportedWireVersion`]
    /// rather than as a field it does not have, then the plan. Does not
    /// [`validate`](Self::validate) it.
    pub fn from_json(text: &str) -> Result<Self, InstallablePlanError> {
        /// Only the version of any plan file.
        #[derive(Deserialize)]
        struct WireVersion {
            #[serde(default)]
            wire_version: Option<u32>,
        }
        let WireVersion { wire_version } = serde_json::from_str(text)?;
        if wire_version != Some(INSTALLABLE_PLAN_WIRE_VERSION) {
            return Err(InstallablePlanError::UnsupportedWireVersion(wire_version));
        }
        Ok(serde_json::from_str(text)?)
    }

    /// The plan of `dag` answering the queries of `entries` (one per root, in
    /// workload order), the free variables of free variable table `free_variables` installed (each with the
    /// nodes reading it) and the signs `data` gives the metrics it scans, checked as [`Self::validate`] checks a plan file:
    /// the DAG's
    /// validity, one text per root, no standalone scalar query, and each
    /// view's and query-time scan's retention, which Stage 3 set. Not
    /// compiled by the Planner's executor (the planner's `check_plan_compiles` does
    /// that), so a runtime other than the Planner's executor gets every plan
    /// Stage 3 selects: e.g. a plan with an `absent_over_time`, which the
    /// Planner's executor has no kernel for.
    pub fn of_dag(
        dag: PhysicalASAPDAG,
        entries: &[QueryWorkloadEntry],
        free_variables: &[FreeVariable],
        data: &DataWorkload,
    ) -> Result<Self, InstallablePlanError> {
        let free_variables = installed_free_variables(&dag, free_variables);
        let metric_signs = metric_signs(&dag, data);
        let plan = InstallablePlan {
            wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
            dag,
            query_texts: entries.iter().map(|entry| entry.query.0.clone()).collect(),
            evaluation_intervals_ms: entries.iter().map(evaluation_interval_ms).collect(),
            free_variables,
            metric_signs,
        };
        plan.validate()?;
        Ok(plan)
    }

    /// Checks a plan, e.g. one read from a plan file, for what is not
    /// derived from its DAG: its wire version, the DAG's validity, one query
    /// text and evaluation interval per root and no standalone scalar query, each free variable read by a
    /// node and every node reading it at query time and not kept across
    /// evaluations, and each view's and query-time scan's retention
    /// covering how far back it is read (which derives the views,
    /// [`Self::materialized_views`], validating the DAG).
    pub fn validate(&self) -> Result<(), InstallablePlanError> {
        if self.wire_version != INSTALLABLE_PLAN_WIRE_VERSION {
            return Err(InstallablePlanError::UnsupportedWireVersion(Some(
                self.wire_version,
            )));
        }
        check_queries(&self.dag, &self.query_texts)?;
        let is_valid = |ms: &u64| *ms > 0 && i64::try_from(*ms).is_ok();
        if self.evaluation_intervals_ms.len() != self.query_texts.len()
            || !self.evaluation_intervals_ms.iter().flatten().all(is_valid)
        {
            return Err(InstallablePlanError::InvalidEvaluationIntervals);
        }
        check_free_variable_readers(&self.dag, &self.free_variables)?;
        self.materialized_views()?;
        self.raw_data_retention()?;
        Ok(())
    }
}

/// The time between two evaluations of `entry`, when the workload asks it at a
/// fixed interval: shorter than that interval when its phase, or the step of
/// its range requests, is not a multiple of it. A query at listed times or at
/// an estimated rate has none: nobody asks it at regular times.
fn evaluation_interval_ms(entry: &QueryWorkloadEntry) -> Option<u64> {
    entry.recurrence.fixed_interval_ms()?;
    entry.recurrence.evaluation_grid_ms(entry.range_evaluation)
}

/// Whether query `i` of `query_texts` can be answered by root `i` of
/// `dag`: one text per root, and no standalone scalar query, which no node
/// answers.
fn check_queries(
    dag: &PhysicalASAPDAG,
    query_texts: &[String],
) -> Result<(), InstallablePlanError> {
    if let Some((entry_index, _)) = dag.scalar_roots.first() {
        return Err(InstallablePlanError::UnsupportedQueryRoot {
            entry_index: *entry_index,
        });
    }
    if query_texts.len() != dag.roots.len() {
        return Err(InstallablePlanError::QueriesDoNotMatchRoots {
            roots: dag.roots.len(),
        });
    }
    Ok(())
}
