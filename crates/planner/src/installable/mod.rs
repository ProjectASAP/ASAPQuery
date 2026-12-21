//! The plan a deployment runtime installs: one call from a workload and the
//! deployment's inputs to the single selected physical ASAP DAG, ready to
//! execute ([`plan_installable`]).
//!
//! The runtime writes the returned [`InstallablePlan`] as its plan file and
//! executes its DAG with the executor, as given (#509 Assumption 8). The
//! plan file holds only what the DAG cannot derive: the DAG, with the
//! `retention_ms` of each materialized view and each query-time `Scan` on
//! its node, and the query texts.
//! Everything else a runtime needs is derived from the DAG
//! (`asap_types::plan::materialized_view`): the views to maintain, with what
//! each is refreshed from and when ([`InstallablePlan::materialized_views`]),
//! and how far back each raw-data source is retained for query-time scans
//! ([`InstallablePlan::raw_data_retention`]). A runtime reads the file with
//! [`InstallablePlan::from_json`]. Raw data is read only at the DAG's
//! `Scan`s, by their `Source`, and a view by its `MaterializedView`: the
//! runtime implements one `asap_executor::sources::DataStore` over its raw
//! data (a time series is a table `(ts, value, *labels)` over the samples it
//! buffers; a SQL table is read as is) and its stored views, and the
//! DAG's own `TimeRange`s apply each window, an instant selector's lookback
//! and Prometheus stale markers. A tumbling-window chain runs as it is: each
//! ingestion run builds its newest window, the runtime appends it to its
//! store, and the `TimeRange`s above the chain select the windows a query
//! merges.

use std::collections::{BTreeMap, HashMap, HashSet};

use asap_cost::{NodeCostSource, OperatorKind, PlanCost, RecommendedThreads};
use asap_executor::physical_planner::CompiledPhysicalDAG;
use asap_types::deployment_capabilities::DeploymentCapabilities;
use asap_types::plan::materialized_view::{
    IngestionRefreshGroup, InstallableDagError, MaterializedView, RawDataRetention,
};

use asap_types::ir::properties::ExecutionTiming;
use asap_types::plan::physical_asap_dag::{
    PhysicalASAPDAG, PhysicalASAPDAGEdge, PhysicalASAPDAGNode, PhysicalASAPDAGValidationError,
    PhysicalASAPNodeId,
};

use asap_types::ir::FreeVariableId;
use asap_types::stages::Lifetime;
use asap_types::workload::parsed_workload::ParsedWorkload;
use asap_types::workload::{
    AssumedDataFact, DataWorkload, FreeVariable, FreeVariableDomain, FreeVariableSource,
    QueryDependency, QueryWorkload, QueryWorkloadEntry,
};
use serde::{Deserialize, Serialize};

use crate::{
    optimize, OptimizationInput, PlanError, PlanningModels, Stage1ToStage3Pass, UserInput,
};

/// The version of the plan-file format [`InstallablePlan`] serializes to;
/// defined in the types crate and re-exported here under its old path.
pub use asap_types::plan::INSTALLABLE_PLAN_WIRE_VERSION;

/// The selected plan, ready to install and execute: what
/// [`plan_installable`] returns and a runtime writes as its plan file.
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
    /// The free variables the queries read, in the workload's free variable table order:
    /// each one's domain (what a binding may hold, e.g. at most
    /// `max_rows` rows), who binds it and the plan nodes that read it.
    /// Empty (and left out of the JSON) for a workload without free variables.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub free_variables: Vec<InstalledFreeVariable>,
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

/// The selected plan's cost (`asap_cost::plan_cost` of the plan), for
/// reporting.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedPlanReport {
    /// Its cost per second; `None` under cost model 3, which has no
    /// prices.
    pub cost_per_second: Option<f64>,
    /// The resources Stage 3 predicts it uses, for a runtime to report
    /// against what it measures.
    pub predicted_usage: PredictedUsage,
    /// The data facts the data workload does not declare that the plan
    /// assumed, each once ([`assumed_data_facts`]); omitted when empty, and
    /// empty in a report written without it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assumed_data_facts: Vec<AssumedDataFact>,
    /// Under cost model 3's `lowest_mean_latency`, the mean latency the
    /// selection reached, the lower bound no plan beats and the relative
    /// gap between them (the solve stops at 1 % or 10,000 nodes unless asked to be
    /// exact); omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub optimality_gap: Option<asap_stage3_plan_selection::OptimalityGap>,
    /// Under cost model 1, the latency targets (`max_latency_ms`, group
    /// latency bounds) the plan is predicted to exceed: those no plan meets,
    /// or none together with the others, and group targets across queries
    /// planned apart. Omitted when empty: every target is met.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exceeded_latency_targets: Vec<asap_cost::ExceededLatencyTarget>,
}

/// What Stage 3 predicts the selected plan uses, per second of wall time
/// unless the name says otherwise.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredictedUsage {
    /// Core-seconds of CPU per second, ingestion and query time: the sum
    /// of `per_node`'s.
    pub cpu_core_seconds_per_second: f64,
    /// Bytes scanned per second.
    pub scanned_bytes_per_second: f64,
    /// Memory held between computations, averaged over time.
    pub average_memory_bytes: f64,
    /// The most memory live at once.
    pub peak_memory_bytes: u64,
    /// Bytes on disk at the peak, the file slack of views under the window
    /// cache and the raw data query-time scans read included.
    pub disk_bytes: u64,
    /// Bytes written to disk per second: the sum of `per_node`'s; 0 in a
    /// report written without it.
    #[serde(default)]
    pub disk_written_bytes_per_second: f64,
    /// Bytes read back from disk per second: the sum of `per_node`'s; 0 in
    /// a report written without it.
    #[serde(default)]
    pub disk_read_bytes_per_second: f64,
    /// CPU cores to provision for the peak.
    pub peak_cpu_cores: u32,
    /// One per operator node of the plan Stage 3 costed, in node order.
    pub per_node: Vec<PredictedNodeUsage>,
    /// One per workload query, in workload order.
    pub per_query: Vec<PredictedQueryUsage>,
    /// The fraction of the precompute threads' time spent refreshing (ρ);
    /// 0 in a report written without it.
    #[serde(default)]
    pub precompute_load: f64,
    /// Per thread role (ingest, precompute, query), the CPU the plan is
    /// predicted to use and the threads that serve it at the target
    /// utilisation: what a data plane configures its threads from; zeros
    /// in a report written without it.
    #[serde(default)]
    pub recommended_configuration: RecommendedThreads,
}

/// One operator node's predicted usage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredictedNodeUsage {
    /// Its id in the installed DAG.
    pub node_id: PhysicalASAPNodeId,
    /// Its operator, as the measured cost table names it.
    pub operator: OperatorKind,
    /// When it runs.
    pub timing: ExecutionTiming,
    /// Core-seconds of CPU per second.
    pub cpu_core_seconds_per_second: f64,
    /// Its cost per second under cost model 1; `None` under cost models
    /// 2 and 3.
    pub cost_per_second: Option<f64>,
    /// Whether its CPU came from the measured cost table or the formulas.
    pub cost_source: NodeCostSource,
    /// At ingestion time: its ingest work, core-seconds per second.
    #[serde(default)]
    pub ingest_cpu_core_seconds_per_second: f64,
    /// At ingestion time: its refresh work's CPU ms per window close.
    #[serde(default)]
    pub refresh_cpu_ms_per_window: f64,
    /// At ingestion time: its refresh work's wall ms per window close (CPU
    /// plus I/O wait).
    #[serde(default)]
    pub refresh_wall_ms_per_window: f64,
    /// At query time: ms of one computation (one step).
    #[serde(default)]
    pub query_ms_per_step: f64,
    /// Whether its measured price came from the nearest measured series
    /// count, its own being outside them.
    #[serde(default)]
    pub priced_outside_measured_scale: bool,
    /// Its memory, disk and disk traffic (`asap_cost::NodeMemoryAndDisk`),
    /// what a deployment measures per view and compares; each 0 in a
    /// report written without them. Memory held, averaged over time.
    #[serde(default)]
    pub average_memory_bytes: f64,
    /// The most memory it holds at once.
    #[serde(default)]
    pub peak_memory_bytes: u64,
    /// An ingestion-time view's decoded bytes per window, as memory holds
    /// it; 0 for any other node.
    #[serde(default)]
    pub bytes_per_window: u64,
    /// An ingestion-time view's bytes per window in its files (disk, disk
    /// writes, cold reads); `bytes_per_window` without a measured
    /// `stored_bytes_per_state`; 0 for any other node.
    #[serde(default)]
    pub stored_bytes_per_window: u64,
    /// Bytes it keeps on disk at the peak.
    #[serde(default)]
    pub disk_bytes: u64,
    /// Bytes it writes to disk per second.
    #[serde(default)]
    pub disk_written_bytes_per_second: f64,
    /// Bytes it reads back from disk per second.
    #[serde(default)]
    pub disk_read_bytes_per_second: f64,
}

/// One query's predicted latency per request: the freshness wait, then the
/// request's execution (`asap_cost::QueryLatency`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredictedQueryUsage {
    /// The data plane's allowed lateness.
    #[serde(default)]
    pub allowed_lateness_ms: f64,
    /// Queueing behind the other refreshes of its newest window's instant.
    #[serde(default)]
    pub precompute_queueing_ms: f64,
    /// The refresh of the newest window of the views it reads, the merging
    /// of the ingest threads' partial copies included (a report written
    /// before the breakdown names it `compaction_ms`).
    #[serde(default, alias = "compaction_ms")]
    pub precompute_execution_ms: f64,
    /// Its query-time work, its fixed cost per request and step included
    /// (`query_ms` in a report written before the breakdown).
    #[serde(alias = "query_ms")]
    pub query_execution_ms: f64,
    /// The four parts' sum; 0 in a report written before the breakdown.
    #[serde(default)]
    pub latency_ms: f64,
    /// Its evaluations per second, its weight in the mean latency; 0 in a
    /// report written before the breakdown.
    #[serde(default)]
    pub evaluations_per_second: f64,
}

/// Why an installable plan could not be built or is not consistent.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InstallablePlanError {
    /// Bad input (a plan file): written for another plan-file format; `None`
    /// for a file without `wire_version`, written before version 11.
    #[error(
        "unsupported installable plan wire version {} (expected {INSTALLABLE_PLAN_WIRE_VERSION})",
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

/// Plan `input` for a deployment runtime: the query-language frontends and
/// Stages 1-3 as [`e2e_plan`] runs them, returning the single selected DAG
/// ready to install, and beside it the plan's cost report, which is not
/// part of the plan file. Supported summaries the caller leaves unrestricted
/// (`DeploymentCapabilities::supported_summaries` `None`) default to the
/// families the Planner's executor runs; raw-data and query-time-result
/// retention stay the caller's. Stage 3 does not compile candidates;
/// installation compiles the selected plan, and one the executor cannot run
/// returns `PlanError::Installable` with
/// [`InstallablePlanError::MaterializedViewNotExecutable`] or
/// [`InstallablePlanError::QueryRunNotExecutable`].
pub async fn plan_installable(
    input: UserInput<'_>,
) -> Result<(InstallablePlan, SelectedPlanReport), PlanError> {
    let parsed = crate::parsed(&input).await?;
    plan_parsed(&parsed, input.models)
}

/// [`plan_installable`] of a workload already lowered to IR (`parsed`):
/// Stages 1-3, then the installable plan and its report. An intent's
/// queries are planned so, as the lowering with free variables built them.
pub(crate) fn plan_parsed(
    parsed: &ParsedWorkload,
    models: PlanningModels<'_>,
) -> Result<(InstallablePlan, SelectedPlanReport), PlanError> {
    let capabilities = executor_summaries_when_unrestricted(models.deployment_capabilities);
    let models = models.with_deployment_capabilities(&capabilities);
    let output = optimize(&Stage1ToStage3Pass, OptimizationInput::new(parsed, models))
        .map_err(PlanError::Optimize)?;
    let entries: Vec<_> = parsed.query_workload().entries().collect();
    let data = parsed.data_workload().cloned().unwrap_or_default();
    let (installable, mut report) = installable_with_report(
        output.plan,
        &entries,
        parsed.query_workload(),
        &parsed.query_dependencies(),
        &data,
        models.cost_inputs,
    )?;
    report.optimality_gap = output.optimality_gap;
    Ok((installable, report))
}

/// `plan` (the selected DAG of a workload whose entries are `entries`)
/// installable, with its cost report under `cost_inputs` and its installed
/// free variables from free variable table `free_variables`: the last step of [`plan_installable`],
/// also run on a DAG built from several planner runs (intent planning's
/// query-at-a-time mode).
pub(crate) fn installable_with_report(
    plan: PhysicalASAPDAG,
    entries: &[QueryWorkloadEntry],
    query_workload: &QueryWorkload,
    query_dependencies: &[QueryDependency],
    data: &DataWorkload,
    cost_inputs: &asap_cost::CostInputs,
) -> Result<(InstallablePlan, SelectedPlanReport), PlanError> {
    let free_variables = &query_workload.free_variables;
    let (cost, _) = asap_cost::plan_cost(&plan, entries, data, cost_inputs, free_variables)
        .map_err(|(node_id, error)| {
            PlanError::Installable(InstallablePlanError::PlanCostFailed {
                node_id,
                reason: error.to_string(),
            })
        })?;
    let assumed_data_facts = assumed_data_facts(&plan, &cost, data);
    let mut report = selected_plan_report(&cost, assumed_data_facts);
    report.exceeded_latency_targets = asap_cost::exceeded_latency_targets(
        &plan,
        &cost,
        entries,
        &query_workload.group_latency_bounds,
        query_dependencies,
        data,
        cost_inputs,
    );
    let installable =
        installable_plan_of(plan, entries, free_variables).map_err(PlanError::Installable)?;
    Ok((installable, report))
}

/// The installable plan of `plan`, the plan Stage 3 built for a workload
/// whose entries are `entries` (in `QueryWorkload::entries()` order) and
/// whose free variable table is `free_variables`: what
/// [`plan_installable`] returns after planning, without its cost report.
/// [`InstallablePlan::of_dag`], with each view's refresh and the query run
/// compiled ([`executor_compiles`]): a plan the Planner's executor cannot
/// run is refused here, not installed.
pub fn installable_plan_of(
    plan: PhysicalASAPDAG,
    entries: &[QueryWorkloadEntry],
    free_variables: &[FreeVariable],
) -> Result<InstallablePlan, InstallablePlanError> {
    let query_texts: Vec<String> = entries.iter().map(|entry| entry.query.0.clone()).collect();
    let plan = InstallablePlan::of_dag(plan, query_texts, free_variables)?;
    executor_compiles(&plan.dag, &plan.materialized_views()?)?;
    Ok(plan)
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

    /// Whether the Planner's executor compiles this plan as a runtime runs
    /// it: each refresh group's views compiled together (every root its
    /// ingestion runs may have) and each other view's refresh,
    /// over the views it reads and the `Scan`s it reads (from the runtime's
    /// data store), then the query run
    /// over the views it reads and the `Scan`s it reads outside them. The
    /// DAG's own `TimeRange`s are compiled, so a window the executor cannot
    /// run fails here. `Err` holds the executor's error, or why the views
    /// cannot be derived. [`plan_installable`] runs the same compiles before
    /// it returns a plan; this checks a plan read from a plan file or built
    /// by [`Self::of_dag`].
    pub fn check_compiles(&self) -> Result<(), String> {
        let views = self
            .materialized_views()
            .map_err(|error| error.to_string())?;
        executor_compiles(&self.dag, &views).map_err(|error| error.to_string())
    }

    /// The executor's query run of this plan, as a runtime runs it at each
    /// evaluation: the roots, in workload order, over the views they read
    /// (each a materialized view slot of the runtime's store) and the
    /// `Scan`s they read outside them (raw data slots). `Err` is
    /// [`InstallablePlanError::QueryRunNotExecutable`] when the executor
    /// cannot compile it, or why the views cannot be derived.
    pub fn compile_query_run(&self) -> Result<CompiledPhysicalDAG, InstallablePlanError> {
        let views = self.materialized_views()?;
        let views_by_node = views.iter().map(|view| (view.node_id, view)).collect();
        executor_runs_queries(&IndexedDag::new(&self.dag), &views_by_node)
    }

    /// The executor's refresh of `group`, one of
    /// [`Self::ingestion_refresh_groups`], as a runtime runs it in one
    /// ingestion run per window: the group's views as roots, in group
    /// order, over the nodes below them, each view of another group they
    /// read a materialized view slot. `Err` is
    /// [`InstallablePlanError::MaterializedViewNotExecutable`] when the
    /// executor cannot compile it, or why the views cannot be derived.
    pub fn compile_ingestion_refresh(
        &self,
        group: &IngestionRefreshGroup,
    ) -> Result<CompiledPhysicalDAG, InstallablePlanError> {
        let views = self.materialized_views()?;
        let views_by_node = views.iter().map(|view| (view.node_id, view)).collect();
        let refreshed: Vec<&MaterializedView> = group.views.iter().collect();
        executor_refreshes(
            &refreshed,
            &views_by_node,
            &IndexedDag::new(&self.dag),
            false,
        )
    }

    /// The plan of `dag` answering `query_texts` (one per root, in workload
    /// order), the free variables of free variable table `free_variables` installed (each with the
    /// nodes reading it), checked as [`Self::validate`] checks a plan file:
    /// the DAG's
    /// validity, one text per root, no standalone scalar query, and each
    /// view's and query-time scan's retention, which Stage 3 set. Not
    /// compiled by the Planner's executor ([`Self::check_compiles`] does
    /// that), so a runtime other than the Planner's executor gets every plan
    /// Stage 3 selects: e.g. a plan with an `absent_over_time`, which the
    /// Planner's executor has no kernel for.
    pub fn of_dag(
        dag: PhysicalASAPDAG,
        query_texts: Vec<String>,
        free_variables: &[FreeVariable],
    ) -> Result<Self, InstallablePlanError> {
        let free_variables = installed_free_variables(&dag, free_variables);
        let plan = InstallablePlan {
            wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
            dag,
            query_texts,
            free_variables,
        };
        plan.validate()?;
        Ok(plan)
    }

    /// Checks a plan, e.g. one read from a plan file, for what is not
    /// derived from its DAG: its wire version, the DAG's validity, one query
    /// text per root and no standalone scalar query, each free variable read by a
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
        check_free_variable_readers(&self.dag, &self.free_variables)?;
        self.materialized_views()?;
        self.raw_data_retention()?;
        Ok(())
    }
}

/// `declared` with `supported_summaries` set to the executor's families
/// when the caller left them unrestricted (`None`).
fn executor_summaries_when_unrestricted(
    declared: &DeploymentCapabilities,
) -> DeploymentCapabilities {
    let mut capabilities = declared.clone();
    if capabilities.supported_summaries.is_none() {
        capabilities.supported_summaries = Some(asap_executor::supported_summary_families());
    }
    capabilities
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

/// The nodes of a validated (acyclic) DAG by id with each node's inputs
/// and input edges, to compile a refresh over the nodes below its view.
struct IndexedDag<'a> {
    dag: &'a PhysicalASAPDAG,
    nodes: HashMap<PhysicalASAPNodeId, &'a PhysicalASAPDAGNode>,
    /// Each node's position in the DAG's node list.
    position: HashMap<PhysicalASAPNodeId, usize>,
    /// Each consumer's input edges, in the DAG's edge order.
    edges_into: HashMap<PhysicalASAPNodeId, Vec<&'a PhysicalASAPDAGEdge>>,
    inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
}

impl<'a> IndexedDag<'a> {
    fn new(dag: &'a PhysicalASAPDAG) -> Self {
        let mut inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
        let mut edges_into: HashMap<PhysicalASAPNodeId, Vec<&PhysicalASAPDAGEdge>> = HashMap::new();
        for edge in &dag.edges {
            inputs.entry(edge.consumer).or_default().push(edge.producer);
            edges_into.entry(edge.consumer).or_default().push(edge);
        }
        IndexedDag {
            dag,
            nodes: dag.nodes.iter().map(|n| (n.id, n)).collect(),
            position: dag
                .nodes
                .iter()
                .enumerate()
                .map(|(i, node)| (node.id, i))
                .collect(),
            edges_into,
            inputs,
        }
    }

    /// The sub-DAG of `roots` and every node below them, with their edges,
    /// in the DAG's node and edge order, rooted at `roots`: all a refresh of
    /// `roots` reads, at the cost of its size rather than the plan's.
    fn dag_below(&self, roots: &[PhysicalASAPNodeId]) -> PhysicalASAPDAG {
        let mut below = HashSet::new();
        let mut pending = roots.to_vec();
        while let Some(id) = pending.pop() {
            if below.insert(id) {
                pending.extend(self.inputs.get(&id).into_iter().flatten().copied());
            }
        }
        let mut ids: Vec<PhysicalASAPNodeId> = below.into_iter().collect();
        ids.sort_unstable_by_key(|id| self.position[id]);
        let edges = ids
            .iter()
            .flat_map(|id| self.edges_into.get(id).into_iter().flatten())
            .map(|edge| (*edge).clone())
            .collect();
        PhysicalASAPDAG {
            nodes: ids.iter().map(|id| self.nodes[id].clone()).collect(),
            edges,
            roots: roots.to_vec(),
            scalar_roots: Vec::new(),
        }
    }
}

/// Whether the executor compiles `dag` as a runtime runs it: each refresh
/// ([`executor_refreshes`]): one per refresh group of the views refreshed
/// at ingestion ([`PhysicalASAPDAG::ingestion_refresh_groups_of`] `views`)
/// and one per other view of `views` (refreshed on first read), the first
/// in the whole plan, which runs the executor's checks of the whole plan
/// once, every other over the nodes below it; then the query run
/// ([`executor_runs_queries`]). A group is compiled with all its views as
/// roots: a compile check covering every run's roots (the views whose
/// state for the run's window is not stored yet, a subset), not the root
/// set of any one run.
fn executor_compiles(
    dag: &PhysicalASAPDAG,
    views: &[MaterializedView],
) -> Result<(), InstallablePlanError> {
    let indexed = IndexedDag::new(dag);
    let views_by_node: HashMap<PhysicalASAPNodeId, &MaterializedView> =
        views.iter().map(|view| (view.node_id, view)).collect();
    let groups = dag.ingestion_refresh_groups_of(views);
    let refreshed_at_ingestion: HashSet<PhysicalASAPNodeId> = groups
        .iter()
        .flat_map(|group| group.views.iter().map(|view| view.node_id))
        .collect();
    let refreshes = groups
        .iter()
        .map(|group| group.views.iter().collect::<Vec<_>>())
        .chain(
            views
                .iter()
                .filter(|view| !refreshed_at_ingestion.contains(&view.node_id))
                .map(|view| vec![view]),
        );
    for (position, refreshed) in refreshes.enumerate() {
        executor_refreshes(&refreshed, &views_by_node, &indexed, position == 0)?;
    }
    executor_runs_queries(&indexed, &views_by_node).map(|_| ())
}

/// Whether the executor compiles the query run: the roots over the views
/// they reach without passing another (among `views_by_node`) and the
/// `Scan`s they reach outside them, raw data slots the runtime's data store
/// reads (a time series, or a SQL table read whole or through a window).
fn executor_runs_queries(
    indexed: &IndexedDag<'_>,
    views_by_node: &HashMap<PhysicalASAPNodeId, &MaterializedView>,
) -> Result<CompiledPhysicalDAG, InstallablePlanError> {
    use asap_executor::physical_planner::compile;
    let dag = indexed.dag;
    let mut read = Vec::new();
    let mut pending = dag.roots.clone();
    let mut seen = HashSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        match views_by_node.get(&id) {
            Some(view) => read.push((*view).clone()),
            None => pending.extend(indexed.inputs.get(&id).into_iter().flatten().copied()),
        }
    }
    let roots: Vec<u64> = dag.roots.iter().map(|&id| id as u64).collect();
    compile(dag, &read, &roots).map_err(|error| InstallablePlanError::QueryRunNotExecutable {
        reason: error.to_string(),
    })
}

/// Whether the executor compiles the refresh of `refreshed` (one view, or
/// every view of one refresh group) as roots, with the views they read
/// (among `views_by_node`) that are not among them as materialized view
/// slots; the executor's reason, naming the roots, when it does not.
fn executor_refreshes(
    refreshed: &[&MaterializedView],
    views_by_node: &HashMap<PhysicalASAPNodeId, &MaterializedView>,
    indexed: &IndexedDag<'_>,
    in_whole_plan: bool,
) -> Result<CompiledPhysicalDAG, InstallablePlanError> {
    use asap_executor::physical_planner::compile;
    let roots: Vec<PhysicalASAPNodeId> = refreshed.iter().map(|view| view.node_id).collect();
    // The refresh reads only the nodes below it: compile them, or the whole
    // plan once, for the executor's checks of the whole plan.
    let sub_dag;
    let below = match in_whole_plan {
        true => indexed.dag,
        false => {
            sub_dag = indexed.dag_below(&roots);
            &sub_dag
        }
    };
    #[cfg(test)]
    tests::COMPILED_NODES.with(|count| count.set(count.get() + below.nodes.len()));
    // Raw data is read at each `Scan`, a raw data slot `compile` makes.
    let root_set: HashSet<PhysicalASAPNodeId> = roots.iter().copied().collect();
    let mut read_ids = HashSet::new();
    let read: Vec<MaterializedView> = refreshed
        .iter()
        .flat_map(|view| &view.inputs.materialized_views)
        .filter(|id| !root_set.contains(id) && read_ids.insert(**id))
        .filter_map(|id| views_by_node.get(id).map(|read| (*read).clone()))
        .collect();
    let root_ids: Vec<u64> = roots.iter().map(|&id| id as u64).collect();
    compile(below, &read, &root_ids).map_err(|error| {
        InstallablePlanError::MaterializedViewNotExecutable {
            node_id: roots[0],
            reason: match roots.as_slice() {
                [_] => error.to_string(),
                _ => format!("refreshed with views {roots:?}: {error}"),
            },
        }
    })
}

/// The data facts the selected `plan` (costed as `cost`) assumed because
/// `data` does not declare them, each once: those its nodes' costs assumed
/// ([`PlanCost::assumed_data_facts`]), then the in-order arrival Stage 2
/// offered its ingestion-time counter states under
/// ([`asap_stage2_physical_optimization::assumed_in_order_arrival`]). A
/// caller prints each as a warning
/// ([`AssumedDataFact::accuracy_target_depends_on_it`] says whether the
/// plan may miss its accuracy target when the assumption fails).
pub fn assumed_data_facts(
    plan: &PhysicalASAPDAG,
    cost: &PlanCost,
    data: &DataWorkload,
) -> Vec<AssumedDataFact> {
    let mut facts = cost.assumed_data_facts();
    facts.extend(asap_stage2_physical_optimization::assumed_in_order_arrival(
        plan, data,
    ));
    facts
}

/// The report of the selected plan's `cost` and the data facts it assumed,
/// as [`plan_installable`] returns it beside the plan.
pub fn selected_plan_report(
    cost: &PlanCost,
    assumed_data_facts: Vec<AssumedDataFact>,
) -> SelectedPlanReport {
    SelectedPlanReport {
        cost_per_second: cost.cost_per_second,
        predicted_usage: PredictedUsage {
            cpu_core_seconds_per_second: cost
                .per_node
                .values()
                .map(|node| node.cpu_core_seconds_per_second)
                .sum(),
            scanned_bytes_per_second: cost.usage.scanned_bytes_per_second,
            average_memory_bytes: cost.usage.average_memory_bytes,
            peak_memory_bytes: cost.usage.peak_memory_bytes,
            disk_bytes: cost.usage.disk_bytes,
            disk_written_bytes_per_second: cost.usage.disk_written_bytes_per_second,
            disk_read_bytes_per_second: cost.usage.disk_read_bytes_per_second,
            peak_cpu_cores: cost.usage.peak_cpu_cores,
            per_node: cost
                .per_node
                .iter()
                .map(|(&id, node)| PredictedNodeUsage {
                    node_id: id,
                    operator: node.operator,
                    timing: node.timing,
                    cpu_core_seconds_per_second: node.cpu_core_seconds_per_second,
                    cost_per_second: node.cost_per_second,
                    cost_source: node.cost_source,
                    ingest_cpu_core_seconds_per_second: node
                        .phase_times
                        .ingest_cpu_core_seconds_per_second,
                    refresh_cpu_ms_per_window: node.phase_times.refresh_cpu_ms_per_window,
                    refresh_wall_ms_per_window: node.phase_times.refresh_wall_ms_per_window,
                    query_ms_per_step: node.phase_times.query_ms_per_step,
                    priced_outside_measured_scale: node.priced_outside_measured_scale,
                    average_memory_bytes: node.memory_and_disk.average_memory_bytes,
                    peak_memory_bytes: node.memory_and_disk.peak_memory_bytes,
                    bytes_per_window: node.memory_and_disk.bytes_per_window,
                    stored_bytes_per_window: node.memory_and_disk.stored_bytes_per_window,
                    disk_bytes: node.memory_and_disk.disk_bytes,
                    disk_written_bytes_per_second: node
                        .memory_and_disk
                        .disk_written_bytes_per_second,
                    disk_read_bytes_per_second: node.memory_and_disk.disk_read_bytes_per_second,
                })
                .collect(),
            per_query: cost
                .usage
                .latency_per_query
                .iter()
                .map(|latency| PredictedQueryUsage {
                    allowed_lateness_ms: latency.allowed_lateness_ms,
                    precompute_queueing_ms: latency.precompute_queueing_ms,
                    precompute_execution_ms: latency.precompute_execution_ms,
                    query_execution_ms: latency.query_execution_ms,
                    latency_ms: latency.latency_ms(),
                    evaluations_per_second: latency.evaluations_per_second,
                })
                .collect(),
            precompute_load: cost.usage.precompute_load,
            recommended_configuration: cost.usage.recommended_configuration,
        },
        assumed_data_facts,
        optimality_gap: None,
        exceeded_latency_targets: Vec::new(),
    }
}

#[cfg(test)]
mod tests;
