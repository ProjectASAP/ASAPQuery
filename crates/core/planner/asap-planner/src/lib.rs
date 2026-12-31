//! ASAPPlanner's library facade: one call from a prepared workload to the
//! selected plan.
//!
//! ```text
//! PlanningWorkload ──frontends──▶ ParsedWorkload ──optimization pass──▶ PlanOutput
//! ```
//!
//! The default pass, [`Stage1ToStage3Pass`], orchestrates the stages
//! ([`run_planning`]): Stage 0, Pass 1, Pass 2, Stage 2
//! (`generate_physical_asap_memo_candidates`) and Stage 3
//! (`asap_stage3_plan_selection::select_plan`), which builds the selected plan.
//! The stages never call each other.
//!
//! [`e2e_plan`] runs both steps. [`plan_installable`] runs them for a
//! deployment runtime and returns the single selected DAG ready to install
//! ([`InstallablePlan`]). After selection, a deployment runs the source
//! phase on the selected plan ([`assign_to_source`]: which nodes a source
//! such as a collector computes before ingest, from its
//! [`SourceCapabilities`]), and the parallelism phase when it installs it
//! ([`plan_parallelism`]: how the engines parallelize it for the
//! deployment's threads). A caller who already holds pre-ASAP IR — a
//! new frontend, a deserialized plan, a test that does not want to build SQL
//! and a catalog — calls [`optimize`] with its own [`ParsedWorkload`].
//!
//! # Tutorials
//!
//! The [`tutorials`] introduce the planner chapter by chapter, in order:
//!
//! 1. [Background](tutorials::_01_background)
//! 2. [Planning a workload](tutorials::_02_planning_a_workload)
//! 3. [Accuracy targets](tutorials::_03_accuracy_targets)
//! 4. [Deployment capabilities and cost](tutorials::_04_deployment_and_cost)
//! 5. [Executing a plan](tutorials::_05_executing_a_plan)
//! 6. [Extending the planner](tutorials::_06_extending)

use asap_types::workload::parsed_workload::{ParsedWorkload, ParsedWorkloadError};
use asap_types::workload::{QueryLanguage, WorkloadError};

use asap_frontend_metricsql::{lower_metricsql_query_workload, MetricsqlError};
use asap_frontend_promql::{lower_promql_query_workload, PromqlError};
use asap_frontend_sql::{lower_sql_workload, SqlError};

mod models;
mod pass;
mod run;
pub mod tutorials;
pub use models::PlanningModels;
pub use pass::{
    optimize, OptimizationInput, OptimizationInputError, OptimizationPass, OptimizeError,
    PlanOutput,
};
pub use run::{
    run_planning, run_planning_over, run_planning_until, PlanSearchSettings, PlanningReport,
    PlanningRun, RunUntil, SelectionError, Stage1ToStage3Pass,
};

pub mod intent;

mod installable;
pub use installable::{
    assumed_data_facts, check_plan_compiles, compile_ingestion_refresh, compile_query_run,
    installable_plan_of, plan_installable, selected_plan_report, InstallablePlan,
    InstallablePlanError, InstalledFreeVariable, PredictedNodeUsage, PredictedQueryUsage,
    PredictedUsage, QueryAccuracyNote, SelectedPlanReport, INSTALLABLE_PLAN_WIRE_VERSION,
};

// What a deployment runtime needs to build a `UserInput` and read an
// `InstallablePlan`, so it depends on this crate and `asap-executor` alone.
pub use asap_accuracy::MeasuredSketchAccuracy;
pub use asap_cost::{
    ClusterLimits, ClusterObjective, CostInputs, CostModel, DataPlaneExecution,
    ExceededLatencyTarget, LatencyTarget, MeasuredOperationCosts, NodeCostSource, OperatorCost,
    OperatorKind, RecommendedThreads, RefreshIoWait, ResourceSpeed, ResourceUnitCost, RoleThreads,
};
pub use asap_frontend_sql::SqlCatalog;
// The memo types the facade's public API names (`PlanSearchSettings`,
// `PlanningModels`), so callers need no direct asap-memo dependency.
pub use asap_memo::{FreeVariableServing, SearchSpacePruning};
// The phases after Stage 3, each run on a selected plan: the source phase,
// then the parallelism phase (and its viewer).
pub use asap_parallelism::view::{parallelism_view, ParallelismView};
pub use asap_parallelism::{
    plan_parallelism, view as parallelism_view, ParallelismError, ParallelismInputs,
};
pub use asap_source_pushdown::{assign_to_source, NotAssigned, SourceAssignment};
pub use asap_stage3_plan_selection::{
    AcceptedAccuracy, ErrorSelectingPlan, RejectionCause, Selection,
};
pub use asap_types::deployment_capabilities::source::{
    SourceCapabilities, SourceCapabilitiesError,
};
pub use asap_types::deployment_capabilities::{
    CandidateExclusion, CounterSemanticsSupport, DeploymentCapabilities, ExclusionSource,
    FinalResultsCache, SketchReadout, SupportedSummary,
};
pub use asap_types::ir::properties::selection::{
    Constraint, IntervalConstraintLimit, SelectionBox,
};
pub use asap_types::ir::properties::ExecutionTiming;
pub use asap_types::plan::materialized_view::{
    IngestionRefresh, IngestionRefreshGroup, InstallableDagError, MaterializedView,
    MaterializedViewInputs, MaterializedViewRefresh, RawDataRetention, RefreshWindow,
    ViewRetention,
};
pub use asap_types::plan::parallelism_plan::{
    BuildTiming, DataParallelism, IngestParallelism, IngestTask, ParallelismPlan, QueryParallelism,
    QueryTask,
};
pub use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId, ViewCoverage};
pub use asap_types::plan::{AbsoluteWindow, TimeWindow};
pub use asap_types::summary_type::{
    SketchAlgorithm, SketchParameterRange, SketchParams, StatisticKind, SummaryFamily,
};
pub use asap_types::workload::{AccuracyNote, PlanningWorkload};

// ── Input ────────────────────────────────────────────────────────────────

/// The lowering dependencies of one frontend. Which variant applies is fixed by
/// `PlanningWorkload::query_workload.language`; [`UserInput::validate`] checks
/// that they agree.
#[non_exhaustive]
pub enum FrontendInput<'a> {
    Sql { catalog: &'a SqlCatalog },
    Promql,
    Metricsql,
}

#[non_exhaustive]
pub struct UserInput<'a> {
    pub workload: &'a PlanningWorkload,
    pub frontend_specific: FrontendInput<'a>,
    pub models: PlanningModels<'a>,
}

impl<'a> UserInput<'a> {
    pub fn new(
        workload: &'a PlanningWorkload,
        frontend_specific: FrontendInput<'a>,
        models: PlanningModels<'a>,
    ) -> Self {
        Self {
            workload,
            frontend_specific,
            models,
        }
    }

    /// Fail before lowering on anything the two stages would otherwise only
    /// discover separately, or not at all.
    pub fn validate(&self) -> Result<(), UserInputError> {
        self.workload.validate().map_err(UserInputError::Workload)?;

        let language = &self.workload.query_workload.language;
        // The `FrontendInput` variant that lowers `language`.
        let frontend = match language {
            QueryLanguage::SQL(_) | QueryLanguage::DataFusion => "Sql",
            QueryLanguage::PromQL => "Promql",
            QueryLanguage::MetricsQL => "Metricsql",
            // No frontend lowers it.
            QueryLanguage::ElasticDSL => "none",
        };
        if self.frontend_specific.name() != frontend {
            return Err(UserInputError::FrontendMismatch {
                language: format!("{language:?}"),
                frontend: self.frontend_specific.name(),
            });
        }

        Ok(())
    }
}

impl FrontendInput<'_> {
    fn name(&self) -> &'static str {
        match self {
            Self::Sql { .. } => "Sql",
            Self::Promql => "Promql",
            Self::Metricsql => "Metricsql",
        }
    }
}

// ── Errors ───────────────────────────────────────────────────────────────

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum UserInputError {
    #[error("workload: {0}")]
    Workload(WorkloadError),
    #[error("workload language {language} cannot be lowered by the {frontend} frontend input")]
    FrontendMismatch {
        language: String,
        frontend: &'static str,
    },
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LoweringError {
    #[error(transparent)]
    Sql(SqlError),
    #[error(transparent)]
    Promql(PromqlError),
    #[error(transparent)]
    Metricsql(MetricsqlError),
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PlanError {
    #[error("input: {0}")]
    Input(#[from] UserInputError),
    /// `entry_index` is `None` when the frontend fails the whole batch rather
    /// than one query — the PromQL and MetricsQL frontends report it for
    /// the workload as a whole.
    #[error("lowering{}: {source}", .entry_index.map(|i| format!(" entry {i}")).unwrap_or_default())]
    Lowering {
        entry_index: Option<usize>,
        source: LoweringError,
    },
    #[error("parsed workload: {0}")]
    Parsed(#[from] ParsedWorkloadError),
    #[error(transparent)]
    Optimize(OptimizeError),
    /// The selected plan cannot be installed ([`plan_installable`]): an
    /// unsupported raw-data window or materialized view (unsatisfiable
    /// request), or an internal bug; see [`InstallablePlanError`].
    #[error("installable plan: {0}")]
    Installable(InstallablePlanError),
}

// ── Entry point ──────────────────────────────────────────────────────────

/// Lower every query (the query-language frontends), then run the
/// optimization pass over the result: [`Stage1ToStage3Pass`], the
/// planning stages in order.
///
/// Async because the SQL frontend plans through DataFusion. One failed query
/// fails the whole call: the output is positionally aligned with
/// `QueryWorkload::entries()`, and a partial result would silently break that.
pub async fn e2e_plan(input: UserInput<'_>) -> Result<PlanOutput, PlanError> {
    let parsed = parsed(&input).await?;
    let optimization = OptimizationInput::new(&parsed, input.models);
    optimize(&Stage1ToStage3Pass, optimization).map_err(PlanError::Optimize)
}

/// `input` validated and lowered: its workload with one root per entry, in
/// `QueryWorkload::entries()` order. The first step of [`e2e_plan`] and
/// [`plan_installable`].
pub(crate) async fn parsed(input: &UserInput<'_>) -> Result<ParsedWorkload, PlanError> {
    Ok(parsed_with_notes(input).await?.0)
}

/// [`parsed`], with each entry's accuracy note ([`QueryAccuracyNote`]), in
/// entry order; only SQL entries have one.
pub(crate) async fn parsed_with_notes(
    input: &UserInput<'_>,
) -> Result<(ParsedWorkload, Vec<QueryAccuracyNote>), PlanError> {
    input.validate()?;
    let (roots, notes) = lower(input).await?;
    Ok((
        ParsedWorkload::from_roots(input.workload.clone(), roots)?,
        notes,
    ))
}

/// One expression per normalized entry, in `QueryWorkload::entries()` order,
/// and the entries' accuracy notes.
///
/// The SQL frontend lowers one entry at a time.
async fn lower(
    input: &UserInput<'_>,
) -> Result<(Vec<asap_types::ir::QueryRoot>, Vec<QueryAccuracyNote>), PlanError> {
    let roots = match &input.frontend_specific {
        FrontendInput::Sql { catalog } => {
            let lowered =
                lower_sql_workload(input.workload, catalog)
                    .await
                    .map_err(|(index, source)| PlanError::Lowering {
                        entry_index: Some(index),
                        source: LoweringError::Sql(source),
                    })?;
            let notes = lowered
                .iter()
                .enumerate()
                .filter_map(|(query_index, lowered)| {
                    Some(QueryAccuracyNote {
                        query_index,
                        note: lowered.accuracy_note?,
                    })
                })
                .collect();
            return Ok((
                lowered.into_iter().map(|lowered| lowered.root).collect(),
                notes,
            ));
        }
        FrontendInput::Promql => {
            lower_promql_query_workload(input.workload).map_err(|source| PlanError::Lowering {
                entry_index: None,
                source: LoweringError::Promql(source),
            })?
        }
        FrontendInput::Metricsql => {
            lower_metricsql_query_workload(input.workload).map_err(|source| {
                PlanError::Lowering {
                    entry_index: None,
                    source: LoweringError::Metricsql(source),
                }
            })?
        }
    };
    Ok((roots, Vec::new()))
}
