//! Backend control plane: asks ASAPPlanner for the workload's plan and
//! writes it for the data plane to install.
//!
//! The Planner runs every planning stage, including plan selection, and
//! returns the selected DAG ready to install ([`InstallablePlan`]): the DAG,
//! with each materialized view's and query-time `Scan`'s `retention_ms`,
//! and the query each root answers. This crate only supplies the
//! deployment inputs: what the data plane can execute and keep, and how
//! Stage 3 costs candidates.

use std::path::Path;

pub mod collector_views;
pub mod parallelism;
pub mod parallelism_view;
#[cfg(feature = "test-support")]
pub mod test_support;

use asap_planner::{
    plan_installable, CostInputs, DeploymentCapabilities, FrontendInput, InstallablePlan,
    InstallablePlanError, PlanningModels, PlanningWorkload, SelectedPlanReport, SqlCatalog,
    UserInput,
};
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::workload::QueryLanguage;

pub use parallelism::{plan_parallelism, ParallelismError, ParallelismInputs};
pub use parallelism_view::{parallelism_view, ParallelismView};

/// What the backend gives the Planner about its deployment. The Planner
/// selects; these only say what can run and what it costs.
#[derive(Debug, Clone, PartialEq)]
pub struct DeploymentInputs {
    /// What the data plane can execute and keep (Stages 1–3).
    pub deployment_capabilities: DeploymentCapabilities,
    /// How Stage 3 costs candidates: cost model, resource speed, and any
    /// measured operation costs.
    pub cost_inputs: CostInputs,
    /// Accept every query output regardless of its accuracy guarantee:
    /// candidates are compared on cost alone.
    pub ignore_accuracy_guarantees: bool,
    /// The tables a SQL workload's queries read.
    pub sql_tables: Vec<SqlTable>,
}

/// A SQL table over a stored metric of the same name: one row per
/// sample, with its time, its `value` (`Float64`) and the label columns'
/// values (`Utf8`, empty where a series lacks the label), as ASAPQuery's
/// SQL schema declares a table (time, value and metadata columns).
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlTable {
    pub name: String,
    pub time_column: String,
    pub label_columns: Vec<String>,
}

/// The SQL catalog of `tables`: each table's columns are its time column
/// (its time index), `value`, then its label columns.
fn sql_catalog(tables: &[SqlTable]) -> SqlCatalog {
    tables.iter().fold(SqlCatalog::new(), |catalog, table| {
        let columns = [
            Field::plain(&table.time_column, DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ]
        .into_iter()
        .chain(
            table
                .label_columns
                .iter()
                .map(|label| Field::plain(label, DataType::Utf8, false)),
        )
        .collect();
        catalog.with_table(&table.name, Schema::with_time_index(columns, 0, vec![]))
    })
}

impl Default for DeploymentInputs {
    /// This backend's capabilities ([`backend_capabilities`]), the
    /// Planner's default cost inputs, accuracy guarantees enforced.
    fn default() -> Self {
        Self {
            deployment_capabilities: backend_capabilities(),
            cost_inputs: CostInputs::default(),
            ignore_accuracy_guarantees: false,
            sql_tables: Vec::new(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    #[error("planning: {0}")]
    Planning(#[from] asap_planner::PlanError),
    #[error("invalid plan: {0}")]
    InvalidPlan(#[from] InstallablePlanError),
    #[error("plan the executor cannot run: {0}")]
    NotExecutable(String),
    #[error("{path}: {message}")]
    File { path: String, message: String },
}

/// Plans `workload` with the Planner (frontend and Stages 1–3) and returns
/// the plan Stage 3 selected, ready to install, with Stage 3's report of
/// it. A SQL workload's queries read `inputs.sql_tables`. The Planner
/// rejects every candidate that needs more than
/// `inputs.deployment_capabilities` and refuses a plan its executor cannot
/// compile.
pub fn plan_workload(
    workload: &PlanningWorkload,
    inputs: &DeploymentInputs,
) -> Result<(InstallablePlan, SelectedPlanReport), PlanError> {
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(&inputs.deployment_capabilities)
        .with_cost_inputs(&inputs.cost_inputs)
        .with_ignore_accuracy_guarantees(inputs.ignore_accuracy_guarantees);
    let catalog = sql_catalog(&inputs.sql_tables);
    let frontend = match workload.query_workload.language {
        QueryLanguage::SQL(_) => FrontendInput::Sql { catalog: &catalog },
        _ => FrontendInput::Promql,
    };
    let input = UserInput::new(workload, frontend, models);
    Ok(futures::executor::block_on(plan_installable(input))?)
}

/// Writes `plan` as the plan file the data plane installs.
pub fn save_plan(plan: &InstallablePlan, path: &Path) -> Result<(), PlanError> {
    write_json(plan, path)
}

/// Writes Stage 3's report of the selected plan (cost and predicted usage).
pub fn save_report(report: &SelectedPlanReport, path: &Path) -> Result<(), PlanError> {
    write_json(report, path)
}

fn write_json(value: &impl serde::Serialize, path: &Path) -> Result<(), PlanError> {
    let text = serde_json::to_string_pretty(value).expect("plans serialize");
    std::fs::write(path, text).map_err(|e| PlanError::File {
        path: path.display().to_string(),
        message: e.to_string(),
    })
}

/// Reads a plan written by [`save_plan`] and checks that it is valid and
/// that the Planner's executor compiles it.
pub fn load_plan(path: &Path) -> Result<InstallablePlan, PlanError> {
    let file_error = |message: String| PlanError::File {
        path: path.display().to_string(),
        message,
    };
    let text = std::fs::read_to_string(path).map_err(|e| file_error(e.to_string()))?;
    let plan = InstallablePlan::from_json(&text)?;
    plan.validate()?;
    asap_planner::check_plan_compiles(&plan).map_err(PlanError::NotExecutable)?;
    Ok(plan)
}

/// What this backend's data plane can execute and keep: every summary the
/// Planner's executor builds (the Planner's default when left `None`) and
/// raw samples, kept in its store for query-time `Scan`s. It refreshes no
/// view on first read yet, so no query-time result is kept across
/// evaluations. It keeps each planned query's final answer per evaluation
/// time (the data plane's result cache), so a range request's earlier
/// steps are read from the cache and their inputs need not be kept for
/// the whole span (`final_query_results_cached`).
pub fn backend_capabilities() -> DeploymentCapabilities {
    DeploymentCapabilities {
        supported_summaries: None,
        raw_data_retained: true,
        query_time_results_retained: false,
        final_query_results_cached: true,
        ..DeploymentCapabilities::default()
    }
}
