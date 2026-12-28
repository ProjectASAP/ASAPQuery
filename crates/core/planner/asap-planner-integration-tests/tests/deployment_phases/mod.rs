//! The planner's phases after plan selection: the source phase
//! ([`source_pushdown`]) and the parallelism phase ([`parallelism`], with
//! its viewer, [`parallelism_view`]) on plans selected through the facade,
//! with the capabilities of the data plane these phases were written for.

use std::collections::BTreeSet;
use std::path::PathBuf;

use asap_planner::{
    plan_installable, CostInputs, DeploymentCapabilities, FrontendInput, InstallablePlan,
    ParallelismInputs, PlanError, PlanningModels, PlanningWorkload, SqlCatalog, UserInput,
};
use asap_types::workload::QueryLanguage;

mod parallelism;
mod parallelism_view;
mod source_pushdown;

/// The path of `file` in this module's `data/`.
fn data_path(file: &str) -> PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/deployment_phases/data")
        .join(file)
}

/// The text of `file` in this module's `data/`.
fn data(file: &str) -> String {
    let path = data_path(file);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The plan of the parallelism design's example workload
/// (`data/parallelism-example.json`) on the data plane's capabilities.
fn example_plan() -> InstallablePlan {
    let workload: PlanningWorkload =
        serde_json::from_str(&data("parallelism-example.json")).unwrap();
    plan_workload(&workload, &data_plane_capabilities())
}

/// The data plane's default threads on 16 cores (4 ingest shards, 4
/// close-time workers, 16 query workers), building as samples arrive
/// allowed, query-time nodes shared, no source views.
fn sixteen_cores() -> ParallelismInputs {
    ParallelismInputs {
        ingest_shards: 4,
        close_time_workers: 4,
        build_as_samples_arrive: true,
        source_views: BTreeSet::new(),
        query_workers: 16,
        share_one_evaluation_results: true,
        max_views_per_task: None,
    }
}

/// A copy of the data plane's `backend_capabilities()` (the original; the
/// planner may not depend on the data plane), so these plans are the ones the
/// data plane installs. What the data plane executes and keeps:
/// every summary the executor builds, raw samples kept, no query-time
/// result kept across evaluations, each query's final answer cached.
fn data_plane_capabilities() -> DeploymentCapabilities {
    DeploymentCapabilities {
        supported_summaries: None,
        raw_data_retained: true,
        query_time_results_retained: false,
        final_query_results_cached: true,
        ..DeploymentCapabilities::default()
    }
}

/// The plan Stage 3 selects for `workload` on a deployment with
/// `capabilities` and the default cost inputs, as the data plane plans it: a
/// SQL workload over no declared table, any other with the PromQL frontend.
fn plan_workload(
    workload: &PlanningWorkload,
    capabilities: &DeploymentCapabilities,
) -> InstallablePlan {
    try_plan_workload(workload, capabilities).expect("the workload plans")
}

/// [`plan_workload`], or why the workload does not plan.
fn try_plan_workload(
    workload: &PlanningWorkload,
    capabilities: &DeploymentCapabilities,
) -> Result<InstallablePlan, PlanError> {
    let cost_inputs = CostInputs::default();
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(capabilities)
        .with_cost_inputs(&cost_inputs)
        .with_ignore_accuracy_guarantees(false);
    let catalog = SqlCatalog::new();
    let frontend = match workload.query_workload.language {
        QueryLanguage::SQL(_) => FrontendInput::Sql { catalog: &catalog },
        _ => FrontendInput::Promql,
    };
    let input = UserInput::new(workload, frontend, models);
    futures::executor::block_on(plan_installable(input)).map(|(plan, _)| plan)
}
