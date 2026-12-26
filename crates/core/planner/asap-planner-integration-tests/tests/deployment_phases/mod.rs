//! The planner's phases after plan selection: the source phase
//! ([`source_pushdown`]) on plans selected through the facade, with the
//! capabilities of the data plane these phases were written for.

use asap_planner::{
    plan_installable, CostInputs, DeploymentCapabilities, FrontendInput, InstallablePlan,
    PlanningModels, PlanningWorkload, UserInput,
};

mod source_pushdown;

/// The text of `file` in this module's `data/`.
fn data(file: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/deployment_phases/data")
        .join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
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

/// The plan Stage 3 selects for the PromQL `workload` on a deployment with
/// `capabilities` and the default cost inputs, as the data plane plans it.
fn plan_workload(
    workload: &PlanningWorkload,
    capabilities: &DeploymentCapabilities,
) -> InstallablePlan {
    let cost_inputs = CostInputs::default();
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(capabilities)
        .with_cost_inputs(&cost_inputs)
        .with_ignore_accuracy_guarantees(false);
    let input = UserInput::new(workload, FrontendInput::Promql, models);
    futures::executor::block_on(plan_installable(input))
        .expect("the workload plans")
        .0
}
