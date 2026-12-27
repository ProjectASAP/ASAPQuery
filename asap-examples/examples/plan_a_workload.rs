//! Plans a workload with the planner library, the way a program embedding
//! the planner does: read a workload file, describe the deployment, plan, and
//! read the plan file and its predicted cost. The library user guide
//! (`docs/library-user-guide/plan-a-workload.md`) quotes this file, and CI
//! runs it:
//!
//! `cargo run -p asap-examples --example plan_a_workload`

use asap_planner::{
    plan_installable, DeploymentCapabilities, FrontendInput, InstallablePlan, PlanningModels,
    PlanningWorkload, UserInput, INSTALLABLE_PLAN_WIRE_VERSION,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The workload: the bundled Example 1, two PromQL dashboard queries over
    // `http_requests_total`, in the workload file format.
    let workload: PlanningWorkload = serde_json::from_str(include_str!(
        "../../docs/examples/planner-layering-example1.json"
    ))?;

    // What the deployment can do: it keeps raw samples, and it does not keep
    // query-time results across evaluations. Every field left out keeps its
    // default.
    let capabilities: DeploymentCapabilities = serde_json::from_str(
        r#"{"raw_data_retained": true, "query_time_results_retained": false}"#,
    )?;

    // The built-in accuracy and cost models, with these capabilities.
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);

    // Plan: the selected plan, ready to install, and its predicted cost.
    let (plan, report) =
        plan_installable(UserInput::new(&workload, FrontendInput::Promql, models)).await?;

    // The plan file version is the planner's; a runtime built from another
    // planner version refuses the file.
    assert_eq!(plan.wire_version, INSTALLABLE_PLAN_WIRE_VERSION);
    println!("plan file version {}", plan.wire_version);
    println!(
        "{} plan nodes, {} materialized views",
        plan.dag.nodes.len(),
        plan.materialized_views()?.len()
    );
    for (query, text) in plan.query_texts.iter().enumerate() {
        println!("query {query}: {text}");
    }
    println!("predicted cost per second: {:?}", report.cost_per_second);

    // The plan file is the plan's JSON; a runtime reads it back with
    // `InstallablePlan::from_json`, which refuses another plan file version,
    // and checks it with `validate` before installing it.
    let plan_file = serde_json::to_string_pretty(&plan)?;
    let installed = InstallablePlan::from_json(&plan_file)?;
    installed.validate()?;
    assert_eq!(installed.query_texts, plan.query_texts);
    Ok(())
}
