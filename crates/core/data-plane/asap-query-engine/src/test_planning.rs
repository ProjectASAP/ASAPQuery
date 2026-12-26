//! Plans for this crate's unit tests: PromQL workloads planned through the
//! planner facade for this data plane's capabilities
//! ([`asap_installed_plan::backend_capabilities`]), keeping raw data or not.

use asap_planner::{
    plan_installable, DeploymentCapabilities, FrontendInput, InstallablePlan, PlanningModels,
    PlanningWorkload, UserInput,
};

/// The plan Stage 3 selects for the PromQL `workload`.
pub(crate) fn plan(workload: &PlanningWorkload, raw_data_retained: bool) -> InstallablePlan {
    let capabilities = DeploymentCapabilities {
        raw_data_retained,
        ..asap_installed_plan::backend_capabilities()
    };
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    futures::executor::block_on(plan_installable(UserInput::new(
        workload,
        FrontendInput::Promql,
        models,
    )))
    .expect("the workload plans")
    .0
}

/// The plan of `query`, evaluated every 10 s over the gauge `data` (one
/// series, a sample a second).
pub(crate) fn one_query_plan(query: &str, raw_data_retained: bool) -> InstallablePlan {
    let workload = serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": [{"query": query,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {}, "predictability": {"predictable": {"known_at": null}}}]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1.0}},
          "sources": {"data": {"series_count": 1, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    });
    plan(
        &serde_json::from_value(workload).expect("a valid workload"),
        raw_data_retained,
    )
}
