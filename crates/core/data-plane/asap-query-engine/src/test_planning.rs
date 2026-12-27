//! Plans for this crate's unit tests: workloads planned through the planner
//! facade for this data plane's capabilities
//! ([`asap_installed_plan::backend_capabilities`]).
//!
//! The two engines' tests may not depend on each other or on the server, so
//! each has this file: `asap-ingest-engine/src/test_planning.rs` and
//! `asap-query-engine/src/test_planning.rs` are the same text, which
//! [`both_engines_have_the_same_copy`] checks.

use asap_planner::{
    plan_installable, DeploymentCapabilities, FrontendInput, InstallablePlan, PlanningModels,
    PlanningWorkload, UserInput,
};

/// The plan Stage 3 selects for `workload`, lowered by `frontend`, on this
/// data plane's capabilities as `edit` changes them.
pub(crate) fn plan(
    workload: &PlanningWorkload,
    frontend: FrontendInput<'_>,
    edit: impl FnOnce(&mut DeploymentCapabilities),
) -> InstallablePlan {
    let mut capabilities = asap_installed_plan::backend_capabilities();
    edit(&mut capabilities);
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let input = UserInput::new(workload, frontend, models);
    futures::executor::block_on(plan_installable(input))
        .expect("the workload plans")
        .0
}

/// The plan of `query`, evaluated every 10 s over the gauge `data` (one
/// series, a sample a second), keeping raw data or not.
pub(crate) fn one_query_plan(query: &str, raw_data_retained: bool) -> InstallablePlan {
    let workload = serde_json::from_value(serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": [{"query": query,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {}, "predictability": {"predictable": {"known_at": null}}}]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1.0}},
          "sources": {"data": {"series_count": 1, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .expect("a valid workload");
    plan(&workload, FrontendInput::Promql, |capabilities| {
        capabilities.raw_data_retained = raw_data_retained
    })
}

/// The two engines' copies of this file are the same text.
#[test]
fn both_engines_have_the_same_copy() {
    assert_eq!(
        include_str!("../../asap-ingest-engine/src/test_planning.rs"),
        include_str!("../../asap-query-engine/src/test_planning.rs"),
    );
}
