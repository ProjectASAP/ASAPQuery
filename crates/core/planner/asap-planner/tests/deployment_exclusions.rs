//! The deployment's exclusions reach Stage 2 through the facade: a caller
//! of `plan_installable` or `e2e_plan` passes them in
//! `PlanningModels::deployment_capabilities`, beside the executor's
//! summaries the facade fills in.

use asap_planner::{
    e2e_plan, plan_installable, CandidateExclusion, DeploymentCapabilities, FrontendInput,
    PhysicalASAPDAG, PlanningModels, PlanningWorkload, SketchParameterRange, SketchParams,
    UserInput,
};
use asap_types::ir::{ASAPOp, Operator};

/// `quantile_over_time(0.99, m[1h])` every 60 s over one series at 10 Hz,
/// with a per-value Rank target of 0.005 at δ = 0.01: planned with KLL at
/// k = 547 by default.
fn kll_workload() -> PlanningWorkload {
    serde_json::from_str(
        r#"{"query_workload": {"language": "promql", "repeating_queries": [
              {"query": "quantile_over_time(0.99, m[1h])", "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
               "requirements": {"accuracy": {"accuracy_metric": "rank", "max_error": 0.005, "failure_probability": 0.01, "accuracy_scope": "per_value"}},
               "predictability": {"predictable": {"known_at": null}}}]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 10.0}},
              "sources": {"m": {"series_count": 1, "metric_type": "gauge", "sample_interval": 100}}}}"#,
    )
    .unwrap()
}

/// The θ of each build (`SummaryAgg` or tumbling-window chain) of `dag`.
fn build_parameters(dag: &PhysicalASAPDAG) -> Vec<Option<SketchParams>> {
    dag.nodes
        .iter()
        .filter(|node| {
            matches!(
                node.payload,
                Operator::ASAP(
                    ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }
                )
            )
        })
        .map(|node| node.parameters.clone())
        .collect()
}

/// Excluding KLL at k ≤ 2,862 moves the installable plan's KLL from
/// stored windows at k = 547 to a query-time build at k = 2,863, and
/// `e2e_plan` with the same models selects the same; without the exclusion
/// it stays at k = 547.
#[tokio::test]
async fn exclusions_reach_stage2_through_plan_installable() {
    let workload = kll_workload();
    let capabilities = DeploymentCapabilities {
        excluded_candidates: vec![CandidateExclusion {
            sketch_parameter_range: Some(SketchParameterRange::KllK {
                at_least: None,
                at_most: Some(2862),
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let restricted = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let (installable, _) =
        plan_installable(UserInput::new(&workload, FrontendInput::Promql, restricted))
            .await
            .expect("plans");
    assert_eq!(
        build_parameters(&installable.dag),
        vec![Some(SketchParams::Kll { k: 2863 })]
    );
    let output = e2e_plan(UserInput::new(&workload, FrontendInput::Promql, restricted))
        .await
        .expect("plans");
    assert_eq!(
        build_parameters(&output.plan),
        vec![Some(SketchParams::Kll { k: 2863 })]
    );

    let (unrestricted, _) = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .expect("plans");
    assert_eq!(
        build_parameters(&unrestricted.dag),
        vec![Some(SketchParams::Kll { k: 547 })]
    );
}

/// `quantile_over_time(0.9, m[5m]) / quantile_over_time(0.5, m[5m])`
/// every 60 s within relative 0.05 over three series of `m`, a gauge with
/// `extra_facts` (JSON members of its source facts).
fn quantile_ratio_workload(extra_facts: &str) -> PlanningWorkload {
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [
              {{"query": "quantile_over_time(0.9, m[5m]) / quantile_over_time(0.5, m[5m])",
               "demand": {{"fixed_interval_at": {{"interval": 60000, "evaluation_phase": 0}}}},
               "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.01}}}},
               "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 3.0}}}},
              "sources": {{"m": {{"series_count": 3, "metric_type": "gauge",
                "sample_interval": 1000{extra_facts}}}}}}}}}"#
    ))
    .unwrap()
}

/// Without raw data, a ratio of quantiles needs a relative error bound on
/// each quantile, which DDSketch gives only over values of one sign. Over a
/// gauge that declares no sign, planning is refused, and the refusal says
/// so and names `column_signs`, not only the excluded raw scans; declared
/// non-negative, it is planned over one DDSketch.
#[tokio::test]
async fn without_raw_data_a_quantile_ratio_refusal_names_the_missing_sign_fact() {
    let without_raw_data = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let models = PlanningModels::builtin().with_deployment_capabilities(&without_raw_data);
    let unknown_sign = quantile_ratio_workload("");
    let refused = plan_installable(UserInput::new(&unknown_sign, FrontendInput::Promql, models))
        .await
        .expect_err("no plan without raw data or a declared sign")
        .to_string();
    assert!(refused.contains("raw_data_not_retained"), "{refused}");
    assert!(
        refused.contains("the sign of the values they summarize is unknown")
            && refused.contains("one sign): m.value;")
            && refused.contains("column_signs")
            && !refused.contains("computed values"),
        "{refused}"
    );

    let non_negative = quantile_ratio_workload(r#", "column_signs": {"value": "non_negative"}"#);
    let (plan, _) = plan_installable(UserInput::new(&non_negative, FrontendInput::Promql, models))
        .await
        .expect("plans");
    let ddsketches = build_parameters(&plan.dag)
        .into_iter()
        .filter(|parameters| matches!(parameters, Some(SketchParams::DDSketch { .. })))
        .count();
    assert_eq!(ddsketches, 1);
}

/// The sign hint is about the refused query only: `rate(c[5m])` refused
/// because the deployment does not handle counter resets says nothing of
/// the gauge `g`, whose quantile (answered from raw data) also had its
/// DDSketch readouts pruned for an unknown sign.
#[tokio::test]
async fn a_refusal_names_only_the_refused_querys_unknown_signs() {
    let workload: PlanningWorkload = serde_json::from_str(
        r#"{"query_workload": {"language": "promql", "repeating_queries": [
              {"query": "rate(c[5m])",
               "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
               "requirements": {},
               "predictability": {"predictable": {"known_at": null}}},
              {"query": "quantile_over_time(0.9, g[5m])",
               "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
               "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01}},
               "predictability": {"predictable": {"known_at": null}}}]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 2.0}},
              "sources": {"c": {"series_count": 1, "metric_type": "counter", "sample_interval": 1000},
                          "g": {"series_count": 1, "metric_type": "gauge", "sample_interval": 1000}}}}"#,
    )
    .unwrap();
    let mut capabilities = DeploymentCapabilities::default();
    capabilities.counter_semantics.reset_handling = false;
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let refused = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .expect_err("rate needs counter reset handling")
        .to_string();
    assert!(
        refused.contains("query 0") && refused.contains("counter_resets_not_handled"),
        "{refused}"
    );
    assert!(!refused.contains("readouts pruned because"), "{refused}");
}

/// A quantile of `a - b`, both declared non-negative, is over values of
/// unknown sign that no source fact can declare. With neither raw data nor
/// subqueries (the exact plan's path), the refusal says so and names
/// neither source.
#[tokio::test]
async fn a_refusal_over_a_computed_value_names_no_source_to_declare() {
    let workload: PlanningWorkload = serde_json::from_str(
        r#"{"query_workload": {"language": "promql", "repeating_queries": [
              {"query": "quantile_over_time(0.9, (a - b)[5m:10s]) / quantile_over_time(0.5, (a - b)[5m:10s])",
               "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
               "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01}},
               "predictability": {"predictable": {"known_at": null}}}]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 2.0}},
              "sources": {"a": {"series_count": 1, "metric_type": "gauge", "sample_interval": 1000,
                                "column_signs": {"value": "non_negative"}},
                          "b": {"series_count": 1, "metric_type": "gauge", "sample_interval": 1000,
                                "column_signs": {"value": "non_negative"}}}}}"#,
    )
    .unwrap();
    let without_raw_data_or_subqueries = DeploymentCapabilities {
        raw_data_retained: false,
        excluded_candidates: vec![
            serde_json::from_str(r#"{"operator": "PromqlSubquery"}"#).unwrap()
        ],
        ..DeploymentCapabilities::default()
    };
    let models =
        PlanningModels::builtin().with_deployment_capabilities(&without_raw_data_or_subqueries);
    let refused = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .expect_err("no plan without raw data or subqueries")
        .to_string();
    assert!(
        refused.contains("one sign): computed values")
            && refused.contains("no source fact can declare"),
        "{refused}"
    );
    assert!(
        !refused.contains("a.value") && !refused.contains("b.value"),
        "{refused}"
    );
}
