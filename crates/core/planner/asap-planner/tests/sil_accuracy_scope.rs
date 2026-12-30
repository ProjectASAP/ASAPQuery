//! `REQUIRE ERROR … SCOPE per_value` in a SIL intent, from its text to the
//! answers: the scope decides how the failure probability is split over the
//! groups of the result, and so the size of the sketch the plan keeps.

use std::collections::BTreeSet;

use asap_executor::values::Value;
use asap_frontend_sil::parse_intents;
use asap_planner::intent::{plan_intents, IntentPlanningOptions};
use asap_planner::{DeploymentCapabilities, InstallablePlan, PlanningModels, SqlCatalog};
use asap_types::summary_type::SketchParams;

use super::sql_table_scans::{http_schema, run_data_plane_over, EVALUATION_MS};

/// Distinct users per service over 5 minutes, relative error 0.05 at
/// failure probability 0.05 over `scope`, planned over 40,000 rows/s of 200
/// declared services for a deployment that keeps no raw data.
async fn plan_with_scope(scope: &str) -> InstallablePlan {
    let intents = parse_intents(&format!(
        "INTENT users EVERY 1m;
         q1: SELECT service, count(DISTINCT user_id) AS users FROM http
             WHERE ts > $now - INTERVAL '5 minutes' GROUP BY service
             REQUIRE ERROR rel <= 0.05 DELTA 0.05 {scope};"
    ))
    .expect("a well-formed intent");
    let data = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 40_000.0}},
        "sources": {"http": {"distinct_values_per_label": {"service": 200}}},
    }))
    .unwrap();
    let deployment = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let (plan, _) = plan_intents(
        &intents,
        &SqlCatalog::new().with_table("http", http_schema()),
        &data,
        PlanningModels::builtin().with_deployment_capabilities(&deployment),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent plans");
    plan.plan
}

/// The `k` of the KMV states `plan` keeps.
fn kmv_sizes(plan: &InstallablePlan) -> BTreeSet<u32> {
    plan.dag
        .nodes
        .iter()
        .filter_map(|node| match &node.parameters {
            Some(SketchParams::Kmv { k }) => Some(*k),
            _ => None,
        })
        .collect()
}

/// Over the whole result, δ = 0.05 is split over the 200 services (2.5e-4
/// each) and needs KMV k = 26,656; with `SCOPE per_value` each service's
/// count has δ = 0.05 and k = 4,323 is enough. Both answer three services
/// of 30,000, 40,000 and 50,000 distinct users within 5 %.
#[tokio::test]
async fn per_value_scope_keeps_a_smaller_sketch_that_answers_within_the_error() {
    let exact = [30_000, 40_000, 50_000];
    let rows: Vec<Vec<Value>> = exact
        .iter()
        .enumerate()
        .flat_map(|(service, &users)| {
            (0..users).map(move |user: i64| {
                vec![
                    Value::Timestamp(EVALUATION_MS - 299_000 + user % 299_000),
                    Value::Utf8(format!("s{service}").into()),
                    Value::Int64(user),
                    Value::Float64(1.0),
                ]
            })
        })
        .collect();
    for (scope, k) in [
        ("", 26_656),
        ("SCOPE whole_result", 26_656),
        ("SCOPE per_value", 4_323),
    ] {
        let plan = plan_with_scope(scope).await;
        assert_eq!(kmv_sizes(&plan), BTreeSet::from([k]), "{scope:?}");
        let mut answers = run_data_plane_over(&plan, rows.clone()).remove(0);
        answers.sort_by_key(|row| format!("{:?}", row[0]));
        assert_eq!(answers.len(), exact.len());
        for (row, &exact) in answers.iter().zip(&exact) {
            let Value::Int64(answer) = row[1] else {
                panic!("a count, not {:?}", row[1])
            };
            let error = (answer - exact).abs() as f64 / exact as f64;
            assert!(error <= 0.05, "{scope:?}: {answer} for {exact}");
        }
    }
}
