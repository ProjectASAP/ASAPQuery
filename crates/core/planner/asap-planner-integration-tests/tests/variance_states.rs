//! A standard deviation or variance kept at ingestion: Pass 1 offers one
//! exact sum-of-squared-deviations state (count, mean and the sum of
//! squared deviations from it) for `stddev`, `stdvar` and their
//! `*_over_time` forms, so a repeating long-range read is answered from a
//! tumbling-window chain of those states, merged like a sum's, instead of
//! from raw samples; `stddev` and `stdvar` of the same rows read one chain.
use asap_planner::{
    plan_installable, FrontendInput, InstallablePlan, PlanningModels, PlanningWorkload, UserInput,
};
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::{ASAPOp, Operator};
use asap_types::summary_type::{ExactKind, VarianceReadout};

/// `queries`, each every 15 s over the last hour of `data` (10,000 gauge
/// series at 10 Hz), exactly.
fn workload(queries: &[&str]) -> PlanningWorkload {
    let entries: Vec<serde_json::Value> = queries
        .iter()
        .map(|query| {
            serde_json::json!({
                "demand": {"fixed_interval_at": {"evaluation_phase": 0, "interval": 15000}},
                "predictability": {"predictable": {"known_at": null}},
                "query": query,
                "range_evaluation": null,
                "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0},
                    "max_latency_ms": null}
            })
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 100000.0}},
            "sources": {"data": {"metric_type": "gauge", "sample_interval": 100,
                "series_count": 10000}}},
        "query_workload": {"language": "promql", "query_batch": null,
            "repeating_queries": entries}
    }))
    .unwrap()
}

async fn planned(queries: &[&str]) -> InstallablePlan {
    let workload = workload(queries);
    plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .unwrap()
    .0
}

/// The plan's tumbling-window chains of exact `kind` states.
fn chains_of(plan: &InstallablePlan, kind: ExactKind) -> usize {
    plan.dag
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                &node.payload,
                Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
                    summary_type: FieldDataType::ExactAggregate(chained, _),
                    ..
                }) if *chained == kind
            )
        })
        .count()
}

/// The variance readouts the plan's finalizes read.
fn variance_readouts(plan: &InstallablePlan) -> Vec<VarianceReadout> {
    let mut readouts: Vec<_> = plan
        .dag
        .nodes
        .iter()
        .filter_map(|node| match &node.payload {
            Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
                variance_readout, ..
            }) => *variance_readout,
            _ => None,
        })
        .collect();
    readouts.sort_by_key(|readout| format!("{readout:?}"));
    readouts
}

/// `stddev_over_time(data[1h])` every 15 s keeps a chain of
/// sum-of-squared-deviations states at ingestion and reads the population
/// standard deviation from it, rather than scanning an hour of samples
/// every step.
#[tokio::test]
async fn a_repeating_stddev_over_time_keeps_a_chain_at_ingestion() {
    let plan = planned(&["stddev_over_time(data[1h])"]).await;
    assert_eq!(chains_of(&plan, ExactKind::SumOfSquaredDeviations), 1);
    assert_eq!(
        variance_readouts(&plan),
        vec![VarianceReadout::PopulationStdDev]
    );
}

/// `stddev_over_time` and `stdvar_over_time` of the same hour share one
/// chain, each finalized with its own readout; `avg_over_time` beside them
/// is kept at ingestion too, from its own running-mean states.
#[tokio::test]
async fn stddev_and_stdvar_of_the_same_rows_share_one_chain() {
    let plan = planned(&[
        "stddev_over_time(data[1h])",
        "stdvar_over_time(data[1h])",
        "avg_over_time(data[1h])",
    ])
    .await;
    assert_eq!(chains_of(&plan, ExactKind::SumOfSquaredDeviations), 1);
    assert_eq!(
        variance_readouts(&plan),
        vec![
            VarianceReadout::PopulationStdDev,
            VarianceReadout::PopulationVariance
        ]
    );
    assert_eq!(chains_of(&plan, ExactKind::Avg), 1);
}
