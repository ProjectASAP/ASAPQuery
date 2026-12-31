//! HLL under an accuracy target: with the committed measured table
//! (`asap-accuracy/measured/hll_distinct.json`) as the deployment's evidence,
//! Pass 2 keeps the least precision whose measured error meets the target,
//! and Stage 3 can keep its windows at ingestion time. Without the table, or
//! for a source declared to hold more distinct items than were measured, no
//! precision has a guarantee.
use asap_accuracy::{AccuracyEvidence, NoMeasuredGuarantees};
use asap_planner::{DeploymentCapabilities, MeasuredSketchAccuracy, PlanningModels};
use asap_planner_cli::planning_stages::{lower_promql_roots, run_stages_until, RunUntil};
use asap_planner_cli::planning_stages_text::planning_stages_text;
use asap_types::workload::PlanningWorkload;
use serde_json::json;

fn measured_hll() -> MeasuredSketchAccuracy {
    MeasuredSketchAccuracy::from_json(include_str!(
        "../../asap-accuracy/measured/hll_distinct.json"
    ))
    .unwrap()
}

/// `distinct_over_time(users[1h])` every 10 s, each value within relative
/// 0.05 at failure probability 0.05, over 1,000 series holding at most
/// `max_distinct` distinct values in an hour.
fn distinct_workload(max_distinct: Option<u64>) -> PlanningWorkload {
    let mut users = json!({"series_count": 1000, "metric_type": "gauge", "sample_interval": 50});
    if let Some(max_distinct) = max_distinct {
        users["max_distinct_per_evaluation"] = json!(max_distinct);
    }
    let workload: PlanningWorkload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": "distinct_over_time(users[1h])",
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.05,
                "accuracy_scope": "per_value"}},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 20000.0}},
            "sources": {"users": users},
        },
    }))
    .unwrap();
    workload.validate().unwrap();
    workload
}

/// The stages' text for `workload` with `evidence`, on a deployment that
/// keeps no raw data and builds neither KMV nor UnivMon.
fn stages_text(
    workload: &PlanningWorkload,
    evidence: &dyn AccuracyEvidence,
    until: RunUntil,
) -> String {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        excluded_candidates: serde_json::from_value(json!([
            {"summary_family": {"sketch": "KMV"}},
            {"summary_family": {"sketch": "UnivMon"}},
        ]))
        .unwrap(),
        ..Default::default()
    };
    let roots = lower_promql_roots(workload).unwrap();
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.clone().unwrap_or_default();
    let models = PlanningModels::builtin()
        .with_evidence(evidence)
        .with_deployment_capabilities(&capabilities);
    let run = run_stages_until(roots, &entries, &data, models, Default::default(), until).unwrap();
    planning_stages_text(&run, None, None, false)
}

/// The Pass 2 block of the `SummaryAgg HLL` group: its header line and the
/// lines up to the next group.
fn hll_pass2_block(workload: &PlanningWorkload, evidence: &dyn AccuracyEvidence) -> String {
    let text = stages_text(workload, evidence, RunUntil::Pass2);
    let pass2 = &text[text.find("Stage 1 Pass 2 output").unwrap()..];
    let start = pass2
        .find("SummaryAgg HLL")
        .unwrap_or_else(|| panic!("no HLL group:\n{pass2}"));
    let block = &pass2[start..];
    block[..block.find("\nG").unwrap_or(block.len())].to_owned()
}

/// Precision 12's measured error at failure probability 0.05 is above 0.05,
/// precision 13's below: of the 7 listed precisions Pass 2 keeps 13 alone.
#[test]
fn the_least_precision_measured_within_the_target_is_kept() {
    let block = hll_pass2_block(&distinct_workload(Some(100_000)), &measured_hll());
    assert!(block.contains("7 candidates: 6 pruned"), "{block}");
    assert!(block.contains(", 1 kept"), "{block}");
    assert!(block.contains("Hll(precision=13)"), "{block}");
}

/// HLL's theoretical guarantee over 100,000 distinct items has no failure
/// probability, so without a table no precision is kept.
#[test]
fn no_precision_is_kept_without_a_table() {
    let block = hll_pass2_block(&distinct_workload(Some(100_000)), &NoMeasuredGuarantees);
    assert!(block.contains(", 0 kept"), "{block}");
}

/// The table measured up to 1,000,000 distinct items: it is no evidence for
/// a source that declares more, or declares nothing.
#[test]
fn a_table_is_not_used_past_the_distinct_items_it_measured() {
    for (max_distinct, kept) in [
        (Some(1_000_000), ", 1 kept"),
        (Some(1_000_001), ", 0 kept"),
        (None, ", 0 kept"),
    ] {
        let block = hll_pass2_block(&distinct_workload(max_distinct), &measured_hll());
        assert!(block.contains(kept), "{max_distinct:?}: {block}");
    }
}

/// Without raw data the plan keeps precision 13 windows at ingestion time.
#[test]
fn stage3_keeps_hll_windows_at_ingestion_time() {
    let text = stages_text(
        &distinct_workload(Some(100_000)),
        &measured_hll(),
        RunUntil::Stage3,
    );
    let selected = &text[text.find("Stage 3 output").unwrap()..];
    assert!(
        selected.lines().any(|line| line.contains("HLL")
            && line.contains("precision=13")
            && line.contains("(IngestionTime, AcrossEvaluations")),
        "{selected}"
    );
}
