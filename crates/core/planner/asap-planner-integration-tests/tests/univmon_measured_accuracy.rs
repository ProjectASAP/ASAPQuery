//! UnivMon's entropy has no theoretical bound, so Pass 2 prunes every
//! UnivMon readout of `entropy_over_time` under an accuracy target; a
//! measured entry (absolute error in bits, at a failure probability) lets it
//! keep the measured θ when the entry meets the target.
use asap_accuracy::{
    AccuracyEvidence, ErrorAtFailureProbability, MeasuredAccuracyEntry, MeasuredSketchAccuracy,
    NoMeasuredGuarantees,
};
use asap_planner::PlanningModels;
use asap_planner_cli::planning_stages::{lower_promql_roots, run_stages_until, RunUntil};
use asap_planner_cli::planning_stages_text::planning_stages_text;
use asap_types::accuracy::AccuracyMetric;
use asap_types::summary_type::{SketchParams, SketchStatistic};
use asap_types::workload::PlanningWorkload;
use serde_json::json;

/// `entropy_over_time(data[5m])` every 60 s, absolute error 0.1 bits at δ
/// 0.05 per value, 1,000 gauge series sampled every 15 s (20 samples, so at
/// most 20 distinct values, in 5 minutes).
fn entropy_workload() -> PlanningWorkload {
    let workload: PlanningWorkload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": "entropy_over_time(data[5m])",
            "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
            "predictability": {"predictable": {"known_at": null}},
            "requirements": {"accuracy": {"max_error": 0.1, "failure_probability": 0.05,
                "accuracy_metric": "absolute", "accuracy_scope": "per_value"}},
        }]},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 66.66666666666667}},
            "sources": {"data": {"series_count": 1000, "metric_type": "gauge",
                "sample_interval": 15000, "max_distinct_per_evaluation": 20}},
        },
    }))
    .unwrap();
    workload.validate().unwrap();
    workload
}

/// UnivMon's shape for every statistic but L2 and distinct counts.
fn baseline_shape() -> SketchParams {
    SketchParams::UnivMon {
        heap_size: 256,
        sketch_rows: 5,
        sketch_cols: 1024,
        layers: 16,
    }
}

/// One entry: `shape`'s entropy within `error` bits at δ 0.05.
fn entropy_table(error: f64) -> MeasuredSketchAccuracy {
    let table = MeasuredSketchAccuracy {
        entries: vec![MeasuredAccuracyEntry {
            sketch: baseline_shape(),
            statistic: SketchStatistic::FrequencyEntropy,
            accuracy_metric: AccuracyMetric::ABSOLUTE,
            trials: 200,
            max_distinct_measured: Some(100_000),
            error_at: vec![ErrorAtFailureProbability {
                failure_probability: 0.05,
                error,
            }],
        }],
    };
    table.validate().unwrap();
    table
}

/// The Pass 2 summary line (`… candidates: …`) of the `SummaryAgg UnivMon`
/// group under `evidence`.
fn univmon_pass2_line(evidence: &dyn AccuracyEvidence) -> String {
    let workload = entropy_workload();
    let roots = lower_promql_roots(&workload).unwrap();
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.clone().unwrap_or_default();
    let models = PlanningModels::builtin().with_evidence(evidence);
    let run = run_stages_until(
        roots,
        &entries,
        &data,
        models,
        Default::default(),
        RunUntil::Pass2,
    )
    .unwrap();
    let text = planning_stages_text(&run, None, None, false);
    let pass2 = &text[text.find("Stage 1 Pass 2 output").unwrap()..];
    pass2
        .lines()
        .skip_while(|line| !(line.starts_with('G') && line.contains("SummaryAgg UnivMon")))
        .find(|line| line.contains("candidates:"))
        .unwrap_or_else(|| panic!("no UnivMon group:\n{pass2}"))
        .to_owned()
}

/// A measured entry within 0.1 bits at δ 0.05 lets Pass 2 keep UnivMon's
/// entropy readout.
#[test]
fn univmon_entropy_kept_with_a_measured_entry_meeting_the_target() {
    let line = univmon_pass2_line(&entropy_table(0.08));
    assert!(!line.contains(", 0 kept"), "{line}");
}

/// Without a measured entry (or with one above the target) every UnivMon
/// θ is pruned: entropy has no theoretical bound.
#[test]
fn univmon_entropy_pruned_without_a_meeting_entry() {
    for (name, line) in [
        ("no table", univmon_pass2_line(&NoMeasuredGuarantees)),
        ("0.2 bits", univmon_pass2_line(&entropy_table(0.2))),
    ] {
        assert!(line.contains(", 0 kept"), "{name}: {line}");
    }
}

/// The committed UnivMon table (`asap-accuracy/measured/univmon.json`,
/// measured per value over distinct counts 1..=100,000) has shapes within
/// 0.1 bits at δ 0.05, so Pass 2 keeps UnivMon's entropy readout with it.
#[test]
fn univmon_entropy_kept_with_the_committed_table() {
    let table = MeasuredSketchAccuracy::from_json(include_str!(
        "../../asap-accuracy/measured/univmon.json"
    ))
    .unwrap();
    let line = univmon_pass2_line(&table);
    assert!(!line.contains(", 0 kept"), "{line}");
}
