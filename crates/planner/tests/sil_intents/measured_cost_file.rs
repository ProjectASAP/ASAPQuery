//! Planning with a deployment's measured cost file (`calibration/
//! measured-cost-files/`): a `CostInputs` file holding the deployment's
//! measured time per unit of each operator (`measured_operation_costs`,
//! per row and per series for a scan), its view window cache, where it
//! keeps raw rows and their bytes, and the scale of the formula-costed
//! nodes. The intents are three SIL programs whose runs on one machine
//! were measured (`tests/measured_cost_file/<intent>/`: each its SIL text,
//! its tables' label columns and its data facts): `drill_cnt` (top-10
//! hosts by count, then per-user counts over those hosts), `dash` (top-10
//! services, then their p99 and error counts) and `rca` (services over a
//! p99 bound, their top-5 nodes by p99, those nodes' max cpu).

use std::collections::BTreeMap;
use std::path::PathBuf;

use asap_cost::{CostInputs, NodeCostSource};
use asap_planner::intent::{plan_intents, IntentPlan, IntentPlanningMode, IntentPlanningOptions};
use asap_planner::{DeploymentCapabilities, PlanningModels, SelectedPlanReport, SqlCatalog};
use asap_types::ir::operator::OperatorKind;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::workload::DataWorkload;

/// The repository's measured cost files.
fn cost_file_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../calibration/measured-cost-files")
}

/// The machine the intents were measured on (two 14-core Xeon E5-2683 v3,
/// 56 threads, registered DDR4).
const MEASURED_MACHINE: &str = "x86_64-intel-xeon-e5-2683-v3-56t-registered-ddr4";

/// A second machine (two 10-core Xeon E5-2660 v2, 40 threads), whose runs
/// of the same plans took 1.22–1.28x as long in every operator class.
const SLOWER_MACHINE: &str = "x86_64-intel-xeon-e5-2660-v2-40t-unknown-memory";

/// The measured cost file of `machine`, as JSON and as `CostInputs`.
fn cost_file(machine: &str) -> (serde_json::Value, CostInputs) {
    let text = std::fs::read_to_string(cost_file_dir().join(format!("{machine}.json")))
        .unwrap_or_else(|error| panic!("{machine}'s measured cost file: {error}"));
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    let inputs: CostInputs = serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("{machine}'s file is not CostInputs: {error}"));
    (json, inputs)
}

/// A fixture file of intent `intent`.
fn fixture(intent: &str, name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/measured_cost_file")
        .join(intent)
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"))
}

/// Each table of `intent` as the measured data plane stores it: `ts`, its
/// text label columns, then a `Float64` `value`.
fn catalog(intent: &str) -> SqlCatalog {
    let tables: BTreeMap<String, Vec<String>> =
        serde_json::from_str(&fixture(intent, "tables.json")).unwrap();
    let mut catalog = SqlCatalog::new();
    for (table, labels) in &tables {
        let mut fields = vec![Field::plain("ts", DataType::Timestamp, false)];
        fields.extend(
            labels
                .iter()
                .map(|label| Field::plain(label, DataType::Utf8, false)),
        );
        fields.push(Field::plain("value", DataType::Float64, false));
        catalog = catalog.with_table(table, Schema::with_time_index(fields, 0, vec![]));
    }
    catalog
}

/// `intent` planned in `mode` with `cost_inputs`, raw data kept.
async fn planned(
    intent: &str,
    mode: IntentPlanningMode,
    cost_inputs: &CostInputs,
) -> (IntentPlan, SelectedPlanReport) {
    let data: DataWorkload = serde_json::from_str(&fixture(intent, "data.json")).unwrap();
    let intents = asap_frontend_sil::parse_intents(&fixture(intent, "intent.sil"))
        .expect("a well-formed intent");
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        ..DeploymentCapabilities::default()
    };
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(&capabilities)
        .with_cost_inputs(cost_inputs);
    let options = IntentPlanningOptions {
        mode,
        ..IntentPlanningOptions::default()
    };
    plan_intents(&intents, &catalog(intent), &data, models, &options)
        .await
        .unwrap_or_else(|error| panic!("{intent} plans: {error}"))
}

const MODES: [IntentPlanningMode; 3] = [
    IntentPlanningMode::QueryAtATime,
    IntentPlanningMode::IntentOnDemandHoles,
    IntentPlanningMode::IntentFull,
];

/// Whether `measured` is within `ratio` of `predicted`, either way.
fn within(predicted: f64, measured: f64, ratio: f64) -> bool {
    predicted <= measured * ratio && measured <= predicted * ratio
}

/// Each measured cost file is `CostInputs` that validate, and the
/// slower machine's is the measured machine's at 1.25x: every measured time
/// (per unit, per series, per invocation, per state emitted) and the
/// formula-costed nodes' scale (`frozen_calibration_factor`) 1.25 times
/// the measured machine's, everything else equal.
#[test]
fn the_measured_cost_files_validate_and_the_slower_machine_is_one_factor_slower() {
    let (measured_json, measured) = cost_file(MEASURED_MACHINE);
    let (slower_json, slower) = cost_file(SLOWER_MACHINE);
    measured
        .validate()
        .expect("the measured machine's file validates");
    slower
        .validate()
        .expect("the slower machine's file validates");
    assert_eq!(
        slower.frozen_calibration_factor.unwrap(),
        1.25 * measured.frozen_calibration_factor.unwrap()
    );
    let mut scaled = measured_json.clone();
    scaled["frozen_calibration_factor"] = slower_json["frozen_calibration_factor"].clone();
    let table = &mut scaled["measured_operation_costs"];
    for time in ["ns_per_ingested_sample", "ns_per_evaluation"] {
        if let Some(ns) = table[time].as_f64() {
            table[time] = serde_json::json!(ns * 1.25);
        }
    }
    for entry in table["operators"].as_array_mut().unwrap() {
        for time in [
            "ns_per_unit",
            "ns_per_series",
            "ns_per_invocation",
            "ns_per_state_emitted",
        ] {
            if let Some(ns) = entry[time].as_f64() {
                entry[time] = serde_json::json!(ns * 1.25);
            }
        }
    }
    let scaled: CostInputs = serde_json::from_value(scaled).unwrap();
    assert_eq!(scaled, slower);
}

/// With the measured cost file, every node of the three intents' plans
/// in every mode whose operator the file measures is priced from it: scans,
/// time ranges, chains, window merges, merges, finalizes and estimates; the
/// rest (aggregates, summary builds of families it does not measure,
/// projections, sorts, limits, filters, covers) by the formulas.
#[tokio::test(flavor = "multi_thread")]
async fn every_measured_operator_is_priced_from_the_file() {
    let (_, inputs) = cost_file(MEASURED_MACHINE);
    let measured_kinds = [
        OperatorKind::Scan,
        OperatorKind::TimeRange,
        OperatorKind::SummaryTumblingWindowChain,
        OperatorKind::SummaryMergeWindows,
        OperatorKind::SummaryMerge,
        OperatorKind::FinalizeExactAccumulator,
        OperatorKind::SummaryEstimate,
    ];
    for intent in ["drill_cnt", "dash", "rca"] {
        for mode in MODES {
            let (_, report) = planned(intent, mode, &inputs).await;
            for node in &report.predicted_usage.per_node {
                if measured_kinds.contains(&node.operator) {
                    assert_eq!(
                        node.cost_source,
                        NodeCostSource::Measured,
                        "{intent} {mode:?}: node {} ({:?}, {:?})",
                        node.node_id,
                        node.operator,
                        node.timing
                    );
                }
            }
        }
    }
}

/// With the measured cost file, the predictions of the queries whose
/// plan does not depend on a binding are within 1.5x of their measured
/// median time per evaluation, in every mode: `drill_cnt` q1 merges and
/// finalizes 10,000 hosts' kept counts (25.2 ms measured), `dash` q1 500
/// services' kept counts (1.0 ms), `rca` q1 scans 5 min of `requests`
/// (6,000,000 rows of 10,000 series) and takes each service's exact p99
/// (942 ms).
#[tokio::test(flavor = "multi_thread")]
async fn binding_free_queries_are_predicted_within_one_and_a_half_times_measured() {
    let (_, inputs) = cost_file(MEASURED_MACHINE);
    for (intent, measured_ms) in [("drill_cnt", 25.2), ("dash", 1.0), ("rca", 942.0)] {
        for mode in MODES {
            let (_, report) = planned(intent, mode, &inputs).await;
            let predicted_ms = report.predicted_usage.per_query[0].query_execution_ms;
            assert!(
                within(predicted_ms, measured_ms, 1.5),
                "{intent} {mode:?} q1: predicted {predicted_ms:.2} ms, measured {measured_ms} ms"
            );
        }
    }
}

/// The plan's ingestion-time CPU, in ms per second.
fn ingestion_ms_per_second(report: &SelectedPlanReport) -> f64 {
    report
        .predicted_usage
        .per_node
        .iter()
        .filter(|node| node.timing == ExecutionTiming::IngestionTime)
        .map(|node| node.cpu_core_seconds_per_second * 1_000.0)
        .sum()
}

/// The plan's ingestion-time nodes: the state it keeps as rows arrive.
fn ingestion_nodes(report: &SelectedPlanReport) -> usize {
    report
        .predicted_usage
        .per_node
        .iter()
        .filter(|node| node.timing == ExecutionTiming::IngestionTime)
        .count()
}

/// Whether the full-intent plan keeps state for its dependent queries that
/// the on-demand plan reads at query time: more ingestion-time nodes. This
/// holds whether the planner reports the kept state as lightcone queries or
/// has the dependents read it directly (`lightcone_query_indices` empty).
fn keeps_state_for_dependents(full: &SelectedPlanReport, on_demand: &SelectedPlanReport) -> bool {
    ingestion_nodes(full) > ingestion_nodes(on_demand)
}

/// The ingestion-time CPU, in ms per second, of the state the plan keeps
/// over `tables`: each ingestion-time node fed, through ingestion-time
/// nodes, by a `Scan` of one of them.
fn ingestion_ms_per_second_over(
    plan: &IntentPlan,
    report: &SelectedPlanReport,
    tables: &[&str],
) -> f64 {
    use asap_types::ir::operator::Source;
    use asap_types::ir::NonASAPOp;
    use asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload;
    let dag = &plan.plan.dag;
    let ingestion = |id| {
        report
            .predicted_usage
            .per_node
            .iter()
            .find(|node| node.node_id == id)
            .filter(|node| node.timing == ExecutionTiming::IngestionTime)
    };
    let mut kept: Vec<_> = dag
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                &node.payload,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan {
                    source: Source::Table { table_ref },
                    ..
                }) if tables.contains(&table_ref.as_str())
            ) && ingestion(node.id).is_some()
        })
        .map(|node| node.id)
        .collect();
    loop {
        let more: Vec<_> = dag
            .nodes
            .iter()
            .filter(|node| !kept.contains(&node.id) && ingestion(node.id).is_some())
            .filter(|node| node.producers().iter().any(|p| kept.contains(p)))
            .map(|node| node.id)
            .collect();
        if more.is_empty() {
            break;
        }
        kept.extend(more);
    }
    kept.iter()
        .filter_map(|&id| ingestion(id))
        .map(|node| node.cpu_core_seconds_per_second * 1_000.0)
        .sum()
}

/// With the measured cost file, full intent planning keeps shared
/// state for `dash` and `rca` and costs less than computing them at query
/// time, and predicts the upkeep of the state the measured runs kept within
/// 1.5x of its measured ingestion-time CPU (precompute and persist threads):
/// `dash`'s chains over `requests` and `errors` 9.7 ms/s, `rca`'s chain over
/// `node_metrics` 7.9 ms/s. (The planner may keep more state than the
/// measured plan did, e.g. `rca`'s per-node p99 over `requests` for q2,
/// whose upkeep no run measured; it is left out of the comparison.) Query
/// at a time, `dash` keeps only q1's counts, 6.1 ms/s measured, and
/// `drill_cnt` q1's host counts, 6.25 ms/s.
#[tokio::test(flavor = "multi_thread")]
async fn full_intent_keeps_the_measured_cheaper_state_and_predicts_its_upkeep() {
    let (_, inputs) = cost_file(MEASURED_MACHINE);
    for (intent, tables, measured_ms_per_second) in [
        ("dash", &["requests", "errors"][..], 9.7),
        ("rca", &["node_metrics"][..], 7.9),
    ] {
        let (plan, report) = planned(intent, IntentPlanningMode::IntentFull, &inputs).await;
        let (_, on_demand) =
            planned(intent, IntentPlanningMode::IntentOnDemandHoles, &inputs).await;
        assert!(
            keeps_state_for_dependents(&report, &on_demand),
            "{intent}: no state kept for the dependent queries"
        );
        assert!(
            report.cost_per_second.unwrap() < on_demand.cost_per_second.unwrap(),
            "{intent}: full intent not cheaper than on demand"
        );
        let predicted = ingestion_ms_per_second_over(&plan, &report, tables);
        assert!(
            within(predicted, measured_ms_per_second, 1.5),
            "{intent} full: predicted {predicted:.2} ms/s, measured {measured_ms_per_second}"
        );
    }
    for (intent, measured_ms_per_second) in [("dash", 6.1), ("drill_cnt", 6.25)] {
        let (_, report) = planned(intent, IntentPlanningMode::QueryAtATime, &inputs).await;
        let predicted = ingestion_ms_per_second(&report);
        assert!(
            within(predicted, measured_ms_per_second, 1.5),
            "{intent} query at a time: predicted {predicted:.2} ms/s, measured {measured_ms_per_second}"
        );
    }
}

/// With the hosts' declared Zipf(1) skew (`SourceFacts::zipf_exponent_per_label`),
/// q2's IN-list over q1's top-10 hosts keeps the 29.9% of `auth`'s rows
/// they hold, and, every series sampled every 10 s, 29.9% of its 100,000
/// series too (29,925, not 100), which q2's query-time scan visits each
/// evaluation. Each 10 s window of the (host, user) counts holds a state
/// for every series. Priced from the measured cost file, full intent
/// planning keeps the (host, user) counts for q2 (102.75/s) and costs less
/// than the on-demand plan (109.76/s); with the formulas alone it keeps
/// none.
#[tokio::test(flavor = "multi_thread")]
async fn drill_cnt_keeps_q2s_state_once_its_hosts_hold_their_share_of_the_series() {
    let (_, inputs) = cost_file(MEASURED_MACHINE);
    let (_, full_report) = planned("drill_cnt", IntentPlanningMode::IntentFull, &inputs).await;
    let (_, on_demand) = planned(
        "drill_cnt",
        IntentPlanningMode::IntentOnDemandHoles,
        &inputs,
    )
    .await;
    let (_, formula_report) = planned(
        "drill_cnt",
        IntentPlanningMode::IntentFull,
        &CostInputs::default(),
    )
    .await;
    let (_, formula_on_demand) = planned(
        "drill_cnt",
        IntentPlanningMode::IntentOnDemandHoles,
        &CostInputs::default(),
    )
    .await;
    assert!(
        keeps_state_for_dependents(&full_report, &on_demand),
        "no state kept for q2"
    );
    let (full, on_demand) = (
        full_report.cost_per_second.unwrap(),
        on_demand.cost_per_second.unwrap(),
    );
    assert!(full < on_demand, "{full} against {on_demand}");
    assert!((full - 102.75).abs() < 0.01, "{full}");
    assert!((on_demand - 109.76).abs() < 0.01, "{on_demand}");
    assert!(
        !keeps_state_for_dependents(&formula_report, &formula_on_demand),
        "the formulas alone keep q2's state"
    );
}
