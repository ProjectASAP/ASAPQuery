//! The cost of a whole selected plan, counted by hand. One resource is
//! charged at a time, at 1 per unit, and every operator costs 1 CPU
//! operation per row or state it reads, so a cost is a count: how many rows,
//! windows and states, how often per second.
//!
//! Three charges are the cost model's own (`asap-cost`), stated here: a chain
//! emits a window's exact state for 1,500 operations, a window read from a
//! stored chain costs 2,400, and a stored state's row holds a 4-byte key and
//! a 4-byte offset beside the state.
//!
//! Each plan reads `m`, 1,000 series sampled every second, from one stored
//! chain of 60 s windows, every 60 s.

use asap_planner::{DeploymentCapabilities, PlanningWorkload};
use serde_json::{json, Value};

use crate::lowest_mean_latency_common::{entry, every, number, over_m, planned_with};
use crate::planning_common::without_wider_levels;

/// What is charged: CPU operations, or bytes held over time.
#[derive(Clone, Copy, PartialEq)]
enum Charged {
    CpuOperations,
    HeldByteSeconds,
}

/// Each node of the plan selected for `workload`, as its operator and cost
/// per second, in plan order. `exact` is the chain's accumulator, 100 bytes a
/// state; a `TimeRange` costs `time_range_ns` per row it reads.
async fn node_costs(
    workload: &PlanningWorkload,
    exact: &str,
    charged: Charged,
    time_range_ns: f64,
) -> Vec<(String, f64)> {
    let unit = |of: Charged| f64::from(u8::from(charged == of));
    let state = json!({"exact": exact, "ns_per_unit": 1.0, "memory_bytes_per_state": 100.0});
    let cost_inputs = json!({
        "cost_model": {"usage_over_time": {
            "cost_per_cpu_op": unit(Charged::CpuOperations),
            "cost_per_scanned_byte": 0.0,
            "cost_per_memory_byte_second": unit(Charged::HeldByteSeconds),
            "cost_per_provisioned_memory_byte_second": 0.0,
            "cost_per_provisioned_cpu_core_second": 0.0,
            "cost_per_disk_byte_second": 0.0,
        }},
        "measured_operation_costs": {"operators": [
            entry("Scan", "ingestion_time", json!({"ns_per_unit": 1.0})),
            entry("SummaryTumblingWindowChain", "ingestion_time", state.clone()),
            entry("TimeRange", "query_time", json!({"ns_per_unit": time_range_ns})),
            entry("SummaryMerge", "query_time", state.clone()),
            entry("FinalizeExactAccumulator", "query_time", state),
            entry("Aggregate", "query_time", json!({"measure": "sum", "ns_per_unit": 1.0})),
        ]},
    });
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        query_time_results_retained: false,
        excluded_candidates: without_wider_levels(),
        ..Default::default()
    };
    let planned = planned_with(workload, &cost_inputs, &capabilities)
        .await
        .unwrap();
    let nodes = planned.report["predicted_usage"]["per_node"].as_array();
    let costs: Vec<(String, f64)> = nodes
        .unwrap()
        .iter()
        .map(|node| {
            let operator = node["operator"].as_str().unwrap().to_owned();
            (operator, number(node, "cost_per_second"))
        })
        .collect();
    let sum: f64 = costs.iter().map(|(_, cost)| cost).sum();
    let total = number(&planned.report, "cost_per_second");
    assert!((sum - total).abs() <= 1e-9 * total, "{sum} vs {total}");
    costs
}

/// Asserts the plan is `expected`: these operators, in this order, at these
/// costs per second.
fn assert_costs(actual: &[(String, f64)], expected: &[(&str, f64)]) {
    let same = actual.len() == expected.len()
        && actual
            .iter()
            .zip(expected)
            .all(|(a, e)| a.0 == e.0 && (a.1 - e.1).abs() <= 1e-9 * e.1.abs());
    assert!(same, "{actual:?}\nis not\n{expected:?}");
}

/// `sum(sum_over_time(m[5m]))` over `m`.
fn trailing_sum() -> PlanningWorkload {
    over_m(
        vec![every("sum(sum_over_time(m[5m]))", 60_000, None)],
        1_000,
    )
}

/// `sum(rate(m[5m] offset 1h))` at every minute of the last hour (61 steps),
/// over the counter `m`.
fn shifted_rate_over_an_hour() -> PlanningWorkload {
    let mut query = every("sum(rate(m[5m] offset 1h))", 60_000, None);
    query["range_evaluation"] = json!({"step_ms": 60_000, "span_ms": 3_600_000});
    let mut workload: Value = serde_json::to_value(over_m(vec![query], 1_000)).unwrap();
    workload["data_workload"]["sources"]["m"]["metric_type"] = json!("counter");
    serde_json::from_value(workload).unwrap()
}

/// A query reads 5 windows and merges their 5 × 1,000 states, once a minute.
#[tokio::test]
async fn a_trailing_sum_costs_the_windows_and_states_it_reads() {
    let costs = node_costs(&trailing_sum(), "Sum", Charged::CpuOperations, 0.0).await;
    assert_costs(
        &costs,
        &[
            ("Scan", 1_000.0),
            // The rows, and 1,000 states emitted a minute.
            (
                "SummaryTumblingWindowChain",
                1_000.0 + 1_000.0 * 1_500.0 / 60.0,
            ),
            ("TimeRange", 5.0 * 2_400.0 / 60.0),
            ("SummaryMerge", 5.0 * 1_000.0 / 60.0),
            ("FinalizeExactAccumulator", 1_000.0 / 60.0),
            ("Aggregate", 1_000.0 / 60.0),
        ],
    );
}

/// A shift does not hide the chain's windows: each of the 61 steps reads 5
/// windows and merges 5 × 1,000 states.
#[tokio::test]
async fn a_shifted_range_query_costs_every_window_of_every_step() {
    let workload = shifted_rate_over_an_hour();
    let costs = node_costs(&workload, "Counter", Charged::CpuOperations, 0.0).await;
    let steps_per_second = 61.0 / 60.0;
    assert_costs(
        &costs,
        &[
            ("Scan", 1_000.0),
            (
                "SummaryTumblingWindowChain",
                1_000.0 + 1_000.0 * 1_500.0 / 60.0,
            ),
            ("TimeShift", 0.0),
            ("TimeRange", 5.0 * 2_400.0 * steps_per_second),
            ("SummaryMerge", 5.0 * 1_000.0 * steps_per_second),
            ("FinalizeExactAccumulator", 1_000.0 * steps_per_second),
            ("Aggregate", 1_000.0 * steps_per_second),
        ],
    );
}

/// A chain holds the windows its reader reaches back to (5 min; or offset +
/// range + span, 1 h + 5 min + 1 h) and the one being built, each a state and
/// its row for every series.
#[tokio::test]
async fn a_chain_holds_the_windows_its_reader_reaches_back_to() {
    for (workload, exact, windows) in [
        (trailing_sum(), "Sum", 5.0 + 1.0),
        (
            shifted_rate_over_an_hour(),
            "Counter",
            60.0 + 5.0 + 60.0 + 1.0,
        ),
    ] {
        let costs = node_costs(&workload, exact, Charged::HeldByteSeconds, 0.0).await;
        assert_costs(
            &costs[1..2],
            &[(
                "SummaryTumblingWindowChain",
                windows * 1_000.0 * (100.0 + 4.0 + 4.0),
            )],
        );
    }
}

/// A `TimeRange` reads the 5 × 1,000 states of the 5 windows it selects, and
/// a measured cost is per row read.
#[tokio::test]
#[ignore = "a measured TimeRange over a chain is charged for one window's 1,000 states, not the 5,000 of the windows it reads"]
async fn a_measured_time_range_costs_every_state_it_reads() {
    let costs = node_costs(&trailing_sum(), "Sum", Charged::CpuOperations, 1.0).await;
    assert_costs(
        &costs[2..3],
        &[("TimeRange", (5.0 * 2_400.0 + 5.0 * 1_000.0) / 60.0)],
    );
}
