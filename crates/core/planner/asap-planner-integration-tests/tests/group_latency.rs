//! Group latency bounds (`QueryWorkload::group_latency_bounds`, a SIL
//! intent's `GROUP (q1, q2) LATENCY <= d`): under cost model 3's
//! `lowest_mean_latency`, the selected plan keeps the sum of the group's
//! query latencies within the bound, checked against a brute-force oracle
//! over every combination of the queries' plans.
//!
//! The instance is A4/A5's (`lowest_mean_latency.rs`): `max_over_time`
//! (q0) and `min_over_time` (q1) over `m`, each answered by a query-time
//! scan or an ingestion-time chain; chains of one refresh group wait for
//! each other, and a scanned `min` costs more per row. q0 runs every 10 s
//! and q1 every 40 s, so the mean latency weighs q0 four times as much.

use asap_planner::DeploymentCapabilities;
use serde_json::{json, Value};

use crate::lowest_mean_latency_common::{
    cluster, cost_inputs, every, max_min_table, over_m, planned, planned_with, Planned,
};

/// The two queries as JSON entries.
fn entries() -> Vec<Value> {
    vec![
        every("max_over_time(m[5m])", 10_000, None),
        every("min_over_time(m[5m])", 40_000, None),
    ]
}

/// The workload with `groups` (JSON) as its group latency bounds.
fn workload(groups: Value) -> Result<asap_planner::PlanningWorkload, String> {
    let mut workload = serde_json::to_value(over_m(entries(), 1000)).unwrap();
    workload["query_workload"]["group_latency_bounds"] = groups;
    serde_json::from_value(workload).map_err(|error| format!("workload does not load: {error}"))
}

/// `lowest_mean_latency`, solved exactly, with the A4 table.
fn settings() -> Value {
    let mut settings = cost_inputs(
        cluster("lowest_mean_latency", None, None, None),
        max_min_table(10_000.0, 2_000.0 * 1_000.0, 3_333.0),
        json!({}),
        json!({}),
    );
    settings["latency_selection"] = json!({"exact_solve": true});
    settings
}

/// The exclusions that force q0 (`Max`) and q1 (`Min`) onto a chain
/// (`true`) or a query-time scan (`false`).
fn forcing(max_on_chain: bool, min_on_chain: bool) -> DeploymentCapabilities {
    let mut excluded = Vec::new();
    for (exact, measure, on_chain) in [("Max", "max", max_on_chain), ("Min", "min", min_on_chain)] {
        if on_chain {
            excluded.push(json!({"aggregate_measure": measure, "timing": "query_time"}));
            excluded.push(json!({"summary_family": {"exact": exact}, "timing": "query_time"}));
        } else {
            excluded.push(json!({"summary_family": {"exact": exact}, "timing": "ingestion_time"}));
        }
    }
    DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    }
}

/// One combination of plans: which query reads a chain, its per-query
/// latencies and weights.
#[derive(Debug, Clone)]
struct Combination {
    on_chain: (bool, bool),
    latency_ms: [f64; 2],
    evaluations_per_second: [f64; 2],
}

impl Combination {
    fn sum_ms(&self) -> f64 {
        self.latency_ms.iter().sum()
    }
    fn mean_ms(&self) -> f64 {
        let weighted: f64 = (0..2)
            .map(|q| self.latency_ms[q] * self.evaluations_per_second[q])
            .sum();
        weighted / self.evaluations_per_second.iter().sum::<f64>()
    }
}

/// The four combinations, each planned with the other plans excluded.
async fn combinations() -> Vec<Combination> {
    let workload = workload(json!([])).unwrap();
    let mut all = Vec::new();
    for on_chain in [(false, false), (false, true), (true, false), (true, true)] {
        let forced = planned_with(&workload, &settings(), &forcing(on_chain.0, on_chain.1))
            .await
            .unwrap_or_else(|error| panic!("{on_chain:?}: {error}"));
        assert_eq!(
            (forced.query_reads_a_view(0), forced.query_reads_a_view(1)),
            on_chain,
            "the exclusions force the combination"
        );
        all.push(Combination {
            on_chain,
            latency_ms: [
                forced.query_ms(0, "latency_ms"),
                forced.query_ms(1, "latency_ms"),
            ],
            evaluations_per_second: [
                forced.query_ms(0, "evaluations_per_second"),
                forced.query_ms(1, "evaluations_per_second"),
            ],
        });
    }
    all
}

/// The oracle: the combination of least mean latency whose latency sum is
/// within `bound_ms`, or `None`.
fn oracle(all: &[Combination], bound_ms: f64) -> Option<&Combination> {
    all.iter()
        .filter(|c| c.sum_ms() <= bound_ms)
        .min_by(|a, b| a.mean_ms().total_cmp(&b.mean_ms()))
}

async fn plan_with_group(bound_ms: f64) -> Result<Planned, String> {
    let workload = workload(json!([{"query_indices": [0, 1], "max_latency_ms": bound_ms}]))?;
    planned(&workload, &settings(), true).await
}

/// G1. For bounds from none to below every combination's sum, the planner
/// selects the oracle's combination, and errors naming the group latency
/// when the oracle has none. The instance makes the bound change the
/// selection: the unconstrained optimum is not the least sum.
#[tokio::test]
async fn g1_group_latency_matches_a_brute_force_oracle() {
    let all = combinations().await;
    let least_sum = all
        .iter()
        .map(Combination::sum_ms)
        .fold(f64::INFINITY, f64::min);
    let unconstrained = oracle(&all, f64::INFINITY).unwrap().clone();
    assert!(
        unconstrained.sum_ms() > least_sum + 1.0,
        "instance: the bound must bind ({all:?})"
    );
    let between = (least_sum + unconstrained.sum_ms()) / 2.0;
    for bound_ms in [
        1e12,
        unconstrained.sum_ms() + 1.0,
        between,
        least_sum + 1.0,
        least_sum - 1.0,
    ] {
        let selected = plan_with_group(bound_ms).await;
        match oracle(&all, bound_ms) {
            Some(expected) => {
                let selected = selected.unwrap_or_else(|error| panic!("bound {bound_ms}: {error}"));
                assert_eq!(
                    (
                        selected.query_reads_a_view(0),
                        selected.query_reads_a_view(1)
                    ),
                    expected.on_chain,
                    "bound {bound_ms} ms: oracle {expected:?}"
                );
                let sum = selected.query_ms(0, "latency_ms") + selected.query_ms(1, "latency_ms");
                assert!(sum <= bound_ms * (1.0 + 1e-6), "sum {sum} over {bound_ms}");
            }
            None => {
                let error = selected.err().expect("no plan within the bound");
                assert!(
                    error.contains("no plan fits the cluster's limits")
                        && error.contains("GroupLatency"),
                    "{error}"
                );
            }
        }
    }
}

/// G2. A group naming a query the workload does not have, an empty group
/// and a negative bound are refused.
#[tokio::test]
async fn g2_bad_group_latency_bounds_are_refused() {
    for groups in [
        json!([{"query_indices": [0, 2], "max_latency_ms": 10.0}]),
        json!([{"query_indices": [], "max_latency_ms": 10.0}]),
        json!([{"query_indices": [0, 1], "max_latency_ms": -1.0}]),
    ] {
        let workload = workload(groups.clone()).expect("the field loads");
        assert!(workload.validate().is_err(), "{groups} must be refused");
    }
}

/// G3. Cost model 1 reads a group's latency bound (its critical path
/// without the deployment's core count): one tighter than any plan's is
/// best effort, marked in the report.
#[tokio::test]
async fn g3_cost_model_1_marks_an_unmeetable_group_bound() {
    let cost_model_1 = cost_inputs(
        crate::lowest_mean_latency_common::usage_over_time(),
        max_min_table(10_000.0, 2_000.0 * 1_000.0, 3_333.0),
        json!({}),
        json!({}),
    );
    let bounded = workload(json!([{"query_indices": [0, 1], "max_latency_ms": 0.001}])).unwrap();
    let selected = planned(&bounded, &cost_model_1, true).await.unwrap();
    let targets = &selected.report["exceeded_latency_targets"];
    assert_eq!(targets[0]["target"], json!({"group": 0}), "{targets}");
}
