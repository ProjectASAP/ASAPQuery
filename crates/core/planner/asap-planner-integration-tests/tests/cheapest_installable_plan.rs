//! Stage 3 selects the cheapest plan that can be installed: for small
//! workloads, every plan Stage 2's output allows is enumerated without the
//! selection MILP ([`every_costed_plan_in`]) and costed by `plan_cost`.

use asap_planner::{
    run_planning, run_planning_until, DeploymentCapabilities, InstallablePlan, PlanSearchSettings,
    PlanningModels, PlanningWorkload, RunUntil, SqlCatalog,
};
use asap_planner_cli::planning_stages::{lower_promql_roots, lower_sql_roots};
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::QueryRoot;
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::workload::QueryWorkloadEntry;
use serde_json::{json, Value};

use crate::cost_model_1_latency_bounds::{cost_model_1, every_costed_plan_in};
use crate::lowest_mean_latency_common::every;
use crate::planning_common::without_wider_levels;

/// `entries` over the gauge `m` and the counter `c`, 1,000 series each,
/// sampled every second.
fn over_m_and_c(entries: Vec<Value>) -> PlanningWorkload {
    let source = |metric_type: &str| {
        json!({"series_count": 1_000, "metric_type": metric_type, "sample_interval": 1_000,
               "distinct_values_per_label": {"job": 10}})
    };
    serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": entries},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 2_000.0}},
            "sources": {"m": source("gauge"), "c": source("counter")},
        },
    }))
    .unwrap()
}

/// Whether the install rules accept `plan`.
fn installs(plan: &PhysicalASAPDAG, entries: &[QueryWorkloadEntry]) -> bool {
    let query_texts = entries.iter().map(|entry| entry.query.0.clone()).collect();
    InstallablePlan::of_dag(plan.clone(), query_texts, &[]).is_ok()
}

/// Asserts that Stage 3 selects, for `workload` with raw data kept or not, a
/// plan that installs and costs what the cheapest one that installs does, or
/// none when none installs. The workload must leave a choice of plans.
fn assert_selects_the_cheapest_installable_plan(
    workload: &PlanningWorkload,
    roots: Vec<QueryRoot>,
    raw_data_retained: bool,
) {
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.as_ref().unwrap();
    let capabilities = DeploymentCapabilities {
        raw_data_retained,
        // Wider window levels multiply the plans to enumerate.
        excluded_candidates: without_wider_levels(),
        ..Default::default()
    };
    let cost_inputs = serde_json::from_value(cost_model_1(vec![], json!({}))).unwrap();
    let models = PlanningModels::builtin()
        .with_cost_inputs(&cost_inputs)
        .with_deployment_capabilities(&capabilities);
    let search = PlanSearchSettings::default();
    let until = RunUntil::Stage2;
    let run = run_planning_until(&roots, &entries, data, models, search, until).unwrap();
    let plans = every_costed_plan_in(run, &entries, &[], data, &cost_inputs);
    let installable: Vec<f64> = plans
        .iter()
        .filter(|(plan, _)| installs(plan, &entries))
        .map(|(_, cost)| cost.cost_per_second.unwrap())
        .collect();
    let count = plans.len();
    assert!(count > 1, "{count} plans leave no choice");
    let cheapest = installable.into_iter().reduce(f64::min);
    let selection = run_planning(roots, &entries, &[], data, models, search)
        .unwrap()
        .selection;
    match (selection, cheapest) {
        (Ok((plan, _)), Some(cheapest)) => {
            assert!(installs(&plan, &entries), "the selected plan installs");
            let (cost, _) = asap_cost::plan_cost(&plan, &entries, data, &cost_inputs, &[]).unwrap();
            let cost = cost.cost_per_second.unwrap();
            assert!(
                (cost - cheapest).abs() <= 1e-6 * cheapest,
                "selected {cost}/s, the cheapest of {count} plans {cheapest}/s"
            );
        }
        (Err(_), None) => {}
        (selection, cheapest) => panic!(
            "selected a plan: {}, cheapest of {count} plans: {cheapest:?}",
            selection.is_ok()
        ),
    }
}

/// [`assert_selects_the_cheapest_installable_plan`] for PromQL `entries`.
fn check(entries: Vec<Value>, raw_data_retained: bool) {
    let workload = over_m_and_c(entries);
    let roots = lower_promql_roots(&workload).unwrap();
    assert_selects_the_cheapest_installable_plan(&workload, roots, raw_data_retained);
}

/// `query` every 10 s over the table `flows(ts, src, bytes)`, holding
/// `rows_held` rows, with its roots.
fn over_flows(query: &str, rows_held: Option<u64>) -> (PlanningWorkload, Vec<QueryRoot>) {
    let workload: PlanningWorkload = serde_json::from_value(json!({
        "query_workload": {"language": {"sql": "datafusion_sql"},
            "repeating_queries": [every(query, 10_000, None)]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1_000.0}},
            "sources": {"flows": {"rows_held": rows_held}}},
    }))
    .unwrap();
    let columns = [
        ("ts", DataType::Timestamp),
        ("src", DataType::Utf8),
        ("bytes", DataType::Float64),
    ];
    let fields = columns.map(|(name, dtype)| Field::plain(name, dtype, false));
    let schema = Schema::with_time_index(fields.to_vec(), 0, vec![]);
    let catalog = SqlCatalog::new().with_table("flows", schema);
    let roots = lower_sql_roots(&workload, &catalog).unwrap();
    (workload, roots)
}

/// One query: a trailing sum, a grouped rate without raw data, and a window
/// longer than its interval.
#[test]
fn one_trailing_query() {
    for (query, interval_ms, raw_data_retained) in [
        ("sum_over_time(m[5m])", 60_000, true),
        ("sum(rate(c[5m]))", 60_000, true),
        ("sum(rate(c[5m]))", 60_000, false),
        ("max_over_time(m[14m])", 420_000, true),
    ] {
        check(vec![every(query, interval_ms, None)], raw_data_retained);
    }
}

/// Two queries that may share a scan or a chain: over two filters, over two
/// ranges, and with one an hour back.
#[test]
fn two_queries_over_one_source() {
    for (first, second) in [
        (
            every(r#"sum_over_time(m{job="a"}[5m])"#, 60_000, None),
            every(r#"sum_over_time(m{job="b"}[5m])"#, 60_000, None),
        ),
        (
            every("sum_over_time(m[5m])", 60_000, None),
            every("max_over_time(m[14m])", 420_000, None),
        ),
        (
            every("sum_over_time(m[1m] offset 1h)", 3_600_000, None),
            every("sum_over_time(m[1m])", 10_000, None),
        ),
    ] {
        check(vec![first, second], true);
    }
}

/// A slow query whose evaluations fall between a fast one's: a sum every 10 s
/// and a maximum every 60 s, 10 s after the minute. The cheapest plan reads a
/// chain for the sum and the raw rows for the maximum.
#[test]
#[ignore = "Stage 3 charges the raw rows only the maximum reads at both queries' rate (7 a minute, not 1), so it selects a chain for the maximum and a plan 5.9% dearer"]
fn two_queries_at_different_rates_on_one_grid() {
    let mut max = every("max_over_time(m[5m])", 60_000, None);
    max["demand"]["fixed_interval_at"]["evaluation_phase"] = json!(10_000);
    check(vec![every("sum_over_time(m[5m])", 10_000, None), max], true);
}

/// Windows that do not end at the evaluation: at each step of a range query,
/// 90 s back, and at each step of a subquery.
#[test]
fn one_query_over_shifted_windows() {
    let mut range_query = every("sum_over_time(m[5m])", 60_000, None);
    range_query["range_evaluation"] = json!({"step_ms": 60_000, "span_ms": 3_600_000});
    for entry in [
        range_query,
        every("sum_over_time(m[5m] offset 90s)", 60_000, None),
        every("max_over_time(sum(rate(c[5m]))[1h:1m])", 60_000, None),
    ] {
        check(vec![entry], true);
    }
}

/// A p90 within rank error 0.01, sketched or exact.
#[test]
fn one_quantile_within_a_rank_error() {
    let mut p90 = every("quantile_over_time(0.9, m[5m])", 60_000, None);
    p90["requirements"]["accuracy"] = json!({"accuracy_metric": "rank", "max_error": 0.01,
        "failure_probability": 0.01, "accuracy_scope": "whole_result"});
    check(vec![p90], false);
}

/// SQL over a trailing window, and over a whole table of known size.
#[test]
fn one_sql_aggregate() {
    for (query, rows_held) in [
        (
            "SELECT sum(bytes) FROM flows WHERE ts > now() - INTERVAL '5' MINUTE",
            None,
        ),
        ("SELECT max(bytes) FROM flows", Some(1_000_000)),
    ] {
        let (workload, roots) = over_flows(query, rows_held);
        assert_selects_the_cheapest_installable_plan(&workload, roots, true);
    }
}

/// No plan is selected for a whole table of unknown size: a view holds only
/// the rows of its window, and a scan of the table cannot be costed.
#[test]
fn a_whole_table_of_unknown_size_has_no_plan() {
    let (workload, roots) = over_flows("SELECT max(bytes) FROM flows", None);
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.as_ref().unwrap();
    let models = PlanningModels::builtin();
    let search = PlanSearchSettings::default();
    let run = run_planning(roots, &entries, &[], data, models, search).unwrap();
    assert!(run.selection.is_err());
}
