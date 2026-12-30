//! A deployment runtime installs and runs the Planner's plan with public
//! APIs only: `asap_planner` to plan, `asap_executor` to execute (issue
//! ProjectASAP/ASAPPlanner#749). The executor links here without its `test-support` feature, so
//! the compiler checks that no internal is used (CI runs
//! `cargo check -p asap-planner --tests --locked` on its own for that).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::time_series;
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::values::Value;
use asap_executor::Batch;
use asap_planner::{
    plan_installable, AbsoluteWindow, CandidateExclusion, CostInputs, DeploymentCapabilities,
    ExecutionTiming, FrontendInput, IngestionRefresh, InstallablePlan, OperatorKind,
    PlanningModels, PlanningWorkload, SelectedPlanReport, UserInput, ViewRetention,
};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};
use asap_types::summary_type::{ExactKind, SummaryFamily};

use time_series::{
    answers, assert_answers_near, labels, query_roots, run, sample, time_series_tables, try_run,
    Answer, RawDataSample,
};

/// Example 4b's evaluation time: the end of the 60-minute window.
const EVALUATION_MS: i64 = 3_600_000;

/// Repeating PromQL `queries`, each every 10 minutes at rank error 0.01 and
/// δ 0.01, over 1,000 ingesting `latency_ms` series sampled every second:
/// ProjectASAP/ASAPPlanner#509 Example 4b when the one query is its p99.
fn workload(queries: &[&str]) -> PlanningWorkload {
    let every_10_minutes: Vec<(&str, u64)> =
        queries.iter().map(|&query| (query, 600_000)).collect();
    workload_every(&every_10_minutes)
}

/// [`workload`] with each query repeating every `interval_ms` of its own, at
/// phase 0.
fn workload_every(queries: &[(&str, u64)]) -> PlanningWorkload {
    let entries: Vec<String> = queries
        .iter()
        .map(|(query, interval_ms)| {
            format!(
                r#"{{"query": {query:?}, "demand": {{"fixed_interval_at": {{"interval": {interval_ms}, "evaluation_phase": 0}}}},
                  "requirements": {{"accuracy": {{"accuracy_metric": "rank", "max_error": 0.01,
                      "failure_probability": 0.01, "accuracy_scope": "whole_result"}},
                      "max_latency_ms": 200.0}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}"#
            )
        })
        .collect();
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 1000.0}}}},
              "sources": {{"latency_ms": {{"series_count": 1000, "sample_interval": 1000}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap()
}

/// The plan for `queries` on a deployment that keeps no raw samples, and
/// Stage 3's report of the selection it made (which the plan file does not
/// carry).
async fn planned_with_report(queries: &[&str]) -> (InstallablePlan, SelectedPlanReport) {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    plan_with_report_for(workload(queries), &capabilities).await
}

/// The one Planner call for `workload` on a deployment with `capabilities`:
/// the selected plan, ready to install, and Stage 3's report.
async fn plan_with_report_for(
    workload: PlanningWorkload,
    capabilities: &DeploymentCapabilities,
) -> (InstallablePlan, SelectedPlanReport) {
    // The deployment's unit costs, from its JSON file: cost model 1.
    let settings: CostInputs = serde_json::from_str(
        r#"{"cost_model": {"usage_over_time": {
              "cost_per_cpu_op": 1e-6, "cost_per_scanned_byte": 1e-7,
              "cost_per_memory_byte_second": 1.25e-7,
              "cost_per_provisioned_memory_byte_second": 1.25e-7,
              "cost_per_provisioned_cpu_core_second": 1000.0,
              "cost_per_disk_byte_second": 0.0}}}"#,
    )
    .unwrap();
    // The models Stages 1-3 read: built-in accuracy, the deployment inputs.
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(capabilities)
        .with_cost_inputs(&settings);
    // The one Planner call: the selected plan, ready to install.
    plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap()
}

/// The plan file carries Stage 3's predicted usage of the selected plan, so
/// a runtime reports it against what it measures without planning again:
/// for Example 4b's tumbling windows maintained at ingestion time, its nodes' costs
/// add up to Stage 3's selection cost and their CPU to the plan's, with
/// one latency per query, each node naming the installed nodes that run it.
#[tokio::test]
async fn the_plan_carries_stage3s_predicted_usage() {
    let (plan, selection) =
        planned_with_report(&["quantile_over_time(0.99, latency_ms[60m])"]).await;
    let views = plan.materialized_views().unwrap();
    assert!(!views.is_empty(), "a tumbling-window-only plan");
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "a tumbling-window-only plan"
    );
    let usage = &selection.predicted_usage;
    let node_costs: f64 = usage
        .per_node
        .iter()
        .map(|node| node.cost_per_second.unwrap())
        .sum();
    let selection_cost = selection.cost_per_second.unwrap();
    assert!(
        (node_costs - selection_cost).abs() <= 1e-9 * selection_cost.abs(),
        "{node_costs} vs {selection_cost}"
    );
    let node_cpu: f64 = usage
        .per_node
        .iter()
        .map(|node| node.cpu_core_seconds_per_second)
        .sum();
    assert_eq!(node_cpu, usage.cpu_core_seconds_per_second);
    assert!(usage.cpu_core_seconds_per_second > 0.0);
    assert!(usage.per_node.iter().any(|node| node.operator
        == OperatorKind::SummaryTumblingWindowChain
        && node.timing == asap_planner::ExecutionTiming::IngestionTime));
    assert_eq!(usage.per_query.len(), 1);
    assert!(usage.peak_memory_bytes > 0);
    // Each prediction names its node of the installed DAG: the chain is
    // one materialized view, and the query's root has its own.
    let installed: BTreeSet<_> = plan.dag.nodes.iter().map(|node| node.id).collect();
    assert!(usage
        .per_node
        .iter()
        .all(|node| installed.contains(&node.node_id)));
    let chain = usage
        .per_node
        .iter()
        .find(|node| node.operator == OperatorKind::SummaryTumblingWindowChain)
        .unwrap();
    assert!(views.iter().any(|view| view.node_id == chain.node_id));
    let root = plan.dag.roots[0];
    assert!(usage.per_node.iter().any(|node| node.node_id == root));
}

/// A query's latency counts what it reads, not the most its operators
/// could: each is costed over the largest input it may read, less an edge
/// share for a smaller one. Example 4b's p99 every minute takes 132.8 ms, so
/// a 140 ms bound keeps its plan; counted without that share, its latency
/// would exceed 140 ms and the bound would force a costlier plan.
#[tokio::test]
async fn a_bound_the_cheapest_plan_meets_keeps_it() {
    let planned_within = |max_latency_ms: f64| async move {
        let mut workload = workload_every(&[("quantile_over_time(0.99, latency_ms[60m])", 60_000)]);
        for entry in workload
            .query_workload
            .repeating_queries
            .iter_mut()
            .flatten()
        {
            entry.requirements.max_latency_ms = Some(max_latency_ms);
        }
        let capabilities = DeploymentCapabilities {
            raw_data_retained: false,
            ..DeploymentCapabilities::default()
        };
        let (_, selection) = plan_with_report_for(workload, &capabilities).await;
        let query_ms = selection.predicted_usage.per_query[0].query_execution_ms;
        (selection.cost_per_second.unwrap(), query_ms)
    };
    let (cost, query_ms) = planned_within(1e6).await;
    assert!(
        (130.0..135.0).contains(&query_ms),
        "instance: {query_ms} ms"
    );
    let (bounded_cost, bounded_ms) = planned_within(140.0).await;
    assert!(
        (bounded_cost - cost).abs() <= 1e-9 * cost,
        "{bounded_cost} {cost}"
    );
    assert!((bounded_ms - query_ms).abs() <= 1e-9 * query_ms);
}

/// Example 4b's p99 every 10 minutes and its p50 every 30 minutes: two
/// evaluation contexts. The chain of windows maintained at ingestion time
/// runs once, whoever reads it, and retains the hour both read back
/// ($h_v$, constraint (R)); each context reads it with query-time nodes of
/// its own.
#[tokio::test]
async fn one_chain_serves_two_evaluation_contexts() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let (plan, _) = plan_with_report_for(
        workload_every(&[
            ("quantile_over_time(0.99, latency_ms[60m])", 600_000),
            ("quantile_over_time(0.5, latency_ms[60m])", 1_800_000),
        ]),
        &capabilities,
    )
    .await;
    let chains: Vec<_> = plan
        .dag
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                node.payload,
                Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
            )
        })
        .collect();
    assert_eq!(chains.len(), 1, "{:#?}", plan.dag.nodes);
    assert_eq!(chains[0].retention_ms, Some(3_600_000));
    let ranges_over_the_chain = plan
        .dag
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                node.payload,
                Operator::NonASAP(NonASAPOp::TimeRange { child, .. }) if child == chains[0].id
            )
        })
        .count();
    assert_eq!(ranges_over_the_chain, 2);
    assert_ne!(plan.dag.roots[0], plan.dag.roots[1]);
}

/// `sum(latency_ms)` reads an instant selector: per series, only the latest
/// sample in its 1 s lookback counts. Series `a` has samples at T-900 ms (1)
/// and T-100 ms (10), series `b` at T-200 ms (100): the sum is 10 + 100.
#[tokio::test]
async fn an_instant_selector_reads_the_latest_sample_per_series() {
    let workload = workload(&["sum(latency_ms)"]);
    let plan = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .unwrap()
    .0;
    let dag = &plan.dag;
    let [retention] = plan
        .raw_data_retention()
        .unwrap()
        .try_into()
        .unwrap_or_else(|r: Vec<_>| {
            panic!("{r:?}");
        });
    assert_eq!(retention.lookback_ms(), Some(1_000));
    let samples = [
        sample("latency_ms", &[("instance", "a")], EVALUATION_MS - 900, 1.0),
        sample(
            "latency_ms",
            &[("instance", "a")],
            EVALUATION_MS - 100,
            10.0,
        ),
        sample(
            "latency_ms",
            &[("instance", "b")],
            EVALUATION_MS - 200,
            100.0,
        ),
    ];
    let query = Scope::Query {
        evaluation_time_ms: EVALUATION_MS,
    };
    let store = time_series_tables(dag, &samples);
    let answered = answers(&run(dag, store, &[], &query_roots(&plan), query)[0]);
    assert_eq!(answered.len(), 1);
    assert_eq!(answered[0].1, 110.0);
}

// ── A ratio of two relative-error quantiles (issue ProjectASAP/ASAPPlanner#852) ────────────────────

// ── Materialized views refreshed from materialized views (issue ProjectASAP/ASAPPlanner#781) ──────────────────

/// The MVP benchmark's p99 query: the per-series p99 of a gauge over 100 s,
/// averaged per (region, service, job), every second, within 0.05 at
/// failure probability 0.3, over 1,000 `data` series sampled every 100 ms,
/// with `data` declared non-negative or not.
fn p99_avg_workload(values_non_negative: bool) -> PlanningWorkload {
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
              "query": "avg by (region, service, job) (quantile_over_time(0.99, data[100s]))",
              "demand": {{"fixed_interval_at": {{"interval": 1000, "evaluation_phase": 0}}}},
              "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.3,
                  "accuracy_scope": "whole_result"}}}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 10000.0}}}},
              "sources": {{"data": {{"series_count": 1000, "metric_type": "gauge",
                  "sample_interval": 100, "column_signs": {{"value": "{sign}"}}}}}}}}}}"#,
        sign = if values_non_negative {
            "non_negative"
        } else {
            "unknown"
        }
    ))
    .unwrap()
}

/// The MVP benchmark's p99 query over an undeclared gauge, which has no
/// valid plan with the built-in model, gets one with
/// `ignore_accuracy_guarantees`.
#[tokio::test]
async fn ignoring_accuracy_guarantees_plans_the_undeclared_p99_query() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let settings = CostInputs::default();
    let (plan, _report) = plan_installable(UserInput::new(
        &p99_avg_workload(false),
        FrontendInput::Promql,
        PlanningModels::builtin()
            .with_deployment_capabilities(&capabilities)
            .with_cost_inputs(&settings)
            .with_ignore_accuracy_guarantees(true),
    ))
    .await
    .expect("a plan is selected");
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw samples read"
    );
}

/// The ASAPQuery workloads' counter top-k query `topk(10, sum by (job)
/// (<f>(data_total[5m])))` for `f` `increase` or `rate`, every minute
/// within 0.05 at failure probability 0.3, over 24 `data_total` counter
/// series sampled every 10 s.
fn counter_topk_workload(function: &str) -> PlanningWorkload {
    let query = format!("topk(10, sum by (job) ({function}(data_total[5m])))");
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
              "query": {query:?},
              "demand": {{"fixed_interval_at": {{"interval": 60000, "evaluation_phase": 0}}}},
              "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.3}}}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 100000.0}}}},
              "sources": {{"data_total": {{"series_count": 10000, "metric_type": "counter",
                  "sample_interval": 100, "distinct_values_per_label": {{"job": 12}}}}}}}}}}"#
    ))
    .unwrap()
}

/// `asap_planner::check_plan_compiles` reports what the Planner's executor
/// refuses: the counter top-k plan with its answer column's type changed
/// from Float64 to Utf8 does not compile, with the executor's reason.
#[tokio::test]
async fn check_plan_compiles_reports_the_executors_error() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let (mut plan, _) = plan_installable(UserInput::new(
        &counter_topk_workload("rate"),
        FrontendInput::Promql,
        PlanningModels::builtin().with_deployment_capabilities(&capabilities),
    ))
    .await
    .unwrap();
    asap_planner::check_plan_compiles(&plan).unwrap();
    let root = plan.dag.roots[0];
    let node = plan
        .dag
        .nodes
        .iter_mut()
        .find(|node| node.id == root)
        .unwrap();
    let answer = node
        .output_schema
        .fields
        .iter_mut()
        .find(|field| field.name == "topk_10")
        .unwrap();
    answer.dtype = asap_executor::planner::ir::schema::FieldDataType::Plain(
        asap_executor::planner::ir::schema::DataType::Utf8,
    );
    let error = asap_planner::check_plan_compiles(&plan).unwrap_err();
    assert!(
        error.starts_with("the executor cannot compile the plan's query run: "),
        "{error}"
    );
}

// ── Classic-histogram `histogram_quantile` (issue ProjectASAP/ASAPPlanner#890) ─────────────────────

// ── PromQL absent() (issue ProjectASAP/ASAPPlanner#895) ─────────────────────────────────────────────

// ── Tumbling-window chains built at query time ───────────────────────────────

/// Repeating PromQL `queries`, each `(query, requirements)` every minute at
/// phase 0, over 1,000 ingesting gauge series `m` sampled every second;
/// `requirements` is the JSON inside the entry's `requirements` object
/// (empty for none).
fn every_minute_workload(queries: &[(&str, &str)]) -> PlanningWorkload {
    let entries: Vec<String> = queries
        .iter()
        .map(|(query, requirements)| {
            format!(
                r#"{{"query": {query:?}, "demand": {{"fixed_interval_at": {{"interval": 60000, "evaluation_phase": 0}}}},
                  "requirements": {{{requirements}}}, "predictability": {{"predictable": {{"known_at": null}}}}}}"#
            )
        })
        .collect();
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 1000.0}}}},
              "sources": {{"m": {{"series_count": 1000, "metric_type": "gauge", "sample_interval": 1000}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap()
}

/// The built-in plan for `queries` ([`every_minute_workload`]), on a
/// deployment that keeps raw data.
async fn plan_every_minute(queries: &[(&str, &str)]) -> InstallablePlan {
    let workload = every_minute_workload(queries);
    let planned = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await;
    assert!(planned.is_ok(), "{:?}", planned.err());
    planned.unwrap().0
}

/// Samples of `m` for four series (instances `a`..`d`, jobs `x` and `y`)
/// every 15 s from 8 minutes before [`EVALUATION_MS`] through it, so some
/// lie exactly on the minute boundaries that tumbling windows end at.
fn m_samples() -> Vec<RawDataSample> {
    let series = [("a", "x"), ("b", "x"), ("c", "y"), ("d", "y")];
    let mut samples = Vec::new();
    for (index, (instance, job)) in series.iter().enumerate() {
        for step in 0..=32i64 {
            let timestamp_ms = EVALUATION_MS - 480_000 + step * 15_000;
            let value = (index as f64 + 1.0) * 10.0 + step as f64;
            samples.push(sample(
                "m",
                &[("instance", instance), ("job", job)],
                timestamp_ms,
                value,
            ));
        }
    }
    samples
}

/// Per `labels(sample)`, the sum of `value(sample)` over the samples in
/// `(T - end_offset_ms - width_ms, T - end_offset_ms]` at `T` =
/// [`EVALUATION_MS`]: the exact answer of a range function over that
/// window.
fn exact_over_window(
    samples: &[RawDataSample],
    end_offset_ms: i64,
    width_ms: i64,
    labels: impl Fn(&RawDataSample) -> BTreeMap<String, String>,
    value: impl Fn(&RawDataSample) -> f64,
) -> Vec<Answer> {
    let end = EVALUATION_MS - end_offset_ms;
    let mut sums = BTreeMap::<BTreeMap<String, String>, f64>::new();
    for sample in samples {
        if end - width_ms < sample.timestamp_ms && sample.timestamp_ms <= end {
            *sums.entry(labels(sample)).or_default() += value(sample);
        }
    }
    sums.into_iter().collect()
}

/// A sample's labels without its metric name, as range functions output.
fn labels_without_name(sample: &RawDataSample) -> BTreeMap<String, String> {
    let mut labels = sample.labels.clone();
    labels.remove("__name__");
    labels
}

/// Each query root's answers of `plan` at [`EVALUATION_MS`] over `samples`,
/// every node run in the query run (no materialized view bound): a
/// tumbling-window chain is built there from the raw samples.
fn query_answers(plan: &InstallablePlan, samples: &[RawDataSample]) -> Vec<Vec<Answer>> {
    let query = Scope::Query {
        evaluation_time_ms: EVALUATION_MS,
    };
    run(
        &plan.dag,
        time_series_tables(&plan.dag, samples),
        &[],
        &query_roots(plan),
        query,
    )
    .iter()
    .map(|batches| answers(batches))
    .collect()
}

/// `sum_over_time(m[5m] offset 1m)` and `sum_over_time(m[5m])`, every
/// minute over `m` at rest (8 minutes of rows held, so no view is kept at
/// ingestion time), may share one tumbling-window chain of `m` built at
/// query time: the plan installs, a query-time `Scan` read through such a
/// chain keeps the 6 minutes its readers read back (5 m + 1 m offset, not
/// one window), and both queries answer the exact sums of their windows.
/// (With `m` arriving, stored windows are cheaper and selected.)
#[tokio::test]
async fn shifted_and_unshifted_sums_over_a_shared_query_time_chain_install_and_answer_exactly() {
    let mut workload = every_minute_workload(&[
        ("sum_over_time(m[5m] offset 1m)", ""),
        ("sum_over_time(m[5m])", ""),
    ]);
    let data = workload.data_workload.as_mut().unwrap();
    data.arrival = asap_types::workload::DataArrival::AtRest;
    data.sources.get_mut("m").unwrap().rows_held = Some(480_000);
    let plan = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .unwrap()
    .0;
    let query_time_chain = plan.dag.nodes.iter().any(|node| {
        matches!(
            node.payload,
            asap_types::ir::Operator::ASAP(
                asap_types::ir::ASAPOp::SummaryTumblingWindowChain { .. }
            )
        ) && node.output_state.timing == asap_planner::ExecutionTiming::QueryTime
    });
    if query_time_chain {
        for node in &plan.dag.nodes {
            if matches!(
                node.payload,
                asap_types::ir::Operator::NonASAP(asap_types::ir::NonASAPOp::Scan { .. })
            ) && node.output_state.timing == asap_planner::ExecutionTiming::QueryTime
            {
                assert!(
                    node.retention_ms.is_some_and(|kept_ms| kept_ms >= 360_000),
                    "scan {} keeps {:?}",
                    node.id,
                    node.retention_ms
                );
            }
        }
    }
    let samples = m_samples();
    let answered = query_answers(&plan, &samples);
    let value = |sample: &RawDataSample| sample.value;
    assert_answers_near(
        &answered[0],
        &exact_over_window(&samples, 60_000, 300_000, labels_without_name, value),
        1e-9,
    );
    assert_answers_near(
        &answered[1],
        &exact_over_window(&samples, 0, 300_000, labels_without_name, value),
        1e-9,
    );
}

/// `sum_over_time(m[2m] @ 3420)` and the same with `offset 1m`, every
/// minute over `m` at rest (8 minutes of rows held): a range under an
/// absolute `@` reads the raw rows of the window ending at the anchor
/// (minus the offset), whatever the evaluation time, so the plan installs
/// and both answer the exact sums of `(3300 s, 3420 s]` and `(3240 s, 3360
/// s]` at an evaluation 3 minutes later.
#[tokio::test]
async fn ranges_under_an_absolute_anchor_read_the_window_ending_there() {
    let mut workload = every_minute_workload(&[
        ("sum_over_time(m[2m] @ 3420)", ""),
        ("sum_over_time(m[2m] @ 3420 offset 1m)", ""),
    ]);
    let data = workload.data_workload.as_mut().unwrap();
    data.arrival = asap_types::workload::DataArrival::AtRest;
    data.sources.get_mut("m").unwrap().rows_held = Some(480_000);
    let plan = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .unwrap()
    .0;
    let samples = m_samples();
    let answered = query_answers(&plan, &samples);
    let value = |sample: &RawDataSample| sample.value;
    assert_answers_near(
        &answered[0],
        &exact_over_window(&samples, 180_000, 120_000, labels_without_name, value),
        1e-9,
    );
    assert_answers_near(
        &answered[1],
        &exact_over_window(&samples, 240_000, 120_000, labels_without_name, value),
        1e-9,
    );
}

/// `sum_over_time(m[2m] @ 3420)` on a deployment that keeps no raw data,
/// alone, summed by job, and beside the trailing `sum_over_time(m[2m])`:
/// each plans. The anchored sum is one state built once, in one ingestion
/// run over `(3300 s, 3420 s]` (`IngestionRefresh::Once`), and kept until
/// the plan is removed; the trailing sum keeps its periodic refresh.
#[tokio::test]
async fn a_range_under_an_absolute_anchor_plans_without_raw_data() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let once = IngestionRefresh::Once(AbsoluteWindow {
        start_ms: 3_300_000,
        end_ms: 3_420_000,
    });
    for queries in [
        vec!["sum_over_time(m[2m] @ 3420)"],
        vec!["sum by (job) (sum_over_time(m[2m] @ 3420))"],
        vec!["sum_over_time(m[2m] @ 3420)", "sum_over_time(m[2m])"],
    ] {
        let entries: Vec<(&str, &str)> = queries.iter().map(|query| (*query, "")).collect();
        let workload = every_minute_workload(&entries);
        let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
        let (plan, _) = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
            .await
            .unwrap_or_else(|error| panic!("{queries:?}: {error}"));
        assert!(plan.raw_data_retention().unwrap().is_empty(), "{queries:?}");
        let groups = plan.ingestion_refresh_groups().unwrap();
        let once_groups: Vec<_> = groups
            .iter()
            .filter(|group| group.refresh == once)
            .collect();
        assert_eq!(once_groups.len(), 1, "{queries:?}: {groups:?}");
        for view in &once_groups[0].views {
            assert_eq!(view.retention(), ViewRetention::UntilPlanRemoved);
        }
    }
}

/// `sum by (job) (sum_over_time(m[2m] @ 3420))` beside the trailing
/// `sum_over_time(m[2m])`, every minute on a deployment that keeps no raw
/// data, answer as installed: the anchored sum from its one state, built
/// in one ingestion run over `(3300 s, 3420 s]`, and the trailing sum from
/// its chain, each equal to the sum of the raw samples of its window.
#[tokio::test]
async fn a_range_under_an_absolute_anchor_answers_from_its_one_state_beside_a_trailing_range() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let workload = every_minute_workload(&[
        ("sum by (job) (sum_over_time(m[2m] @ 3420))", ""),
        ("sum_over_time(m[2m])", ""),
    ]);
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let (plan, _) = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap();
    let samples = m_samples();
    let answered = installed_answers(&plan, &samples);
    let job = |sample: &RawDataSample| labels(&[("job", &sample.labels["job"])]);
    let value = |sample: &RawDataSample| sample.value;
    assert_answers_near(
        &answered[0],
        &exact_over_window(&samples, EVALUATION_MS - 3_420_000, 120_000, job, value),
        1e-9,
    );
    assert_answers_near(
        &answered[1],
        &exact_over_window(&samples, 0, 120_000, labels_without_name, value),
        1e-9,
    );
}

/// `quantile_over_time(0.5, m[2m] @ 3420)` at rank error 0.01 on a
/// deployment that keeps no raw data: the median is read from a sketch
/// built once over `(3300 s, 3420 s]`. Each series `i` has the 8 samples
/// `10 (i + 1) + k`, k = 13..=20, there, whose median (Prometheus
/// interpolates) is `10 (i + 1) + 16.5`; rank error 0.01 of 8 samples
/// allows at most one sample of rank, 1 apart in value. (The exact
/// median kept at ingestion, one value per series, costs less than the
/// sketch once its build is a one-time cost, so it is excluded here.)
#[tokio::test]
async fn a_sketch_under_an_absolute_anchor_answers_within_its_bound_without_raw_data() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        excluded_candidates: vec![CandidateExclusion {
            timing: Some(ExecutionTiming::IngestionTime),
            operator: Some(OperatorKind::Aggregate),
            ..Default::default()
        }],
        ..DeploymentCapabilities::default()
    };
    let workload = every_minute_workload(&[(
        "quantile_over_time(0.5, m[2m] @ 3420)",
        r#""accuracy": {"accuracy_metric": "rank", "max_error": 0.01, "failure_probability": 0.01}"#,
    )]);
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let (plan, _) = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap();
    assert!(plan.dag.nodes.iter().any(|node| matches!(
        node.payload,
        Operator::ASAP(ASAPOp::SummaryAgg { .. })
    ) && node.output_state.timing
        == ExecutionTiming::IngestionTime));
    let answered = installed_answers(&plan, &m_samples()).remove(0);
    let expected: Vec<Answer> = [("a", "x"), ("b", "x"), ("c", "y"), ("d", "y")]
        .iter()
        .enumerate()
        .map(|(i, (instance, job))| {
            (
                labels(&[("instance", instance), ("job", job)]),
                (i as f64 + 1.0) * 10.0 + 16.5,
            )
        })
        .collect();
    assert_answers_near(&answered, &expected, 1.0);
}

/// `sum by (job) (count_over_time(m[1m]))` and `count_over_time(m[1m])`,
/// every minute within absolute error 0.05, may share one tumbling-window
/// chain of `m` built at query time: the plan installs and both queries
/// answer their counts within 0.05.
#[tokio::test]
async fn grouped_and_per_series_counts_over_a_shared_query_time_chain_install_and_answer() {
    let accuracy = r#""accuracy": {"max_error": 0.05, "accuracy_metric": "absolute"}"#;
    let plan = plan_every_minute(&[
        ("sum by (job) (count_over_time(m[1m]))", accuracy),
        ("count_over_time(m[1m])", accuracy),
    ])
    .await;
    let samples = m_samples();
    let answered = query_answers(&plan, &samples);
    let job = |sample: &RawDataSample| {
        BTreeMap::from([("job".to_string(), sample.labels["job"].clone())])
    };
    let one = |_: &RawDataSample| 1.0;
    assert_answers_near(
        &answered[0],
        &exact_over_window(&samples, 0, 60_000, job, one),
        0.05,
    );
    assert_answers_near(
        &answered[1],
        &exact_over_window(&samples, 0, 60_000, labels_without_name, one),
        0.05,
    );
}

// ── Instant selectors without raw samples ───────────────────────────────────

/// `query` every minute, exact, over 1,000 ingesting gauge series `m`
/// sampled every second (so an instant selector looks back 1 s), planned
/// on a deployment with `capabilities`.
async fn plan_instant_query(query: &str, capabilities: &DeploymentCapabilities) -> InstallablePlan {
    let workload = every_minute_workload(&[(query, "")]);
    let models = PlanningModels::builtin().with_deployment_capabilities(capabilities);
    plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap_or_else(|e| panic!("{query} ({capabilities:?}): {e}"))
        .0
}

/// Series `a`..`d` of `m` (jobs `x` and `y`) sampled every 500 ms over the
/// last 10 s before [`EVALUATION_MS`] (T), their values changing every
/// sample; a series `e` whose last sample is 30 s old, past the 1 s
/// lookback `(T - 1 s, T]`; at its edge, a series `f` whose one sample is
/// at T - 1 s (outside it) and a sparse series `g` whose one sample is at
/// T - 999 ms (inside it).
fn instant_samples() -> Vec<RawDataSample> {
    let mut samples = Vec::new();
    for (index, (instance, job)) in [("a", "x"), ("b", "x"), ("c", "y"), ("d", "y")]
        .iter()
        .enumerate()
    {
        for step in 0..=20i64 {
            let value = (index as f64 + 1.0) * 10.0 + (step * (index as i64 + 1) % 7) as f64;
            samples.push(sample(
                "m",
                &[("instance", instance), ("job", job)],
                EVALUATION_MS - 10_000 + step * 500,
                value,
            ));
        }
    }
    samples.push(sample(
        "m",
        &[("instance", "e"), ("job", "x")],
        EVALUATION_MS - 30_000,
        1_000.0,
    ));
    for (instance, timestamp_ms, value) in [
        ("f", EVALUATION_MS - 1_000, 500.0),
        ("g", EVALUATION_MS - 999, 50.0),
    ] {
        samples.push(sample(
            "m",
            &[("instance", instance), ("job", "y")],
            timestamp_ms,
            value,
        ));
    }
    samples
}

/// The aggregations, rankings and arithmetic over an instant selector,
/// and `last_over_time`, plan on a deployment that keeps no raw samples,
/// from views kept at ingestion time (no raw data retention), and answer
/// as the plan that scans the raw samples does (raw samples kept, no `Last`
/// state): each series' latest sample in the 1 s lookback (5 s for
/// `last_over_time`), without the stale series `e`, and at the lookback's
/// edge without `f` and with `g`.
#[tokio::test]
async fn instant_selector_shapes_answer_from_views_without_raw_samples() {
    let samples = instant_samples();
    let without_raw_samples = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let raw_scan = DeploymentCapabilities {
        excluded_candidates: vec![CandidateExclusion {
            summary_family: Some(SummaryFamily::Exact(ExactKind::Last)),
            ..Default::default()
        }],
        ..DeploymentCapabilities::default()
    };
    for query in [
        "sum by (job) (m)",
        "sum without (instance) (m)",
        "avg(m)",
        "min by (job) (m)",
        "max(m)",
        "quantile by (job) (0.5, m)",
        "quantile(0.9, m)",
        "topk(2, m)",
        "topk(10, m)",
        "topk by (job) (1, m)",
        "bottomk(1, m)",
        "max(sum by (job) (m))",
        "quantile(0.5, sum by (job, instance) (m))",
        "sum by (job) (topk by (job) (1, m))",
        "topk(1, sum by (job) (m))",
        "sum(m) + 1",
        "topk(2, m) * 2",
        "sum by (job) (m) / max by (job) (m)",
        // The same state over a range of its own.
        "last_over_time(m[5s])",
    ] {
        let expected = installed_answers(&plan_instant_query(query, &raw_scan).await, &samples);
        let without_raw = plan_instant_query(query, &without_raw_samples).await;
        assert!(
            without_raw.raw_data_retention().unwrap().is_empty(),
            "{query}: no raw samples kept"
        );
        assert!(
            !without_raw.materialized_views().unwrap().is_empty(),
            "{query}: a view kept at ingestion time"
        );
        assert!(!expected[0].is_empty(), "{query}: answers");
        assert!(
            expected[0]
                .iter()
                .all(|(labels, _)| labels.get("instance").map(String::as_str) != Some("e")),
            "{query}: the stale series answers: {expected:?}"
        );
        if query == "topk(10, m)" {
            let instances: Vec<&str> = expected[0]
                .iter()
                .map(|(labels, _)| labels["instance"].as_str())
                .collect();
            assert_eq!(instances, ["a", "b", "c", "d", "g"], "{expected:?}");
        }
        assert_eq!(
            installed_answers(&without_raw, &samples),
            expected,
            "{query}"
        );
    }
}

/// Prometheus' stale marker, the NaN that ends a series.
const STALE_MARKER: f64 = f64::from_bits(0x7ff0_0000_0000_0002);

/// An instant selector served from a latest-sample state ends a series at
/// its stale marker, as the raw-sample plan does (ProjectASAP/ASAPPlanner#1659), and of a stale
/// marker and a value at one time keeps the first (ProjectASAP/ASAPPlanner#1689). Over
/// [`instant_samples`] plus, in the 1 s lookback, series `h` (5 at T -
/// 800 ms, then a stale marker at T - 200 ms: ended), `i` (a stale marker,
/// then 7, both at T - 500 ms: ended) and `j` (7, then a stale marker,
/// both at T - 500 ms: 7). `last_over_time` still skips the stale marker
/// (`h` answers 5).
#[tokio::test]
async fn instant_selector_from_a_latest_sample_state_ends_a_series_at_its_stale_marker() {
    let mut samples = instant_samples();
    for (instance, timestamp_ms, value) in [
        ("h", EVALUATION_MS - 800, 5.0),
        ("h", EVALUATION_MS - 200, STALE_MARKER),
        ("i", EVALUATION_MS - 500, STALE_MARKER),
        ("i", EVALUATION_MS - 500, 7.0),
        ("j", EVALUATION_MS - 500, 7.0),
        ("j", EVALUATION_MS - 500, STALE_MARKER),
    ] {
        samples.push(sample(
            "m",
            &[("instance", instance), ("job", "x")],
            timestamp_ms,
            value,
        ));
    }
    let without_raw_samples = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let raw_scan = DeploymentCapabilities {
        excluded_candidates: [ExactKind::Last, ExactKind::LastOrStaleMarker]
            .map(|kind| CandidateExclusion {
                summary_family: Some(SummaryFamily::Exact(kind)),
                ..Default::default()
            })
            .to_vec(),
        ..DeploymentCapabilities::default()
    };
    let instances = |answers: &[Answer]| -> Vec<String> {
        answers
            .iter()
            .map(|(labels, _)| labels["instance"].clone())
            .collect()
    };
    for query in [
        "sum(m)",
        "count by (job) (m)",
        "topk(20, m)",
        "last_over_time(m[5s])",
    ] {
        let expected = installed_answers(&plan_instant_query(query, &raw_scan).await, &samples);
        let without_raw = plan_instant_query(query, &without_raw_samples).await;
        assert!(
            without_raw.raw_data_retention().unwrap().is_empty(),
            "{query}: no raw samples kept"
        );
        if query == "topk(20, m)" {
            assert_eq!(
                instances(&expected[0]),
                ["a", "b", "c", "d", "g", "j"],
                "{expected:?}"
            );
        }
        if query.starts_with("last_over_time") {
            let h = expected[0]
                .iter()
                .find(|(labels, _)| labels["instance"] == "h");
            assert_eq!(h.map(|(_, value)| *value), Some(5.0), "{expected:?}");
        }
        assert_eq!(
            installed_answers(&without_raw, &samples),
            expected,
            "{query}"
        );
    }
}

/// A PromQL count's values are Int64: the aggregations and rankings over
/// a `count by`, and its arithmetic with a scalar, plan without raw
/// samples and answer as the plan that scans the raw samples does. Over
/// [`instant_samples`], the live series per job are `x` 2 (`a`, `b`) and
/// `y` 3 (`c`, `d`, `g`). (At 5% error the planner picks the same exact
/// view, so only the exact plan is checked.)
#[tokio::test]
async fn aggregations_over_a_count_answer_from_views_without_raw_samples() {
    let samples = instant_samples();
    let without_raw_samples = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let raw_scan = DeploymentCapabilities {
        excluded_candidates: vec![CandidateExclusion {
            summary_family: Some(SummaryFamily::Exact(ExactKind::Last)),
            ..Default::default()
        }],
        ..DeploymentCapabilities::default()
    };
    for query in [
        "quantile by (job) (0.5, count by (job) (sum by (job, instance) (m)))",
        "quantile(0.75, count by (job) (m))",
        "sum(count by (job) (m))",
        "avg(count by (job) (m))",
        "min(count by (job) (m))",
        "max(count by (job) (m))",
        "stddev(count by (job) (m))",
        "topk(1, count by (job) (m))",
        "count by (job) (m) * 2",
    ] {
        let expected = installed_answers(&plan_instant_query(query, &raw_scan).await, &samples);
        let without_raw = plan_instant_query(query, &without_raw_samples).await;
        assert!(
            without_raw.raw_data_retention().unwrap().is_empty(),
            "{query}: no raw samples kept"
        );
        if query.starts_with("quantile by (job)") {
            let per_job: Vec<(&str, f64)> = expected[0]
                .iter()
                .map(|(labels, value)| (labels["job"].as_str(), *value))
                .collect();
            assert_eq!(per_job, [("x", 2.0), ("y", 3.0)]);
        }
        assert!(!expected[0].is_empty(), "{query}: answers");
        assert_eq!(
            installed_answers(&without_raw, &samples),
            expected,
            "{query}"
        );
    }
}

// ── Counter rate and increase, per series and per group ─────────────────────

/// Counter samples arriving at 1,000 rows per second while the queries run.
const COUNTERS_INGESTING: &str = r#"{"ingesting": {"rows_per_second": 1000.0}}"#;
/// Counter samples all stored already: nothing arrives, so no state can be
/// built at ingestion time and every chain is built at query time.
const COUNTERS_AT_REST: &str = r#""at_rest""#;

/// `queries`, each every `interval_ms` within relative error 0.01, over
/// 1,000 `requests_total` counter series sampled every second with data
/// `arrival` ([`COUNTERS_INGESTING`] or [`COUNTERS_AT_REST`]), planned
/// together with the built-in models on a deployment that keeps raw data
/// or not.
async fn plan_counter_queries(
    queries: &[&str],
    interval_ms: u64,
    arrival: &str,
    raw_data_retained: bool,
) -> InstallablePlan {
    let entries: Vec<String> = queries
        .iter()
        .map(|query| {
            format!(
                r#"{{"query": {query:?},
                  "demand": {{"fixed_interval_at": {{"interval": {interval_ms}, "evaluation_phase": 0}}}},
                  "requirements": {{"accuracy": {{"max_error": 0.01}}}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}"#
            )
        })
        .collect();
    let workload: PlanningWorkload = serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {arrival},
              "sources": {{"requests_total": {{"series_count": 1000,
                  "metric_type": "counter", "sample_interval": 1000}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap();
    let capabilities = DeploymentCapabilities {
        raw_data_retained,
        ..DeploymentCapabilities::default()
    };
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap_or_else(|e| panic!("{queries:?} (raw data retained: {raw_data_retained}): {e}"))
        .0
}

/// Four `requests_total` series (instances `a`..`d`, jobs `j1` and `j2`),
/// sampled every 15 s from 8 minutes before [`EVALUATION_MS`] through it:
/// series `i` (0-based) counts `(i + 1) * step` at step 0..=32.
fn counter_samples() -> Vec<RawDataSample> {
    let series = [("a", "j1"), ("b", "j1"), ("c", "j2"), ("d", "j2")];
    let mut samples = Vec::new();
    for (index, (instance, job)) in series.iter().enumerate() {
        for step in 0..=32i64 {
            samples.push(sample(
                "requests_total",
                &[("instance", instance), ("job", job)],
                EVALUATION_MS - 480_000 + step * 15_000,
                (index as f64 + 1.0) * step as f64,
            ));
        }
    }
    samples
}

/// The counter queries over [`counter_samples`] and their answers at T,
/// worked out by hand. Over `[5m]` each series has the 20 samples of steps
/// 13..=32 (T - 285 s .. T), `(i + 1) * 19` apart; the 15 s gap to the
/// window's start is within 1.1 sample intervals, so Prometheus
/// extrapolates the increase to the whole 300 s: `(i + 1) * 20`, and the
/// rate is that over 300 s. Job `j1` is series 0 and 1, `j2` series 2 and
/// 3: increases 20 + 40 = 60 and 60 + 80 = 140, rates 0.2 and 0.4667.
fn counter_queries() -> Vec<(&'static str, Vec<Answer>)> {
    let series = |instance: &str, job: &str| labels(&[("instance", instance), ("job", job)]);
    let job = |job: &str| labels(&[("job", job)]);
    let per_series = |scale: f64| {
        [("a", "j1"), ("b", "j1"), ("c", "j2"), ("d", "j2")]
            .iter()
            .enumerate()
            .map(|(i, (instance, j))| (series(instance, j), (i as f64 + 1.0) * 20.0 * scale))
            .collect()
    };
    let rate = 1.0 / 300.0;
    vec![
        ("increase(requests_total[5m])", per_series(1.0)),
        ("rate(requests_total[5m])", per_series(rate)),
        (
            "sum by (job)(increase(requests_total[5m]))",
            vec![(job("j1"), 60.0), (job("j2"), 140.0)],
        ),
        (
            "sum by (job)(rate(requests_total[5m]))",
            vec![(job("j1"), 60.0 * rate), (job("j2"), 140.0 * rate)],
        ),
        (
            "sum(increase(requests_total[5m]))",
            vec![(BTreeMap::new(), 200.0)],
        ),
        (
            "sum(rate(requests_total[5m]))",
            vec![(BTreeMap::new(), 200.0 * rate)],
        ),
    ]
}

/// Each query root's answers of `plan` at [`EVALUATION_MS`] as a runtime
/// that installed it answers: each materialized view (a tumbling-window
/// chain) is refreshed from `samples` in one ingestion run per tumbling
/// window its retention keeps, ending at T, and stored; the query run at
/// T reads those views (and the raw samples the plan reads at query time).
fn installed_answers(plan: &InstallablePlan, samples: &[RawDataSample]) -> Vec<Vec<Answer>> {
    try_installed_answers(plan, samples, None).unwrap()
}

/// [`installed_answers`] for `samples` in arrival order, each run told the
/// data's declared `max_out_of_order_ms`; the executor's error when a run
/// fails.
fn try_installed_answers(
    plan: &InstallablePlan,
    samples: &[RawDataSample],
    max_out_of_order_ms: Option<u64>,
) -> Result<Vec<Vec<Answer>>, asap_executor::Error> {
    let dag = &plan.dag;
    // A run in `scope`, told the declared bound.
    let context = |scope| {
        let context = RunContext::new(scope, Limits::default()).unwrap();
        match max_out_of_order_ms {
            Some(bound) => context.with_max_out_of_order_ms(bound),
            None => context,
        }
    };
    // The raw samples, then each view's stored windows.
    let mut store = time_series_tables(dag, samples);
    let views = plan.materialized_views().unwrap();
    for view in &views {
        let node = dag.nodes.iter().find(|n| n.id == view.node_id).unwrap();
        // A view refreshed once: one ingestion run over its window.
        if let asap_planner::IngestionRefresh::Once(window) = dag.ingestion_refresh(view.node_id) {
            let ingestion = Scope::Ingestion {
                window_start_ms: window.start_ms,
                window_end_ms: window.end_ms,
            };
            let batches = try_run(
                dag,
                time_series_tables(dag, samples),
                &[],
                &[view.node_id as u64],
                context(ingestion),
            )?
            .remove(0);
            let rows = batches.iter().flat_map(|batch| batch.to_rows()).collect();
            let state = Batch::try_new(Arc::new(node.output_schema.clone()), rows).unwrap();
            store
                .append_materialized_view(view, (window.start_ms, window.end_ms), vec![state])
                .unwrap();
            continue;
        }
        // A chain, or a wider level merged from a narrower one.
        let Some(tumbling_window_width_ms) = node.payload.chain_tumbling_window_width_ms() else {
            panic!("only tumbling-window chains are refreshed here: {node:?}");
        };
        let width_ms = tumbling_window_width_ms as i64;
        let windows = (chain_retention_ms(view) as i64 / width_ms).max(1);
        // The windows oldest first, each built in its own ingestion run.
        for k in (0..windows).rev() {
            let end = EVALUATION_MS - k * width_ms;
            let ingestion = Scope::Ingestion {
                window_start_ms: end - width_ms,
                window_end_ms: end,
            };
            let batches = try_run(
                dag,
                time_series_tables(dag, samples),
                &[],
                &[view.node_id as u64],
                context(ingestion),
            )?
            .remove(0);
            let rows = batches.iter().flat_map(|batch| batch.to_rows()).collect();
            let schema = Arc::new(node.output_schema.clone());
            let window = Batch::try_new(schema, rows).unwrap();
            store
                .append_materialized_view(view, (end - width_ms, end), vec![window])
                .unwrap();
        }
    }
    let query = Scope::Query {
        evaluation_time_ms: EVALUATION_MS,
    };
    Ok(
        try_run(dag, store, &views, &query_roots(plan), context(query))?
            .iter()
            .map(|batches| answers(batches))
            .collect(),
    )
}

/// Each counter query of [`counter_queries`], planned on a deployment that
/// keeps raw data and on one that does not, answered by `answer` over
/// [`counter_samples`]: the queries whose answers differ from the
/// hand-worked ones (relative error 1e-9).
async fn counter_query_mismatches(
    answer: fn(&InstallablePlan, &[RawDataSample]) -> Vec<Vec<Answer>>,
) -> Vec<String> {
    let samples = counter_samples();
    let mut mismatches = Vec::new();
    for raw_data_retained in [true, false] {
        for (query, expected) in counter_queries() {
            let plan =
                plan_counter_queries(&[query], 10_000, COUNTERS_INGESTING, raw_data_retained).await;
            let answered = answer(&plan, &samples).remove(0);
            let matches = answered.len() == expected.len()
                && answered.iter().zip(&expected).all(|(answer, expected)| {
                    answer.0 == expected.0 && (answer.1 - expected.1).abs() <= 1e-9 * expected.1
                });
            if !matches {
                mismatches.push(format!(
                    "{query} (raw data retained: {raw_data_retained}): {answered:?}, \
                     expected {expected:?}"
                ));
            }
        }
    }
    mismatches
}

/// Counter `rate` and `increase`, per series, per job and in total, answer
/// the hand-worked values as installed: each tumbling-window chain built
/// window by window in ingestion runs and read from its materialized view
/// at query time.
#[tokio::test]
async fn counter_rates_and_increases_answer_from_views_built_at_ingestion_time() {
    let mismatches = counter_query_mismatches(installed_answers).await;
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// Counter `rate` and `increase`, per series, per job and in total, answer
/// the hand-worked values when the whole plan runs in the query run from
/// the raw samples, no materialized view bound: a tumbling-window chain
/// placed at ingestion time is then built in the query run, every window
/// its readers read, not only the newest.
#[tokio::test]
async fn counter_rates_and_increases_answer_at_query_time_from_raw_samples() {
    let mismatches = counter_query_mismatches(query_answers).await;
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// Per-series time functions other than `rate` and `increase` install and
/// answer as Prometheus does on a deployment that keeps raw data, with the
/// plan run as installed ([`installed_answers`]). Over `[5m]` series `i`
/// (0-based) of [`counter_samples`] has the 20 samples of steps 13..=32,
/// `i + 1` apart every 15 s: no reset, 19 changes, a slope of
/// `(i + 1) / 15` per second, and a last value of `32 (i + 1)`.
#[tokio::test]
async fn per_series_time_functions_install_and_answer_from_raw_samples() {
    let samples = counter_samples();
    let per_series = |value: fn(f64) -> f64| -> Vec<Answer> {
        [("a", "j1"), ("b", "j1"), ("c", "j2"), ("d", "j2")]
            .iter()
            .enumerate()
            .map(|(i, (instance, job))| {
                (
                    labels(&[("instance", instance), ("job", job)]),
                    value(i as f64 + 1.0),
                )
            })
            .collect()
    };
    let mut mismatches = Vec::new();
    for (query, expected) in [
        // The last two samples: (i + 1) over 15 s.
        ("irate(requests_total[5m])", per_series(|n| n / 15.0)),
        ("idelta(requests_total[5m])", per_series(|n| n)),
        ("changes(requests_total[5m])", per_series(|_| 19.0)),
        ("resets(requests_total[5m])", per_series(|_| 0.0)),
        ("deriv(requests_total[5m])", per_series(|n| n / 15.0)),
        // The fitted line at T plus 60 s of slope: 32 (i + 1) + 4 (i + 1).
        (
            "predict_linear(requests_total[5m], 60)",
            per_series(|n| 36.0 * n),
        ),
        // 19 (i + 1) over 285 s, extrapolated 15 s to the window start, as
        // `increase` (counter_queries).
        ("delta(requests_total[5m])", per_series(|n| 20.0 * n)),
        // Summed by job: j1 holds series 1 and 2, j2 series 3 and 4.
        (
            "sum by (job) (delta(requests_total[5m]))",
            vec![
                (labels(&[("job", "j1")]), 20.0 * 3.0),
                (labels(&[("job", "j2")]), 20.0 * 7.0),
            ],
        ),
    ] {
        let plan = plan_counter_queries(&[query], 10_000, COUNTERS_INGESTING, true).await;
        let answered = installed_answers(&plan, &samples).remove(0);
        let matches = answered.len() == expected.len()
            && answered.iter().zip(&expected).all(|(answer, expected)| {
                answer.0 == expected.0
                    && (answer.1 - expected.1).abs() <= 1e-9 * expected.1.abs().max(1.0)
            });
        if !matches {
            mismatches.push(format!("{query}: {answered:?}, expected {expected:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// `query` over [`counter_samples`] at rest (every sample stored, none
/// arriving), every 10 s within relative error 0.01, on a deployment that
/// keeps raw data: the plan, or the error planning gives.
async fn plan_counter_query_at_rest(query: &str) -> Result<InstallablePlan, String> {
    let workload: PlanningWorkload = serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{"query": {query:?},
              "demand": {{"fixed_interval_at": {{"interval": 10000, "evaluation_phase": 0}}}},
              "requirements": {{"accuracy": {{"max_error": 0.01}}}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": "at_rest",
              "sources": {{"requests_total": {{"series_count": 1000, "rows_held": 132,
                  "metric_type": "counter", "sample_interval": 1000}}}}}}}}"#
    ))
    .unwrap();
    plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .map(|(plan, _)| plan)
    .map_err(|error| error.to_string())
}

/// Counter functions over a range under an absolute `@` read the window
/// ending at the anchor, not at the evaluation time, as Prometheus does.
/// With the anchor at 3420 s, 3 minutes before the evaluation, `[2m]` holds
/// the 8 samples of steps 13..=20 of [`counter_samples`] (T - 285 s ..
/// T - 180 s), `7 (i + 1)` apart over 105 s; the 15 s gap to the window's
/// start is within 1.1 sample intervals, so Prometheus extrapolates the
/// increase to the whole 120 s: `8 (i + 1)`, a rate of `(i + 1) / 15`. The
/// last two samples are `i + 1` apart over 15 s, so `irate` is `(i + 1) /
/// 15` too, and the last sample is `20 (i + 1)`. On the previous head,
/// `rate` and `increase` measured the counter window back from the
/// evaluation time (`rate` answered -0.029 for series `a`).
#[tokio::test]
async fn counter_functions_under_an_absolute_anchor_read_the_window_ending_there() {
    let samples = counter_samples();
    let per_series = |value: fn(f64) -> f64| -> Vec<Answer> {
        [("a", "j1"), ("b", "j1"), ("c", "j2"), ("d", "j2")]
            .iter()
            .enumerate()
            .map(|(i, (instance, job))| {
                (
                    labels(&[("instance", instance), ("job", job)]),
                    value(i as f64 + 1.0),
                )
            })
            .collect()
    };
    let mut mismatches = Vec::new();
    for (query, expected) in [
        (
            "increase(requests_total[2m] @ 3420)",
            per_series(|n| 8.0 * n),
        ),
        ("rate(requests_total[2m] @ 3420)", per_series(|n| n / 15.0)),
        ("irate(requests_total[2m] @ 3420)", per_series(|n| n / 15.0)),
        // `last_over_time` keeps `__name__`, as Prometheus does.
        (
            "last_over_time(requests_total[2m] @ 3420)",
            per_series(|n| 20.0 * n)
                .into_iter()
                .map(|(mut labels, value)| {
                    labels.insert("__name__".into(), "requests_total".into());
                    (labels, value)
                })
                .collect(),
        ),
    ] {
        let plan = match plan_counter_query_at_rest(query).await {
            Ok(plan) => plan,
            Err(error) => {
                mismatches.push(format!("{query}: {error}"));
                continue;
            }
        };
        let answered = query_answers(&plan, &samples).remove(0);
        let matches = answered.len() == expected.len()
            && answered.iter().zip(&expected).all(|(answer, expected)| {
                answer.0 == expected.0
                    && (answer.1 - expected.1).abs() <= 1e-9 * expected.1.abs().max(1.0)
            });
        if !matches {
            mismatches.push(format!("{query}: {answered:?}, expected {expected:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// Counter samples that arrive out of order within the data's declared
/// `max_out_of_order_ms` (20 s) answer as in-order samples do. The
/// deployment keeps no raw samples, so `rate(requests_total[5m])` is
/// answered from rate states built in one-minute ingestion runs. Each
/// series' sample at T - 210 s arrives after its sample at T - 195 s
/// (15 s late, in the run of (T - 240 s, T - 180 s]); the store keeps the
/// samples in arrival order. Every run is told the bound, and the answers
/// are the hand-worked Prometheus rates of [`counter_queries`]. Untold,
/// the run fails, as it did before runs took the bound. A sample 45 s
/// late, behind a sample of its series already applied, fails the
/// ingestion run of its window.
#[tokio::test]
async fn counter_samples_late_within_the_declared_bound_answer_as_in_order() {
    const LATE_ARRIVAL: &str =
        r#"{"ingesting": {"rows_per_second": 1000.0, "max_out_of_order_ms": 20000}}"#;
    let (query, expected) = counter_queries().swap_remove(1);
    assert_eq!(query, "rate(requests_total[5m])");
    let plan = plan_counter_queries(&[query], 60_000, LATE_ARRIVAL, false).await;
    // The rate states are built at ingestion time.
    assert!(plan.dag.nodes.iter().any(|node| {
        node.output_state.timing == ExecutionTiming::IngestionTime
            && matches!(
                node.payload,
                Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
            )
    }));
    // The samples in arrival order: by time, the sample at `late_step`
    // (step 17 is T - 225 s) of each series `late` picks arriving
    // `delay_ms` after its time.
    let arrival = |late_step: i64, late: &dyn Fn(&RawDataSample) -> bool, delay_ms: i64| {
        let mut samples = counter_samples();
        let late_ms = EVALUATION_MS - 480_000 + late_step * 15_000;
        samples.sort_by_key(|sample| {
            let delayed = sample.timestamp_ms == late_ms && late(sample);
            sample.timestamp_ms + if delayed { delay_ms } else { 0 }
        });
        samples
    };
    let within = arrival(18, &|_| true, 15_001);
    assert!(within
        .windows(2)
        .any(|pair| pair[1].timestamp_ms < pair[0].timestamp_ms));
    let answered = try_installed_answers(&plan, &within, Some(20_000))
        .unwrap()
        .remove(0);
    assert_answers_near(&answered, &expected, 1e-9);
    // Untold, the late samples fail the run.
    assert!(try_installed_answers(&plan, &within, None).is_err());

    // Series `a`'s sample at T - 225 s arrives after T - 180 s, when its
    // sample at T - 210 s is applied: refused, failing its window's run.
    let beyond = arrival(17, &|sample| sample.labels["instance"] == "a", 45_001);
    let error = try_installed_answers(&plan, &beyond, Some(20_000)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("not after its group's last applied sample"),
        "{error}"
    );
}

/// `rate(requests_total[5m] offset 1m)` and `rate(requests_total[5m])`,
/// each every minute, planned together with data `arrival`: the plan with
/// its shared tumbling-window chain (1-minute windows) built at `timing`.
async fn plan_shared_rate_chain(arrival: &str, timing: ExecutionTiming) -> InstallablePlan {
    let plan = plan_counter_queries(
        &[
            "rate(requests_total[5m] offset 1m)",
            "rate(requests_total[5m])",
        ],
        60_000,
        arrival,
        true,
    )
    .await;
    assert!(
        plan.dag.nodes.iter().any(|node| matches!(
            node.payload,
            Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
        ) && node.output_state.timing == timing),
        "the plan builds a chain at {timing:?}: {:#?}",
        plan.dag.nodes
    );
    plan
}

/// The answers of [`plan_shared_rate_chain`]'s plan as installed, over
/// [`counter_samples`] (four samples per window): both queries answer the
/// hand-worked rates `(i + 1) * 20 / 300` per series. `(T - 6m, T - 1m]`
/// holds steps 9..=28, 20 samples as `(T - 5m, T]` does.
fn assert_shared_rate_chain_answers(plan: &InstallablePlan) {
    let rates: Vec<f64> = (1..=4).map(|i| i as f64 * 20.0 / 300.0).collect();
    for answered in installed_answers(plan, &counter_samples()) {
        let values: Vec<f64> = answered.iter().map(|(_, value)| *value).collect();
        assert_eq!(values.len(), rates.len(), "{answered:?}");
        for (value, rate) in values.iter().zip(&rates) {
            assert!((value - rate).abs() <= 1e-9 * rate, "{answered:?}");
        }
    }
}

/// With the counter samples at rest nothing arrives, so the two rates'
/// shared tumbling-window chain is built at query time. Installed, the
/// query run builds it from the raw samples, each update at its sample's
/// own time, and both queries answer the hand-worked rates.
#[tokio::test]
async fn counter_rates_over_a_shared_query_time_chain_answer_as_installed() {
    let plan = plan_shared_rate_chain(COUNTERS_AT_REST, ExecutionTiming::QueryTime).await;
    assert_shared_rate_chain_answers(&plan);
}

/// With the counter samples arriving, the two rates' shared
/// tumbling-window chain is cheaper stored: the plan builds it at
/// ingestion time into a materialized view, and both queries, reading the
/// view, answer the same hand-worked rates.
#[tokio::test]
async fn counter_rates_over_a_shared_ingestion_time_chain_answer_as_installed() {
    let plan = plan_shared_rate_chain(COUNTERS_INGESTING, ExecutionTiming::IngestionTime).await;
    assert_shared_rate_chain_answers(&plan);
}

// ── PromQL value operators over a count ─────────────────────────────────────

/// `query` every minute, exact ([`every_minute_workload`]), planned on a
/// deployment with `capabilities`.
async fn plan_with(query: &str, capabilities: &DeploymentCapabilities) -> InstallablePlan {
    let workload = every_minute_workload(&[(query, "")]);
    let models = PlanningModels::builtin().with_deployment_capabilities(capabilities);
    plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .0
}

/// A PromQL count's values are Int64, while a vector binary operator,
/// `label_replace`, a math function and `histogram_quantile` compute on a
/// Float64 sample: each such operator over a `count by` or a `count
/// without` (either side of a binary operator) plans without raw samples,
/// answers the values computed by hand, and answers as the plan that scans
/// the raw samples does. Over [`instant_samples`] the live series per job
/// are `x` 2 (`a`, `b`) and `y` 3 (`c`, `d`, `g`). (At 5% error the
/// planner picks the same exact view, so only the exact plan is checked.)
#[tokio::test]
async fn value_operators_over_a_count_answer_from_views_without_raw_samples() {
    let samples = instant_samples();
    let without_raw_samples = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let raw_scan = DeploymentCapabilities {
        excluded_candidates: vec![CandidateExclusion {
            summary_family: Some(SummaryFamily::Exact(ExactKind::Last)),
            ..Default::default()
        }],
        ..DeploymentCapabilities::default()
    };
    // Each job's sum of its live series' latest samples ([`instant_samples`]).
    let (x_sum, y_sum) = (16.0 + 25.0, 34.0 + 43.0 + 50.0);
    for (query, per_job) in [
        (
            "sum by (job) (m) / count by (job) (m)",
            [x_sum / 2.0, y_sum / 3.0],
        ),
        (
            "count by (job) (m) / sum by (job) (m)",
            [2.0 / x_sum, 3.0 / y_sum],
        ),
        ("count by (job) (m) + count by (job) (m)", [4.0, 6.0]),
        ("sum by (job) (m) and count by (job) (m)", [x_sum, y_sum]),
        (
            r#"label_replace(count by (job) (m), "j", "$1", "job", "(.*)")"#,
            [2.0, 3.0],
        ),
        ("abs(count by (job) (m))", [2.0, 3.0]),
        ("sqrt(count by (job) (m))", [2f64.sqrt(), 3f64.sqrt()]),
        ("timestamp(count by (job) (m))", [3_600.0, 3_600.0]),
        // `without` keeps every label but `instance`: here `job`.
        (
            "count without (instance) (m) / sum without (instance) (m)",
            [2.0 / x_sum, 3.0 / y_sum],
        ),
        (
            "count without (instance) (m) * on (job) group_left sum by (job) (m)",
            [2.0 * x_sum, 3.0 * y_sum],
        ),
        (
            "count without (instance) (m) + count without (instance) (m)",
            [4.0, 6.0],
        ),
        (
            r#"label_replace(count without (instance) (m), "j", "$1", "job", "(.*)")"#,
            [2.0, 3.0],
        ),
    ] {
        let expected = installed_answers(&plan_with(query, &raw_scan).await, &samples);
        let without_raw = plan_with(query, &without_raw_samples).await;
        assert!(
            without_raw.raw_data_retention().unwrap().is_empty(),
            "{query}: no raw samples kept"
        );
        let answered: Vec<(&str, f64)> = expected[0]
            .iter()
            .map(|(labels, value)| (labels["job"].as_str(), *value))
            .collect();
        assert_eq!(answered, [("x", per_job[0]), ("y", per_job[1])], "{query}");
        assert_eq!(
            installed_answers(&without_raw, &samples),
            expected,
            "{query}"
        );
    }
    // No series of `m` has an `le` label, so no bucket answers; the plan
    // installs and runs as the raw-scan one does.
    let query = "histogram_quantile(0.9, count by (le) (m))";
    let expected = installed_answers(&plan_with(query, &raw_scan).await, &samples);
    let without_raw = plan_with(query, &without_raw_samples).await;
    assert_eq!(installed_answers(&without_raw, &samples), expected);
}

// ── Global aggregates over an aggregate's output ─────────────────────────────

/// A PromQL aggregate with no grouping keys over another aggregate's output
/// is still a PromQL aggregate: over an empty vector it answers no sample,
/// as Prometheus does, not the one row (0) a SQL `SELECT count(*)` has over
/// no rows. Every value of `m` lies above 0 and below 1,000 ([`m_samples`]),
/// so `count(sum by (job) (m >= 1000))` counts an empty vector while
/// `count(sum by (job) (m >= 0))` counts the 2 jobs, and
/// `count(count by (x) (m))` counts one group, as no series has `x`.
/// `stddev` and `stdvar` follow the same rule: none over the empty vector,
/// and 0 over that one group. With no sample at all every query is empty.
/// Each query is planned on its own, exactly.
#[tokio::test]
async fn a_global_promql_count_over_an_empty_aggregate_answers_no_sample() {
    // The query's answer values over `samples` (an answer row has no labels).
    let values = |plan: &InstallablePlan, samples: &[RawDataSample]| -> Vec<f64> {
        let query_time = Scope::Query {
            evaluation_time_ms: EVALUATION_MS,
        };
        run(
            &plan.dag,
            time_series_tables(&plan.dag, samples),
            &[],
            &query_roots(plan),
            query_time,
        )
        .concat()
        .iter()
        .flat_map(Batch::to_rows)
        .map(|row| match row.as_slice() {
            [Value::Int64(count)] => *count as f64,
            [Value::Float64(value)] => *value,
            other => panic!("an answer row {other:?}"),
        })
        .collect()
    };
    for (query, with_samples) in [
        ("count(sum by (job) (m >= 1000))", vec![]),
        ("count(count by (x) (m))", vec![1.0]),
        ("count(sum by (job) (m >= 0))", vec![2.0]),
        ("stddev(sum by (job) (m >= 1000))", vec![]),
        ("stdvar(sum by (job) (m >= 1000))", vec![]),
        ("stdvar(count by (x) (m))", vec![0.0]),
    ] {
        let plan = plan_every_minute(&[(query, "")]).await;
        assert_eq!(
            values(&plan, &[]),
            Vec::<f64>::new(),
            "{query} with no sample"
        );
        assert_eq!(values(&plan, &m_samples()), with_samples, "{query}");
    }
}

/// `sum by (job) (rate(requests_total[5m]))` every minute over 1,000
/// counter series sampled every 100 ms, raw data kept, with the arrival
/// left unknown (the default): the plan installs and answers. Four series
/// (jobs `x` and `y`) each grow by 1 every 100 ms, so each series' rate is
/// 10 per second and each job's sum 20.
#[tokio::test]
async fn sum_rate_at_10_hz_with_unknown_arrival_installs_and_answers() {
    let workload: PlanningWorkload = serde_json::from_str(
        r#"{"query_workload": {"language": "promql", "repeating_queries": [
              {"query": "sum by (job) (rate(requests_total[5m]))",
               "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
               "requirements": {}, "predictability": {"predictable": {"known_at": null}}}]},
            "data_workload": {"arrival": "unknown", "sources": {"requests_total": {
              "series_count": 1000, "metric_type": "counter", "sample_interval": 100}}}}"#,
    )
    .unwrap();
    let plan = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .unwrap()
    .0;
    let series = [("a", "x"), ("b", "x"), ("c", "y"), ("d", "y")];
    let mut samples = Vec::new();
    for (instance, job) in series {
        for step in 0..=3_600i64 {
            samples.push(sample(
                "requests_total",
                &[("instance", instance), ("job", job)],
                EVALUATION_MS - 360_000 + step * 100,
                step as f64,
            ));
        }
    }
    let answered = query_answers(&plan, &samples);
    assert_eq!(answered[0].len(), 2, "{answered:?}");
    for (labels, rate) in &answered[0] {
        assert!((rate - 20.0).abs() < 0.01, "{labels:?}: {rate}");
    }
}

/// A deployment that keeps no raw samples computes a repeating `rate` at
/// ingestion time; the arrival declares no `max_out_of_order_ms`, so the
/// samples are taken to arrive in order. The report beside the plan names
/// that assumed fact and that the accuracy target depends on it. Declaring
/// `max_out_of_order_ms` (5 s) removes the fact and leaves the plan as it
/// was; the report then serializes without the empty list, and a report
/// written without the field still reads.
#[tokio::test]
async fn the_report_names_the_data_facts_the_plan_assumed() {
    use asap_types::workload::{AssumedDataFact, DataFactAssumption};
    let workload = |max_out_of_order: &str| -> PlanningWorkload {
        serde_json::from_str(&format!(
            r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
                  "query": "sum(rate(requests_total[1m]))",
                  "demand": {{"fixed_interval_at": {{"interval": 60000, "evaluation_phase": 0}}}},
                  "requirements": {{}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
                "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 1000.0{max_out_of_order}}}}},
                  "sources": {{"requests_total": {{"series_count": 1000, "sample_interval": 1000,
                    "metric_type": "counter"}}}}}}}}"#
        ))
        .unwrap()
    };
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let (plan, report) = plan_with_report_for(workload(""), &capabilities).await;
    let in_order = AssumedDataFact {
        sources: vec!["requests_total".into()],
        assumption: DataFactAssumption::InOrderArrival,
    };
    assert_eq!(report.assumed_data_facts, vec![in_order.clone()]);
    assert!(in_order.accuracy_target_depends_on_it());
    let (declared_plan, declared) =
        plan_with_report_for(workload(r#", "max_out_of_order_ms": 5000"#), &capabilities).await;
    assert!(declared.assumed_data_facts.is_empty());
    assert_eq!(
        declared_plan, plan,
        "the declared bound leaves the plan as it was"
    );
    let declared_json = serde_json::to_value(&declared).unwrap();
    assert!(
        declared_json.get("assumed_data_facts").is_none(),
        "{declared_json}"
    );
    assert_eq!(
        serde_json::from_value::<SelectedPlanReport>(declared_json).unwrap(),
        declared
    );
}

/// A repeating relative-error p99 over non-negative latencies on a
/// deployment that keeps no raw samples is served by a DDSketch, whose
/// `value` declares no `column_magnitudes`: the report names the assumed
/// range, which affects cost only. Declaring the range removes it, and the
/// plan is still a DDSketch.
#[tokio::test]
async fn the_report_names_a_ddsketch_s_assumed_magnitude_range() {
    use asap_types::workload::{AssumedDataFact, DataFactAssumption, ValueMagnitudeRange};
    let workload = |magnitudes: &str| -> PlanningWorkload {
        serde_json::from_str(&format!(
            r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
                  "query": "quantile_over_time(0.99, latency_ms[10m])",
                  "demand": {{"fixed_interval_at": {{"interval": 600000, "evaluation_phase": 0}}}},
                  "requirements": {{"accuracy": {{"accuracy_metric": "relative", "max_error": 0.01}}}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
                "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 1000.0}}}},
                  "sources": {{"latency_ms": {{"series_count": 1000, "sample_interval": 1000,
                    "column_signs": {{"value": "non_negative"}}{magnitudes}}}}}}}}}"#
        ))
        .unwrap()
    };
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let (plan, report) = plan_with_report_for(workload(""), &capabilities).await;
    assert!(
        serde_json::to_string(&plan.dag)
            .unwrap()
            .contains("DDSketch"),
        "a DDSketch plan"
    );
    let assumed = AssumedDataFact {
        sources: vec!["latency_ms".into()],
        assumption: DataFactAssumption::DDSketchValueMagnitudeRange {
            column: Some("value".into()),
            assumed_range: ValueMagnitudeRange {
                min_abs: 1.0,
                max_abs: 1e9,
            },
        },
    };
    assert_eq!(report.assumed_data_facts, vec![assumed.clone()]);
    assert!(!assumed.accuracy_target_depends_on_it());
    let (declared_plan, declared) = plan_with_report_for(
        workload(r#", "column_magnitudes": {"value": {"min_abs": 0.1, "max_abs": 100000.0}}"#),
        &capabilities,
    )
    .await;
    assert!(
        serde_json::to_string(&declared_plan.dag)
            .unwrap()
            .contains("DDSketch"),
        "still a DDSketch plan"
    );
    assert!(declared.assumed_data_facts.is_empty());
}

/// A measurement, not a check: `increase(m[90d])` over `SERIES` counter
/// series (default 1) sampled every 70 s with `DAYS` days of data (default
/// 1), planned every 10 min and every 1 min, with and without wider levels,
/// on a deployment that keeps no raw data. Every view window within the
/// data is built in its own ingestion run and stored; the query run is then
/// timed three times. Run with
/// `cargo test --release -p asap-planner --test planner measure_ninety_day -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "measurement"]
async fn measure_ninety_day_increase_query_runs() {
    let day_ms: i64 = 86_400_000;
    let days: i64 = std::env::var("DAYS").ok().map_or(1, |d| d.parse().unwrap());
    let series: i64 = std::env::var("SERIES")
        .ok()
        .map_or(1, |d| d.parse().unwrap());
    let evaluation_ms = 100 * day_ms;
    let samples: Vec<RawDataSample> = (0..days * day_ms / 70_000)
        .flat_map(|k| {
            (0..series).map(move |s| {
                sample(
                    "m",
                    &[("job", &format!("j{s}"))],
                    evaluation_ms - days * day_ms + 1 + k * 70_000,
                    k as f64,
                )
            })
        })
        .collect();
    let rows_per_second = series as f64 / 70.0;
    let mut first_answer = None;
    for (interval_ms, no_levels) in [
        (600_000u64, false),
        (600_000, true),
        (60_000, false),
        (60_000, true),
    ]
    .into_iter()
    // A 1 min chain over many days is too many ingestion runs to build.
    .filter(|&(interval_ms, _)| days <= 7 || interval_ms == 600_000)
    {
        let workload: PlanningWorkload = serde_json::from_str(&format!(
            r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{"query": "increase(m[90d])",
                  "demand": {{"fixed_interval_at": {{"interval": {interval_ms}, "evaluation_phase": 0}}}},
                  "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.01}}}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
                "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": {rows_per_second}}}}},
                  "sources": {{"m": {{"series_count": {series}, "metric_type": "counter", "sample_interval": 70000}}}}}}}}"#
        ))
        .unwrap();
        let capabilities = DeploymentCapabilities {
            raw_data_retained: false,
            excluded_candidates: match no_levels {
                true => serde_json::from_str(
                    r#"[{"operator": "SummaryMergeWindows"}, {"operator": "TimeRangeCover"}]"#,
                )
                .unwrap(),
                false => vec![],
            },
            ..DeploymentCapabilities::default()
        };
        let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
        let plan = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
            .await
            .unwrap()
            .0;
        let dag = &plan.dag;
        let views = plan.materialized_views().unwrap();
        let mut stored = Vec::new();
        let started = std::time::Instant::now();
        for view in &views {
            let node = dag.nodes.iter().find(|n| n.id == view.node_id).unwrap();
            let width_ms = node.payload.chain_tumbling_window_width_ms().unwrap() as i64;
            // Before the data: one empty span, as a view holds nothing
            // from before its data began.
            if days < 90 {
                stored.push((
                    view.clone(),
                    (evaluation_ms - 90 * day_ms, evaluation_ms - days * day_ms),
                    Batch::try_new(Arc::new(node.output_schema.clone()), vec![]).unwrap(),
                ));
            }
            for k in (0..days * day_ms / width_ms).rev() {
                let end = evaluation_ms - k * width_ms;
                let ingestion = Scope::Ingestion {
                    window_start_ms: end - width_ms,
                    window_end_ms: end,
                };
                let batches = run(
                    dag,
                    time_series_tables(dag, &samples),
                    &[],
                    &[view.node_id as u64],
                    ingestion,
                )
                .remove(0);
                let rows = batches.iter().flat_map(|batch| batch.to_rows()).collect();
                let window = Batch::try_new(Arc::new(node.output_schema.clone()), rows).unwrap();
                stored.push((view.clone(), (end - width_ms, end), window));
            }
        }
        let build_s = started.elapsed().as_secs_f64();
        let widths: Vec<_> = dag
            .nodes
            .iter()
            .filter_map(|n| n.payload.chain_tumbling_window_width_ms())
            .collect();
        let mut times_ms = Vec::new();
        let mut answer = Vec::new();
        for _ in 0..3 {
            let mut store = time_series_tables(dag, &[]);
            for (view, span, window) in &stored {
                store
                    .append_materialized_view(view, *span, vec![window.clone()])
                    .unwrap();
            }
            let query = Scope::Query {
                evaluation_time_ms: evaluation_ms,
            };
            let started = std::time::Instant::now();
            answer = answers(&run(dag, store, &views, &query_roots(&plan), query)[0]);
            times_ms.push(started.elapsed().as_secs_f64() * 1e3);
        }
        // Every plan answers the same.
        assert_eq!(first_answer.get_or_insert_with(|| answer.clone()), &answer);
        println!(
            "interval {interval_ms} no_levels {no_levels}: chain widths {widths:?}, {} windows stored \
             (built in {build_s:.1} s), query run ms {times_ms:.2?}, answers {}",
            stored.len(),
            answer.len()
        );
    }
}

/// Answers of `answered` equal `expected` label set for label set, each
/// value within relative error 1e-12, an infinity exactly.
fn assert_means_near(answered: &[Answer], expected: &[Answer], case: &str) {
    assert_eq!(
        answered.len(),
        expected.len(),
        "{case}: {answered:?} vs {expected:?}"
    );
    for ((labels, value), (expected_labels, expected_value)) in answered.iter().zip(expected) {
        assert_eq!(labels, expected_labels, "{case}");
        let near = match expected_value.is_finite() {
            true => (value - expected_value).abs() <= 1e-12 * expected_value.abs(),
            false => value == expected_value,
        };
        assert!(near, "{case}: {labels:?} {value} vs {expected_value}");
    }
}

/// [`m_samples`] with series `k` (`a`..`d`) keeping every `k + 1`-th
/// sample, so the series have different sample counts in a window.
fn uneven_m_samples() -> Vec<RawDataSample> {
    m_samples()
        .into_iter()
        .filter(|sample| {
            let k = (sample.labels["instance"].as_bytes()[0] - b'a') as i64;
            (sample.timestamp_ms / 15_000) % (k + 1) == 0
        })
        .collect()
}

/// A mean reads one state that keeps its sum and count together, not a sum
/// state and a count state joined by a division: `avg_over_time` and an
/// `avg by` over it plan with no binary operator on a deployment that keeps
/// no raw samples, and answer each mean, from views built at ingestion
/// time. Over [`uneven_m_samples`] the series have different sample
/// counts, so a job's mean of its series' means is not the mean of its
/// samples.
#[tokio::test]
async fn a_mean_over_time_reads_one_sum_and_count_state() {
    let samples = uneven_m_samples();
    let without_raw_samples = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let sums = exact_over_window(&samples, 0, 300_000, labels_without_name, |s| s.value);
    let counts = exact_over_window(&samples, 0, 300_000, labels_without_name, |_| 1.0);
    let per_series: Vec<Answer> = sums
        .into_iter()
        .zip(counts)
        .map(|((labels, sum), (_, count))| (labels, sum / count))
        .collect();
    let mut by_job = BTreeMap::<BTreeMap<String, String>, Vec<f64>>::new();
    for (series, mean) in &per_series {
        by_job
            .entry(labels(&[("job", &series["job"])]))
            .or_default()
            .push(*mean);
    }
    let per_job: Vec<Answer> = by_job
        .into_iter()
        .map(|(labels, means)| (labels, means.iter().sum::<f64>() / means.len() as f64))
        .collect();
    let job = |s: &RawDataSample| labels(&[("job", &s.labels["job"])]);
    let job_sums = exact_over_window(&samples, 0, 300_000, job, |s| s.value);
    let job_counts = exact_over_window(&samples, 0, 300_000, job, |_| 1.0);
    for (((_, mean_of_means), (_, sum)), (_, count)) in per_job.iter().zip(job_sums).zip(job_counts)
    {
        assert!(
            (mean_of_means - sum / count).abs() > 1e-9,
            "a job's mean of means is not its samples' mean"
        );
    }
    for (query, expected) in [
        ("avg_over_time(m[5m])", &per_series),
        ("avg by (job) (avg_over_time(m[5m]))", &per_job),
    ] {
        let plan = plan_with(query, &without_raw_samples).await;
        let binary_operators = plan
            .dag
            .nodes
            .iter()
            .filter(|node| matches!(node.payload, Operator::NonASAP(NonASAPOp::BinaryOp { .. })))
            .count();
        assert_eq!(binary_operators, 0, "{query}: {:#?}", plan.dag.nodes);
        assert_means_near(&installed_answers(&plan, &samples)[0], expected, query);
    }
}

/// A mean over an infinite sample is infinite, and over samples whose sum
/// overflows is their (finite) mean, as Prometheus' running mean answers:
/// from the one sum-and-count state (on a deployment that keeps no raw
/// samples, and by default where raw samples are kept) as from the raw
/// samples (`Aggregate` over a scan, every exact state excluded). Series
/// `a` has a +Inf sample, `b` only 1e308, `c` and `d` finite values.
#[tokio::test]
async fn a_mean_over_an_infinite_or_overflowing_sum_answers_as_the_raw_samples() {
    let samples: Vec<RawDataSample> = m_samples()
        .into_iter()
        .map(|mut sample| {
            let step = (sample.timestamp_ms - (EVALUATION_MS - 480_000)) / 15_000;
            match sample.labels["instance"].as_str() {
                "a" if step == 30 => sample.value = f64::INFINITY,
                "b" => sample.value = 1e308,
                _ => {}
            }
            sample
        })
        .collect();
    let raw_scan = DeploymentCapabilities {
        excluded_candidates: [ExactKind::Avg, ExactKind::Sum, ExactKind::Count]
            .into_iter()
            .map(|kind| CandidateExclusion {
                summary_family: Some(SummaryFamily::Exact(kind)),
                ..Default::default()
            })
            .collect(),
        ..DeploymentCapabilities::default()
    };
    let without_raw_samples = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    for query in [
        "avg_over_time(m[5m])",
        "avg by (job) (avg_over_time(m[5m]))",
    ] {
        let expected = installed_answers(&plan_with(query, &raw_scan).await, &samples).remove(0);
        let by_instance = |instance: &str| {
            expected
                .iter()
                .find(|(labels, _)| labels.get("instance").map(String::as_str) == Some(instance))
                .map(|(_, value)| *value)
        };
        if query.starts_with("avg_over_time") {
            assert_eq!(by_instance("a"), Some(f64::INFINITY));
            assert!(by_instance("b").is_some_and(|mean| mean.is_finite() && mean > 9e307));
        }
        for (deployment, capabilities) in [
            ("no raw samples", &without_raw_samples),
            ("raw samples kept", &DeploymentCapabilities::default()),
        ] {
            let plan = plan_with(query, capabilities).await;
            assert_means_near(
                &installed_answers(&plan, &samples)[0],
                &expected,
                &format!("{query}, {deployment}"),
            );
        }
    }
}

/// A tumbling-window chain view's retention: how far back from the newest
/// evaluation its windows are kept (a chain is never refreshed once).
fn chain_retention_ms(view: &asap_planner::MaterializedView) -> u64 {
    match view.retention() {
        asap_planner::ViewRetention::BackFromNewestEvaluationMs(ms) => ms,
        asap_planner::ViewRetention::UntilPlanRemoved => {
            panic!("a chain is refreshed periodically")
        }
    }
}

/// `sum by (job) (sum_over_time(m[2m] @ 3420))` every minute on a
/// deployment that keeps no raw data: its state is built once, in one
/// ingestion run over `(3300 s, 3420 s]` (`IngestionRefresh::Once`). Its
/// ingestion-time nodes use, per second, their one build's CPU spread over
/// the plan's lifetime (`CostInputs::plan_lifetime_seconds`, one day by
/// default), and the view keeps its one output, not also one being built,
/// except in its peak memory, which its one build reaches. The build is
/// reported per node. (Costed as a periodic view of 120 s, the scan, range
/// and sum used 62.8 us of CPU per second, the view kept 80,000 bytes on
/// average for its 40,000-byte output, and the plan cost 0.1145 per
/// second.)
#[tokio::test]
async fn a_view_refreshed_once_spreads_its_build_over_the_plan_lifetime_and_keeps_one_output() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let workload = every_minute_workload(&[("sum by (job) (sum_over_time(m[2m] @ 3420))", "")]);
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let (plan, report) = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap();
    let views = plan.materialized_views().unwrap();
    assert_eq!(views.len(), 1, "{views:?}");
    assert!(matches!(
        plan.dag.ingestion_refresh(views[0].node_id),
        IngestionRefresh::Once(_)
    ));
    let per_node = &report.predicted_usage.per_node;
    assert!(
        per_node
            .iter()
            .all(|node| node.timing == ExecutionTiming::IngestionTime),
        "{per_node:?}"
    );
    // Each node's CPU per second is its one build's over one day.
    let plan_lifetime_seconds = CostInputs::default().plan_lifetime_seconds;
    assert_eq!(plan_lifetime_seconds, 86_400.0);
    for node in per_node {
        let spread = node.one_time_build_cpu_ms / 1_000.0 / plan_lifetime_seconds;
        assert!(
            (node.cpu_core_seconds_per_second - spread).abs() <= 1e-9 * spread.max(1e-12),
            "{node:?}"
        );
        assert_eq!(
            node.ingest_cpu_core_seconds_per_second, node.cpu_core_seconds_per_second,
            "{node:?}"
        );
    }
    let view = per_node
        .iter()
        .find(|node| node.node_id == views[0].node_id)
        .unwrap();
    // The one build: the scan's and the view's work over the run's 120 s.
    for built in [OperatorKind::Scan, view.operator] {
        assert!(
            per_node
                .iter()
                .any(|node| node.operator == built && node.one_time_build_cpu_ms > 0.0),
            "{built:?}: {per_node:?}"
        );
    }
    assert!(view.bytes_per_window > 0);
    // On average one output, and the output being built only while the
    // build runs (a few ms a day).
    let average_beyond_output = view.average_memory_bytes - view.bytes_per_window as f64;
    assert!((0.0..1.0).contains(&average_beyond_output), "{view:?}");
    // Its one build still holds the output being built beside the one it
    // keeps, so its peak memory does too.
    assert_eq!(
        view.peak_memory_bytes,
        2 * view.bytes_per_window,
        "{view:?}"
    );
    // The plan's cost per second: that output's memory at the illustrative
    // 1.25e-7 per byte-second (0.005), and the build spread over one day
    // (about 0.007), a tenth of the periodic view's 0.1145.
    let cost = report.cost_per_second.unwrap();
    let nodes_cost: f64 = per_node
        .iter()
        .filter_map(|node| node.cost_per_second)
        .sum();
    assert!((cost - nodes_cost).abs() <= 1e-12, "{cost} != {nodes_cost}");
    let memory_cost = view.average_memory_bytes * 1.25e-7;
    assert!(cost > memory_cost && cost < 0.02, "{cost} vs {memory_cost}");
}

/// `quantile_over_time(0.5, m[7d] @ 1800000000)` at rank error 0.01 over
/// 1,000 series sampled every second, on a deployment that keeps no raw
/// data: the median is built once over its 7-day window. The exact
/// median keeps every sample of that window while it builds (about 1,500
/// CPU s and 4.8 GB at its peak), a KLL sketch far less; the cost per
/// second counts the build spread over the plan's lifetime
/// (`CostInputs::plan_lifetime_seconds`), so at the default of one day the
/// sketch is selected, and over a lifetime long enough to make the build
/// negligible the exact median, whose one kept value per series is the
/// cheapest to keep.
#[tokio::test]
async fn a_once_built_median_over_7_days_is_a_sketch_unless_the_plan_lives_very_long() {
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let workload = every_minute_workload(&[(
        "quantile_over_time(0.5, m[7d] @ 1800000000)",
        r#""accuracy": {"accuracy_metric": "rank", "max_error": 0.01, "failure_probability": 0.01}"#,
    )]);
    let selects_sketch = |plan_lifetime_seconds: f64| {
        let capabilities = capabilities.clone();
        let workload = workload.clone();
        async move {
            let cost_inputs = CostInputs {
                plan_lifetime_seconds,
                ..CostInputs::default()
            };
            let models = PlanningModels::builtin()
                .with_deployment_capabilities(&capabilities)
                .with_cost_inputs(&cost_inputs);
            let (plan, report) =
                plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
                    .await
                    .unwrap();
            let build_cpu_ms: f64 = report
                .predicted_usage
                .per_node
                .iter()
                .map(|node| node.one_time_build_cpu_ms)
                .sum();
            eprintln!(
                "lifetime {plan_lifetime_seconds} s: cost {:?}/s, one-time build {build_cpu_ms:.0} CPU ms",
                report.cost_per_second
            );
            assert!(build_cpu_ms > 0.0, "{report:?}");
            plan.dag
                .nodes
                .iter()
                .any(|node| matches!(node.payload, Operator::ASAP(ASAPOp::SummaryAgg { .. })))
        }
    };
    assert!(selects_sketch(86_400.0).await, "one day: the sketch");
    assert!(
        !selects_sketch(1e12).await,
        "a lifetime of 10^12 s: the exact median"
    );
}

// ── Binary operators and counters built in one-time ingestion runs ──────────

/// The answers at [`EVALUATION_MS`] of each `(query, answer)` whose aggregate
/// over a binary operator is kept from one ingestion run: `query`, every
/// minute over ingesting counters on a deployment that keeps no raw data, is
/// planned, installed and run over [`counter_samples`] and
/// an `errors_total` counting `2 * step` for instance `a` only. Lists each
/// query that does not plan its `BinaryOp` at ingestion time, does not run,
/// or does not answer the one value `answer`.
async fn one_time_binary_mismatches(queries: &[(&str, f64)]) -> Vec<String> {
    let mut samples = counter_samples();
    samples.extend((0..=32i64).map(|step| {
        sample(
            "errors_total",
            &[("instance", "a"), ("job", "j1")],
            EVALUATION_MS - 480_000 + step * 15_000,
            2.0 * step as f64,
        )
    }));
    let capabilities = DeploymentCapabilities {
        raw_data_retained: false,
        // Stage 3 estimates different input rows for a query-time and an
        // ingestion-time state over one `@` range, which a debug assertion
        // refuses. No plan here selects the query-time state.
        excluded_candidates: vec![CandidateExclusion {
            timing: Some(ExecutionTiming::QueryTime),
            operator: Some(OperatorKind::SummaryAgg),
            ..Default::default()
        }],
        ..DeploymentCapabilities::default()
    };
    let mut mismatches = Vec::new();
    for (query, expected) in queries {
        let mut workload = every_minute_workload(&[(query, "")]);
        let data = workload.data_workload.as_mut().unwrap();
        let mut counter = data.sources.remove("m").unwrap();
        counter.metric_type = Some(asap_types::workload::PrometheusMetricType::Counter);
        for metric in ["requests_total", "errors_total"] {
            if query.contains(metric) {
                data.sources.insert(metric.into(), counter.clone());
            }
        }
        let planned = plan_installable(UserInput::new(
            &workload,
            FrontendInput::Promql,
            PlanningModels::builtin().with_deployment_capabilities(&capabilities),
        ))
        .await;
        let plan = match planned {
            Ok((plan, _)) => plan,
            Err(error) => {
                mismatches.push(format!("{query}: {error}"));
                continue;
            }
        };
        if !plan.dag.nodes.iter().any(|node| {
            matches!(node.payload, Operator::NonASAP(NonASAPOp::BinaryOp { .. }))
                && node.output_state.timing == ExecutionTiming::IngestionTime
        }) {
            mismatches.push(format!("{query}: no ingestion-time BinaryOp"));
            continue;
        }
        match try_installed_answers(&plan, &samples, None) {
            Ok(answered) => match answered[0].as_slice() {
                [(labels, value)] if labels.is_empty() && (value - expected).abs() <= 1e-9 => {}
                other => mismatches.push(format!("{query}: {other:?}, expected {expected}")),
            },
            Err(error) => mismatches.push(format!("{query}: {error}")),
        }
    }
    mismatches
}

/// An ingestion run matches the two sides of a binary operator as a query
/// run does. Over `(3120 s, 3420 s]` the four series of [`counter_samples`]
/// increase by 20 and 40 (job `j1`) and by 60 and 80 (`j2`), over the last
/// minute by 4, 8, 12 and 16; `errors_total`, of the first series only, by
/// 40 in 5 minutes.
/// - Many-to-one: each series over its job's largest is 1/2, 1, 3/4 and 1,
///   median 7/8. Its last minute over its job's largest 5 minutes is 1/10,
///   1/5, 3/20 and 1/5, largest 1/5.
/// - One-to-one: only the first series has errors, 40 / 20 = 2; the others
///   have no result.
/// - A comparison keeps the samples it holds for: 40 and 80 exceed their
///   job's average (30 and 70), and the least is 40.
#[tokio::test]
async fn an_ingestion_run_matches_binary_operands_as_a_query_run_does() {
    let mismatches = one_time_binary_mismatches(&[
        (
            "quantile(0.5, increase(requests_total[5m] @ 3420) \
             / on(job) group_left max by (job) (increase(requests_total[5m] @ 3420)))",
            0.875,
        ),
        (
            "max(increase(requests_total[1m] @ 3420) \
             / on(job) group_left max by (job) (increase(requests_total[5m] @ 3420)))",
            0.2,
        ),
        (
            "max(increase(errors_total[5m] @ 3420) / increase(requests_total[5m] @ 3420))",
            2.0,
        ),
        (
            "min(increase(requests_total[5m] @ 3420) \
             > on(job) group_left avg by (job) (increase(requests_total[5m] @ 3420)))",
            40.0,
        ),
    ])
    .await;
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}
