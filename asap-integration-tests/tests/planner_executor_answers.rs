//! The data plane answers what the Planner's executor answers, for the
//! plans the Planner selects without raw samples: DDSketch panes over zero
//! and signed samples (interpolated quantiles), top-k answers that keep the
//! chosen series' labels, counter top-k planned with accuracy guarantees
//! ignored, queries planned jointly over one shared stored state, instant
//! selectors read from per-series latest-sample states, aggregations and
//! arithmetic over counts, NaN samples, distinct counts read from HLL, and a
//! ratio of quantiles over a gauge declared non-negative.
//!
//! Each test plans with the backend's control plane, installs the plan with
//! `--no-forward` (every answer computed from the plan), writes the samples
//! by Remote Write, closes the panes with the event-time barrier, and
//! checks the answers against the exact ones, as the Planner's own runtime
//! tests do.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_executor::planner::ir::{ASAPOp, Operator};
use asap_executor::planner::summary_type::SketchParams;
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use asap_planner::{InstallablePlan, MeasuredSketchAccuracy, PlanningWorkload};
use asap_query_engine::EXECUTION_HEADER;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

/// The evaluation time of every test.
const EVALUATION_MS: i64 = 3_600_000;

/// Labels including `__name__`.
type Labels = BTreeMap<String, String>;

/// One raw sample: its series' labels, its time and value.
struct Point {
    labels: Labels,
    timestamp_ms: i64,
    value: f64,
}

/// The selected plan of `workload` for a deployment that keeps no raw
/// samples, with accuracy guarantees ignored or not.
fn plan_without_raw_samples(
    workload: &PlanningWorkload,
    ignore_accuracy_guarantees: bool,
) -> InstallablePlan {
    let mut inputs = common::inputs(false);
    inputs.ignore_accuracy_guarantees = ignore_accuracy_guarantees;
    plan_workload(workload, &inputs)
        .unwrap_or_else(|e| panic!("{e}"))
        .0
}

/// A data plane running `plan` with `--no-forward`, its windows refreshed
/// from `points` written by Remote Write, one request per second, and
/// closed by the barrier at `EVALUATION_MS`.
async fn run(plan: &InstallablePlan, points: &[Point]) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        no_forward: true,
        ..EngineOptions::default()
    };
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(plan).unwrap(),
            // Never asked: nothing is forwarded and no raw sample is read.
            "http://127.0.0.1:1".into(),
            options,
        )
        .unwrap(),
    );
    let app = router(state.clone());
    write_points(&app, &state, points).await;
    common::barrier(&app, EVALUATION_MS).await;
    (app, state)
}

/// Writes `points` by Remote Write, one request per second of event time, in
/// time order, as a paced feeder sends them (a window longer than a second
/// takes its samples over several requests), and waits until they are
/// ingested.
async fn write_points(app: &Router, state: &DataPlane, points: &[Point]) {
    let mut by_second: BTreeMap<i64, BTreeMap<&Labels, Vec<Sample>>> = BTreeMap::new();
    for point in points {
        by_second
            .entry(point.timestamp_ms.div_euclid(1000))
            .or_default()
            .entry(&point.labels)
            .or_default()
            .push(Sample {
                timestamp: point.timestamp_ms,
                value: point.value,
            });
    }
    for by_series in by_second.into_values() {
        let timeseries = by_series
            .into_iter()
            .map(|(labels, mut samples)| {
                samples.sort_by_key(|s| s.timestamp);
                TimeSeries {
                    labels: labels
                        .iter()
                        .map(|(name, value)| Label {
                            name: name.clone(),
                            value: value.clone(),
                        })
                        .collect(),
                    samples,
                }
            })
            .collect();
        common::remote_write(app, timeseries).await;
    }
    for _ in 0..1000 {
        if state.engine.queued_samples() == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// The answer of `query` at `EVALUATION_MS`: each result series' labels and
/// value, sorted by labels. Panics unless the plan answered it.
async fn answer(app: &Router, query: &str) -> Vec<(Labels, f64)> {
    let uri = format!(
        "/api/v1/query?{}",
        form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", &(EVALUATION_MS as f64 / 1000.0).to_string())
            .finish()
    );
    let response = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let execution = response
        .headers()
        .get(EXECUTION_HEADER)
        .map(|v| v.to_str().unwrap().to_string());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, StatusCode::OK, "{query}: {body}");
    assert_eq!(execution.as_deref(), Some("plan"), "{query}: {body}");
    let mut rows: Vec<(Labels, f64)> = body["data"]["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|series| {
            let labels = series["metric"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                .collect();
            let value = series["value"][1].as_str().unwrap().parse().unwrap();
            (labels, value)
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// The MVP benchmark's p99 query with `outer` over the per-series p99s of a
/// gauge over 100 s, per (region, service, job), every second, within 0.05
/// at failure probability 0.3, over 1,000 `data` series sampled every
/// 100 ms, declared non-negative or not.
fn p99_workload(outer: &str, values_non_negative: bool) -> PlanningWorkload {
    quantile_workload(outer, 0.99, values_non_negative)
}

/// [`p99_workload`] with the quantile `q`.
fn quantile_workload(outer: &str, q: f64, values_non_negative: bool) -> PlanningWorkload {
    let sign = if values_non_negative {
        "non_negative"
    } else {
        "unknown"
    };
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
              "query": "{outer} by (region, service, job) (quantile_over_time({q}, data[100s]))",
              "demand": {{"fixed_interval_at": {{"interval": 1000, "evaluation_phase": 0}}}},
              "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.3,
                  "accuracy_scope": "whole_result"}}}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 10000.0}}}},
              "sources": {{"data": {{"series_count": 1000, "metric_type": "gauge",
                  "sample_interval": 100, "column_signs": {{"value": "{sign}"}}}}}}}}}}"#
    ))
    .unwrap()
}

/// Each (region, service, job) group's per-series windows
/// `(EVALUATION_MS - 100 s, EVALUATION_MS]`.
type Windows = BTreeMap<(String, String, String), Vec<Vec<f64>>>;

/// `data` samples of series `0..series`, `value(series, step)` every
/// `interval_ms` over the `steps` steps ending just before `EVALUATION_MS`,
/// two series per (region, service, job) group; and each group's windows.
fn data_samples(
    series: usize,
    steps: i64,
    interval_ms: i64,
    value: impl Fn(usize, i64) -> f64,
) -> (Vec<Point>, Windows) {
    let mut points = Vec::new();
    let mut windows: Windows = BTreeMap::new();
    for s in 0..series {
        let (region, service, job) = (format!("r{}", s % 2), format!("s{}", s / 4), "j".into());
        let series_labels = labels(&[
            ("__name__", "data"),
            ("region", &region),
            ("service", &service),
            ("job", "j"),
            ("instance", &format!("i{s}")),
        ]);
        let mut window = Vec::new();
        for step in 0..steps {
            let timestamp_ms = EVALUATION_MS - steps * interval_ms + 50 + step * interval_ms;
            let v = value(s, step);
            points.push(Point {
                labels: series_labels.clone(),
                timestamp_ms,
                value: v,
            });
            if timestamp_ms > EVALUATION_MS - 100_000 {
                window.push(v);
            }
        }
        windows
            .entry((region, service, job))
            .or_default()
            .push(window);
    }
    (points, windows)
}

/// PromQL's `quantile_over_time(q, ...)` of `window`: linear interpolation
/// at rank `q × (n − 1)`, NaN ranked below every number as Prometheus
/// sorts it (`f64::total_cmp` alone ranks a positive NaN above them).
fn interpolated_quantile(q: f64, window: &[f64]) -> f64 {
    let mut sorted = window.to_vec();
    sorted.sort_by(|a, b| b.is_nan().cmp(&a.is_nan()).then(a.total_cmp(b)));
    let rank = q * (sorted.len() - 1) as f64;
    let (low, high) = (rank.floor() as usize, rank.ceil() as usize);
    sorted[low] + (sorted[high] - sorted[low]) * (rank - low as f64)
}

/// The relative error α of the plan's DDSketch, the largest when several.
fn ddsketch_alpha(plan: &InstallablePlan) -> f64 {
    plan.dag
        .nodes
        .iter()
        .filter_map(|node| match node.parameters {
            Some(asap_planner::SketchParams::DDSketch { alpha }) => Some(alpha),
            _ => None,
        })
        .fold(0.0, f64::max)
}

/// Every group's answer is within the relative error `alpha` of `combine`
/// of its series' exact p99s.
fn assert_p99s_within_alpha(
    answers: &[(Labels, f64)],
    windows: &Windows,
    alpha: f64,
    combine: impl Fn(&[f64]) -> f64,
) {
    assert_eq!(answers.len(), windows.len(), "{answers:?}");
    for (labels, value) in answers {
        let key = (
            labels["region"].clone(),
            labels["service"].clone(),
            labels["job"].clone(),
        );
        let p99s: Vec<f64> = windows[&key]
            .iter()
            .map(|window| interpolated_quantile(0.99, window))
            .collect();
        let exact = combine(&p99s);
        assert!(
            (value - exact).abs() <= alpha * exact.abs(),
            "{labels:?}: {value} vs exact {exact}"
        );
    }
}

fn average(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// A non-negative gauge that reports exactly 0 is summarized by the
/// selected DDSketch panes (zero has its own bucket): each series' window
/// holds a third zeros, and every group's average of p99s is within 0.05 of
/// the exact average of PromQL's interpolated p99s.
#[tokio::test]
async fn ddsketch_windows_over_a_gauge_reporting_zero_answer_within_alpha() {
    let query = "avg by (region, service, job) (quantile_over_time(0.99, data[100s]))";
    let plan = plan_without_raw_samples(&p99_workload("avg", true), false);
    assert!(
        !plan.materialized_views().unwrap().is_empty(),
        "tumbling windows kept at ingestion"
    );
    let (points, windows) = data_samples(8, 1_100, 100, |s, step| {
        (s + 1) as f64 * [0.0, 3.0, 5.0][(step % 3) as usize]
    });
    let (app, _) = run(&plan, &points).await;
    assert_p99s_within_alpha(&answer(&app, query).await, &windows, 0.05, average);
}

/// Signed samples (negative, zero and positive) are summarized by the
/// selected DDSketch windows through their negative store and zero bucket:
/// the `max` of the per-series p99s is within 0.05 of the exact value,
/// including groups whose samples are all negative. A gauge of unknown
/// sign has no plan with an accuracy guarantee without raw samples, so it
/// is planned with accuracy guarantees ignored.
#[tokio::test]
async fn ddsketch_windows_over_signed_samples_answer_within_alpha() {
    let query = "max by (region, service, job) (quantile_over_time(0.99, data[100s]))";
    // Only DDSketch offered for quantiles: the test is about its stores.
    use asap_executor::planner::summary_type::{SketchAlgorithm, StatisticKind, SupportedSummary};
    let mut inputs = common::inputs(false);
    inputs.ignore_accuracy_guarantees = true;
    inputs.deployment_capabilities.supported_summaries = Some(vec![SupportedSummary {
        summary_type: SketchAlgorithm::DDSketch,
        readouts: vec![StatisticKind::Quantile],
    }]);
    let plan = plan_workload(&p99_workload("max", false), &inputs)
        .unwrap_or_else(|e| panic!("{e}"))
        .0;
    assert!(
        !plan.materialized_views().unwrap().is_empty(),
        "tumbling windows kept at ingestion"
    );
    // Series 0..4 cross zero; series 4..8 are all negative.
    let (points, windows) = data_samples(8, 1_100, 100, |s, step| {
        let scale = (s + 1) as f64;
        if s < 4 {
            scale * [-7.0, -3.0, 0.0, 2.0, 4.0][(step % 5) as usize]
        } else {
            scale * [-9.0, -8.0, -5.0, -1.0][(step % 4) as usize]
        }
    });
    let (app, _) = run(&plan, &points).await;
    let max = |p99s: &[f64]| p99s.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    // Accuracy guarantees ignored: the selected sketch's own α bounds it.
    let alpha = ddsketch_alpha(&plan);
    assert!(alpha > 0.0, "a DDSketch plan");
    assert_p99s_within_alpha(&answer(&app, query).await, &windows, alpha, max);
}

/// A quantile of few samples interpolates between the two nearest, as
/// PromQL does: each series' window holds 1..=10 scaled by the series, so
/// its median is 5.5 × scale (rank 4.5), not a sample (5 or 6 × scale).
/// Every group's average of medians is within 0.05 of the exact one.
#[tokio::test]
async fn ddsketch_quantiles_interpolate_between_samples() {
    let query = "avg by (region, service, job) (quantile_over_time(0.5, data[100s]))";
    let plan = plan_without_raw_samples(&quantile_workload("avg", 0.5, true), false);
    assert!(
        !plan.materialized_views().unwrap().is_empty(),
        "tumbling windows kept at ingestion"
    );
    // Eleven steps: the first, before the window, opens the panes (the
    // first pane after startup is never built).
    let (points, windows) = data_samples(8, 11, 10_000, |s, step| (s + 1) as f64 * step as f64);
    assert!(windows.values().flatten().all(|window| window.len() == 10));
    let (app, _) = run(&plan, &points).await;
    let answers = answer(&app, query).await;
    assert_eq!(answers.len(), windows.len(), "{answers:?}");
    for (labels, value) in &answers {
        let key = (
            labels["region"].clone(),
            labels["service"].clone(),
            labels["job"].clone(),
        );
        let medians: Vec<f64> = windows[&key]
            .iter()
            .map(|window| interpolated_quantile(0.5, window))
            .collect();
        let exact = average(&medians);
        assert!(
            (value - exact).abs() <= 0.05 * exact,
            "{labels:?}: {value} vs exact {exact}"
        );
    }
}

/// One NaN sample (a summary quantile with no observations exports NaN)
/// fails neither its window nor any other series: with series 0's window
/// holding one NaN among its thousand samples, every group's average of
/// per-series medians under a plan of KLL windows is within 0.05 of
/// Prometheus' answer, NaN ranked below every number.
#[tokio::test]
async fn a_nan_sample_fails_no_quantile_sketch_window() {
    use asap_executor::planner::summary_type::{SketchAlgorithm, StatisticKind, SupportedSummary};
    let q = 0.5;
    let query = format!("avg by (region, service, job) (quantile_over_time({q}, data[100s]))");
    // Only KLL offered for quantiles, which has no accuracy guarantee
    // here without raw samples: its own rank error bounds the answer.
    let mut inputs = common::inputs(false);
    inputs.ignore_accuracy_guarantees = true;
    inputs.deployment_capabilities.supported_summaries = Some(vec![SupportedSummary {
        summary_type: SketchAlgorithm::KLL,
        readouts: vec![StatisticKind::Quantile],
    }]);
    let plan = plan_workload(&quantile_workload("avg", q, true), &inputs)
        .unwrap_or_else(|e| panic!("{e}"))
        .0;
    assert!(
        !plan.materialized_views().unwrap().is_empty(),
        "tumbling windows kept at ingestion"
    );
    let (points, windows) = data_samples(8, 1_100, 100, |s, step| {
        if s == 0 && step == 600 {
            f64::NAN
        } else {
            (s + 1) as f64 * step as f64
        }
    });
    assert_eq!(
        windows
            .values()
            .flatten()
            .flatten()
            .filter(|v| v.is_nan())
            .count(),
        1
    );
    let (app, _) = run(&plan, &points).await;
    let answers = answer(&app, &query).await;
    assert_eq!(answers.len(), windows.len(), "{q}: {answers:?}");
    for (labels, value) in &answers {
        let key = (
            labels["region"].clone(),
            labels["service"].clone(),
            labels["job"].clone(),
        );
        let quantiles: Vec<f64> = windows[&key]
            .iter()
            .map(|window| interpolated_quantile(q, window))
            .collect();
        let exact = average(&quantiles);
        assert!(
            (value - exact).abs() <= 0.05 * exact.abs(),
            "{labels:?}: {value} vs Prometheus {exact}"
        );
    }
}

/// `data` samples for the top-k tests: three per series inside the last
/// minute, each a third of its sum, after a sample (1,000) two minutes
/// earlier that opens the panes (the first pane after startup is never
/// built) and no answer reads. Series
/// `e1`..`e3` are in `east` with sums 6, 60 and 30; `w1`, `w2` in `west`
/// with sums 9 and 3.
fn topk_samples() -> Vec<Point> {
    let mut points = Vec::new();
    for (instance, region, service, sum) in [
        ("e1", "east", "api", 6.0),
        ("e2", "east", "web", 60.0),
        ("e3", "east", "db", 30.0),
        ("w1", "west", "api", 9.0),
        ("w2", "west", "web", 3.0),
    ] {
        for step in [8, 3, 2, 1] {
            points.push(Point {
                labels: labels(&[
                    ("__name__", "data"),
                    ("instance", instance),
                    ("region", region),
                    ("service", service),
                ]),
                timestamp_ms: EVALUATION_MS - step * 15_000,
                value: if step == 8 { 1000.0 } else { sum / 3.0 },
            });
        }
    }
    points
}

/// `query` every second within 0.05 at failure probability 0.3 over 1,000
/// `data` gauge series sampled every 100 ms: the benchmark's top-k shape.
/// Planned with accuracy guarantees ignored, as the benchmark plans it.
fn topk_workload(query: &str) -> PlanningWorkload {
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
              "query": {query:?},
              "demand": {{"fixed_interval_at": {{"interval": 1000, "evaluation_phase": 0}}}},
              "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.3,
                  "accuracy_scope": "whole_result"}}}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 10000.0}}}},
              "sources": {{"data": {{"series_count": 1000, "sample_interval": 100,
                  "metric_type": "gauge"}}}}}}}}"#
    ))
    .unwrap()
}

/// PromQL `topk` returns whole input series: `topk by (region) (2,
/// sum_over_time(data[1m]))` answers, per region, the two series with the
/// largest sums, each with its full label set (region, service and
/// instance; `sum_over_time` drops the metric name), not only `region`.
#[tokio::test]
async fn topk_answers_carry_the_chosen_series_labels() {
    let query = "topk by (region) (2, sum_over_time(data[1m]))";
    let plan = plan_without_raw_samples(&topk_workload(query), true);
    let (app, _) = run(&plan, &topk_samples()).await;
    let series = |instance: &str, region: &str, service: &str| {
        labels(&[
            ("instance", instance),
            ("region", region),
            ("service", service),
        ])
    };
    let expected = [
        (series("e2", "east", "web"), 60.0),
        (series("e3", "east", "db"), 30.0),
        (series("w1", "west", "api"), 9.0),
        (series("w2", "west", "web"), 3.0),
    ];
    let answered = answer(&app, query).await;
    assert_eq!(answered.len(), expected.len(), "{answered:?}");
    for ((labels, value), (want_labels, want)) in answered.iter().zip(&expected) {
        assert_eq!(labels, want_labels);
        assert!((value - want).abs() < 1e-9, "{labels:?}: {value}");
    }
}

/// Every top-k and bottom-k form, grouped or not, over sums, counts and
/// rates, answers whole input series.
#[tokio::test]
async fn every_topk_form_answers_whole_series() {
    for (query, expected) in [
        ("topk(2, sum_over_time(data[1m]))", 2),
        ("topk by (region) (1, count_over_time(data[1m]))", 2),
        ("topk by (region) (1, rate(data[1m]))", 2),
        ("bottomk by (region) (1, sum_over_time(data[1m]))", 2),
        ("bottomk(3, sum_over_time(data[1m]))", 3),
    ] {
        let plan = plan_without_raw_samples(&topk_workload(query), true);
        let (app, _) = run(&plan, &topk_samples()).await;
        let answered = answer(&app, query).await;
        assert_eq!(answered.len(), expected, "{query}: {answered:?}");
        for (labels, _) in &answered {
            assert!(
                labels.contains_key("instance") && labels.contains_key("service"),
                "{query}: {labels:?}"
            );
        }
    }
}

/// The per-second rate of series `instance` (1 or 2) of job `job` (1..=12):
/// distinct for every series and every job's sum.
fn counter_rate(job: i64, instance: i64) -> f64 {
    job as f64 + 0.1 * instance as f64
}

/// `data_total` samples of 12 jobs with 2 series each, every 10 s from
/// 595 s before `EVALUATION_MS`, each growing linearly at its rate, so its
/// 5-minute `increase` is 300 × its rate.
fn counter_samples() -> Vec<Point> {
    let mut points = Vec::new();
    for job in 1..=12 {
        for instance in 1..=2 {
            for step in 0..60 {
                points.push(Point {
                    labels: labels(&[
                        ("__name__", "data_total"),
                        ("instance", &format!("{job}-{instance}")),
                        ("job", &format!("j{job:02}")),
                    ]),
                    timestamp_ms: EVALUATION_MS - 595_000 + step * 10_000,
                    value: counter_rate(job, instance) * (5 + step * 10) as f64,
                });
            }
        }
    }
    points
}

/// The ASAPQuery workloads' counter top-k, `topk(10, sum by (job)
/// (<f>(data_total[5m])))` for `increase` and `rate`, planned with accuracy
/// guarantees ignored and no raw samples: the plan the Planner's executor
/// compiles runs here too and answers the exact top 10 jobs (3..=12).
#[tokio::test]
async fn counter_topk_planned_without_guarantees_answers_exactly() {
    for (function, seconds) in [("increase", 300.0), ("rate", 1.0)] {
        let query = format!("topk(10, sum by (job) ({function}(data_total[5m])))");
        let workload: PlanningWorkload = serde_json::from_str(&format!(
            r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
                  "query": {query:?},
                  "demand": {{"fixed_interval_at": {{"interval": 60000, "evaluation_phase": 0}}}},
                  "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.3}}}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
                "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 100000.0}}}},
                  "sources": {{"data_total": {{"series_count": 10000, "metric_type": "counter",
                      "sample_interval": 100}}}}}}}}"#
        ))
        .unwrap();
        let plan = plan_without_raw_samples(&workload, true);
        let (app, _) = run(&plan, &counter_samples()).await;
        let answered = answer(&app, &query).await;
        let expected: Vec<(Labels, f64)> = (3..=12)
            .map(|job| {
                (
                    labels(&[("job", &format!("j{job:02}"))]),
                    (counter_rate(job, 1) + counter_rate(job, 2)) * seconds,
                )
            })
            .collect();
        assert_eq!(answered.len(), expected.len(), "{function}: {answered:?}");
        for ((labels, value), (want_labels, want)) in answered.iter().zip(&expected) {
            assert_eq!(labels, want_labels, "{function}");
            assert!(
                (value - want).abs() <= 1e-9 * want,
                "{function} {labels:?}: {value} vs {want}"
            );
        }
    }
}

/// `queries` every 10 s at `accuracy` (JSON) over six ingesting series of
/// `data`, a non-negative gauge: one workload, planned jointly.
fn joint_workload(queries: &[&str], accuracy: &str) -> PlanningWorkload {
    let entries: Vec<String> = queries
        .iter()
        .map(|query| {
            format!(
                r#"{{"query": {query:?}, "demand": {{"fixed_interval_at": {{"interval": 10000, "evaluation_phase": 0}}}},
                  "requirements": {accuracy},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}"#
            )
        })
        .collect();
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 0.6}}}},
              "sources": {{"data": {{"series_count": 6, "sample_interval": 10000,
                "metric_type": "gauge", "column_signs": {{"value": "non_negative"}}}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap()
}

/// Six series of `data`: `region` east/west, `service` api/web/db, `job`
/// batch/online; positive values, one every 10 s over the last two
/// minutes; and each series' window `(EVALUATION_MS - 100 s,
/// EVALUATION_MS]`.
fn grouped_series_samples() -> (Vec<Point>, Vec<(Labels, Vec<f64>)>) {
    let mut points = Vec::new();
    let mut windows = Vec::new();
    for (s, (region, service, job)) in [
        ("east", "api", "batch"),
        ("east", "web", "online"),
        ("east", "db", "batch"),
        ("west", "api", "online"),
        ("west", "web", "batch"),
        ("west", "db", "online"),
    ]
    .into_iter()
    .enumerate()
    {
        let series_labels = labels(&[
            ("__name__", "data"),
            ("region", region),
            ("service", service),
            ("job", job),
        ]);
        let mut window = Vec::new();
        for step in 0..12 {
            let timestamp_ms = EVALUATION_MS - 120_000 + 5_000 + step * 10_000;
            let value = (s as f64 + 1.0) * 10.0 + step as f64;
            points.push(Point {
                labels: series_labels.clone(),
                timestamp_ms,
                value,
            });
            if timestamp_ms > EVALUATION_MS - 100_000 {
                window.push(value);
            }
        }
        let mut answer_labels = series_labels;
        answer_labels.remove("__name__");
        windows.push((answer_labels, window));
    }
    (points, windows)
}

/// Quantile queries over one metric and window with different `by` labels
/// (ASAPQuery's seed-862 quantile queries), planned jointly over per-series
/// DDSketch windows: each answers within 0.05 of its exact value.
#[tokio::test]
async fn jointly_planned_quantiles_answer_within_alpha() {
    let queries = [
        "quantile_over_time(0.9, data[100s])",
        "avg by (region) (quantile_over_time(0.99, data[100s]))",
    ];
    let accuracy = r#"{"accuracy": {"accuracy_metric": "relative", "max_error": 0.05,
        "failure_probability": 0.01, "accuracy_scope": "per_value"}}"#;
    let plan = plan_without_raw_samples(&joint_workload(&queries, accuracy), false);
    let (points, windows) = grouped_series_samples();
    let (app, _) = run(&plan, &points).await;

    let per_series = answer(&app, queries[0]).await;
    assert_eq!(per_series.len(), 6, "{per_series:?}");
    for (labels, value) in &per_series {
        let (_, window) = windows.iter().find(|(l, _)| l == labels).unwrap();
        let exact = interpolated_quantile(0.9, window);
        assert!(
            (value - exact).abs() <= 0.05 * exact,
            "{labels:?}: {value} vs {exact}"
        );
    }
    let per_region = answer(&app, queries[1]).await;
    assert_eq!(per_region.len(), 2, "{per_region:?}");
    for (labels, value) in &per_region {
        let p99s: Vec<f64> = windows
            .iter()
            .filter(|(l, _)| l["region"] == labels["region"])
            .map(|(_, window)| interpolated_quantile(0.99, window))
            .collect();
        let exact = average(&p99s);
        assert!(
            (value - exact).abs() <= 0.05 * exact,
            "{labels:?}: {value} vs {exact}"
        );
    }
}

/// The ratio of a series' p90 to its median over 100 s, every 10 s within
/// 0.05 at failure probability 0.01, over six ingesting series of `data`
/// with `facts` (the source's JSON facts besides its count and interval).
fn quantile_ratio_workload(facts: &str) -> PlanningWorkload {
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
              "query": {QUANTILE_RATIO:?},
              "demand": {{"fixed_interval_at": {{"interval": 10000, "evaluation_phase": 0}}}},
              "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.01}}}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 0.6}}}},
              "sources": {{"data": {{"series_count": 6, "sample_interval": 10000, {facts}}}}}}}}}"#
    ))
    .unwrap()
}

const QUANTILE_RATIO: &str =
    "quantile_over_time(0.9, data[100s]) / quantile_over_time(0.5, data[100s])";

/// A ratio of two quantiles of a gauge declared non-negative
/// (`column_signs`) is planned without raw samples over one DDSketch per
/// series that both quantiles read, and each series' answer is within 0.05
/// of the exact ratio of PromQL's interpolated quantiles.
#[tokio::test]
async fn quantile_ratio_of_a_gauge_declared_non_negative_answers_within_bound() {
    let workload = quantile_ratio_workload(
        r#""metric_type": "gauge", "column_signs": {"value": "non_negative"}"#,
    );
    let plan = plan_without_raw_samples(&workload, false);
    let ddsketch_builds = plan
        .dag
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                node.payload,
                Operator::ASAP(
                    ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }
                )
            ) && matches!(
                node.parameters,
                Some(asap_planner::SketchParams::DDSketch { .. })
            )
        })
        .count();
    assert_eq!(ddsketch_builds, 1, "one DDSketch read by both quantiles");
    let (points, windows) = grouped_series_samples();
    let (app, _) = run(&plan, &points).await;
    let answers = answer(&app, QUANTILE_RATIO).await;
    assert_eq!(answers.len(), 6, "{answers:?}");
    for (labels, value) in &answers {
        let (_, window) = windows.iter().find(|(l, _)| l == labels).unwrap();
        let exact = interpolated_quantile(0.9, window) / interpolated_quantile(0.5, window);
        assert!(
            (value - exact).abs() <= 0.05 * exact,
            "{labels:?}: {value} vs exact {exact}"
        );
    }
}

/// A counter's samples are non-negative by definition: declared as a
/// counter (`metric_type`), with no sign declared, the ratio is planned
/// over a DDSketch without raw samples.
#[test]
fn quantile_ratio_of_a_counter_is_planned_without_a_declared_sign() {
    let counter = plan_without_raw_samples(
        &quantile_ratio_workload(r#""metric_type": "counter""#),
        false,
    );
    assert!(ddsketch_alpha(&counter) > 0.0, "a DDSketch plan");
}

/// A gauge with no declared sign may take values of both signs, where no
/// quantile has a relative error bound: without raw samples the ratio is
/// refused, as only raw scans could answer it, and the refusal names the
/// `column_signs` declaration that would give a plan.
#[test]
fn quantile_ratio_of_a_gauge_of_unknown_sign_is_refused_without_raw_samples() {
    let workload = quantile_ratio_workload(r#""metric_type": "gauge""#);
    let error = plan_workload(&workload, &common::inputs(false))
        .expect_err("refused")
        .to_string();
    assert!(error.contains("raw_data_not_retained"), "{error}");
    assert!(error.contains("column_signs"), "{error}");
}

/// A fine and a coarse sum over one metric and window (ASAPQuery's
/// sum-fine and sum-coarse), planned jointly, are both answered exactly
/// from the stored per-series sums.
#[tokio::test]
async fn jointly_planned_fine_and_coarse_sums_answer_exactly() {
    let queries = [
        "sum by (region, service, job) (sum_over_time(data[100s]))",
        "sum by (region) (sum_over_time(data[100s]))",
    ];
    let plan = plan_without_raw_samples(&joint_workload(&queries, "{}"), false);
    let (points, windows) = grouped_series_samples();
    let (app, _) = run(&plan, &points).await;
    let fine = answer(&app, queries[0]).await;
    assert_eq!(fine.len(), 6, "{fine:?}");
    for (labels, value) in &fine {
        let (_, window) = windows.iter().find(|(l, _)| l == labels).unwrap();
        let exact: f64 = window.iter().sum();
        assert!(
            (value - exact).abs() < 1e-9,
            "{labels:?}: {value} vs {exact}"
        );
    }
    let coarse = answer(&app, queries[1]).await;
    assert_eq!(coarse.len(), 2, "{coarse:?}");
    for (labels, value) in &coarse {
        let exact: f64 = windows
            .iter()
            .filter(|(l, _)| l["region"] == labels["region"])
            .flat_map(|(_, window)| window)
            .sum();
        assert!(
            (value - exact).abs() < 1e-9,
            "{labels:?}: {value} vs {exact}"
        );
    }
}

/// ASAPQuery's seed-862 top-k sums over one metric and two windows,
/// planned jointly: `[1m]` every second and `[20m]` every 30 s. Each
/// query merges its own tumbling windows: every series' answer is its sum
/// over its query's whole window.
#[tokio::test]
async fn sums_over_two_window_widths_answer_exactly() {
    let queries = [
        (
            "topk by (region, service) (4, sum_over_time(data[1m]))",
            1000,
            60.0,
        ),
        (
            "topk by (region, service) (4, sum_over_time(data[20m]))",
            30000,
            1200.0,
        ),
    ];
    let entries: Vec<String> = queries
        .iter()
        .map(|(query, interval, _)| {
            format!(
                r#"{{"query": {query:?}, "demand": {{"fixed_interval_at": {{"interval": {interval}, "evaluation_phase": 0}}}},
                  "requirements": {{"accuracy": {{"max_error": 0.05, "failure_probability": 0.3,
                      "accuracy_scope": "whole_result"}}}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}"#
            )
        })
        .collect();
    let workload: PlanningWorkload = serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 10000.0}}}},
              "sources": {{"data": {{"series_count": 1000, "sample_interval": 100,
                  "metric_type": "gauge", "column_signs": {{"value": "non_negative"}}}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap();
    let plan = plan_without_raw_samples(&workload, true);
    // Two series in one (region, service), ten samples per second each
    // over the last 21 minutes (the first minute, before the window, opens
    // the panes): 0.1 and 0.2, so 1 and 2 per second.
    let mut points = Vec::new();
    for (instance, value) in [("a", 0.1), ("b", 0.2)] {
        for step in 0..12_600 {
            points.push(Point {
                labels: labels(&[
                    ("__name__", "data"),
                    ("instance", instance),
                    ("region", "r"),
                    ("service", "s"),
                ]),
                timestamp_ms: EVALUATION_MS - 1_260_000 + 50 + step * 100,
                value,
            });
        }
    }
    let (app, _) = run(&plan, &points).await;
    for (query, _, seconds) in queries {
        let answered = answer(&app, query).await;
        let values: Vec<f64> = answered.iter().map(|(_, v)| *v).collect();
        assert_eq!(values.len(), 2, "{query}: {answered:?}");
        for (value, want) in values.iter().zip([seconds, 2.0 * seconds]) {
            assert!((value - want).abs() < 1e-6, "{query}: {answered:?}");
        }
    }
}

/// Ingestion runs ahead of the queries it answers: after windows past the
/// evaluation time are refreshed (here 40 s more, so the plan's retention
/// alone, counted back from the newest window, would drop the oldest
/// windows a 100 s query at the earlier time reads), the query at the
/// earlier time still answers as before, within the default
/// `view_retention_margin_ms`.
#[tokio::test]
async fn a_query_behind_the_newest_window_is_still_answered() {
    let query = "sum by (region) (sum_over_time(data[100s]))";
    let plan = plan_without_raw_samples(&joint_workload(&[query], "{}"), false);
    let (points, _) = grouped_series_samples();
    let (app, state) = run(&plan, &points).await;
    let before = answer(&app, query).await;
    assert_eq!(before.len(), 2, "{before:?}");
    let later: Vec<Point> = points
        .iter()
        .filter(|p| p.timestamp_ms > EVALUATION_MS - 40_000)
        .map(|p| Point {
            labels: p.labels.clone(),
            timestamp_ms: p.timestamp_ms + 40_000,
            value: p.value,
        })
        .collect();
    write_points(&app, &state, &later).await;
    common::barrier(&app, EVALUATION_MS + 40_000).await;
    assert_eq!(answer(&app, query).await, before);
}

/// `query` every 15 s, exact, over the gauge `m`: six series sampled
/// every 15 s.
fn gauge_m_workload(query: &str) -> PlanningWorkload {
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
              "query": {query:?},
              "demand": {{"fixed_interval_at": {{"interval": 15000, "evaluation_phase": 0}}}},
              "requirements": {{}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 0.4}}}},
              "sources": {{"m": {{"series_count": 6, "metric_type": "gauge",
                  "sample_interval": 15000}}}}}}}}"#
    ))
    .unwrap()
}

/// `m` samples of jobs `a` and `b` every 15 s over the ten minutes up to
/// 5 s before `EVALUATION_MS` (T), each series with what an instant
/// selector at T reads: the latest sample in `(T - 15 s, T]`, the lookback
/// the Planner gives a selector of a metric sampled every 15 s. `a/i1`
/// ends at 5 after 50s (its latest sample, not its largest), `a/i2` is 7
/// but a stale marker 1 s before T ends it (absent), `a/i3` ends 20 s
/// before T (stale, absent), `b/i1` is 3 (a stale marker sent right after
/// its latest sample, at the same time, loses: the first sample at a time
/// wins), `b/i2` has one sample, 9, at T - 14.999 s (present), `b/i3` one,
/// 20, at T - 15 s (outside the lookback, absent).
fn instant_selector_samples() -> Vec<Point> {
    let mut points = Vec::new();
    let mut push = |job: &str, instance: &str, before_ms: i64, value: f64| {
        points.push(Point {
            labels: labels(&[("__name__", "m"), ("job", job), ("instance", instance)]),
            timestamp_ms: EVALUATION_MS - before_ms,
            value,
        });
    };
    for step in 0..40 {
        let before_ms = 5_000 + step * 15_000;
        push("a", "i1", before_ms, if step == 0 { 5.0 } else { 50.0 });
        push("a", "i2", before_ms, 7.0);
        if step > 0 {
            push("a", "i3", before_ms, 100.0);
        }
        push("b", "i1", before_ms, 3.0);
    }
    // The Prometheus stale marker.
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    push("a", "i2", 1_000, stale);
    push("b", "i1", 5_000, stale);
    push("b", "i2", 14_999, 9.0);
    push("b", "i3", 15_000, 20.0);
    points
}

/// Whether `plan` keeps a series' latest sample (or stale marker: what an
/// instant selector reads) as a stored state.
fn keeps_latest_samples(plan: &InstallablePlan) -> bool {
    use asap_executor::planner::ir::schema::FieldDataType;
    use asap_executor::planner::summary_type::ExactKind;
    plan.dag.nodes.iter().any(|node| {
        node.output_schema.fields.iter().any(|field| {
            matches!(
                field.dtype,
                FieldDataType::ExactAggregate(ExactKind::Last | ExactKind::LastOrStaleMarker, _)
            )
        })
    })
}

/// `query` ([`gauge_m_workload`]) over the samples `points` gives, answered
/// by the plan without raw samples, which keeps a latest-sample state per
/// series, after checking that a plan scanning the raw samples (raw samples
/// kept, no latest-sample state) answers the same.
async fn answer_from_latest_samples_as_a_raw_scan(
    query: &str,
    points: fn() -> Vec<Point>,
) -> Vec<(Labels, f64)> {
    let workload = gauge_m_workload(query);
    let stored = plan_workload(&workload, &common::inputs(false))
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .0;
    assert!(
        keeps_latest_samples(&stored),
        "{query}: no latest-sample state"
    );
    let mut raw_scan_inputs = common::inputs(true);
    raw_scan_inputs.deployment_capabilities.excluded_candidates =
        serde_json::from_value(serde_json::json!([
            {"summary_family": {"exact": "Last"}},
            {"summary_family": {"exact": "LastOrStaleMarker"}},
        ]))
        .unwrap();
    let raw_scan = plan_workload(&workload, &raw_scan_inputs)
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .0;
    assert!(!keeps_latest_samples(&raw_scan), "{query}");
    let (stored_app, _) = run(&stored, &points()).await;
    let (raw_scan_app, _) = run(&raw_scan, &points()).await;
    let answered = answer(&stored_app, query).await;
    assert_eq!(answered, answer(&raw_scan_app, query).await, "{query}");
    answered
}

/// `m` series of jobs `a` and `b` over zones, every 15 s over the ten
/// minutes up to 5 s before `EVALUATION_MS`, each at a constant value:
/// `a` has 2, 1 and 3 series in zones `z1`, `z2`, `z3` (values 1 and 3; 5;
/// 2, 2 and 4), `b` 1 and 2 in `z1`, `z2` (10; 1 and 1).
fn zone_samples() -> Vec<Point> {
    let series = [
        ("a", "z1", "i1", 1.0),
        ("a", "z1", "i2", 3.0),
        ("a", "z2", "i3", 5.0),
        ("a", "z3", "i4", 2.0),
        ("a", "z3", "i5", 2.0),
        ("a", "z3", "i6", 4.0),
        ("b", "z1", "i1", 10.0),
        ("b", "z2", "i2", 1.0),
        ("b", "z2", "i3", 1.0),
    ];
    let mut points = Vec::new();
    for step in 0..40 {
        for (job, zone, instance, value) in series {
            points.push(Point {
                labels: labels(&[
                    ("__name__", "m"),
                    ("job", job),
                    ("zone", zone),
                    ("instance", instance),
                ]),
                timestamp_ms: EVALUATION_MS - 5_000 - step * 15_000,
                value,
            });
        }
    }
    points
}

/// A PromQL count's values are Int64 and the Planner casts them where a
/// Float64 is read: a quantile over per-zone counts and a count divided by
/// a sum answer, without raw samples, the values computed by hand and the
/// raw scan's.
#[tokio::test]
async fn aggregations_and_arithmetic_over_counts_answer_as_a_raw_scan() {
    let job = |job: &str| labels(&[("job", job)]);
    let zone = |job: &str, zone: &str| labels(&[("job", job), ("zone", zone)]);
    for (query, expected) in [
        (
            // Per job, the median of its zones' series counts: a (2, 1, 3)
            // is 2, b (1, 2) is 1.5.
            "quantile by (job) (0.5, count by (job, zone) (m))",
            vec![(job("a"), 2.0), (job("b"), 1.5)],
        ),
        (
            "count without (instance) (m) / sum without (instance) (m)",
            vec![
                (zone("a", "z1"), 2.0 / 4.0),
                (zone("a", "z2"), 1.0 / 5.0),
                (zone("a", "z3"), 3.0 / 8.0),
                (zone("b", "z1"), 1.0 / 10.0),
                (zone("b", "z2"), 2.0 / 2.0),
            ],
        ),
    ] {
        let answered = answer_from_latest_samples_as_a_raw_scan(query, zone_samples).await;
        assert_eq!(answered, expected, "{query}");
    }
}

/// Instant-selector queries planned without raw samples answer from a
/// stored latest-sample state per series, as a plan scanning the raw
/// samples answers them: `max by (job) (m)` and `topk without (instance)
/// (1, m)` (ranked within each job, whole series answered).
#[tokio::test]
async fn instant_selectors_answer_from_latest_sample_states_as_a_raw_scan() {
    let m = |job: &str, instance: &str| {
        labels(&[("__name__", "m"), ("job", job), ("instance", instance)])
    };
    for (query, expected) in [
        (
            "max by (job) (m)",
            vec![
                (labels(&[("job", "a")]), 5.0),
                (labels(&[("job", "b")]), 9.0),
            ],
        ),
        (
            "topk without (instance) (1, m)",
            vec![(m("a", "i1"), 5.0), (m("b", "i2"), 9.0)],
        ),
    ] {
        let answered =
            answer_from_latest_samples_as_a_raw_scan(query, instant_selector_samples).await;
        assert_eq!(answered, expected, "{query}");
    }
}

/// A mean over time reads one running-mean state (the Planner's
/// `ExactKind::Avg`) from views kept at ingestion time, and answers as
/// the plan that scans the raw samples: an infinite sample gives +Inf, a
/// series of 1e308 its (overflowing, incremental) mean, others their
/// mean. Over the last minute, series `i1` holds `second`, `i2` has +Inf
/// at 90 s, `i3` holds 1e308.
#[tokio::test]
async fn a_mean_over_time_from_one_running_mean_state_answers_as_a_raw_scan() {
    use asap_executor::planner::ir::schema::FieldDataType;
    use asap_executor::planner::summary_type::ExactKind;
    let mut points = Vec::new();
    for second in 1..=120 {
        for (instance, value) in [
            ("i1", second as f64),
            ("i2", if second == 90 { f64::INFINITY } else { 1.0 }),
            ("i3", 1e308),
        ] {
            points.push(Point {
                labels: labels(&[("__name__", "data"), ("job", "a"), ("instance", instance)]),
                timestamp_ms: EVALUATION_MS - 120_000 + second * 1000,
                value,
            });
        }
    }
    let query = "avg_over_time(data[1m])";
    let workload: PlanningWorkload = serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
              "query": {query:?},
              "demand": {{"fixed_interval_at": {{"interval": 10000, "evaluation_phase": 0}}}},
              "requirements": {{}},
              "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 3.0}}}},
              "sources": {{"data": {{"series_count": 3, "metric_type": "gauge",
                  "sample_interval": 1000}}}}}}}}"#
    ))
    .unwrap();
    let keeps_running_means = |plan: &InstallablePlan| {
        plan.dag.nodes.iter().any(|node| {
            node.output_schema.fields.iter().any(|field| {
                matches!(
                    field.dtype,
                    FieldDataType::ExactAggregate(ExactKind::Avg, _)
                )
            })
        })
    };
    let stored = plan_without_raw_samples(&workload, false);
    assert!(keeps_running_means(&stored), "no running-mean state");
    let mut raw_scan_inputs = common::inputs(true);
    raw_scan_inputs.deployment_capabilities.excluded_candidates =
        serde_json::from_value(serde_json::json!([
            {"summary_family": {"exact": "Avg"}},
            {"summary_family": {"exact": "Sum"}},
            {"summary_family": {"exact": "Count"}}
        ]))
        .unwrap();
    let raw_scan = plan_workload(&workload, &raw_scan_inputs).unwrap().0;
    assert!(!keeps_running_means(&raw_scan));
    let (stored_app, _) = run(&stored, &points).await;
    let (raw_scan_app, _) = run(&raw_scan, &points).await;
    let answered = answer(&stored_app, query).await;
    let expected = answer(&raw_scan_app, query).await;
    assert_eq!(answered.len(), 3, "{answered:?}");
    assert_eq!(
        answered.len(),
        expected.len(),
        "{answered:?} vs {expected:?}"
    );
    for ((labels, value), (want_labels, want)) in answered.iter().zip(&expected) {
        assert_eq!(labels, want_labels);
        // Merged windows round apart from the samples in order: within a
        // few roundings of the largest magnitude averaged (1e308 here).
        assert!(
            value == want || (value - want).abs() <= 16.0 * f64::EPSILON * want.abs().max(120.0),
            "{labels:?}: {value} vs {want}"
        );
    }
    assert_eq!(answered[1].1, f64::INFINITY, "{answered:?}");
    assert!(
        answered[2].1.is_finite() && answered[2].1 > 9e307,
        "{answered:?}"
    );
}

/// A NaN sample answers as Prometheus 3.5 does, not by failing the query:
/// over `data` series `i1` (NaN at every sample), `i2` (the second number,
/// 1..=120) and `i3` (stopping at 10 s), one sample a second over the two
/// minutes before `EVALUATION_MS`, each query planned alone without raw
/// samples.
#[tokio::test]
async fn nan_samples_answer_as_prometheus() {
    let mut points = Vec::new();
    for second in 1..=120 {
        for (instance, value) in [
            ("i1", Some(f64::NAN)),
            ("i2", Some(second as f64)),
            ("i3", (second <= 10).then_some(second as f64)),
        ] {
            if let Some(value) = value {
                points.push(Point {
                    labels: labels(&[("__name__", "data"), ("job", "a"), ("instance", instance)]),
                    timestamp_ms: EVALUATION_MS - 120_000 + second * 1000,
                    value,
                });
            }
        }
    }
    let instance = |name: &str| labels(&[("instance", name)]);
    let series = |name: &str| labels(&[("instance", name), ("job", "a")]);
    for (query, expected) in [
        (
            "max_over_time(data[1m])",
            vec![(series("i1"), f64::NAN), (series("i2"), 120.0)],
        ),
        (
            "avg_over_time(data[1m])",
            vec![(series("i1"), f64::NAN), (series("i2"), 90.5)],
        ),
        (
            "avg by (job) (avg_over_time(data[1m]))",
            vec![(labels(&[("job", "a")]), f64::NAN)],
        ),
        (
            "sum by (instance) (rate(data[1m])) / sum by (instance) (rate(data[1m]))",
            vec![(instance("i1"), f64::NAN), (instance("i2"), 1.0)],
        ),
    ] {
        let workload: PlanningWorkload = serde_json::from_str(&format!(
            r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{{
                  "query": {query:?},
                  "demand": {{"fixed_interval_at": {{"interval": 10000, "evaluation_phase": 0}}}},
                  "requirements": {{}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}]}},
                "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 3.0}}}},
                  "sources": {{"data": {{"series_count": 3, "metric_type": "gauge",
                      "sample_interval": 1000}}}}}}}}"#
        ))
        .unwrap();
        let plan = plan_without_raw_samples(&workload, false);
        let (app, _) = run(&plan, &points).await;
        let answered = answer(&app, query).await;
        assert_eq!(answered.len(), expected.len(), "{query}: {answered:?}");
        for ((labels, value), (want_labels, want)) in answered.iter().zip(&expected) {
            assert_eq!(labels, want_labels, "{query}");
            assert!(
                value.total_cmp(want).is_eq() || (value - want).abs() < 1e-9,
                "{query} {labels:?}: {value} vs {want}"
            );
        }
    }
}

/// A Last view merges late samples (within the default 15 s allowed
/// lateness) into its sealed window instead of computing it again: a late
/// sample older than the window's latest leaves the answer, a later one
/// replaces it, and one sent again at the latest's time (a sender's retry,
/// which the plan keeps no raw samples to recognize) leaves it, as
/// Prometheus keeps a series' first sample at a time.
#[tokio::test]
async fn a_latest_sample_view_merges_late_samples() {
    let query = "max by (job) (m)";
    let plan = plan_without_raw_samples(&gauge_m_workload(query), false);
    assert!(keeps_latest_samples(&plan));
    let sample = |before_ms: i64, value: f64| Point {
        labels: labels(&[("__name__", "m"), ("job", "a"), ("instance", "i1")]),
        timestamp_ms: EVALUATION_MS - before_ms,
        value,
    };
    let mut points: Vec<Point> = (1..40).map(|step| sample(step * 15_000, 1.0)).collect();
    points.push(sample(5_000, 10.0));
    let (app, state) = run(&plan, &points).await;
    let job_a = |value: f64| vec![(labels(&[("job", "a")]), value)];
    assert_eq!(answer(&app, query).await, job_a(10.0));
    for (late, answered) in [
        (sample(10_000, 99.0), 10.0),
        (sample(2_000, 20.0), 20.0),
        (sample(2_000, 30.0), 20.0),
    ] {
        write_points(&app, &state, &[late]).await;
        common::barrier(&app, EVALUATION_MS).await;
        assert_eq!(answer(&app, query).await, job_a(answered));
    }
}

/// `distinct_over_time(users[10m])` every 10 s over 1,000 `users` series
/// sampled every 20 ms, holding at most `max_distinct` distinct values in 10
/// minutes, each value within relative 0.05 at `failure_probability`.
fn distinct_values_workload(max_distinct: u64, failure_probability: f64) -> PlanningWorkload {
    serde_json::from_value(serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": "distinct_over_time(users[10m])",
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": failure_probability,
                "accuracy_scope": "per_value"}},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 50000.0}},
            "sources": {"users": {"series_count": 1000, "metric_type": "gauge",
                "sample_interval": 20, "max_distinct_per_evaluation": max_distinct}},
        },
    }))
    .unwrap()
}

/// `users` samples every 20 ms over the 11 minutes before `EVALUATION_MS`: the
/// series `service="n"` repeats `n` distinct values, for each `n`.
fn users_samples(distinct: &[i64]) -> Vec<Point> {
    let mut points = Vec::new();
    for n in distinct {
        let series = labels(&[("__name__", "users"), ("service", &n.to_string())]);
        points.extend((0..33_000).map(|step| Point {
            labels: series.clone(),
            timestamp_ms: EVALUATION_MS - 660_000 + 10 + step * 20,
            value: (step % n) as f64,
        }));
    }
    points
}

/// The selected plan's HLL precisions, each once.
fn hll_precisions(plan: &InstallablePlan) -> Vec<u8> {
    let mut precisions: Vec<u8> = plan
        .dag
        .nodes
        .iter()
        .filter_map(|node| match &node.parameters {
            Some(SketchParams::Hll { precision }) => Some(*precision),
            _ => None,
        })
        .collect();
    precisions.sort_unstable();
    precisions.dedup();
    precisions
}

/// `distinct_over_time(users[10m])` as `plan` answers it over
/// [`users_samples`] of `distinct`: each exact count and its answer.
async fn distinct_answers(plan: &InstallablePlan, distinct: &[i64]) -> Vec<(i64, f64)> {
    let (app, _state) = run(plan, &users_samples(distinct)).await;
    let mut answers: Vec<(i64, f64)> = answer(&app, "distinct_over_time(users[10m])")
        .await
        .into_iter()
        .map(|(labels, value)| (labels["service"].parse().unwrap(), value))
        .collect();
    answers.sort_by_key(|(exact, _)| *exact);
    println!("(exact, answered): {answers:?}");
    answers
}

/// Distinct values per series over 10 minutes, at most 1,000 declared: the plan
/// keeps HLL windows of precision 13, whose merged state still holds every
/// distinct value (up to 1,024), so the answers are the exact counts.
#[tokio::test(flavor = "multi_thread")]
async fn hll_answers_small_distinct_counts_exactly() {
    let mut inputs = common::inputs(false);
    inputs.deployment_capabilities.excluded_candidates =
        serde_json::from_value(serde_json::json!([
            {"summary_family": {"sketch": "KMV"}},
            {"summary_family": {"sketch": "UnivMon"}},
        ]))
        .unwrap();
    let plan = plan_workload(&distinct_values_workload(1_000, 0.01), &inputs)
        .unwrap()
        .0;
    assert_eq!(hll_precisions(&plan), [13]);
    for (exact, answered) in distinct_answers(&plan, &[7, 100, 999, 1_000]).await {
        assert_eq!(answered, exact as f64);
    }
}

/// Distinct values per series over 10 minutes, at most 40,000 declared. With
/// HLL's measured accuracy the plan keeps precision 13, where it keeps no HLL
/// without the table, and every answer is within 5% of the exact count.
#[tokio::test(flavor = "multi_thread")]
async fn measured_hll_answers_distinct_counts_within_the_target() {
    let workload = distinct_values_workload(40_000, 0.05);
    let mut inputs = common::inputs(false);
    let unmeasured = plan_workload(&workload, &inputs).unwrap().0;
    assert_eq!(hll_precisions(&unmeasured), [0u8; 0]);

    inputs.measured_accuracy = MeasuredSketchAccuracy::from_json(include_str!(
        "../../crates/core/planner/asap-accuracy/measured/hll_distinct.json"
    ))
    .unwrap();
    let plan = plan_workload(&workload, &inputs).unwrap().0;
    assert_eq!(hll_precisions(&plan), [13]);

    let distinct = [100, 1_000, 10_000, 30_000];
    let measured = distinct_answers(&plan, &distinct).await;
    assert_eq!(measured.len(), distinct.len());
    for (exact, answered) in measured {
        let error = (answered - exact as f64).abs() / exact as f64;
        assert!(error <= 0.05, "exact {exact}, answered {answered}");
    }
}

/// The L2 norm of the frequencies of each series' values over 5 minutes,
/// `sqrt(sum of count^2)`, within relative 0.05 at failure probability 0.01
/// over all 1,000 declared series together (1e-5 each), with exact aggregates
/// and ingestion-time windows excluded. The plan builds UnivMon states of 21
/// rows by 2,367 columns from the raw samples, and answers series of even and
/// of skewed values within 5% of the exact norm.
#[tokio::test(flavor = "multi_thread")]
async fn univmon_answers_the_l2_norm_over_a_thousand_groups_within_the_target() {
    const QUERY: &str = "l2_over_time(codes[5m])";
    let workload: PlanningWorkload = serde_json::from_value(serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": QUERY,
            "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                "accuracy_metric": "relative", "accuracy_scope": "whole_result"}},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 50000.0}},
            "sources": {"codes": {"series_count": 1000, "metric_type": "gauge",
                "sample_interval": 20}},
        },
    }))
    .unwrap();
    let mut inputs = common::inputs(true);
    inputs.deployment_capabilities.excluded_candidates =
        serde_json::from_value(serde_json::json!([
            {"operator": "Aggregate"},
            {"operator": "SummaryTumblingWindowChain"},
        ]))
        .unwrap();
    let plan = plan_workload(&workload, &inputs).unwrap().0;
    let univmon: Vec<(u32, u32)> = plan
        .dag
        .nodes
        .iter()
        .filter_map(|node| match &node.parameters {
            Some(SketchParams::UnivMon {
                sketch_rows,
                sketch_cols,
                ..
            }) => Some((*sketch_rows, *sketch_cols)),
            _ => None,
        })
        .collect();
    assert!(!univmon.is_empty());
    assert!(univmon.iter().all(|shape| *shape == (21, 2_367)));

    // The value of the `i`-th sample of each series.
    let series = [
        ("ten_values", (|i| i % 10) as fn(i64) -> i64),
        ("five_thousand_values", |i| i % 5_000),
        ("half_one_value", |i| if i % 2 == 0 { 0 } else { i % 3_000 }),
    ];
    let mut points = Vec::new();
    let mut exact = BTreeMap::new();
    for (name, value) in series {
        let labels = labels(&[("__name__", "codes"), ("service", name)]);
        let mut counts: BTreeMap<i64, u64> = BTreeMap::new();
        // 6 minutes at 50 samples a second; the last 15,000 are in the range.
        for i in 0..18_000 {
            if i >= 3_000 {
                *counts.entry(value(i)).or_default() += 1;
            }
            points.push(Point {
                labels: labels.clone(),
                timestamp_ms: EVALUATION_MS - 360_000 + 10 + i * 20,
                value: value(i) as f64,
            });
        }
        let squares: u64 = counts.values().map(|count| count * count).sum();
        exact.insert(name.to_string(), (squares as f64).sqrt());
    }
    let (app, _state) = run(&plan, &points).await;
    let answers = answer(&app, QUERY).await;
    assert_eq!(answers.len(), exact.len());
    for (labels, answered) in answers {
        let exact = exact[&labels["service"]];
        println!("exact {exact:.1}, answered {answered:.1}");
        assert!((answered - exact).abs() <= 0.05 * exact, "{labels:?}");
    }
}
