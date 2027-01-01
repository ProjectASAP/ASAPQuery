//! The result cache keeps a planned query's final answer at each
//! evaluation time: a repeated range request runs only the steps it has
//! not answered finally before, an instant query at a step's time reads
//! that step's answer, and an answer computed before its inputs were
//! complete is never served later.

mod common;

use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use tower::ServiceExt;

/// Answered from materialized views only (no raw samples kept).
const VIEWS_QUERY: &str = "sum by (job) (sum_over_time(data[10s]))";

/// The plan of `VIEWS_QUERY` every 10 s, requested as ranges of 30 s.
fn views_plan_json() -> String {
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": VIEWS_QUERY,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
            "range_evaluation": {"step_ms": 10000, "span_ms": 30000},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 2.0}},
          "sources": {"data": {"series_count": 2, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let plan = asap_data_plane_server::planning::plan_workload(&workload, &common::inputs(false))
        .unwrap()
        .0;
    serde_json::to_string(&plan).unwrap()
}

/// ProjectASAP/ASAPPlanner#509 Example 1 with raw data kept: its queries read raw samples at
/// query time.
const RAW_QUERY: &str = "sum by (job) (rate(http_requests_total[1m]))";

fn data_plane(plan_json: String, result_cache: bool) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        result_cache,
        ..common::test_options()
    };
    let state = Arc::new(DataPlane::install(plan_json, options, None).unwrap());
    (router(state.clone()), state)
}

/// Writes one sample per series of `metric` (two jobs) at each of
/// `times_ms`, then sets the event-time barrier at `barrier_ms`.
async fn write(app: &Router, metric: &str, times_ms: &[i64], barrier_ms: i64) {
    let timeseries = (0..2)
        .map(|series| TimeSeries {
            labels: [
                ("__name__", metric.to_string()),
                ("job", format!("job{series}")),
            ]
            .into_iter()
            .map(|(name, value)| Label {
                name: name.into(),
                value,
            })
            .collect(),
            samples: times_ms
                .iter()
                .map(|&timestamp| Sample {
                    timestamp,
                    value: (timestamp / 1000 * (series + 1)) as f64,
                })
                .collect(),
        })
        .collect();
    common::remote_write(app, timeseries).await;
    common::barrier(app, barrier_ms).await;
}

/// The JSON body of GET `uri`, which must answer 200.
async fn get(app: &Router, uri: String) -> Value {
    let (status, _, body) = common::get(app, &uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

fn range_uri(query: &str, start_s: i64, end_s: i64, step_s: i64) -> String {
    format!(
        "/api/v1/query_range?query={}&start={start_s}&end={end_s}&step={step_s}",
        form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>()
    )
}

fn step_runs(state: &DataPlane) -> u64 {
    common::metric(state, "asap_phase_runs_total{phase=\"query_range_step\"") as u64
}

/// A repeated range request runs none of its final steps again and
/// answers what it answered the first time, which is what a data plane
/// without the cache answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_range_request_runs_only_the_steps_not_cached() {
    let (app, state) = data_plane(views_plan_json(), true);
    let times: Vec<i64> = (1..=60).map(|s| s * 1000).collect();
    write(&app, "data", &times, 60_000).await;
    let first = get(&app, range_uri(VIEWS_QUERY, 30, 60, 10)).await;
    assert_eq!(step_runs(&state), 4);
    let second = get(&app, range_uri(VIEWS_QUERY, 30, 60, 10)).await;
    assert_eq!(step_runs(&state), 4, "every step came from the cache");
    assert_eq!(
        common::metric(&state, "asap_range_query_steps_cached_total") as u64,
        4
    );
    assert_eq!(first, second);
    let (uncached_app, uncached) = data_plane(views_plan_json(), false);
    write(&uncached_app, "data", &times, 60_000).await;
    assert_eq!(
        first,
        get(&uncached_app, range_uri(VIEWS_QUERY, 30, 60, 10)).await
    );
    get(&uncached_app, range_uri(VIEWS_QUERY, 30, 60, 10)).await;
    assert_eq!(step_runs(&uncached), 8, "without the cache every step runs");
}

/// An instant query at a range step's time reads that step's answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_instant_query_reads_the_range_step_at_its_time() {
    let (app, state) = data_plane(views_plan_json(), true);
    let times: Vec<i64> = (1..=60).map(|s| s * 1000).collect();
    write(&app, "data", &times, 60_000).await;
    let range = get(&app, range_uri(VIEWS_QUERY, 30, 60, 10)).await;
    let hits = common::metric(&state, "asap_result_cache_hits_total") as u64;
    let instant = get(&app, common::instant_uri(VIEWS_QUERY, 40)).await;
    assert_eq!(
        common::metric(&state, "asap_result_cache_hits_total") as u64,
        hits + 1
    );
    assert_eq!(
        common::metric(&state, "asap_phase_runs_total{phase=\"query\",") as u64,
        0,
        "the instant query did not run"
    );
    let instant = instant["data"]["result"].as_array().unwrap();
    assert_eq!(instant.len(), 2);
    for sample in instant {
        let series = range["data"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["metric"] == sample["metric"])
            .unwrap();
        assert!(series["values"]
            .as_array()
            .unwrap()
            .contains(&json!([40.0, sample["value"][1]])));
    }
}

/// A step after the watermark, whose raw samples may still arrive, is
/// answered but not kept: once its samples arrive, the next request runs
/// it again and answers with them.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_answered_before_its_samples_arrived_runs_again() {
    let (app, state) = data_plane(common::plan_json("example1", true), true);
    let early: Vec<i64> = (1..=16).map(|s| s * 15_000).collect();
    write(&app, "http_requests_total", &early, 240_000).await;
    let before = get(&app, range_uri(RAW_QUERY, 240, 300, 60)).await;
    assert_eq!(step_runs(&state), 2);
    let late: Vec<i64> = (17..=20).map(|s| s * 15_000).collect();
    write(&app, "http_requests_total", &late, 300_000).await;
    let after = get(&app, range_uri(RAW_QUERY, 240, 300, 60)).await;
    assert_eq!(
        step_runs(&state),
        3,
        "the step at 240 s came from the cache, the one at 300 s ran again"
    );
    let value_at = |body: &Value, time_s: f64| -> Vec<Value> {
        body["data"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|s| s["values"].as_array().unwrap().clone())
            .filter(|v| v[0] == json!(time_s))
            .collect()
    };
    assert_eq!(value_at(&before, 240.0), value_at(&after, 240.0));
    assert_ne!(value_at(&before, 300.0), value_at(&after, 300.0));
    // What a data plane that never answered early answers.
    let (fresh_app, _) = data_plane(common::plan_json("example1", true), false);
    let all: Vec<i64> = (1..=20).map(|s| s * 15_000).collect();
    write(&fresh_app, "http_requests_total", &all, 300_000).await;
    assert_eq!(
        after,
        get(&fresh_app, range_uri(RAW_QUERY, 240, 300, 60)).await
    );
}

/// A step whose window reaches raw samples already evicted is refused, not
/// answered from the samples left (a partial window), and not kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_reaching_evicted_samples_is_refused() {
    let (app, state) = data_plane(common::plan_json("example1", true), true);
    let times: Vec<i64> = (1..=40).map(|s| s * 15_000).collect();
    write(&app, "http_requests_total", &times, 600_000).await;
    // The barrier evicts the samples the 1m lookback no longer reaches;
    // a later write runs after that eviction on every shard.
    write(&app, "http_requests_total", &[600_000], 600_000).await;
    let response = app
        .clone()
        .oneshot(
            Request::get(common::instant_uri(RAW_QUERY, 120))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        common::metric(&state, "asap_result_cache_entries") as u64,
        0,
        "nothing cached"
    );
}

/// A late sample merged into a committed window makes the cached answers
/// that read the window stale: the next request computes them again and
/// answers what a data plane that got the sample on time answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_merge_drops_the_cached_answers_reading_its_window() {
    let all: Vec<i64> = (1..=60).map(|s| s * 1000).collect();
    let (app, _) = data_plane(views_plan_json(), true);
    write(&app, "data", &all, 60_000).await;
    let on_time = get(&app, range_uri(VIEWS_QUERY, 30, 60, 10)).await;

    let (app, state) = data_plane(views_plan_json(), true);
    let without_25s: Vec<i64> = all.iter().copied().filter(|&t| t != 25_000).collect();
    write(&app, "data", &without_25s, 60_000).await;
    let before = get(&app, range_uri(VIEWS_QUERY, 30, 60, 10)).await;
    assert_ne!(before, on_time);
    assert_eq!(get(&app, range_uri(VIEWS_QUERY, 30, 60, 10)).await, before);
    assert_eq!(step_runs(&state), 4, "the repeat came from the cache");
    // The window (20, 30] is closed: the samples at 25 s merge into it.
    write(&app, "data", &[25_000], 60_000).await;
    let after = get(&app, range_uri(VIEWS_QUERY, 30, 60, 10)).await;
    assert_eq!(after, on_time);
    assert!(step_runs(&state) > 4, "the stale steps ran again");
}

/// A sample at or before the watermark already published comes too late:
/// answers at times the watermark has passed are final (kept in the result
/// cache), so it is dropped and counted rather than changing what a data
/// plane without the cache would answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_sample_behind_the_watermark_does_not_change_final_answers() {
    let times: Vec<i64> = (1..=16).map(|s| s * 15_000).collect();
    let mut answers = Vec::new();
    for result_cache in [true, false] {
        let (app, state) = data_plane(common::plan_json("example1", true), result_cache);
        write(&app, "http_requests_total", &times, 240_000).await;
        let first = get(&app, common::instant_uri(RAW_QUERY, 240)).await;
        // Within the query's 1m lookback, so not yet evicted.
        write(&app, "http_requests_total", &[230_000], 240_000).await;
        let second = get(&app, common::instant_uri(RAW_QUERY, 240)).await;
        assert_eq!(first, second, "result cache {result_cache}");
        assert_eq!(state.engine.stats().samples_dropped_late, 2);
        answers.push(second);
    }
    assert_eq!(answers[0], answers[1]);
}

/// A plan that reads only raw samples keeps them for one refresh, so a
/// dashboard's older steps come from the result cache. However long the
/// range, once the cache holds one span, every refresh is answered: here
/// 1 h at 60 s steps, refreshed every 60 s and opened after 1 h of data.
#[tokio::test(flavor = "multi_thread")]
async fn a_refreshed_range_over_raw_samples_is_answered_once_one_span_is_cached() {
    const QUERY: &str = "max by (job) (data)";
    const SPAN_S: i64 = 3_600;
    const STEP_S: i64 = 60;
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": QUERY,
            "demand": {"fixed_interval_at": {"interval": STEP_S * 1_000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
            "range_evaluation": {"step_ms": STEP_S * 1_000, "span_ms": SPAN_S * 1_000},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 2.0 / 15.0}},
          "sources": {"data": {"series_count": 2, "sample_interval": 15000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let plan = asap_data_plane_server::planning::plan_workload(&workload, &common::inputs(true))
        .unwrap()
        .0;
    assert!(
        plan.materialized_views().unwrap().is_empty(),
        "the plan reads raw samples only"
    );
    let (app, _) = data_plane(serde_json::to_string(&plan).unwrap(), true);
    let samples = |from_s: i64, to_s: i64| -> Vec<i64> {
        (from_s / 15 + 1..=to_s / 15).map(|n| n * 15_000).collect()
    };
    write(&app, "data", &samples(0, SPAN_S), SPAN_S * 1_000).await;
    let steps_per_span = SPAN_S / STEP_S;
    for refresh in 0..=steps_per_span + 30 {
        let now_s = SPAN_S + refresh * STEP_S;
        if refresh > 0 {
            write(&app, "data", &samples(now_s - STEP_S, now_s), now_s * 1_000).await;
        }
        let uri = range_uri(QUERY, now_s - SPAN_S, now_s, STEP_S);
        let (status, _, body) = common::get(&app, &uri).await;
        if refresh < steps_per_span {
            continue;
        }
        assert_eq!(status, StatusCode::OK, "refresh {refresh}: {body}");
        let result = body["data"]["result"].as_array().unwrap();
        assert_eq!(result.len(), 2);
        for series in result {
            // `write` gives job0 the value `t` and job1 `2 t` at `t` s.
            let scale = if series["metric"]["job"] == "job0" {
                1
            } else {
                2
            };
            let expected: Vec<Value> = (0..=steps_per_span)
                .map(|step| now_s - SPAN_S + step * STEP_S)
                .map(|t| json!([t as f64, (t * scale).to_string()]))
                .collect();
            assert_eq!(series["values"], json!(expected), "refresh {refresh}");
        }
    }
}

/// A late sample changes a view's window, and an answer that read only raw
/// samples of a plan with that view stays kept: here its raw samples are
/// evicted, so dropping the answer would refuse the repeated query.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_merge_keeps_the_cached_answers_that_read_no_view() {
    const RAW: &str = "max by (job) (data)";
    const VIEW: &str = "sum by (job) (sum_over_time(other[5m]))";
    let entry = |query: &str| {
        json!({
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 60_000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        })
    };
    let source = json!({"series_count": 2, "sample_interval": 1000,
        "metric_type": "gauge", "column_signs": {"value": "non_negative"}});
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [entry(RAW), entry(VIEW)]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 4.0}},
          "sources": {"data": source, "other": source}},
    }))
    .unwrap();
    let plan = asap_data_plane_server::planning::plan_workload(&workload, &common::inputs(true))
        .unwrap()
        .0;
    let (app, state) = data_plane(serde_json::to_string(&plan).unwrap(), true);
    let every_second = |from_s: i64, to_s: i64| (from_s..=to_s).map(|s| s * 1000);
    let data: Vec<i64> = every_second(1, 600).collect();
    write(&app, "data", &data, 0).await;
    let without_595s: Vec<i64> = every_second(1, 600).filter(|&t| t != 595_000).collect();
    write(&app, "other", &without_595s, 600_000).await;
    let raw = get(&app, common::instant_uri(RAW, 600)).await;
    let view = get(&app, common::instant_uri(VIEW, 600)).await;

    write(&app, "other", &[595_000], 600_000).await;
    assert_eq!(state.engine.stats().samples_merged_late, 2);
    assert_ne!(get(&app, common::instant_uri(VIEW, 600)).await, view);
    // The raw samples that the answer at 600 s was read from are evicted.
    let later: Vec<i64> = every_second(601, 900).collect();
    write(&app, "data", &later, 900_000).await;
    write(&app, "data", &[901_000], 900_000).await;
    assert_eq!(get(&app, common::instant_uri(RAW, 600)).await, raw);
}
