//! A server whose queries and closed windows aggregate on several threads
//! answers what one with a single thread per pool does, and its pools'
//! other threads do take part.

mod common;

use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::http::StatusCode;
use serde_json::{json, Value};

const QUERIES: [&str; 3] = [
    "sum by (job) (sum_over_time(data[1h]))",
    "max by (job) (max_over_time(data[30m]))",
    "max by (job) (quantile_over_time(0.9, data[30m]))",
];
/// Enough that the merge of a few windows is split.
const SERIES: usize = 6_000;
const END_S: i64 = 3_600;

fn plan_json() -> String {
    let query = |text: &str| {
        json!({
            "query": text,
            "demand": {"fixed_interval_at": {"interval": 60_000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                "accuracy_scope": "whole_result"}},
            "predictability": {"predictable": {"known_at": null}},
        })
    };
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql",
            "repeating_queries": QUERIES.map(query)},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": SERIES as f64 / 60.0}},
            "sources": {"data": {"series_count": SERIES, "sample_interval": 60_000,
                "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let (plan, _) = plan_workload(&workload, &common::inputs(false)).unwrap();
    serde_json::to_string(&plan).unwrap()
}

/// The sum of the `/metrics` values of the lines containing every one of
/// `parts`.
fn total(state: &DataPlane, parts: &[&str]) -> f64 {
    state
        .engine
        .render_metrics()
        .lines()
        .filter(|line| parts.iter().all(|part| line.contains(part)))
        .map(|line| line.rsplit(' ').next().unwrap().parse::<f64>().unwrap())
        .sum()
}

/// Whether phase `phase` used more CPU time than the threads named
/// `workers` have used for anything: only other threads can have used it.
fn helped(state: &DataPlane, phase: &str, workers: &str) -> bool {
    let phase = format!("phase=\"{phase}\"");
    let workers = format!("thread=\"{workers}-");
    let of_phase = total(state, &["asap_phase_cpu_seconds_total", &phase]);
    let of_workers = total(state, &["asap_thread_cpu_seconds_total", &workers]);
    assert!(of_phase > 0.0 && of_workers > 0.0);
    of_phase > of_workers
}

/// The answers of `QUERIES` with `threads` threads per pool, and whether
/// other threads helped the query runs and the closed windows' runs.
async fn answers(plan: &str, threads: usize) -> (Vec<Vec<(String, f64)>>, bool, bool) {
    let options = EngineOptions {
        ingest_threads: 1,
        precompute_threads: threads,
        query_threads: threads,
        result_cache: false,
        ..common::no_forward_options()
    };
    let state = DataPlane::with_options(plan.into(), "http://127.0.0.1:1".into(), options);
    let state = Arc::new(state.unwrap());
    let app = router(state.clone());
    for minute in 1..=END_S / 60 {
        let timeseries = (0..SERIES)
            .map(|series| TimeSeries {
                labels: [
                    ("__name__", "data".to_string()),
                    ("instance", format!("i{series}")),
                    ("job", format!("job{}", series % 7)),
                ]
                .map(|(name, value)| Label {
                    name: name.into(),
                    value,
                })
                .into(),
                // Not whole, so that the order of addition shows in a sum.
                samples: vec![Sample {
                    timestamp: minute * 60_000,
                    value: ((minute * 31 + series as i64) % 1_000) as f64 / 7.0,
                }],
            })
            .collect();
        common::remote_write(&app, timeseries).await;
    }
    common::barrier(&app, END_S * 1_000).await;
    assert_eq!(state.engine.stats().windows_failed, 0);
    let mut answers = Vec::new();
    for query in QUERIES {
        let uri = common::instant_uri(query, END_S);
        let (status, _, body): (_, _, Value) = common::get(&app, &uri).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        answers.push(common::per_job(&body));
    }
    let queries_helped = helped(&state, "query", "query");
    // With one thread, the committer computes the windows itself.
    let windows_helped = threads > 1 && helped(&state, "precompute", "precompute");
    (answers, queries_helped, windows_helped)
}

/// The same plan and samples on servers with 1 and with 4 threads per pool:
/// equal answers to the last bit, and only the second uses other threads
/// inside a run, for queries (merges of windows per series) and for closed
/// windows (the wider window levels).
#[tokio::test(flavor = "multi_thread")]
async fn aggregates_on_several_threads_answer_as_on_one() {
    let plan = plan_json();
    assert!(plan.contains("SummaryMergeWindows"), "no wider level");
    let (one, ..) = answers(&plan, 1).await;
    assert!(one.iter().all(|jobs| jobs.len() == 7), "{one:?}");
    let (four, queries_helped, windows_helped) = answers(&plan, 4).await;
    assert_eq!(four, one);
    assert!(
        queries_helped && windows_helped,
        "{queries_helped} {windows_helped}"
    );
}
