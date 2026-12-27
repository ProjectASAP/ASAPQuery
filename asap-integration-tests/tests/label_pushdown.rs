//! Label predicate pushdown: a raw read returns only the series its
//! `Scan`'s label predicates select, in ingestion runs (views built when a
//! window closes) and in query runs (raw data read at query time), and
//! `EngineOptions::label_pushdown = false` (`--no-label-pushdown`) reads
//! every series. The answers are the same either way: the executor applies
//! every predicate.

mod common;

use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::http::StatusCode;
use axum::Router;
use serde_json::Value;

/// Four jobs of four series each.
const JOBS: [&str; 4] = ["a", "b", "c", "d"];
const PER_JOB: usize = 4;

/// What a query's matchers select, for the rows its raw reads return.
#[derive(Clone, Copy, Debug)]
enum Selects {
    /// One job of four: a quarter of the rows.
    OneJob,
    /// No series: no row.
    Nothing,
    /// A matcher the store leaves to the executor (regular expression,
    /// negation): at most every row.
    LeftToTheExecutor,
}

const QUERIES: [(&str, Selects); 5] = [
    (
        r#"sum by (instance) (sum_over_time(data{job="a"}[1m]))"#,
        Selects::OneJob,
    ),
    (
        r#"sum by (instance) (sum_over_time(data{zone="x"}[1m]))"#,
        Selects::Nothing,
    ),
    (
        r#"sum by (instance) (sum_over_time(data{job=~"a|b"}[1m]))"#,
        Selects::LeftToTheExecutor,
    ),
    (
        r#"sum by (instance) (sum_over_time(data{job!="a"}[1m]))"#,
        Selects::LeftToTheExecutor,
    ),
    (
        r#"sum by (job) (sum_over_time(data{job!~"a|c"}[1m]))"#,
        Selects::LeftToTheExecutor,
    ),
];

/// The plan of `query` evaluated every 10 s over `data`, keeping raw data
/// (read at query time) or not (views built at ingestion).
fn plan_json(query: &str, raw_data_retained: bool) -> String {
    let series = JOBS.len() * PER_JOB;
    let workload = serde_json::from_value(serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": series as f64}},
          "sources": {"data": {"series_count": series, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let inputs = common::inputs(raw_data_retained);
    serde_json::to_string(&plan_workload(&workload, &inputs).unwrap().0).unwrap()
}

fn data_plane(plan: String, label_pushdown: bool) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        view_dir: None,
        label_pushdown,
        ..common::no_forward_options()
    };
    let state =
        Arc::new(DataPlane::with_options(plan, "http://127.0.0.1:1".into(), options).unwrap());
    (router(state.clone()), state)
}

/// One sample per second in `(0, to_s]` for every series, then a barrier
/// closing every window through `to_s`.
async fn write(app: &Router, to_s: i64) {
    let mut timeseries = Vec::new();
    for (j, job) in JOBS.iter().enumerate() {
        for i in 0..PER_JOB {
            let label = |name: &str, value: String| Label {
                name: name.into(),
                value,
            };
            timeseries.push(TimeSeries {
                labels: vec![
                    label("__name__", "data".into()),
                    label("instance", format!("i{i}")),
                    label("job", job.to_string()),
                ],
                samples: (1..=to_s)
                    .map(|s| Sample {
                        timestamp: s * 1000,
                        value: ((s * 7 + (j * PER_JOB + i) as i64) % 101) as f64,
                    })
                    .collect(),
            });
        }
    }
    common::remote_write(app, timeseries).await;
    common::barrier(app, to_s * 1000).await;
}

/// The raw read rows of the ingestion and query runs together: in the
/// reads' time ranges, and returned.
fn raw_read_rows(state: &DataPlane) -> (f64, f64) {
    let rows = |name: &str| {
        common::metric(state, &format!("asap_ingestion_{name} "))
            + common::metric(state, &format!("asap_query_{name} "))
    };
    (
        rows("raw_read_rows_in_time_range_total"),
        rows("raw_read_rows_returned_total"),
    )
}

/// An instant result's series, sorted, as text.
fn sorted_result(body: &Value) -> Vec<String> {
    let mut series: Vec<String> = body["data"]["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(ToString::to_string)
        .collect();
    series.sort();
    series
}

/// For each query, with views built at ingestion and with raw data read at
/// query time: without pushdown the raw reads return every row in their
/// time ranges; with it, a quarter for one job, none for a label no series
/// holds, and at most every row for matchers left to the executor. The
/// answers are the same with and without pushdown.
#[tokio::test(flavor = "multi_thread")]
async fn raw_reads_return_the_selected_series_with_the_same_answers() {
    for (query, selects) in QUERIES {
        for raw_data_retained in [false, true] {
            let plan = plan_json(query, raw_data_retained);
            let mut answers: Vec<Vec<String>> = Vec::new();
            for label_pushdown in [false, true] {
                let what = format!(
                    "{query}, raw data retained {raw_data_retained}, pushdown {label_pushdown}"
                );
                let (app, state) = data_plane(plan.clone(), label_pushdown);
                write(&app, 120).await;
                let (status, _, body) = common::get(&app, &common::instant_uri(query, 120)).await;
                assert_eq!(status, StatusCode::OK, "{what}: {body}");
                let (in_range, returned) = raw_read_rows(&state);
                assert!(in_range > 0.0, "{what}: no raw reads");
                match (label_pushdown, selects) {
                    (false, _) => assert_eq!(returned, in_range, "{what}"),
                    (true, Selects::OneJob) => {
                        assert_eq!(returned * JOBS.len() as f64, in_range, "{what}")
                    }
                    (true, Selects::Nothing) => assert_eq!(returned, 0.0, "{what}"),
                    (true, Selects::LeftToTheExecutor) => {
                        assert!(returned <= in_range, "{what}")
                    }
                }
                state.engine.stop();
                answers.push(sorted_result(&body));
            }
            assert_eq!(
                answers[0], answers[1],
                "{query}, raw data retained {raw_data_retained}: answers with and without pushdown"
            );
            let series = answers[0].len();
            match selects {
                Selects::OneJob => assert_eq!(series, PER_JOB, "{query}: {answers:?}"),
                Selects::Nothing => assert_eq!(series, 0, "{query}: {answers:?}"),
                Selects::LeftToTheExecutor => assert!(series > 0, "{query}: {answers:?}"),
            }
        }
    }
}
