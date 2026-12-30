//! Label predicate pushdown: a raw read returns only the series its
//! `Scan`'s label predicates select, in ingestion runs (views built when a
//! window closes) and in query runs (raw data read at query time), and
//! `EngineOptions::label_pushdown = false` (`storage.label_pushdown`) reads
//! every series. The answers are the same either way: the executor applies
//! every predicate. The data planes run several ingest shards, so each read
//! takes the union of the shards' raw data.

mod common;

use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::{plan_workload, SqlTable};
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

/// Five groups of four series each: four jobs, and series without a
/// `job` label (`""`).
const JOBS: [&str; 5] = ["a", "b", "c", "d", ""];
const PER_JOB: usize = 4;

/// What a query's matchers select, for the rows its raw reads return.
#[derive(Clone, Copy, Debug)]
enum Selects {
    /// One group of five: a fifth of the rows.
    OneGroup,
    /// No series: no row.
    Nothing,
    /// A matcher the store leaves to the executor (regular expression,
    /// negation): every row.
    LeftToTheExecutor,
}

const QUERIES: [(&str, Selects); 7] = [
    (
        r#"sum by (instance) (sum_over_time(data{job="a"}[1m]))"#,
        Selects::OneGroup,
    ),
    // The series without a `job` read it as `""`.
    (
        r#"sum by (instance) (sum_over_time(data{job=""}[1m]))"#,
        Selects::OneGroup,
    ),
    (
        r#"sum by (instance) (sum_over_time(data{zone="x"}[1m]))"#,
        Selects::Nothing,
    ),
    // Values compare case-sensitively.
    (
        r#"sum by (instance) (sum_over_time(data{job="A"}[1m]))"#,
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
        ingest_threads: 4,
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
            let mut labels = vec![
                label("__name__", "data".into()),
                label("instance", format!("i{i}")),
            ];
            if !job.is_empty() {
                labels.push(label("job", job.to_string()));
            }
            timeseries.push(TimeSeries {
                labels,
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

/// Asserts that more than one ingest shard holds raw samples, so a read
/// takes the union of several shards' data.
fn assert_spread_over_shards(state: &DataPlane, what: &str) {
    let per_shard = state.engine.snapshot().raw_samples_per_shard();
    let holding = per_shard.iter().filter(|&&samples| samples > 0).count();
    assert!(holding > 1, "{what}: raw samples per shard {per_shard:?}");
}

/// Checks one data plane's raw read counters against what its query selects.
fn check_rows(state: &DataPlane, label_pushdown: bool, selects: Selects, what: &str) {
    let (in_range, returned) = raw_read_rows(state);
    assert!(in_range > 0.0, "{what}: no raw reads");
    match (label_pushdown, selects) {
        (false, _) | (true, Selects::LeftToTheExecutor) => {
            assert_eq!(returned, in_range, "{what}")
        }
        (true, Selects::OneGroup) => assert_eq!(returned * JOBS.len() as f64, in_range, "{what}"),
        (true, Selects::Nothing) => assert_eq!(returned, 0.0, "{what}"),
    }
}

/// For each query, with views built at ingestion and with raw data read at
/// query time: without pushdown the raw reads return every row in their
/// time ranges; with it, a fifth for one group, none for a value no series
/// holds, and every row for matchers left to the executor (so `=~`, `!=`
/// and `!~` are not pushed down). The answers are the same with and
/// without pushdown.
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
                check_rows(&state, label_pushdown, selects, &what);
                if raw_data_retained {
                    assert_spread_over_shards(&state, &what);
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
                Selects::OneGroup => assert_eq!(series, PER_JOB, "{query}: {answers:?}"),
                Selects::Nothing => assert_eq!(series, 0, "{query}: {answers:?}"),
                Selects::LeftToTheExecutor => assert!(series > 0, "{query}: {answers:?}"),
            }
        }
    }
}

/// The SQL `WHERE job = 'a'` over the table `data` (label columns
/// `instance` and `job`), raw data read at query time: the read returns job
/// `a`'s rows only with pushdown, every row without, and the answers are
/// the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_sql_where_on_a_label_column_reads_the_selected_series() {
    let query = "SELECT instance, SUM(value) FROM data WHERE job = 'a' \
                 AND time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY instance";
    let series = JOBS.len() * PER_JOB;
    let workload = serde_json::from_value(serde_json::json!({
        "query_workload": {"language": {"sql": "clickhouse_sql"}, "repeating_queries": [{
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": series as f64}},
          "sources": {"data": {"series_count": series, "sample_interval": 1000,
            "metric_type": "gauge"}}},
    }))
    .unwrap();
    let tables: Vec<SqlTable> = serde_json::from_value(serde_json::json!([
        {"name": "data", "time_column": "time", "label_columns": ["instance", "job"]}
    ]))
    .unwrap();
    let mut inputs = common::inputs(true);
    inputs.sql_tables = tables;
    let plan = serde_json::to_string(&plan_workload(&workload, &inputs).unwrap().0).unwrap();
    let mut answers = Vec::new();
    for label_pushdown in [false, true] {
        let what = format!("SQL, pushdown {label_pushdown}");
        let (app, state) = data_plane(plan.clone(), label_pushdown);
        write(&app, 120).await;
        // The query at evaluation time 120 s: `NOW()` written as that time.
        let at_120_s = query.replace("NOW()", "'1970-01-01 00:02:00'");
        let request = Request::post("/clickhouse/query?default_format=TSV")
            .body(Body::from(at_120_s))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body = String::from_utf8_lossy(&body).into_owned();
        assert_eq!(status, StatusCode::OK, "{what}: {body}");
        check_rows(&state, label_pushdown, Selects::OneGroup, &what);
        assert_spread_over_shards(&state, &what);
        state.engine.stop();
        let mut rows: Vec<&str> = body.lines().collect();
        rows.sort();
        assert_eq!(rows.len(), PER_JOB, "{what}: {body}");
        answers.push(rows.join("\n"));
    }
    assert_eq!(
        answers[0], answers[1],
        "SQL answers with and without pushdown"
    );
}
