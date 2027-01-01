//! How many raw samples the data plane keeps for queries that read them
//! directly (a plan with no view), and that the oldest time it must answer
//! is always answered.

mod common;

use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::IngestionOptions;
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::http::StatusCode;
use axum::Router;
use serde_json::json;

/// Needs the last second of samples (the sample interval).
const LATEST: &str = "quantile by (job) (0.5, data)";
/// Needs the last two minutes of samples of another metric.
const TWO_MINUTES: &str = "quantile_over_time(0.5, other[2m])";
const EXTRA_RETENTION_S: i64 = 10;
/// Series of each metric.
const SERIES: i64 = 3;

/// A data plane running `queries`, each every 10 s, from raw samples alone,
/// keeping samples `EXTRA_RETENTION_S` longer than they need.
fn data_plane(queries: &[&str]) -> (Router, Arc<DataPlane>) {
    let repeating: Vec<_> = queries
        .iter()
        .map(|query| {
            json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    let source = json!({"series_count": SERIES, "sample_interval": 1000,
        "metric_type": "gauge", "column_signs": {"value": "non_negative"}});
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": repeating},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 6.0}},
          "sources": {"data": source, "other": source}},
    }))
    .unwrap();
    let plan = plan_workload(&workload, &common::inputs(true)).unwrap().0;
    assert!(plan.materialized_views().unwrap().is_empty());
    let defaults = common::test_options();
    let options = EngineOptions {
        ingestion: IngestionOptions {
            view_retention_margin_ms: EXTRA_RETENTION_S as u64 * 1000,
            ..defaults.ingestion
        },
        ..defaults
    };
    let plan = serde_json::to_string(&plan).unwrap();
    let state = Arc::new(DataPlane::install(plan, options, None).unwrap());
    (router(state.clone()), state)
}

/// Writes each metric's samples at `time_s`, all of value `time_s`, and
/// waits until the watermark is there.
async fn write_second(app: &Router, metrics: &[&str], time_s: i64) {
    let label = |name: &str, value: String| Label {
        name: name.into(),
        value,
    };
    let timeseries = metrics
        .iter()
        .flat_map(|metric| (0..SERIES).map(move |index| (metric, index)))
        .map(|(metric, index)| TimeSeries {
            labels: vec![
                label("__name__", metric.to_string()),
                label("instance", index.to_string()),
                label("job", "a".into()),
            ],
            samples: vec![Sample {
                timestamp: time_s * 1000,
                value: time_s as f64,
            }],
        })
        .collect();
    common::remote_write(app, timeseries).await;
    common::barrier(app, time_s * 1000).await;
}

/// The status of `query` at `time_s`, and its one answered value.
async fn answer(app: &Router, query: &str, time_s: i64) -> (StatusCode, Option<f64>) {
    let (status, _, body) = common::get(app, &common::instant_uri(query, time_s)).await;
    let value = body["data"]["result"][0]["value"][1]
        .as_str()
        .map(|value| value.parse().unwrap());
    (status, value)
}

/// A plan that needs 1 s of samples, kept 10 s longer, holds about 11 s of
/// them, not up to a minute more. Checked at every second over two minutes,
/// so just before and after every pane is deleted: the oldest time it must
/// answer (10 s ago) is answered, and a time before the samples kept is
/// refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_that_needs_one_second_keeps_little_more_than_the_extra_time() {
    let (app, state) = data_plane(&[LATEST]);
    let mut most_samples = 0;
    for now_s in 1..=150 {
        write_second(&app, &["data"], now_s).await;
        most_samples = most_samples.max(common::metric(&state, "asap_raw_data_samples ") as i64);
        let oldest_s = now_s - EXTRA_RETENTION_S;
        if oldest_s >= 1 {
            assert_eq!(
                answer(&app, LATEST, oldest_s).await,
                (StatusCode::OK, Some(oldest_s as f64)),
                "the oldest time to answer, at {now_s} s"
            );
        }
        if oldest_s >= 5 {
            let (status, _) = answer(&app, LATEST, oldest_s - 3).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "at {now_s} s");
        }
    }
    // 11 s needed, a pane of at most a quarter of that, and the second
    // being written and the one evicted after the count.
    let seconds = most_samples / SERIES;
    assert!((11..=16).contains(&seconds), "{seconds} s of samples held");
}

/// Two metrics kept 11 s and 130 s share one pane width: the one kept
/// longer is answered over its whole two minutes up to 10 s ago, and
/// neither holds a minute more than it needs.
#[tokio::test(flavor = "multi_thread")]
async fn two_metrics_with_different_retentions_are_both_answered() {
    let (app, state) = data_plane(&[LATEST, TWO_MINUTES]);
    let mut most_samples = 0;
    for now_s in 1..=220 {
        write_second(&app, &["data", "other"], now_s).await;
        most_samples = most_samples.max(common::metric(&state, "asap_raw_data_samples ") as i64);
        let oldest_s = now_s - EXTRA_RETENTION_S;
        if oldest_s < 121 {
            continue;
        }
        assert_eq!(
            answer(&app, LATEST, oldest_s).await,
            (StatusCode::OK, Some(oldest_s as f64)),
            "at {now_s} s"
        );
        // The median of the 120 samples of (oldest_s - 120, oldest_s].
        assert_eq!(
            answer(&app, TWO_MINUTES, oldest_s).await,
            (StatusCode::OK, Some(oldest_s as f64 - 59.5)),
            "at {now_s} s"
        );
    }
    let seconds = most_samples / SERIES;
    assert!(
        (141..=151).contains(&seconds),
        "{seconds} s of samples held"
    );
}
