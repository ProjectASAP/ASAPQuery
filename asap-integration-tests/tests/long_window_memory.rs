//! A long window over one series reads every stored window of its view
//! and holds them while it merges (counter states merge in time order).
//! Read back from the view files, those windows share their segment's
//! text dictionary, which holds the series identities of every view in
//! the segment. The query run is charged for the windows it reads, not
//! for that dictionary once per window: `increase(m[90d])` over a day of
//! one-minute windows of one series answers under a 32 MiB run memory
//! limit while the segment's texts take several megabytes.

mod common;

use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestionOptions, WallClock};
use asap_ingest_prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

const LONG: &str = "increase(requests_total[90d])";
/// The same shape over many series: its views share a refresh group and
/// a retention with `LONG`'s, so their windows are written to the same
/// segments, whose texts then hold every one of its series identities.
const WIDE: &str = "increase(sessions_total[90d])";
const WIDE_SERIES: usize = 20_000;
const DAY_MS: i64 = 86_400_000;

/// Both queries every minute over one-minute windows, planned without
/// wider levels: each `[90d]` window merges every one-minute window of the
/// range, the plan a long window read rarely gets (a level cover reads few
/// windows and would hide the charge).
fn plan() -> String {
    let query = |query: &str| {
        json!({
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
              "accuracy_scope": "whole_result"}},
            "predictability": {"predictable": {"known_at": null}},
        })
    };
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [query(LONG), query(WIDE)]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 100.0}},
          "sources": {
            "requests_total": {"series_count": 1, "sample_interval": 15000,
              "metric_type": "counter", "column_signs": {"value": "non_negative"}},
            "sessions_total": {"series_count": WIDE_SERIES, "sample_interval": 60000,
              "metric_type": "counter", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    serde_json::to_string(
        &plan_workload(&workload, &common::inputs_without_levels(false))
            .unwrap()
            .0,
    )
    .unwrap()
}

/// A data plane with a 32 MiB run memory limit; with `view_dir`, every
/// window is read back from one segment (no window cache, segments of two
/// days), else every window stays in memory.
fn data_plane(plan: &str, view_dir: Option<std::path::PathBuf>) -> Router {
    let tiered = view_dir.is_some();
    let options = EngineOptions {
        clock: WallClock::stopped(),
        no_forward: true,
        result_cache: false,
        run_memory_limit_bytes: 32 << 20,
        view_dir,
        view_cache_max_bytes: tiered.then_some(0),
        view_segment_ms: 2 * DAY_MS,
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(0),
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    };
    let state = Arc::new(
        DataPlane::with_options(plan.into(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    router(state)
}

fn series(name: &str, instance: String, samples: Vec<Sample>) -> TimeSeries {
    TimeSeries {
        labels: vec![
            Label {
                name: "__name__".into(),
                value: name.into(),
            },
            Label {
                name: "instance".into(),
                value: instance,
            },
        ],
        samples,
    }
}

async fn post(app: &Router, uri: String, body: Vec<u8>, expected: StatusCode) {
    let response = app
        .clone()
        .oneshot(Request::post(uri).body(Body::from(body)).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), expected);
}

/// A day of the counter, a sample every 15 s; one sample of each wide
/// series (an instance name of 100 characters) in the first minute.
async fn write(app: &Router) {
    let wide = (0..WIDE_SERIES)
        .map(|i| {
            series(
                "sessions_total",
                format!("{i:0>100}"),
                vec![Sample {
                    timestamp: 30_000,
                    value: 1.0,
                }],
            )
        })
        .collect();
    let write = |timeseries| encode(&WriteRequest { timeseries });
    post(
        app,
        "/api/v1/write".into(),
        write(wide),
        StatusCode::NO_CONTENT,
    )
    .await;
    for hour in 0..24_i64 {
        let samples = (1..=240)
            .map(|k| {
                let timestamp = hour * 3_600_000 + k * 15_000;
                Sample {
                    timestamp,
                    value: (timestamp / 15_000) as f64,
                }
            })
            .collect();
        let counter = vec![series("requests_total", "a".into(), samples)];
        post(
            app,
            "/api/v1/write".into(),
            write(counter),
            StatusCode::NO_CONTENT,
        )
        .await;
    }
    post(
        app,
        format!("/api/v1/precompute/watermark?time_ms={DAY_MS}"),
        Vec::new(),
        StatusCode::OK,
    )
    .await;
}

/// The answer to `LONG` at the end of the day.
async fn answer(app: &Router) -> Value {
    let uri = format!(
        "/api/v1/query?query={}&time={}",
        form_urlencoded::byte_serialize(LONG.as_bytes()).collect::<String>(),
        DAY_MS / 1000
    );
    let response = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    body["data"]["result"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_window_over_one_series_answers_from_view_files_in_a_small_run() {
    let plan = plan();
    let control = data_plane(&plan, None);
    write(&control).await;
    let expected = answer(&control).await;
    assert_eq!(expected.as_array().map(Vec::len), Some(1), "{expected}");

    let dir = std::env::temp_dir().join(format!("asap-long-window-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let tiered = data_plane(&plan, Some(dir.clone()));
    write(&tiered).await;
    assert_eq!(answer(&tiered).await, expected);
    let _ = std::fs::remove_dir_all(&dir);
}
