//! Latency of one instant query, in process, for the two shapes where a
//! query pays most per series or per window: a wide answer
//! (`rate(wide[1m])` over `WIDE` series, default 2,500, also compared with
//! 0 and summed by two labels) and a long window (`avg_over_time(long[7d])`
//! over `LONG` series, default 100, which merges a week of 1-minute
//! windows). Plans the queries (no raw data kept), sends a sample per
//! series every `SCRAPE` seconds (7 days of `long`, the last 10 minutes of
//! `wide`), closes the windows with an event-time barrier, then requests
//! each query `REPEAT` times one after another, result cache off and
//! windows kept decoded, and prints each query's latency (min, median,
//! max) and the CPU of every thread per request.
//!
//! `LABELS=N` gives each series N more labels (default 8) of 24-byte
//! values, as exporters' series carry; `NO_LEVELS=1` plans without window
//! levels, so the long window merges each 1-minute window one by one.
//! `ONLY=text` requests only the queries containing `text`.
//! `QUERY_THREADS=N` (default one per core) sets the server's
//! `--query-threads`, which bounds the threads one aggregate uses.
//!
//! `cargo run --release -p asap-data-plane-server --example query_latency_bench -- [WIDE] [LONG] [SCRAPE] [REPEAT]`

/// The data plane's allocator, as `main.rs` sets it.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::sync::Arc;
use std::time::Instant;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::{plan_workload, DeploymentInputs};
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestionOptions, WallClock};
use asap_ingest_prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};
use asap_query_engine::EXECUTION_HEADER;
use asap_self_instrumentation::thread_cpu_seconds;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use tower::ServiceExt;

const WINDOW_MS: i64 = 60_000;
const LONG_SPAN_MS: i64 = 7 * 24 * 3_600_000;
const WIDE_SPAN_MS: i64 = 10 * 60_000;
/// The last window's end: a fixed instant (2027-01-15T08:00:00Z), so every
/// run feeds and queries the same times; the engine's clock stands just
/// after it.
const END_MS: i64 = 1_800_000_000_000;
const QUERIES: [&str; 4] = [
    "rate(wide[1m])",
    "rate(wide[1m]) > bool 0",
    "sum by (job, zone) (rate(wide[1m]))",
    "avg_over_time(long[7d])",
];

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let wide: usize = args.get(1).map_or(2_500, |a| a.parse().unwrap());
    let long: usize = args.get(2).map_or(100, |a| a.parse().unwrap());
    let scrape_ms: i64 = args.get(3).map_or(15, |a| a.parse::<i64>().unwrap()) * 1000;
    let repeat: usize = args.get(4).map_or(20, |a| a.parse().unwrap());
    assert!(repeat > 0, "REPEAT must be at least 1");

    let source = |series: usize, metric_type: &str| {
        serde_json::json!({
            "series_count": series,
            "metric_type": metric_type,
            "column_signs": {"value": "non_negative"},
            "sample_interval": scrape_ms,
        })
    };
    let query = |text: &str| {
        serde_json::json!({
            "query": text,
            "demand": {"fixed_interval_at": {"interval": WINDOW_MS, "evaluation_phase": 0}},
            "requirements": {
                "accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                             "accuracy_scope": "whole_result"},
                "max_latency_ms": null
            },
            "predictability": {"predictable": {"known_at": null}}
        })
    };
    let workload = serde_json::json!({
        "query_workload": {
            "language": "promql",
            "query_batch": null,
            "repeating_queries": QUERIES.iter().map(|q| query(q)).collect::<Vec<_>>(),
        },
        "data_workload": {
            "arrival": {"ingesting": {
                "rows_per_second": (wide + long) as f64 * 1000.0 / scrape_ms as f64
            }},
            "sources": {"wide": source(wide, "counter"), "long": source(long, "gauge")}
        }
    });
    let workload = serde_json::from_value(workload).unwrap();
    let extra_labels: usize = std::env::var("LABELS").map_or(8, |v| v.parse().unwrap());
    let no_levels = std::env::var("NO_LEVELS").is_ok_and(|v| v == "1");
    let mut inputs = DeploymentInputs::default();
    inputs.deployment_capabilities.raw_data_retained = false;
    if no_levels {
        inputs.deployment_capabilities.excluded_candidates = serde_json::from_value(
            serde_json::json!([{"operator": "SummaryMergeWindows"}, {"operator": "TimeRangeCover"}]),
        )
        .unwrap();
    }
    let (plan, _) = plan_workload(&workload, &inputs).unwrap();
    println!(
        "plan: {} views{}; wide {wide} series, long {long} series, {} labels each, a \
         sample every {} s",
        plan.materialized_views().unwrap().len(),
        if no_levels { " (no window levels)" } else { "" },
        extra_labels + 4,
        scrape_ms / 1000,
    );

    let end_ms = END_MS;
    let start_ms = end_ms - LONG_SPAN_MS - 5 * WINDOW_MS;
    let options = EngineOptions {
        ingestion: IngestionOptions {
            stream_start_ms: Some(start_ms),
            ..IngestionOptions::default()
        },
        // The barrier must not pass the engine's wall clock.
        clock: WallClock::manual(end_ms + 2 * WINDOW_MS),
        no_forward: true,
        result_cache: false,
        query_threads: std::env::var("QUERY_THREADS")
            .map_or(EngineOptions::default().query_threads, |threads| {
                threads.parse().unwrap()
            }),
        // Every window stays decoded in memory, whatever memory limit the
        // host's cgroup sets: no cold decode is timed.
        view_cache_idle_ms: Some(0),
        view_cache_max_bytes: Some(u64::MAX),
        ..EngineOptions::default()
    };
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(&plan).unwrap(),
            "http://127.0.0.1:1".into(),
            options,
        )
        .unwrap(),
    );
    let app = router(state.clone());
    let labels = |metric: &str, series: usize| -> Vec<Vec<Label>> {
        (0..series)
            .map(|i| {
                [
                    ("__name__".to_string(), metric.to_string()),
                    ("instance".to_string(), format!("host-{i}.example:9100")),
                    ("job".to_string(), format!("job{}", i % 16)),
                    ("zone".to_string(), format!("zone-{}", i % 3)),
                ]
                .into_iter()
                .chain((0..extra_labels).map(|l| {
                    (
                        format!("label_{l}"),
                        format!("value-{l:02}-{:015}", i % (7 + l)),
                    )
                }))
                .map(|(name, value)| Label { name, value })
                .collect()
            })
            .collect()
    };
    let (wide_labels, long_labels) = (labels("wide", wide), labels("long", long));

    let fed = Instant::now();
    let mut timestamp = start_ms + scrape_ms;
    while timestamp <= end_ms {
        let mut series = vec![&long_labels];
        if timestamp > end_ms - WIDE_SPAN_MS {
            series.push(&wide_labels);
        }
        send(&app, &series, timestamp).await;
        timestamp += scrape_ms;
    }
    barrier(&app, end_ms).await;
    println!(
        "fed and refreshed {:.1} days of samples in {:.1} s",
        (end_ms - start_ms) as f64 / 8.64e7,
        fed.elapsed().as_secs_f64()
    );

    let only = std::env::var("ONLY").unwrap_or_default();
    for query in QUERIES.into_iter().filter(|query| query.contains(&only)) {
        // The first request decodes nothing more (windows stay cached) but
        // warms the allocator; it is not counted.
        instant(&app, query, end_ms).await;
        let mut latencies_ms = Vec::with_capacity(repeat);
        let mut series = 0;
        let cpu_before: f64 = thread_cpu_seconds().values().sum();
        for _ in 0..repeat {
            let started = Instant::now();
            series = instant(&app, query, end_ms).await;
            latencies_ms.push(started.elapsed().as_secs_f64() * 1e3);
        }
        let cpu_ms = (thread_cpu_seconds().values().sum::<f64>() - cpu_before) * 1e3;
        latencies_ms.sort_by(f64::total_cmp);
        println!(
            "{query:<28} {series:>5} series  min {:>8.1}  p50 {:>8.1}  max {:>8.1} ms, \
             {:>8.1} ms CPU per request",
            latencies_ms[0],
            // The median: the mean of the two middle values for an even count.
            (latencies_ms[(repeat - 1) / 2] + latencies_ms[repeat / 2]) / 2.0,
            latencies_ms[repeat - 1],
            cpu_ms / repeat as f64,
        );
    }
}

/// Sends one sample at `timestamp` for every series of `series`.
async fn send(app: &Router, series: &[&Vec<Vec<Label>>], timestamp: i64) {
    let timeseries = series
        .iter()
        .flat_map(|labels| labels.iter().enumerate())
        .map(|(i, labels)| TimeSeries {
            labels: labels.clone(),
            samples: vec![Sample {
                timestamp,
                value: ((i as i64 * 7 + timestamp / 1000) % 100) as f64,
            }],
        })
        .collect();
    let body = encode(&WriteRequest { timeseries });
    loop {
        let response = app
            .clone()
            .oneshot(
                Request::post("/api/v1/write")
                    .body(Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        match response.status() {
            StatusCode::NO_CONTENT => break,
            StatusCode::SERVICE_UNAVAILABLE => {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await
            }
            status => panic!("Remote Write answered {status}"),
        }
    }
}

async fn barrier(app: &Router, time_ms: i64) {
    let response = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/precompute/watermark?time_ms={time_ms}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

/// The answer's series count of `query` at `time_ms`, answered from the plan.
async fn instant(app: &Router, query: &str, time_ms: i64) -> usize {
    let uri = format!(
        "/api/v1/query?{}",
        form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", &(time_ms / 1000).to_string())
            .finish()
    );
    let response = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let execution = response.headers().get(EXECUTION_HEADER).cloned();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        StatusCode::OK,
        "{query}: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(execution.unwrap(), "plan", "{query}");
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    json["data"]["result"].as_array().unwrap().len()
}
