//! A query whose plan scans raw samples, soon after a start. A restart lost
//! the samples from before it, so until a full window of samples has arrived
//! the query is refused; with a database behind the data plane it is
//! forwarded after any start. A first start without one answers from the
//! samples received so far, as Prometheus does.

mod common;

use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::settings::{DatabaseType, ExistingDatabase};
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{WallClock, MAX_TIME_MS};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use serde_json::{json, Value};

/// Example 1's query over raw samples; each evaluation reads one minute.
const QUERY: &str = "sum by (job) (rate(http_requests_total[1m]))";
const METRIC: &str = "http_requests_total";
const LATENESS_MS: u64 = 10_000;

/// The options of a data plane that ran before and lost its raw samples.
fn after_a_restart() -> EngineOptions {
    let mut options = common::test_options();
    options.ingestion.restarted = true;
    options
}

/// A data plane whose samples may come 10 s late, told that the data starts
/// at `stream_start_ms`, or not told when it starts.
fn data_plane(
    mut options: EngineOptions,
    stream_start_ms: Option<i64>,
    existing_database: Option<&ExistingDatabase>,
) -> (Router, Arc<DataPlane>) {
    options.ingestion.stream_start_ms = stream_start_ms;
    options.ingestion.allowed_lateness_ms = LATENESS_MS;
    let plan = common::plan_json("example1", true);
    let state = Arc::new(DataPlane::install(plan, options, existing_database).unwrap());
    (router(state.clone()), state)
}

/// Writes a sample of `metric` for two jobs at each of `times_s`, then
/// closes every window through the last.
async fn write(app: &Router, metric: &str, times_s: &[i64]) {
    let timeseries = (1..=2)
        .map(|job| TimeSeries {
            labels: [
                ("__name__", metric.to_string()),
                ("job", format!("job{job}")),
            ]
            .into_iter()
            .map(|(name, value)| Label {
                name: name.into(),
                value,
            })
            .collect(),
            samples: times_s
                .iter()
                .map(|&time_s| Sample {
                    timestamp: time_s * 1000,
                    value: (time_s * job) as f64,
                })
                .collect(),
        })
        .collect();
    common::remote_write(app, timeseries).await;
    common::barrier(app, times_s.last().unwrap() * 1000).await;
}

/// Every fifth second from `from_s` to `to_s`.
fn every_5s(from_s: i64, to_s: i64) -> Vec<i64> {
    (from_s..=to_s).step_by(5).collect()
}

fn range_uri(start_s: i64, end_s: i64, step_s: i64) -> String {
    let query: String = form_urlencoded::byte_serialize(QUERY.as_bytes()).collect();
    format!("/api/v1/query_range?query={query}&start={start_s}&end={end_s}&step={step_s}")
}

async fn ask(app: &Router, time_s: i64) -> (StatusCode, Option<String>, Value) {
    common::get(app, &common::instant_uri(QUERY, time_s)).await
}

async fn assert_refused(app: &Router, time_s: i64, reason: &str) {
    let (status, _, body) = ask(app, time_s).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(error.starts_with(reason), "{error}");
}

/// The plan's answer at `time_s`, by job.
async fn answer(app: &Router, time_s: i64) -> Vec<(String, f64)> {
    let (status, execution, body) = ask(app, time_s).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(execution.as_deref(), Some("plan"));
    common::per_job(&body)
}

/// Nothing was lost before a first start, so a query is answered from the
/// samples received so far; its range holds only the steps with samples.
/// A step is kept in the result cache only once no sample at or before it is
/// taken any more, so every answer stays what it is without the cache.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_start_answers_from_the_samples_received_so_far() {
    let (app, state) = data_plane(common::test_options(), None, None);
    let without_cache = EngineOptions {
        result_cache: false,
        ..common::test_options()
    };
    let (uncached, _uncached_state) = data_plane(without_cache, None, None);
    assert_eq!(answer(&app, 120).await, []);
    // The plan keeps the raw samples of the whole range.
    for (sent, steps) in [
        (every_5s(100, 120), 2),
        (every_5s(125, 150), 5),
        (every_5s(155, 180), 7),
    ] {
        let end_s = *sent.last().unwrap();
        let uri = range_uri(end_s - 60, end_s, 10);
        let mut answers = Vec::new();
        for app in [&app, &uncached] {
            write(app, METRIC, &sent).await;
            let (status, execution, body) = common::get(app, &uri).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(execution.as_deref(), Some("plan"));
            answers.push(body["data"]["result"].clone());
        }
        // From 110 s on: a rate needs two samples.
        assert_eq!(answers[0][0]["values"].as_array().unwrap().len(), steps);
        assert_eq!(answers[0], answers[1]);
    }
    assert!(common::metric(&state, "asap_result_cache_hits_total") > 0.0);
}

/// The samples start at 100 s and may come 10 s late, so every sample after
/// 110 s is there and the first whole minute ends at 170 s. Before that the
/// query is refused; from then on it answers what a server that received
/// the samples from the very first answers.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_restart_a_query_is_refused_until_a_whole_window_arrived() {
    let (app, _state) = data_plane(after_a_restart(), None, None);
    assert_refused(&app, 120, "no sample was received").await;
    write(&app, METRIC, &every_5s(100, 120)).await;
    assert_refused(&app, 120, "the raw samples are complete only after 110000").await;
    write(&app, METRIC, &every_5s(125, 180)).await;
    assert_refused(&app, 165, "the raw samples are complete only after 110000").await;

    let (whole, _whole_state) = data_plane(common::test_options(), Some(0), None);
    write(&whole, METRIC, &every_5s(5, 180)).await;
    for time_s in [170, 180] {
        let expected = answer(&whole, time_s).await;
        assert_eq!(expected.len(), 2);
        assert_eq!(answer(&app, time_s).await, expected);
    }
}

/// The server's clock is 4 minutes behind its senders', whose samples it
/// still takes: the start is the first sample's time, not the clock's.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_clock_behind_the_senders_does_not_move_the_start_back() {
    let options = EngineOptions {
        clock: WallClock::manual(1_000_000),
        ..after_a_restart()
    };
    let (app, _state) = data_plane(options, None, None);
    write(&app, METRIC, &every_5s(1240, 1260)).await;
    assert_refused(
        &app,
        1260,
        "the raw samples are complete only after 1250000",
    )
    .await;
}

/// A sample dropped for its time, too far in the future or the past, does
/// not set the start, alone or before others in its request.
#[tokio::test(flavor = "multi_thread")]
async fn a_sample_dropped_for_its_time_does_not_set_the_start() {
    let clock_s = 1000;
    for dropped_ms in [(clock_s + 301) * 1000, -MAX_TIME_MS - 1] {
        let options = EngineOptions {
            clock: WallClock::manual(clock_s * 1000),
            ..after_a_restart()
        };
        let (app, _state) = data_plane(options, None, None);
        let send = |times_ms: Vec<i64>| {
            let series = TimeSeries {
                labels: vec![Label {
                    name: "__name__".into(),
                    value: METRIC.into(),
                }],
                samples: times_ms
                    .into_iter()
                    .map(|timestamp| Sample {
                        timestamp,
                        value: 1.0,
                    })
                    .collect(),
            };
            common::remote_write(&app, vec![series])
        };
        send(vec![dropped_ms]).await;
        common::barrier(&app, 100_000).await;
        assert_refused(&app, 100, "no sample was received").await;
        send(vec![dropped_ms, 800_000]).await;
        common::barrier(&app, 800_000).await;
        assert_refused(&app, 860, "the raw samples are complete only after 810000").await;
    }
}

/// A sample taken before the first one received, but not too late, does not
/// change from when the samples are complete.
#[tokio::test(flavor = "multi_thread")]
async fn samples_out_of_order_at_the_start_do_not_move_it() {
    let (app, _state) = data_plane(after_a_restart(), None, None);
    common::remote_write(
        &app,
        vec![TimeSeries {
            labels: vec![Label {
                name: "__name__".into(),
                value: METRIC.into(),
            }],
            samples: [100, 95]
                .map(|time_s| Sample {
                    timestamp: time_s * 1000,
                    value: 1.0,
                })
                .to_vec(),
        }],
    )
    .await;
    write(&app, METRIC, &every_5s(105, 180)).await;
    assert_refused(&app, 165, "the raw samples are complete only after 110000").await;
    assert_eq!(answer(&app, 170).await.len(), 2);
}

/// With the start of the data declared there is nothing before it, so the
/// first evaluation is answered from the samples that exist, also in front
/// of a database.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_first_sample_answers_from_the_first_evaluation() {
    let database = ExistingDatabase::new(DatabaseType::Prometheus, "http://127.0.0.1:1");
    let (app, _state) = data_plane(common::test_options(), Some(100_000), Some(&database));
    write(&app, METRIC, &every_5s(100, 120)).await;
    assert_eq!(answer(&app, 120).await.len(), 2);
}

/// The raw samples are gone after a restart, so a declared first sample no
/// longer says that none is missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_is_an_incomplete_start_also_with_a_declared_first_sample() {
    let dir = std::env::temp_dir().join(format!("asap-raw-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let options = || EngineOptions {
        view_dir: Some(dir.clone()),
        ..common::test_options()
    };
    let (app, state) = data_plane(options(), Some(100_000), None);
    write(&app, METRIC, &every_5s(100, 200)).await;
    assert_eq!(answer(&app, 200).await.len(), 2);
    drop((app, state));

    let (app, _state) = data_plane(options(), Some(100_000), None);
    assert_refused(&app, 200, "no sample was received").await;
    write(&app, METRIC, &every_5s(205, 280)).await;
    assert_refused(&app, 220, "the raw samples are complete only after 215000").await;
    assert_eq!(answer(&app, 275).await.len(), 2);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The start is the server's, not each metric's. While samples of another
/// metric arrive, one that no query reads, a metric without samples has an
/// empty answer, and one that appears later is answered at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_metric_that_appears_later_is_answered_at_once() {
    let (app, _state) = data_plane(after_a_restart(), None, None);
    write(&app, "other_metric", &every_5s(100, 300)).await;
    assert_refused(&app, 165, "the raw samples are complete only after 110000").await;
    assert_eq!(answer(&app, 300).await, []);
    write(&app, METRIC, &every_5s(305, 320)).await;
    assert_eq!(answer(&app, 320).await.len(), 2);
}

/// A range request with a step before the first whole window is refused as
/// a whole, and only its complete steps enter the result cache.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_over_the_start_is_refused_and_caches_no_incomplete_step() {
    let (app, state) = data_plane(after_a_restart(), None, None);
    write(&app, METRIC, &every_5s(100, 240)).await;
    // The steps at 120 s, 180 s and 240 s.
    let (status, _, body) = common::get(&app, &range_uri(120, 240, 60)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(common::metric(&state, "asap_result_cache_entries"), 2.0);
    assert_refused(&app, 120, "the raw samples are complete only after 110000").await;
    let (status, execution, body) = common::get(&app, &range_uri(180, 240, 60)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(execution.as_deref(), Some("plan"));
}

/// With a database behind AsapDB, it answers the query until the plan can,
/// after a first start as after a restart: it may have the older samples.
#[tokio::test(flavor = "multi_thread")]
async fn an_incomplete_window_is_forwarded() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let prometheus = Router::new().route(
        "/api/v1/query",
        get(|| async { axum::Json(json!("from Prometheus")) }),
    );
    tokio::spawn(async move { axum::serve(listener, prometheus).await.unwrap() });
    let database = ExistingDatabase::new(DatabaseType::Prometheus, url);
    for options in [common::test_options(), after_a_restart()] {
        let (app, _state) = data_plane(options, None, Some(&database));
        write(&app, METRIC, &every_5s(100, 180)).await;
        let (status, execution, body) = ask(&app, 120).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(execution.as_deref(), Some("forwarded"));
        assert_eq!(body, json!("from Prometheus"));
        assert_eq!(answer(&app, 180).await.len(), 2);
    }
}
