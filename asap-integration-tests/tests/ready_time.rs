//! A workload's PromQL query is answered at the last of its evaluation times
//! that is ready, at or before the time asked for: with a plan that reads
//! stored windows and with one that scans raw samples.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::settings::{DatabaseType, ExistingDatabase};
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestionOptions, WallClock};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use asap_query_engine::wall_clock_ms;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

const QUERY: &str = "sum_over_time(data[10s])";

/// A query of the workload, asked every `interval` ms.
fn every(query: &str, interval: u64) -> Value {
    json!({
        "query": query,
        "demand": {"fixed_interval_at": {"interval": interval, "evaluation_phase": 0}},
        "requirements": {},
        "predictability": {"predictable": {"known_at": null}},
    })
}

/// The plan of `queries` over the gauge `data`, one series with a sample a
/// second. With `raw`, the plan scans raw samples; otherwise it reads stored
/// windows.
fn plan(queries: Vec<Value>, raw: bool) -> String {
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": queries},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1.0}},
          "sources": {"data": {"series_count": 1, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let plan = plan_workload(&workload, &common::inputs(raw)).unwrap().0;
    assert_eq!(
        plan.materialized_views().unwrap().is_empty(),
        raw,
        "the plan reads raw samples only when asked to"
    );
    serde_json::to_string(&plan).unwrap()
}

fn install(plan: String, existing_database: Option<&ExistingDatabase>) -> (Arc<DataPlane>, Router) {
    let options = common::test_options();
    let state = Arc::new(DataPlane::install(plan, options, existing_database).unwrap());
    (state.clone(), router(state))
}

/// Writes the sample `data` = s at each second s of `seconds`.
async fn write(app: &Router, seconds: std::ops::RangeInclusive<i64>) {
    let labels = vec![Label {
        name: "__name__".into(),
        value: "data".into(),
    }];
    let samples = seconds
        .map(|s| Sample {
            timestamp: s * 1000,
            value: s as f64,
        })
        .collect();
    common::remote_write(app, vec![TimeSeries { labels, samples }]).await;
}

/// What `QUERY` answers at second `t`: the sum of the last ten seconds.
fn sum_at(t: i64) -> Value {
    json!([t as f64, (t - 9..=t).sum::<i64>().to_string()])
}

struct Answer {
    status: StatusCode,
    execution: Option<String>,
    /// The `x-asap-evaluation-time` header.
    moved_to: Option<String>,
    body: Value,
}

impl Answer {
    /// The one series' sample (an instant query) or samples (a range query).
    fn values(&self) -> &Value {
        assert_eq!(self.status, StatusCode::OK, "{}", self.body);
        assert_eq!(self.execution.as_deref(), Some("plan"));
        let series = &self.body["data"]["result"][0];
        match self.body["data"]["resultType"].as_str() {
            Some("vector") => &series["value"],
            _ => &series["values"],
        }
    }

    /// Why the query was refused.
    fn refusal(&self) -> &str {
        assert_eq!(
            self.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            self.body
        );
        self.body["error"].as_str().unwrap()
    }
}

async fn ask(app: &Router, path: &str, query: &str, parameters: &str) -> Answer {
    let query: String = form_urlencoded::byte_serialize(query.as_bytes()).collect();
    let uri = format!("/api/v1/{path}?query={query}{parameters}");
    let response = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let header = |name: &str| {
        let value = response.headers().get(name)?;
        Some(value.to_str().unwrap().to_string())
    };
    let (execution, moved_to) = (header("x-asap-execution"), header("x-asap-evaluation-time"));
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    Answer {
        status,
        execution,
        moved_to,
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
    }
}

async fn instant(app: &Router, time: f64) -> Answer {
    ask(app, "query", QUERY, &format!("&time={time}")).await
}

async fn range(app: &Router, start: i64, end: i64, step: i64) -> Answer {
    let parameters = format!("&start={start}&end={end}&step={step}");
    ask(app, "query_range", QUERY, &parameters).await
}

/// An instant query between two evaluation times, or after the newest one,
/// gets the answer of the last ready one, whose time its value and the header
/// carry. At an evaluation time nothing moves, and there is no header.
#[tokio::test(flavor = "multi_thread")]
async fn an_instant_query_is_answered_at_the_last_ready_time() {
    for raw in [false, true] {
        let (_, app) = install(plan(vec![every(QUERY, 10_000)], raw), None);
        write(&app, 1..=60).await;
        common::barrier(&app, 60_000).await;
        for (asked, used) in [(50.5, 50), (59.999, 50), (62.0, 60), (150.0, 60)] {
            let answer = instant(&app, asked).await;
            assert_eq!(answer.values(), &sum_at(used), "raw {raw}, at {asked}");
            assert_eq!(answer.moved_to, Some(used.to_string()), "at {asked}");
        }
        for exact in [50, 60] {
            let answer = instant(&app, exact as f64).await;
            assert_eq!(answer.values(), &sum_at(exact), "raw {raw}");
            assert_eq!(answer.moved_to, None);
        }
    }
}

/// An evaluation time whose samples may still arrive is not ready, whether it
/// is asked for itself or a later time is.
#[tokio::test(flavor = "multi_thread")]
async fn a_time_still_waiting_for_samples_is_not_used() {
    for raw in [false, true] {
        let (_, app) = install(plan(vec![every(QUERY, 10_000)], raw), None);
        // The barrier commits the windows through 50 s; of the time 60 s,
        // the last sample is missing.
        write(&app, 1..=59).await;
        common::barrier(&app, 50_000).await;
        for asked in [59.0, 60.0, 61.0] {
            let answer = instant(&app, asked).await;
            assert_eq!(answer.values(), &sum_at(50), "raw {raw}, at {asked}");
            assert_eq!(answer.moved_to.as_deref(), Some("50"));
        }
        write(&app, 60..=60).await;
        common::barrier(&app, 60_000).await;
        assert_eq!(instant(&app, 61.0).await.values(), &sum_at(60), "raw {raw}");
    }
}

/// A range query's start and end move back to evaluation times, and the steps
/// that are not ready are left out. A step that is not a multiple of the
/// interval is refused with the interval.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_query_is_answered_at_evaluation_times() {
    for raw in [false, true] {
        let mut query = every(QUERY, 10_000);
        query["range_evaluation"] = json!({"step_ms": 10000, "span_ms": 30000});
        let (_, app) = install(plan(vec![query], raw), None);
        write(&app, 1..=60).await;
        common::barrier(&app, 60_000).await;
        for (start, end, step, used) in [
            (41, 58, 10, vec![40, 50]),
            (47, 77, 10, vec![40, 50, 60]),
            (44, 69, 20, vec![40, 60]),
        ] {
            let answer = range(&app, start, end, step).await;
            let expected: Vec<Value> = used.iter().map(|&t| sum_at(t)).collect();
            assert_eq!(answer.values(), &json!(expected), "raw {raw}");
            let moved_to = format!("{}/{}", used[0], used[used.len() - 1]);
            assert_eq!(answer.moved_to, Some(moved_to));
        }
        // The last step of 40 to 55 is 50, as asked: nothing moved.
        let exact = range(&app, 40, 55, 10).await;
        assert_eq!(exact.values(), &json!([sum_at(40), sum_at(50)]));
        assert_eq!(exact.moved_to, None);

        let refused = range(&app, 40, 60, 15).await;
        let reason = refused.refusal();
        assert!(
            reason.contains("prepares this query every 10 s") && reason.contains("15 s"),
            "{reason}"
        );
        // No step is ready, as for a panel over the last ten seconds: the
        // last ready time answers, like for an instant query.
        let newest = range(&app, 71, 90, 10).await;
        assert_eq!(newest.values(), &json!([sum_at(60)]), "raw {raw}");
        assert_eq!(newest.moved_to.as_deref(), Some("60/60"));
    }
}

/// A query refused because its data is no longer kept names the interval and
/// a later time, which is answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_names_a_time_that_works() {
    for raw in [false, true] {
        let (_, app) = install(plan(vec![every(QUERY, 10_000)], raw), None);
        for end in (10..=300).step_by(10) {
            write(&app, end - 9..=end).await;
            common::barrier(&app, end * 1000).await;
        }
        let refused = instant(&app, 42.0).await;
        let reason = refused.refusal();
        assert!(
            reason.contains("prepares this query every 10 s")
                && reason.ends_with(
                    "The newest time with all samples is 300; a time whose whole window is in \
                     the data that is kept can be answered"
                ),
            "{reason}"
        );
        assert_eq!(instant(&app, 300.0).await.values(), &sum_at(300));
        // A range with such a step is refused as a whole.
        let refused = range(&app, 42, 300, 10).await;
        assert!(refused.refusal().contains("every 10 s"));
    }
}

/// When the newest data is too old for the time asked for, for example after
/// the samples stopped, AsapDB does not answer from it: the query is refused,
/// or forwarded to the existing database, which may have newer data.
#[tokio::test(flavor = "multi_thread")]
async fn old_data_does_not_answer_a_later_time() {
    let database = ExistingDatabase::new(DatabaseType::Prometheus, "http://127.0.0.1:1");
    for raw in [false, true] {
        for existing_database in [None, Some(&database)] {
            let (_, app) = install(plan(vec![every(QUERY, 10_000)], raw), existing_database);
            write(&app, 1..=60).await;
            common::barrier(&app, 60_000).await;
            let now = ask(&app, "query", QUERY, "").await;
            let later = range(&app, 3_000, 3_300, 10).await;
            for answer in [instant(&app, 1_000.0).await, now, later] {
                if existing_database.is_some() {
                    assert_eq!(answer.status, StatusCode::BAD_GATEWAY, "{}", answer.body);
                } else {
                    let reason = answer.refusal();
                    assert!(reason.contains("for, 60, is too long before"), "{reason}");
                }
            }
        }
    }
}

/// A dashboard's range query, refreshed every minute, goes on answering its
/// older steps when all samples stop, through the last ready time. Once that
/// is before the range, the query is refused. In front of an existing database
/// it is forwarded as soon as the data is too old, since the database may have
/// newer samples.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_keeps_its_older_steps_after_the_samples_stop() {
    const MEDIAN: &str = "quantile_over_time(0.5, data[1h])";
    const STOP_S: i64 = 9_000;
    let database = ExistingDatabase::new(DatabaseType::Prometheus, "http://127.0.0.1:1");
    for existing_database in [None, Some(&database)] {
        let mut panel = every(MEDIAN, 60_000);
        panel["range_evaluation"] = json!({"step_ms": 60_000, "span_ms": 600_000});
        let (_, app) = install(plan(vec![panel], true), existing_database);
        for end in (60..=STOP_S + 660).step_by(60) {
            if end <= STOP_S {
                write(&app, end - 59..=end).await;
                common::barrier(&app, end * 1000).await;
            }
            // The first hour has no whole window yet.
            if end < 3_600 {
                continue;
            }
            let start = (end - 600).max(3_600);
            let parameters = format!("&start={start}&end={end}&step=60");
            let answer = ask(&app, "query_range", MEDIAN, &parameters).await;
            // The limit here: one interval of 60 s and 90 s.
            if existing_database.is_some() && end > STOP_S + 150 {
                assert_eq!(answer.status, StatusCode::BAD_GATEWAY, "at {end}");
            } else if start > STOP_S {
                let reason = answer.refusal();
                assert!(reason.contains("too long before"), "{reason}");
            } else {
                let last = end.min(STOP_S);
                let steps = answer.values().as_array().unwrap();
                assert_eq!(steps.len() as i64, (last - start) / 60 + 1, "at {end}");
                // The median of the last hour's samples, one a second.
                let median = (last as f64 - 1799.5).to_string();
                assert_eq!(steps.last().unwrap(), &json!([last as f64, median]));
            }
        }
    }
}

/// Samples that arrive together, after a pause, are all kept: a raw scan is
/// never answered from some of them. Between two arrivals the last ready time
/// answers.
#[tokio::test(flavor = "multi_thread")]
async fn samples_that_arrive_after_a_pause_are_kept() {
    for (lateness_s, pause_s) in [(0, 5), (15, 45)] {
        let clock = WallClock::manual(0);
        let mut options = EngineOptions {
            clock: clock.clone(),
            ..common::test_options()
        };
        options.ingestion.allowed_lateness_ms = lateness_s as u64 * 1000;
        let plan = plan(vec![every(QUERY, 10_000)], true);
        let state = Arc::new(DataPlane::install(plan, options, None).unwrap());
        let app = router(state.clone());
        let mut sent_s = 0;
        for now_s in (pause_s..=180).step_by(pause_s as usize) {
            clock.set(now_s * 1000);
            // The coordinator looks at the clock every 100 ms: it sees the
            // new time before the samples come.
            tokio::time::sleep(Duration::from_millis(250)).await;
            if let Some(ready) = Some((sent_s - lateness_s - 1) / 10 * 10).filter(|&t| t > 0) {
                let answer = instant(&app, now_s as f64).await;
                assert_eq!(answer.values(), &sum_at(ready), "at {now_s} s");
            }
            write(&app, sent_s + 1..=now_s).await;
            common::barrier(&app, 0).await;
            sent_s = now_s;
        }
        assert_eq!(state.engine.stats().samples_dropped_late, 0);
    }
}

/// Before the first evaluation time is ready there is nothing to answer
/// from: the refusal says so, also for a plan that scans raw samples.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_answered_before_the_first_ready_time() {
    for raw in [false, true] {
        let (_, app) = install(plan(vec![every(QUERY, 10_000)], raw), None);
        let refused = instant(&app, 60.0).await;
        let reason = refused.refusal();
        assert!(
            reason.contains("prepares this query every 10 s"),
            "{reason}"
        );
    }
}

/// The plan for an hour merges the 10 s windows into longer ones, whose first
/// ends only after minutes. Until then, with the stream's start declared, the
/// 10 s windows answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_range_is_answered_before_its_longest_windows_end() {
    const OVER_AN_HOUR: &str = "sum_over_time(data[1h])";
    let (_, app) = install(plan(vec![every(OVER_AN_HOUR, 10_000)], false), None);
    write(&app, 1..=30).await;
    common::barrier(&app, 30_000).await;
    let answer = ask(&app, "query", OVER_AN_HOUR, "&time=35").await;
    assert_eq!(answer.values(), &json!([30.0, "465"]));
    assert_eq!(answer.moved_to.as_deref(), Some("30"));
}

/// An instant query listed with two intervals is answered at the latest ready
/// time of either.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_listed_twice_uses_the_latest_time_of_either_interval() {
    let queries = vec![every(QUERY, 20_000), every(QUERY, 30_000)];
    let (_, app) = install(plan(queries, false), None);
    write(&app, 1..=120).await;
    common::barrier(&app, 120_000).await;
    for (asked, used) in [(119.0, 100), (95.0, 90), (100.0, 100), (90.0, 90)] {
        let answer = instant(&app, asked).await;
        assert_eq!(answer.values(), &sum_at(used), "at {asked}");
    }
    // A step of 30 s is a multiple of the second interval only.
    let answer = range(&app, 95, 121, 30).await;
    assert_eq!(answer.values(), &json!([sum_at(90), sum_at(120)]));
}

/// A dashboard shows one query as a range, with a step of a minute, and as its
/// current value, every 10 s. Every refresh of the range uses the same entry
/// of the workload, so the older steps, which only the result cache still has,
/// stay complete, also when some refreshes come before their last step is ready.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_query_listed_twice_always_uses_the_same_entry() {
    const OVER_A_MINUTE: &str = "sum_over_time(data[1m])";
    let mut panel = every(OVER_A_MINUTE, 60_000);
    panel["range_evaluation"] = json!({"step_ms": 60_000, "span_ms": 1_200_000});
    let queries = vec![panel, every(OVER_A_MINUTE, 10_000)];
    let (_, app) = install(plan(queries, false), None);
    for minute in 1..=60 {
        for end in (minute * 60 - 50..=minute * 60).step_by(10) {
            write(&app, end - 9..=end).await;
            common::barrier(&app, end * 1000).await;
            // For three minutes each: when the step at the minute is ready,
            // then 10 s too early for it.
            let refresh = minute * 60 - if minute / 3 % 2 == 0 { 0 } else { 10 };
            if end == refresh && minute > 1 {
                let (first, last) = ((minute * 60 - 1200).max(60), minute * 60);
                let parameters = format!("&start={first}&end={last}&step=60");
                let answer = ask(&app, "query_range", OVER_A_MINUTE, &parameters).await;
                let steps = answer.values().as_array().unwrap().len() as i64;
                assert_eq!(steps, (end - first) / 60 + 1, "at {end} s");
            }
        }
    }
}

/// A query at times the workload lists has no interval: it is evaluated at
/// the time asked for, as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_without_a_fixed_interval_is_answered_at_the_time_asked() {
    let mut query = every(QUERY, 10_000);
    query["demand"] = json!({"scheduled": [40000, 60000]});
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [query]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1.0}},
          "sources": {"data": {"series_count": 1, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let (plan, _) = plan_workload(&workload, &common::inputs(true)).unwrap();
    let (_, app) = install(serde_json::to_string(&plan).unwrap(), None);
    write(&app, 1..=60).await;
    common::barrier(&app, 60_000).await;
    let answer = instant(&app, 60.0).await;
    assert_eq!(answer.values(), &sum_at(60));
    assert_eq!(answer.moved_to, None);
}

/// Requests that use the same evaluation time share one entry of the result
/// cache, instant and range ones.
#[tokio::test(flavor = "multi_thread")]
async fn moved_requests_share_the_result_cache() {
    let (state, app) = install(plan(vec![every(QUERY, 10_000)], false), None);
    write(&app, 1..=60).await;
    common::barrier(&app, 60_000).await;
    instant(&app, 60.0).await.values();
    for asked in [61.0, 62.5, 69.0] {
        instant(&app, asked).await.values();
    }
    range(&app, 63, 70, 10).await.values();
    assert_eq!(common::metric(&state, "asap_result_cache_entries"), 1.0);
    assert_eq!(common::metric(&state, "asap_result_cache_hits_total"), 4.0);
}

/// With an existing database, AsapDB still answers from the last ready time;
/// the query is forwarded only when there is none. The database here does not
/// exist, so a forwarded query gets 502.
#[tokio::test(flavor = "multi_thread")]
async fn with_an_existing_database_only_a_query_without_a_ready_time_is_forwarded() {
    let database = ExistingDatabase::new(DatabaseType::Prometheus, "http://127.0.0.1:1");
    for raw in [false, true] {
        let (_, app) = install(plan(vec![every(QUERY, 10_000)], raw), Some(&database));
        assert_eq!(instant(&app, 62.0).await.status, StatusCode::BAD_GATEWAY);
        write(&app, 1..=60).await;
        common::barrier(&app, 60_000).await;
        let answer = instant(&app, 62.0).await;
        assert_eq!(answer.values(), &sum_at(60), "raw {raw}");
        assert_eq!(answer.moved_to.as_deref(), Some("60"));
        assert_eq!(
            range(&app, 40, 60, 15).await.status,
            StatusCode::BAD_GATEWAY
        );
    }
}

/// When the samples stop, the windows of views still close by the clock, so a
/// query sent now stops returning the last values, as in Prometheus.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_sent_now_goes_empty_after_the_samples_stop() {
    const EVERY_SECOND: &str = "sum_over_time(data[1s])";
    let options = EngineOptions {
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    };
    let plan = plan(vec![every(EVERY_SECOND, 1_000)], false);
    let app = router(Arc::new(DataPlane::install(plan, options, None).unwrap()));
    let now_s = wall_clock_ms() / 1000;
    write(&app, now_s - 5..=now_s).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let answer = ask(&app, "query", EVERY_SECOND, "").await;
        let result = &answer.body["data"]["result"];
        if answer.status == StatusCode::OK && result == &json!([]) {
            break;
        }
        assert!(Instant::now() < deadline, "{}", answer.body);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
