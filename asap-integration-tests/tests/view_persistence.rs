//! Materialized views persist across a restart: a data plane started over
//! the view files of an earlier one answers from the windows it stored,
//! without any sample written again; it never loads another plan's files
//! and never stores a window whose samples arrived before the restart.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::http::StatusCode;
use axum::Router;
use serde_json::{json, Value};

const SUM: &str = "sum by (job) (sum_over_time(data[30s]))";

/// The plan of `query` every 10 s over `data` (two series), without raw
/// samples kept.
fn plan_json(query: &str) -> String {
    common::one_query_plan_json(query, 2, json!({}))
}

/// A fresh, empty directory for one test's view files.
fn view_dir(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("asap-views-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn data_plane(plan: &str, view_dir: &Path) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        view_dir: Some(view_dir.to_path_buf()),
        ..common::no_forward_options()
    };
    let state = Arc::new(
        DataPlane::with_options(plan.into(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    (router(state.clone()), state)
}

/// Writes one sample per second in `(from_s, to_s]` for jobs `a` and `b`,
/// then closes every window through `to_s` with the barrier.
async fn write(app: &Router, metric: &str, from_s: i64, to_s: i64) {
    let timeseries = ["a", "b"]
        .iter()
        .map(|job| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: metric.into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: (from_s + 1..=to_s)
                .map(|s| Sample {
                    timestamp: s * 1000,
                    value: (s % 97) as f64 + if *job == "a" { 0.5 } else { 3.25 },
                })
                .collect(),
        })
        .collect();
    common::remote_write(app, timeseries).await;
    common::barrier(app, to_s * 1000).await;
}

async fn query(app: &Router, query: &str, time_s: i64) -> (StatusCode, Value) {
    let (status, _, body) = common::get(app, &common::instant_uri(query, time_s)).await;
    (status, body)
}

/// Answers `query` at 600 s, then again from a data plane restarted over
/// the same view files with no sample written; both answers must be equal.
async fn answers_alike_after_a_restart(test: &str, query_text: &str, plan: &str) {
    let dir = view_dir(test);
    let (app, state) = data_plane(plan, &dir);
    write(&app, "data", 0, 600).await;
    let (status, before) = query(&app, query_text, 600).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert!(!before["data"]["result"].as_array().unwrap().is_empty());
    assert_eq!(
        common::metric(&state, "asap_view_windows_not_persisted_total"),
        0.0
    );
    // The barrier answered once the windows were written.
    assert_eq!(common::metric(&state, "asap_persist_backlog_windows"), 0.0);
    assert!(common::metric(&state, "asap_view_persisted_bytes_total") > 0.0);
    drop((app, state));

    let (app, state) = data_plane(plan, &dir);
    assert!(common::metric(&state, "asap_view_windows_loaded_total") > 0.0);
    let (status, after) = query(&app, query_text, 600).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after, before, "{query_text}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A late sample merged into a written window writes the window again: a
/// data plane restarted over the files answers from the merged window, as
/// one that got the sample on time does.
#[tokio::test(flavor = "multi_thread")]
async fn a_merged_window_is_loaded_merged_after_a_restart() {
    let plan = plan_json(SUM);
    let dir = view_dir("late-merge");
    let (app, _) = data_plane(&plan, &dir);
    write(&app, "data", 0, 600).await;
    let before = query(&app, SUM, 600).await.1;
    // Job `c` at 595 s, in the closed window ending at 600 s.
    let late = vec![TimeSeries {
        labels: vec![
            Label {
                name: "__name__".into(),
                value: "data".into(),
            },
            Label {
                name: "job".into(),
                value: "c".into(),
            },
        ],
        samples: vec![Sample {
            timestamp: 595_000,
            value: 7.0,
        }],
    }];
    common::remote_write(&app, late).await;
    common::barrier(&app, 600_000).await;
    let (status, merged) = query(&app, SUM, 600).await;
    assert_eq!(status, StatusCode::OK, "{merged}");
    assert_ne!(merged, before);
    let jobs: Vec<(String, f64)> = common::per_job(&merged);
    assert!(jobs.contains(&("c".to_string(), 7.0)), "{jobs:?}");
    drop(app);

    let (app, _) = data_plane(&plan, &dir);
    let (status, after) = query(&app, SUM, 600).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after, merged);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Exact sums are loaded back and answer as before.
#[tokio::test(flavor = "multi_thread")]
async fn exact_views_answer_alike_after_a_restart() {
    answers_alike_after_a_restart("exact", SUM, &plan_json(SUM)).await;
}

/// Variance states (count, mean and sum of squared deviations) are loaded
/// back from their compact column and answer as before, a window a late
/// sample was merged into included.
#[tokio::test(flavor = "multi_thread")]
async fn variance_views_answer_alike_after_a_restart() {
    let text = "stddev_over_time(data[5m])";
    let plan = plan_json(text);
    assert!(plan.contains("SumOfSquaredDeviations"), "no variance state");
    answers_alike_after_a_restart("variance", text, &plan).await;

    let dir = view_dir("variance-late-merge");
    let (app, _) = data_plane(&plan, &dir);
    write(&app, "data", 0, 600).await;
    let before = query(&app, text, 600).await.1;
    // An outlier for job `a` between its samples at 594 s and 595 s, in the
    // closed window ending at 600 s.
    let label = |name: &str, value: &str| Label {
        name: name.into(),
        value: value.into(),
    };
    let late = vec![TimeSeries {
        labels: vec![label("__name__", "data"), label("job", "a")],
        samples: vec![Sample {
            timestamp: 594_500,
            value: 5_000.0,
        }],
    }];
    common::remote_write(&app, late).await;
    common::barrier(&app, 600_000).await;
    let (status, merged) = query(&app, text, 600).await;
    assert_eq!(status, StatusCode::OK, "{merged}");
    assert_ne!(merged, before);
    drop(app);

    let (app, _) = data_plane(&plan, &dir);
    let (status, after) = query(&app, text, 600).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after, merged);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// DDSketch states are loaded back from their ASAPv1 bytes and answer as
/// before.
#[tokio::test(flavor = "multi_thread")]
async fn ddsketch_views_answer_alike_after_a_restart() {
    let query = "quantile_over_time(0.99, data[5m])";
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/workloads/sketch-plan-quantile-single.json");
    let workload = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let plan = plan_workload(&workload, &common::inputs(false)).unwrap().0;
    let plan = serde_json::to_string(&plan).unwrap();
    assert!(plan.contains("DDSketch"), "the plan builds no DDSketch");
    answers_alike_after_a_restart("ddsketch", query, &plan).await;
}

/// KLL states are loaded back from their ASAPv1 bytes and answer as
/// before.
#[tokio::test(flavor = "multi_thread")]
async fn kll_views_answer_alike_after_a_restart() {
    let query = "quantile_over_time(0.99, data[5m])";
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"accuracy_metric": "rank", "max_error": 0.01,
                "failure_probability": 0.01, "accuracy_scope": "whole_result"}},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1000.0}},
          "sources": {"data": {"series_count": 1000, "sample_interval": 1000}}},
    }))
    .unwrap();
    let plan = plan_workload(&workload, &common::inputs(false)).unwrap().0;
    let plan = serde_json::to_string(&plan).unwrap();
    assert!(plan.contains("\"KLL\""), "the plan builds no KLL");
    answers_alike_after_a_restart("kll", query, &plan).await;
}

/// A data plane installing another plan over the same directory loads
/// none of the earlier plan's views and sets its files aside, counted in
/// `asap_view_files_set_aside_total`.
#[tokio::test(flavor = "multi_thread")]
async fn another_plans_view_files_are_not_loaded() {
    let dir = view_dir("plan-change");
    let (app, state) = data_plane(&plan_json(SUM), &dir);
    write(&app, "data", 0, 60).await;
    drop((app, state));

    let other = plan_json("sum by (job) (sum_over_time(data[20s]))");
    let (_app, state) = data_plane(&other, &dir);
    assert_eq!(
        common::metric(&state, "asap_view_windows_loaded_total"),
        0.0
    );
    assert!(common::metric(&state, "asap_view_files_set_aside_total") > 0.0);
    // The earlier plan's segments are set aside where they are, in their
    // group's retention directory.
    assert!(std::fs::read_dir(dir.join("group-0"))
        .unwrap()
        .flat_map(|entry| std::fs::read_dir(entry.unwrap().path()).unwrap())
        .any(|entry| entry.unwrap().path().to_string_lossy().ends_with(".stale")));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// After a restart, windows whose samples arrived before it are left
/// missing, not stored empty, even with a declared stream start: a query
/// reading them is not answered.
#[tokio::test(flavor = "multi_thread")]
async fn windows_before_a_restart_are_not_stored_empty() {
    let dir = view_dir("stream-start");
    let plan = plan_json(SUM);
    let (app, state) = data_plane(&plan, &dir);
    write(&app, "data", 0, 60).await;
    drop((app, state));

    let (app, _state) = data_plane(&plan, &dir);
    write(&app, "data", 120, 180).await;
    let (status, body) = query(&app, SUM, 100).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("no rows tiling"),
        "{body}"
    );
    let (status, after_restart) = query(&app, SUM, 180).await;
    assert_eq!(status, StatusCode::OK, "{after_restart}");
    drop(app);

    // The windows written after the first restart extend the files' text
    // dictionary; a second restart reads them back alike.
    let (app, _state) = data_plane(&plan, &dir);
    let (status, body) = query(&app, SUM, 180).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, after_restart);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A data plane over `dir` whose producer's stream starts at 100 s, with
/// a view segment per 10 s window (so retention deletes old windows' files
/// one by one).
fn data_plane_from_100s(plan: &str, dir: &Path) -> (Router, Arc<DataPlane>) {
    let mut options = EngineOptions {
        view_dir: Some(dir.to_path_buf()),
        view_segment_ms: 10_000,
        ..common::no_forward_options()
    };
    options.ingestion.stream_start_ms = Some(100_000);
    let state = Arc::new(
        DataPlane::with_options(plan.into(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    (router(state.clone()), state)
}

/// With the stream start declared, a range reaching back before it reads
/// the rows that exist, after a restart as before it: the declaration
/// still says no data came before the stream start, and the window holding
/// it was loaded from the files.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_reaching_before_the_stream_start_answers_after_a_restart() {
    let dir = view_dir("before-stream-start");
    let plan = plan_json(SUM);
    let (app, state) = data_plane_from_100s(&plan, &dir);
    write(&app, "data", 100, 130).await;
    // (80, 110]: the stream starts at 100 s, in the window (90, 100].
    let (status, before) = query(&app, SUM, 110).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert!(!before["data"]["result"].as_array().unwrap().is_empty());
    drop((app, state));

    let (app, _state) = data_plane_from_100s(&plan, &dir);
    let (status, after) = query(&app, SUM, 110).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after, before);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A window dropped as past retention before a restart stays missing after
/// it, also the one holding the stream start: with the sample at exactly
/// 100 s in the dropped window (90, 100], the first window loaded,
/// (100, 110], starts at the stream start, and a range reaching back before
/// it is refused, not answered without that sample.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_dropped_before_a_restart_stays_missing() {
    let dir = view_dir("dropped-before-restart");
    let plan = plan_json(SUM);
    let (app, state) = data_plane_from_100s(&plan, &dir);
    // Samples at 100..=190 s.
    write(&app, "data", 99, 190).await;
    let (status, body) = query(&app, SUM, 120).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    drop((app, state));

    let (app, _state) = data_plane_from_100s(&plan, &dir);
    let (status, body) = query(&app, SUM, 120).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("no rows tiling"),
        "{body}"
    );
    let (status, body) = query(&app, SUM, 190).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A restart before any window was written still loses the samples that
/// came before it: the window they were in is not taken as complete from
/// the samples after the restart, so a query reading it is not answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_before_any_window_was_written_leaves_the_first_window_missing() {
    let dir = view_dir("restart-before-first-window");
    let plan = plan_json(SUM);
    // The stream starts at 1 ms, so its first window is (0, 10].
    let data_plane = || {
        let mut options = EngineOptions {
            view_dir: Some(dir.clone()),
            ..common::no_forward_options()
        };
        options.ingestion.stream_start_ms = Some(1);
        let state = Arc::new(
            DataPlane::with_options(plan.clone(), "http://127.0.0.1:1".into(), options).unwrap(),
        );
        (router(state.clone()), state)
    };
    let (app, state) = data_plane();
    // Samples at 1..=5 s: the window (0, 10] stays open.
    write(&app, "data", 0, 5).await;
    assert_eq!(state.engine.stats().windows_refreshed, 0);
    drop((app, state));

    let (app, _state) = data_plane();
    write(&app, "data", 5, 40).await;
    let (status, body) = query(&app, SUM, 10).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    // (10, 40] holds only samples written after the restart.
    let (status, body) = query(&app, SUM, 40).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A data plane over `dir` running `plan` for the stream starting at 1 ms,
/// whose first window is (0, 10].
fn data_plane_from_1ms(plan: &str, dir: &Path) -> (Router, Arc<DataPlane>) {
    let mut options = EngineOptions {
        view_dir: Some(dir.to_path_buf()),
        ..common::no_forward_options()
    };
    options.ingestion.stream_start_ms = Some(1);
    let state = Arc::new(
        DataPlane::with_options(plan.into(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    (router(state.clone()), state)
}

/// A restart of the same stream with another plan file (an upgrade, or the
/// same plan with a trailing newline: the view files are named by the
/// file's bytes) is still a restart: the earlier plan's files are set
/// aside, and the window open at the stop is left missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_with_another_plan_file_is_still_a_restart() {
    let dir = view_dir("restart-other-plan");
    let plan = plan_json(SUM);
    let (app, state) = data_plane_from_1ms(&plan, &dir);
    // Samples at 1..=5 s: the window (0, 10] stays open.
    write(&app, "data", 0, 5).await;
    drop((app, state));

    let (app, _state) = data_plane_from_1ms(&format!("{plan}\n"), &dir);
    write(&app, "data", 5, 40).await;
    let (status, body) = query(&app, SUM, 10).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A directory written before the started file existed is a restart when
/// it holds view files, also when they are set aside at this start: a data
/// plane without a declared stream start names its files by the plan alone,
/// as before the file existed, and one upgraded with `--stream-start-ms`
/// names them differently. The window open at the stop is left missing,
/// not taken as complete from the samples after the restart.
#[tokio::test(flavor = "multi_thread")]
async fn view_files_without_a_started_file_are_a_restart() {
    let dir = view_dir("restart-no-started-file");
    let plan = plan_json(SUM);
    let mut options = EngineOptions {
        view_dir: Some(dir.clone()),
        ..common::no_forward_options()
    };
    options.ingestion.stream_start_ms = None;
    let state = Arc::new(
        DataPlane::with_options(plan.clone(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    let app = router(state.clone());
    // Windows through 20 s are written; (20, 30] is open with 21..=25 s.
    write(&app, "data", 0, 25).await;
    assert!(common::metric(&state, "asap_view_persisted_bytes_total") > 0.0);
    drop((app, state));
    std::fs::remove_file(dir.join("started")).unwrap();

    let (app, state) = data_plane_from_1ms(&plan, &dir);
    assert!(common::metric(&state, "asap_view_files_set_aside_total") > 0.0);
    write(&app, "data", 25, 60).await;
    // (0, 30] holds (20, 30], whose samples at 21..=25 s were lost.
    let (status, body) = query(&app, SUM, 30).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Only an empty view directory starts fresh: its first window is
/// answered. The same directory reused for a new stream (another declared
/// stream start) is a restart: the earlier stream's files are set aside
/// (never mixed into the new one), and the new stream's first window is
/// left missing, never answered from part of its samples.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_reused_for_a_new_stream_is_a_restart() {
    let dir = view_dir("new-stream");
    let plan = plan_json(SUM);
    let (app, state) = data_plane_from_1ms(&plan, &dir);
    write(&app, "data", 0, 30).await;
    // (0, 10] is the first window of a stream on an empty directory.
    let (status, body) = query(&app, SUM, 10).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    drop((app, state));

    // The new stream starts at 100 s + 1 ms: its first window is (100, 110].
    let mut options = EngineOptions {
        view_dir: Some(dir.clone()),
        ..common::no_forward_options()
    };
    options.ingestion.stream_start_ms = Some(100_001);
    let state = Arc::new(
        DataPlane::with_options(plan.clone(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    let app = router(state.clone());
    assert!(common::metric(&state, "asap_view_files_set_aside_total") > 0.0);
    assert_eq!(
        common::metric(&state, "asap_view_windows_loaded_total"),
        0.0
    );
    write(&app, "data", 100, 140).await;
    let (status, body) = query(&app, SUM, 110).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let (status, body) = query(&app, SUM, 140).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A stream first run without a declared stream start and restarted with
/// one is a restart: the window open at the stop is left missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_that_declares_a_stream_start_is_still_a_restart() {
    let dir = view_dir("restart-declares-start");
    let plan = plan_json(SUM);
    let mut options = EngineOptions {
        view_dir: Some(dir.clone()),
        ..common::no_forward_options()
    };
    options.ingestion.stream_start_ms = None;
    let state = Arc::new(
        DataPlane::with_options(plan.clone(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    let app = router(state.clone());
    // (20, 30] is open with 21..=25 s at the stop.
    write(&app, "data", 0, 25).await;
    drop((app, state));

    let (app, _state) = data_plane_from_1ms(&plan, &dir);
    write(&app, "data", 25, 60).await;
    let (status, body) = query(&app, SUM, 30).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A data plane over `dir` with explicit persist options.
fn data_plane_with(
    plan: &str,
    dir: &Path,
    persist_threads: usize,
    persist_delay_ms: u64,
) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        view_dir: Some(dir.to_path_buf()),
        persist_threads,
        persist_delay_ms,
        ..common::no_forward_options()
    };
    let state = Arc::new(
        DataPlane::with_options(plan.into(), "http://127.0.0.1:1".into(), options).unwrap(),
    );
    (router(state.clone()), state)
}

/// A slow disk does not slow refreshes: with every window's write delayed,
/// the windows are refreshed and answer at once while their writes wait in
/// the persist queue; stopping the engine still writes every queued window,
/// and a restart answers alike from them.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_disk_does_not_hold_refreshes_and_stopping_writes_everything() {
    let dir = view_dir("slow-disk");
    let plan = plan_json(SUM);
    let (app, state) = data_plane_with(&plan, &dir, 1, 400);
    // Samples through 61 s close the windows through 60 s (a window closes
    // once event time is past its end); no barrier, which would wait for
    // the writes.
    let timeseries = vec![TimeSeries {
        labels: vec![
            Label {
                name: "__name__".into(),
                value: "data".into(),
            },
            Label {
                name: "job".into(),
                value: "a".into(),
            },
        ],
        samples: (1..=61)
            .map(|s| Sample {
                timestamp: s * 1000,
                value: s as f64,
            })
            .collect(),
    }];
    common::remote_write(&app, timeseries).await;
    let started = std::time::Instant::now();
    while state.engine.stats().windows_refreshed < 6 {
        assert!(
            started.elapsed().as_secs() < 5,
            "refreshes waited for the disk"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    // Six windows' writes take 2.4 s; the refreshes did not wait for them.
    assert!(
        started.elapsed().as_millis() < 2_000,
        "{:?}",
        started.elapsed()
    );
    assert!(common::metric(&state, "asap_persist_backlog_windows") > 0.0);
    let (status, before) = query(&app, SUM, 60).await;
    assert_eq!(status, StatusCode::OK, "{before}");

    state.engine.stop();
    let started = std::time::Instant::now();
    while common::metric(&state, "asap_persist_backlog_windows") > 0.0 {
        assert!(
            started.elapsed().as_secs() < 20,
            "queued windows were not written"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    drop((app, state));
    let (app, _state) = data_plane_with(&plan, &dir, 1, 0);
    let (status, after) = query(&app, SUM, 60).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after, before);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// With several persist threads, each refresh group's file has one writer,
/// so its records stay in window order: every query of a plan with several
/// refresh groups answers alike after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn several_persist_threads_keep_each_files_window_order() {
    let dir = view_dir("persist-threads");
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/workloads/random-mixed-seed-862-01.json");
    let workload = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let plan = plan_workload(&workload, &common::inputs(false)).unwrap().0;
    assert!(plan.ingestion_refresh_groups().unwrap().len() > 1);
    let queries = plan.query_texts.clone();
    let plan = serde_json::to_string(&plan).unwrap();

    let (app, state) = data_plane_with(&plan, &dir, 3, 0);
    write(&app, "data", 0, 1200).await;
    let mut before = Vec::new();
    for query_text in &queries {
        before.push(query(&app, query_text, 1200).await);
    }
    assert!(before.iter().any(|(status, _)| *status == StatusCode::OK));
    assert!(common::metric(&state, "asap_view_persisted_bytes_total") > 0.0);
    drop((app, state));

    let (app, _state) = data_plane_with(&plan, &dir, 3, 0);
    for (query_text, before) in queries.iter().zip(&before) {
        assert_eq!(&query(&app, query_text, 1200).await, before, "{query_text}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Stopping the engine while closed windows wait for the precompute (one
/// slot, each refresh slowed) still refreshes and writes every one of
/// them: a restart answers over all of them.
#[tokio::test(flavor = "multi_thread")]
async fn stopping_refreshes_and_writes_the_windows_waiting_for_the_precompute() {
    let dir = view_dir("stop-precompute-backlog");
    let plan = plan_json(SUM);
    let options = |slow: bool| EngineOptions {
        view_dir: Some(dir.clone()),
        precompute_threads: 1,
        slow_refreshes: if slow {
            vec![asap_ingest_engine::SlowRefresh {
                group: None,
                end_ms: None,
                part: None,
                delay_ms: 100,
                per_series: false,
            }]
        } else {
            Vec::new()
        },
        ..common::no_forward_options()
    };
    let state = Arc::new(
        DataPlane::with_options(plan.clone(), "http://127.0.0.1:1".into(), options(true)).unwrap(),
    );
    let app = router(state.clone());
    // Samples through 121 s close the windows through 120 s; no barrier,
    // which would wait for their refreshes.
    let timeseries = vec![TimeSeries {
        labels: vec![
            Label {
                name: "__name__".into(),
                value: "data".into(),
            },
            Label {
                name: "job".into(),
                value: "a".into(),
            },
        ],
        samples: (1..=121)
            .map(|s| Sample {
                timestamp: s * 1000,
                value: s as f64,
            })
            .collect(),
    }];
    common::remote_write(&app, timeseries).await;
    let started = std::time::Instant::now();
    while state.engine.precompute_backlog() < 4 {
        assert!(
            started.elapsed().as_secs() < 20,
            "the windows did not close"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    state.engine.stop();
    assert!(state
        .engine
        .wait_stopped(std::time::Duration::from_secs(30)));
    drop((app, state));

    let state = Arc::new(
        DataPlane::with_options(plan, "http://127.0.0.1:1".into(), options(false)).unwrap(),
    );
    let app = router(state.clone());
    // The watermark jumped to 120 s, so the windows through 50 s were
    // skipped as past retention; [30s] ranges from 80 s on read the rest.
    for time_s in (80..=120).step_by(10) {
        let (status, body) = query(&app, SUM, time_s).await;
        assert_eq!(status, StatusCode::OK, "at {time_s} s: {body}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
