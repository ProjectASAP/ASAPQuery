//! A dropped data plane ends its engine's threads, whether or not it was
//! stopped first. Alone in its test binary, so the only engine threads in
//! the process are the ones it starts.
#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::test_support::one_query_plan;
use asap_data_plane_server::DataPlane;
use asap_ingest_engine::WallClock;

/// This process's threads that belong to an engine: the ingest
/// coordinator and shards, precompute, persist and the view-cache monitor.
fn engine_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok())
        .filter(|name| {
            ["ingest", "precompute", "persist", "view-cache"]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        })
        .count()
}

/// Whether the engine threads are gone within `timeout`.
fn engine_threads_end_within(timeout: Duration) -> bool {
    let start = Instant::now();
    while engine_threads() > 0 {
        if start.elapsed() > timeout {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

/// A data plane with one planned query and its views persisted in `dir`.
fn data_plane(dir: &tempfile::TempDir) -> DataPlane {
    let plan = one_query_plan("sum_over_time(data[10s])", false);
    let options = EngineOptions {
        clock: WallClock::stopped(),
        view_dir: Some(dir.path().to_path_buf()),
        persist_threads: 2,
        ..EngineOptions::default()
    };
    DataPlane::with_options(
        serde_json::to_string(&plan).unwrap(),
        "http://127.0.0.1:1".into(),
        options,
    )
    .unwrap()
}

/// Dropped, a data plane stops its engine, whose threads then end; one
/// stopped and waited for first is stopped again by the drop, which does
/// nothing more.
#[test]
fn a_dropped_data_plane_ends_its_engine_threads() {
    let (first_dir, second_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());

    let dropped = data_plane(&first_dir);
    assert!(engine_threads() > 0);
    drop(dropped);
    assert!(engine_threads_end_within(Duration::from_secs(5)));

    let stopped = data_plane(&second_dir);
    assert!(engine_threads() > 0);
    stopped.engine.stop();
    assert!(stopped.engine.wait_stopped(Duration::from_secs(10)));
    drop(stopped);
    assert!(engine_threads_end_within(Duration::from_secs(5)));
}
