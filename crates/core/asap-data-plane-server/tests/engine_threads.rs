//! The engine's lifecycle invariant (developer-guide/invariants.md): its
//! long-lived threads have exactly one owner, the `DataPlane`, and the
//! owner stops them. Dropping the data plane ends its engine's threads even
//! while the routes and cloned handles are still alive; stopping and
//! waiting closes the view files, so the view directory can be removed.
//! Alone in its test binary, so the only engine threads in the process are
//! the ones it starts.
#![cfg(target_os = "linux")]

use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::test_support::one_query_plan;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestError, WallClock};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

/// Held by each test: the tests count every engine thread in the process,
/// so they run one at a time.
fn one_at_a_time() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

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

/// `GET /-/ready`'s status: 200 while the engine runs, 503 once stopped.
fn ready(runtime: &tokio::runtime::Runtime, app: &axum::Router) -> StatusCode {
    let request = Request::get("/-/ready").body(Body::empty()).unwrap();
    runtime
        .block_on(app.clone().oneshot(request))
        .unwrap()
        .status()
}

/// The invariant: the data plane is the one owner of its engine's threads.
/// Dropping it ends them while its routes and cloned handles are still
/// alive; those handles neither keep the threads running nor stop them,
/// and their writes are refused with `ShuttingDown` from then on.
#[test]
fn dropping_the_owner_ends_the_engine_threads_while_handles_live() {
    let _serial = one_at_a_time();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let state = data_plane(&dir);
    let app = router(&state);
    let engine = state.engine.clone();
    let ingest = state.engine.ingest().clone();
    assert!(engine_threads() > 0);
    assert_eq!(ready(&runtime, &app), StatusCode::OK);

    drop(state);
    assert!(engine_threads_end_within(Duration::from_secs(5)));
    assert!(!engine.is_running());
    assert_eq!(ready(&runtime, &app), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        runtime.block_on(engine.advance_watermark(10_000)),
        Err(IngestError::ShuttingDown)
    );
    drop((app, engine, ingest));
    dir.close().unwrap();
}

/// Stopping and waiting returns once every committed window is written and
/// the threads have exited, so the view directory can then be removed and
/// nothing recreates it.
#[test]
fn stop_and_wait_closes_the_view_files() {
    let _serial = one_at_a_time();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let state = data_plane(&dir);
    assert!(engine_threads() > 0);
    assert!(state.stop_and_wait(Duration::from_secs(10)));
    assert!(engine_threads_end_within(Duration::from_secs(5)));
    dir.close().unwrap();
    std::thread::sleep(Duration::from_millis(200));
    assert!(!path.exists(), "{} recreated", path.display());
}
