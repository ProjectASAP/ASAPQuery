//! The data plane's lifecycle invariant (developer-guide/invariants.md):
//! its long-lived thread groups (the engine's threads, the `query-N`
//! workers and the `raw-forward` thread) have exactly one owner, the
//! `DataPlane`, and the owner stops them. Dropping the data plane ends
//! them even while the routes and cloned handles are still alive;
//! stopping and waiting leaves every committed window on disk, so the view
//! directory can be removed, and returns only once the query workers and
//! the forwarder have exited. Alone in its test binary, so the only such
//! threads in the process are the ones it starts.
#![cfg(target_os = "linux")]

use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use asap_data_plane_server::engine::{EngineOptions, PrecomputeMode};
use asap_data_plane_server::planning::test_support::one_query_plan;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestError, IngestionOptions, RawForwardOptions, WallClock};
use asap_ingest_prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

const QUERY: &str = "sum_over_time(data[10s])";

/// Held by each test: the tests count every engine thread in the process,
/// so they run one at a time.
fn one_at_a_time() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// This process's threads whose name starts with one of `prefixes`.
fn threads_named(prefixes: &[&str]) -> usize {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok())
        .filter(|name| prefixes.iter().any(|prefix| name.starts_with(prefix)))
        .count()
}

/// This process's threads that belong to an engine: the ingest
/// coordinator and shards, `raw-compress`, precompute, persist and the
/// view-cache monitor.
fn engine_threads() -> usize {
    threads_named(&[
        "ingest",
        "raw-compress",
        "precompute",
        "persist",
        "view-cache",
    ])
}

/// The `query-N` workers running in this process.
fn query_workers() -> usize {
    threads_named(&["query-"])
}

/// The `raw-forward` threads running in this process.
fn forwarders() -> usize {
    threads_named(&["raw-forward"])
}

/// `count()` once two reads 50 ms apart agree: a new thread sets its name
/// itself after it starts, so a count right after a spawn can miss it.
fn settled(count: impl Fn() -> usize) -> usize {
    let mut last = count();
    loop {
        std::thread::sleep(Duration::from_millis(50));
        let now = count();
        if now == last {
            return now;
        }
        last = now;
    }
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

/// How the data plane under test builds its views.
#[derive(Clone, Copy)]
struct Build {
    mode: PrecomputeMode,
    /// Precompute threads; more than one gives the precompute pool more
    /// than one close-time worker.
    precompute_threads: usize,
    /// How long each window's write waits, in ms.
    persist_delay_ms: u64,
}

const WINDOW_ONE_THREAD: Build = Build {
    mode: PrecomputeMode::Window,
    precompute_threads: 1,
    persist_delay_ms: 0,
};

/// A data plane with one planned query, built as `build` says, its views
/// persisted in `dir`.
fn data_plane(dir: &std::path::Path, build: Build) -> DataPlane {
    let plan = one_query_plan(QUERY, false);
    let options = EngineOptions {
        clock: WallClock::stopped(),
        no_forward: true,
        view_dir: Some(dir.to_path_buf()),
        persist_threads: 2,
        persist_delay_ms: build.persist_delay_ms,
        precompute_mode: build.mode,
        precompute_threads: build.precompute_threads,
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(0),
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    };
    DataPlane::with_options(
        serde_json::to_string(&plan).unwrap(),
        "http://127.0.0.1:1".into(),
        options,
    )
    .unwrap()
}

/// `app`'s answer to `request`: its status and body.
fn send(
    runtime: &tokio::runtime::Runtime,
    app: &axum::Router,
    request: Request<Body>,
) -> (StatusCode, String) {
    runtime.block_on(async {
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    })
}

/// `GET /-/ready`'s status: 200 while the engine runs, 503 once stopped.
fn ready(runtime: &tokio::runtime::Runtime, app: &axum::Router) -> StatusCode {
    let request = Request::get("/-/ready").body(Body::empty()).unwrap();
    send(runtime, app, request).0
}

/// One sample per second of series `data` in `(from_s, to_s]`, by Remote
/// Write; it must be accepted.
fn write(runtime: &tokio::runtime::Runtime, app: &axum::Router, from_s: i64, to_s: i64) {
    let timeseries = vec![TimeSeries {
        labels: vec![Label {
            name: "__name__".into(),
            value: "data".into(),
        }],
        samples: (from_s + 1..=to_s)
            .map(|s| Sample {
                timestamp: s * 1000,
                value: s as f64,
            })
            .collect(),
    }];
    let body = encode(&WriteRequest { timeseries });
    let request = Request::post("/api/v1/write")
        .body(Body::from(body))
        .unwrap();
    assert_eq!(send(runtime, app, request).0, StatusCode::NO_CONTENT);
}

/// The answer to [`QUERY`] at `time_s`.
fn answer(
    runtime: &tokio::runtime::Runtime,
    app: &axum::Router,
    time_s: i64,
) -> (StatusCode, String) {
    let uri = format!(
        "/api/v1/query?query={}&time={time_s}",
        form_urlencoded::byte_serialize(QUERY.as_bytes()).collect::<String>()
    );
    send(runtime, app, Request::get(uri).body(Body::empty()).unwrap())
}

/// The invariant, for a data plane built as `build` says: the data plane
/// is the one owner of its engine's threads. Dropping it ends them while
/// its routes and cloned handles are still alive; those handles neither
/// keep the threads running nor stop them, and their writes are refused
/// with `ShuttingDown` from then on.
fn dropping_the_owner_ends_the_threads(build: Build) {
    let _serial = one_at_a_time();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let state = data_plane(dir.path(), build);
    let app = router(&state);
    let engine = state.engine.clone();
    let ingest = state.engine.ingest().clone();
    assert!(engine_threads() > 0);
    assert_eq!(ready(&runtime, &app), StatusCode::OK);
    write(&runtime, &app, 0, 25);

    drop(state);
    assert!(engine_threads_end_within(Duration::from_secs(5)));
    assert!(!engine.is_running());
    assert_eq!(ready(&runtime, &app), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        runtime.block_on(engine.advance_watermark(30_000)),
        Err(IngestError::ShuttingDown)
    );
    drop((app, engine, ingest));
    dir.close().unwrap();
}

#[test]
fn dropping_the_owner_ends_the_engine_threads_while_handles_live() {
    dropping_the_owner_ends_the_threads(WINDOW_ONE_THREAD);
}

/// The same with views built as samples arrive and several close-time
/// workers, which add the shards' push state and more precompute threads.
#[test]
fn dropping_the_owner_ends_push_and_pooled_threads_while_handles_live() {
    dropping_the_owner_ends_the_threads(Build {
        mode: PrecomputeMode::Push,
        precompute_threads: 4,
        persist_delay_ms: 0,
    });
}

/// Stopping and waiting while the persist threads are behind (each write
/// delayed 200 ms, no barrier) returns true only once every committed
/// window is written: the threads end, a data plane reopened over the
/// directory answers as the first did, and the directory then removes
/// cleanly and is not recreated.
#[test]
fn stop_and_wait_writes_the_backlog_and_closes_the_view_files() {
    let _serial = one_at_a_time();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let slow_disk = Build {
        persist_delay_ms: 200,
        ..WINDOW_ONE_THREAD
    };
    let state = data_plane(&path, slow_disk);
    let app = router(&state);
    // Samples through 61 s close the windows through 60 s.
    write(&runtime, &app, 0, 61);
    let refreshed = Instant::now();
    while state.engine.stats().windows_refreshed < 6 {
        assert!(refreshed.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(state.engine.persist_backlog_windows() > 0);
    let before = answer(&runtime, &app, 60);
    assert_eq!(before.0, StatusCode::OK, "{}", before.1);
    let engine = state.engine.clone();
    assert!(state.stop_and_wait(Duration::from_secs(30)));
    assert_eq!(engine.persist_backlog_windows(), 0);
    drop((app, engine));
    assert!(engine_threads_end_within(Duration::from_secs(5)));

    let reopened = data_plane(&path, WINDOW_ONE_THREAD);
    let app = router(&reopened);
    assert_eq!(answer(&runtime, &app, 60), before);
    assert!(reopened.stop_and_wait(Duration::from_secs(10)));
    drop(app);
    assert!(engine_threads_end_within(Duration::from_secs(5)));
    dir.close().unwrap();
    std::thread::sleep(Duration::from_millis(200));
    assert!(!path.exists(), "{} recreated", path.display());
}

/// Asserts that [`QUERY`] at `time_s` is answered (200) within `timeout`:
/// the windows a write closes are committed after it is acknowledged.
fn answered_within(
    runtime: &tokio::runtime::Runtime,
    app: &axum::Router,
    time_s: i64,
    timeout: Duration,
) {
    let start = Instant::now();
    loop {
        let (status, body) = answer(runtime, app, time_s);
        if status == StatusCode::OK {
            return;
        }
        assert!(start.elapsed() < timeout, "{status}: {body}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A data plane with one planned query, no view directory, forwarding
/// every accepted Remote Write body to a raw store that refuses
/// connections, so the forwarder keeps retrying.
fn forwarding_data_plane() -> DataPlane {
    let plan = one_query_plan(QUERY, false);
    let options = EngineOptions {
        clock: WallClock::stopped(),
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(0),
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    };
    DataPlane::with_options(
        serde_json::to_string(&plan).unwrap(),
        "http://127.0.0.1:1".into(),
        options,
    )
    .unwrap()
    .with_raw_forward(RawForwardOptions::new("http://127.0.0.1:1"))
    .unwrap()
}

/// After `stop_and_wait` returns true, no `query-*` or `raw-forward`
/// thread is alive, although the routes, an engine handle and a forwarder
/// handle still are, and the forwarder was retrying a body. A query that
/// needs a worker, through the held routes, is then refused rather than
/// left waiting.
#[test]
fn stop_and_wait_ends_the_query_workers_and_the_forwarder_while_handles_live() {
    let _serial = one_at_a_time();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let state = forwarding_data_plane();
    let app = router(&state);
    let engine = state.engine.clone();
    let forwarder = state.raw_forward.clone();
    assert!(settled(query_workers) > 0);
    assert_eq!(settled(forwarders), 1);
    write(&runtime, &app, 0, 25);
    answered_within(&runtime, &app, 20, Duration::from_secs(5));

    assert!(state.stop_and_wait(Duration::from_secs(10)));
    assert_eq!(query_workers(), 0);
    assert_eq!(forwarders(), 0);
    // At 10 s, which the result cache does not hold, so it needs a worker.
    // Asked of the query engine: the routes would forward the failed query.
    let refused = runtime.block_on(engine.query_engine().instant(QUERY, 10_000));
    let reason = format!("{:?}", refused.err());
    assert!(
        reason.contains("the data plane that owns the query workers was dropped"),
        "{reason}"
    );
    drop((app, engine, forwarder));
}

/// Dropping a handle (the routes, an engine handle, the query engine, a
/// forwarder handle) stops no thread group: the query workers, the
/// forwarder and the engine keep running and serving. Dropping the owner
/// stops all three, even while a second router is still held.
#[test]
fn dropping_a_handle_never_stops_a_thread_group() {
    let _serial = one_at_a_time();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let state = forwarding_data_plane();
    let (workers, engine) = (settled(query_workers), settled(engine_threads));
    assert!(workers > 0 && engine > 0);
    assert_eq!(settled(forwarders), 1);
    let app = router(&state);
    write(&runtime, &app, 0, 25);
    drop((
        app,
        state.engine.clone(),
        state.engine.query_engine().clone(),
        state.raw_forward.clone(),
    ));
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(query_workers(), workers);
    assert_eq!(forwarders(), 1);
    assert_eq!(engine_threads(), engine);
    let app = router(&state);
    answered_within(&runtime, &app, 20, Duration::from_secs(5));
    write(&runtime, &app, 25, 30);

    drop(state);
    let ended = Instant::now();
    while query_workers() + forwarders() + engine_threads() > 0 {
        assert!(
            ended.elapsed() < Duration::from_secs(5),
            "{} query workers, {} forwarders, {} engine threads left",
            query_workers(),
            forwarders(),
            engine_threads()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(app);
}
