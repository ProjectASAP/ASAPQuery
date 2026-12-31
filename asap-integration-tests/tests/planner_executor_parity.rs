//! The data plane answers exactly what the Planner's executor answers for
//! the same installed plan and the same raw samples, on public PromQL
//! workloads: the ProjectASAP/ASAPPlanner#509 examples (`docs/examples/`) and the planner's mixed and
//! sketch-plan workloads (`tests/workloads/`, copied unchanged from
//! `tools/planner/dag-viewer/workloads/random-mixed-seed-862/`,
//! `crates/core/planner/asap-planner-cli/tests/sketch_plan_snapshots/workloads/`
//! (as `sketch-plan-*.json`) and `tools/planner/dag-viewer/memo-examples/promql/`
//! (`rangeheavy-t5-q05-q09-1h.json`)), plus the demo's dashboard workload
//! (`dashboard.json`).
//!
//! Each workload is planned by the control plane twice, for a deployment
//! that keeps raw samples and for one that does not. The data plane
//! installs the plan with `--no-forward`, takes the samples by Remote
//! Write, closes the windows with the event-time barrier and answers each
//! query over HTTP. The reference runs the same plan in process as the
//! Planner's runtime tests do: every raw sample in an `InMemoryDataStore`,
//! each refresh group refreshed in one ingestion run per window, then one
//! query run. Answers must be equal, except that a plan with a KLL
//! sketch answers within 5% (KLL seeds its compaction coin at random).
//!
//! Range queries: the mixed workloads again, each query requested as a
//! range over its last three evaluations (`range_evaluation`); the data
//! plane's matrix equals the reference's query run at each step.
//!
//! Push precompute (docs/design/parallel-precompute.md, T1 and T2): the
//! same comparison with the views built by push pipelines over K = 1, 2,
//! 4 and 8 ingest shards; and each stored view's rows equal the window
//! path's.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::mem::ManuallyDrop;
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::engine::PrecomputeMode;
use asap_data_plane_server::planning::{plan_workload, DeploymentInputs, SqlTable};
use asap_data_plane_server::{router, DataPlane};
use asap_executor::physical_planner::compile;
use asap_executor::planner::ir::operator::Source;
use asap_executor::planner::ir::schema::{DataType, FieldDataType, Schema, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::ir::{NonASAPOp, Operator};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::sources::InMemoryDataStore;
use asap_executor::values::Value;
use asap_executor::Batch;
use asap_ingest_engine::{IngestionOptions, WallClock};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use asap_planner::{IngestionRefresh, InstallablePlan, PlanningWorkload};
use asap_query_engine::EXECUTION_HEADER;
use asap_storage_engine::stored_metric;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use futures::{executor::block_on, StreamExt};
use http_body_util::BodyExt;
use serde_json::Value as Json;
use tower::ServiceExt;

/// The evaluation time: a whole hour in the past, on every window grid.
const EVALUATION_MS: i64 = 1_699_999_200_000;

/// Series per metric.
const SERIES: usize = 6;

type Labels = BTreeMap<String, String>;
/// One answer row: its series labels and value.
type Answer = (Labels, f64);

struct Point {
    labels: Labels,
    timestamp_ms: i64,
    value: f64,
}

/// The workloads compared; `PARITY_WORKLOAD=name` runs only the
/// workloads whose name contains it.
fn workloads() -> Vec<(String, PlanningWorkload)> {
    common::workloads(&std::env::var("PARITY_WORKLOAD").unwrap_or_default())
}

/// Every source the plan scans (a metric, or a SQL table over the metric
/// of its name), with the union of its `Scan`s' columns.
fn scanned_schemas(plan: &InstallablePlan) -> BTreeMap<Source, Schema> {
    let mut schemas: BTreeMap<Source, Schema> = BTreeMap::new();
    for node in &plan.dag.nodes {
        let Operator::NonASAP(NonASAPOp::Scan { source, schema, .. }) = &node.payload else {
            continue;
        };
        let known = schemas
            .entry(source.clone())
            .or_insert_with(|| schema.clone());
        for field in &schema.fields {
            if !known.fields.iter().any(|f| f.name == field.name) {
                known.fields.push(field.clone());
            }
        }
    }
    schemas
}

/// How far back from the evaluation the plan reads, at most: its views'
/// and scans' retention plus its widest refresh window.
fn reach_back_ms(plan: &InstallablePlan) -> i64 {
    let retention = plan
        .dag
        .nodes
        .iter()
        .filter_map(|n| n.retention_ms)
        .max()
        .unwrap_or(0);
    let widest = plan
        .ingestion_refresh_groups()
        .unwrap()
        .iter()
        .filter_map(|g| common::periodic_window(g).map(|w| w.width_ms))
        .max()
        .unwrap_or(0);
    (retention + 2 * widest).max(600_000) as i64
}

/// `SERIES` series of each scanned metric, every 10 s from `start_ms`
/// (exclusive) through the evaluation: a counter (`*_total`) grows, any
/// other metric takes pseudo-random values, some negative.
fn points(plan: &InstallablePlan, start_ms: i64) -> Vec<Point> {
    let mut points = Vec::new();
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as f64 / (1u64 << 53) as f64
    };
    for source in scanned_schemas(plan).keys() {
        let metric = stored_metric(source);
        let counter = metric.ends_with("_total");
        for series in 0..SERIES {
            let mut labels: Labels = [
                ("__name__", metric.to_string()),
                ("job", format!("job{}", series % 3)),
                ("instance", format!("i{series}")),
                ("region", format!("r{}", series % 2)),
                ("service", format!("s{}", series % 3)),
            ]
            .into_iter()
            .map(|(n, v)| (n.to_string(), v))
            .collect();
            // A histogram's buckets: each job gets two bucket bounds.
            if metric.ends_with("_bucket") {
                labels.insert("le".into(), ["0.1", "1", "+Inf"][series / 2 % 3].into());
            }
            let mut total = 0.0;
            let mut t = start_ms + 10_000;
            while t <= EVALUATION_MS {
                let value = if counter {
                    total += (next() * 10.0).floor();
                    total
                } else {
                    (next() * 1000.0).round() - 100.0
                };
                points.push(Point {
                    labels: labels.clone(),
                    timestamp_ms: t,
                    value,
                });
                t += 10_000;
            }
        }
    }
    points.sort_by_key(|p| p.timestamp_ms);
    points
}

// ── The data plane ─────────────────────────────────────────────────────

/// Where the data plane under test keeps its view windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Views {
    /// Decoded in memory, as without tiered view storage.
    InMemory,
    /// In the view files, with a window cache of zero bytes, so every view
    /// read decodes its windows from the files
    /// (docs/design/tiered-view-storage.md).
    EveryReadCold,
}

/// A fresh directory for the view files of one data plane under test,
/// removed when dropped.
fn fresh_view_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("asap-parity-views-")
        .tempdir()
        .unwrap()
}

/// The most files this test binary keeps open: 1024, the default soft
/// limit on many hosts. CI runners allow 65536, which hides a data plane
/// under test that leaves its files open after its case.
const OPEN_FILE_LIMIT: libc::rlim_t = 1024;

/// Lowers this process's open-file limit to [`OPEN_FILE_LIMIT`], once.
fn limit_open_files() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `getrlimit` and `setrlimit` read and write only `limit`.
        unsafe {
            assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
            limit.rlim_cur = limit.rlim_cur.min(OPEN_FILE_LIMIT);
            assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
        }
    });
}

/// A data plane under test: its routes, its state and its view directory.
/// Dropped at the end of its case, it stops the engine, whose threads
/// would otherwise keep running with the view files open, drops the routes
/// and the state, and then removes the view directory.
struct DataPlaneUnderTest {
    app: ManuallyDrop<Router>,
    state: ManuallyDrop<Arc<DataPlane>>,
    view_dir: Option<tempfile::TempDir>,
}

impl std::ops::Deref for DataPlaneUnderTest {
    type Target = Router;
    fn deref(&self) -> &Router {
        &self.app
    }
}

impl Drop for DataPlaneUnderTest {
    fn drop(&mut self) {
        // `wait_stopped` waits only for an engine told to stop.
        self.state.engine.stop();
        let stopped = self
            .state
            .engine
            .wait_stopped(std::time::Duration::from_secs(60));
        // SAFETY: dropped once, here, and not used after.
        unsafe {
            ManuallyDrop::drop(&mut self.app);
            ManuallyDrop::drop(&mut self.state);
        }
        let view_dir = self.view_dir.take().map(|dir| {
            let path = dir.path().to_path_buf();
            (dir.close(), path)
        });
        if std::thread::panicking() {
            return;
        }
        assert!(stopped, "the data plane under test did not stop");
        if let Some((removed, path)) = view_dir {
            removed.unwrap();
            assert!(!path.exists(), "{} left behind", path.display());
        }
    }
}

/// The data plane running `plan` with `--no-forward`, fed `points` by
/// Remote Write (one request per minute of event time) from `start_ms`,
/// with the barrier at the evaluation time, its result cache on or off,
/// and its view windows kept as `views` says.
async fn data_plane(
    plan: &InstallablePlan,
    points: &[Point],
    start_ms: i64,
    result_cache: bool,
    views: Views,
) -> DataPlaneUnderTest {
    // `PARITY_INGEST_THREADS=n` runs the data plane over `n` ingest shards.
    let ingest_threads = std::env::var("PARITY_INGEST_THREADS")
        .map_or(EngineOptions::default().ingest_threads, |n| {
            n.parse().unwrap()
        });
    let shards = Shards {
        ingest_threads,
        precompute_mode: PrecomputeMode::Window,
    };
    data_plane_over(plan, points, start_ms, result_cache, shards, views).await
}

/// How the data plane under test ingests: shard count and precompute mode.
#[derive(Debug, Clone, Copy)]
struct Shards {
    ingest_threads: usize,
    precompute_mode: PrecomputeMode,
}

/// As [`data_plane`], over `shards`, with view windows kept as `views`
/// says.
async fn data_plane_over(
    plan: &InstallablePlan,
    points: &[Point],
    start_ms: i64,
    result_cache: bool,
    shards: Shards,
    views: Views,
) -> DataPlaneUnderTest {
    limit_open_files();
    let (view_dir, view_cache_max_bytes) = match views {
        Views::InMemory => (None, None),
        Views::EveryReadCold => (Some(fresh_view_dir()), Some(0)),
    };
    let options = EngineOptions {
        clock: WallClock::stopped(),
        view_dir: view_dir.as_ref().map(|dir| dir.path().to_path_buf()),
        view_cache_max_bytes,
        // Two persist threads, not one per core, for each data plane.
        persist_threads: 2,
        no_forward: true,
        result_cache,
        ingest_threads: shards.ingest_threads,
        precompute_mode: shards.precompute_mode,
        // `PARITY_PRECOMPUTE_THREADS=n` computes windows on `n` threads.
        precompute_threads: std::env::var("PARITY_PRECOMPUTE_THREADS")
            .map_or(EngineOptions::default().precompute_threads, |n| {
                n.parse().unwrap()
            }),
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            max_future_ms: 0,
            stream_start_ms: Some(start_ms),
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    };
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(plan).unwrap(),
            "http://127.0.0.1:1".into(),
            options,
        )
        .unwrap(),
    );
    let app = router(state.clone());
    let mut by_minute: BTreeMap<i64, BTreeMap<&Labels, Vec<Sample>>> = BTreeMap::new();
    for point in points {
        by_minute
            .entry(point.timestamp_ms.div_euclid(60_000))
            .or_default()
            .entry(&point.labels)
            .or_default()
            .push(Sample {
                timestamp: point.timestamp_ms,
                value: point.value,
            });
    }
    for by_series in by_minute.into_values() {
        let timeseries = by_series
            .into_iter()
            .map(|(labels, samples)| TimeSeries {
                labels: labels
                    .iter()
                    .map(|(name, value)| Label {
                        name: name.clone(),
                        value: value.clone(),
                    })
                    .collect(),
                samples,
            })
            .collect();
        common::remote_write(&app, timeseries).await;
    }
    // No time limit: the push and cold-read variants of the larger
    // workloads take minutes to close their windows.
    assert_eq!(
        common::barrier_status(app.clone(), EVALUATION_MS).await,
        StatusCode::OK
    );
    DataPlaneUnderTest {
        app: ManuallyDrop::new(app),
        state: ManuallyDrop::new(state),
        view_dir,
    }
}

/// The data plane's answer to `query` at the evaluation time, or its error.
async fn served_answer(app: &Router, query: &str) -> Result<Vec<Answer>, String> {
    let uri = format!(
        "/api/v1/query?{}",
        form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", &format!("{}", EVALUATION_MS as f64 / 1000.0))
            .finish()
    );
    let response = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let execution = response.headers().get(EXECUTION_HEADER).cloned();
    let body: Json =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    if status != StatusCode::OK {
        return Err(body["error"].as_str().unwrap_or_default().to_string());
    }
    assert_eq!(execution.unwrap(), "plan");
    let mut answers: Vec<Answer> = body["data"]["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|series| {
            let labels: Labels = serde_json::from_value(series["metric"].clone()).unwrap();
            let value: f64 = match series["value"][1].as_str().unwrap() {
                "NaN" => f64::NAN,
                "+Inf" => f64::INFINITY,
                "-Inf" => f64::NEG_INFINITY,
                v => v.parse().unwrap(),
            };
            (labels, value)
        })
        .collect();
    answers.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(answers)
}

fn sample_value(value: &Json) -> f64 {
    match value.as_str().unwrap() {
        "NaN" => f64::NAN,
        "+Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        v => v.parse().unwrap(),
    }
}

/// The data plane's answer to `query` as a range from `start_ms` to
/// `end_ms` at `step_ms`: each step's answer rows, or its error.
async fn served_range(
    app: &Router,
    query: &str,
    (start_ms, end_ms, step_ms): (i64, i64, i64),
) -> Result<BTreeMap<i64, Vec<Answer>>, String> {
    let uri = format!(
        "/api/v1/query_range?{}",
        form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("start", &format!("{}", start_ms as f64 / 1000.0))
            .append_pair("end", &format!("{}", end_ms as f64 / 1000.0))
            .append_pair("step", &format!("{}", step_ms as f64 / 1000.0))
            .finish()
    );
    let response = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body: Json =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    if status != StatusCode::OK {
        return Err(body["error"].as_str().unwrap_or_default().to_string());
    }
    assert_eq!(body["data"]["resultType"], "matrix");
    let mut steps: BTreeMap<i64, Vec<Answer>> = (0..)
        .map(|i| start_ms + i * step_ms)
        .take_while(|t| *t <= end_ms)
        .map(|t| (t, Vec::new()))
        .collect();
    for series in body["data"]["result"].as_array().unwrap() {
        let labels: Labels = serde_json::from_value(series["metric"].clone()).unwrap();
        for value in series["values"].as_array().unwrap() {
            let time_ms = (value[0].as_f64().unwrap() * 1000.0).round() as i64;
            steps
                .get_mut(&time_ms)
                .unwrap()
                .push((labels.clone(), sample_value(&value[1])));
        }
    }
    for answers in steps.values_mut() {
        answers.sort_by(|a, b| a.0.cmp(&b.0));
    }
    Ok(steps)
}

// ── The reference: the Planner's executor in process ───────────────────

fn raw_tables(plan: &InstallablePlan, points: &[Point]) -> InMemoryDataStore {
    let mut store = InMemoryDataStore::default();
    for (source, schema) in scanned_schemas(plan) {
        let schema = Arc::new(schema);
        let rows = points
            .iter()
            .filter(|p| p.labels["__name__"] == stored_metric(&source))
            .map(|point| {
                schema
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| match field.name.as_str() {
                        PROMQL_SERIES_IDENTITY => {
                            Value::Utf8(serde_json::to_string(&point.labels).unwrap().into())
                        }
                        _ if Some(index) == schema.time_index => {
                            Value::Timestamp(point.timestamp_ms)
                        }
                        "value" if field.dtype == FieldDataType::Plain(DataType::Float64) => {
                            Value::Float64(point.value)
                        }
                        label => {
                            Value::Utf8(point.labels.get(label).cloned().unwrap_or_default().into())
                        }
                    })
                    .collect()
            })
            .collect();
        let batch = Batch::try_new(schema.clone(), rows).unwrap();
        store = store
            .with_appended_raw_data(source.clone(), schema, None)
            .unwrap();
        // One batch covering every time: every read returns it whole.
        store
            .append_raw_data(&source, (i64::MIN, i64::MAX), vec![batch])
            .unwrap();
    }
    store
}

/// Each query's answers (or the executor's error) from the plan run in
/// process over `points`: every refresh group's windows `(e - W, e]` with
/// `e ≡ p (mod W)`, `start_ms <= e - W` and `e <= T`, then one query run
/// at `T` per root.
fn reference_answers(
    plan: &InstallablePlan,
    points: &[Point],
    start_ms: i64,
) -> Vec<Result<Vec<Answer>, String>> {
    let times = vec![vec![EVALUATION_MS]; plan.dag.roots.len()];
    reference_answers_at(plan, points, start_ms, &times)
        .into_iter()
        .map(|mut answers| answers.remove(0))
        .collect()
}

/// As [`reference_answers`], with one query run of root `i` at each of
/// `times[i]`.
fn reference_answers_at(
    plan: &InstallablePlan,
    points: &[Point],
    start_ms: i64,
    times: &[Vec<i64>],
) -> Vec<Vec<Result<Vec<Answer>, String>>> {
    let dag = &plan.dag;
    let views = plan.materialized_views().unwrap();
    let limits = Limits { max_bytes: 4 << 30 };
    let mut store = Arc::new(raw_tables(plan, points));
    let groups = plan.ingestion_refresh_groups().unwrap();
    // Each group's compiled refresh and window width, and every window
    // `(end - width, end]` of every group, run in end order (groups in plan
    // order at one end), as the data plane closes them: a view read by a
    // later group keeps only its retention, so a group cannot run all its
    // windows before the group reading it.
    let mut runs = Vec::new();
    let mut windows = Vec::new();
    for (index, group) in groups.iter().enumerate() {
        let window = common::periodic_window(group).unwrap();
        let (width, phase) = (window.width_ms as i64, window.phase_ms as i64);
        let ids: Vec<u64> = group.views.iter().map(|v| v.node_id as u64).collect();
        let in_group: BTreeSet<_> = group.views.iter().map(|v| v.node_id).collect();
        let read: Vec<_> = views
            .iter()
            .filter(|v| {
                !in_group.contains(&v.node_id)
                    && group
                        .views
                        .iter()
                        .any(|g| g.inputs.materialized_views.contains(&v.node_id))
            })
            .cloned()
            .collect();
        runs.push((compile(dag, &read, &ids).unwrap(), width));
        // The first window starting at or after `start_ms`.
        let mut end = start_ms + width + (phase - start_ms - width).rem_euclid(width);
        while end <= EVALUATION_MS {
            windows.push((end, index));
            end += width;
        }
    }
    windows.sort_unstable();
    for (end, index) in windows {
        let (compiled, width) = &runs[index];
        let outputs = {
            let instance = compiled.instantiate(store.clone()).unwrap();
            let context = RunContext::new(
                Scope::Ingestion {
                    window_start_ms: end - width,
                    window_end_ms: end,
                },
                limits.clone(),
            )
            .unwrap();
            block_on(
                instance
                    .execute_ingestion(compiled.roots(), context)
                    .unwrap(),
            )
            .unwrap()
        };
        let store = Arc::get_mut(&mut store).unwrap();
        for (root, batches) in compiled.roots().iter().zip(outputs) {
            let view = groups[index]
                .views
                .iter()
                .find(|v| v.node_id as u64 == *root)
                .unwrap();
            let batches = batches.iter().map(|b| (**b).clone()).collect();
            store
                .append_materialized_view(view, (end - width, end), batches)
                .unwrap();
        }
    }
    dag.roots
        .iter()
        .zip(times)
        .map(|(&root, times)| {
            times
                .iter()
                .map(|&time_ms| reference_run(plan, &store, &views, root, time_ms))
                .collect()
        })
        .collect()
}

/// `root`'s answer from one query run at `time_ms` over `store`.
fn reference_run(
    plan: &InstallablePlan,
    store: &Arc<InMemoryDataStore>,
    views: &[asap_planner::MaterializedView],
    root: usize,
    time_ms: i64,
) -> Result<Vec<Answer>, String> {
    let limits = Limits { max_bytes: 4 << 30 };
    let read: Vec<_> = views
        .iter()
        .filter(|v| reaches_without_passing_a_view(plan, root, v.node_id, views))
        .cloned()
        .collect();
    let compiled = compile(&plan.dag, &read, &[root as u64]).map_err(|e| e.to_string())?;
    let instance = compiled
        .instantiate(store.clone())
        .map_err(|e| e.to_string())?;
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: time_ms,
        },
        limits,
    )
    .unwrap();
    let schema = compiled.output_schema(root as u64).unwrap();
    let batches = block_on(async {
        let mut output = instance
            .execute(compiled.roots(), context)
            .map_err(|e| e.to_string())?
            .remove(0);
        let mut batches = Vec::new();
        while let Some(batch) = output.next().await {
            batches.push((*batch.map_err(|e| e.to_string())?).clone());
        }
        Ok::<_, String>(batches)
    })?;
    Ok(answers(&schema, &batches))
}

/// Whether `view` is a view slot of `root`'s query run: reached from it
/// without passing another view.
fn reaches_without_passing_a_view(
    plan: &InstallablePlan,
    root: usize,
    view: usize,
    views: &[asap_planner::MaterializedView],
) -> bool {
    let is_view = |id: usize| views.iter().any(|v| v.node_id == id);
    let mut pending = vec![root];
    let mut seen = BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        if id == view {
            return true;
        }
        if is_view(id) {
            continue;
        }
        pending.extend(
            plan.dag
                .edges
                .iter()
                .filter(|e| e.consumer == id)
                .map(|e| e.producer),
        );
    }
    false
}

/// Answer rows: the series identity's labels and other non-empty text
/// columns, the Float64 value (Int64 for a `count`); sorted by labels.
fn answers(schema: &Schema, batches: &[Batch]) -> Vec<Answer> {
    let mut answers: Vec<Answer> = batches
        .iter()
        .flat_map(Batch::to_rows)
        .map(|row| {
            let mut labels = Labels::new();
            let mut value = f64::NAN;
            for (field, cell) in schema.fields.iter().zip(&row) {
                match cell {
                    Value::Utf8(text) if field.name == PROMQL_SERIES_IDENTITY => {
                        let identity: Labels = serde_json::from_str(text).unwrap();
                        labels.extend(identity);
                    }
                    Value::Utf8(text) if !text.is_empty() => {
                        labels.insert(field.name.clone(), text.to_string());
                    }
                    Value::Float64(v) => value = *v,
                    // A `count` answers in integers (no Float64 column then).
                    Value::Int64(v) => value = *v as f64,
                    _ => {}
                }
            }
            (labels, value)
        })
        .collect();
    answers.sort_by(|a, b| a.0.cmp(&b.0));
    answers
}

/// Whether two answers are equal: the same series with the same values,
/// within `relative` of each other.
/// Both answers within `relative` of each other, or both errors.
fn same_answers(
    a: &Result<Vec<Answer>, String>,
    b: &Result<Vec<Answer>, String>,
    relative: f64,
) -> bool {
    match (a, b) {
        (Ok(a), Ok(b)) => same_within(a, b, relative),
        (Err(_), Err(_)) => true,
        _ => false,
    }
}

/// Both range answers equal at every step within `relative`, or both
/// errors.
fn same_matrices(
    a: &Result<BTreeMap<i64, Vec<Answer>>, String>,
    b: &Result<BTreeMap<i64, Vec<Answer>>, String>,
    relative: f64,
) -> bool {
    match (a, b) {
        (Ok(a), Ok(b)) => {
            a.len() == b.len()
                && a.iter().all(|(time_ms, rows)| {
                    b.get(time_ms)
                        .is_some_and(|other| same_within(rows, other, relative))
                })
        }
        (Err(_), Err(_)) => true,
        _ => false,
    }
}

fn same_within(a: &[Answer], b: &[Answer], relative: f64) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.0 == y.0
                && (x.1 == y.1
                    || (x.1.is_nan() && y.1.is_nan())
                    || (x.1 - y.1).abs() <= relative * y.1.abs().max(1.0))
        })
}

/// How far apart two runs of `plan` may answer. A KLL sketch seeds its
/// compaction coin at random, so two builds of the same window over enough
/// samples differ, within the sketch's error; every other state is
/// deterministic.
fn tolerance(plan: &InstallablePlan) -> f64 {
    let randomized = serde_json::to_string(&plan.dag)
        .unwrap()
        .contains("\"KLL\"");
    if randomized {
        0.05
    } else {
        1e-9
    }
}

/// Every public workload, planned with and without raw samples kept: each
/// query the reference answers, the data plane answers the same; each
/// query the reference cannot answer, the data plane does not answer
/// either. At least ten workload plans are compared query by query.
#[tokio::test(flavor = "multi_thread")]
async fn the_data_plane_answers_what_the_planner_executor_answers() {
    compare_instant_answers(Views::InMemory).await;
}

/// V1 (docs/design/tiered-view-storage.md): the same comparison with every
/// view window read cold from the view files.
#[tokio::test(flavor = "multi_thread")]
async fn with_every_view_read_cold_the_data_plane_answers_what_the_planner_executor_answers() {
    compare_instant_answers(Views::EveryReadCold).await;
}

async fn compare_instant_answers(views: Views) {
    let mut compared_plans = 0;
    let mut compared_queries = 0;
    let mut compared_non_empty = 0;
    let mut report = Vec::new();
    let mut mismatches = Vec::new();
    for (name, workload) in workloads() {
        for raw_data_retained in [true, false] {
            let label = format!("{name} (raw data retained: {raw_data_retained})");
            let mut inputs = DeploymentInputs::default();
            inputs.deployment_capabilities.raw_data_retained = raw_data_retained;
            let plan = match plan_workload(&workload, &inputs) {
                Ok((plan, _)) => plan,
                Err(error) => {
                    report.push(format!("{label}: not planned: {error}"));
                    continue;
                }
            };
            let start_ms = EVALUATION_MS - reach_back_ms(&plan);
            let points = points(&plan, start_ms);
            let expected = reference_answers(&plan, &points, start_ms);
            let app = data_plane(&plan, &points, start_ms, true, views).await;
            let uncached = data_plane(&plan, &points, start_ms, false, views).await;
            let mut answered = 0;
            let mut non_empty = 0;
            let tolerance = tolerance(&plan);
            for (query, expected) in plan.query_texts.iter().zip(&expected) {
                let served = served_answer(&app, query).await;
                // Asked again: from the result cache, the same answer; and
                // the same as without the cache.
                let again = served_answer(&app, query).await;
                let without_cache = served_answer(&uncached, query).await;
                if !same_answers(&again, &served, 0.0)
                    || !same_answers(&without_cache, &served, tolerance)
                {
                    mismatches.push(format!(
                        "{label}: {query}: cached {again:?}, first {served:?}, without the cache {without_cache:?}"
                    ));
                }
                match (expected, &served) {
                    (Ok(expected), Ok(served)) if same_within(served, expected, tolerance) => {
                        answered += 1;
                        non_empty += usize::from(!served.is_empty());
                    }
                    (Err(_), Err(_)) => {
                        report.push(format!("{label}: {query}: neither answers: {expected:?}"))
                    }
                    _ => mismatches.push(format!(
                        "{label}: {query}:\n  data plane {served:?}\n  reference  {expected:?}"
                    )),
                }
            }
            compared_queries += answered;
            compared_non_empty += non_empty;
            if answered > 0 {
                compared_plans += 1;
            }
            report.push(format!(
                "{label}: {answered}/{} queries equal ({non_empty} with rows), {} nodes, {} views",
                plan.query_texts.len(),
                plan.dag.nodes.len(),
                plan.materialized_views().unwrap().len()
            ));
        }
    }
    println!("{}", report.join("\n"));
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    // Equal answers must not be equal only because both are empty.
    assert!(
        compared_non_empty * 10 >= compared_queries * 9,
        "only {compared_non_empty} of {compared_queries} equal answers have rows"
    );
    assert!(
        compared_plans >= 10 || std::env::var("PARITY_WORKLOAD").is_ok(),
        "only {compared_plans} plans compared ({compared_queries} queries)"
    );
}

/// Steps per range request in the range comparison.
const RANGE_STEPS: u64 = 3;

/// `workload` with each repeating query requested as a range over its last
/// `RANGE_STEPS` evaluations, at its interval; and each query's step.
fn with_range_evaluation(workload: &PlanningWorkload) -> (PlanningWorkload, Vec<i64>) {
    let mut json = serde_json::to_value(workload).unwrap();
    let mut steps = Vec::new();
    for entry in json["query_workload"]["repeating_queries"]
        .as_array_mut()
        .unwrap()
    {
        let step_ms = entry["demand"]["fixed_interval_at"]["interval"]
            .as_u64()
            .unwrap();
        entry["range_evaluation"] =
            serde_json::json!({"step_ms": step_ms, "span_ms": step_ms * (RANGE_STEPS - 1)});
        steps.push(step_ms as i64);
    }
    (serde_json::from_value(json).unwrap(), steps)
}

/// The mixed workloads with every query requested as a range: at each
/// step, the data plane's matrix holds what the reference's query run at
/// that time answers, or neither answers.
#[tokio::test(flavor = "multi_thread")]
async fn range_queries_answer_what_the_planner_executor_answers_at_each_step() {
    compare_range_answers(Views::InMemory).await;
}

/// V1 (docs/design/tiered-view-storage.md): the same comparison with every
/// view window read cold from the view files, steps sharing the windows
/// they decode through the window cache.
#[tokio::test(flavor = "multi_thread")]
async fn with_every_view_read_cold_range_queries_answer_what_the_planner_executor_answers() {
    compare_range_answers(Views::EveryReadCold).await;
}

async fn compare_range_answers(views: Views) {
    let mut compared_steps = 0;
    let mut non_empty_steps = 0;
    let mut report = Vec::new();
    let mut mismatches = Vec::new();
    for (name, workload) in workloads().into_iter().filter(|(name, _)| {
        name.starts_with("random-mixed-seed-862-0") && name.as_str() <= "random-mixed-seed-862-03"
    }) {
        let (workload, steps) = with_range_evaluation(&workload);
        for raw_data_retained in [true, false] {
            let label = format!("{name} as ranges (raw data retained: {raw_data_retained})");
            let mut inputs = DeploymentInputs::default();
            inputs.deployment_capabilities.raw_data_retained = raw_data_retained;
            // Each range is asked once, cold, after all its data is in: the
            // result cache holds none of its earlier steps, so the plan
            // must keep every step's inputs (no final_query_results_cached).
            inputs.deployment_capabilities.final_query_results_cached = false;
            let plan = match plan_workload(&workload, &inputs) {
                Ok((plan, _)) => plan,
                Err(error) => {
                    report.push(format!("{label}: not planned: {error}"));
                    continue;
                }
            };
            let start_ms = EVALUATION_MS - reach_back_ms(&plan);
            let points = points(&plan, start_ms);
            let times: Vec<Vec<i64>> = steps
                .iter()
                .map(|step| {
                    (0..RANGE_STEPS as i64)
                        .rev()
                        .map(|i| EVALUATION_MS - i * step)
                        .collect()
                })
                .collect();
            let expected = reference_answers_at(&plan, &points, start_ms, &times);
            let uncached = data_plane(&plan, &points, start_ms, false, views).await;
            let app = data_plane(&plan, &points, start_ms, true, views).await;
            let mut equal = 0;
            for ((query, expected), (step, times)) in plan
                .query_texts
                .iter()
                .zip(&expected)
                .zip(steps.iter().zip(&times))
            {
                let range = (times[0], EVALUATION_MS, *step);
                let served = served_range(&app, query, range).await;
                // Asked again: every step from the result cache, the same
                // matrix; and the same as without the cache.
                let again = served_range(&app, query, range).await;
                let without_cache = served_range(&uncached, query, range).await;
                if !same_matrices(&again, &served, 0.0)
                    || !same_matrices(&without_cache, &served, tolerance(&plan))
                {
                    mismatches.push(format!(
                        "{label}: {query}: cached {again:?}, first {served:?}, without the cache {without_cache:?}"
                    ));
                }
                match served {
                    Ok(served) => {
                        for (time_ms, expected) in times.iter().zip(expected) {
                            let served = &served[time_ms];
                            match expected {
                                Ok(expected) if same_within(served, expected, tolerance(&plan)) => {
                                    equal += 1;
                                    non_empty_steps += usize::from(!served.is_empty());
                                }
                                _ => mismatches.push(format!(
                                    "{label}: {query} at {time_ms}:\n  data plane {served:?}\n  reference  {expected:?}"
                                )),
                            }
                        }
                    }
                    Err(error) if expected.iter().any(Result::is_err) => report.push(format!(
                        "{label}: {query}: neither answers every step: {error}"
                    )),
                    Err(error) => mismatches.push(format!(
                        "{label}: {query}: data plane {error}, reference {expected:?}"
                    )),
                }
            }
            compared_steps += equal;
            report.push(format!(
                "{label}: {equal}/{} steps equal",
                plan.query_texts.len() * RANGE_STEPS as usize
            ));
        }
    }
    println!("{}", report.join("\n"));
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    assert!(
        compared_steps >= 100 || std::env::var("PARITY_WORKLOAD").is_ok(),
        "only {compared_steps} steps compared"
    );
    assert!(
        non_empty_steps * 10 >= compared_steps * 9,
        "only {non_empty_steps} of {compared_steps} equal steps have rows"
    );
}

/// T1. Push precompute answers what the Planner's executor answers (and so
/// what the window path answers, which the test above checks) on every
/// parity workload, raw data kept and not kept, over K = 1, 2, 4 and 8
/// ingest shards. KLL plans within 5%, as above.
#[tokio::test(flavor = "multi_thread")]
async fn push_precompute_answers_what_the_planner_executor_answers() {
    let mut mismatches = Vec::new();
    let mut compared = 0;
    // `PARITY_PUSH_SHARDS=1,4,8,12` overrides the shard counts.
    let shard_counts: Vec<usize> = std::env::var("PARITY_PUSH_SHARDS")
        .map(|v| v.split(',').map(|n| n.parse().unwrap()).collect())
        .unwrap_or_else(|_| vec![1, 2, 4, 8]);
    for ingest_threads in shard_counts {
        let shards = Shards {
            ingest_threads,
            precompute_mode: PrecomputeMode::Push,
        };
        for (name, workload) in workloads() {
            for raw_data_retained in [true, false] {
                let label = format!("{name} (raw kept: {raw_data_retained}, K = {ingest_threads})");
                let Ok((plan, _)) = plan_workload(&workload, &common::inputs(raw_data_retained))
                else {
                    continue;
                };
                let start_ms = EVALUATION_MS - reach_back_ms(&plan);
                let points = points(&plan, start_ms);
                let expected = reference_answers(&plan, &points, start_ms);
                let app = data_plane_over(
                    &plan,
                    &points,
                    start_ms,
                    false,
                    shards,
                    Views::EveryReadCold,
                )
                .await;
                for (query, expected) in plan.query_texts.iter().zip(&expected) {
                    let served = served_answer(&app, query).await;
                    match (expected, &served) {
                        (Ok(expected), Ok(served))
                            if same_within(served, expected, tolerance(&plan)) =>
                        {
                            compared += 1
                        }
                        (Err(_), Err(_)) => {}
                        _ => mismatches.push(format!(
                            "{label}: {query}:\n  push      {served:?}\n  reference {expected:?}"
                        )),
                    }
                }
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    assert!(compared >= 40, "only {compared} answers compared");
}

/// One stored view window, comparable across two data planes: its range
/// and its rows, each printed and the rows sorted (so by keys).
type StoredWindow = ((i64, i64), Vec<String>);

/// Every stored view's windows, by view.
fn stored_views(state: &DataPlane) -> BTreeMap<String, Vec<StoredWindow>> {
    state
        .engine
        .snapshot()
        .view_rows()
        .into_iter()
        .map(|(view, windows)| {
            let windows = windows
                .into_iter()
                .map(|(range, batches)| {
                    let mut rows: Vec<String> = batches
                        .iter()
                        .flat_map(Batch::to_rows)
                        .map(|row| format!("{row:?}"))
                        .collect();
                    rows.sort();
                    (range, rows)
                })
                .collect();
            (format!("{view}"), windows)
        })
        .collect()
}

/// A stored window's range and row count.
type WindowShape = ((i64, i64), usize);

/// The stored windows' ranges and row counts only, for views whose states
/// may differ within the plan's target (KLL compacts at random).
fn shapes(views: &BTreeMap<String, Vec<StoredWindow>>) -> BTreeMap<String, Vec<WindowShape>> {
    views
        .iter()
        .map(|(view, windows)| {
            let shape = windows
                .iter()
                .map(|(range, rows)| (*range, rows.len()))
                .collect();
            (view.clone(), shape)
        })
        .collect()
}

/// Each view's windows within its retention of its newest window: those
/// ending less than `retention_ms` before it, and the newest itself (the
/// windows the store keeps by retention, the storage engine's
/// `oldest_kept_end`). Both data planes must hold exactly these: no window
/// that recent is skipped as expired or evicted. Older windows leave the
/// store lazily (at the view's next append), and a narrower level is held
/// until its readers commit, so how many such windows linger at the end of
/// a run depends on the order windows were committed in and on when each
/// shard reported, which differ between push and the window path and from
/// run to run; and no query reads them.
fn within_retention(
    views: BTreeMap<String, Vec<StoredWindow>>,
    plan: &InstallablePlan,
) -> BTreeMap<String, Vec<StoredWindow>> {
    let retention_ms: BTreeMap<String, i64> = plan
        .ingestion_refresh_groups()
        .unwrap()
        .iter()
        .flat_map(|group| &group.views)
        .map(|view| {
            let retention = asap_storage_engine::kept_ms(view);
            (format!("{}", view.node_id), retention)
        })
        .collect();
    views
        .into_iter()
        .map(|(view, windows)| {
            let newest_end = windows.last().map_or(i64::MIN, |w| w.0 .1);
            // A view of no refresh group keeps every window.
            let retention = retention_ms.get(&view).copied().unwrap_or(i64::MAX);
            let oldest_kept_end = newest_end.saturating_sub(retention);
            let windows = windows
                .into_iter()
                .filter(|w| w.0 .1 > oldest_kept_end || w.0 .1 == newest_end)
                .collect();
            (view, windows)
        })
        .collect()
}

/// Where two data planes' stored views first differ, for the failure
/// message: the view, and the window's range and rows on each side.
fn first_difference(
    expected: &BTreeMap<String, Vec<StoredWindow>>,
    served: &BTreeMap<String, Vec<StoredWindow>>,
) -> String {
    let views: std::collections::BTreeSet<&String> = expected.keys().chain(served.keys()).collect();
    for view in views {
        let (left, right) = (expected.get(view), served.get(view));
        let (Some(left), Some(right)) = (left, right) else {
            return format!(
                "view {view} only in one ({:?} / {:?})",
                left.map(Vec::len),
                right.map(Vec::len)
            );
        };
        for at in 0..left.len().max(right.len()) {
            let (l, r) = (left.get(at), right.get(at));
            if l != r {
                let show = |w: Option<&StoredWindow>| {
                    w.map(|(range, rows)| {
                        format!("{range:?} {} rows, first {:?}", rows.len(), rows.first())
                    })
                };
                let span = |w: &[StoredWindow]| (w.first().map(|w| w.0), w.last().map(|w| w.0));
                return format!(
                    "view {view} window #{at} of {}/{}: window path {:?}, push {:?}; windows: window path {:?}, push {:?}",
                    left.len(),
                    right.len(),
                    show(l),
                    show(r),
                    span(left),
                    span(right)
                );
            }
        }
    }
    "shapes differ".into()
}

/// T2. Push precompute stores the same view rows as the window path: the
/// same windows within each view's retention, and per (view, window) the
/// same keys and the same states (exact values, or
/// sketch bytes). KLL plans store the same windows and keys; their states
/// may differ within the target, which T1 checks through the answers.
#[tokio::test(flavor = "multi_thread")]
async fn push_precompute_stores_the_window_paths_view_rows() {
    let window = Shards {
        ingest_threads: 4,
        precompute_mode: PrecomputeMode::Window,
    };
    let push = Shards {
        ingest_threads: 4,
        precompute_mode: PrecomputeMode::Push,
    };
    let mut mismatches = Vec::new();
    let mut compared_views = 0;
    for (name, workload) in workloads() {
        for raw_data_retained in [true, false] {
            let label = format!("{name} (raw kept: {raw_data_retained})");
            let Ok((plan, _)) = plan_workload(&workload, &common::inputs(raw_data_retained)) else {
                continue;
            };
            let start_ms = EVALUATION_MS - reach_back_ms(&plan);
            let points = points(&plan, start_ms);
            let by_window =
                data_plane_over(&plan, &points, start_ms, false, window, Views::InMemory).await;
            let by_push =
                data_plane_over(&plan, &points, start_ms, false, push, Views::InMemory).await;
            let expected = within_retention(stored_views(&by_window.state), &plan);
            let served = within_retention(stored_views(&by_push.state), &plan);
            compared_views += expected.len();
            let equal = if tolerance(&plan) > 1e-9 {
                shapes(&expected) == shapes(&served)
            } else {
                expected == served
            };
            if !equal {
                mismatches.push(format!(
                    "{label}: stored views differ: {}; stats: window path {:?}, push {:?}",
                    first_difference(&expected, &served),
                    by_window.state.engine.stats(),
                    by_push.state.engine.stats()
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    assert!(compared_views >= 20, "only {compared_views} views compared");
}

// ── ClickHouse SQL: ASAPQuery's SQL shapes ─────────────────────────────

/// ASAPQuery's SQL shapes over the table `cpu_usage` (`tests/sql/`), each
/// over a trailing 10 s window written `BETWEEN DATEADD(s, -10, NOW()) AND
/// NOW()` (or half-open), and the tables they read.
fn sql_workload() -> (PlanningWorkload, Vec<SqlTable>) {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sql");
    let read = |file: &str| std::fs::read_to_string(dir.join(file)).unwrap();
    (
        serde_json::from_str(&read("clickhouse-sql-shapes.json")).unwrap(),
        serde_json::from_str(&read("tables.json")).unwrap(),
    )
}

/// The label `L1` of each of the ten `cpu_usage` series: four, three, two
/// and one series per value, so no two values have as many rows.
const SQL_L1: [&str; 10] = ["a", "a", "a", "a", "b", "b", "b", "c", "c", "d"];

/// Ten series of `cpu_usage` (labels `L1` to `L4`), a sample every second
/// `offset_ms` after it, from `start_ms` through the evaluation, with
/// pseudo-random values, some negative. With an offset of half a second no
/// sample is on a window's bound.
fn sql_points(start_ms: i64, offset_ms: i64) -> Vec<Point> {
    let mut points = Vec::new();
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as f64 / (1u64 << 53) as f64
    };
    for (series, l1) in SQL_L1.iter().enumerate() {
        let labels: Labels = [
            ("__name__", "cpu_usage".to_string()),
            ("L1", l1.to_string()),
            ("L2", format!("x{}", series % 3)),
            ("L3", format!("y{}", series % 2)),
            ("L4", format!("z{series}")),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect();
        let mut t = start_ms + offset_ms;
        while t <= EVALUATION_MS {
            points.push(Point {
                labels: labels.clone(),
                timestamp_ms: t,
                value: (next() * 1000.0).round() - 100.0,
            });
            t += 1_000;
        }
    }
    points.sort_by_key(|p| p.timestamp_ms);
    points
}

/// `query` as a client asks for it at `time_ms`: each `NOW()` written as
/// that time's UTC datetime.
fn at_time(query: &str, time_ms: i64) -> String {
    let datetime = chrono::DateTime::from_timestamp_millis(time_ms)
        .unwrap()
        .format("'%Y-%m-%d %H:%M:%S'")
        .to_string();
    query.replace("NOW()", &datetime)
}

/// A SQL answer row: its text cells, then its value.
type SqlRow = (Vec<String>, f64);

/// `rows` sorted by cells, then value.
fn sorted(mut rows: Vec<SqlRow>) -> Vec<SqlRow> {
    rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
    rows
}

/// TabSeparated `body`: each line's cells, the last its value, in order.
fn tab_separated_rows(body: &[u8]) -> Vec<SqlRow> {
    let text = std::str::from_utf8(body).unwrap();
    text.lines()
        .map(|line| {
            let mut cells: Vec<String> = line.split('\t').map(str::to_string).collect();
            let value = match cells.pop().unwrap().as_str() {
                "nan" => f64::NAN,
                value => value.parse().unwrap(),
            };
            (cells, value)
        })
        .collect()
}

/// Rows as they are compared: in their order for a query whose `ORDER BY`
/// orders them, else sorted.
fn compared(query: &str, rows: Vec<SqlRow>) -> Vec<SqlRow> {
    match query.contains("ORDER BY") {
        true => rows,
        false => sorted(rows),
    }
}

/// The ClickHouse route's response to `request`: its status,
/// `x-asap-execution` and body.
async fn clickhouse_response(
    app: &Router,
    request: Request<Body>,
) -> (StatusCode, Option<String>, Vec<u8>) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let execution = response
        .headers()
        .get(EXECUTION_HEADER)
        .map(|value| value.to_str().unwrap().to_string());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, execution, body.to_vec())
}

/// The data plane's answer to the ClickHouse SQL `query` on
/// `/clickhouse/query`, its rows in order, or its error.
async fn served_sql(app: &Router, query: &str) -> Result<Vec<SqlRow>, String> {
    let request = Request::post("/clickhouse/query")
        .body(Body::from(query.to_string()))
        .unwrap();
    let (status, execution, body) = clickhouse_response(app, request).await;
    if status != StatusCode::OK {
        return Err(String::from_utf8_lossy(&body).into_owned());
    }
    assert_eq!(execution.as_deref(), Some("plan"));
    Ok(tab_separated_rows(&body))
}

/// [`answers`] as SQL rows: the label values in label-name order, as the
/// ClickHouse route writes them.
fn sql_rows(answers: &[Answer]) -> Vec<SqlRow> {
    sorted(
        answers
            .iter()
            .map(|(labels, value)| (labels.values().cloned().collect(), *value))
            .collect(),
    )
}

fn same_sql_rows(a: &[SqlRow], b: &[SqlRow], relative: f64) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.0 == y.0
                && (x.1 == y.1
                    || (x.1.is_nan() && y.1.is_nan())
                    || (x.1 - y.1).abs() <= relative * y.1.abs().max(1.0))
        })
}

/// Each of ASAPQuery's SQL shapes, planned with and without raw samples
/// kept, asked on the ClickHouse route with its window's time written
/// out, at the evaluation time and 5 s before it (a window ending off the
/// plan's 10 s grid): the data plane answers what the Planner's executor
/// answers for the planned query at that time, with as many columns, and
/// a top-k's rows in descending order. Every shape is answered on the
/// grid, and off it with raw samples kept; without them neither answers
/// off the grid (the views hold the grid's windows only).
#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_sql_queries_answer_what_the_planner_executor_answers() {
    let (workload, tables) = sql_workload();
    let mut report = Vec::new();
    let mut mismatches = Vec::new();
    for raw_data_retained in [true, false] {
        let mut inputs = DeploymentInputs::default();
        inputs.deployment_capabilities.raw_data_retained = raw_data_retained;
        inputs.sql_tables = tables.clone();
        let label = format!("raw data retained: {raw_data_retained}");
        let plan = match plan_workload(&workload, &inputs) {
            Ok((plan, _)) => plan,
            Err(error) => {
                assert!(!raw_data_retained, "not planned: {error}");
                report.push(format!("{label}: not planned: {error}"));
                continue;
            }
        };
        let start_ms = EVALUATION_MS - reach_back_ms(&plan);
        let points = sql_points(start_ms, 500);
        let times = [EVALUATION_MS, EVALUATION_MS - 5_000];
        let expected = reference_answers_at(
            &plan,
            &points,
            start_ms,
            &vec![times.to_vec(); plan.dag.roots.len()],
        );
        let app = data_plane(&plan, &points, start_ms, true, Views::InMemory).await;
        let tolerance = tolerance(&plan);
        for (query, expected) in plan.query_texts.iter().zip(&expected) {
            for (time_ms, expected) in times.iter().zip(expected) {
                let served = served_sql(&app, &at_time(query, *time_ms)).await;
                let descending = |rows: &[SqlRow]| rows.windows(2).all(|w| w[0].1 >= w[1].1);
                match (expected, &served) {
                    (Ok(expected), Ok(served))
                        if !served.is_empty()
                            && (!query.contains("DESC") || descending(served))
                            && same_sql_rows(
                                &sorted(served.clone()),
                                &sql_rows(expected),
                                tolerance,
                            ) =>
                    {
                        report.push(format!(
                            "{label}: at {time_ms}: {query}: {} rows equal",
                            served.len()
                        ))
                    }
                    (Err(_), Err(_)) if !raw_data_retained && *time_ms != EVALUATION_MS => {
                        report.push(format!("{label}: at {time_ms}: {query}: neither answers"))
                    }
                    _ => mismatches.push(format!(
                        "{label}: at {time_ms}: {query}:\n  data plane {served:?}\n  reference  {expected:?}"
                    )),
                }
            }
        }
    }
    println!("{}", report.join("\n"));
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// The two `L1` values with the most distinct `L4` in the window, `ORDER
/// BY … DESC LIMIT 2` over a distinct count, planned without raw samples:
/// the per-`L1` distinct counts are read from sketches kept at ingestion
/// time (exact below their capacity) and ranked. `L1` `a`, `b`, `c`, `d`
/// have 4, 3, 2 and 1 series, each its own `L4`, so the answer is `a` 4
/// then `b` 3.
#[tokio::test(flavor = "multi_thread")]
async fn a_distinct_count_top_k_is_ranked_from_sketches_without_raw_samples() {
    let query = "SELECT L1, COUNT(DISTINCT L4) AS c FROM cpu_usage \
                 WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW() \
                 GROUP BY L1 ORDER BY c DESC LIMIT 2";
    let (mut workload, tables) = sql_workload();
    let mut repeating = workload.query_workload.repeating_queries.take().unwrap();
    repeating.truncate(1);
    repeating[0].query = serde_json::from_value(serde_json::json!(query)).unwrap();
    repeating[0].requirements = serde_json::from_value(serde_json::json!({"accuracy": {
        "accuracy_metric": "relative", "max_error": 0.05, "failure_probability": 0.05,
        "accuracy_scope": "per_value"}}))
    .unwrap();
    workload.query_workload.repeating_queries = Some(repeating);
    let mut inputs = DeploymentInputs::default();
    inputs.deployment_capabilities.raw_data_retained = false;
    inputs.sql_tables = tables;
    let (plan, _) = plan_workload(&workload, &inputs).unwrap_or_else(|e| panic!("{e}"));
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw samples kept"
    );
    let reads_sketches = plan.dag.nodes.iter().any(|node| {
        node.output_schema
            .fields
            .iter()
            .any(|field| matches!(field.dtype, FieldDataType::Sketch(_)))
    });
    assert!(reads_sketches, "the distinct counts are read from sketches");
    let start_ms = EVALUATION_MS - reach_back_ms(&plan);
    let points = sql_points(start_ms, 500);
    let app = data_plane(&plan, &points, start_ms, true, Views::InMemory).await;
    let row = |l1: &str, distinct: f64| (vec![l1.to_string()], distinct);
    assert_eq!(
        served_sql(&app, &at_time(query, EVALUATION_MS)).await,
        Ok(vec![row("a", 4.0), row("b", 3.0)])
    );
}

/// The planned window is the Planner's `(T - w, T]` whether the query
/// writes `BETWEEN` (SQL's `[T - w, T]`) or a half-open `[T - w, T)`: with
/// a sample on every whole second, a 10 s window counts ten samples per
/// series, where SQL's `BETWEEN` counts eleven.
#[tokio::test(flavor = "multi_thread")]
async fn a_planned_window_is_open_at_its_start_and_closed_at_its_end() {
    let (workload, tables) = sql_workload();
    let inputs = DeploymentInputs {
        sql_tables: tables,
        ..DeploymentInputs::default()
    };
    let (plan, _) = plan_workload(&workload, &inputs).unwrap();
    let start_ms = EVALUATION_MS - reach_back_ms(&plan);
    let points = sql_points(start_ms, 0);
    let app = data_plane(&plan, &points, start_ms, true, Views::InMemory).await;
    let query = "SELECT COUNT(value) FROM cpu_usage \
                 WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW()";
    let served = served_sql(&app, &at_time(query, EVALUATION_MS)).await;
    let in_window = |from_ms: i64, to_ms: i64| {
        points
            .iter()
            .filter(|p| p.timestamp_ms >= from_ms && p.timestamp_ms <= to_ms)
            .count() as f64
    };
    let between = in_window(EVALUATION_MS - 10_000, EVALUATION_MS);
    let planned = in_window(EVALUATION_MS - 9_999, EVALUATION_MS);
    assert_eq!((planned, between), (100.0, 110.0));
    assert_eq!(served, Ok(vec![(vec![], planned)]));
}

/// A planned comparison with an absolute time (here on a label column; an
/// absolute bound on the time column next to a trailing window does not
/// plan yet, ProjectASAP/ASAPPlanner#1648) matches only a request with
/// that time; a request for a format other than TabSeparated is not
/// answered from the plan. The data plane runs with `--no-forward`, so
/// either is refused (501, the reason as text).
#[tokio::test(flavor = "multi_thread")]
async fn only_the_planned_absolute_bound_and_tab_separated_are_the_plans() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sql");
    let workload: PlanningWorkload =
        serde_json::from_str(&std::fs::read_to_string(dir.join("absolute-bound.json")).unwrap())
            .unwrap();
    let (_, tables) = sql_workload();
    let inputs = DeploymentInputs {
        sql_tables: tables,
        ..DeploymentInputs::default()
    };
    let (plan, _) = plan_workload(&workload, &inputs).unwrap();
    let start_ms = EVALUATION_MS - reach_back_ms(&plan);
    let points = sql_points(start_ms, 500);
    let app = data_plane(&plan, &points, start_ms, true, Views::InMemory).await;
    let query = at_time(&plan.query_texts[0], EVALUATION_MS);
    assert_eq!(served_sql(&app, &query).await, Ok(vec![(vec![], 100.0)]));
    let moved = query.replace("21:00:00", "21:00:01");
    assert_ne!(moved, query);
    let refused = |request: Request<Body>| {
        let app = app.clone();
        async move {
            let (status, execution, body) = clickhouse_response(&app, request).await;
            assert_eq!(
                (status, execution.as_deref()),
                (StatusCode::NOT_IMPLEMENTED, Some("refused"))
            );
            String::from_utf8(body).unwrap()
        }
    };
    let body = refused(
        Request::post("/clickhouse/query")
            .body(Body::from(moved))
            .unwrap(),
    )
    .await;
    assert!(body.contains("has no query"), "{body}");
    let json = Request::post("/clickhouse/query")
        .header("X-ClickHouse-Format", "JSON")
        .body(Body::from(query.clone()))
        .unwrap();
    assert!(refused(json).await.contains("TabSeparated, not JSON"));
    let tsv = Request::post("/clickhouse/query?default_format=TSV")
        .body(Body::from(query))
        .unwrap();
    assert_eq!(clickhouse_response(&app, tsv).await.0, StatusCode::OK);
}

/// The same SQL shapes, planned with raw samples kept, answered by the
/// data plane and by ClickHouse over the same rows, none on a window's
/// bound (where the planned window differs from SQL's:
/// [`a_planned_window_is_open_at_its_start_and_closed_at_its_end`]):
/// equal, a top-k's rows in the same order, an approximate query's within
/// its 5 % error target. Needs a ClickHouse
/// server's HTTP interface at `CLICKHOUSE_URL`, where it creates and drops
/// the table `asap_sql_parity.cpu_usage`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a ClickHouse server at CLICKHOUSE_URL"]
async fn clickhouse_sql_queries_answer_what_clickhouse_answers() {
    let url = std::env::var("CLICKHOUSE_URL").expect("CLICKHOUSE_URL");
    let client = reqwest::Client::new();
    let run = |sql: String| {
        let request = client.post(&url).body(sql);
        async move {
            let response = request.send().await.unwrap();
            let status = response.status();
            let body = response.bytes().await.unwrap();
            assert!(status.is_success(), "{}", String::from_utf8_lossy(&body));
            body
        }
    };
    let (workload, tables) = sql_workload();
    let inputs = DeploymentInputs {
        sql_tables: tables,
        ..DeploymentInputs::default()
    };
    let (plan, _) = plan_workload(&workload, &inputs).unwrap();
    let start_ms = EVALUATION_MS - reach_back_ms(&plan);
    let points = sql_points(start_ms, 500);
    let app = data_plane(&plan, &points, start_ms, true, Views::InMemory).await;
    run("CREATE DATABASE IF NOT EXISTS asap_sql_parity".into()).await;
    run("DROP TABLE IF EXISTS asap_sql_parity.cpu_usage".into()).await;
    run(
        "CREATE TABLE asap_sql_parity.cpu_usage (time DateTime64(3, 'UTC'), value Float64, \
         L1 String, L2 String, L3 String, L4 String) ENGINE = MergeTree ORDER BY time"
            .into(),
    )
    .await;
    let rows: String = points
        .iter()
        .map(|point| {
            format!(
                "{}\t{}\t{}\t{}\t{}\t{}\n",
                point.timestamp_ms as f64 / 1000.0,
                point.value,
                point.labels["L1"],
                point.labels["L2"],
                point.labels["L3"],
                point.labels["L4"]
            )
        })
        .collect();
    run(format!(
        "INSERT INTO asap_sql_parity.cpu_usage FORMAT TabSeparated\n{rows}"
    ))
    .await;
    let mut mismatches = Vec::new();
    for (entry, query) in workload.query_workload.entries().zip(&plan.query_texts) {
        let request = at_time(query, EVALUATION_MS);
        let served = served_sql(&app, &request).await;
        let clickhouse_query = request.replace("FROM cpu_usage", "FROM asap_sql_parity.cpu_usage");
        let clickhouse = compared(query, tab_separated_rows(&run(clickhouse_query).await));
        let served = served.map(|rows| compared(query, rows));
        let relative = match entry.requirements.accuracy.max_error {
            error if error > 0.0 => error,
            _ => 1e-9,
        };
        match &served {
            Ok(served) if !served.is_empty() && same_sql_rows(served, &clickhouse, relative) => {}
            _ => mismatches.push(format!(
                "{query}:\n  data plane {served:?}\n  ClickHouse {clickhouse:?}"
            )),
        }
    }
    run("DROP DATABASE asap_sql_parity".into()).await;
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// Per-`L1` sums of `cpu_usage` over the fixed range `(start, end]`, asked
/// every 10 s on a deployment that keeps no raw data: the plan, `start` and
/// `end`. Its one view is refreshed once, over exactly the range.
fn fixed_range_plan() -> (InstallablePlan, i64, i64) {
    let (_, tables) = sql_workload();
    let workload: PlanningWorkload = serde_json::from_value(serde_json::json!({
        "query_workload": {"language": {"sql": "clickhouse_sql"}, "repeating_queries": [{
            "query": "SELECT L1, SUM(value) FROM cpu_usage \
                      WHERE time > '2023-11-14 21:58:30' AND time <= '2023-11-14 21:59:00' \
                      GROUP BY L1",
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 10.0}}, "sources": {
            "cpu_usage": {"series_count": 10, "metric_type": "gauge", "sample_interval": 1000},
        }},
    }))
    .unwrap();
    let mut inputs = DeploymentInputs {
        sql_tables: tables,
        ..DeploymentInputs::default()
    };
    inputs.deployment_capabilities.raw_data_retained = false;
    let (plan, _) = plan_workload(&workload, &inputs).unwrap();
    let end_ms = EVALUATION_MS - 60_000;
    let start_ms = end_ms - 30_000;
    assert!(plan.raw_data_retention().unwrap().is_empty());
    let groups = plan.ingestion_refresh_groups().unwrap();
    assert_eq!(groups.len(), 1);
    let IngestionRefresh::Once(window) = groups[0].refresh else {
        panic!("refreshed once: {:?}", groups[0].refresh);
    };
    assert_eq!((window.start_ms, window.end_ms), (start_ms, end_ms));
    (plan, start_ms, end_ms)
}

/// `plan` installed with no forwarding and no allowed lateness, its stream
/// declared to start at `stream_start_ms`, its views kept in `view_dir`.
fn install_fixed_range_in(
    plan: &InstallablePlan,
    stream_start_ms: Option<i64>,
    view_dir: Option<std::path::PathBuf>,
) -> Result<Router, String> {
    let options = EngineOptions {
        view_dir,
        clock: WallClock::stopped(),
        no_forward: true,
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms,
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    };
    DataPlane::with_options(
        serde_json::to_string(plan).unwrap(),
        "http://127.0.0.1:1".into(),
        options,
    )
    .map(|state| router(Arc::new(state)))
    .map_err(|error| format!("{error:#}"))
}

/// [`install_fixed_range_in`] with the views in memory only.
fn install_fixed_range(
    plan: &InstallablePlan,
    stream_start_ms: Option<i64>,
) -> Result<Router, String> {
    install_fixed_range_in(plan, stream_start_ms, None)
}

/// Writes the `points` in `(after_ms, through_ms]`, one series a sample.
async fn write_between(app: &Router, points: &[Point], after_ms: i64, through_ms: i64) {
    let sent = points
        .iter()
        .filter(|point| after_ms < point.timestamp_ms && point.timestamp_ms <= through_ms)
        .map(|point| TimeSeries {
            labels: point
                .labels
                .iter()
                .map(|(name, value)| Label {
                    name: name.clone(),
                    value: value.clone(),
                })
                .collect(),
            samples: vec![Sample {
                timestamp: point.timestamp_ms,
                value: point.value,
            }],
        })
        .collect();
    common::remote_write(app, sent).await;
}

/// The per-`L1` sums of the `points` in `(after_ms, through_ms]`.
fn sums_between(points: &[Point], after_ms: i64, through_ms: i64) -> Vec<SqlRow> {
    let mut sums: BTreeMap<String, f64> = BTreeMap::new();
    for point in points
        .iter()
        .filter(|point| after_ms < point.timestamp_ms && point.timestamp_ms <= through_ms)
    {
        *sums.entry(point.labels["L1"].clone()).or_default() += point.value;
    }
    sums.into_iter().map(|(l1, sum)| (vec![l1], sum)).collect()
}

/// A fixed range is not ready before the watermark reaches its end; then it
/// is answered with the sums of exactly its rows, and still is long after,
/// with the samples around it ignored. A sample of it that comes less than
/// the retention margin late is added; a later one is not.
#[tokio::test(flavor = "multi_thread")]
async fn a_fixed_range_is_built_once_and_answered_without_raw_data() {
    let (plan, start_ms, end_ms) = fixed_range_plan();
    let stream_start_ms = EVALUATION_MS - 600_000;
    let points = sql_points(stream_start_ms, 500);
    let query = &plan.query_texts[0];
    let app = install_fixed_range(&plan, Some(stream_start_ms)).unwrap();

    let last_on_time_ms = end_ms - 10_000;
    write_between(&app, &points, stream_start_ms, last_on_time_ms).await;
    let unanswered = served_sql(&app, query).await;
    assert!(
        unanswered
            .as_ref()
            .is_err_and(|reason| reason.contains("does not cover the query")),
        "not ready: {unanswered:?}"
    );

    common::barrier(&app, end_ms).await;
    let built = sorted(served_sql(&app, query).await.unwrap());
    let expected = sums_between(&points, start_ms, last_on_time_ms);
    assert!(
        same_sql_rows(&built, &expected, 1e-9),
        "{built:?} vs {expected:?}"
    );

    // The samples after the range, then late ones of the range: 30 s past
    // its end they are added; 60 s past it (the margin) they are not.
    let mut added_through_ms = last_on_time_ms;
    for (passed_ms, late_through_ms, added) in [
        (30_000, last_on_time_ms + 5_000, true),
        (60_000, end_ms, false),
    ] {
        write_between(
            &app,
            &points,
            end_ms + passed_ms - 30_000,
            end_ms + passed_ms,
        )
        .await;
        common::barrier(&app, end_ms + passed_ms).await;
        let expected = sums_between(&points, start_ms, added_through_ms);
        let kept = sorted(served_sql(&app, query).await.unwrap());
        assert!(
            same_sql_rows(&kept, &expected, 1e-9),
            "{passed_ms} ms past: {kept:?} vs {expected:?}"
        );
        write_between(&app, &points, added_through_ms, late_through_ms).await;
        common::barrier(&app, end_ms + passed_ms + 1).await;
        if added {
            added_through_ms = late_through_ms;
        }
        let expected = sums_between(&points, start_ms, added_through_ms);
        let after_late = sorted(served_sql(&app, query).await.unwrap());
        assert!(
            same_sql_rows(&after_late, &expected, 1e-9),
            "late, {passed_ms} ms past: {after_late:?} vs {expected:?}"
        );
    }
}

/// A fixed range built before a restart answers alike after it, and is not
/// built again from the samples that come after the restart, though some
/// are in the range. A restart before the range is built leaves it not
/// ready: the samples before the restart are gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_keeps_a_fixed_range_and_never_builds_it_from_part_of_its_samples() {
    let (plan, start_ms, end_ms) = fixed_range_plan();
    let stream_start_ms = EVALUATION_MS - 600_000;
    let points = sql_points(stream_start_ms, 600);
    let query = &plan.query_texts[0];
    let restart_ms = start_ms + 10_000;
    for built in [true, false] {
        let dir =
            std::env::temp_dir().join(format!("asap-fixed-range-{built}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let install =
            || install_fixed_range_in(&plan, Some(stream_start_ms), Some(dir.clone())).unwrap();
        let app = install();
        let through_ms = if built { end_ms } else { restart_ms };
        write_between(&app, &points, stream_start_ms, through_ms).await;
        common::barrier(&app, through_ms).await;
        drop(app);

        let app = install();
        for resent_from_ms in [None, Some(restart_ms)] {
            if let Some(from_ms) = resent_from_ms {
                write_between(&app, &points, from_ms, end_ms + 10_000).await;
                common::barrier(&app, end_ms + 10_000).await;
            }
            let answer = served_sql(&app, query).await;
            if built {
                let answer = sorted(answer.unwrap());
                let expected = sums_between(&points, start_ms, end_ms);
                assert!(
                    same_sql_rows(&answer, &expected, 1e-9),
                    "{resent_from_ms:?}: {answer:?} vs {expected:?}"
                );
            } else {
                assert!(
                    answer
                        .as_ref()
                        .is_err_and(|reason| reason.contains("does not cover the query")),
                    "{resent_from_ms:?}: {answer:?}"
                );
            }
        }
        drop(app);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The range starts before the declared stream start: its earlier samples
/// never come, so the plan is refused at install.
#[test]
fn a_fixed_range_before_the_stream_start_is_refused_at_install() {
    let (plan, start_ms, _) = fixed_range_plan();
    let refused = install_fixed_range(&plan, Some(start_ms + 1_000)).unwrap_err();
    assert!(refused.contains("starts before the stream"), "{refused}");
    assert!(install_fixed_range(&plan, Some(start_ms)).is_ok());
}

/// Without a declared stream start, the range is built only when the first
/// sample is at or before its start; else its earlier samples may have been
/// missed, and it is never answered, late samples or not.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_declared_stream_start_a_fixed_range_needs_a_first_sample_before_it() {
    let (plan, start_ms, end_ms) = fixed_range_plan();
    let points = sql_points(EVALUATION_MS - 600_000, 500);
    for (after_ms, built) in [(start_ms - 10_000, true), (start_ms + 10_000, false)] {
        let app = install_fixed_range(&plan, None).unwrap();
        write_between(&app, &points, after_ms, end_ms).await;
        common::barrier(&app, end_ms + 10_000).await;
        write_between(&app, &points, start_ms, start_ms + 1_000).await;
        common::barrier(&app, end_ms + 11_000).await;
        let answer = served_sql(&app, &plan.query_texts[0]).await;
        assert_eq!(
            answer.is_ok(),
            built,
            "samples after {after_ms}: {answer:?}"
        );
    }
}
