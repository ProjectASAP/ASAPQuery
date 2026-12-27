//! Collector views (docs/design/collector-sketch-ingest.md): a view of the
//! plan a collector builds arrives as OTLP states on `/v1/metrics`, is
//! checked, staged, deduplicated and merged, committed when its request
//! ends (later states of a committed window merge into it), and answers
//! queries as the view the data plane builds from the same samples does.
//!
//! The OTLP bodies are built as the collector's OTAP codec writes a
//! summary point, with the view identity and collector instance id in the
//! metric's metadata and the state as `asap_sketchlib`'s ASAPv1 bytes of a
//! `DdSketch` fed the samples of one series and window, as the collector's
//! processor builds it, behind its sequence frame. The views of exact
//! accumulators, whose states are fixed-width records, are tested in
//! [`exact`] with the same harness.

#[path = "../common/mod.rs"]
mod common;
mod exact;
mod held_records;

use common::collector_states::{
    body, joined, match_key, metric, post, text, under_key, wait_for, State,
};

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use asap_collector_contract::view_match::ViewMatchKey;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_data_plane_server::collector_views_file::{start_then_save, PREVIOUS_FILE_NAME};
use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::engine::PrecomputeMode;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::CollectorViewOptions;
use asap_ingest_engine::{IngestionOptions, RawMetrics, WallClock};
use asap_ingest_otlp::proto::collector::metrics::v1::ExportMetricsServiceRequest;
use asap_ingest_otlp::proto::common::v1::{any_value, AnyValue};
use asap_ingest_otlp::proto::metrics::v1::Metric;
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use asap_planner::{assign_to_source, InstallablePlan, PhysicalASAPNodeId, SourceCapabilities};
use asap_sketchlib::DdSketch;
use axum::http::StatusCode;
use axum::Router;
use serde_json::Value;

const QUERY: &str = "quantile_over_time(0.99, data[5m])";
const JOBS: [&str; 2] = ["a", "b"];
const RANGE_MS: i64 = 300_000;

/// The plan of [`QUERY`] (a DDSketch chain over `data`, the plan's one
/// view), with the chain's node id, width and DDSketch α.
fn plan() -> (InstallablePlan, usize, i64, f64) {
    let (plan, node, width_ms, alpha) = plan_for(&common::inputs_without_levels(false));
    assert_eq!(plan.materialized_views().unwrap().len(), 1);
    (plan, node, width_ms, alpha)
}

/// The plan of [`QUERY`] for `inputs`, with its DDSketch chain's node id,
/// width and α.
fn plan_for(
    inputs: &asap_data_plane_server::planning::DeploymentInputs,
) -> (InstallablePlan, usize, i64, f64) {
    plan_of(&[QUERY], inputs)
}

/// The plan of `queries` (each asked as [`QUERY`] is) for `inputs`, with
/// its DDSketch chain's node id, width and α.
fn plan_of(
    queries: &[&str],
    inputs: &asap_data_plane_server::planning::DeploymentInputs,
) -> (InstallablePlan, usize, i64, f64) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/workloads/sketch-plan-quantile-single.json");
    let mut workload: Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let repeating = &mut workload["query_workload"]["repeating_queries"];
    let asked = repeating[0].clone();
    *repeating = queries
        .iter()
        .map(|query| {
            let mut asked = asked.clone();
            asked["query"] = (*query).into();
            asked
        })
        .collect();
    let workload = serde_json::from_value(workload).unwrap();
    let plan = plan_workload(&workload, inputs).unwrap().0;
    let chain = plan
        .dag
        .nodes
        .iter()
        .map(|node| serde_json::to_value(node).unwrap())
        .find(|node| !node["payload"]["ASAP"]["SummaryTumblingWindowChain"].is_null())
        .expect("the plan builds a chain");
    let payload = &chain["payload"]["ASAP"]["SummaryTumblingWindowChain"];
    assert_eq!(
        payload["summary_type"],
        serde_json::json!({"Sketch": "DDSketch"})
    );
    let width_ms = payload["tumbling_window_width_ms"].as_i64().unwrap();
    let alpha = chain["parameters"]["DDSketch"]["alpha"].as_f64().unwrap();
    (
        plan,
        chain["id"].as_u64().unwrap() as usize,
        width_ms,
        alpha,
    )
}

/// A sample value of `job` at second `s`: within the sketch's domain.
fn value(job: &str, s: i64) -> f64 {
    (s % 97) as f64 + if job == "a" { 0.5 } else { 3.25 }
}

/// The query time: a multiple of the 10 s evaluation interval, 20 s ago,
/// so every window it reads has ended.
fn query_time_ms() -> i64 {
    let now = asap_storage_engine::wall_clock_ms();
    now - now.rem_euclid(10_000) - 20_000
}

fn no_forward(stream_start_ms: i64) -> EngineOptions {
    EngineOptions {
        no_forward: true,
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(stream_start_ms),
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    }
}

/// [`no_forward`]'s ingestion, storing no metric's raw samples: the
/// collector views' metric is read only by them.
fn reading_no_raw_metric() -> IngestionOptions {
    IngestionOptions {
        raw_metrics: RawMetrics::Listed(BTreeSet::new()),
        ..no_forward(0).ingestion
    }
}

fn data_plane(plan: &InstallablePlan, options: EngineOptions) -> (Router, Arc<DataPlane>) {
    let plan = serde_json::to_string(plan).unwrap();
    let state =
        Arc::new(DataPlane::with_options(plan, "http://127.0.0.1:1".into(), options).unwrap());
    (router(state.clone()), state)
}

/// The options of a data plane whose collector builds view `node`, with
/// the server's default push precompute (the data plane it is compared
/// with builds by window).
fn collector_options(plan: &InstallablePlan, node: usize) -> EngineOptions {
    EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions {
            plan_id: Some(plan.dag.plan_id()),
            views: BTreeSet::from([node]),
            ..CollectorViewOptions::default()
        },
        ingestion: reading_no_raw_metric(),
        ..no_forward(0)
    }
}

/// A data plane of [`collector_options`].
fn collector_data_plane(plan: &InstallablePlan, node: usize) -> (Router, Arc<DataPlane>) {
    data_plane(plan, collector_options(plan, node))
}

/// [`collector_data_plane`] on `clock`, persisting its views in
/// `view_dir` when given.
fn collector_data_plane_on(
    plan: &InstallablePlan,
    node: usize,
    clock: &WallClock,
    view_dir: Option<&Path>,
) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        clock: clock.clone(),
        view_dir: view_dir.map(Path::to_path_buf),
        ..collector_options(plan, node)
    };
    data_plane(plan, options)
}

/// [`collector_data_plane`] installed after a plan whose collector views
/// had `previous_plan_match_keys`, on a manual clock one second past
/// `time_ms`: no window closes by the clock during a test, and each
/// request's windows commit at the next barrier.
fn reinstalled_collector_data_plane(
    plan: &InstallablePlan,
    node: usize,
    time_ms: i64,
    previous_plan_match_keys: Vec<ViewMatchKey>,
) -> (Router, Arc<DataPlane>) {
    let options = collector_options(plan, node);
    let options = EngineOptions {
        collector: CollectorViewOptions {
            previous_plan_match_keys,
            ..options.collector.clone()
        },
        clock: WallClock::manual(time_ms + 1_000),
        ..options
    };
    data_plane(plan, options)
}

/// The default collector's close delay plus the skew allowance (8 s): how
/// long after a window's end it closes when no state comes.
fn close_wait_ms() -> i64 {
    CollectorViewOptions::default().close_wait_ms as i64
}

/// One second's samples of each job in `(from_ms, to_ms]`.
fn samples(job: &str, from_ms: i64, to_ms: i64) -> Vec<(i64, f64)> {
    (from_ms / 1000 + 1..=to_ms / 1000)
        .map(|s| (s * 1000, value(job, s)))
        .collect()
}

/// The answer of [`QUERY`] at `time_ms` from a data plane that builds the
/// view itself from the samples in `(time_ms − 5 m, time_ms]`.
async fn built_here(plan: &InstallablePlan, time_ms: i64) -> Value {
    built_here_without(plan, time_ms, (0, 0)).await
}

/// [`built_here`] with no sample in `(gap.0, gap.1]`: the feed stopped.
async fn built_here_without(plan: &InstallablePlan, time_ms: i64, gap: (i64, i64)) -> Value {
    let (app, _state) = data_plane(plan, no_forward(time_ms - RANGE_MS));
    let timeseries = JOBS
        .iter()
        .map(|job| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "data".into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: samples(job, time_ms - RANGE_MS, time_ms)
                .into_iter()
                .filter(|(timestamp, _)| !(gap.0 < *timestamp && *timestamp <= gap.1))
                .map(|(timestamp, value)| Sample { timestamp, value })
                .collect(),
        })
        .collect();
    common::remote_write(&app, timeseries).await;
    common::barrier(&app, time_ms).await;
    let (status, _, body) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["result"].as_array().unwrap().len(), JOBS.len());
    body
}

/// The ASAPv1 bytes of a DDSketch of α `alpha` fed `samples`.
fn sketch_state(alpha: f64, samples: &[(i64, f64)]) -> Vec<u8> {
    let mut sketch = DdSketch::new(alpha);
    for (_, value) in samples {
        sketch.try_add(value).unwrap();
    }
    sketch.to_asapv1().unwrap()
}

/// Each job's state per window of `(time_ms − 5 m, time_ms]`.
fn states(alpha: f64, width_ms: i64, time_ms: i64) -> Vec<State> {
    let mut states = Vec::new();
    for job in JOBS {
        let mut end_ms = time_ms - RANGE_MS + width_ms;
        while end_ms <= time_ms {
            states.push(State {
                job,
                end_ms,
                state_bytes: sketch_state(alpha, &samples(job, end_ms - width_ms, end_ms)),
                instance_id: 1,
                sequence: 0,
            });
            end_ms += width_ms;
        }
    }
    states
}

/// A view whose states come from the collector answers exactly as the
/// view the data plane builds from the same samples (DDSketch states of
/// equal α fed equal samples are equal); its metric's raw samples, read by
/// that view only, are not stored.
#[tokio::test(flavor = "multi_thread")]
async fn collector_states_answer_as_the_view_built_here() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let states = states(alpha, width_ms, time_ms);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let windows = (RANGE_MS / width_ms) as f64;
    let committed =
        format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}");
    wait_for(&state, &committed, windows).await;
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
    assert_eq!(
        metric(
            &state,
            &format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"staged\"}}")
        ),
        states.len() as f64
    );

    // Raw samples of `data` are not kept: only the collector view reads them.
    let timeseries = vec![TimeSeries {
        labels: vec![Label {
            name: "__name__".into(),
            value: "data".into(),
        }],
        samples: vec![Sample {
            timestamp: time_ms,
            value: 1.0,
        }],
    }];
    common::remote_write(&app, timeseries).await;
    for _ in 0..100 {
        if state.engine.stats().samples_unrouted == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(state.engine.stats().samples_unrouted, 1);
}

/// Two queries reading one merge of a collector view's windows share it:
/// with no raw data, so no watermark, the merge at an evaluation time is
/// still computed once and read by the other query, as it is over windows
/// built here, and both answer as over windows built here.
#[tokio::test(flavor = "multi_thread")]
async fn queries_sharing_a_merge_of_collector_windows_compute_it_once() {
    const MEDIAN: &str = "quantile_over_time(0.5, data[5m])";
    let (plan, node, width_ms, alpha) =
        plan_of(&[QUERY, MEDIAN], &common::inputs_without_levels(false));
    let time_ms = query_time_ms();
    let (app, state) = collector_data_plane(&plan, node);
    let shared = state.engine.shared_nodes() as u64;
    assert!(
        shared > 0,
        "the plan shares no query-time OneEvaluation node"
    );
    let states = states(alpha, width_ms, time_ms);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let committed =
        format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}");
    wait_for(&state, &committed, (RANGE_MS / width_ms) as f64).await;

    let (reference_app, _reference) = data_plane(&plan, no_forward(time_ms - RANGE_MS));
    let timeseries = JOBS
        .iter()
        .map(|job| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "data".into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: samples(job, time_ms - RANGE_MS, time_ms)
                .into_iter()
                .map(|(timestamp, value)| Sample { timestamp, value })
                .collect(),
        })
        .collect();
    common::remote_write(&reference_app, timeseries).await;
    common::barrier(&reference_app, time_ms).await;

    for query in [QUERY, MEDIAN] {
        let uri = common::instant_uri(query, time_ms / 1000);
        let (status, _, answer) = common::get(&app, &uri).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer, common::get(&reference_app, &uri).await.2, "{query}");
    }
    let results = state.engine.query_time_results();
    assert_eq!(
        (results.computes(), results.hits()),
        (shared, shared),
        "the second query recomputed the shared merge"
    );
}

/// A view built here from a collector view (a wider level of the window
/// chain, merged from the collector's narrower windows) waits for the
/// collector view's windows, and answers as the levels built here from the
/// samples do.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_reading_a_collector_view_is_built_from_its_states() {
    let (plan, node, width_ms, alpha) = plan_for(&common::inputs(false));
    let views = plan.materialized_views().unwrap();
    assert!(
        views
            .iter()
            .any(|view| view.inputs.materialized_views.contains(&node)),
        "no view reads the chain"
    );
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let states = states(alpha, width_ms, time_ms);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let committed =
        format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}");
    wait_for(&state, &committed, (RANGE_MS / width_ms) as f64).await;
    let mut answer = Value::Null;
    for _ in 0..100 {
        let (status, _, body) =
            common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
        answer = body;
        if status == StatusCode::OK {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(answer, expected);
}

/// A window's two partial states (a collector restarted inside it: each
/// instance's full, of its own instance id) are merged into the window's state:
/// it answers as the state of all its samples does. A repeat of either
/// partial, before or after the merge, and after the window committed, is
/// a duplicate; a state of a window past its view's retention is dropped
/// as late.
#[tokio::test(flavor = "multi_thread")]
async fn partials_merge_repeats_are_duplicates_late_states_drop() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let mut all = states(alpha, width_ms, time_ms);
    // Job `a`'s newest window as two partials: its first and its second
    // half of the samples.
    let newest = all
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    let whole = samples("a", time_ms - width_ms, time_ms);
    let (first, second) = whole.split_at(whole.len() / 2);
    all[newest].state_bytes = sketch_state(alpha, first);
    let second = State {
        job: "a",
        end_ms: time_ms,
        state_bytes: sketch_state(alpha, second),
        instance_id: 2,
        sequence: 0,
    };
    let first_again = State {
        job: "a",
        end_ms: time_ms,
        state_bytes: all[newest].state_bytes.clone(),
        instance_id: 1,
        sequence: 0,
    };
    all.push(State {
        job: "a",
        end_ms: time_ms,
        state_bytes: all[newest].state_bytes.clone(),
        instance_id: 1,
        sequence: 0,
    });
    let second_again = State {
        job: "a",
        end_ms: time_ms,
        state_bytes: second.state_bytes.clone(),
        instance_id: 2,
        sequence: 0,
    };
    all.push(second);
    all.push(first_again);
    assert_eq!(post(&app, body(&plan, node, width_ms, &all)).await, 0);
    let windows = (RANGE_MS / width_ms) as f64;
    let line = |outcome: &str| {
        format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"{outcome}\"}}")
    };
    wait_for(
        &state,
        &format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}"),
        windows,
    )
    .await;
    assert_eq!(metric(&state, &line("duplicate")), 2.0);
    assert_eq!(metric(&state, &line("merged")), 1.0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);

    // After the commit: a repeat is still a duplicate; a state of a window
    // an hour old, past the view's retention, is late.
    let past_retention = State {
        job: "b",
        end_ms: time_ms - 3_600_000,
        state_bytes: sketch_state(alpha, &[(time_ms, 1.0)]),
        instance_id: 1,
        sequence: 0,
    };
    assert_eq!(
        post(
            &app,
            body(&plan, node, width_ms, &[second_again, past_retention])
        )
        .await,
        0
    );
    assert_eq!(metric(&state, &line("duplicate")), 3.0);
    assert_eq!(metric(&state, &line("merged_late")), 0.0);
    assert_eq!(metric(&state, &line("dropped_late")), 1.0);
    let (_, _, again) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(again, expected);
}

/// A window's states may come in several requests (two collectors, each
/// with some series): the first commits the window, the next merge into
/// it, and it answers as one request with every state does.
#[tokio::test(flavor = "multi_thread")]
async fn states_of_one_window_in_two_requests_answer_as_one_request() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let (a, b): (Vec<State>, Vec<State>) = states(alpha, width_ms, time_ms)
        .into_iter()
        .partition(|s| s.job == "a");
    assert_eq!(post(&app, body(&plan, node, width_ms, &a)).await, 0);
    assert_eq!(post(&app, body(&plan, node, width_ms, &b)).await, 0);
    // The second request returned once its states were merged.
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected, "{}", state.engine.render_metrics());
    let line = format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"merged_late\"}}");
    assert_eq!(metric(&state, &line), b.len() as f64);
}

/// A request sent twice (a retry after a lost reply) merges nothing
/// twice: every state of the second is a duplicate, and the answer is the
/// one request's.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_sent_twice_counts_once() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let states = states(alpha, width_ms, time_ms);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let line = format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"duplicate\"}}");
    wait_for(&state, &line, states.len() as f64).await;
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A window is committed when the request carrying its states returns, not
/// after a further wait: a query right after the request answers from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_answers_once_its_request_returns() {
    let (plan, node, width_ms, alpha) = plan();
    let now = asap_storage_engine::wall_clock_ms();
    // The newest evaluation time, its windows ended less than 10 s ago.
    let time_ms = now - now.rem_euclid(10_000);
    let expected = built_here(&plan, time_ms).await;

    let (app, _state) = collector_data_plane(&plan, node);
    let states = states(alpha, width_ms, time_ms);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// Two collectors, the second lagging more than a window behind: the first
/// sends every window but one, `(E − W, E]`, three windows before the
/// newest; the second's states of that window come after the later windows
/// committed. The window, stored empty meanwhile, takes the states, the
/// wider level built from it is computed again, and the answer equals one
/// data plane's that got every state on time: no window is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_whose_first_states_come_after_a_later_windows_is_stored() {
    let (plan, node, width_ms, alpha) = plan_for(&common::inputs(false));
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let lagging_end = time_ms - 3 * width_ms;
    let (lagging, on_time): (Vec<State>, Vec<State>) = states(alpha, width_ms, time_ms)
        .into_iter()
        .partition(|s| s.end_ms == lagging_end);
    assert_eq!(post(&app, body(&plan, node, width_ms, &on_time)).await, 0);
    // The lagging window is stored empty meanwhile: answered without it.
    let (status, _, before) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert_eq!(post(&app, body(&plan, node, width_ms, &lagging)).await, 0);
    let line = |outcome: &str| {
        format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"{outcome}\"}}")
    };
    assert_eq!(metric(&state, &line("merged_late")), lagging.len() as f64);
    assert_eq!(metric(&state, &line("dropped_late")), 0.0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A collector that got late samples of a window it already emitted sends
/// a late state: a delta of the late samples alone, the next record of the
/// series' state sequence in that window. It merges into the committed window,
/// which then answers as if every sample had come on time; the late state
/// sent again is a duplicate.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_state_merges_into_its_emitted_window() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let mut emitted = states(alpha, width_ms, time_ms);
    let newest = emitted
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    let whole = samples("a", time_ms - width_ms, time_ms);
    let (on_time, late) = whole.split_at(whole.len() * 2 / 3);
    emitted[newest].state_bytes = sketch_state(alpha, on_time);
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    let late_state = || State {
        job: "a",
        end_ms: time_ms,
        state_bytes: sketch_state(alpha, late),
        instance_id: 1,
        sequence: 1,
    };
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &[late_state()])).await,
        0
    );
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &[late_state()])).await,
        0
    );
    let line = |outcome: &str| {
        format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"{outcome}\"}}")
    };
    assert_eq!(metric(&state, &line("merged_late")), 1.0);
    assert_eq!(metric(&state, &line("duplicate")), 1.0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A feed gap of 30 s (six 5 s windows with no state at all): the gap's
/// windows are stored empty, as the data plane stores the idle windows it
/// builds itself, so a query over the gap answers, and equals the answer
/// of a data plane that built the view from the same samples.
#[tokio::test(flavor = "multi_thread")]
async fn a_feed_gap_is_stored_empty_and_answered() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let gap = (time_ms - 120_000, time_ms - 120_000 + 6 * width_ms);
    let expected = built_here_without(&plan, time_ms, gap).await;

    let (app, _state) = collector_data_plane(&plan, node);
    let states: Vec<State> = states(alpha, width_ms, time_ms)
        .into_iter()
        .filter(|s| !(gap.0 < s.end_ms && s.end_ms <= gap.1))
        .collect();
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// The collector's stream stops: no state comes for 30 s. Its windows close
/// on the engine's monotonic clock once they end plus the collector's close
/// delay and skew allowance (8 s) have passed, are stored empty, and a
/// query over the stop answers as the data plane alone answers from the
/// same samples (none in the stop).
#[tokio::test(flavor = "multi_thread")]
async fn windows_of_a_stopped_collector_close_by_the_clock() {
    let (plan, node, width_ms, alpha) = plan();
    let stopped_at = query_time_ms() - 30_000;
    let at = stopped_at + 30_000;
    let expected = built_here_without(&plan, at, (stopped_at, at)).await;

    let clock = WallClock::manual(stopped_at + 500);
    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions {
            views: BTreeSet::from([node]),
            ..CollectorViewOptions::default()
        },
        ingestion: reading_no_raw_metric(),
        clock: clock.clone(),
        ..no_forward(0)
    };
    let (app, _state) = data_plane(&plan, options);
    let states: Vec<State> = states(alpha, width_ms, at)
        .into_iter()
        .filter(|s| s.end_ms <= stopped_at)
        .collect();
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let (status, _, _) = common::get(&app, &common::instant_uri(QUERY, at / 1000)).await;
    assert_ne!(status, StatusCode::OK, "the stop's windows are still open");
    // The clock passes the stop's last window end by the 8 s allowance.
    clock.set(stopped_at + 500 + 30_000 + 8_000);
    common::barrier(&app, 0).await;
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, at / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// States failing a check are rejected with their reason and reported as
/// rejected points: a view state key no installed view has (another θ, or
/// a view the plan no longer has), a window not on the view's grid, and
/// bytes that are not the view's sketch. A window with no state is counted `empty` (and stored empty:
/// [`a_feed_gap_is_stored_empty_and_answered`]).
#[tokio::test(flavor = "multi_thread")]
async fn bad_states_are_rejected_and_a_window_without_states_is_counted() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let (app, state) = collector_data_plane(&plan, node);
    let one = |end_ms: i64, state_bytes: Vec<u8>| State {
        job: "a",
        end_ms,
        state_bytes,
        instance_id: 1,
        sequence: 0,
    };
    let good = sketch_state(alpha, &[(time_ms, 1.0)]);
    let rejected = |reason: &str| {
        metric(
            &state,
            &format!(
                "asap_collector_states_rejected_total{{node_id=\"{node}\",reason=\"{reason}\"}}"
            ),
        )
    };

    let good_body = || body(&plan, node, width_ms, &[one(time_ms, good.clone())]);
    let unknown_view = || {
        metric(
            &state,
            "asap_collector_states_rejected_total{node_id=\"unknown\",reason=\"unknown_view\"}",
        )
    };
    let view = plan.materialized_views().unwrap().remove(0);
    let mut key = serde_json::to_value(view.view_state_key()).unwrap();
    key["logical_properties"]["parameters"]["DDSketch"]["alpha"] = (alpha / 2.0).into();
    let other_key = edited(good_body(), |metric| {
        metric.metadata[2] = text("asap.view_state_key", &key.to_string());
    });
    assert_eq!(post(&app, other_key).await, 1);
    assert_eq!(unknown_view(), 1.0);

    let other_name = edited(good_body(), |metric| {
        metric.name = format!("other.asap_view.{node}")
    });
    assert_eq!(post(&app, other_name).await, 1);
    assert_eq!(rejected("name"), 1.0);

    assert_eq!(
        post(
            &app,
            body(&plan, node, width_ms, &[one(time_ms - 1, good.clone())])
        )
        .await,
        1
    );
    assert_eq!(rejected("window"), 1.0);

    assert_eq!(
        post(
            &app,
            body(&plan, node, width_ms, &[one(time_ms, vec![1, 2, 3])])
        )
        .await,
        1
    );
    assert_eq!(rejected("decode"), 1.0);

    // Two windows apart: the one between them has no state.
    let first = time_ms - 2 * width_ms;
    let states = [one(first, good.clone()), one(time_ms, good)];
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    wait_for(
        &state,
        &format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"empty\"}}"),
        1.0,
    )
    .await;
}

/// A collector still on an earlier plan (another plan id, the view at
/// another node id) sends the states of a view the installed plan still
/// has (the same view state key): they are matched by the key and answer
/// as the view built here does, so reinstalling a plan keeps the views it
/// keeps fed.
#[tokio::test(flavor = "multi_thread")]
async fn states_of_an_unchanged_view_from_an_earlier_plan_are_ingested() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let states = states(alpha, width_ms, time_ms);
    let earlier = node + 1000;
    let from_earlier_plan = edited(body(&plan, node, width_ms, &states), |metric| {
        metric.name = format!("data.asap_view.{earlier}");
        metric.metadata[0] = text("asap.plan_id", "an earlier plan");
        metric.metadata[1].value = Some(AnyValue {
            value: Some(any_value::Value::IntValue(earlier as i64)),
        });
    });
    assert_eq!(post(&app, from_earlier_plan).await, 0);
    let windows = (RANGE_MS / width_ms) as f64;
    let committed =
        format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}");
    wait_for(&state, &committed, windows).await;
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// `key` with its view state key's definition changed to `definition_id`:
/// the key of another view of the same selection.
fn other_key(key: &ViewMatchKey, definition_id: &str) -> ViewMatchKey {
    let mut other = key.clone();
    other.view_state_key.definition_id = definition_id.into();
    other
}

/// `states` with job `a`'s from collector instance 1 and job `b`'s from
/// instance 2.
fn from_two_instances(states: Vec<State>) -> Vec<State> {
    states
        .into_iter()
        .map(|state| State {
            instance_id: if state.job == "a" { 1 } else { 2 },
            ..state
        })
        .collect()
}

/// The answer of [`QUERY`] at `time_ms`: its status and body.
async fn answer(app: &Router, time_ms: i64) -> (StatusCode, Value) {
    let (status, _, body) = common::get(app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    (status, body)
}

/// After a reinstall that changed a view's key, a collector instance that
/// has not reloaded the plan still sends the view's states under the old
/// key. They are rejected, and the windows they were for lack that
/// instance's series: those windows are incomplete, and a query reading
/// them is refused rather than answered from the other instances' states
/// alone.
#[tokio::test(flavor = "multi_thread")]
async fn windows_a_collector_sends_under_a_views_old_key_are_incomplete() {
    let (plan, node, _, _) = plan();
    let time_ms = query_time_ms();
    let old_key = other_key(&match_key(&plan, node), "an earlier definition");
    let (app, _state) =
        reinstalled_collector_data_plane(&plan, node, time_ms, vec![old_key.clone()]);
    assert_windows_sent_under_old_key_are_incomplete(&app, time_ms, &old_key).await;
}

/// On `app`, a data plane of [`plan`] on a manual clock one second past
/// `time_ms`, collector instance 1 sends its states under the view's key
/// and instance 2 under `old_key`. Asserts that instance 2's states are
/// rejected and that the query reading their windows is refused as
/// incomplete.
async fn assert_windows_sent_under_old_key_are_incomplete(
    app: &Router,
    time_ms: i64,
    old_key: &ViewMatchKey,
) {
    let (plan, node, width_ms, alpha) = plan();
    let (reloaded, not_reloaded): (Vec<State>, Vec<State>) =
        from_two_instances(states(alpha, width_ms, time_ms))
            .into_iter()
            .partition(|state| state.instance_id == 1);
    assert_eq!(post(app, body(&plan, node, width_ms, &reloaded)).await, 0);
    let under_old_key = under_key(body(&plan, node, width_ms, &not_reloaded), old_key);
    assert_eq!(post(app, under_old_key).await, not_reloaded.len() as i64);
    common::barrier(app, 0).await;
    let (status, answer) = answer(app, time_ms).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
    let error = answer["error"].as_str().unwrap_or_default();
    assert!(
        error.contains("is incomplete (a collector state was lost)"),
        "{answer}"
    );
}

/// The data plane of [`collector_options`] for `plan`'s view `node`,
/// started with the collector-views file `file` and
/// `previous_plan_match_keys`, on a manual clock one second past `time_ms`.
/// Errs as the data plane's start does, e.g. when `file` is of another
/// plan.
fn data_plane_with_views_file(
    plan: &InstallablePlan,
    node: usize,
    file: &CollectorViewsFile,
    previous_plan_match_keys: Vec<ViewMatchKey>,
    time_ms: i64,
) -> anyhow::Result<(Router, Arc<DataPlane>)> {
    let options = collector_options(plan, node);
    let options = EngineOptions {
        collector: CollectorViewOptions {
            plan_id: Some(file.plan_id.clone()),
            previous_plan_match_keys,
            ..options.collector.clone()
        },
        clock: WallClock::manual(time_ms + 1_000),
        ..options
    };
    let state = Arc::new(DataPlane::with_options(
        serde_json::to_string(plan).unwrap(),
        "http://127.0.0.1:1".into(),
        options,
    )?);
    Ok((router(state.clone()), state))
}

/// The data plane starts with another plan over the view directory of the
/// plan before (`start_then_save`, as the binary starts): the previous
/// plan's keys come from the collector-views file saved there, with no
/// option naming them. A collector instance that has not reloaded sends
/// under the previous plan's key, and the windows its states were for are
/// incomplete. The plan before is a collector-views file only: its start
/// does not build a data plane.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_with_another_plan_marks_windows_sent_under_the_saved_plans_keys_incomplete() {
    let (plan, node, _, alpha) = plan();
    let time_ms = query_time_ms();
    let installed = collector_views_file(&plan);
    let before = views_file_of_another_plan(&installed, "the plan before", alpha * 2.0);
    let old_key = only_match_key(&before);
    assert_ne!(old_key, only_match_key(&installed));
    let dir = fresh_view_dir("restart-another-plan");
    let first_start_keys = start_then_save(&dir, &before, Ok).unwrap();
    assert_eq!(first_start_keys, []);
    let (app, _state) = start_then_save(&dir, &installed, |previous_plan_match_keys| {
        assert_eq!(previous_plan_match_keys, std::slice::from_ref(&old_key));
        data_plane_with_views_file(&plan, node, &installed, previous_plan_match_keys, time_ms)
    })
    .unwrap();
    assert_windows_sent_under_old_key_are_incomplete(&app, time_ms, &old_key).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Plan A runs. A start with a collector-views file of a third plan C is
/// refused (the file is not of the plan installed). The corrected start
/// with the plan's own file still gets A's keys: the refused start left the
/// view directory as it was, so windows sent under A's key are incomplete.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_start_leaves_the_running_plans_keys_for_the_next_start() {
    let (plan, node, _, alpha) = plan();
    let time_ms = query_time_ms();
    let installed = collector_views_file(&plan);
    let plan_a = views_file_of_another_plan(&installed, "plan A", alpha * 2.0);
    let plan_c = views_file_of_another_plan(&installed, "plan C", alpha * 3.0);
    let a_key = only_match_key(&plan_a);
    let dir = fresh_view_dir("refused-start");
    start_then_save(&dir, &plan_a, Ok).unwrap();
    let refused = start_then_save(&dir, &plan_c, |previous_plan_match_keys| {
        data_plane_with_views_file(&plan, node, &plan_c, previous_plan_match_keys, time_ms)
    });
    let error = format!("{:#}", refused.err().expect("plan C's file is refused"));
    assert!(
        error.contains("the collector views are of plan plan C"),
        "{error}"
    );
    let (app, _state) = start_then_save(&dir, &installed, |previous_plan_match_keys| {
        assert_eq!(previous_plan_match_keys, std::slice::from_ref(&a_key));
        data_plane_with_views_file(&plan, node, &installed, previous_plan_match_keys, time_ms)
    })
    .unwrap();
    assert_windows_sent_under_old_key_are_incomplete(&app, time_ms, &a_key).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A restart with the same collector views leaves the saved previous
/// plan's file as it is, so its keys still mark windows after any number of
/// restarts until the collectors reload. A changed field that is not part
/// of a view's match key (here the collector's close delay) is the same
/// collector views.
#[test]
fn a_restart_with_the_same_views_keeps_the_saved_previous_file() {
    let (plan, _, _, alpha) = plan();
    let installed = collector_views_file(&plan);
    let before = views_file_of_another_plan(&installed, "the plan before", alpha * 2.0);
    let slower_close = CollectorViewsFile {
        window_close_delay_ms: installed.window_close_delay_ms + 1_000,
        ..installed.clone()
    };
    let dir = fresh_view_dir("restart-same-views");
    start_then_save(&dir, &before, Ok).unwrap();
    let first = start_then_save(&dir, &installed, Ok).unwrap();
    let previous_file = std::fs::read(dir.join(PREVIOUS_FILE_NAME)).unwrap();
    let second = start_then_save(&dir, &slower_close, Ok).unwrap();
    assert_eq!(second, first);
    assert_eq!(second, [only_match_key(&before)]);
    assert_eq!(
        std::fs::read(dir.join(PREVIOUS_FILE_NAME)).unwrap(),
        previous_file
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// One plan id whose collector views changed (here new collector
/// capabilities gave the view another DDSketch α): the saved file becomes
/// the previous one, as for another plan.
#[test]
fn changed_collector_views_of_one_plan_id_give_the_saved_files_keys() {
    let (plan, _, _, alpha) = plan();
    let installed = collector_views_file(&plan);
    let before = views_file_of_another_plan(&installed, &installed.plan_id, alpha * 2.0);
    let dir = fresh_view_dir("same-plan-id-new-views");
    start_then_save(&dir, &before, Ok).unwrap();
    let previous_plan_match_keys = start_then_save(&dir, &installed, Ok).unwrap();
    assert_eq!(previous_plan_match_keys, [only_match_key(&before)]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Plan A, then B, then C before the collectors reload: only B's keys are
/// kept, so a state a collector still on A sends is only rejected.
#[test]
fn after_two_plan_changes_only_the_plan_just_before_gives_old_keys() {
    let (plan, _, _, alpha) = plan();
    let plan_c = collector_views_file(&plan);
    let plan_a = views_file_of_another_plan(&plan_c, "plan A", alpha * 2.0);
    let plan_b = views_file_of_another_plan(&plan_c, "plan B", alpha * 3.0);
    let dir = fresh_view_dir("two-plan-changes");
    start_then_save(&dir, &plan_a, Ok).unwrap();
    start_then_save(&dir, &plan_b, Ok).unwrap();
    let previous_plan_match_keys = start_then_save(&dir, &plan_c, Ok).unwrap();
    assert_ne!(only_match_key(&plan_a), only_match_key(&plan_b));
    assert_eq!(previous_plan_match_keys, [only_match_key(&plan_b)]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `file` with an empty sub-DAG and every metric read raw: the file of a
/// plan the source phase pushes nothing of.
fn with_empty_dag(file: &CollectorViewsFile) -> CollectorViewsFile {
    let mut empty = file.clone();
    empty.dag.nodes.clear();
    empty.dag.edges.clear();
    empty.dag.roots.clear();
    empty.dag.scalar_roots.clear();
    for read_raw in empty.backend_reads_raw.values_mut() {
        *read_raw = true;
    }
    empty
}

/// The data plane restarts with a collector-views file of no views after
/// one with a view: the view's key stays the previous plan's key (a
/// collector that has not reloaded still sends under it), also after a
/// restart with the same empty file.
#[test]
fn switching_to_an_empty_collector_views_file_keeps_the_previous_keys() {
    let (plan, _, _, _) = plan();
    let with_view = collector_views_file(&plan);
    let empty = with_empty_dag(&with_view);
    let dir = fresh_view_dir("switch-to-empty");
    start_then_save(&dir, &with_view, Ok).unwrap();
    let previous_plan_match_keys = start_then_save(&dir, &empty, Ok).unwrap();
    assert_eq!(previous_plan_match_keys, [only_match_key(&with_view)]);
    assert_eq!(
        start_then_save(&dir, &empty, Ok).unwrap(),
        previous_plan_match_keys
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `docs/examples/planner-layering-example1.json` with raw data kept: the
/// source phase pushes none of its nodes to the collector, so its
/// collector-views file has an empty sub-DAG and every metric read raw. A
/// data plane started with that file ingests the raw samples alone and
/// answers both queries as a data plane without a collector.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_collector_views_file_answers_as_no_collector() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../docs/examples/planner-layering-example1.json");
    let workload = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let plan = plan_workload(&workload, &common::inputs(true)).unwrap().0;
    let file = collector_views_file(&plan);
    assert!(file.dag.is_empty(), "{:?}", file.dag.roots);
    assert_eq!(
        file.backend_reads_raw,
        [("http_requests_total".to_string(), true)].into()
    );
    let time_ms = query_time_ms();
    let without_collector = data_plane(&plan, no_forward(time_ms - RANGE_MS));
    let with_empty_file = data_plane(
        &plan,
        EngineOptions {
            collector: CollectorViewOptions::from(&file),
            ingestion: IngestionOptions {
                raw_metrics: RawMetrics::of_views_file(&file),
                ..no_forward(time_ms - RANGE_MS).ingestion
            },
            ..no_forward(time_ms - RANGE_MS)
        },
    );
    // A counter per job, one sample a second over the last 5 minutes.
    let timeseries: Vec<TimeSeries> = JOBS
        .iter()
        .enumerate()
        .map(|(rate, job)| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "http_requests_total".into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: samples(job, time_ms - RANGE_MS, time_ms)
                .into_iter()
                .map(|(timestamp, _)| Sample {
                    timestamp,
                    value: (timestamp / 1000) as f64 * (rate + 1) as f64,
                })
                .collect(),
        })
        .collect();
    let mut answers = Vec::new();
    for (app, _state) in [&without_collector, &with_empty_file] {
        common::remote_write(app, timeseries.clone()).await;
        common::barrier(app, time_ms).await;
        let mut of_app = Vec::new();
        for query in &plan.query_texts {
            let (status, _, body) =
                common::get(app, &common::instant_uri(query, time_ms / 1000)).await;
            assert_eq!(status, StatusCode::OK, "{query}: {body}");
            assert_eq!(
                body["data"]["result"].as_array().unwrap().len(),
                JOBS.len(),
                "{query}: {body}"
            );
            of_app.push(body);
        }
        answers.push(of_app);
    }
    assert_eq!(answers[0], answers[1]);
}

/// Today's collector's capabilities, as `asap-collector --print-capabilities`
/// prints them.
fn collector_capabilities() -> Value {
    // The data plane's copy, shared with asapdb-cli's tests.
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/collector-capabilities.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The collector-views file `asapdb-cli plan` writes for `plan` from the
/// collector's `capabilities` (the planner's source phase, then
/// `CollectorViewsFile::new`), read back as the data plane reads it.
fn views_file_for(plan: &InstallablePlan, capabilities: &Value) -> CollectorViewsFile {
    let capabilities = SourceCapabilities::from_json(&capabilities.to_string()).unwrap();
    let assignment = assign_to_source(plan, &capabilities).unwrap();
    let file = CollectorViewsFile::new(
        plan,
        assignment.dag,
        assignment.backend_reads_raw,
        &capabilities,
        &[],
    );
    serde_json::from_str(&serde_json::to_string(&file).unwrap()).unwrap()
}

/// The collector-views file `asapdb-cli plan` writes for `plan` from
/// today's collector's capabilities, read back as the data plane reads it.
fn collector_views_file(plan: &InstallablePlan) -> CollectorViewsFile {
    views_file_for(plan, &collector_capabilities())
}

/// `file` as plan `plan_id` writes it, whose DDSketch views have α `alpha`:
/// each view's match key has another view state key and the same
/// selection.
fn views_file_of_another_plan(
    file: &CollectorViewsFile,
    plan_id: &str,
    alpha: f64,
) -> CollectorViewsFile {
    let mut edited = serde_json::to_value(file).unwrap();
    edited["plan_id"] = plan_id.into();
    for node in edited["dag"]["nodes"].as_array_mut().unwrap() {
        if !node["parameters"]["DDSketch"].is_null() {
            node["parameters"]["DDSketch"]["alpha"] = alpha.into();
        }
    }
    serde_json::from_value(edited).unwrap()
}

/// The match key of `file`'s one view.
fn only_match_key(file: &CollectorViewsFile) -> ViewMatchKey {
    let views = file.views_by_match_key().unwrap();
    assert_eq!(views.len(), 1);
    views[0].0.clone()
}

/// An empty view directory for the test `name` in this process.
fn fresh_view_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("asap-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// A reinstall removed a view of the kept view's selection whose windows
/// are half as wide. A collector instance that has not reloaded the plan
/// sends each removed-view window as it closes, half of them in requests
/// with no state of the kept view: they are rejected, and the kept view,
/// which the instance still feeds, answers as the view built here.
#[tokio::test(flavor = "multi_thread")]
async fn states_of_a_removed_view_of_other_widths_leave_the_kept_views_windows_complete() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;
    let kept = match_key(&plan, node);
    let removed = other_key(&kept, "a removed view");
    let (app, _state) =
        reinstalled_collector_data_plane(&plan, node, time_ms, vec![kept, removed.clone()]);
    let half_ms = width_ms / 2;
    let kept_states = from_two_instances(states(alpha, width_ms, time_ms));
    let removed_states: Vec<State> = from_two_instances(states(alpha, half_ms, time_ms))
        .into_iter()
        .filter(|state| state.instance_id == 2)
        .collect();
    // Each tick's request: the removed view's half-width window closing
    // then, and the kept view's window when one closes too.
    let mut rejected = 0;
    for removed_state in &removed_states {
        let mut bodies = vec![under_key(
            body(&plan, node, half_ms, std::slice::from_ref(removed_state)),
            &removed,
        )];
        let closing: Vec<State> = kept_states
            .iter()
            .filter(|state| state.end_ms == removed_state.end_ms && state.job == removed_state.job)
            .cloned()
            .collect();
        if !closing.is_empty() {
            bodies.push(body(&plan, node, width_ms, &closing));
        }
        rejected += post(&app, joined(bodies)).await;
    }
    assert_eq!(rejected, removed_states.len() as i64);
    let reloaded: Vec<State> = kept_states
        .into_iter()
        .filter(|state| state.instance_id == 1)
        .collect();
    assert_eq!(post(&app, body(&plan, node, width_ms, &reloaded)).await, 0);
    common::barrier(&app, 0).await;
    let (status, answer) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A reinstall removed a view of the kept view's selection and width. A
/// collector instance that has not reloaded the plan emits both views'
/// windows together, but the request is split in two on its way: the
/// removed view's states come in one request and the kept view's in the
/// next. The kept view's windows stay complete and answer as the view built
/// here.
#[tokio::test(flavor = "multi_thread")]
async fn states_of_a_removed_view_in_a_split_request_leave_the_kept_views_windows_complete() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;
    let kept = match_key(&plan, node);
    let removed = other_key(&kept, "a removed view");
    let (app, _state) =
        reinstalled_collector_data_plane(&plan, node, time_ms, vec![kept, removed.clone()]);
    let states = from_two_instances(states(alpha, width_ms, time_ms));
    let not_reloaded: Vec<State> = states
        .iter()
        .filter(|state| state.instance_id == 2)
        .cloned()
        .collect();
    let removed_view = under_key(body(&plan, node, width_ms, &not_reloaded), &removed);
    assert_eq!(post(&app, removed_view).await, not_reloaded.len() as i64);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    common::barrier(&app, 0).await;
    let (status, answer) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// `body` with its one metric changed by `edit`.
fn edited(body: Vec<u8>, edit: impl FnOnce(&mut Metric)) -> Vec<u8> {
    let mut request: ExportMetricsServiceRequest = prost::Message::decode(&body[..]).unwrap();
    edit(&mut request.resource_metrics[0].scope_metrics[0].metrics[0]);
    prost::Message::encode_to_vec(&request)
}

/// The collector-views file the control plane writes for the plan, from
/// today's collector's capabilities, read back as the data plane reads
/// `--collector-views`, makes the chain a collector view: the data plane
/// does not build it (the samples of `data`, which only it reads, are not
/// kept) and answers from the collector's states as it does from its own
/// view.
#[tokio::test(flavor = "multi_thread")]
async fn the_collector_views_file_makes_the_chain_a_collector_view() {
    let (plan, node, width_ms, alpha) = plan();
    let file = collector_views_file(&plan);
    assert_eq!(file.dag.roots, [node]);
    let collector = CollectorViewOptions::from(&file);
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;
    let (app, state) = data_plane(
        &plan,
        EngineOptions {
            collector,
            ingestion: IngestionOptions {
                raw_metrics: RawMetrics::of_views_file(&file),
                ..no_forward(0).ingestion
            },
            ..no_forward(0)
        },
    );
    let states = states(alpha, width_ms, time_ms);
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let committed =
        format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}");
    wait_for(&state, &committed, (RANGE_MS / width_ms) as f64).await;
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
    // `data`'s samples are not kept: only the collector view reads them.
    common::remote_write(
        &app,
        vec![TimeSeries {
            labels: vec![Label {
                name: "__name__".into(),
                value: "data".into(),
            }],
            samples: vec![Sample {
                timestamp: time_ms,
                value: 1.0,
            }],
        }],
    )
    .await;
    for _ in 0..100 {
        if state.engine.stats().samples_unrouted == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(state.engine.stats().samples_unrouted, 1);
}

/// The collector-views file reads back equal, and its sub-DAG is valid on
/// its own: its materialized views have the installed plan's view state
/// keys. It carries the plan's id and the collector's declared window close
/// delay.
#[test]
fn the_file_reads_back_and_its_views_keep_their_keys() {
    let (plan, _, _, _) = plan();
    let mut capabilities = collector_capabilities();
    capabilities["window_close_delay_ms"] = 2_500.into();
    let file = views_file_for(&plan, &capabilities);
    let text = serde_json::to_string(&file).unwrap();
    let read: CollectorViewsFile = serde_json::from_str(&text).unwrap();
    assert_eq!(read.window_close_delay_ms, 2_500);
    assert_eq!(read.plan_id, plan.dag.plan_id());
    // Equal as written (the nodes' in-memory provenance is not in the file).
    assert_eq!(serde_json::to_string(&read).unwrap(), text);
    let installed = plan.materialized_views().unwrap();
    for view in read.dag.materialized_views().unwrap() {
        let same = installed
            .iter()
            .find(|v| v.node_id == view.node_id)
            .unwrap();
        assert_eq!(view.view_state_key(), same.view_state_key());
    }
}

/// A collector-views file with two views of one match key is refused
/// before `asapdb-cli plan` writes it, naming both nodes: the data plane
/// could not tell their states apart. The second view is the plan's
/// DDSketch chain and its `Scan` again under new node ids.
#[test]
fn two_collector_views_of_one_match_key_are_not_written() {
    let (plan, chain, _, _) = plan();
    let mut file = collector_views_file(&plan);
    assert!(file.views_by_match_key().is_ok());
    let next_id = plan.dag.nodes.iter().map(|node| node.id).max().unwrap() + 1;
    let (scan_copy, chain_copy) = (next_id, next_id + 1);
    let mut dag = serde_json::to_value(&file.dag).unwrap();
    let node = |id: PhysicalASAPNodeId| -> Value {
        dag["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == serde_json::json!(id))
            .unwrap()
            .clone()
    };
    let edge = dag["edges"][0].clone();
    let mut scan = node(edge["producer"].as_u64().unwrap() as PhysicalASAPNodeId);
    scan["id"] = scan_copy.into();
    let mut copy = node(chain);
    copy["id"] = chain_copy.into();
    copy["payload"]["ASAP"]["SummaryTumblingWindowChain"]["child"] = scan_copy.into();
    let mut copy_edge = edge;
    copy_edge["producer"] = scan_copy.into();
    copy_edge["consumer"] = chain_copy.into();
    let nodes = dag["nodes"].as_array_mut().unwrap();
    nodes.push(scan);
    nodes.push(copy);
    dag["edges"].as_array_mut().unwrap().push(copy_edge);
    dag["roots"] = serde_json::json!([chain, chain_copy]);
    file.dag = serde_json::from_value(dag).unwrap();
    let err = file.views_by_match_key().unwrap_err();
    assert!(
        err.contains(&format!("collector views {chain} and {chain_copy}")),
        "{err}"
    );
}

/// A collector-views file of another plan is refused at install.
#[test]
fn a_collector_views_file_of_another_plan_is_refused() {
    let (plan, node, _, _) = plan();
    let options = EngineOptions {
        collector: CollectorViewOptions {
            plan_id: Some("another plan".into()),
            views: BTreeSet::from([node]),
            ..CollectorViewOptions::default()
        },
        ingestion: reading_no_raw_metric(),
        ..no_forward(0)
    };
    let plan = serde_json::to_string(&plan).unwrap();
    let refused = DataPlane::with_options(plan, "http://127.0.0.1:1".into(), options)
        .err()
        .expect("refused");
    assert!(
        format!("{refused:#}").contains("another plan"),
        "{refused:#}"
    );
}

// Sequence numbers and delta transmission
// (docs/design/collector-sketch-ingest.md, §8).

/// `job`'s record `sequence` of instance id `instance_id` in the window ending
/// `end_ms`, the DDSketch of `samples`.
fn record(
    alpha: f64,
    job: &'static str,
    end_ms: i64,
    samples: &[(i64, f64)],
    instance_id: u64,
    sequence: u64,
) -> State {
    State {
        job,
        end_ms,
        state_bytes: sketch_state(alpha, samples),
        instance_id,
        sequence,
    }
}

/// `samples` in three non-empty parts, in order.
fn thirds(samples: &[(i64, f64)]) -> [&[(i64, f64)]; 3] {
    let n = samples.len();
    [
        &samples[..n / 3],
        &samples[n / 3..2 * n / 3],
        &samples[2 * n / 3..],
    ]
}

/// `asap_collector_states_total` of `node` and `outcome`.
fn outcome_line(node: usize, outcome: &str) -> String {
    format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"{outcome}\"}}")
}

/// Two late states of one window with equal bytes (two late samples of
/// equal value) are two records, sequences 1 and 2: both merge, and the
/// window answers as the one full of all its samples does.
#[tokio::test(flavor = "multi_thread")]
async fn late_states_with_equal_bytes_both_merge() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let late = [(time_ms - 1, 1.0e6)];
    let whole = samples("a", time_ms - width_ms, time_ms);

    // One full holding every sample, the late ones included.
    let (one_app, _) = collector_data_plane(&plan, node);
    let mut all = states(alpha, width_ms, time_ms);
    let newest = all
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    let with_late: Vec<(i64, f64)> = whole.iter().chain(&late).chain(&late).copied().collect();
    all[newest].state_bytes = sketch_state(alpha, &with_late);
    assert_eq!(post(&one_app, body(&plan, node, width_ms, &all)).await, 0);
    let (status, _, expected) =
        common::get(&one_app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{expected}");

    // The on-time full, then the two late states in two requests.
    let (app, state) = collector_data_plane(&plan, node);
    let emitted = states(alpha, width_ms, time_ms);
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    for sequence in [1, 2] {
        let late_state = record(alpha, "a", time_ms, &late, 1, sequence);
        assert_eq!(
            post(&app, body(&plan, node, width_ms, &[late_state])).await,
            0
        );
    }
    assert_eq!(metric(&state, &outcome_line(node, "merged_late")), 2.0);
    assert_eq!(metric(&state, &outcome_line(node, "duplicate")), 0.0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A collector emits an open window as a full of its first samples and
/// deltas of the next ones (and the close): the window answers after the
/// first record, from the samples so far, and after the last as the
/// window's samples all at once do (DDSketch deltas are bucket-count
/// increments, so the merged state is the at-close state).
#[tokio::test(flavor = "multi_thread")]
async fn open_window_deltas_answer_and_end_at_the_close_answer() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, node);
    let whole = samples("a", time_ms - width_ms, time_ms);
    assert!(whole.len() >= 3, "a window of at least three samples");
    let parts = thirds(&whole);
    let mut first = states(alpha, width_ms, time_ms);
    let newest = first
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    first[newest] = record(alpha, "a", time_ms, parts[0], 1, 0);
    assert_eq!(post(&app, body(&plan, node, width_ms, &first)).await, 0);
    let (status, _, partial) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "the open window answers: {partial}");
    for (sequence, part) in parts.iter().enumerate().skip(1) {
        let delta = record(alpha, "a", time_ms, part, 1, sequence as u64);
        assert_eq!(post(&app, body(&plan, node, width_ms, &[delta])).await, 0);
    }
    assert_eq!(
        metric(&state, &outcome_line(node, "merged_late")),
        (parts.len() - 1) as f64
    );
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A delta whose base never came (sequence 2 after 0) is held for it: its
/// window, closed, is incomplete, and a query reading it is not answered
/// from the plan, nor after a later full of another instance id (it
/// merges, but the base is still missing); a query that does not read it
/// still answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_gap_leaves_the_window_unanswered() {
    let (plan, node, width_ms, alpha) = plan();
    assert!(width_ms <= 10_000, "the newest window is within 10 s");
    let time_ms = query_time_ms();
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, state) = collector_data_plane_on(&plan, node, &clock, None);
    // Windows through 10 s before the newest too, for the earlier query.
    let earlier_ms = time_ms - 10_000;
    let mut emitted = states(alpha, width_ms, earlier_ms);
    emitted.extend(
        states(alpha, width_ms, time_ms)
            .into_iter()
            .filter(|s| s.end_ms > earlier_ms),
    );
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    let late = [(time_ms - 1, 1.0)];
    let after_gap = record(alpha, "a", time_ms, &late, 1, 2);
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &[after_gap])).await,
        0
    );
    assert_eq!(metric(&state, &outcome_line(node, "held")), 1.0);
    common::barrier(&app, 0).await;
    let newest = common::instant_uri(QUERY, time_ms / 1000);
    let (status, _, body_text) = common::get(&app, &newest).await;
    assert_ne!(status, StatusCode::OK, "{body_text}");
    let other_instance = record(alpha, "a", time_ms, &late, 2, 0);
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &[other_instance])).await,
        0
    );
    assert_eq!(metric(&state, &outcome_line(node, "merged_late")), 1.0);
    let (status, _, _) = common::get(&app, &newest).await;
    assert_ne!(status, StatusCode::OK);
    let (status, _, earlier) =
        common::get(&app, &common::instant_uri(QUERY, earlier_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{earlier}");
}

/// A restarted collector (a new instance id) starts each window it emits with a
/// full: it merges with the previous instance's records of the window,
/// and its deltas apply onto it, so the window answers as all its samples
/// do. A new instance id's delta whose full was lost is never applied to the
/// previous instance's state: the window is incomplete.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_collector_resynchronizes_with_a_full() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;
    let whole = samples("a", time_ms - width_ms, time_ms);
    assert!(whole.len() >= 3, "a window of at least three samples");
    let parts = thirds(&whole);
    let before_restart = || {
        let mut emitted = states(alpha, width_ms, time_ms);
        let newest = emitted
            .iter()
            .position(|s| s.job == "a" && s.end_ms == time_ms)
            .unwrap();
        emitted[newest] = record(alpha, "a", time_ms, parts[0], 1, 0);
        emitted
    };

    let (app, state) = collector_data_plane(&plan, node);
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &before_restart())).await,
        0
    );
    let restarted = [
        record(alpha, "a", time_ms, parts[1], 2, 0),
        record(alpha, "a", time_ms, parts[2], 2, 1),
    ];
    assert_eq!(post(&app, body(&plan, node, width_ms, &restarted)).await, 0);
    assert_eq!(metric(&state, &outcome_line(node, "merged_late")), 2.0);
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 0.0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);

    // The restarted instance's full is lost: its delta has no base, and
    // its window is incomplete.
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, state) = collector_data_plane_on(&plan, node, &clock, None);
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &before_restart())).await,
        0
    );
    let delta = record(alpha, "a", time_ms, parts[2], 2, 1);
    assert_eq!(post(&app, body(&plan, node, width_ms, &[delta])).await, 0);
    assert_eq!(metric(&state, &outcome_line(node, "held")), 1.0);
    common::barrier(&app, 0).await;
    let (status, _, _) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_ne!(status, StatusCode::OK);
}

/// The collector-views file carries the collector's declared close delay
/// (here 1 s): a stopped collector's windows close on the clock 1 s plus
/// the 2 s skew allowance after their end, not after the default 8 s.
#[tokio::test(flavor = "multi_thread")]
async fn windows_of_a_stopped_collector_close_after_the_declared_delay() {
    let (plan, node, width_ms, alpha) = plan();
    let mut capabilities = collector_capabilities();
    capabilities["window_close_delay_ms"] = 1_000.into();
    let file = views_file_for(&plan, &capabilities);
    assert_eq!(file.window_close_delay_ms, 1_000);

    let stopped_at = query_time_ms() - 30_000;
    let at = stopped_at + 30_000;
    let expected = built_here_without(&plan, at, (stopped_at, at)).await;
    let clock = WallClock::manual(stopped_at + 500);
    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions::from(&file),
        clock: clock.clone(),
        ..no_forward(0)
    };
    let (app, _state) = data_plane(&plan, options);
    let states: Vec<State> = states(alpha, width_ms, at)
        .into_iter()
        .filter(|s| s.end_ms <= stopped_at)
        .collect();
    assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
    let (status, _, _) = common::get(&app, &common::instant_uri(QUERY, at / 1000)).await;
    assert_ne!(status, StatusCode::OK, "the stop's windows are still open");
    // 3 s past the stop's last window end: closed with the declared delay
    // (the default 8 s would keep it open).
    clock.set(stopped_at + 500 + 30_000 + 3_000);
    common::barrier(&app, 0).await;
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, at / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A collector exporting concurrently: its records of one window arrive
/// out of order, the full's deltas 2 then 1 and a restarted instance's
/// delta before its full, each in its own request. Each is held until its
/// base comes, then applied: nothing is incomplete, and the window answers
/// as all its samples do.
#[tokio::test(flavor = "multi_thread")]
async fn records_out_of_order_answer_as_in_order_ones() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;
    let whole = samples("a", time_ms - width_ms, time_ms);
    assert!(whole.len() >= 4, "a window of at least four samples");
    let n = whole.len();
    let parts = [
        &whole[..n / 4],
        &whole[n / 4..n / 2],
        &whole[n / 2..3 * n / 4],
        &whole[3 * n / 4..],
    ];
    let (app, state) = collector_data_plane(&plan, node);
    let mut emitted = states(alpha, width_ms, time_ms);
    let newest = emitted
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    emitted[newest] = record(alpha, "a", time_ms, parts[0], 1, 0);
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    for state in [
        record(alpha, "a", time_ms, parts[2], 1, 2),
        record(alpha, "a", time_ms, parts[3], 2, 1),
        record(alpha, "a", time_ms, parts[1], 1, 1),
    ] {
        assert_eq!(post(&app, body(&plan, node, width_ms, &[state])).await, 0);
    }
    assert_eq!(metric(&state, &outcome_line(node, "held")), 2.0);
    // The restarted instance's full of no samples, last.
    let full = record(alpha, "a", time_ms, &[], 2, 0);
    assert_eq!(post(&app, body(&plan, node, width_ms, &[full])).await, 0);
    assert_eq!(metric(&state, &outcome_line(node, "merged_late")), 4.0);
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 0.0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A base that comes late but within retention (a collector retrying it
/// for longer than the close delay) repairs its window: the window is
/// refused while the base is missing, and once the base and the delta
/// held for it apply, it answers as when the base came on time.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_base_answers_as_an_on_time_base() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;
    let whole = samples("a", time_ms - width_ms, time_ms);
    assert!(whole.len() >= 3, "a window of at least three samples");
    let parts = thirds(&whole);
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, state) = collector_data_plane_on(&plan, node, &clock, None);
    let mut emitted = states(alpha, width_ms, time_ms);
    let newest = emitted
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    emitted[newest] = record(alpha, "a", time_ms, parts[0], 1, 0);
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    let ahead = record(alpha, "a", time_ms, parts[2], 1, 2);
    assert_eq!(post(&app, body(&plan, node, width_ms, &[ahead])).await, 0);
    assert_eq!(metric(&state, &outcome_line(node, "held")), 1.0);
    clock.set(time_ms + 1_000 + close_wait_ms());
    common::barrier(&app, 0).await;
    let (status, _, refused) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_ne!(status, StatusCode::OK, "the base is missing: {refused}");

    let base = record(alpha, "a", time_ms, parts[1], 1, 1);
    assert_eq!(post(&app, body(&plan, node, width_ms, &[base])).await, 0);
    assert_eq!(metric(&state, &outcome_line(node, "merged_late")), 2.0);
    let (status, _, answer) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A full whose bytes are not a state of the view (rejected, `decode`)
/// leaves its window without that series: a query reading the window is
/// refused as incomplete, not answered from the other series alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_full_makes_its_window_refused_as_incomplete() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, _state) = collector_data_plane_on(&plan, node, &clock, None);
    let mut emitted = states(alpha, width_ms, time_ms);
    let newest = emitted
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    emitted[newest].state_bytes = vec![1, 2, 3];
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 1);
    common::barrier(&app, 0).await;
    let (status, answer) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
    let error = answer["error"].as_str().unwrap_or_default();
    assert!(
        error.contains("is incomplete (a collector state was lost)"),
        "{answer}"
    );
}

/// A window marked incomplete stays incomplete after the data plane
/// restarts over its view files: the windows it persisted are loaded and
/// answer, but a query reading the incomplete one is still not answered
/// from the plan (it is forwarded).
#[tokio::test(flavor = "multi_thread")]
async fn an_incomplete_window_stays_incomplete_after_a_restart() {
    let (plan, node, width_ms, alpha) = plan();
    assert!(width_ms <= 10_000, "the newest window is within 10 s");
    let time_ms = query_time_ms();
    let earlier_ms = time_ms - 10_000;
    let dir =
        std::env::temp_dir().join(format!("asap-collector-incomplete-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, state) = collector_data_plane_on(&plan, node, &clock, Some(&dir));
    let mut emitted = states(alpha, width_ms, earlier_ms);
    emitted.extend(
        states(alpha, width_ms, time_ms)
            .into_iter()
            .filter(|s| s.end_ms > earlier_ms),
    );
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    let after_gap = record(alpha, "a", time_ms, &[(time_ms - 1, 1.0)], 1, 2);
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &[after_gap])).await,
        0
    );
    common::barrier(&app, 0).await;
    let newest = common::instant_uri(QUERY, time_ms / 1000);
    let earlier = common::instant_uri(QUERY, earlier_ms / 1000);
    let (status, _, _) = common::get(&app, &newest).await;
    assert_ne!(status, StatusCode::OK);
    let (status, _, before) = common::get(&app, &earlier).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    drop((app, state));

    let (app, state) = collector_data_plane_on(&plan, node, &clock, Some(&dir));
    assert!(metric(&state, "asap_view_windows_loaded_total") > 0.0);
    let (status, _, after) = common::get(&app, &earlier).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after, before);
    let (status, _, body_text) = common::get(&app, &newest).await;
    assert_ne!(status, StatusCode::OK, "still incomplete: {body_text}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The plan of `quantile_over_time(0.99, data{job="<job>"}[5m])` for both
/// [`JOBS`]: two DDSketch chains that differ only by the label matcher
/// pushed into their `Scan`, so equal view state keys. Returns the plan,
/// each job's query and chain node, the width and α.
fn plan_of_two_matchers() -> (
    InstallablePlan,
    [(&'static str, String, usize); 2],
    i64,
    f64,
) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/workloads/sketch-plan-quantile-single.json");
    let mut workload: Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let query = |job: &str| format!("quantile_over_time(0.99, data{{job=\"{job}\"}}[5m])");
    let entry = workload["query_workload"]["repeating_queries"][0].clone();
    workload["query_workload"]["repeating_queries"] = JOBS
        .iter()
        .map(|job| {
            let mut entry = entry.clone();
            entry["query"] = query(job).into();
            entry
        })
        .collect();
    let workload = serde_json::from_value(workload).unwrap();
    let plan = plan_workload(&workload, &common::inputs_without_levels(false))
        .unwrap()
        .0;
    let chains: Vec<Value> = plan
        .dag
        .nodes
        .iter()
        .map(|node| serde_json::to_value(node).unwrap())
        .filter(|node| !node["payload"]["ASAP"]["SummaryTumblingWindowChain"].is_null())
        .collect();
    assert_eq!(chains.len(), 2);
    let chain_of = |job: &str| {
        let selected = serde_json::json!({"in": [{"Utf8": job}]});
        chains
            .iter()
            .find(|chain| {
                chain["view_coverage"]["selection"][0]["columns"][0]["constraint"] == selected
            })
            .unwrap_or_else(|| panic!("no chain selects job {job}"))
    };
    let payload = &chain_of("a")["payload"]["ASAP"]["SummaryTumblingWindowChain"];
    let width_ms = payload["tumbling_window_width_ms"].as_i64().unwrap();
    let alpha = chain_of("a")["parameters"]["DDSketch"]["alpha"]
        .as_f64()
        .unwrap();
    let views = JOBS.map(|job| {
        (
            job,
            query(job),
            chain_of(job)["id"].as_u64().unwrap() as usize,
        )
    });
    let keys: Vec<_> = plan
        .materialized_views()
        .unwrap()
        .into_iter()
        .filter(|view| views.iter().any(|(_, _, node)| *node == view.node_id))
        .map(|view| view.view_state_key().clone())
        .collect();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1], "the two chains share a view state key");
    (plan, views, width_ms, alpha)
}

/// Two collector views that differ only by a label matcher (equal view
/// state keys, different selections): each one's states go to that view,
/// and each query answers as the data plane building both views from the
/// samples does.
#[tokio::test(flavor = "multi_thread")]
async fn two_views_differing_only_by_a_label_matcher_keep_their_own_states() {
    let (plan, views, width_ms, alpha) = plan_of_two_matchers();
    let time_ms = query_time_ms();

    let (built, _built_state) = data_plane(&plan, no_forward(time_ms - RANGE_MS));
    let timeseries = JOBS
        .iter()
        .map(|job| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "data".into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: samples(job, time_ms - RANGE_MS, time_ms)
                .into_iter()
                .map(|(timestamp, value)| Sample { timestamp, value })
                .collect(),
        })
        .collect();
    common::remote_write(&built, timeseries).await;
    common::barrier(&built, time_ms).await;

    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions {
            plan_id: Some(plan.dag.plan_id()),
            views: views.iter().map(|(_, _, node)| *node).collect(),
            ..CollectorViewOptions::default()
        },
        ..no_forward(0)
    };
    let (app, state) = data_plane(&plan, options);
    let all = states(alpha, width_ms, time_ms);
    for (job, _, node) in &views {
        let own: Vec<State> = all
            .iter()
            .filter(|state| state.job == *job)
            .cloned()
            .collect();
        assert_eq!(post(&app, body(&plan, *node, width_ms, &own)).await, 0);
    }
    let windows = (RANGE_MS / width_ms) as f64;
    for (_, _, node) in &views {
        let committed = format!(
            "asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}"
        );
        wait_for(&state, &committed, windows).await;
    }
    for (job, query, _) in &views {
        let uri = common::instant_uri(query, time_ms / 1000);
        let (status, _, expected) = common::get(&built, &uri).await;
        assert_eq!(status, StatusCode::OK, "{expected}");
        let result = expected["data"]["result"].as_array().unwrap();
        assert_eq!(result.len(), 1, "{expected}");
        assert_eq!(result[0]["metric"]["job"], *job);
        let (status, _, answer) = common::get(&app, &uri).await;
        assert_eq!(status, StatusCode::OK, "job {job}: {answer}");
        assert_eq!(answer, expected, "job {job}");
    }
}

/// With a collector-views file, its `promote_resource_attributes` is what
/// the data plane promotes: the flag may repeat it (in any order), and a
/// flag that differs refuses to start rather than label raw samples unlike
/// the collector's states.
#[test]
fn the_promote_flag_must_equal_the_collector_views_file() {
    let (plan, _, _, _) = plan();
    let promoted = [
        "deployment.environment".to_string(),
        "host.name".to_string(),
    ];
    let mut file = collector_views_file(&plan);
    file.promote_resource_attributes = promoted.to_vec();
    let promotes = |flag: &[&str]| {
        let flag: Vec<String> = flag.iter().map(|name| name.to_string()).collect();
        asap_data_plane_server::collector_views_file::otlp_label_options(
            asap_ingest_otlp::LabelOptions::from_flag(&flag),
            &file,
        )
    };
    for flag in [&[][..], &["host.name", "deployment.environment"]] {
        assert_eq!(
            promotes(flag).unwrap().promote_resource_attributes,
            promoted,
            "{flag:?}"
        );
    }
    for flag in [
        &["host.name"][..],
        &["deployment.environment", "host.name", "k8s.pod.name"],
    ] {
        let error = promotes(flag).unwrap_err().to_string();
        assert!(
            error.contains("--otlp-promote-resource-attributes")
                && error.contains("promote_resource_attributes"),
            "{flag:?}: {error}"
        );
    }
}
