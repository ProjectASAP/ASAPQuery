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

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use asap_planner::InstallablePlan;
use asap_sketchlib::DdSketch;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use control_plane::collector_views::{capabilities_from_json, collector_sub_dag};
use control_plane::plan_workload;
use data_plane::engine::EngineOptions;
use data_plane::{router, DataPlane};
use http_body_util::BodyExt;
use otlp::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use otlp::proto::common::v1::{any_value, AnyValue, KeyValue};
use otlp::proto::metrics::v1::{
    metric::Data, Metric, ResourceMetrics, ScopeMetrics, Summary, SummaryDataPoint,
};
use precompute::collector::CollectorViewOptions;
use precompute::engine::PrecomputeMode;
use precompute::ingestion::{IngestionOptions, RawMetrics};
use prometheus_remote_write::{Label, Sample, TimeSeries};
use serde_json::Value;
use tower::ServiceExt;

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
fn plan_for(inputs: &control_plane::DeploymentInputs) -> (InstallablePlan, usize, i64, f64) {
    plan_of(&[QUERY], inputs)
}

/// The plan of `queries` (each asked as [`QUERY`] is) for `inputs`, with
/// its DDSketch chain's node id, width and α.
fn plan_of(
    queries: &[&str],
    inputs: &control_plane::DeploymentInputs,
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
    let now = precompute::ingestion::wall_clock_ms();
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

/// A data plane whose collector builds view `node`, with the server's
/// default push precompute (the data plane it is compared with builds by
/// window).
fn collector_data_plane(plan: &InstallablePlan, node: usize) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions {
            plan_id: Some(plan.dag.plan_id()),
            views: BTreeSet::from([node]),
            ..CollectorViewOptions::default()
        },
        ingestion: reading_no_raw_metric(),
        ..no_forward(0)
    };
    data_plane(plan, options)
}

/// [`collector_data_plane`] on `clock`, persisting its views in
/// `view_dir` when given.
fn collector_data_plane_on(
    plan: &InstallablePlan,
    node: usize,
    clock: &precompute::ingestion::WallClock,
    view_dir: Option<&Path>,
) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions {
            plan_id: Some(plan.dag.plan_id()),
            views: BTreeSet::from([node]),
            ..CollectorViewOptions::default()
        },
        ingestion: reading_no_raw_metric(),
        clock: clock.clone(),
        view_dir: view_dir.map(Path::to_path_buf),
        ..no_forward(0)
    };
    data_plane(plan, options)
}

/// The default collector's close delay plus the skew allowance (8 s): how
/// long a record waits for its base before its window is incomplete.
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

fn text(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
    }
}

/// One state: `job`'s state `asapv1` of the window ending at `end_ms`,
/// record `sequence` of its state sequence from collector instance `instance_id`: a
/// full when 0, else a delta on the record before.
struct State {
    job: &'static str,
    end_ms: i64,
    asapv1: Vec<u8>,
    instance_id: u64,
    sequence: u64,
}

/// The OTLP body of `states` of view `node` of `plan`, with the view
/// identity as the collector reads it from its copy of the plan.
fn body(plan: &InstallablePlan, node: usize, width_ms: i64, states: &[State]) -> Vec<u8> {
    let view = plan
        .materialized_views()
        .unwrap()
        .into_iter()
        .find(|view| view.node_id == node)
        .unwrap();
    let key = serde_json::to_value(view.view_state_key()).unwrap();
    // One metric per collector instance: the instance id is metric metadata.
    let mut instance_ids: Vec<u64> = Vec::new();
    for state in states {
        if !instance_ids.contains(&state.instance_id) {
            instance_ids.push(state.instance_id);
        }
    }
    let metrics = instance_ids
        .into_iter()
        .map(|instance_id| {
            let metadata = vec![
                text("asap.plan_id", view.plan_id()),
                KeyValue {
                    key: "asap.node_id".into(),
                    value: Some(AnyValue {
                        value: Some(any_value::Value::IntValue(node as i64)),
                    }),
                },
                text("asap.view_state_key", &key.to_string()),
                text("asap.collector_instance_id", &instance_id.to_string()),
            ];
            let data_points = states
                .iter()
                .filter(|state| state.instance_id == instance_id)
                .map(|state| SummaryDataPoint {
                    attributes: [
                        text("job", state.job),
                        KeyValue {
                            key: "asap.state".into(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::BytesValue(
                                    asap_collector_contract::StateSequence {
                                        collector_instance_id: state.instance_id,
                                        sequence: state.sequence,
                                    }
                                    .frame(&state.asapv1),
                                )),
                            }),
                        },
                    ]
                    .into_iter()
                    .collect(),
                    start_time_unix_nano: ((state.end_ms - width_ms) * 1_000_000) as u64,
                    time_unix_nano: (state.end_ms * 1_000_000) as u64,
                    count: 1,
                    ..Default::default()
                })
                .collect();
            Metric {
                name: format!("data.asap_view.{node}"),
                metadata,
                data: Some(Data::Summary(Summary { data_points })),
                ..Default::default()
            }
        })
        .collect();
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    prost::Message::encode_to_vec(&request)
}

/// Posts an OTLP body; returns the reply's rejected points.
async fn post(app: &Router, body: Vec<u8>) -> i64 {
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/metrics")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let reply: ExportMetricsServiceResponse = prost::Message::decode(&bytes[..]).unwrap();
    reply.partial_success.map_or(0, |p| p.rejected_data_points)
}

/// The value of `/metrics` line `line` (exactly that series), 0 if absent.
fn metric(state: &DataPlane, line: &str) -> f64 {
    state
        .engine
        .render_metrics()
        .lines()
        .find_map(|l| l.strip_prefix(line)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0.0)
}

/// Waits until `/metrics` line `line` reaches `at_least`.
async fn wait_for(state: &DataPlane, line: &str, at_least: f64) {
    for _ in 0..200 {
        if metric(state, line) >= at_least {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "{line} stayed below {at_least}:\n{}",
        state.engine.render_metrics()
    );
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
                asapv1: sketch_state(alpha, &samples(job, end_ms - width_ms, end_ms)),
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
    all[newest].asapv1 = sketch_state(alpha, first);
    let second = State {
        job: "a",
        end_ms: time_ms,
        asapv1: sketch_state(alpha, second),
        instance_id: 2,
        sequence: 0,
    };
    let first_again = State {
        job: "a",
        end_ms: time_ms,
        asapv1: all[newest].asapv1.clone(),
        instance_id: 1,
        sequence: 0,
    };
    all.push(State {
        job: "a",
        end_ms: time_ms,
        asapv1: all[newest].asapv1.clone(),
        instance_id: 1,
        sequence: 0,
    });
    let second_again = State {
        job: "a",
        end_ms: time_ms,
        asapv1: second.asapv1.clone(),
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
        asapv1: sketch_state(alpha, &[(time_ms, 1.0)]),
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
    let now = precompute::ingestion::wall_clock_ms();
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
    emitted[newest].asapv1 = sketch_state(alpha, on_time);
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    let late_state = || State {
        job: "a",
        end_ms: time_ms,
        asapv1: sketch_state(alpha, late),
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
/// query over the stop answers as ASAPQuery-backend alone answers from the
/// same samples (none in the stop).
#[tokio::test(flavor = "multi_thread")]
async fn windows_of_a_stopped_collector_close_by_the_clock() {
    let (plan, node, width_ms, alpha) = plan();
    let stopped_at = query_time_ms() - 30_000;
    let at = stopped_at + 30_000;
    let expected = built_here_without(&plan, at, (stopped_at, at)).await;

    let clock = precompute::ingestion::WallClock::manual(stopped_at + 500);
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
    let one = |end_ms: i64, asapv1: Vec<u8>| State {
        job: "a",
        end_ms,
        asapv1,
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
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../control-plane/tests/data/collector-capabilities.json");
    let capabilities = capabilities_from_json(&std::fs::read_to_string(path).unwrap()).unwrap();
    let (file, _) = collector_sub_dag(&plan, &capabilities).unwrap();
    let file: ::common::CollectorViewsFile =
        serde_json::from_str(&serde_json::to_string(&file).unwrap()).unwrap();
    assert_eq!(file.dag.roots, [node]);
    let collector = CollectorViewOptions::try_from(&file).unwrap();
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
        asapv1: sketch_state(alpha, samples),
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
    all[newest].asapv1 = sketch_state(alpha, &with_late);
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

/// A delta whose base never came (sequence 2 after 0) is held for it; once
/// the collector's close delay passes without it, it is not applied: the
/// window is incomplete, and a query reading it is not answered from the
/// plan, nor after a later full of another instance id; a query that does not
/// read it still answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_gap_leaves_the_window_unanswered() {
    let (plan, node, width_ms, alpha) = plan();
    assert!(width_ms <= 10_000, "the newest window is within 10 s");
    let time_ms = query_time_ms();
    let clock = precompute::ingestion::WallClock::manual(time_ms + 1_000);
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
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 0.0);
    // The declared close delay alone (6 s) is within the skew allowance.
    clock.set(time_ms + 1_000 + 6_000);
    common::barrier(&app, 0).await;
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 0.0);
    clock.set(time_ms + 1_000 + close_wait_ms());
    common::barrier(&app, 0).await;
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 1.0);
    let newest = common::instant_uri(QUERY, time_ms / 1000);
    let (status, _, body_text) = common::get(&app, &newest).await;
    assert_ne!(status, StatusCode::OK, "{body_text}");
    let other_epoch = record(alpha, "a", time_ms, &late, 2, 0);
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &[other_epoch])).await,
        0
    );
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 2.0);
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
    // its window is incomplete once the close delay passes.
    let clock = precompute::ingestion::WallClock::manual(time_ms + 1_000);
    let (app, state) = collector_data_plane_on(&plan, node, &clock, None);
    assert_eq!(
        post(&app, body(&plan, node, width_ms, &before_restart())).await,
        0
    );
    let delta = record(alpha, "a", time_ms, parts[2], 2, 1);
    assert_eq!(post(&app, body(&plan, node, width_ms, &[delta])).await, 0);
    assert_eq!(metric(&state, &outcome_line(node, "held")), 1.0);
    clock.set(time_ms + 1_000 + close_wait_ms());
    common::barrier(&app, 0).await;
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 1.0);
    let (status, _, _) = common::get(&app, &common::instant_uri(QUERY, time_ms / 1000)).await;
    assert_ne!(status, StatusCode::OK);
}

/// The collector-views file carries the collector's declared close delay
/// (here 1 s): a stopped collector's windows close on the clock 1 s plus
/// the 2 s skew allowance after their end, not after the default 8 s.
#[tokio::test(flavor = "multi_thread")]
async fn windows_of_a_stopped_collector_close_after_the_declared_delay() {
    let (plan, node, width_ms, alpha) = plan();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../control-plane/tests/data/collector-capabilities.json");
    let mut capabilities: Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    capabilities["window_close_delay_ms"] = 1_000.into();
    let capabilities = capabilities_from_json(&capabilities.to_string()).unwrap();
    let (file, _) = collector_sub_dag(&plan, &capabilities).unwrap();
    let file: ::common::CollectorViewsFile =
        serde_json::from_str(&serde_json::to_string(&file).unwrap()).unwrap();
    assert_eq!(file.window_close_delay_ms, 1_000);

    let stopped_at = query_time_ms() - 30_000;
    let at = stopped_at + 30_000;
    let expected = built_here_without(&plan, at, (stopped_at, at)).await;
    let clock = precompute::ingestion::WallClock::manual(stopped_at + 500);
    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions::try_from(&file).unwrap(),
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
    let clock = precompute::ingestion::WallClock::manual(time_ms + 1_000);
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
    clock.set(time_ms + 1_000 + close_wait_ms());
    common::barrier(&app, 0).await;
    assert_eq!(metric(&state, &outcome_line(node, "incomplete")), 1.0);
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
