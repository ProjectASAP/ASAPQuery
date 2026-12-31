//! Collector views of exact accumulators (`sum`, `count`, `avg`, `min` and
//! `max_over_time`): their states arrive over OTLP as the executor's view
//! layout of each state (`StateColumn::view_bytes`, the fixed-width record
//! this data plane stores the state as) behind the collector's sequence
//! frame, are checked, staged, deduplicated by state sequence and merged,
//! committed when their request ends, and answer every query as the views
//! the data plane builds from the same samples do. A late state of a
//! committed window (a delta of its state sequence) merges into it; its repeat is
//! a duplicate, and a later late state with the same bytes is not.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::engine::PrecomputeMode;
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::DataPlane;
use asap_ingest_engine::CollectorViewOptions;
use asap_ingest_engine::WallClock;
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use asap_planner::InstallablePlan;
use axum::http::StatusCode;
use axum::Router;
use serde_json::{json, Value};

use super::{
    body, common, data_plane, metric, outcome_line as outcome, post, query_time_ms,
    reading_no_raw_metric, samples, stream_from, State, JOBS, RANGE_MS,
};

const QUERIES: [&str; 5] = [
    "sum_over_time(data[5m])",
    "count_over_time(data[5m])",
    "avg_over_time(data[5m])",
    "min_over_time(data[5m])",
    "max_over_time(data[5m])",
];

/// An exact family a chain of the plan builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Sum,
    Count,
    Min,
    Max,
}

/// The plan of [`QUERIES`] with no raw data kept and one level per chain,
/// and its chains: node id and family; all of one width, returned too.
fn plan() -> (InstallablePlan, BTreeMap<usize, Kind>, i64) {
    let entries: Vec<Value> = QUERIES
        .iter()
        .map(|query| {
            json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": entries},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 100000.0}},
          "sources": {"data": {"series_count": 10000, "sample_interval": 100,
            "metric_type": "gauge"}}},
    }))
    .unwrap();
    let plan = plan_workload(&workload, &common::inputs_without_levels(false))
        .unwrap()
        .0;
    let mut chains = BTreeMap::new();
    let mut widths = BTreeSet::new();
    for node in &plan.dag.nodes {
        let node = serde_json::to_value(node).unwrap();
        let chain = &node["payload"]["ASAP"]["SummaryTumblingWindowChain"];
        if chain.is_null() {
            continue;
        }
        let kind = match chain["summary_type"]["ExactAggregate"][0].as_str() {
            Some("Sum") => Kind::Sum,
            Some("Count") => Kind::Count,
            Some("Min") => Kind::Min,
            Some("Max") => Kind::Max,
            other => panic!("not an exact chain: {other:?}"),
        };
        widths.insert(chain["tumbling_window_width_ms"].as_i64().unwrap());
        chains.insert(node["id"].as_u64().unwrap() as usize, kind);
    }
    let mut kinds: Vec<Kind> = chains.values().copied().collect();
    kinds.sort();
    assert_eq!(kinds, [Kind::Sum, Kind::Count, Kind::Min, Kind::Max]);
    let [width_ms] = widths.into_iter().collect::<Vec<_>>()[..] else {
        panic!("chains of several widths")
    };
    (plan, chains, width_ms)
}

/// The state of `kind` over `samples` on the wire ([`framed`]): the
/// executor's view layout, little-endian 8-byte words. `Sum`: sum, compensation, seen; `Count`:
/// count; `Min`/`Max`: present, value.
fn record(kind: Kind, samples: &[(i64, f64)]) -> Vec<u8> {
    let values = samples.iter().map(|(_, v)| *v);
    let present = u64::from(!samples.is_empty());
    let words: Vec<u64> = match kind {
        Kind::Sum => vec![values.sum::<f64>().to_bits(), 0, present],
        Kind::Count => vec![samples.len() as u64],
        Kind::Min => vec![present, values.fold(f64::INFINITY, f64::min).to_bits()],
        Kind::Max => vec![present, values.fold(f64::NEG_INFINITY, f64::max).to_bits()],
    };
    let record: Vec<u8> = words.iter().flat_map(|w| w.to_le_bytes()).collect();
    framed(1, kind.code(), &record)
}

/// The wire form of an exact state: format version, kind, record. Written
/// out here, not taken from the contract crate, so the test pins the wire
/// bytes (and can build bad ones).
fn framed(version: u8, kind: u8, record: &[u8]) -> Vec<u8> {
    [&[version, kind][..], record].concat()
}

impl Kind {
    /// The kind byte of the wire form: 0 `Sum`, 1 `Count`, 2 `Min`, 3 `Max`.
    fn code(self) -> u8 {
        match self {
            Kind::Sum => 0,
            Kind::Count => 1,
            Kind::Min => 2,
            Kind::Max => 3,
        }
    }
}

/// A data plane whose collector builds every chain of `chains`, on a
/// manual clock one second past `time_ms`: no window closes by the clock
/// during a test, and each request's windows commit at the next barrier.
fn collector_data_plane(
    plan: &InstallablePlan,
    chains: &BTreeMap<usize, Kind>,
    time_ms: i64,
) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions {
            plan_id: Some(plan.dag.plan_id()),
            views: chains.keys().copied().collect(),
            ..CollectorViewOptions::default()
        },
        ingestion: reading_no_raw_metric(),
        clock: WallClock::manual(time_ms + 1_000),
        ..stream_from(0)
    };
    data_plane(plan, options)
}

/// Each query's answer at `time_ms` from a data plane that builds the
/// views itself from the samples in `(time_ms − 5 m, time_ms]`.
async fn built_here(plan: &InstallablePlan, time_ms: i64) -> Vec<Value> {
    let (app, _state) = data_plane(plan, stream_from(time_ms - RANGE_MS));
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
    common::remote_write(&app, timeseries).await;
    common::barrier(&app, time_ms).await;
    answers(&app, time_ms).await
}

/// Each query's answer at `time_ms`.
async fn answers(app: &Router, time_ms: i64) -> Vec<Value> {
    let mut out = Vec::new();
    for query in QUERIES {
        let (status, _, body) = common::get(app, &common::instant_uri(query, time_ms / 1000)).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        assert_eq!(
            body["data"]["result"].as_array().unwrap().len(),
            JOBS.len(),
            "{query}: {body}"
        );
        out.push(body);
    }
    out
}

fn committed(node: usize) -> String {
    format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}")
}

/// Each job's state of `kind` per window of `(time_ms − 5 m, time_ms]`;
/// job `a`'s newest window holds only the samples `keep` keeps of it.
fn states(
    kind: Kind,
    width_ms: i64,
    time_ms: i64,
    keep: impl Fn(&[(i64, f64)]) -> Vec<(i64, f64)>,
) -> Vec<State> {
    let mut states = Vec::new();
    for job in JOBS {
        let mut end_ms = time_ms - RANGE_MS + width_ms;
        while end_ms <= time_ms {
            let mut window = samples(job, end_ms - width_ms, end_ms);
            if job == "a" && end_ms == time_ms {
                window = keep(&window);
            }
            states.push(State {
                job,
                end_ms,
                state_bytes: record(kind, &window),
                instance_id: 1,
                sequence: 0,
            });
            end_ms += width_ms;
        }
    }
    states
}

/// The views the collector builds answer every query exactly as the views
/// the data plane builds from the same samples; `data`'s raw samples, read
/// by those views only, are not stored.
#[tokio::test(flavor = "multi_thread")]
async fn exact_collector_states_answer_as_the_views_built_here() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, &chains, time_ms);
    for (&node, &kind) in &chains {
        let states = states(kind, width_ms, time_ms, <[_]>::to_vec);
        assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
        common::barrier(&app, 0).await;
        assert_eq!(
            metric(&state, &committed(node)),
            (RANGE_MS / width_ms) as f64
        );
        assert_eq!(
            metric(&state, &outcome(node, "staged")),
            states.len() as f64
        );
    }
    assert_eq!(answers(&app, time_ms).await, expected);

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
    common::barrier(&app, 0).await;
    assert_eq!(state.engine.stats().samples_unrouted, 1);
}

/// Job `a`'s newest window arrives in one request as two partials, the
/// full of collector instance 1 and the full of instance 2 (merged at
/// staging), with a repeat of the first (a duplicate); after the windows
/// commit, a late state of the window before it (instance 1's delta of its
/// late samples) merges into it, and the late state sent again is a
/// duplicate. Every query then answers as if every sample had come on
/// time.
#[tokio::test(flavor = "multi_thread")]
async fn exact_partials_and_late_states_merge_and_repeats_are_duplicates() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, &chains, time_ms);
    let newest = samples("a", time_ms - width_ms, time_ms);
    let (first, second) = newest.split_at(2);
    let before = time_ms - width_ms;
    let older = samples("a", before - width_ms, before);
    let (on_time, late) = older.split_at(older.len() - 1);
    for (&node, &kind) in &chains {
        let mut all = states(kind, width_ms, time_ms, |_| first.to_vec());
        all.iter_mut()
            .find(|s| s.job == "a" && s.end_ms == before)
            .unwrap()
            .state_bytes = record(kind, on_time);
        let full = |instance_id: u64, samples: &[(i64, f64)]| State {
            job: "a",
            end_ms: time_ms,
            state_bytes: record(kind, samples),
            instance_id,
            sequence: 0,
        };
        all.push(full(2, second));
        all.push(full(1, first));
        assert_eq!(post(&app, body(&plan, node, width_ms, &all)).await, 0);
        common::barrier(&app, 0).await;
        assert_eq!(
            metric(&state, &committed(node)),
            (RANGE_MS / width_ms) as f64
        );
        assert_eq!(metric(&state, &outcome(node, "merged")), 1.0, "{kind:?}");
        assert_eq!(metric(&state, &outcome(node, "duplicate")), 1.0, "{kind:?}");
        let late_state = || State {
            job: "a",
            end_ms: before,
            state_bytes: record(kind, late),
            instance_id: 1,
            sequence: 1,
        };
        for _ in 0..2 {
            assert_eq!(
                post(&app, body(&plan, node, width_ms, &[late_state()])).await,
                0
            );
        }
        assert_eq!(
            metric(&state, &outcome(node, "merged_late")),
            1.0,
            "{kind:?}"
        );
        assert_eq!(metric(&state, &outcome(node, "duplicate")), 2.0, "{kind:?}");
    }
    assert_eq!(answers(&app, time_ms).await, expected);
}

/// Two late states of one window with the same bytes (two late samples of
/// equal value, each sent alone: two `Count` 1 records, two `Sum`s of the
/// same value) are two records of their state sequence, sequences 1 and 2: both
/// merge, so the window counts both samples. Telling a repeat by its bytes
/// would drop the second.
#[tokio::test(flavor = "multi_thread")]
async fn equal_bytes_late_states_with_distinct_sequences_both_merge() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let (app, state) = collector_data_plane(&plan, &chains, time_ms);
    let before = time_ms - width_ms;
    let window = samples("a", before - width_ms, before);
    // The last two samples late, given the same value.
    let (on_time, _) = window.split_at(window.len() - 2);
    let late_value = 42.5;
    let mut all_samples = on_time.to_vec();
    all_samples.extend(
        window[window.len() - 2..]
            .iter()
            .map(|(t, _)| (*t, late_value)),
    );
    for (&node, &kind) in &chains {
        let mut all = states(kind, width_ms, time_ms, <[_]>::to_vec);
        all.iter_mut()
            .find(|s| s.job == "a" && s.end_ms == before)
            .unwrap()
            .state_bytes = record(kind, on_time);
        assert_eq!(post(&app, body(&plan, node, width_ms, &all)).await, 0);
        common::barrier(&app, 0).await;
        assert_eq!(
            metric(&state, &committed(node)),
            (RANGE_MS / width_ms) as f64
        );
        let late_state = |sequence: u64| State {
            job: "a",
            end_ms: before,
            state_bytes: record(kind, &[(before, late_value)]),
            instance_id: 1,
            sequence,
        };
        assert_eq!(late_state(1).state_bytes, late_state(2).state_bytes);
        for sequence in [1, 2] {
            assert_eq!(
                post(&app, body(&plan, node, width_ms, &[late_state(sequence)])).await,
                0
            );
        }
        assert_eq!(
            metric(&state, &outcome(node, "merged_late")),
            2.0,
            "{kind:?}"
        );
        assert_eq!(metric(&state, &outcome(node, "duplicate")), 0.0, "{kind:?}");
    }
    // Job `a`'s samples over the range, the two late ones at their value:
    // the count and the sum include both.
    let mut range: Vec<f64> = samples("a", time_ms - RANGE_MS, time_ms)
        .into_iter()
        .filter(|(t, _)| *t <= before - width_ms || *t > before)
        .map(|(_, v)| v)
        .collect();
    range.extend(all_samples.iter().map(|(_, v)| *v));
    let job_a = |body: &Value| -> f64 {
        body["data"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["metric"]["job"] == "a")
            .unwrap()["value"][1]
            .as_str()
            .unwrap()
            .parse()
            .unwrap()
    };
    let answers = answers(&app, time_ms).await;
    assert_eq!(job_a(&answers[1]), range.len() as f64, "count_over_time");
    assert_eq!(
        job_a(&answers[0]),
        range.iter().sum::<f64>(),
        "sum_over_time"
    );
}

/// Bytes that are not a state of the view's family (a `Min` record sent
/// to the `Sum` view, three bytes, a `Sum` record without the header, of
/// format version 2, or framed as a `Max`; a `Max` state sent to the `Min`
/// view, a record of the same size) are rejected as `decode`.
#[tokio::test(flavor = "multi_thread")]
async fn bytes_that_are_not_the_views_record_are_rejected() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let (app, state) = collector_data_plane(&plan, &chains, time_ms);
    let sum = *chains.iter().find(|(_, k)| **k == Kind::Sum).unwrap().0;
    let min = *chains.iter().find(|(_, k)| **k == Kind::Min).unwrap().0;
    let sum_record = record(Kind::Sum, &[(time_ms, 1.0)])[2..].to_vec();
    let max_state = record(Kind::Max, &[(time_ms, 1.0)]);
    let one = State {
        job: "a",
        end_ms: time_ms,
        state_bytes: max_state,
        instance_id: 6,
        sequence: 0,
    };
    assert_eq!(post(&app, body(&plan, min, width_ms, &[one])).await, 1);
    assert_eq!(
        metric(
            &state,
            &format!("asap_collector_states_rejected_total{{node_id=\"{min}\",reason=\"decode\"}}")
        ),
        1.0
    );
    for (instance_id, bytes) in [
        (1, record(Kind::Min, &[(time_ms, 1.0)])),
        (2, vec![1, 2, 3]),
        (3, sum_record.clone()),
        (4, framed(2, Kind::Sum.code(), &sum_record)),
        (5, framed(1, Kind::Max.code(), &sum_record)),
    ] {
        let one = State {
            job: "a",
            end_ms: time_ms,
            state_bytes: bytes,
            instance_id,
            sequence: 0,
        };
        assert_eq!(post(&app, body(&plan, sum, width_ms, &[one])).await, 1);
    }
    assert_eq!(
        metric(
            &state,
            &format!("asap_collector_states_rejected_total{{node_id=\"{sum}\",reason=\"decode\"}}")
        ),
        5.0
    );
}
