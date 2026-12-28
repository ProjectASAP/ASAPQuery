//! A collector-views file with an empty sub-DAG: the file of a plan the
//! planner's source phase pushes nothing of. The collector builds no view,
//! the data plane reads every metric raw, and a restart onto such a file
//! keeps the previous plan's match keys.

use std::path::Path;

use asap_collector_contract::views_file::CollectorViewsFile;
use asap_data_plane_server::collector_views_file::start_then_save;
use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::plan_workload;
use asap_ingest_engine::{CollectorViewOptions, IngestionOptions, RawMetrics};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::http::StatusCode;

use super::{
    collector_views_file, common, data_plane, fresh_view_dir, no_forward, only_match_key, plan,
    query_time_ms, samples, JOBS, RANGE_MS,
};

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
