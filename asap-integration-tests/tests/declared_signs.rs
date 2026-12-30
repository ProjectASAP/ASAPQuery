//! A sample whose value breaks the sign the data workload declares for
//! its metric (`column_signs`, or a counter's non-negative value) is
//! refused at ingest, visibly, on every ingest path: Remote Write and
//! VictoriaMetrics Remote Write answer 400 with the reason, OTLP over HTTP
//! and gRPC reject the point in `partial_success`, and file ingest skips
//! the row; each is counted in `asap_samples_total{outcome="rejected_sign"}`.
//! The request's other samples are ingested. Counter resets, NaN and
//! metrics with no declared sign, or that the plan does not read, are not
//! refused.

mod common;

use std::sync::Arc;

use asap_data_plane_server::planning::{plan_workload, DeploymentInputs};
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_file::ingest_file;
use asap_ingest_otlp::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use asap_ingest_otlp::proto::metrics::v1::{
    metric::Data, number_data_point, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries, WriteRequest};
use asap_planner::{InstallablePlan, PlanningWorkload};
use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

const REJECTED: &str = "asap_samples_total{outcome=\"rejected_sign\"}";

/// A PromQL workload of `query`, evaluated every 10 s within `accuracy`
/// (`null`: exact), over `sources`.
fn workload(query: &str, accuracy: Value, sources: Value) -> PlanningWorkload {
    let requirements = match accuracy {
        Value::Null => json!({}),
        accuracy => json!({ "accuracy": accuracy }),
    };
    serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": requirements,
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1.0}}, "sources": sources},
    }))
    .unwrap()
}

/// A data plane running `workload`'s plan (no raw data kept, nothing
/// forwarded), which checks the signs the plan carries.
fn data_plane(
    workload: &PlanningWorkload,
    inputs: &DeploymentInputs,
) -> (Arc<DataPlane>, Router, InstallablePlan) {
    let plan = plan_workload(workload, inputs)
        .unwrap_or_else(|e| panic!("{e}"))
        .0;
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(&plan).unwrap(),
            "http://127.0.0.1:1".into(),
            common::no_forward_options(),
        )
        .unwrap(),
    );
    let app = router(state.clone());
    (state, app, plan)
}

fn series(labels: &[(&str, &str)], samples: Vec<(i64, f64)>) -> TimeSeries {
    TimeSeries {
        labels: labels
            .iter()
            .map(|(name, value)| Label {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect(),
        samples: samples
            .into_iter()
            .map(|(timestamp, value)| Sample { timestamp, value })
            .collect(),
    }
}

/// Posts `body` to `uri`: the status and the reply's body.
async fn post_bytes(app: &Router, uri: &str, body: Vec<u8>) -> (StatusCode, Bytes) {
    let response = app
        .clone()
        .oneshot(Request::post(uri).body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    (
        status,
        response.into_body().collect().await.unwrap().to_bytes(),
    )
}

/// [`post_bytes`], the reply as text.
async fn post(app: &Router, uri: &str, body: Vec<u8>) -> (StatusCode, String) {
    let (status, body) = post_bytes(app, uri, body).await;
    (status, String::from_utf8_lossy(&body).into_owned())
}

async fn remote_write(app: &Router, timeseries: Vec<TimeSeries>) -> (StatusCode, String) {
    let body = asap_ingest_prometheus_remote_write::encode(&WriteRequest { timeseries });
    post(app, "/api/v1/write", body).await
}

/// PromQL's `quantile_over_time(q, ...)` of `window`: linear interpolation
/// at rank `q × (n − 1)`.
fn interpolated_quantile(q: f64, window: &[f64]) -> f64 {
    let mut sorted = window.to_vec();
    sorted.sort_by(f64::total_cmp);
    let rank = q * (sorted.len() - 1) as f64;
    let (low, high) = (rank.floor() as usize, rank.ceil() as usize);
    sorted[low] + (sorted[high] - sorted[low]) * (rank - low as f64)
}

/// The issue's example: a latency gauge declared non-negative, planned as a
/// ratio of DDSketch quantiles within 0.05. One Remote Write request holds
/// the samples 1..=60 and twenty samples of -3 between them: it is answered
/// 400 naming the declared sign, the twenty are counted and not ingested,
/// the sixty are, and the plan's answer stays within 0.05 of the exact ratio
/// over them. Ingested, the negative samples would move the answer to about
/// 2.5 against the exact 1.77.
#[tokio::test(flavor = "multi_thread")]
async fn a_negative_sample_of_a_non_negative_gauge_is_refused_and_the_quantile_ratio_keeps_its_bound(
) {
    let query = "quantile_over_time(0.9, latency[1m]) / quantile_over_time(0.5, latency[1m])";
    let workload = workload(
        query,
        json!({"max_error": 0.05, "failure_probability": 0.01, "accuracy_scope": "whole_result"}),
        json!({"latency": {"series_count": 1, "sample_interval": 1000, "metric_type": "gauge",
            "column_signs": {"value": "non_negative"}}}),
    );
    let (state, app, plan) = data_plane(&workload, &common::inputs(false));
    assert!(
        plan.dag.nodes.iter().any(|node| matches!(
            node.parameters,
            Some(asap_planner::SketchParams::DDSketch { .. })
        )),
        "the plan summarizes the latency with DDSketch"
    );
    let valid: Vec<(i64, f64)> = (1..=60).map(|s| (s * 1000, s as f64)).collect();
    let negative: Vec<(i64, f64)> = (0..20).map(|s| (s * 1000 + 500, -3.0)).collect();
    let mut samples = [valid.clone(), negative].concat();
    samples.sort_by_key(|&(timestamp, _)| timestamp);
    let labels = [("__name__", "latency"), ("instance", "a")];
    let (status, reason) = remote_write(&app, vec![series(&labels, samples)]).await;
    common::barrier(&app, 60_000).await;

    let (_, execution, body) = common::get(&app, &common::instant_uri(query, 60)).await;
    assert_eq!(execution.as_deref(), Some("plan"), "{body}");
    let answer: f64 = body["data"]["result"][0]["value"][1]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let values: Vec<f64> = valid.iter().map(|&(_, value)| value).collect();
    let exact = interpolated_quantile(0.9, &values) / interpolated_quantile(0.5, &values);
    assert!(
        (answer - exact).abs() <= 0.05 * exact,
        "answer {answer} vs exact {exact} over the valid samples"
    );
    assert_eq!(status, StatusCode::BAD_REQUEST, "{reason}");
    assert!(
        reason.contains("20 samples") && reason.contains("non_negative"),
        "{reason}"
    );
    assert_eq!(common::metric(&state, REJECTED), 20.0);
    assert_eq!(state.engine.stats().samples_accepted, 60);
}

/// A counter is non-negative without a declaration, as the Planner reads
/// it: a reset (100, then 2) and a NaN (a staleness marker) are ingested,
/// a negative sample is refused. A negative sample of a gauge with no
/// declared sign, or of a declared metric the plan does not read, is
/// ingested.
#[tokio::test(flavor = "multi_thread")]
async fn counter_resets_nan_and_unchecked_metrics_are_not_refused() {
    let workload = workload(
        "increase(requests_total[1m]) + on() group_left max_over_time(temperature[1m])",
        Value::Null,
        json!({
            "requests_total": {"series_count": 1, "sample_interval": 1000, "metric_type": "counter"},
            "temperature": {"series_count": 1, "sample_interval": 1000, "metric_type": "gauge"},
            "unread": {"series_count": 1, "sample_interval": 1000, "metric_type": "gauge",
                "column_signs": {"value": "non_negative"}},
        }),
    );
    let (state, app, _) = data_plane(&workload, &common::inputs(false));
    let counter = [("__name__", "requests_total")];
    for (name, timeseries) in [
        (
            "reset",
            vec![series(&counter, vec![(1000, 100.0), (2000, 2.0)])],
        ),
        ("NaN", vec![series(&counter, vec![(3000, f64::NAN)])]),
        (
            "undeclared gauge",
            vec![series(&[("__name__", "temperature")], vec![(1000, -5.0)])],
        ),
        (
            "unread metric",
            vec![series(&[("__name__", "unread")], vec![(1000, -1.0)])],
        ),
    ] {
        let (status, reason) = remote_write(&app, timeseries).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{name}: {reason}");
    }
    let (status, reason) = remote_write(&app, vec![series(&counter, vec![(4000, -1.0)])]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{reason}");
    assert_eq!(common::metric(&state, REJECTED), 1.0);
}

/// One OTLP gauge `latency` with a point of `value` at `second`.
fn otlp_point(second: u64, value: f64) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "latency".into(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: second * 1_000_000_000,
                            value: Some(number_data_point::Value::AsDouble(value)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// Every other ingest path refuses a negative sample of a gauge declared
/// non-negative and ingests the rest: VictoriaMetrics Remote Write with
/// 400, OTLP over HTTP and over gRPC in the reply's `partial_success`, and
/// file ingest by skipping the row.
#[tokio::test(flavor = "multi_thread")]
async fn every_ingest_path_refuses_a_sample_breaking_its_declared_sign() {
    let workload = workload(
        "sum_over_time(latency[1m])",
        Value::Null,
        json!({"latency": {"series_count": 1, "sample_interval": 1000, "metric_type": "gauge",
            "column_signs": {"value": "non_negative"}}}),
    );
    let (state, app, _) = data_plane(&workload, &common::inputs(false));
    let latency = [("__name__", "latency")];

    let body = asap_ingest_victoriametrics_remote_write::encode(&WriteRequest {
        timeseries: vec![series(&latency, vec![(1000, -1.0), (2000, 1.0)])],
    });
    let (status, reason) = post(&app, "/api/v1/import", body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{reason}");
    assert!(reason.contains("non_negative"), "{reason}");

    let (status, reply) = post_bytes(
        &app,
        "/v1/metrics",
        prost::Message::encode_to_vec(&otlp_point(3, -1.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let reply: ExportMetricsServiceResponse = prost::Message::decode(reply).unwrap();
    let partial = reply.partial_success.unwrap();
    assert_eq!(partial.rejected_data_points, 1);
    assert!(
        partial.error_message.contains("non_negative"),
        "{partial:?}"
    );
    let (status, _) = post(
        &app,
        "/v1/metrics",
        prost::Message::encode_to_vec(&otlp_point(4, 1.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(asap_ingest_otlp::serve_grpc(
        state.engine.ingest().clone(),
        state.otlp_limits(),
        state.otlp_label_options.clone(),
        listener,
        std::future::pending(),
    ));
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client =
        asap_ingest_otlp::proto::collector::metrics::v1::metrics_service_client::MetricsServiceClient::new(
            channel,
        );
    let reply = client
        .export(otlp_point(5, -1.0))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.partial_success.unwrap().rejected_data_points, 1);

    let path = std::env::temp_dir().join(format!("{}-declared-signs.csv", std::process::id()));
    std::fs::write(&path, "t,v\n6000,-1\n7000,1\n").unwrap();
    let source = asap_ingest_file::FileSource {
        path: path.clone(),
        format: asap_ingest_file::FileFormat::Csv {
            timestamps: asap_ingest_file::CsvTimestamps::Column("t".into()),
        },
        metric_name: "latency".into(),
        value_col: "v".into(),
        label_cols: Vec::new(),
        batch_size: 64,
    };
    let read = ingest_file(state.engine.ingest().clone(), source, false).await;
    let _ = std::fs::remove_file(&path);
    assert_eq!(read.unwrap().rows, 2);

    common::barrier(&app, 60_000).await;
    assert_eq!(common::metric(&state, REJECTED), 4.0);
    assert_eq!(state.engine.stats().samples_accepted, 3);
}

/// A SQL table is its metric's samples: a table whose `value` is declared
/// non-negative refuses a negative sample as a PromQL metric does.
#[tokio::test(flavor = "multi_thread")]
async fn a_sql_table_refuses_a_sample_breaking_its_declared_sign() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sql");
    let read = |file: &str| std::fs::read_to_string(dir.join(file)).unwrap();
    let mut workload: Value = serde_json::from_str(&read("absolute-bound.json")).unwrap();
    workload["data_workload"]["sources"]["cpu_usage"]["column_signs"] =
        json!({"value": "non_negative"});
    let workload: PlanningWorkload = serde_json::from_value(workload).unwrap();
    let inputs = DeploymentInputs {
        sql_tables: serde_json::from_str(&read("tables.json")).unwrap(),
        ..DeploymentInputs::default()
    };
    let (state, app, _) = data_plane(&workload, &inputs);
    let row = [
        ("__name__", "cpu_usage"),
        ("L1", "a"),
        ("L2", "b"),
        ("L3", "c"),
        ("L4", "2023-11-15 00:00:00"),
    ];
    let (status, reason) =
        remote_write(&app, vec![series(&row, vec![(1000, -1.0), (2000, 1.0)])]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{reason}");
    assert_eq!(common::metric(&state, REJECTED), 1.0);
}

/// The plan carries the signs of the metrics it scans, each as the workload
/// says it or as the Planner's default for a histogram's series; a scanned
/// metric of unknown sign and a metric it does not scan have no entry, and a
/// plan file without the field is refused rather than run unchecked.
#[test]
fn the_plan_file_carries_the_signs_of_the_metrics_it_scans() {
    let workload = workload(
        "max_over_time(h_sum[1m]) + on() group_left increase(requests_total[1m]) \
         + on() group_left max_over_time(temperature[1m])",
        Value::Null,
        json!({
            "h": {"series_count": 1, "sample_interval": 1000, "metric_type": "histogram"},
            "requests_total": {"series_count": 1, "sample_interval": 1000, "metric_type": "counter"},
            "temperature": {"series_count": 1, "sample_interval": 1000, "metric_type": "gauge"},
            "unread": {"series_count": 1, "sample_interval": 1000, "metric_type": "counter"},
        }),
    );
    let plan = plan_workload(&workload, &common::inputs(false)).unwrap().0;
    let mut file = serde_json::to_value(&plan).unwrap();
    assert_eq!(
        file["metric_signs"],
        json!([
            {"metric": "h_sum", "sign": "non_negative", "declared": false},
            {"metric": "requests_total", "sign": "non_negative", "declared": true},
        ])
    );
    file.as_object_mut().unwrap().remove("metric_signs");
    let refused = InstallablePlan::from_json(&file.to_string()).unwrap_err();
    assert!(refused.to_string().contains("metric_signs"), "{refused}");
}

const UNVERIFIED: &str = "asap_samples_total{outcome=\"sign_unverified\"}";

/// A histogram family with no declared sign: its `_sum` is a counter only
/// by the Planner's default, and observations may be negative, so a
/// negative `_sum` sample is ingested and counted as unverified; a negative
/// `_bucket` sample is not checked. Declared non-negative, the family
/// refuses both.
#[tokio::test(flavor = "multi_thread")]
async fn a_histogram_sum_is_refused_only_when_its_family_declares_a_sign() {
    let query = "max_over_time(h_bucket[1m]) + on() group_left max_over_time(h_sum[1m])";
    for declared in [false, true] {
        let mut facts = json!({"series_count": 1, "sample_interval": 1000,
            "metric_type": "histogram"});
        if declared {
            facts["column_signs"] = json!({"value": "non_negative"});
        }
        let workload = workload(query, Value::Null, json!({ "h": facts }));
        let (state, app, _) = data_plane(&workload, &common::inputs(false));
        let bucket = [("__name__", "h_bucket"), ("le", "+Inf")];
        let sum = [("__name__", "h_sum")];
        for labels in [&bucket[..], &sum[..]] {
            let (status, reason) =
                remote_write(&app, vec![series(labels, vec![(1000, -1.0)])]).await;
            let expected = match declared {
                true => StatusCode::BAD_REQUEST,
                false => StatusCode::NO_CONTENT,
            };
            assert_eq!(
                status, expected,
                "declared {declared}, {labels:?}: {reason}"
            );
        }
        let (refused, unverified) = match declared {
            true => (2.0, 0.0),
            false => (0.0, 1.0),
        };
        assert_eq!(
            common::metric(&state, REJECTED),
            refused,
            "declared {declared}"
        );
        assert_eq!(
            common::metric(&state, UNVERIFIED),
            unverified,
            "declared {declared}"
        );
    }
}

/// A gauge declared non-positive refuses a positive sample and ingests a
/// negative one.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_positive_gauge_refuses_a_positive_sample() {
    let workload = workload(
        "sum_over_time(loss[1m])",
        Value::Null,
        json!({"loss": {"series_count": 1, "sample_interval": 1000, "metric_type": "gauge",
            "column_signs": {"value": "non_positive"}}}),
    );
    let (state, app, _) = data_plane(&workload, &common::inputs(false));
    let loss = [("__name__", "loss")];
    let (status, reason) = remote_write(&app, vec![series(&loss, vec![(1000, -1.0)])]).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{reason}");
    let (status, reason) = remote_write(&app, vec![series(&loss, vec![(2000, 1.0)])]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{reason}");
    assert!(reason.contains("non_positive"), "{reason}");
    common::barrier(&app, 60_000).await;
    assert_eq!(common::metric(&state, REJECTED), 1.0);
    assert_eq!(state.engine.stats().samples_accepted, 1);
}

/// `-0.0` of a gauge declared non-negative is ingested as `+0.0`, the zero
/// of the declared sign (the Planner's `ValueSign` is of the sign bit):
/// `1 / max_over_time` of it answers `+Inf`, not `-Inf`.
#[tokio::test(flavor = "multi_thread")]
async fn minus_zero_of_a_non_negative_gauge_is_stored_as_plus_zero() {
    let query = "1 / max_over_time(z[1m])";
    let workload = workload(
        query,
        Value::Null,
        json!({"z": {"series_count": 1, "sample_interval": 1000, "metric_type": "gauge",
            "column_signs": {"value": "non_negative"}}}),
    );
    let (_, app, _) = data_plane(&workload, &common::inputs(false));
    let (status, reason) =
        remote_write(&app, vec![series(&[("__name__", "z")], vec![(1000, -0.0)])]).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{reason}");
    common::barrier(&app, 60_000).await;
    let (_, execution, body) = common::get(&app, &common::instant_uri(query, 60)).await;
    assert_eq!(execution.as_deref(), Some("plan"), "{body}");
    assert_eq!(body["data"]["result"][0]["value"][1], "+Inf", "{body}");
}
