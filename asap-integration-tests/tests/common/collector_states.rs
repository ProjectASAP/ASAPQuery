//! Collector view states on the wire, as the collector's OTAP codec writes
//! them: the OTLP body of a view's states, posted to `/v1/metrics`, and the
//! `/metrics` lines their outcomes are counted in.
#![allow(dead_code)]

use std::time::Duration;

use asap_collector_contract::state_sequence::frame_sequence;
use asap_collector_contract::view_match::ViewMatchKey;
use asap_data_plane_server::DataPlane;
use asap_ingest_otlp::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use asap_ingest_otlp::proto::common::v1::{any_value, AnyValue, KeyValue};
use asap_ingest_otlp::proto::metrics::v1::{
    metric::Data, Metric, ResourceMetrics, ScopeMetrics, Summary, SummaryDataPoint,
};
use asap_planner::InstallablePlan;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use tower::ServiceExt;

pub fn text(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
    }
}

/// One state: `job`'s state `state_bytes` of the window ending at `end_ms`,
/// record `sequence` of its state sequence from collector instance
/// `instance_id`: a full when 0, else a delta on the record before.
#[derive(Clone)]
pub struct State {
    pub job: &'static str,
    pub end_ms: i64,
    pub state_bytes: Vec<u8>,
    pub instance_id: u64,
    pub sequence: u64,
}

/// The OTLP body of `states` of view `node` of `plan`, with the view
/// identity (plan id, node id, view state key and selection) as the
/// collector reads it from its copy of the plan: one
/// metric per collector instance (the instance id is metric metadata),
/// each state behind its sequence frame.
pub fn body(plan: &InstallablePlan, node: usize, width_ms: i64, states: &[State]) -> Vec<u8> {
    let view = plan
        .materialized_views()
        .unwrap()
        .into_iter()
        .find(|view| view.node_id == node)
        .unwrap();
    let (key, selection) = ViewMatchKey::of_view(&view).to_metadata_texts().unwrap();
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
                text("asap.view_state_key", &key),
                text("asap.view_selection", &selection),
                text("asap.collector_instance_id", &instance_id.to_string()),
            ];
            let data_points = states
                .iter()
                .filter(|state| state.instance_id == instance_id)
                .map(|state| SummaryDataPoint {
                    attributes: vec![
                        text("job", state.job),
                        KeyValue {
                            key: "asap.state".into(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::BytesValue(frame_sequence(
                                    state.sequence,
                                    &state.state_bytes,
                                ))),
                            }),
                        },
                    ],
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

/// The match key of view `node` of `plan`: what its states name it by.
pub fn match_key(plan: &InstallablePlan, node: usize) -> ViewMatchKey {
    let view = plan
        .materialized_views()
        .unwrap()
        .into_iter()
        .find(|view| view.node_id == node)
        .unwrap();
    ViewMatchKey::of_view(&view)
}

/// `body` with its states sent under `key`: a view's states as a collector
/// instance on another plan sends them.
pub fn under_key(body: Vec<u8>, key: &ViewMatchKey) -> Vec<u8> {
    let (key, selection) = key.to_metadata_texts().unwrap();
    let mut request: ExportMetricsServiceRequest = prost::Message::decode(&body[..]).unwrap();
    for metric in &mut request.resource_metrics[0].scope_metrics[0].metrics {
        for entry in &mut metric.metadata {
            match entry.key.as_str() {
                "asap.view_state_key" => *entry = text("asap.view_state_key", &key),
                "asap.view_selection" => *entry = text("asap.view_selection", &selection),
                _ => {}
            }
        }
    }
    prost::Message::encode_to_vec(&request)
}

/// One OTLP body with the metrics of `bodies`, in order: one request of a
/// collector that emits several views at once.
pub fn joined(bodies: Vec<Vec<u8>>) -> Vec<u8> {
    let mut metrics: Vec<Metric> = Vec::new();
    for body in bodies {
        let request: ExportMetricsServiceRequest = prost::Message::decode(&body[..]).unwrap();
        for resource in request.resource_metrics {
            for scope in resource.scope_metrics {
                metrics.extend(scope.metrics);
            }
        }
    }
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
pub async fn post(app: &Router, body: Vec<u8>) -> i64 {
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
pub fn metric(state: &DataPlane, line: &str) -> f64 {
    state
        .engine
        .render_metrics()
        .lines()
        .find_map(|l| l.strip_prefix(line)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0.0)
}

/// Waits until `/metrics` line `line` reaches `at_least`.
pub async fn wait_for(state: &DataPlane, line: &str, at_least: f64) {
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
