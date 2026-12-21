//! `POST /api/v1/rqe_query` takes ASAPQuery's RQE bodies and answers each
//! tree as the PromQL query it asks: the answer `/api/v1/query` gives for
//! that query, with ASAPQuery's errors.

mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use data_plane::{router, DataPlane};
use http_body_util::BodyExt;
use prometheus_remote_write::{Label, Sample, TimeSeries};
use serde_json::{json, Value};
use tower::ServiceExt;

const SERIES: usize = 6;
/// Samples every second, from 1 s to `END_S`.
const END_S: i64 = 180;

fn value(series: usize, second: i64) -> f64 {
    ((second * (series as i64 + 1)) % 17) as f64
}

/// `data` series `i`: its instance and one of three jobs.
fn timeseries() -> Vec<TimeSeries> {
    (0..SERIES)
        .map(|i| TimeSeries {
            labels: [
                ("__name__", "data".to_string()),
                ("instance", format!("i{i}")),
                ("job", format!("job{}", i % 3)),
            ]
            .into_iter()
            .map(|(name, value)| Label {
                name: name.into(),
                value,
            })
            .collect(),
            samples: (1..=END_S)
                .map(|second| Sample {
                    timestamp: second * 1000,
                    value: value(i, second),
                })
                .collect(),
        })
        .collect()
}

/// A data plane planned for `query` that has stored every sample through
/// `END_S`.
async fn data_plane(query: &str) -> Router {
    let state = Arc::new(
        DataPlane::with_options(
            common::one_query_plan_json(query, SERIES, json!({})),
            "http://127.0.0.1:1".into(),
            common::no_forward_options(),
        )
        .unwrap(),
    );
    let app = router(state);
    common::remote_write(&app, timeseries()).await;
    common::barrier(&app, END_S * 1000).await;
    app
}

async fn rqe_query(app: &Router, body: Value) -> (StatusCode, Value) {
    let request = Request::post("/api/v1/rqe_query")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}

fn sum_leaf(id: &str, grouping: &[&str]) -> Value {
    json!({"rqe": {
        "id": id, "metric": "data", "capability": "sum",
        "lookback_ms": 60_000, "grouping": grouping,
    }})
}

/// An `agg` over a `binary` over a `sum` leaf and a scalar: the answer of
/// the planned query of its meaning, however spelled (here as ASAPQuery's
/// workloads spell it: labels in their order, the lookback in seconds,
/// extra parentheses), each group's labels only `job`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tree_is_answered_as_its_promql_query() {
    let tree = json!({"agg": "avg", "by": ["job"], "of":
        {"op": "/", "lhs": sum_leaf("q", &["job", "instance"]), "rhs": {"scalar": 2.0}}});
    let query = "avg by(job) ((sum by (job, instance) (sum_over_time(data[60s]))) / 2.0)";
    let app = data_plane(query).await;
    for time_s in [END_S - 30, END_S] {
        let (status, body) = rqe_query(&app, json!({"expr": tree, "time": time_s})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (_, execution, expected) = common::get(&app, &common::instant_uri(query, time_s)).await;
        assert_eq!(execution.as_deref(), Some("plan"));
        assert_eq!(body, expected);
    }
    // The newest minute's samples, summed per series, halved, averaged per
    // job (two series each).
    let (_, body) = rqe_query(&app, json!({"expr": tree, "time": END_S})).await;
    let expected: Vec<(String, f64)> = (0..3)
        .map(|job| {
            let sums = (0..SERIES)
                .filter(|i| i % 3 == job)
                .map(|i| (END_S - 59..=END_S).map(|s| value(i, s)).sum::<f64>() / 2.0);
            (format!("job{job}"), sums.sum::<f64>() / 2.0)
        })
        .collect();
    assert_eq!(common::per_job(&body), expected);
    for series in body["data"]["result"].as_array().unwrap() {
        let labels: Vec<&String> = series["metric"].as_object().unwrap().keys().collect();
        assert_eq!(labels, ["job"]);
    }
}

/// A `topk_by_value` leaf ranks the sums within each `topk_by` bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_top_k_leaf_is_answered_as_topk() {
    let leaf = json!({"rqe": {
        "id": "t", "metric": "data", "capability": "topk_by_value",
        "lookback_ms": 60_000, "grouping": ["job", "instance"], "k": 1, "topk_by": ["job"],
    }});
    let query = "topk by (job) (1, sum by (instance, job) (sum_over_time(data[1m])))";
    let app = data_plane(query).await;
    let (status, body) = rqe_query(&app, json!({"expr": leaf, "time": END_S})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, _, expected) = common::get(&app, &common::instant_uri(query, END_S)).await;
    assert_eq!(body, expected);
    assert_eq!(
        body["data"]["result"].as_array().unwrap().len(),
        3,
        "{body}"
    );
}

/// ASAPQuery's workloads write a top-k leaf whose grouping names each
/// series per series, without `sum by (grouping)`: a plan holding that
/// form answers the leaf, its series labelled by the grouping only.
#[tokio::test(flavor = "multi_thread")]
async fn a_top_k_leaf_is_answered_by_the_per_series_form() {
    let leaf = json!({"rqe": {
        "id": "t", "metric": "data", "capability": "topk_by_value",
        "lookback_ms": 60_000, "grouping": ["instance", "job"], "k": 1, "topk_by": ["job"],
    }});
    let query = "topk by (job) (1, sum_over_time(data[1m]))";
    let app = data_plane(query).await;
    let (status, body) = rqe_query(&app, json!({"expr": leaf, "time": END_S})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, _, expected) = common::get(&app, &common::instant_uri(query, END_S)).await;
    assert_eq!(body, expected);
    let result = body["data"]["result"].as_array().unwrap();
    assert_eq!(result.len(), 3, "{body}");
    for series in result {
        let labels: Vec<&String> = series["metric"].as_object().unwrap().keys().collect();
        assert_eq!(labels, ["instance", "job"]);
    }
}

/// ASAPQuery's errors: a malformed or invalid body, a tree no plan holds
/// (here: with no PromQL query, or not the planned one) and a bad time are
/// 400 `bad_data`; a time whose window is not stored yet is an empty
/// result.
#[tokio::test(flavor = "multi_thread")]
async fn bad_requests_and_windows_not_stored() {
    let tree = sum_leaf("q", &["job"]);
    let app = data_plane("sum by (job) (sum_over_time(data[1m]))").await;
    let bad = |body: &Value, reason: &str| {
        assert_eq!(body["errorType"], "bad_data", "{body}");
        let error = body["error"].as_str().unwrap();
        assert!(error.contains(reason), "{error}");
    };
    let (status, body) = rqe_query(&app, json!({"expr": tree, "time": END_S, "step": 1})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    bad(&body, "invalid RQE query body");
    let mut zero = tree.clone();
    zero["rqe"]["lookback_ms"] = json!(0);
    let (status, body) = rqe_query(&app, json!({"expr": zero, "time": END_S})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    bad(&body, "lookback_ms must be > 0");
    let mut quantile = tree.clone();
    quantile["rqe"]["capability"] = json!("quantile");
    quantile["rqe"]["phi"] = json!(0.5);
    let (status, body) = rqe_query(&app, json!({"expr": quantile, "time": END_S})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    bad(&body, "has no PromQL query");
    let unplanned = sum_leaf("q", &["instance"]);
    let (status, body) = rqe_query(&app, json!({"expr": unplanned, "time": END_S})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    bad(
        &body,
        "the installed plan has no query \"sum by (instance) (sum_over_time(data[1m]))\"",
    );
    let (status, body) = rqe_query(&app, json!({"expr": tree, "time": -1.0})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    bad(&body, "non-negative");

    let (status, body) = rqe_query(&app, json!({"expr": tree, "time": END_S + 600})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["result"], json!([]), "{body}");
}

/// The per-series form answers a top-k leaf only when its grouping names
/// each series: with grouping `[job]` over `{instance, job}` series, the
/// planned `topk(1, sum_over_time(data[1m]))` ranks series, not jobs'
/// sums, so the leaf is not answered (400), rather than answered wrong.
#[tokio::test(flavor = "multi_thread")]
async fn the_per_series_form_does_not_answer_a_coarser_grouping() {
    let leaf = json!({"rqe": {
        "id": "t", "metric": "data", "capability": "topk_by_value",
        "lookback_ms": 60_000, "grouping": ["job"], "k": 1,
    }});
    let app = data_plane("topk(1, sum_over_time(data[1m]))").await;
    let (status, body) = rqe_query(&app, json!({"expr": leaf, "time": END_S})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["errorType"], "bad_data", "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(error.contains("does not name every series"), "{error}");
}
