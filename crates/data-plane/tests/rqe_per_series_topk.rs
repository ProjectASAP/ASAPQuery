//! A top-k RQE leaf answered by ASAPQuery's per-series form only when its
//! grouping names every series of the metric. Its own test binary (its own
//! process): the series index is process-wide, and these series carry a
//! label the other tests' series of `data` do not.

mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use data_plane::{router, DataPlane};
use http_body_util::BodyExt;
use prometheus_remote_write::{Label, Sample, TimeSeries};
use serde_json::{json, Value};
use tower::ServiceExt;

const END_S: i64 = 180;

/// `data` series with these labels, each `value` every second.
fn series(labels: &[(&str, &str)], value: f64) -> TimeSeries {
    TimeSeries {
        labels: [("__name__", "data")]
            .iter()
            .chain(labels)
            .map(|(name, value)| Label {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect(),
        samples: (1..=END_S)
            .map(|second| Sample {
                timestamp: second * 1000,
                value,
            })
            .collect(),
    }
}

/// Grouping `[job]` over `{job=a}` (10 a second), `{job=a, zone=x}` (9)
/// and `{job=b}` (15): the leaf's top job is `a` (19 a second), but the
/// planned per-series `topk(1, sum_over_time(data[1m]))` returns `{job=b}`,
/// whose labels are all in the grouping. The leaf is not answered by it.
#[tokio::test(flavor = "multi_thread")]
async fn a_series_outside_the_answer_with_another_label_refuses_the_per_series_form() {
    let query = "topk(1, sum_over_time(data[1m]))";
    let state = Arc::new(
        DataPlane::with_options(
            common::one_query_plan_json(query, 3, json!({})),
            "http://127.0.0.1:1".into(),
            common::no_forward_options(),
        )
        .unwrap(),
    );
    let app = router(state);
    common::remote_write(
        &app,
        vec![
            series(&[("job", "a")], 10.0),
            series(&[("job", "a"), ("zone", "x")], 9.0),
            series(&[("job", "b")], 15.0),
        ],
    )
    .await;
    common::barrier(&app, END_S * 1000).await;
    let (_, _, answer) = common::get(&app, &common::instant_uri(query, END_S)).await;
    assert_eq!(
        answer["data"]["result"][0]["metric"],
        json!({"job": "b"}),
        "{answer}"
    );

    let leaf = json!({"rqe": {
        "id": "t", "metric": "data", "capability": "topk_by_value",
        "lookback_ms": 60_000, "grouping": ["job"], "k": 1,
    }});
    let request = Request::post("/api/v1/rqe_query")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"expr": leaf, "time": END_S}).to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["errorType"], "bad_data", "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(error.contains("\"zone\""), "{error}");
}
