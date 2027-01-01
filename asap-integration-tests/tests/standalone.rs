//! Without an existing database, every answer is computed from the plan: a
//! query the plan cannot answer gets an error with the reason. With one, it
//! is forwarded.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::settings::{DatabaseType, ExistingDatabase};
use asap_data_plane_server::{router, DataPlane};
use asap_executor::planner::ir::{NonASAPOp, Operator, Predicate, ScalarExpr};
use axum::http::StatusCode;
use axum::Router;

const MINUTE: i64 = 60_000;

/// A stand-in Prometheus that counts every request it receives.
async fn counting_prometheus() -> (String, Arc<AtomicUsize>) {
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = requests.clone();
    let app = Router::new().fallback(move || {
        let counter = counter.clone();
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            "{}"
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, requests)
}

fn instant(query: &str, time_ms: i64) -> String {
    format!(
        "/api/v1/query?{}",
        form_urlencoded::Serializer::new(String::new())
            .append_pair("query", query)
            .append_pair("time", &(time_ms as f64 / 1000.0).to_string())
            .finish()
    )
}

/// An unplanned query, an evaluation whose windows are missing and a range
/// query each get a Prometheus `execution` error with the reason.
#[tokio::test]
async fn refuses_what_the_plan_cannot_answer() {
    let plan = common::plan_json("example4b", false);
    let state = DataPlane::install(plan, EngineOptions::default(), None).unwrap();
    let app = router(Arc::new(state));

    let (status, execution, body) = common::get(&app, &instant("up", 70 * MINUTE)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(execution.as_deref(), Some("refused"));
    assert_eq!(body["status"], "error");
    assert_eq!(body["errorType"], "execution");
    assert!(
        body["error"].as_str().unwrap().contains("has no query"),
        "{body}"
    );

    // Nothing was written, so the windows the query reads are not stored.
    let query = "quantile_over_time(0.99, latency_ms[60m])";
    let (status, execution, body) = common::get(&app, &instant(query, 70 * MINUTE)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(execution.as_deref(), Some("refused"));
    let error = body["error"].as_str().unwrap();
    assert!(error.contains("does not have all the samples"), "{body}");

    let range = format!(
        "/api/v1/query_range?query={}&start=0&end=60&step=15",
        form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>()
    );
    let (status, execution, _) = common::get(&app, &range).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(execution.as_deref(), Some("refused"));
}

/// In front of an existing database, the same unplanned query is forwarded.
#[tokio::test]
async fn forwards_to_an_existing_database() {
    let (url, requests) = counting_prometheus().await;
    let database = ExistingDatabase::new(DatabaseType::Prometheus, url);
    let plan = common::plan_json("example4b", false);
    let state = DataPlane::install(plan, EngineOptions::default(), Some(&database)).unwrap();
    let app = router(Arc::new(state));
    let (status, execution, _) = common::get(&app, &instant("up", 70 * MINUTE)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(execution.as_deref(), Some("forwarded"));
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// A plan with a query the data plane cannot run is refused at install; in
/// front of an existing database it installs, and that query is forwarded.
#[test]
fn refuses_to_install_a_plan_with_a_query_it_cannot_run() {
    let mut plan = common::plan("example1", true);
    // A predicate on a column the `Scan` does not have: the queries that
    // read it do not compile.
    let node = plan
        .dag
        .nodes
        .iter_mut()
        .find(|n| matches!(n.payload, Operator::NonASAP(NonASAPOp::Scan { .. })))
        .unwrap();
    let Operator::NonASAP(NonASAPOp::Scan { predicates, .. }) = &mut node.payload else {
        unreachable!();
    };
    predicates.push(Predicate(ScalarExpr::Column(99)));
    plan.validate().unwrap();
    let plan_json = serde_json::to_string(&plan).unwrap();
    let install = |existing_database| {
        DataPlane::install(
            plan_json.clone(),
            EngineOptions::default(),
            existing_database,
        )
    };
    let error = install(None).err().expect("refused").to_string();
    assert!(
        error.contains("set `existing_database` to a database that answers them"),
        "{error}"
    );
    let database = ExistingDatabase::new(DatabaseType::Prometheus, "http://unused");
    assert!(install(Some(&database)).is_ok());
}
