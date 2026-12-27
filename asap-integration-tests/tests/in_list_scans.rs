//! Raw scans filtered by `IN` lists answer exactly. The store returns a
//! raw scan's rows unfiltered (it ignores the `Scan`'s predicates), and the
//! executor applies every predicate to them. Each filter is compared with
//! the same filter over the rows that were written, including the unusual
//! list shapes: duplicate and long lists, values no row has, a missing
//! label (read as `''`), `NOT IN`, and lists combined with other
//! predicates.
//!
//! The answers' columns are the queries' `SELECT` lists, in their order,
//! even for a group-by column no answer row has a value for.
//!
//! Every query is planned for a deployment that keeps raw samples, so it
//! is answered from a raw scan, and asked on the ClickHouse route at the
//! evaluation time.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::{plan_workload, DeploymentInputs, SqlTable};
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestionOptions, WallClock};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use asap_planner::{InstallablePlan, PlanningWorkload};
use asap_query_engine::EXECUTION_HEADER;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use tower::ServiceExt;

/// The evaluation time: a whole hour, on every window grid.
const EVALUATION_MS: i64 = 1_699_999_200_000;

/// The table every query reads: labels `host` and `user`.
const TABLE: &str = "events";

/// `(host, user, ts, value)`; `""` is a label the row does not have.
type Row = (&'static str, &'static str, i64, f64);

const HOSTS: [&str; 6] = ["h0", "h1", "h2", "", "H0", "a'b"];
const USERS: [&str; 4] = ["u0", "u1", "", "u3"];

/// Rows of six hosts (one of them `a'b`, written `'a''b'` in SQL) and four
/// users every 10 s over two minutes, among them rows without a host and
/// rows without a user. A row's value is 10
/// times its host's index plus its user's index.
fn rows() -> Vec<Row> {
    let mut rows = Vec::new();
    for step in 0..12 {
        for (h, host) in HOSTS.iter().enumerate() {
            for (u, user) in USERS.iter().enumerate() {
                // Some pairs skip steps, so the counts differ.
                if (step + h * u) % (1 + (h + u) % 3) != 0 {
                    continue;
                }
                let ts = EVALUATION_MS - 115_000 + step as i64 * 10_000;
                rows.push((*host, *user, ts, (h * 10 + u) as f64));
            }
        }
    }
    rows
}

/// Rows per user, among the rows in the window `(T - 100 s, T]` that
/// `keep` keeps.
fn exact(keep: impl Fn(&str, &str) -> bool) -> BTreeMap<String, f64> {
    let mut counts = BTreeMap::new();
    for (host, user, ts, _) in rows() {
        if ts > EVALUATION_MS - 100_000 && ts <= EVALUATION_MS && keep(host, user) {
            *counts.entry(user.to_string()).or_insert(0.0) += 1.0;
        }
    }
    counts
}

/// The query counting rows per user under `filter` in the trailing 100 s.
fn query(filter: &str) -> String {
    format!(
        "SELECT user, COUNT(value) FROM {TABLE} \
         WHERE {filter} AND time BETWEEN DATEADD(s, -100, NOW()) AND NOW() GROUP BY user"
    )
}

/// `queries`, each repeating every 10 s, exact, planned together for a
/// deployment that keeps raw samples.
fn planned(queries: &[String]) -> InstallablePlan {
    let repeating: Vec<_> = queries
        .iter()
        .map(|query| {
            serde_json::json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10_000, "evaluation_phase": 0}},
                "requirements": {},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    let workload: PlanningWorkload = serde_json::from_value(serde_json::json!({
        "query_workload": {
            "language": {"sql": "clickhouse_sql"},
            "query_batch": null,
            "repeating_queries": repeating,
        },
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 10.0}},
            "sources": {TABLE: {"series_count": 20, "metric_type": "gauge",
                "sample_interval": 10_000, "stream_norms": null,
                "max_distinct_per_evaluation": null}},
        },
    }))
    .unwrap();
    let mut inputs = DeploymentInputs::default();
    inputs.deployment_capabilities.raw_data_retained = true;
    inputs.sql_tables = vec![SqlTable {
        name: TABLE.into(),
        time_column: "time".into(),
        label_columns: vec!["host".into(), "user".into()],
    }];
    plan_workload(&workload, &inputs)
        .unwrap_or_else(|e| panic!("not planned: {e}"))
        .0
}

/// The data plane running `plan` with `--no-forward`, given [`rows`] by
/// Remote Write (one request per timestamp, without the empty labels),
/// with the barrier at the evaluation time.
async fn data_plane(plan: &InstallablePlan) -> Router {
    let options = EngineOptions {
        clock: WallClock::stopped(),
        no_forward: true,
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            max_future_ms: 0,
            stream_start_ms: Some(EVALUATION_MS - 600_000),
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
    let app = router(state);
    let mut by_time: BTreeMap<i64, Vec<TimeSeries>> = BTreeMap::new();
    for (host, user, ts, value) in rows() {
        let labels = [("__name__", TABLE), ("host", host), ("user", user)]
            .into_iter()
            .filter(|(_, value)| !value.is_empty())
            .map(|(name, value)| Label {
                name: name.into(),
                value: value.into(),
            })
            .collect();
        by_time.entry(ts).or_default().push(TimeSeries {
            labels,
            samples: vec![Sample {
                timestamp: ts,
                value,
            }],
        });
    }
    for timeseries in by_time.into_values() {
        common::remote_write(&app, timeseries).await;
    }
    common::barrier(&app, EVALUATION_MS).await;
    app
}

/// `query` as a client asks for it at the evaluation time: each `NOW()`
/// written as that time's UTC datetime.
fn at_evaluation(query: &str) -> String {
    let datetime = chrono::DateTime::from_timestamp_millis(EVALUATION_MS)
        .unwrap()
        .format("'%Y-%m-%d %H:%M:%S'")
        .to_string();
    query.replace("NOW()", &datetime)
}

/// The data plane's answer to `query` on `/clickhouse/query` at the
/// evaluation time, answered from the plan: count per user (TabSeparated
/// rows `user\tcount`).
async fn per_user(app: &Router, query: &str) -> BTreeMap<String, f64> {
    let rows = answer_rows(app, query).await;
    let answer: BTreeMap<String, f64> = rows
        .iter()
        .map(|row| match row.as_slice() {
            [user, count] => (user.clone(), count.parse().unwrap()),
            _ => panic!("{query}: not `user\\tcount`: {rows:?}"),
        })
        .collect();
    // A user answered twice would collapse into one entry.
    assert_eq!(answer.len(), rows.len(), "{query}: {rows:?}");
    answer
}

type Keep = fn(&str, &str) -> bool;

/// Each filter's answer counts exactly the written rows it keeps, with all
/// filters planned in one workload: duplicate and 302-value lists, values
/// no row has, missing labels, a quoted `'` in a literal, `NOT IN`, lists
/// of numbers on the value column, and `IN` combined with `AND`, `OR`,
/// `<>` and a value predicate.
#[tokio::test(flavor = "multi_thread")]
async fn lists_in_the_query_keep_exactly_their_rows() {
    // 300 values no row has, around two that some have.
    let long: String = (0..300)
        .map(|i| format!("'none{i}', "))
        .chain(["'h1', 'h2'".to_string()])
        .collect();
    let filters: Vec<(String, Keep)> = vec![
        ("host IN ('h0', 'h2')".into(), |h, _| h == "h0" || h == "h2"),
        ("host IN ('h1', 'h1', 'h1')".into(), |h, _| h == "h1"),
        ("host IN ('none')".into(), |_, _| false),
        (format!("host IN ({long})"), |h, _| h == "h1" || h == "h2"),
        // A missing label reads as ''.
        ("host IN ('')".into(), |h, _| h.is_empty()),
        ("host IN ('h0', '')".into(), |h, _| {
            h == "h0" || h.is_empty()
        }),
        ("host NOT IN ('h0', 'h1')".into(), |h, _| {
            h != "h0" && h != "h1"
        }),
        ("host NOT IN ('')".into(), |h, _| !h.is_empty()),
        (format!("host NOT IN ({long})"), |h, _| {
            h != "h1" && h != "h2"
        }),
        // With other predicates, on the same and on another column.
        (
            "host IN ('h0', 'h1') AND user IN ('u1', 'u3')".into(),
            |h, u| (h == "h0" || h == "h1") && (u == "u1" || u == "u3"),
        ),
        (
            "host IN ('h0', 'h1', 'h2') AND host NOT IN ('h1')".into(),
            |h, _| h == "h0" || h == "h2",
        ),
        ("host IN ('h0', 'h1') AND user <> 'u0'".into(), |h, u| {
            (h == "h0" || h == "h1") && u != "u0"
        }),
        ("(host IN ('h0') OR user IN ('u3'))".into(), |h, u| {
            h == "h0" || u == "u3"
        }),
        ("host IN ('h0', 'h1') AND value > 1.0".into(), |h, u| {
            (h == "h0" || h == "h1") && value(h, u) > 1.0
        }),
        ("user IN ('u0', 'u3')".into(), |_, u| u == "u0" || u == "u3"),
        ("user NOT IN ('')".into(), |_, u| !u.is_empty()),
        (
            "(host NOT IN ('h0', 'h1') OR user IN ('u0'))".into(),
            |h, u| h != "h0" && h != "h1" || u == "u0",
        ),
        ("host IN ('a''b', 'h1')".into(), |h, _| {
            h == "a'b" || h == "h1"
        }),
        ("host NOT IN ('a''b')".into(), |h, _| h != "a'b"),
        // value = 10 * host index + user index: 1 is (h0, u1), 12 (h1, no
        // user), 53 (a'b, u3).
        ("value IN (1.0, 12.0)".into(), |h, u| {
            value(h, u) == 1.0 || value(h, u) == 12.0
        }),
        ("value IN (1, 12, 53)".into(), |h, u| {
            [1.0, 12.0, 53.0].contains(&value(h, u))
        }),
    ];
    assert_exactly_kept(&filters).await;
}

/// One filter planned alone: the single-query plan keeps exactly its
/// rows too.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_planned_alone_keeps_exactly_its_rows() {
    let filters: Vec<(String, Keep)> = vec![("host IN ('h0', 'h2', '')".into(), |h, _| {
        h == "h0" || h == "h2" || h.is_empty()
    })];
    assert_exactly_kept(&filters).await;
}

/// A row's value: 10 times its host's index plus its user's index.
fn value(host: &str, user: &str) -> f64 {
    let h = HOSTS.iter().position(|x| *x == host).unwrap();
    let u = USERS.iter().position(|x| *x == user).unwrap();
    (h * 10 + u) as f64
}

/// `user IN ('')` keeps exactly the rows without a `user` label, whose
/// group reads `''`: one row, with an empty `user` cell and its count.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_keeping_only_rows_without_the_label_keeps_its_column() {
    let filters: Vec<(String, Keep)> = vec![("user IN ('')".into(), |_, u| u.is_empty())];
    assert_exactly_kept(&filters).await;
}

/// The answer's columns are the query's `SELECT` list, in its order: not
/// sorted by name (`user, host`), with the aggregate first
/// (`COUNT(value), user`), and with a group-by column no answer row has a
/// value for (`user` under `user IN ('')`, empty on every row), all planned
/// in one workload.
#[tokio::test(flavor = "multi_thread")]
async fn columns_come_in_select_order() {
    let window = "time BETWEEN DATEADD(s, -100, NOW()) AND NOW()";
    // Each query, the rows it keeps, its group's label cells in `SELECT`
    // order, and where its count goes among them.
    type Group = fn(&str, &str) -> Vec<String>;
    let cases: Vec<(String, Keep, Group, usize)> = vec![
        (
            format!(
                "SELECT user, host, COUNT(value) FROM {TABLE} \
                 WHERE {window} GROUP BY user, host"
            ),
            |_, _| true,
            |host, user| vec![user.into(), host.into()],
            2,
        ),
        (
            format!("SELECT COUNT(value), user FROM {TABLE} WHERE {window} GROUP BY user"),
            |_, _| true,
            |_, user| vec![user.into()],
            0,
        ),
        (
            format!(
                "SELECT host, user, COUNT(value) FROM {TABLE} \
                 WHERE user IN ('') AND {window} GROUP BY host, user"
            ),
            |_, u| u.is_empty(),
            |host, user| vec![host.into(), user.into()],
            2,
        ),
    ];
    let queries: Vec<String> = cases.iter().map(|case| case.0.clone()).collect();
    let plan = planned(&queries);
    let app = data_plane(&plan).await;
    assert_eq!(plan.query_texts, queries);
    for (query, keep, group, count_at) in &cases {
        let mut counts: BTreeMap<Vec<String>, f64> = BTreeMap::new();
        for (host, user, ts, _) in rows() {
            if ts > EVALUATION_MS - 100_000 && ts <= EVALUATION_MS && keep(host, user) {
                *counts.entry(group(host, user)).or_insert(0.0) += 1.0;
            }
        }
        let mut expected: Vec<Vec<String>> = counts
            .into_iter()
            .map(|(mut cells, count)| {
                cells.insert(*count_at, count.to_string());
                cells
            })
            .collect();
        let mut served = answer_rows(&app, query).await;
        served.sort();
        expected.sort();
        assert_eq!(served, expected, "{query}");
    }
}

/// The data plane's answer to `query` on `/clickhouse/query` at the
/// evaluation time, answered from the plan: each TabSeparated row's cells.
async fn answer_rows(app: &Router, query: &str) -> Vec<Vec<String>> {
    let request = Request::post("/clickhouse/query")
        .body(Body::from(at_evaluation(query)))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let execution = response
        .headers()
        .get(EXECUTION_HEADER)
        .map(|value| value.to_str().unwrap().to_string());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert_eq!(status, StatusCode::OK, "{query}: {text}");
    assert_eq!(execution.as_deref(), Some("plan"), "{query}");
    text.lines()
        .map(|line| line.split('\t').map(str::to_string).collect())
        .collect()
}

/// An alias and an expression in the `SELECT` list answer under their
/// names' positions: `SELECT user AS u, COUNT(value) * 2 AS doubled`
/// answers each user, then twice its count.
#[tokio::test(flavor = "multi_thread")]
async fn an_alias_and_an_expression_answer_in_select_order() {
    let query = format!(
        "SELECT user AS u, COUNT(value) * 2 AS doubled FROM {TABLE} \
         WHERE time BETWEEN DATEADD(s, -100, NOW()) AND NOW() GROUP BY user"
    );
    let plan = planned(std::slice::from_ref(&query));
    let app = data_plane(&plan).await;
    let mut expected: Vec<Vec<String>> = exact(|_, _| true)
        .into_iter()
        .map(|(user, count)| vec![user, (2.0 * count).to_string()])
        .collect();
    let mut served = answer_rows(&app, &query).await;
    served.sort();
    expected.sort();
    assert_eq!(served, expected);
}

/// A query whose `SELECT` list has a column that is neither text nor its
/// one value (`SELECT user, COUNT(value), SUM(value)`: the `Float64` sum is
/// the value, the `Int64` count is neither) is not answered from the plan,
/// which would drop that column: under `--no-forward` it is refused with
/// why (with a ClickHouse server, forwarded to it).
#[tokio::test(flavor = "multi_thread")]
async fn a_column_the_answer_rows_do_not_carry_is_not_answered_from_the_plan() {
    let query = format!(
        "SELECT user, COUNT(value), SUM(value) FROM {TABLE} \
         WHERE time BETWEEN DATEADD(s, -100, NOW()) AND NOW() GROUP BY user"
    );
    let plan = planned(std::slice::from_ref(&query));
    let app = data_plane(&plan).await;
    let request = Request::post("/clickhouse/query")
        .body(Body::from(at_evaluation(&query)))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let execution = response
        .headers()
        .get(EXECUTION_HEADER)
        .map(|value| value.to_str().unwrap().to_string());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert_eq!(execution.as_deref(), Some("refused"), "{status}: {text}");
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{text}");
    assert!(text.contains("neither text nor the value column"), "{text}");
}

/// Plans one query per filter ([`query`]) together, answers each, and
/// fails listing every filter whose answer is not [`exact`].
async fn assert_exactly_kept(filters: &[(String, Keep)]) {
    let queries: Vec<String> = filters.iter().map(|(filter, _)| query(filter)).collect();
    let plan = planned(&queries);
    let app = data_plane(&plan).await;
    let mut mismatches = Vec::new();
    assert_eq!(plan.query_texts, queries);
    for ((filter, keep), query) in filters.iter().zip(&plan.query_texts) {
        let (served, expected) = (per_user(&app, query).await, exact(keep));
        if served != expected {
            mismatches.push(format!(
                "{filter}:\n  served   {served:?}\n  expected {expected:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
