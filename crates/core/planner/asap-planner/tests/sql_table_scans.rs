//! A runtime plans a SQL workload over a table with `plan_installable` and
//! runs it with the Planner's executor, binding the table in a data store:
//! the plan compiles with the table's scans (`check_plan_compiles` sees them),
//! `now()` is the evaluation time, `COUNT(DISTINCT)` over an `Int64` id
//! column answers with the type the Planner gives it, from a distinct-count
//! sketch or exactly. A plan that keeps tumbling windows at ingestion time runs as a
//! runtime runs it: each tumbling window built in an ingestion run over its window from
//! the table bound at the plan's `Scan`, the queries answered from the tumbling windows.

use asap_types::ir::properties::ExecutionTiming;
use std::collections::BTreeMap;
use std::sync::Arc;

use asap_executor::physical_planner::compile;
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::sources::InMemoryDataStore;
use asap_executor::values::{Batch, Value};
use asap_planner::{
    plan_installable, AbsoluteWindow, DeploymentCapabilities, FrontendInput, IngestionRefresh,
    InstallablePlan, MaterializedViewRefresh, PlanningModels, PlanningWorkload, SqlCatalog,
    UserInput, ViewRetention,
};

use asap_types::ir::operator::Source;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{ASAPOp, NonASAPOp};
use asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload;
use futures::{executor::block_on, TryStreamExt};

const MINUTE_MS: i64 = 60_000;
/// The evaluation time of every run.
const EVALUATION_MS: i64 = 1_800_000_000_000;

/// `http(ts, service, user_id: Int64, latency)`.
fn http_schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("service", DataType::Utf8, false),
            Field::plain("user_id", DataType::Int64, false),
            Field::plain("latency", DataType::Float64, false),
        ],
        0,
        vec![],
    )
}

/// Repeating SQL `queries`, each every `interval_ms` with `accuracy`, over
/// `http` ingesting 100 rows per second, whose 3 services and 100,000 rows
/// held are declared.
fn workload(queries: &[&str], accuracy: &str, interval_ms: u64) -> PlanningWorkload {
    let entries: Vec<String> = queries
        .iter()
        .map(|query| {
            format!(
                r#"{{"query": {query:?}, "demand": {{"fixed_interval_at": {{"interval": {interval_ms}, "evaluation_phase": 0}}}},
                "requirements": {{"accuracy": {accuracy}}},
                "predictability": {{"predictable": {{"known_at": null}}}}}}"#
            )
        })
        .collect();
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": {{"sql": "datafusion_sql"}},
              "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 100.0}}}},
              "sources": {{"http": {{"distinct_values_per_label": {{"service": 3}},
                  "rows_held": 100000}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap()
}

/// Relative error 0.05 per value with failure probability 0.05: a
/// distinct-count sketch qualifies.
const APPROXIMATE: &str = r#"{"accuracy_metric": "relative", "max_error": 0.05,
    "failure_probability": 0.05, "accuracy_scope": "per_value"}"#;

/// No approximation.
const EXACT: &str = r#"{"max_error": 0.0, "failure_probability": 0.0}"#;

/// [`plan_all`] for a deployment that keeps no raw data: every window is
/// read by state maintained at ingestion time.
async fn plan_without_raw_data(queries: &[&str], accuracy: &str) -> InstallablePlan {
    plan_without_raw_data_every(queries, accuracy, MINUTE_MS as u64).await
}

/// [`plan_without_raw_data`] with each query every `interval_ms`.
async fn plan_without_raw_data_every(
    queries: &[&str],
    accuracy: &str,
    interval_ms: u64,
) -> InstallablePlan {
    let deployment = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    plan_for(queries, accuracy, interval_ms, &deployment).await
}

async fn plan_for(
    queries: &[&str],
    accuracy: &str,
    interval_ms: u64,
    deployment: &DeploymentCapabilities,
) -> InstallablePlan {
    let catalog = SqlCatalog::new().with_table("http", http_schema());
    let workload = workload(queries, accuracy, interval_ms);
    plan_installable(UserInput::new(
        &workload,
        FrontendInput::Sql { catalog: &catalog },
        PlanningModels::builtin().with_deployment_capabilities(deployment),
    ))
    .await
    .expect("plan_installable plans a SQL workload over a table")
    .0
}

/// Rows over the 20 minutes before the evaluation: one per second, service
/// `s{i % 3}`, user `i % 50` before the last 5 minutes and `1000 + i % 7`
/// within them (from 5 minutes before the evaluation on).
fn rows() -> Vec<Vec<Value>> {
    rows_with_recent_users(|i| 1000 + i % 7)
}

/// [`rows`] with user `recent_user(i)` at row `i` within the last 5
/// minutes.
fn rows_with_recent_users(recent_user: impl Fn(i64) -> i64) -> Vec<Vec<Value>> {
    (0..20 * 60)
        .map(|i: i64| {
            let ts = EVALUATION_MS - 20 * MINUTE_MS + (i + 1) * 1000;
            let recent = ts >= EVALUATION_MS - 5 * MINUTE_MS;
            vec![
                Value::Timestamp(ts),
                Value::Utf8(format!("s{}", i % 3).into()),
                Value::Int64(if recent { recent_user(i) } else { i % 50 }),
                Value::Float64(i as f64),
            ]
        })
        .collect()
}

/// The answer rows by their first column, each value as it prints (its
/// type and value).
fn by_key(rows: Vec<Vec<Value>>) -> BTreeMap<String, String> {
    rows.into_iter()
        .map(|row| match &row[0] {
            Value::Utf8(key) => (key.to_string(), shown(&row[1])),
            other => panic!("key {other:?}"),
        })
        .collect()
}

/// A value as its type and number.
fn shown(value: &Value) -> String {
    match value {
        Value::Int64(n) => format!("Int64({n})"),
        Value::Float64(x) => format!("Float64({x})"),
        Value::Null => "NULL".to_string(),
        other => format!("{other:?}"),
    }
}

const DISTINCT_USERS_LAST_5_MINUTES: &str = "SELECT service, COUNT(DISTINCT user_id) AS value \
     FROM http WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";

/// The distinct count of each service's users in the last 5 minutes: 7
/// ids per service (`1000 + i % 7` over every third `i`), none of the
/// older 50.
fn expected_distinct_users() -> BTreeMap<String, String> {
    (0..3)
        .map(|s| (format!("s{s}"), shown(&Value::Int64(7))))
        .collect()
}

/// Runs `ids` of `dag` in `scope` with each of `inputs` (a state and the
/// span of data it summarizes) stored for the node its key names and
/// `table` bound as `http`: the batches of each id's output.
/// One stored state of a view and the `(start, end]` of the data it holds.
type WindowState = (Batch, (i64, i64));

fn run_bound(
    dag: &asap_types::plan::physical_asap_dag::PhysicalASAPDAG,
    inputs: BTreeMap<u64, Vec<WindowState>>,
    table: &Batch,
    ids: &[u64],
    scope: Scope,
) -> Vec<Vec<Batch>> {
    // The plan's views whose states are bound; each one's schema is its DAG
    // node's.
    let views: Vec<_> = dag
        .materialized_views()
        .unwrap()
        .into_iter()
        .filter(|view| inputs.contains_key(&(view.node_id as u64)))
        .collect();
    assert_eq!(views.len(), inputs.len());
    // The executor's plan for `ids`, reading the bound views.
    let compiled = compile(dag, &views, ids).expect("the executor compiles the plan");
    // The table and each bound view's states in an in-memory store.
    let mut store = InMemoryDataStore::default()
        .with_raw_data(
            Source::Table {
                table_ref: "http".into(),
            },
            table.schema().clone(),
            vec![table.clone()],
        )
        .unwrap();
    for view in &views {
        for (batch, span) in &inputs[&(view.node_id as u64)] {
            store
                .append_materialized_view(view, *span, vec![batch.clone()])
                .unwrap();
        }
    }
    let instance = compiled.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(scope, Limits::default()).unwrap();
    let outputs = match context.scope {
        Scope::Ingestion { .. } => block_on(
            instance
                .execute_ingestion(compiled.roots(), context)
                .unwrap(),
        )
        .unwrap(),
        Scope::Query { .. } => instance
            .execute(compiled.roots(), context)
            .unwrap()
            .into_iter()
            .map(|output| block_on(output.try_collect::<Vec<_>>()).unwrap())
            .collect(),
    };
    outputs
        .into_iter()
        .map(|batches| batches.iter().map(|batch| (**batch).clone()).collect())
        .collect()
}

/// The data plane of `plan` at [`EVALUATION_MS`] over the table rows
/// [`rows`], as a runtime runs it: every materialized view refreshed once,
/// in the plan's order, from the table bound at its `Scan`s and the views
/// it reads, in an ingestion run over its data's span (or the query run,
/// for one refreshed there); then every query answered from the views it
/// reaches. The answer rows of each query.
fn run_data_plane(plan: &InstallablePlan) -> Vec<Vec<Vec<Value>>> {
    run_data_plane_over(plan, rows())
}

/// [`run_data_plane`] over the table rows `rows`.
fn run_data_plane_over(plan: &InstallablePlan, rows: Vec<Vec<Value>>) -> Vec<Vec<Vec<Value>>> {
    run_data_plane_at(plan, rows, EVALUATION_MS)
}

/// [`run_data_plane_over`] with the query run at `evaluation_ms`: a view
/// refreshed once ([`IngestionRefresh::Once`]) is built from its window's
/// rows whatever the evaluation time, every other view from the windows
/// ending at [`EVALUATION_MS`].
fn run_data_plane_at(
    plan: &InstallablePlan,
    rows: Vec<Vec<Value>>,
    evaluation_ms: i64,
) -> Vec<Vec<Vec<Value>>> {
    let dag = &plan.dag;
    let views = plan.materialized_views().unwrap();
    // The table's rows in the schema the plan's scans read.
    let schema = dag
        .nodes
        .iter()
        .find_map(|node| match &node.payload {
            PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan { schema, .. }) => {
                Some(Arc::new(schema.clone()))
            }
            _ => None,
        })
        .expect("the plan scans the table");
    let table = Batch::try_new(schema, rows).unwrap();
    // Each view's states, by node id, each with its data's span: a chain's
    // one per tumbling window its retention keeps, newest last.
    let mut built: BTreeMap<u64, Vec<WindowState>> = BTreeMap::new();
    for view in &views {
        // A chain, or a wider level merged from a narrower one.
        let width_ms = dag
            .nodes
            .iter()
            .find(|n| n.id == view.node_id)
            .unwrap()
            .payload
            .chain_tumbling_window_width_ms()
            .map(|width_ms| width_ms as i64);
        let spans: Vec<(i64, i64)> = match width_ms {
            Some(width_ms) => {
                let windows = (chain_retention_ms(view) as i64 / width_ms).max(1);
                (0..windows)
                    .rev()
                    .map(|k| {
                        let end = EVALUATION_MS - k * width_ms;
                        (end - width_ms, end)
                    })
                    .collect()
            }
            None => vec![match dag.ingestion_refresh(view.node_id) {
                IngestionRefresh::Once(window) => Some((window.start_ms, window.end_ms)),
                IngestionRefresh::Periodic(refresh) => Some(
                    asap_planner::TimeWindow {
                        ends_before_evaluation_ms: refresh.phase_ms,
                        length_ms: refresh.width_ms,
                    }
                    .bounds_ms(EVALUATION_MS),
                ),
                IngestionRefresh::NoWindow => None,
            }
            .into_iter()
            .chain(
                view.inputs
                    .materialized_views
                    .iter()
                    .flat_map(|id| built[&(*id as u64)].iter().map(|(_, span)| *span)),
            )
            .reduce(|(a, b), (c, d)| (a.min(c), b.max(d)))
            .expect("a materialized view reads something")],
        };
        let mut states = Vec::new();
        for span in spans {
            let mut sources = BTreeMap::new();
            for id in &view.inputs.materialized_views {
                sources.insert(*id as u64, built[&(*id as u64)].clone());
            }
            let scope = match view.refresh() {
                MaterializedViewRefresh::AtIngestion => Scope::Ingestion {
                    window_start_ms: span.0,
                    window_end_ms: span.1,
                },
                MaterializedViewRefresh::OnFirstRead => Scope::Query {
                    evaluation_time_ms: EVALUATION_MS,
                },
            };
            let batches = run_bound(dag, sources, &table, &[view.node_id as u64], scope).remove(0);
            let state_rows = batches.iter().flat_map(|b| b.to_rows()).collect();
            states.push((
                Batch::try_new(batches[0].schema().clone(), state_rows).unwrap(),
                span,
            ));
        }
        built.insert(view.node_id as u64, states);
    }
    // The query run reads the views it reaches without passing another
    // one, and the windows it reads at query time.
    let roots: Vec<u64> = plan.dag.roots.iter().map(|&root| root as u64).collect();
    let mut inputs = BTreeMap::new();
    let mut pending = roots.clone();
    let mut seen = std::collections::BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        match built.get(&id) {
            Some(built) => {
                inputs.insert(id, built.clone());
            }
            None => pending.extend(
                dag.edges
                    .iter()
                    .filter(|edge| edge.consumer as u64 == id)
                    .map(|edge| edge.producer as u64),
            ),
        }
    }
    let query = Scope::Query {
        evaluation_time_ms: evaluation_ms,
    };
    run_bound(dag, inputs, &table, &roots, query)
        .iter()
        .map(|batches| batches.iter().flat_map(|b| b.to_rows()).collect())
        .collect()
}

/// A 5 and a 15 minute distinct count materialized in tumbling windows at ingestion
/// time (the deployment keeps no raw data): each tumbling window is built in an ingestion run from the table rows of its
/// window, and both queries answer exactly from the tumbling windows (the sketch is
/// exact below its capacity), as the query-time reference does.
#[tokio::test]
async fn ingestion_time_tumbling_windows_built_from_table_rows_answer_exactly() {
    let fifteen = DISTINCT_USERS_LAST_5_MINUTES.replace("5 minutes", "15 minutes");
    let plan = plan_without_raw_data(&[DISTINCT_USERS_LAST_5_MINUTES, &fifteen], APPROXIMATE).await;
    let views = plan.materialized_views().unwrap();
    assert!(
        views
            .iter()
            .any(|v| v.refresh() == MaterializedViewRefresh::AtIngestion
                && v.inputs.materialized_views.is_empty()),
        "tumbling windows built at ingestion time from table rows: {:?}",
        views
    );
    let answers = run_data_plane(&plan);
    assert_eq!(by_key(answers[0].clone()), expected_distinct_users());
    let expected: BTreeMap<String, String> = (0..3)
        .map(|s| (format!("s{s}"), shown(&Value::Int64(57))))
        .collect();
    assert_eq!(by_key(answers[1].clone()), expected);
}

/// The 2 services with the most distinct users in the last 5 minutes
/// (`ORDER BY value DESC LIMIT 2` over a distinct count), for a deployment
/// that keeps no raw data: the per-service distinct counts are read from
/// sketches kept at ingestion time, and the top 2 are ranked by them. Each
/// returned value is an estimate within the target (here exact: the sketch
/// is exact below its capacity). Service `s{k}` has `2 + 3k` users in the
/// last 5 minutes (`1000 + (i / 3) % (2 + 3k)` over its 100 rows there),
/// so the answer is `s2` (8) then `s1` (5).
#[tokio::test]
async fn a_distinct_count_top_k_is_ranked_from_sketches_without_raw_data() {
    let top_two = format!("{DISTINCT_USERS_LAST_5_MINUTES} ORDER BY value DESC LIMIT 2");
    let plan = plan_without_raw_data(&[&top_two], APPROXIMATE).await;
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw data at query time"
    );
    let rows = rows_with_recent_users(|i| 1000 + (i / 3) % (2 + 3 * (i % 3)));
    let answer: Vec<(String, String)> = run_data_plane_over(&plan, rows)
        .remove(0)
        .into_iter()
        .map(|row| match &row[0] {
            Value::Utf8(service) => (service.to_string(), shown(&row[1])),
            other => panic!("key {other:?}"),
        })
        .collect();
    assert_eq!(
        answer,
        [("s2", 8), ("s1", 5)]
            .map(|(service, users)| (service.to_string(), shown(&Value::Int64(users))))
    );
}

/// Exact row counts over 5 and 15 minutes from ingestion-time state: each
/// window's table rows are read once, 100 and 300 per service. Without
/// `exact_bounds`, `ts >= now() - INTERVAL '5 minutes'` is read as `(T -
/// 5 min, T]`, the window any 5-minute view serves: the row exactly at `T -
/// 5 min` (service `s2`'s) is left out: boundary rows are not covered by
/// the accuracy target.
#[tokio::test]
async fn ingestion_time_row_counts_read_each_table_row_once() {
    let five = "SELECT service, COUNT(*) AS value FROM http \
                WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";
    let fifteen = five.replace("5 minutes", "15 minutes");
    let plan = plan_without_raw_data(&[five, &fifteen], EXACT).await;
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw data at query time"
    );
    let answers = run_data_plane(&plan);
    for (query, rows_per_service) in [(0, 100), (1, 300)] {
        let expected: BTreeMap<String, String> = (0..3)
            .map(|s| (format!("s{s}"), shown(&Value::Int64(rows_per_service))))
            .collect();
        assert_eq!(by_key(answers[query].clone()), expected, "query {query}");
    }
}

/// A 5-minute distinct count every 5 minutes (window equal to interval,
/// the W-RollupHeavy query that had no plan) and an exact 5-minute row
/// count every 5 minutes, for a deployment that keeps no raw data: each is
/// one tumbling window built at ingestion time from the table rows, read
/// no raw data at query time, and answers exactly.
#[tokio::test]
async fn a_window_equal_to_its_interval_is_built_at_ingestion_time_from_table_rows() {
    let five_minutes_ms = 5 * MINUTE_MS as u64;
    let plan = plan_without_raw_data_every(
        &[DISTINCT_USERS_LAST_5_MINUTES],
        APPROXIMATE,
        five_minutes_ms,
    )
    .await;
    let views = plan.materialized_views().unwrap();
    assert!(
        views
            .iter()
            .any(|v| v.refresh() == MaterializedViewRefresh::AtIngestion
                && v.inputs.materialized_views.is_empty()),
        "built at ingestion time from table rows: {:?}",
        views
    );
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw data at query time"
    );
    assert_eq!(
        by_key(run_data_plane(&plan).remove(0)),
        expected_distinct_users()
    );

    let row_count = "SELECT service, COUNT(*) AS value FROM http \
                     WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";
    let plan = plan_without_raw_data_every(&[row_count], EXACT, five_minutes_ms).await;
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw data at query time"
    );
    let expected: BTreeMap<String, String> = (0..3)
        .map(|s| (format!("s{s}"), shown(&Value::Int64(100))))
        .collect();
    assert_eq!(by_key(run_data_plane(&plan).remove(0)), expected);
}

/// A filtered row count and a filtered sum over the last 5 minutes, for a
/// deployment that keeps no raw data: each `FILTER (WHERE latency >= 1000)`
/// state is built at ingestion from the table rows, which carry the
/// `latency` column the filter reads, and answers the exact values. Of
/// [`rows`], latency `i` at row `i`, the last 5 minutes have latencies
/// 1000..=1199 at or over 1000: per service `s{i % 3}`, counts 66, 67, 67
/// and sums 66 * (1002 + 1197) / 2 = 72,567, 67 * (1000 + 1198) / 2 =
/// 73,633 and 67 * (1001 + 1199) / 2 = 73,700.
#[tokio::test]
async fn filtered_aggregates_are_built_at_ingestion_time_from_table_rows() {
    let count = "SELECT service, COUNT(*) FILTER (WHERE latency >= 1000) AS value FROM http \
                 WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";
    let sum = "SELECT service, SUM(latency) FILTER (WHERE latency >= 1000) AS value FROM http \
               WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";
    let plan = plan_without_raw_data(&[count, sum], EXACT).await;
    assert!(
        plan.dag.nodes.iter().any(|node| {
            let filtered = matches!(
                &node.payload,
                PhysicalASAPOperatorPayload::ASAP(
                    ASAPOp::SummaryAgg {
                        filter: Some(_),
                        ..
                    } | ASAPOp::SummaryTumblingWindowChain {
                        filter: Some(_),
                        ..
                    }
                )
            );
            filtered && node.output_state.timing == ExecutionTiming::IngestionTime
        }),
        "a filtered build runs at ingestion time"
    );
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw data at query time"
    );
    let answers = run_data_plane(&plan);
    let expected = |values: [Value; 3]| -> BTreeMap<String, String> {
        ["s0", "s1", "s2"]
            .into_iter()
            .zip(&values)
            .map(|(service, value)| (service.to_string(), shown(value)))
            .collect()
    };
    assert_eq!(
        by_key(answers[0].clone()),
        expected([Value::Int64(66), Value::Int64(67), Value::Int64(67)])
    );
    assert_eq!(
        by_key(answers[1].clone()),
        expected([
            Value::Float64(72_567.0),
            Value::Float64(73_633.0),
            Value::Float64(73_700.0)
        ])
    );
}

/// A global SQL aggregate has one row even over no input row, as SQL
/// requires: over the last 5 minutes with `WHERE false`, `COUNT(*)` is 0
/// and `SUM`, `STDDEV_POP` and `VAR_SAMP` are NULL. Over the last 5 minutes of [`rows`] (`latency` =
/// 900, 901, …, 1199) they are 300 and 314,850.
#[tokio::test]
async fn a_global_sql_aggregate_over_no_row_answers_one_row() {
    let last_5_minutes = "FROM http WHERE ts >= now() - INTERVAL '5 minutes'";
    let queries = [
        format!("SELECT count(*) {last_5_minutes} AND false"),
        format!("SELECT sum(latency) {last_5_minutes} AND false"),
        format!("SELECT stddev_pop(latency) {last_5_minutes} AND false"),
        format!("SELECT var_samp(latency) {last_5_minutes} AND false"),
        format!("SELECT count(*) {last_5_minutes}"),
        format!("SELECT sum(latency) {last_5_minutes}"),
    ];
    let queries = queries.each_ref().map(String::as_str);
    let plan = plan_for(
        &queries,
        EXACT,
        MINUTE_MS as u64,
        &DeploymentCapabilities::default(),
    )
    .await;
    let answers: Vec<Vec<Vec<String>>> = run_data_plane(&plan)
        .into_iter()
        .map(|rows| {
            rows.into_iter()
                .map(|row| row.iter().map(shown).collect())
                .collect()
        })
        .collect();
    assert_eq!(
        answers,
        [
            "Int64(0)",
            "NULL",
            "NULL",
            "NULL",
            "Int64(300)",
            "Float64(314850)",
        ]
        .map(|value| vec![vec![value.to_string()]])
    );
}

/// SUM, MIN and MAX of an Int64 column (`user_id`) kept as exact states at
/// ingestion time (no raw data) answer each service's last 5 minutes with
/// the type the Planner gives them (Int64, as SQL types an integer sum),
/// computed from [`rows`].
#[tokio::test]
async fn exact_aggregates_of_an_int64_column_are_built_at_ingestion_time() {
    let last_5_minutes = "FROM http WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";
    let queries = ["sum", "min", "max"]
        .map(|f| format!("SELECT service, {f}(user_id) AS value {last_5_minutes}"));
    let plan = plan_without_raw_data(&queries.each_ref().map(String::as_str), EXACT).await;
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw data at query time"
    );
    let answers = run_data_plane(&plan);
    // Each service's user ids in the last 5 minutes.
    let mut ids: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for row in rows() {
        let (Value::Timestamp(ts), Value::Utf8(service), Value::Int64(id)) =
            (&row[0], &row[1], &row[2])
        else {
            unreachable!()
        };
        // The window `(T - 5 min, T]`, as the other tests here count it
        // (`COUNT(*)` over the last 5 minutes is 300).
        if *ts > EVALUATION_MS - 5 * MINUTE_MS {
            ids.entry(service.to_string()).or_default().push(*id);
        }
    }
    let expected = |f: fn(&[i64]) -> i64| -> BTreeMap<String, String> {
        ids.iter()
            .map(|(service, ids)| (service.clone(), shown(&Value::Int64(f(ids)))))
            .collect()
    };
    assert_eq!(by_key(answers[0].clone()), expected(|ids| ids.iter().sum()));
    assert_eq!(
        by_key(answers[1].clone()),
        expected(|ids| *ids.iter().min().unwrap())
    );
    assert_eq!(
        by_key(answers[2].clone()),
        expected(|ids| *ids.iter().max().unwrap())
    );
}

/// `approx_distinct(service)` over the whole table every minute: the
/// distinct count reads every row ever ingested, outside a window, so no
/// result computed from the rows is kept across evaluations: the count is
/// answered at query time from the raw rows held, with no view. A
/// deployment that keeps no raw data gets no plan, and planning says why
/// up front.
#[tokio::test]
async fn a_distinct_count_over_the_whole_table_is_answered_from_the_raw_rows_held() {
    let query = "SELECT approx_distinct(service) FROM http";
    let accuracy = r#"{"max_error": 0.05, "failure_probability": 0.3}"#;
    let by_default = plan_for(
        &[query],
        accuracy,
        MINUTE_MS as u64,
        &DeploymentCapabilities::default(),
    )
    .await;
    assert!(by_default.materialized_views().unwrap().is_empty());
    let catalog = SqlCatalog::new().with_table("http", http_schema());
    let workload = workload(&[query], accuracy, MINUTE_MS as u64);
    let without_raw_data = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let refused = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Sql { catalog: &catalog },
        PlanningModels::builtin().with_deployment_capabilities(&without_raw_data),
    ))
    .await
    .expect_err("no plan without raw data");
    assert!(
        refused.to_string().contains("raw_data_not_retained"),
        "{refused}"
    );
}

/// Whether a row's time (the first argument) lies in a range between two
/// bounds (the others), as a query's `WHERE` states it.
type InRange = fn(i64, i64, i64) -> bool;

/// A SUM per service over a fixed range of [`rows`] between `T - 10 min`
/// and `T - 5 min`, with `T` the evaluation time, written with literal
/// bounds: the plan reads the raw rows of exactly the range SQL selects, at
/// an evaluation time after it, with each bound's openness kept (rows lie
/// on both bounds). `BETWEEN` includes both ends, as SQL and ClickHouse do:
/// service `s2` sums to 75,649, the row stamped `T - 10 min` (latency 599)
/// included.
#[tokio::test]
async fn a_fixed_range_with_literal_bounds_reads_the_rows_of_that_range() {
    // T - 10 min and T - 5 min, with T = EVALUATION_MS = 2027-01-15 08:00:00 UTC.
    let (start, end) = ("2027-01-15 07:50:00", "2027-01-15 07:55:00");
    let (start_ms, end_ms) = (
        EVALUATION_MS - 10 * MINUTE_MS,
        EVALUATION_MS - 5 * MINUTE_MS,
    );
    // Each query, with whether a row's time lies in the range it states.
    let queries: [(String, InRange); 5] = [
        (
            format!("WHERE ts BETWEEN '{start}' AND '{end}'"),
            |ts, start, end| start <= ts && ts <= end,
        ),
        (
            format!("WHERE ts > TIMESTAMP '{start}' AND ts < TIMESTAMP '{end}'"),
            |ts, start, end| start < ts && ts < end,
        ),
        (
            format!("WHERE ts >= '{start}' AND '{end}' >= ts"),
            |ts, start, end| start <= ts && ts <= end,
        ),
        (
            format!("WHERE ts >= '{start}' AND ts < '{end}'"),
            |ts, start, end| start <= ts && ts < end,
        ),
        (
            format!("WHERE ts > '{start}' AND ts <= '{end}'"),
            |ts, start, end| start < ts && ts <= end,
        ),
    ];
    let texts = queries.each_ref().map(|(bounds, _)| {
        format!("SELECT service, SUM(latency) AS value FROM http {bounds} GROUP BY service")
    });
    let plan = plan_for(
        &texts.each_ref().map(String::as_str),
        EXACT,
        MINUTE_MS as u64,
        &DeploymentCapabilities::default(),
    )
    .await;
    let answers: Vec<BTreeMap<String, String>> =
        run_data_plane(&plan).into_iter().map(by_key).collect();
    for (((_, in_range), text), answer) in queries.iter().zip(&texts).zip(&answers) {
        let mut sums: BTreeMap<String, f64> = BTreeMap::new();
        for row in rows() {
            let (Value::Timestamp(ts), Value::Utf8(service), Value::Float64(latency)) =
                (&row[0], &row[1], &row[3])
            else {
                unreachable!()
            };
            if in_range(*ts, start_ms, end_ms) {
                *sums.entry(service.to_string()).or_default() += latency;
            }
        }
        let expected: BTreeMap<String, String> = sums
            .into_iter()
            .map(|(service, sum)| (service, shown(&Value::Float64(sum))))
            .collect();
        assert_eq!(answer, &expected, "{text}");
    }
    assert_eq!(answers[0]["s2"], shown(&Value::Float64(75_649.0)));
}

/// A SUM per service over the fixed range `(T - 10 min, T - 5 min]` on a
/// deployment that keeps no raw data, the query evaluated every minute: no
/// window relative to the evaluation time holds the range, so it is one
/// state built once. The plan keeps no raw data; its one view is refreshed
/// at ingestion time, in one ingestion run over exactly the range
/// (`IngestionRefresh::Once`), and kept until the plan is removed. Built
/// from [`rows`], it answers at `T` and an hour later what the raw-scan
/// plan answers.
#[tokio::test]
async fn a_fixed_range_is_built_once_and_answered_without_raw_data() {
    let query = "SELECT service, SUM(latency) AS value FROM http \
                 WHERE ts > TIMESTAMP '2027-01-15 07:50:00' \
                 AND ts <= TIMESTAMP '2027-01-15 07:55:00' GROUP BY service";
    let plan = plan_without_raw_data(&[query], EXACT).await;
    assert!(plan.raw_data_retention().unwrap().is_empty(), "no raw data");
    let range = AbsoluteWindow {
        start_ms: EVALUATION_MS - 10 * MINUTE_MS,
        end_ms: EVALUATION_MS - 5 * MINUTE_MS,
    };
    let groups = plan.ingestion_refresh_groups().unwrap();
    assert_eq!(
        groups.iter().map(|group| group.refresh).collect::<Vec<_>>(),
        [IngestionRefresh::Once(range)]
    );
    for view in &groups[0].views {
        assert_eq!(view.retention(), ViewRetention::UntilPlanRemoved);
    }
    let raw_scan = plan_for(
        &[query],
        EXACT,
        MINUTE_MS as u64,
        &DeploymentCapabilities::default(),
    )
    .await;
    let expected = by_key(run_data_plane(&raw_scan).remove(0));
    for evaluation_ms in [EVALUATION_MS, EVALUATION_MS + 60 * MINUTE_MS] {
        let answer = run_data_plane_at(&plan, rows(), evaluation_ms).remove(0);
        assert_eq!(by_key(answer), expected, "at {evaluation_ms}");
    }
    // Before its one ingestion run the view holds no state: the query run
    // finds none for the range and fails (a runtime answers not ready).
    let views = plan.materialized_views().unwrap();
    let roots: Vec<u64> = plan.dag.roots.iter().map(|&root| root as u64).collect();
    let compiled = compile(&plan.dag, &views, &roots).unwrap();
    let schema = Arc::new(http_schema());
    let table = Batch::try_new(schema.clone(), rows()).unwrap();
    let store = InMemoryDataStore::default()
        .with_raw_data(
            Source::Table {
                table_ref: "http".into(),
            },
            schema,
            vec![table],
        )
        .unwrap();
    let instance = compiled.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: EVALUATION_MS,
        },
        Limits::default(),
    )
    .unwrap();
    let before = instance
        .execute(compiled.roots(), context)
        .map(|outputs| {
            outputs
                .into_iter()
                .map(|output| block_on(output.try_collect::<Vec<_>>()))
                .collect::<Result<Vec<_>, _>>()
        })
        .and_then(|outputs| outputs);
    let Err(error) = before else {
        panic!("no state before the view is built");
    };
    assert!(error.to_string().contains("has no rows"), "{error}");
}

/// A tumbling-window chain view's retention: how far back from the newest
/// evaluation its windows are kept (a chain is never refreshed once).
fn chain_retention_ms(view: &asap_planner::MaterializedView) -> u64 {
    match view.retention() {
        asap_planner::ViewRetention::BackFromNewestEvaluationMs(ms) => ms,
        asap_planner::ViewRetention::UntilPlanRemoved => {
            panic!("a chain is refreshed periodically")
        }
    }
}

/// [`workload`] with each query's `exact_bounds` (the second of each pair),
/// every query exact and every minute.
fn workload_with_bounds(queries: &[(&str, bool)]) -> PlanningWorkload {
    let mut workload = workload(
        &queries.iter().map(|(query, _)| *query).collect::<Vec<_>>(),
        EXACT,
        MINUTE_MS as u64,
    );
    for (entry, (_, exact_bounds)) in workload
        .query_workload
        .repeating_queries
        .iter_mut()
        .flatten()
        .zip(queries)
    {
        entry.requirements.exact_bounds = *exact_bounds;
    }
    workload
}

/// Each `exact_bounds` form of a 5-minute trailing window over [`rows`],
/// which has rows exactly at `T - 5 min` (service `s2`'s) and at `T`
/// (`s2`'s): with raw data kept, every form answers the exact count of the
/// rows SQL selects. A closed start (`[T - 5 min, …`, `5 min + 1 ms` wide)
/// or an open end (`…, T)`, a 1 ms shift) does not line up with the views,
/// so it reads raw rows and, on a deployment that keeps none, has no plan
/// (planning says why). `(T - 5 min, T]` is served from views either way.
#[tokio::test]
async fn exact_bounds_forms_answer_the_rows_sql_selects_from_raw_rows() {
    let catalog = SqlCatalog::new().with_table("http", http_schema());
    let without_raw_data = DeploymentCapabilities {
        raw_data_retained: false,
        ..DeploymentCapabilities::default()
    };
    let (start, end) = (EVALUATION_MS - 5 * MINUTE_MS, EVALUATION_MS);
    // (bounds, whether a row's time is in them, served from raw rows only)
    let forms: [(&str, InRange, bool); 4] = [
        (
            "ts >= now() - INTERVAL '5 minutes'",
            |ts, start, end| start <= ts && ts <= end,
            true,
        ),
        (
            "ts >= now() - INTERVAL '5 minutes' AND ts < now()",
            |ts, start, end| start <= ts && ts < end,
            true,
        ),
        (
            "ts > now() - INTERVAL '5 minutes' AND ts < now()",
            |ts, start, end| start < ts && ts < end,
            true,
        ),
        (
            "ts > now() - INTERVAL '5 minutes'",
            |ts, start, end| start < ts && ts <= end,
            false,
        ),
    ];
    for (bounds, in_range, raw_only) in forms {
        let query =
            format!("SELECT service, COUNT(*) AS value FROM http WHERE {bounds} GROUP BY service");
        let workload = workload_with_bounds(&[(&query, true)]);
        let (plan, report) = plan_installable(UserInput::new(
            &workload,
            FrontendInput::Sql { catalog: &catalog },
            PlanningModels::builtin(),
        ))
        .await
        .unwrap_or_else(|e| panic!("{bounds}: a deployment that keeps raw data plans it: {e}"));
        assert!(report.accuracy_notes.is_empty(), "{bounds}: no note");
        let mut exact: BTreeMap<String, i64> = BTreeMap::new();
        for row in rows() {
            let (Value::Timestamp(ts), Value::Utf8(service)) = (&row[0], &row[1]) else {
                unreachable!()
            };
            if in_range(*ts, start, end) {
                *exact.entry(service.to_string()).or_default() += 1;
            }
        }
        let exact: BTreeMap<String, String> = exact
            .into_iter()
            .map(|(service, count)| (service, shown(&Value::Int64(count))))
            .collect();
        assert_eq!(by_key(run_data_plane(&plan)[0].clone()), exact, "{bounds}");

        let without_raw = plan_installable(UserInput::new(
            &workload,
            FrontendInput::Sql { catalog: &catalog },
            PlanningModels::builtin().with_deployment_capabilities(&without_raw_data),
        ))
        .await;
        match (raw_only, without_raw) {
            (true, Err(refused)) => assert!(
                refused.to_string().contains("raw_data_not_retained"),
                "{bounds}: {refused}"
            ),
            (false, Ok((plan, _))) => assert!(
                plan.raw_data_retention().unwrap().is_empty(),
                "{bounds}: served from views"
            ),
            (raw_only, result) => panic!(
                "{bounds}: raw rows only {raw_only}, without raw data {:?}",
                result.map(|_| ())
            ),
        }
    }
}

/// `ts >= now() - INTERVAL '5 minutes'` without `exact_bounds` reads `(T -
/// 5 min, T]` and counts 100 for `s2`, where SQL (and the `exact_bounds`
/// form above) counts 101; `plan_installable` reports that the boundary
/// rows are not covered by its accuracy target.
#[tokio::test]
async fn a_default_trailing_window_reports_its_boundary_rows() {
    let at_least = "SELECT service, COUNT(*) AS value FROM http \
                    WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";
    let catalog = SqlCatalog::new().with_table("http", http_schema());
    let workload = workload_with_bounds(&[(at_least, false)]);
    let (plan, report) = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Sql { catalog: &catalog },
        PlanningModels::builtin(),
    ))
    .await
    .unwrap();
    assert_eq!(
        report.accuracy_notes,
        [asap_planner::QueryAccuracyNote {
            query_index: 0,
            note: asap_planner::AccuracyNote::TrailingWindowBoundaryRows,
        }]
    );
    let half_open: BTreeMap<String, String> = (0..3)
        .map(|s| (format!("s{s}"), shown(&Value::Int64(100))))
        .collect();
    assert_eq!(by_key(run_data_plane(&plan)[0].clone()), half_open);
}

/// Issue #1648: an absolute bound next to a trailing window,
/// `ts > T - 7 min AND ts BETWEEN now() - INTERVAL '10 minutes' AND now()`
/// at evaluation time `T`. The query plans, with raw data and without it
/// (from tumbling windows built at ingestion time over the rows the bound
/// keeps), and at `T` it counts the rows of [`rows`] in `(T - 7 min, T]`:
/// 140 per service.
#[tokio::test]
async fn an_absolute_bound_next_to_a_trailing_window_plans() {
    // T - 7 min, with T = EVALUATION_MS = 2027-01-15 08:00:00 UTC.
    let query = "SELECT service, COUNT(latency) AS value FROM http \
                 WHERE ts > TIMESTAMP '2027-01-15 07:53:00' \
                 AND ts BETWEEN now() - INTERVAL '10 minutes' AND now() GROUP BY service";
    let plan = plan_for(
        &[query],
        EXACT,
        MINUTE_MS as u64,
        &DeploymentCapabilities::default(),
    )
    .await;
    let expected: BTreeMap<String, String> = (0..3)
        .map(|s| (format!("s{s}"), shown(&Value::Int64(140))))
        .collect();
    assert_eq!(by_key(run_data_plane(&plan).remove(0)), expected);
    // Without raw data, the windows are kept at ingestion time.
    let plan = plan_without_raw_data(&[query], EXACT).await;
    assert!(plan.raw_data_retention().unwrap().is_empty(), "no raw data");
    assert_eq!(by_key(run_data_plane(&plan).remove(0)), expected);
}

/// Issue #1692: a distinct count over a fixed range, within relative error
/// 0.05 per value, with no raw data kept. Its plan builds a distinct-count
/// state once over the range (no view without aggregate coverage is
/// selected), and answers what the raw-scan plan answers at `T` and an hour
/// later.
#[tokio::test]
async fn a_distinct_count_over_a_fixed_range_is_built_once_without_raw_data() {
    let query = "SELECT service, COUNT(DISTINCT user_id) AS value FROM http \
                 WHERE ts > TIMESTAMP '2027-01-15 07:50:00' \
                 AND ts <= TIMESTAMP '2027-01-15 07:55:00' GROUP BY service";
    for accuracy in [APPROXIMATE, EXACT] {
        let plan = plan_without_raw_data(&[query], accuracy).await;
        assert!(plan.raw_data_retention().unwrap().is_empty(), "no raw data");
        let range = AbsoluteWindow {
            start_ms: EVALUATION_MS - 10 * MINUTE_MS,
            end_ms: EVALUATION_MS - 5 * MINUTE_MS,
        };
        let groups = plan.ingestion_refresh_groups().unwrap();
        assert_eq!(
            groups.iter().map(|group| group.refresh).collect::<Vec<_>>(),
            [IngestionRefresh::Once(range)]
        );
        let raw_scan = plan_for(
            &[query],
            EXACT,
            MINUTE_MS as u64,
            &DeploymentCapabilities::default(),
        )
        .await;
        let expected = by_key(run_data_plane(&raw_scan).remove(0));
        for evaluation_ms in [EVALUATION_MS, EVALUATION_MS + 60 * MINUTE_MS] {
            let answer = run_data_plane_at(&plan, rows(), evaluation_ms).remove(0);
            assert_eq!(by_key(answer), expected, "at {evaluation_ms}");
        }
    }
}

/// A `COUNT(*) FILTER (WHERE service = 's1')` per service, planned jointly
/// with an unfiltered per-service count it may reuse (or with a count
/// whose `HAVING` drops a service), keeps every service of the window and
/// counts 0 where no row passes the filter, as SQL does (#1406). The joint
/// plan's answer equals the answer of the filtered count planned alone and
/// exactly, with and without raw data kept: of [`rows`], each service has
/// 100 rows in the last 5 minutes, so `s0 0`, `s1 100`, `s2 0`.
#[tokio::test]
async fn a_count_filtered_on_its_group_key_keeps_the_groups_no_row_passes() {
    let last_5_minutes = "FROM http WHERE ts >= now() - INTERVAL '5 minutes' GROUP BY service";
    let filtered =
        format!("SELECT service, COUNT(*) FILTER (WHERE service = 's1') AS n {last_5_minutes}");
    let unfiltered = format!("SELECT service, COUNT(*) AS n {last_5_minutes}");
    let having = format!("{unfiltered} HAVING service <> 's0'");
    let alone = plan_for(
        &[&filtered],
        EXACT,
        MINUTE_MS as u64,
        &DeploymentCapabilities::default(),
    )
    .await;
    let reference = by_key(run_data_plane(&alone).remove(0));
    assert_eq!(
        reference,
        BTreeMap::from([
            ("s0".to_string(), shown(&Value::Int64(0))),
            ("s1".to_string(), shown(&Value::Int64(100))),
            ("s2".to_string(), shown(&Value::Int64(0))),
        ])
    );
    for raw_data_retained in [true, false] {
        let deployment = DeploymentCapabilities {
            raw_data_retained,
            ..DeploymentCapabilities::default()
        };
        for other in [&unfiltered, &having] {
            let plan = plan_for(&[&filtered, other], EXACT, MINUTE_MS as u64, &deployment).await;
            assert_eq!(
                by_key(run_data_plane(&plan).remove(0)),
                reference,
                "raw data retained {raw_data_retained}, with {other}"
            );
        }
    }
}

/// A plan's answer columns are its query's `SELECT` list, in its order and
/// with its names, whatever the planner rewrites the query into: `ORDER BY
/// … DESC LIMIT k` over a count becomes a heavy-hitter top-k, whose own
/// columns are the ranked value first, yet the plan answers
/// `(service, events)`, as written. Exact and approximate alike.
#[tokio::test]
async fn a_top_k_plan_answers_in_select_order() {
    let query = "SELECT service, COUNT(latency) AS events FROM http \
                 WHERE ts >= now() - INTERVAL '5 minutes' \
                 GROUP BY service ORDER BY events DESC LIMIT 2";
    let deployment = DeploymentCapabilities::default();
    for accuracy in [EXACT, APPROXIMATE] {
        let plan = plan_for(&[query], accuracy, MINUTE_MS as u64, &deployment).await;
        let root = plan.dag.roots[0];
        let node = plan.dag.nodes.iter().find(|node| node.id == root).unwrap();
        let names: Vec<&str> = node
            .output_schema
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect();
        assert_eq!(names, ["service", "events"], "{accuracy}");
    }
}

/// A select list naming the ranked count and an expression over the same
/// count (`COUNT(latency) AS c, COUNT(latency) * 2 AS c2`) plans as a
/// promoted top-k answering `(service, c, c2)`. The `Project` over the
/// `TopK` restores both from the ranked value. (Before a rewrite kept its
/// node's columns, schema derivation of this shape panicked with "one
/// qualifier per column".)
#[tokio::test]
async fn a_top_k_selecting_its_ranked_count_twice_plans() {
    let query = "SELECT service, COUNT(latency) AS c, COUNT(latency) * 2 AS c2 FROM http \
                 WHERE ts >= now() - INTERVAL '5 minutes' \
                 GROUP BY service ORDER BY c DESC LIMIT 2";
    let deployment = DeploymentCapabilities::default();
    for accuracy in [EXACT, APPROXIMATE] {
        let plan = plan_for(&[query], accuracy, MINUTE_MS as u64, &deployment).await;
        let root = plan.dag.roots[0];
        let node = plan.dag.nodes.iter().find(|node| node.id == root).unwrap();
        let names: Vec<&str> = node
            .output_schema
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect();
        assert_eq!(names, ["service", "c", "c2"], "{accuracy}");
    }
}

/// A ranking nested under an aggregate, `SELECT SUM(c) FROM (<top 2
/// services by row count>)`, under a 5 % relative target and without raw
/// data. The promoted ranking may be read from a heavy-hitter readout,
/// whose rows may differ from the exact top 2 (which rows it keeps is
/// unchecked); the target bounds the values of the rows it keeps, so the
/// sum of the 2 counts it answers is within 5 % of the exact one, whichever
/// candidate is selected. Every service has 100 rows in the last 5
/// minutes, so any 2 sum to 200.
#[tokio::test]
async fn a_nested_ranking_under_an_accuracy_target_answers_within_it() {
    let query = "SELECT SUM(c) AS total FROM (SELECT service, COUNT(latency) AS c FROM http \
                 WHERE ts >= now() - INTERVAL '5 minutes' \
                 GROUP BY service ORDER BY c DESC LIMIT 2)";
    let plan = plan_without_raw_data(&[query], APPROXIMATE).await;
    assert!(
        plan.raw_data_retention().unwrap().is_empty(),
        "no raw data at query time"
    );
    let heavy_hitter_readout = plan.dag.nodes.iter().any(|node| {
        matches!(
            &node.payload,
            PhysicalASAPOperatorPayload::ASAP(ASAPOp::SummaryEstimate {
                query: asap_types::summary_type::SketchStatistic::TopK { .. },
                ..
            })
        )
    });
    let answers = run_data_plane(&plan).remove(0);
    let [row] = answers.as_slice() else {
        panic!("one row: {answers:?}");
    };
    let total = match row[0] {
        Value::Int64(total) => total as f64,
        Value::Float64(total) => total,
        ref other => panic!("total {other:?}"),
    };
    assert!(
        (total - 200.0).abs() <= 0.05 * 200.0,
        "total {total} (heavy-hitter readout: {heavy_hitter_readout})"
    );
}
