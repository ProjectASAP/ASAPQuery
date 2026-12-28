//! SQL `now()` (`CurrentTimestamp`) is the query's evaluation time: a scan
//! filtered on `ts >= now() - INTERVAL '5 minutes'` keeps the rows of the
//! five minutes up to the evaluation. Without an evaluation time (an
//! ingestion run) `now()` has no value and the run fails.
use asap_executor::{
    physical_planner::compile,
    runtime::{Limits, RunContext, Scope},
    sources::InMemoryDataStore,
    values::Value,
    Batch,
};

use planner_types::ir::operator::Source;
use planner_types::ir::properties::ExecutionDataState;
use planner_types::ir::scalar::{ArithmeticOpKind, CompareOpKind, ExprSemantics, ScalarValue};
use planner_types::ir::schema::{DataType, Field, Schema};
use planner_types::ir::{NonASAPOp, Predicate, ScalarExpr};
use planner_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPDAGNode};
use std::sync::Arc;

const MINUTE_MS: i64 = 60_000;
const EVALUATION_MS: i64 = 1_800_000_000_000;

fn schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("user_id", DataType::Int64, false),
        ],
        0,
        vec![],
    )
}

/// `ts >= now() - INTERVAL '5 minutes'`.
fn last_five_minutes() -> Predicate<usize> {
    Predicate(ScalarExpr::Compare {
        left: Box::new(ScalarExpr::Column(0)),
        op: CompareOpKind::Ge,
        right: Box::new(ScalarExpr::Arithmetic {
            op: ArithmeticOpKind::Sub,
            left: Box::new(ScalarExpr::CurrentTimestamp),
            right: Box::new(ScalarExpr::Literal(ScalarValue::Interval {
                months: 0,
                days: 0,
                nanos: 5 * MINUTE_MS * 1_000_000,
            })),
            semantics: ExprSemantics::Sql,
        }),
        semantics: ExprSemantics::Sql,
    })
}

/// One `Scan` of table `http` with `predicates`.
fn scan_plan(predicates: Vec<Predicate<usize>>) -> PhysicalASAPDAG {
    PhysicalASAPDAG {
        nodes: vec![PhysicalASAPDAGNode {
            id: 0,
            payload: planner_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload::NonASAP(
                NonASAPOp::Scan {
                    source: Source::Table {
                        table_ref: "http".into(),
                    },
                    predicates,
                    schema: schema(),
                },
            ),
            output_state: ExecutionDataState::QUERY_ROWS,
            lifetime: Default::default(),
            parameters: None,
            output_schema: schema(),
            retention_ms: None,
            selected_physical_candidate: None,
            view_coverage: None,
        }],
        edges: vec![],
        roots: vec![0],
        scalar_roots: vec![],
    }
}

/// One row a minute over the 10 minutes up to the evaluation, user = its
/// minute.
fn data_store() -> InMemoryDataStore {
    let schema = Arc::new(schema());
    let rows = (0..=10)
        .map(|minute| {
            vec![
                Value::Timestamp(EVALUATION_MS - 10 * MINUTE_MS + minute * MINUTE_MS),
                Value::Int64(minute),
            ]
        })
        .collect();
    let batch = Batch::try_new(schema.clone(), rows).unwrap();
    InMemoryDataStore::default()
        .with_raw_data(
            Source::Table {
                table_ref: "http".into(),
            },
            schema,
            vec![batch],
        )
        .unwrap()
}

/// The users the scan keeps in a run of `scope`.
fn kept_users(scope: Scope) -> Result<Vec<i64>, String> {
    let dag = scan_plan(vec![last_five_minutes()]);
    let bound = compile(&dag, &[], &[0])
        .unwrap()
        .instantiate(Arc::new(data_store()))
        .unwrap();
    let context = RunContext::new(scope, Limits::default()).unwrap();
    let batches = crate::common::run_roots(&bound, &[0], context)
        .map_err(|e| e.to_string())?
        .remove(0);
    let mut users = Vec::new();
    for row in batches.iter().flat_map(Batch::to_rows) {
        let Value::Int64(user) = row[1] else {
            panic!("user {:?}", row[1])
        };
        users.push(user);
    }
    Ok(users)
}

#[test]
fn now_is_the_query_evaluation_time() {
    let users = kept_users(Scope::Query {
        evaluation_time_ms: EVALUATION_MS,
    })
    .unwrap();
    // Minutes 5..=10: from five minutes before the evaluation on.
    assert_eq!(users, vec![5, 6, 7, 8, 9, 10]);
}

#[test]
fn now_has_no_value_in_an_ingestion_run() {
    let error = kept_users(Scope::Ingestion {
        window_start_ms: EVALUATION_MS - MINUTE_MS,
        window_end_ms: EVALUATION_MS,
    })
    .unwrap_err();
    assert!(error.contains("now()"), "{error}");
}

/// A plan compiles without a data store, and a scan predicate the executor cannot evaluate
/// fails there, not at run time.
#[test]
fn compiling_a_scan_slot_checks_the_scan_predicates() {
    let dag = scan_plan(vec![last_five_minutes()]);
    compile(&dag, &[], &[0]).expect("now() - INTERVAL compiles");

    let not_boolean = scan_plan(vec![Predicate(ScalarExpr::Column(1))]);
    let Err(error) = compile(&not_boolean, &[], &[0]) else {
        panic!("a non-boolean scan predicate compiled");
    };
    assert!(error.to_string().contains("scan 0:"), "{error}");
}

/// A scan slot whose payload schema, which the bound scan is built from,
/// differs from the node's output schema fails compilation.
#[test]
fn compiling_a_scan_slot_checks_the_payload_schema() {
    let mut dag = scan_plan(vec![]);
    dag.nodes[0].output_schema.fields.pop();
    let Err(error) = compile(&dag, &[], &[0]) else {
        panic!("a scan slot with two schemas compiled");
    };
    assert!(error.to_string().contains("scan 0:"), "{error}");
}
