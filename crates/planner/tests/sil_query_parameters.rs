//! SIL SQL free variables as query parameters (tests P1 to P5 of the test
//! plan). A free variable is written into the SQL text as a query
//! parameter, as in a prepared statement (`host IN $H` is `host IN ($1)`,
//! `n > $theta` is `n > $2`), and the lowering with holes maps parameter
//! `$n` to its hole by number: no sentinel literal, no value matching.
//!
//! Expected values are written by hand from the SIL text, never computed by
//! the code under test.

use std::rc::Rc;

use asap_frontend_sil::parse_intents;
use asap_frontend_sql::lower_sql;
use asap_planner::intent::{plan_intents, IntentPlan, IntentPlanningMode, IntentPlanningOptions};
use asap_planner::{PlanningModels, SelectedPlanReport};
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{NonASAPOp, Operator, OperatorNode, ScalarExpr};
use asap_types::test_support::holes::walk;
use asap_types::workload::{HoleDomain, HoleSource};
use serde_json::Value;

use super::sil_holes::{
    catalog, column, compare, data, holes_of, id, intent_text, join_parts, joins_over, query,
    with_holes, BYTES, HOST,
};

/// The issue's ddos intent over the test tables: q1 binds `$H` to the hosts
/// that reached more than `$theta` destinations (`$theta` bound by the
/// asker), q2 binds `$U` to their users, q3 counts those users' flows.
pub(super) const DDOS: &str =
    "q1 EVERY 10s: ($H, _) := KEYS ~100 SELECT host, COUNT(DISTINCT dst) AS n FROM flows
    WHERE ts > $now - INTERVAL '1 hour' GROUP BY host HAVING COUNT(DISTINCT dst) > $theta
    REQUIRE ERROR rel <= 0.05 DELTA 0.01;
q2: ($U) := KEYS ~1000 SELECT DISTINCT user FROM auth
    WHERE host IN $H AND ts > $now - INTERVAL '1 hour' REQUIRE EXACT;
q3: SELECT count(*) AS c FROM flows
    WHERE user IN $U AND ts > $now - INTERVAL '10 minutes' REQUIRE EXACT;";

/// q4 reads `$H`, bound by q1, in WHERE and `$theta`, bound by the
/// asker, in HAVING.
const BOTH_HOLES: &str =
    "q1 EVERY 10s: ($H, _) := KEYS ~100 SELECT host, COUNT(DISTINCT dst) AS n FROM flows
    WHERE ts > $now - INTERVAL '1 hour' GROUP BY host REQUIRE EXACT;
q4: SELECT user, count(*) AS c FROM auth WHERE host IN $H
    GROUP BY user HAVING count(*) > $theta REQUIRE EXACT;";

/// Query `query_id` of `queries` (statements of intent `name`).
fn written(name: &str, queries: &str, query_id: &str) -> asap_frontend_sil::IntentQuery {
    parse_intents(&intent_text(name, queries))
        .expect("a well-formed intent")
        .remove(0)
        .queries
        .into_iter()
        .find(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no query {query_id}"))
}

/// Every query parameter in `json` (an IR tree): `(number, data type)`.
fn parameters_in(json: &Value) -> Vec<(u64, Value)> {
    let mut found = Vec::new();
    walk(json, String::new(), &mut |_, value| {
        if let Some(parameter) = value.get("QueryParameter") {
            found.push((
                parameter["number"].as_u64().expect("a parameter number"),
                parameter["data_type"].clone(),
            ));
        }
    });
    found
}

/// Whether `json` holds an object with key `key` anywhere (an IR variant).
fn holds_key(json: &Value, key: &str) -> bool {
    let mut found = false;
    walk(json, String::new(), &mut |_, value| {
        if value.get(key).is_some() {
            found = true;
        }
    });
    found
}

fn json_of(root: &Rc<OperatorNode>) -> Value {
    serde_json::to_value(root.as_ref()).expect("an IR node serializes")
}

/// P1. `host IN $H` is written `host IN ($1)` (`$now` as `now()`), the
/// parameter reads `H`; the SQL front end lowers `$1` to a query parameter
/// typed by the column it is compared with (`host`, Utf8); the lowering
/// with holes turns it into one semi-join on `host` with `H`'s relation,
/// and no parameter, IN-list or sentinel literal is left.
#[tokio::test]
async fn an_in_list_variable_is_a_query_parameter() {
    let q2 = written("ddos", DDOS, "q2");
    let (sql, variables) = q2.text_with_query_parameters();
    assert_eq!(
        sql,
        "SELECT DISTINCT user FROM auth\n    WHERE host IN ($1) AND ts > now() - INTERVAL '1 hour'"
    );
    assert_eq!(variables, ["H"]);

    let root = lower_sql(&sql, &catalog())
        .await
        .expect("a query parameter lowers");
    assert_eq!(
        parameters_in(&json_of(&root)),
        [(1, serde_json::json!("utf8"))]
    );

    let p = with_holes("ddos", DDOS).await;
    let q2 = query(&p, "q2");
    let joins = joins_over(&q2.root, "ddos.H");
    assert_eq!(joins.len(), 1, "{:#?}", q2.root);
    let (kind, pred, left, _) = join_parts(&joins[0]);
    assert_eq!(kind, JoinKind::Semi);
    assert_eq!(
        *pred,
        compare(
            column(HOST),
            CompareOpKind::Eq,
            column(left.schema.fields.len())
        )
    );
    for q in &p.queries {
        let json = json_of(&q.root);
        assert!(parameters_in(&json).is_empty(), "{}", q.query_id);
        assert!(!holds_key(&json, "InList"), "{}", q.query_id);
    }
}

/// P2. A query reading two variables numbers them in text order:
/// `host IN ($1)` reads `H`, `count(*) > $2` reads `theta`. `$theta`'s
/// hole is a one-row relation of the count's type (Int64), bound by the
/// asker, joined above the aggregate, whose `HAVING` is gone.
#[tokio::test]
async fn a_having_variable_is_numbered_after_the_where_variable() {
    let queries = BOTH_HOLES;
    let q4 = written("ddos", queries, "q4");
    let (sql, variables) = q4.text_with_query_parameters();
    assert!(sql.contains("WHERE host IN ($1)"), "{sql}");
    assert!(sql.contains("HAVING count(*) > $2"), "{sql}");
    assert_eq!(variables, ["H", "theta"]);

    let p = with_holes("ddos", queries).await;
    let q4 = query(&p, "q4");
    let joins = joins_over(&q4.root, "ddos.theta");
    assert_eq!(joins.len(), 1, "{:#?}", q4.root);
    let (kind, pred, left, _) = join_parts(&joins[0]);
    assert_eq!(kind, JoinKind::Semi);
    let Operator::NonASAP(NonASAPOp::Aggregate { having, .. }) = &left.operator else {
        panic!(
            "the join's left input is not the aggregate: {:?}",
            left.operator
        );
    };
    assert!(having.is_none(), "{having:?}");
    // `user`, then the count, compared with the relation's one column.
    assert_eq!(*pred, compare(column(1), CompareOpKind::Gt, column(2)));
    let theta = holes_of(&p, q4)
        .into_iter()
        .find(|hole| hole.id == id("ddos.theta"))
        .expect("theta is declared");
    let HoleDomain::Relation {
        schema,
        max_rows,
        expected_rows,
        ..
    } = &theta.domain
    else {
        panic!("theta is not a relation: {theta:?}");
    };
    assert_eq!(schema.fields.len(), 1);
    assert_eq!(
        schema.fields[0].dtype,
        Field::plain("", DataType::Int64, false).dtype
    );
    assert_eq!((*max_rows, *expected_rows), (1, Some(1)));
    assert_eq!(theta.bound_by, HoleSource::Asker);
    assert_eq!(joins_over(&q4.root, "ddos.H").len(), 1);
}

/// `$A` and `$B`, two Int64 maxima, compared with the Float64 columns
/// `bytes` and `latency`.
const TWO_INT64_HOLES: &str =
    "q0 EVERY 10s: ($A, $B) := SELECT max(port) AS a, min(port) AS b FROM packets REQUIRE EXACT;
q2: SELECT count(*) AS n FROM packets WHERE bytes > $A AND latency < $B REQUIRE EXACT;";

/// `packets`' `latency` column.
const LATENCY: usize = 5;

/// P3. Two Int64 comparison holes, each compared with a Float64 column,
/// lower to one semi-join each, the Int64 relation column cast to Float64
/// (the comparison SQL would make). Today their sentinel literals
/// (`i64::MAX` and `i64::MAX - 1`) are one value once cast to Float64,
/// so each conjunct matches both holes and the query is unsupported.
#[tokio::test]
async fn two_int64_holes_compared_as_float64_lower_each_to_its_own_hole() {
    let p = with_holes("p", TWO_INT64_HOLES).await;
    let q2 = query(&p, "q2");
    for (hole, compared, op, column_name) in [
        ("p.A", BYTES, CompareOpKind::Gt, "a"),
        ("p.B", LATENCY, CompareOpKind::Lt, "b"),
    ] {
        let joins = joins_over(&q2.root, hole);
        assert_eq!(joins.len(), 1, "{hole}: {:#?}", q2.root);
        let (kind, pred, left, _) = join_parts(&joins[0]);
        assert_eq!(kind, JoinKind::Semi);
        assert_eq!(
            *pred,
            compare(
                column(compared),
                op,
                ScalarExpr::Cast {
                    expr: Box::new(column(left.schema.fields.len())),
                    to: DataType::Float64,
                    try_cast: false,
                },
            ),
            "{hole}"
        );
        let declared = holes_of(&p, q2)
            .into_iter()
            .find(|h| h.id == id(hole))
            .expect("declared");
        assert_eq!(
            declared.domain,
            HoleDomain::Relation {
                schema: Schema::new(vec![Field::plain(column_name, DataType::Int64, false)]),
                max_rows: 1,
                expected_rows: None,
                holds_heaviest_values: false,
            },
            "{hole}"
        );
    }
}

/// P4. A literal beside a hole stays a literal: in `host IN $H AND dst =
/// 'h1'`, `$H` is one semi-join on `host`, and the comparison with `dst`
/// keeps its literal `'h1'`, not a second join.
#[tokio::test]
async fn a_literal_beside_a_hole_stays_a_literal() {
    let queries = format!(
        "{DDOS}\nq5: SELECT count(*) AS n FROM auth WHERE host IN $H AND dst = 'h1' REQUIRE EXACT;"
    );
    let p = with_holes("ddos", &queries).await;
    let q5 = query(&p, "q5");
    let joins = joins_over(&q5.root, "ddos.H");
    assert_eq!(joins.len(), 1, "{:#?}", q5.root);
    let (_, pred, left, _) = join_parts(&joins[0]);
    assert_eq!(
        *pred,
        compare(
            column(HOST),
            CompareOpKind::Eq,
            column(left.schema.fields.len())
        )
    );
    let mut literal = false;
    walk(&json_of(&q5.root), String::new(), &mut |_, value| {
        literal |= *value == serde_json::json!({"Literal": {"Utf8": "h1"}});
    });
    assert!(literal, "{:#?}", q5.root);
    assert_eq!(holes_of(&p, q5).len(), 1);
}

/// The plan and report of `plan_intents` on the ddos intent in `mode`.
pub(super) async fn planned_ddos_with_report(
    mode: IntentPlanningMode,
) -> (IntentPlan, SelectedPlanReport) {
    let intents = parse_intents(&intent_text("ddos", DDOS)).expect("a well-formed intent");
    plan_intents(
        &intents,
        &catalog(),
        &data(),
        PlanningModels::builtin(),
        &IntentPlanningOptions {
            mode,
            ..Default::default()
        },
    )
    .await
    .expect("the ddos intent plans")
}

/// The plan of `plan_intents` on the ddos intent in `mode`.
pub(super) async fn planned_ddos(mode: IntentPlanningMode) -> IntentPlan {
    planned_ddos_with_report(mode).await.0
}

/// T100. Query at a time plans each query alone with only the holes its
/// query reads, each declared bound by the asker (a single-query workload
/// has no upstream): one hole relation per (query, hole) in the
/// concatenated DAG. The installed holes are the program's, each once,
/// with the program's binder and every reader node across the sub-DAGs.
#[tokio::test]
async fn query_at_a_time_plans_each_query_with_its_own_holes() {
    let plan = planned_ddos(IntentPlanningMode::QueryAtATime).await;
    let relations = |hole: &str| -> Vec<usize> {
        plan.plan
            .dag
            .nodes
            .iter()
            .filter(|node| {
                matches!(
                    &node.payload,
                    asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload::NonASAP(
                        NonASAPOp::HoleRelation { id, .. }
                    ) if id.0 == hole
                )
            })
            .map(|node| node.id)
            .collect()
    };
    for hole in ["ddos.theta", "ddos.H", "ddos.U"] {
        assert_eq!(relations(hole).len(), 1, "{hole}");
    }
    let installed: Vec<(&str, &HoleSource, &Vec<usize>)> = plan
        .plan
        .holes
        .iter()
        .map(|hole| (hole.id.0.as_str(), &hole.bound_by, &hole.reader_node_ids))
        .collect();
    assert_eq!(
        installed,
        [
            ("ddos.theta", &HoleSource::Asker, &relations("ddos.theta")),
            (
                "ddos.H",
                &HoleSource::Upstream {
                    query_index: 0,
                    output_positions: vec![0]
                },
                &relations("ddos.H")
            ),
            (
                "ddos.U",
                &HoleSource::Upstream {
                    query_index: 1,
                    output_positions: vec![0]
                },
                &relations("ddos.U")
            ),
        ]
    );
}

/// The selected plan of `plan_intents` on the ddos intent in `mode`, in
/// short: the cost per second (12 significant digits) and each plan node's
/// operator kind and timing, in node order.
async fn ddos_plan_summary(mode: IntentPlanningMode) -> Value {
    let (plan, report) = planned_ddos_with_report(mode).await;
    let nodes: Vec<Value> = plan
        .plan
        .dag
        .nodes
        .iter()
        .map(|node| {
            let payload = serde_json::to_value(&node.payload).expect("a payload serializes");
            let kind = payload
                .as_object()
                .and_then(|o| o.values().next())
                .and_then(Value::as_object)
                .and_then(|o| o.keys().next().cloned())
                .unwrap_or_default();
            serde_json::json!([kind, format!("{:?}", node.output_state.timing)])
        })
        .collect();
    let cost = report.cost_per_second.expect("cost model 1");
    serde_json::json!({
        "cost_per_second": format!("{cost:.11e}"),
        "nodes": nodes,
    })
}

/// T110 (was P5). The ddos intent plans its holes in each mode: each
/// hole a hole relation under a semi-join (`$theta` above q1's aggregate),
/// no placeholder IN-list; the summary equals the one committed with this
/// test (its changes are explained where it was regenerated).
#[tokio::test]
async fn the_ddos_intent_plans_with_holes() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/sil_query_parameters_ddos_plans.json");
    let mut summaries = serde_json::Map::new();
    for (name, mode) in [
        ("query_at_a_time", IntentPlanningMode::QueryAtATime),
        (
            "intent_on_demand_holes",
            IntentPlanningMode::IntentOnDemandHoles,
        ),
        ("intent_full", IntentPlanningMode::IntentFull),
    ] {
        let summary = ddos_plan_summary(mode).await;
        let kinds: Vec<&str> = summary["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|node| node[0].as_str().unwrap())
            .collect();
        assert!(kinds.contains(&"HoleRelation"), "{name}: {kinds:?}");
        summaries.insert(name.to_string(), summary);
    }
    let summaries = Value::Object(summaries);
    if std::env::var_os("UPDATE_SNAPSHOTS").is_some() {
        std::fs::write(
            &path,
            serde_json::to_string_pretty(&summaries).unwrap() + "\n",
        )
        .unwrap();
    }
    let committed: Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("the committed summary"))
            .unwrap();
    assert_eq!(summaries, committed);
}
