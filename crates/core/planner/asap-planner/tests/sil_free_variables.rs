//! Free variables in the IR and in the memo (tests T3 to T5, T11 to T37 and T45
//! to T48 of the free variables test plan). The lowering with free variables
//! (`lower_intents_with_free_variables`) turns each row free variable into a semi- or anti-join
//! with a `FreeVariableRelation` leaf and each operator free variable into a
//! `Slot::FreeVariable`; the memo derives `reads_free_variables` and `binding_time` (rule
//! R0). The planner plans `lower_intents_with_free_variables`' workload; a free variable no
//! workload declares is refused.
//!
//! Expected values are written by hand from the SIL text and the design,
//! never computed by the code under test. A slot is replaced by a free variable
//! through `asap_types::test_support::free_variables`.

use asap_types::ir::Slot;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use asap_accuracy::{
    AccuracyEvidence, ErrorAtFailureProbability, MeasuredAccuracyEntry, MeasuredSketchAccuracy,
    NoMeasuredGuarantees,
};
use asap_frontend_promql::lower_promql_query_workload;
use asap_frontend_sil::parse_intents;
use asap_frontend_sil::Intent;
use asap_frontend_sql::lower_sql;
use asap_memo::{
    BindingTime, CandidateForMemoGroupId, FreeVariableServing, LogicalASAPMemoCandidates, Memo,
    MemoGroup, MemoGroupError, MemoGroupId, RootPruneReason, SearchSpacePruning,
};
use asap_planner::intent::{
    lower_intents_with_free_variables, plan_intents, IntentError, IntentPlan, IntentPlanningMode,
    IntentPlanningOptions, IntentsWithFreeVariables,
};
use asap_planner::{
    optimize, OptimizationInput, PlanningModels, SelectedPlanReport, SqlCatalog, Stage1ToStage3Pass,
};
use asap_stage1_pass1_per_computation_candidates::pass1_memo;
use asap_stage1_pass2_reuse_candidates::generate_logical_asap_memo_candidates;
use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::ir::operator::arguments::{JoinKind, Source};
use asap_types::ir::operator::input::OperatorInput;
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{
    ExprSemantics, FreeVariableId, NonASAPOp, Operator, OperatorNode, OperatorResultKind,
    Predicate, QueryRoot, ScalarExpr, TimeRangeKind,
};
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPOperatorPayload};
use asap_types::summary_type::{SketchParams, SketchStatistic};
use asap_types::test_support::free_variables::{
    free_variable_relation, free_variable_relation_id, free_variable_relations_in, pointer_to,
    with_free_variable,
};
use asap_types::workload::parsed_workload::ParsedWorkload;
use asap_types::workload::{
    DataWorkload, FreeVariable, FreeVariableDomain, FreeVariableSource, FreeVariableValue,
    PlanningWorkload, Predictability, Query, QueryRequirements, QueryWorkloadEntry, RepeatedDemand,
    RepeatingEntry, RepetitionInterval, TimestampMs, WeightedValue,
};
use serde_json::{json, Value};

// ── Fixtures ────────────────────────────────────────────────────────────

/// `(ts, host, user, dst, bytes, latency, region, service)`.
pub(super) fn table_schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
            Field::plain("user", DataType::Utf8, false),
            Field::plain("dst", DataType::Utf8, false),
            Field::plain("bytes", DataType::Float64, false),
            Field::plain("latency", DataType::Float64, false),
            Field::plain("region", DataType::Utf8, false),
            Field::plain("service", DataType::Utf8, false),
        ],
        0,
        vec![],
    )
}

pub(super) const HOST: usize = 1;
pub(super) const DST: usize = 3;
pub(super) const BYTES: usize = 4;
/// The first column of a free variable relation joined to a table: `left ++ right`.
pub(super) const WIDTH: usize = 8;

/// `flows` and `auth`; `events`, whose `host` may be NULL; `packets`, with
/// an Int64 `port` after the other columns.
pub(super) fn catalog() -> SqlCatalog {
    let mut events = table_schema();
    events.fields[HOST].nullable = true;
    let mut packets = table_schema();
    packets
        .fields
        .push(Field::plain("port", DataType::Int64, false));
    SqlCatalog::new()
        .with_table("flows", table_schema())
        .with_table("auth", table_schema())
        .with_table("events", events)
        .with_table("packets", packets)
}

/// 300 hosts, 1000 users, 1000 rows a second, in both tables.
pub(super) fn data() -> DataWorkload {
    serde_json::from_value(json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {
            "flows": {"distinct_values_per_label": {"host": 300, "user": 1000}, "rows_held": 100_000_000},
            "auth": {"distinct_values_per_label": {"host": 300, "user": 1000}, "rows_held": 100_000_000},
        },
    }))
    .unwrap()
}

/// The design's triage intent: q1 binds `$Y` to the top 3 hosts each
/// round, q2 counts users of those hosts.
pub(super) const TRIAGE_Q1: &str = "q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 3 REQUIRE EXACT;";
pub(super) const TRIAGE_Q2: &str = "q2: WITH RATE 0.1 SELECT user, count(*) FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;";
/// `$T`: one row, the largest byte count.
pub(super) const THR_Q1: &str =
    "q1 EVERY 10s: ($T) := SELECT max(bytes) AS m FROM flows REQUIRE EXACT;";

/// `queries` as intent `name`, every 10 s.
pub(super) fn intent_text(name: &str, queries: &str) -> String {
    format!("INTENT {name} EVERY 10s;\n{queries}")
}

/// One query lowered with its free variables: its id (`q3#0` for an alternative)
/// and its root.
pub(super) struct LoweredQuery {
    pub(super) query_id: String,
    pub(super) root: Rc<OperatorNode>,
}

/// An intent lowered with its free variables, as the tests read it: the queries in
/// workload order (an upstream free variable's `query_index` is a position here)
/// and the free variable table.
pub(super) struct Lowered {
    pub(super) queries: Vec<LoweredQuery>,
    pub(super) free_variables: Vec<FreeVariable>,
}

impl From<IntentsWithFreeVariables> for Lowered {
    fn from(intents: IntentsWithFreeVariables) -> Self {
        let mut queries: Vec<(usize, LoweredQuery)> = intents
            .intent_rounds
            .iter()
            .flat_map(|round| &round.queries)
            .map(|query| {
                let root = match &intents.parsed.roots()[query.query_index] {
                    QueryRoot::Operator(root) => root.clone(),
                    QueryRoot::Scalar(_) => panic!("{} has a scalar root", query.query_id),
                };
                (
                    query.query_index,
                    LoweredQuery {
                        query_id: query.query_id.clone(),
                        root,
                    },
                )
            })
            .collect();
        queries.sort_by_key(|(index, _)| *index);
        Lowered {
            queries: queries.into_iter().map(|(_, query)| query).collect(),
            free_variables: intents.parsed.query_workload().free_variables.clone(),
        }
    }
}

/// `text` (whole intents) lowered with free variables, or why it is refused.
pub(super) async fn lowered_text(text: &str) -> Result<Lowered, IntentError> {
    let intents = parse_intents(text).expect("a well-formed intent");
    lower_intents_with_free_variables(
        &intents,
        &catalog(),
        &data(),
        &IntentPlanningOptions::default(),
    )
    .await
    .map(Lowered::from)
}

pub(super) async fn with_free_variables(name: &str, queries: &str) -> Lowered {
    lowered_text(&intent_text(name, queries))
        .await
        .expect("the intent lowers with free variables")
}

/// The planning modes, each searching a superset of the plans of the one
/// before it.
pub(super) const MODES: [IntentPlanningMode; 3] = [
    IntentPlanningMode::QueryAtATime,
    IntentPlanningMode::IntentOnDemandFreeVariables,
    IntentPlanningMode::IntentFull,
];

/// `intents` planned over `catalog` and `data` with `models` in `mode`.
pub(super) async fn plan_in_mode(
    intents: &[Intent],
    catalog: &SqlCatalog,
    data: &DataWorkload,
    models: PlanningModels<'_>,
    mode: IntentPlanningMode,
) -> Result<(IntentPlan, SelectedPlanReport), IntentError> {
    let options = IntentPlanningOptions {
        mode,
        ..Default::default()
    };
    plan_intents(intents, catalog, data, models, &options).await
}

/// The ids of `dag`'s free variable relation nodes of `free_variable`.
pub(super) fn free_variable_relation_nodes(
    dag: &PhysicalASAPDAG,
    free_variable: &str,
) -> Vec<usize> {
    dag.nodes
        .iter()
        .filter(|node| {
            matches!(
                &node.payload,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::FreeVariableRelation { id, .. })
                    if id.0 == free_variable
            )
        })
        .map(|node| node.id)
        .collect()
}

pub(super) fn query<'a>(lowered: &'a Lowered, query_id: &str) -> &'a LoweredQuery {
    lowered
        .queries
        .iter()
        .find(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no lowered {query_id}"))
}

pub(super) fn id(id: &str) -> FreeVariableId {
    FreeVariableId::new(id)
}

fn ids(list: &[&str]) -> BTreeSet<FreeVariableId> {
    list.iter().map(|i| id(i)).collect()
}

pub(super) fn host_schema() -> Schema {
    Schema::new(vec![Field::plain("host", DataType::Utf8, false)])
}

/// Every node of `root`'s tree (operator inputs and scalar subqueries),
/// each once per path.
pub(super) fn nodes(root: &Rc<OperatorNode>) -> Vec<Rc<OperatorNode>> {
    let mut out = vec![root.clone()];
    for child in root.operator.children() {
        out.extend(nodes(child));
    }
    out
}

/// The semi- or anti-joins of `root` whose right input is free variable relation
/// `free_variable`.
pub(super) fn joins_over(root: &Rc<OperatorNode>, free_variable: &str) -> Vec<Rc<OperatorNode>> {
    nodes(root)
        .into_iter()
        .filter(|node| match &node.operator {
            Operator::NonASAP(NonASAPOp::Join { right, .. }) => {
                free_variable_relation_id(right) == Some(id(free_variable))
            }
            _ => false,
        })
        .collect()
}

pub(super) fn join_parts(
    join: &OperatorNode,
) -> (JoinKind, &ScalarExpr, &Rc<OperatorNode>, &Rc<OperatorNode>) {
    match &join.operator {
        Operator::NonASAP(NonASAPOp::Join {
            kind,
            pred,
            left,
            right,
        }) => (kind.clone(), &pred.0, left, right),
        other => panic!("not a join: {other:?}"),
    }
}

pub(super) fn column(index: usize) -> ScalarExpr {
    ScalarExpr::Column(index)
}

pub(super) fn compare(left: ScalarExpr, op: CompareOpKind, right: ScalarExpr) -> ScalarExpr {
    ScalarExpr::Compare {
        left: Box::new(left),
        op,
        right: Box::new(right),
        semantics: ExprSemantics::Sql,
    }
}

/// Whether `pred` is `left_column op right_column` (either way round,
/// the operator mirrored).
fn is_comparison(
    pred: &ScalarExpr,
    left_column: usize,
    op: CompareOpKind,
    right_column: usize,
) -> bool {
    let mirrored = match op.clone() {
        CompareOpKind::Gt => CompareOpKind::Lt,
        CompareOpKind::Lt => CompareOpKind::Gt,
        CompareOpKind::Ge => CompareOpKind::Le,
        CompareOpKind::Le => CompareOpKind::Ge,
        other => other,
    };
    *pred == compare(column(left_column), op.clone(), column(right_column))
        || *pred == compare(column(right_column), mirrored, column(left_column))
}

/// The memo of every query lowered with free variables, with every free variable they declare
/// (each once).
fn memo(lowered: &Lowered) -> Memo {
    let roots: Vec<QueryRoot> = lowered
        .queries
        .iter()
        .map(|q| QueryRoot::Operator(q.root.clone()))
        .collect();
    memo_of(roots, &lowered.free_variables)
}

/// The declarations of the free variables `query` reads, in table order.
pub(super) fn free_variables_of(lowered: &Lowered, query: &LoweredQuery) -> Vec<FreeVariable> {
    let read = query.root.reads_free_variables();
    lowered
        .free_variables
        .iter()
        .filter(|free_variable| read.contains(&free_variable.id))
        .cloned()
        .collect()
}

fn memo_of(roots: Vec<QueryRoot>, free_variables: &[FreeVariable]) -> Memo {
    let targets = vec![None; roots.len()];
    let memo = Memo::from_queries(&roots, &targets, &data(), free_variables).expect("a valid memo");
    assert_properties_are_monotone(&memo);
    memo
}

fn root_group(memo: &Memo, query_index: usize) -> &MemoGroup {
    match &memo.queries()[query_index].root {
        QueryRoot::Operator(group) => &memo.groups()[group.0 as usize],
        QueryRoot::Scalar(_) => panic!("query {query_index} has a scalar root"),
    }
}

fn index_of(lowered: &Lowered, query_id: &str) -> usize {
    lowered
        .queries
        .iter()
        .position(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no lowered {query_id}"))
}

/// The groups whose expression is a free variable relation, or a `kind` operator.
fn groups_of_kind<'m>(memo: &'m Memo, kind: &str) -> Vec<&'m MemoGroup> {
    memo.groups()
        .iter()
        .filter(|group| {
            let json = serde_json::to_value(&group.expression).unwrap();
            json.pointer(&format!("/NonASAP/{kind}")).is_some()
        })
        .collect()
}

fn group(memo: &Memo, id: MemoGroupId) -> &MemoGroup {
    &memo.groups()[id.0 as usize]
}

/// R0 and the union rule hold on every group (T29): its `reads_free_variables` is
/// its own expression's free variables unioned with its input groups', so a
/// child's set is a subset of its parent's; its binding time is at least
/// every input group's.
fn assert_properties_are_monotone(memo: &Memo) {
    for (index, g) in memo.groups().iter().enumerate() {
        let mut expected = g.expression.own_free_variables();
        for child in g.expression.children() {
            let child = group(memo, *child);
            expected.extend(child.group_properties.reads_free_variables.iter().cloned());
            assert!(
                child.group_properties.binding_time <= g.group_properties.binding_time,
                "group {index}: an input binds later"
            );
        }
        assert_eq!(
            g.group_properties.reads_free_variables, expected,
            "group {index}"
        );
    }
}

// ── 2.1 IR shapes ───────────────────────────────────────────────────────

pub(super) fn scan(table: &str) -> Rc<OperatorNode> {
    Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: table.into(),
            },
            predicates: vec![],
            schema: table_schema(),
        }))
        .unwrap(),
    )
}

pub(super) fn join(
    kind: JoinKind,
    pred: ScalarExpr,
    left: Rc<OperatorNode>,
    right: Rc<OperatorNode>,
) -> Rc<OperatorNode> {
    Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Join {
            kind,
            pred: Predicate(pred),
            left,
            right,
        }))
        .expect("the join derives a schema"),
    )
}

/// `auth ⋉ Y on host`: `host` (1) against the free variable relation's `host`,
/// column `WIDTH` of the concatenated schema.
fn auth_semi_join_y(y: &str) -> Rc<OperatorNode> {
    join(
        JoinKind::Semi,
        compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
        scan("auth"),
        free_variable_relation(y, &host_schema()),
    )
}

/// T3. A free variable relation is a leaf of its declared schema, every column
/// non-null (the binder drops NULLs, A11), a relation, never a scan.
#[test]
fn a_free_variable_relation_is_a_leaf_of_its_declared_non_null_schema() {
    let relation = free_variable_relation("triage.Y", &host_schema());
    assert_eq!(relation.schema, host_schema());
    assert!(relation.schema.fields.iter().all(|f| !f.nullable));
    assert_eq!(relation.result_kind, OperatorResultKind::Relation);
    assert!(relation.operator.children().is_empty());
    assert_eq!(
        OperatorNode::new(relation.operator.clone()).unwrap().schema,
        host_schema(),
        "the derived schema is the declared one"
    );
    assert!(relation.scanned_sources().is_empty());
}

/// T4. `Join{Semi, host = Y.host, Scan(auth), Y}` validates; its output is
/// the left schema with the time index kept, so a `TimeRange` validates
/// above it.
#[test]
fn a_semi_join_over_a_free_variable_relation_validates_under_a_time_range() {
    let semi = auth_semi_join_y("triage.Y");
    assert_eq!(semi.schema, table_schema());
    assert_eq!(semi.schema.time_index, Some(0));
    let window = Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(600)),
            kind: TimeRangeKind::Range,
            child: semi,
        }))
        .expect("a window over the semi-join"),
    );
    window.validate_structure().expect("valid");
}

/// T5. The IR-only shapes (A12): a per-key threshold
/// `host = Y.host AND bytes > Y.thresh` and a tuple IN
/// `(host, dst) IN $Y` both validate.
#[test]
fn a_per_key_threshold_and_a_tuple_in_are_expressible() {
    let thresholds = Schema::new(vec![
        Field::plain("host", DataType::Utf8, false),
        Field::plain("thresh", DataType::Float64, false),
    ]);
    let per_key = join(
        JoinKind::Semi,
        ScalarExpr::BoolAnd(vec![
            compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
            compare(column(BYTES), CompareOpKind::Gt, column(WIDTH + 1)),
        ]),
        scan("auth"),
        free_variable_relation("t.Y", &thresholds),
    );
    per_key.validate_structure().expect("per-key threshold");
    let pairs = Schema::new(vec![
        Field::plain("host", DataType::Utf8, false),
        Field::plain("dst", DataType::Utf8, false),
    ]);
    let tuple = join(
        JoinKind::Semi,
        ScalarExpr::BoolAnd(vec![
            compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
            compare(column(DST), CompareOpKind::Eq, column(WIDTH + 1)),
        ]),
        scan("auth"),
        free_variable_relation("t.Y", &pairs),
    );
    tuple.validate_structure().expect("tuple IN");
}

// ── 2.3 Lowering with free variables ──────────────────────────────────────────

/// T11. `host IN $Y` lowers to `Join{Semi, auth.host = Y.host, .., Y}`
/// with no IN-list left, and `Y` is declared as a relation of `[host
/// Utf8]`, at most 3 rows (q1's LIMIT 3), bound by q1's host column. q1's
/// result is a top-k, `[c, host]` (M1's binder tests), so that is column 1;
/// ranked by `count(*)` over every `flows` row, it holds the heaviest hosts.
#[tokio::test]
async fn an_in_list_free_variable_lowers_to_a_semi_join() {
    let p = with_free_variables("triage", &format!("{TRIAGE_Q1}\n{TRIAGE_Q2}")).await;
    let q2 = query(&p, "q2");
    let joins = joins_over(&q2.root, "triage.Y");
    assert_eq!(joins.len(), 1, "{:#?}", q2.root);
    let (kind, pred, left, _) = join_parts(&joins[0]);
    assert_eq!(kind, JoinKind::Semi);
    assert!(
        is_comparison(pred, HOST, CompareOpKind::Eq, left.schema.fields.len()),
        "{pred:?}"
    );
    assert_eq!(left.scanned_sources().len(), 1);
    assert!(
        !serde_json::to_string(&q2.root).unwrap().contains("InList"),
        "an IN-list is left beside the join"
    );
    assert_eq!(
        free_variables_of(&p, q2),
        vec![FreeVariable {
            id: id("triage.Y"),
            domain: FreeVariableDomain::Relation {
                schema: host_schema(),
                max_rows: 3,
                expected_rows: None,
                holds_heaviest_values: true,
            },
            bound_by: FreeVariableSource::Upstream {
                query_index: 0,
                output_positions: vec![1],
            },
        }]
    );
    assert!(free_variables_of(&p, query(&p, "q1")).is_empty());
}

/// No plan of any lowering fixture, in any planning mode, holds a query
/// parameter.
#[tokio::test]
async fn no_sentinel_or_query_parameter_reaches_any_plan() {
    // `max(host)` (q0 of `H_Q0`) has no update the executor runs over Utf8,
    // so that fixture does not install (ProjectASAP/ASAPPlanner#1622); its free variables plan as `THR_GT`'s
    // do.
    for (name, text) in lowering_fixtures()
        .into_iter()
        .filter(|(_, text)| !text.contains("max(host)"))
    {
        let intents = parse_intents(&intent_text(name, &text)).expect("a well-formed intent");
        for mode in MODES {
            let (plan, _) = plan_in_mode(
                &intents,
                &catalog(),
                &data(),
                PlanningModels::builtin(),
                mode,
            )
            .await
            .unwrap_or_else(|error| panic!("{mode:?} {text}: {error}"));
            for node in &plan.plan.dag.nodes {
                let payload = serde_json::to_value(&node.payload).unwrap();
                assert!(
                    !payload.to_string().contains("QueryParameter"),
                    "{mode:?} {text}: {payload}"
                );
            }
        }
    }
}

/// Every supported shape of T11 to T21, as (intent name, queries).
fn lowering_fixtures() -> Vec<(&'static str, String)> {
    vec![
        ("triage", format!("{TRIAGE_Q1}\n{TRIAGE_Q2}")),
        (
            "triage",
            format!(
                "{TRIAGE_Q1}\n{}",
                TRIAGE_Q2.replace("host IN $Y", "host NOT IN $Y")
            ),
        ),
        ("thr", format!("{THR_Q1}\n{THR_GT}")),
        ("thr", format!("{THR_Q1}\n{THR_LT_WRITTEN_LEFT}")),
        ("thr", format!("{H_Q0}\n{H_EQ}")),
        ("thr", format!("{THR_Q1}\n{HAVING_T}")),
        ("triage", format!("{TRIAGE_Q1}\n{SAME_Y_TWICE}")),
        (
            "w",
            "q5 EVERY 10s: SELECT host, sum(bytes) FROM flows
             WHERE ts > $now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.4}
             GROUP BY host REQUIRE EXACT;"
                .to_string(),
        ),
    ]
}

/// T13. `host NOT IN $Y` lowers to an anti-join over a non-null relation.
#[tokio::test]
async fn not_in_lowers_to_an_anti_join() {
    let p = with_free_variables(
        "triage",
        &format!(
            "{TRIAGE_Q1}\n{}",
            TRIAGE_Q2.replace("host IN $Y", "host NOT IN $Y")
        ),
    )
    .await;
    let q2 = query(&p, "q2");
    let joins = joins_over(&q2.root, "triage.Y");
    assert_eq!(joins.len(), 1);
    assert_eq!(join_parts(&joins[0]).0, JoinKind::Anti);
    let relations = free_variable_relations_in(&q2.root);
    assert_eq!(relations.len(), 1);
    assert!(relations[0].2.fields.iter().all(|f| !f.nullable));
}

const THR_GT: &str = "q2: SELECT count(*) AS n FROM auth WHERE bytes > $T REQUIRE EXACT;";
const THR_LT_WRITTEN_LEFT: &str =
    "q2: SELECT count(*) AS n FROM auth WHERE $T < bytes REQUIRE EXACT;";
const H_Q0: &str = "q0 EVERY 10s: ($H) := SELECT max(host) AS x FROM flows REQUIRE EXACT;";
const H_EQ: &str = "q2: SELECT count(*) AS n FROM auth WHERE host = $H REQUIRE EXACT;";

/// T14. A comparison free variable is a semi-join with a one-row relation:
/// `bytes > T.m` whichever side `$T` is written on, `host = H.x`.
#[tokio::test]
async fn comparison_free_variables_lower_to_one_row_semi_joins() {
    for (binder, reader, free_variable, column_name, data_type, op, left_column) in [
        (
            THR_Q1,
            THR_GT,
            "thr.T",
            "m",
            DataType::Float64,
            CompareOpKind::Gt,
            BYTES,
        ),
        (
            THR_Q1,
            THR_LT_WRITTEN_LEFT,
            "thr.T",
            "m",
            DataType::Float64,
            CompareOpKind::Gt,
            BYTES,
        ),
        (
            H_Q0,
            H_EQ,
            "thr.H",
            "x",
            DataType::Utf8,
            CompareOpKind::Eq,
            HOST,
        ),
    ] {
        let p = with_free_variables("thr", &format!("{binder}\n{reader}")).await;
        let q2 = query(&p, "q2");
        let joins = joins_over(&q2.root, free_variable);
        assert_eq!(joins.len(), 1, "{reader}");
        let (kind, pred, left, _) = join_parts(&joins[0]);
        assert_eq!(kind, JoinKind::Semi);
        assert!(
            is_comparison(pred, left_column, op, left.schema.fields.len()),
            "{reader}: {pred:?}"
        );
        assert_eq!(
            free_variables_of(&p, q2)[0].domain,
            FreeVariableDomain::Relation {
                schema: Schema::new(vec![Field::plain(column_name, data_type, false)]),
                max_rows: 1,
                expected_rows: None,
                holds_heaviest_values: false,
            },
            "{reader}"
        );
    }
}

pub(super) const HAVING_T: &str =
    "q2: SELECT user, count(*) AS c FROM auth GROUP BY user HAVING count(*) > $T REQUIRE EXACT;";

/// T15. A free variable in HAVING is a semi-join above the aggregate, over its count
/// column, and the conjunct is gone from `having`.
#[tokio::test]
async fn a_having_free_variable_lowers_above_the_aggregate() {
    let p = with_free_variables("thr", &format!("{THR_Q1}\n{HAVING_T}")).await;
    let q2 = query(&p, "q2");
    let joins = joins_over(&q2.root, "thr.T");
    assert_eq!(joins.len(), 1);
    let (kind, pred, left, _) = join_parts(&joins[0]);
    assert_eq!(kind, JoinKind::Semi);
    let Operator::NonASAP(NonASAPOp::Aggregate { having, .. }) = &left.operator else {
        panic!(
            "the join's left input is not the aggregate: {:?}",
            left.operator
        );
    };
    assert!(having.is_none(), "{having:?}");
    // The aggregate's columns are `user`, then its one measure, the count
    // (Int64), compared as a Float64 with `T.m`, `max(bytes)`.
    assert_eq!(left.schema.fields.len(), 2);
    assert_eq!(
        *pred,
        compare(
            ScalarExpr::Cast {
                expr: Box::new(column(1)),
                to: DataType::Float64,
                try_cast: false,
            },
            CompareOpKind::Gt,
            column(2),
        ),
    );
}

const SAME_Y_TWICE: &str =
    "q2: SELECT count(*) AS n FROM auth WHERE host IN $Y AND dst IN $Y REQUIRE EXACT;";

/// T16. One variable read twice is two semi-joins over one relation, one
/// declared free variable.
#[tokio::test]
async fn one_variable_read_twice_is_one_free_variable_relation() {
    let p = with_free_variables("triage", &format!("{TRIAGE_Q1}\n{SAME_Y_TWICE}")).await;
    let q2 = query(&p, "q2");
    assert_eq!(joins_over(&q2.root, "triage.Y").len(), 2);
    assert_eq!(
        free_variables_of(&p, q2)
            .iter()
            .map(|h| h.id.clone())
            .collect::<Vec<_>>(),
        vec![id("triage.Y")]
    );
}

/// A free variable under `OR` has no semi-join to stand for it: the intent is
/// refused with `UnsupportedFreeVariableShape`, its reason naming `OR`.
#[tokio::test]
async fn unsupported_free_variable_shapes_are_refused_with_their_reason() {
    let text = intent_text(
        "triage",
        &format!(
            "{TRIAGE_Q1}
             q2: SELECT count(*) AS n FROM auth WHERE host IN $Y OR user = 'a' REQUIRE EXACT;"
        ),
    );
    match lowered_text(&text).await {
        Err(IntentError::UnsupportedFreeVariableShape { query_id, reason }) => {
            assert_eq!(query_id, "q2");
            assert!(reason.contains("OR"), "{reason}");
        }
        Err(other) => panic!("another error: {other:?}"),
        Ok(_) => panic!("a free variable under OR was lowered"),
    }
}

/// A choice in a query, its alternatives as values of the free variable at slot
/// `key` (`"k"` of a top-k, `"q"` of a quantile measure).
pub(super) struct ChoiceAt<'a> {
    pub(super) query_id: &'a str,
    pub(super) key: &'a str,
    pub(super) alternatives: Vec<(FreeVariableValue, f64)>,
}

pub(super) const WINDOW_CHOICE: &str = "q5 EVERY 10s: SELECT host, sum(bytes) FROM flows
    WHERE ts > $now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.4} GROUP BY host REQUIRE EXACT;";

/// `queries` (intent `name`) with each query of `choices` as one query
/// reading choice free variable `{query_id}.c0`: its first alternative (`q7#0`) with
/// the slot at `key` replaced by the free variable, the free variable declared with the
/// choice's alternatives. The lowering plans each alternative as its own
/// query; the memo and Pass 2 take a choice free variable directly.
pub(super) async fn with_choice_free_variables(
    name: &str,
    queries: &str,
    choices: &[ChoiceAt<'_>],
) -> Lowered {
    let p = with_free_variables(name, queries).await;
    let mut lowered = Lowered {
        queries: Vec::new(),
        free_variables: p.free_variables.clone(),
    };
    for choice in choices {
        let first = query(&p, &format!("{}#0", choice.query_id));
        let pointer = pointer_to(&first.root, choice.key)
            .unwrap_or_else(|| panic!("no {} in {}", choice.key, choice.query_id));
        let free_variable = format!("{}.c0", choice.query_id);
        lowered.queries.push(LoweredQuery {
            query_id: choice.query_id.to_string(),
            root: with_free_variable(&first.root, &pointer, &free_variable),
        });
        lowered
            .free_variables
            .push(self::choice(&free_variable, choice.alternatives.clone()));
    }
    lowered
}

fn choice(free_variable: &str, alternatives: Vec<(FreeVariableValue, f64)>) -> FreeVariable {
    FreeVariable {
        id: id(free_variable),
        domain: FreeVariableDomain::Choice {
            alternatives: alternatives
                .into_iter()
                .map(|(value, probability)| WeightedValue { value, probability })
                .collect(),
        },
        bound_by: FreeVariableSource::Asker,
    }
}

/// T23 (A3). `$Y` bound in two intents is two free variables, `a.Y` and `b.Y`, and
/// two free variable relation groups in the memo over both.
#[tokio::test]
async fn variables_are_scoped_by_intent() {
    let one = |name: &str| intent_text(name, &format!("{TRIAGE_Q1}\n{TRIAGE_Q2}"));
    let text = format!(
        "{}\n{}",
        one("a"),
        one("b").replace("q1 ", "q3 ").replace("q2:", "q4:")
    );
    let p = lowered_text(&text).await.unwrap();
    let declared: BTreeSet<FreeVariableId> =
        p.free_variables.iter().map(|h| h.id.clone()).collect();
    assert_eq!(declared, ids(&["a.Y", "b.Y"]));
    assert_eq!(groups_of_kind(&memo(&p), "FreeVariableRelation").len(), 2);
}

/// T24 (A8). An upstream's output position is the binder column (found
/// by the select item's name in the plan's result), not the select
/// position: in a top-k `[c, h]`, `$H` is column 1 and `$C` column 0.
#[tokio::test]
async fn an_upstream_position_is_the_binder_column() {
    let p = with_free_variables(
        "t",
        "q1: ($H, $C) := SELECT host AS h, count(*) AS c FROM flows
             GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
         q2: SELECT count(*) AS n FROM auth WHERE host IN $H REQUIRE EXACT;
         q3: SELECT count(*) AS n FROM auth WHERE bytes IN $C REQUIRE EXACT;",
    )
    .await;
    for (reader, position) in [("q2", 1), ("q3", 0)] {
        assert_eq!(
            free_variables_of(&p, query(&p, reader))[0].bound_by,
            FreeVariableSource::Upstream {
                query_index: 0,
                output_positions: vec![position],
            }
        );
    }
}

// ── 2.4 Memo properties ─────────────────────────────────────────────────

/// T25. Per free variable shape, the root reads exactly the free variable, every `Scan` group
/// reads nothing, and the free variable relation group reads its own id.
#[tokio::test]
async fn each_free_variable_shape_is_read_by_its_root_and_its_relation_only() {
    let cases: Vec<(&str, String, &str, &str)> = vec![
        (
            "triage",
            format!("{TRIAGE_Q1}\n{TRIAGE_Q2}"),
            "q2",
            "triage.Y",
        ),
        (
            "triage",
            format!(
                "{TRIAGE_Q1}\n{}",
                TRIAGE_Q2.replace("host IN $Y", "host NOT IN $Y")
            ),
            "q2",
            "triage.Y",
        ),
        ("thr", format!("{THR_Q1}\n{THR_GT}"), "q2", "thr.T"),
        ("thr", format!("{H_Q0}\n{H_EQ}"), "q2", "thr.H"),
        ("thr", format!("{THR_Q1}\n{HAVING_T}"), "q2", "thr.T"),
    ];
    for (name, text, reader, free_variable) in cases {
        let p = with_free_variables(name, &text).await;
        let memo = memo(&p);
        assert_eq!(
            root_group(&memo, index_of(&p, reader))
                .group_properties
                .reads_free_variables,
            ids(&[free_variable]),
            "{text}"
        );
        for scan in groups_of_kind(&memo, "Scan") {
            assert!(
                scan.group_properties.reads_free_variables.is_empty(),
                "{text}"
            );
        }
        for relation in groups_of_kind(&memo, "FreeVariableRelation") {
            assert_eq!(
                relation.group_properties.reads_free_variables,
                ids(&[free_variable]),
                "{text}"
            );
        }
    }
    // The IR-only shapes (T5).
    let per_key = join(
        JoinKind::Semi,
        ScalarExpr::BoolAnd(vec![
            compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
            compare(column(BYTES), CompareOpKind::Gt, column(WIDTH + 1)),
        ]),
        scan("auth"),
        free_variable_relation(
            "t.Y",
            &Schema::new(vec![
                Field::plain("host", DataType::Utf8, false),
                Field::plain("thresh", DataType::Float64, false),
            ]),
        ),
    );
    let memo = memo_of(
        vec![QueryRoot::Operator(per_key.clone())],
        &[relation_free_variable(
            "t.Y",
            &per_key.operator.children()[1].schema,
        )],
    );
    assert_eq!(
        root_group(&memo, 0).group_properties.reads_free_variables,
        ids(&["t.Y"])
    );
}

/// A free variable relation `id` of `schema`, up to 3 rows, bound by query 0.
pub(super) fn relation_free_variable(free_variable: &str, schema: &Schema) -> FreeVariable {
    FreeVariable {
        id: id(free_variable),
        domain: FreeVariableDomain::Relation {
            schema: schema.clone(),
            max_rows: 3,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: FreeVariableSource::Upstream {
            query_index: 0,
            output_positions: (0..schema.fields.len()).collect(),
        },
    }
}

async fn lowered_sql(sql: &str) -> Rc<OperatorNode> {
    lower_sql(sql, &catalog()).await.expect("the SQL lowers")
}

/// The shallowest node of `root` whose operator is `kind`.
fn node_of_kind(root: &Rc<OperatorNode>, kind: &str) -> Rc<OperatorNode> {
    nodes(root)
        .into_iter()
        .find(|node| node.operator.kind_name() == kind)
        .unwrap_or_else(|| panic!("no {kind} in {root:#?}"))
}

/// `node` with its own slot under JSON key `key` (e.g. `range`, under the
/// operator variant `variant`) replaced by a free variable.
fn free_variable_at(
    node: &Rc<OperatorNode>,
    key_path: &str,
    free_variable: &str,
) -> Rc<OperatorNode> {
    let (first, rest) = key_path.split_once('/').unwrap_or((key_path, ""));
    let base = pointer_to(node, first).unwrap_or_else(|| panic!("no {first} in {node:#?}"));
    let pointer = if rest.is_empty() {
        base
    } else {
        format!("{base}/{rest}")
    };
    with_free_variable(node, &pointer, free_variable)
}

/// T26. Every slot field is read by `own_free_variables`: a node with a free variable only
/// in that field reads exactly that free variable; a free variable relation reads its own
/// id; a join over it reads nothing itself.
#[tokio::test]
async fn own_free_variables_covers_every_slot_field() {
    let window = node_of_kind(
        &lowered_sql("SELECT host, sum(bytes) FROM flows WHERE ts > now() - INTERVAL '5 minutes' GROUP BY host").await,
        "TimeRange",
    );
    let limit = node_of_kind(
        &lowered_sql("SELECT host FROM flows LIMIT 5").await,
        "Limit",
    );
    let quantile = node_of_kind(
        &lowered_sql("SELECT approx_percentile_cont(bytes, 0.5) AS p FROM flows").await,
        "Aggregate",
    );
    let top_k =
        lowered_sql("SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT 3")
            .await;
    let top_k = nodes(&top_k)
        .into_iter()
        .find(|n| {
            serde_json::to_value(n.as_ref())
                .unwrap()
                .pointer("/operator/NonASAP/Aggregate/measures/0/kind")
                == Some(&json!("top_k"))
        })
        .expect("a top-k aggregate");
    for (node, key_path) in [
        (&window, "TimeRange/range"),
        (&limit, "Limit/n"),
        (&quantile, "Aggregate/reduction"),
        (&quantile, "Aggregate/measures/0"),
        (&quantile, "Aggregate/measures/0/q"),
        (&top_k, "Aggregate/measures/0/k"),
    ] {
        let with_free_variable = free_variable_at(node, key_path, "x.c0");
        assert_eq!(
            with_free_variable.operator.own_free_variables(),
            ids(&["x.c0"]),
            "{key_path}"
        );
        assert!(
            node.operator.own_free_variables().is_empty(),
            "{key_path} without a free variable"
        );
    }
    let semi = auth_semi_join_y("triage.Y");
    assert!(semi.operator.own_free_variables().is_empty());
    assert_eq!(
        semi.operator.children()[1].operator.own_free_variables(),
        ids(&["triage.Y"])
    );
}

/// T27. A group reads the free variables of the groups its scalars reference: the
/// subquery's group reads `{Y}`, the root `{Y, T}`.
#[tokio::test]
async fn reads_free_variables_unions_inputs_and_scalar_subqueries() {
    let p = with_free_variables(
        "triage",
        &format!(
            "{TRIAGE_Q1}
             q0 EVERY 10s: ($T) := SELECT max(bytes) AS m FROM auth REQUIRE EXACT;
             q2: SELECT count(*) AS n FROM auth
                 WHERE user IN (SELECT user FROM flows WHERE host IN $Y) AND bytes > $T REQUIRE EXACT;"
        ),
    )
    .await;
    let memo = memo(&p);
    assert_eq!(
        root_group(&memo, index_of(&p, "q2"))
            .group_properties
            .reads_free_variables,
        ids(&["triage.Y", "triage.T"])
    );
    assert!(
        memo.groups().iter().any(|g| {
            g.group_properties.reads_free_variables == ids(&["triage.Y"])
                && g.group_properties.scanned_sources.iter().all(|s| {
                    *s == Source::Table {
                        table_ref: "flows".into(),
                    }
                })
        }),
        "no group of the subquery reads exactly {{Y}}"
    );
}

/// T28 (A10). Binding times: `Planning` for `VALUES`, `Ingestion` for a
/// scan and a window over `now()`, `Round` above an upstream-bound free variable,
/// `Ask` above an asker-bound one, and `Ask` beats `Round`.
#[tokio::test]
async fn binding_time_is_the_latest_input() {
    assert!(BindingTime::Planning < BindingTime::Ingestion);
    assert!(BindingTime::Ingestion < BindingTime::Round);
    assert!(BindingTime::Round < BindingTime::Ask);
    let bt = |memo: &Memo, index| root_group(memo, index).group_properties.binding_time;

    let values = memo_of(
        vec![QueryRoot::Operator(lowered_sql("SELECT 1 AS one").await)],
        &[],
    );
    assert_eq!(bt(&values, 0), BindingTime::Planning);
    let scanned = memo_of(
        vec![QueryRoot::Operator(
            lowered_sql("SELECT host, count(*) FROM auth WHERE ts > now() - INTERVAL '10 minutes' GROUP BY host").await,
        )],
        &[],
    );
    assert_eq!(bt(&scanned, 0), BindingTime::Ingestion);

    let p = with_free_variables("triage", &format!("{TRIAGE_Q1}\n{TRIAGE_Q2}")).await;
    let triage = memo(&p);
    assert_eq!(bt(&triage, index_of(&p, "q2")), BindingTime::Round);
    for scan in groups_of_kind(&triage, "Scan") {
        assert_eq!(scan.group_properties.binding_time, BindingTime::Ingestion);
    }

    let window_choice = |minutes: u64| ChoiceAt {
        query_id: "q5",
        key: "range",
        alternatives: vec![
            (
                FreeVariableValue::WindowRange(Duration::from_secs(minutes * 60)),
                0.5,
            ),
            (
                FreeVariableValue::WindowRange(Duration::from_secs(3600)),
                0.5,
            ),
        ],
    };
    let p = with_choice_free_variables(
        "w",
        "q5 EVERY 10s: SELECT host, sum(bytes) FROM flows
         WHERE ts > $now - {INTERVAL '5 minutes': 0.5, INTERVAL '1 hour': 0.5} GROUP BY host REQUIRE EXACT;",
        &[window_choice(5)],
    )
    .await;
    assert_eq!(bt(&memo(&p), 0), BindingTime::Ask);

    let both_kinds = TRIAGE_Q2.replace("q2:", "q5:").replace(
        "INTERVAL '10 minutes'",
        "{INTERVAL '10 minutes': 0.5, INTERVAL '1 hour': 0.5}",
    );
    let mut p = with_choice_free_variables(
        "triage",
        &format!("{TRIAGE_Q1}\n{both_kinds}"),
        &[window_choice(10)],
    )
    .await;
    // q1, then q5 reading both free variables.
    let q1 = query(&with_free_variables("triage", TRIAGE_Q1).await, "q1")
        .root
        .clone();
    p.queries.insert(
        0,
        LoweredQuery {
            query_id: "q1".into(),
            root: q1,
        },
    );
    let memo = memo(&p);
    assert_eq!(bt(&memo, index_of(&p, "q5")), BindingTime::Ask);
    // The join with `$Y` sits above the window, whose range the asker
    // picks, so it binds at the later of the two: each ask.
    let joins = groups_of_kind(&memo, "Join");
    assert_eq!(joins.len(), 1);
    assert_eq!(joins[0].group_properties.binding_time, BindingTime::Ask);
    let relations = groups_of_kind(&memo, "FreeVariableRelation");
    assert_eq!(
        relations[0].group_properties.binding_time,
        BindingTime::Round
    );
}

/// T29 (I4, I5). The union rule and monotone binding times hold on every
/// group of memos without free variables too (the helper `memo_of` checks every memo of
/// this file).
#[tokio::test]
async fn properties_are_monotone_on_every_group() {
    for sql in [
        "SELECT host, count(*) FROM auth GROUP BY host",
        "SELECT user, count(*) FROM auth WHERE ts > now() - INTERVAL '10 minutes' AND user IN (SELECT user FROM flows) GROUP BY user",
    ] {
        memo_of(vec![QueryRoot::Operator(lowered_sql(sql).await)], &[]);
    }
    for (name, text) in lowering_fixtures() {
        memo(&with_free_variables(name, &text).await);
    }
}

/// T30 (I2). A subtree without free variables under a query with free variables is
/// shared with queries without free variables: one `Scan(auth)` group reached by both, reading
/// nothing, bound at ingestion.
#[tokio::test]
async fn a_subtree_without_free_variables_is_shared_with_queries_without_them() {
    let p = with_free_variables(
        "triage",
        &format!(
            "{TRIAGE_Q1}\n{TRIAGE_Q2}\nq3 EVERY 10s: SELECT host, count(*) FROM auth GROUP BY host REQUIRE EXACT;"
        ),
    )
    .await;
    let memo = memo(&p);
    let auth_scans: Vec<&MemoGroup> = groups_of_kind(&memo, "Scan")
        .into_iter()
        .filter(|g| {
            g.group_properties.scanned_sources.contains(&Source::Table {
                table_ref: "auth".into(),
            })
        })
        .collect();
    assert_eq!(auth_scans.len(), 1);
    let reached: BTreeSet<usize> = auth_scans[0].reached_by_queries().iter().copied().collect();
    assert!(reached.contains(&index_of(&p, "q2")) && reached.contains(&index_of(&p, "q3")));
    assert!(auth_scans[0]
        .group_properties
        .reads_free_variables
        .is_empty());
    assert_eq!(
        auth_scans[0].group_properties.binding_time,
        BindingTime::Ingestion
    );
}

/// Two readers of one free variable over different windows (10 minutes and 1 hour)
/// share the scan and the free variable relation; the semi-join sits above each
/// window, so there is one join group per window, each bound each round.
#[tokio::test]
async fn a_free_variable_shared_by_two_windows_shares_its_scan_and_relation() {
    let hour = TRIAGE_Q2
        .replace("q2:", "q3:")
        .replace("INTERVAL '10 minutes'", "INTERVAL '1 hour'");
    let p = with_free_variables("triage", &format!("{TRIAGE_Q1}\n{TRIAGE_Q2}\n{hour}")).await;
    let memo = memo(&p);
    let joins = groups_of_kind(&memo, "Join");
    assert_eq!(joins.len(), 2, "one auth ⋉ Y group per window");
    assert!(joins
        .iter()
        .all(|join| join.group_properties.binding_time == BindingTime::Round));
    for shared in [
        groups_of_kind(&memo, "FreeVariableRelation"),
        groups_of_kind(&memo, "Scan")
            .into_iter()
            .filter(|g| {
                g.group_properties.scanned_sources.contains(&Source::Table {
                    table_ref: "auth".into(),
                })
            })
            .collect(),
    ] {
        assert_eq!(shared.len(), 1);
        let reached: BTreeSet<usize> = shared[0].reached_by_queries().iter().copied().collect();
        assert!(reached.contains(&index_of(&p, "q2")) && reached.contains(&index_of(&p, "q3")));
    }
}

fn expressions(memo: &Memo) -> Vec<Value> {
    memo.groups()
        .iter()
        .map(|g| serde_json::to_value(&g.expression).unwrap())
        .collect()
}

/// T32 (I2). What a free variable may hold is not part of the expression: one root
/// with `Y` declared at most 3 or at most 10 rows gives the same groups.
#[test]
fn free_variable_domains_do_not_split_groups() {
    let root = QueryRoot::Operator(auth_semi_join_y("triage.Y"));
    let mut small = relation_free_variable("triage.Y", &host_schema());
    let mut large = small.clone();
    if let FreeVariableDomain::Relation { max_rows, .. } = &mut large.domain {
        *max_rows = 10;
    }
    small.bound_by = FreeVariableSource::Asker;
    large.bound_by = FreeVariableSource::Asker;
    let a = memo_of(vec![root.clone()], &[small]);
    let b = memo_of(vec![root], &[large]);
    assert_eq!(expressions(&a), expressions(&b));
}

/// T33 (I2). Two free variables with equal domains are two groups each: identity is
/// the id, never the domain.
#[test]
fn different_free_variables_with_equal_domains_are_different_groups() {
    let y = auth_semi_join_y("a.Y");
    let z = auth_semi_join_y("a.Z");
    let free_variable = |name: &str| FreeVariable {
        bound_by: FreeVariableSource::Asker,
        ..relation_free_variable(name, &host_schema())
    };
    let memo = memo_of(
        vec![QueryRoot::Operator(y), QueryRoot::Operator(z)],
        &[free_variable("a.Y"), free_variable("a.Z")],
    );
    assert_eq!(groups_of_kind(&memo, "FreeVariableRelation").len(), 2);
    assert_eq!(groups_of_kind(&memo, "Join").len(), 2);
    assert_eq!(groups_of_kind(&memo, "Scan").len(), 1);
}

pub(super) fn window_free_variable(free_variable: &str) -> FreeVariable {
    choice(
        free_variable,
        vec![
            (
                FreeVariableValue::WindowRange(Duration::from_secs(300)),
                0.5,
            ),
            (
                FreeVariableValue::WindowRange(Duration::from_secs(3600)),
                0.5,
            ),
        ],
    )
}

/// T34 (I2). `TimeRange{FreeVariable(W)}` and `TimeRange{Value(5m)}` are two
/// groups, though 5 min is one of `W`'s values.
#[tokio::test]
async fn a_free_variable_and_a_value_are_different_groups() {
    let root = lowered_sql(
        "SELECT host, sum(bytes) FROM flows WHERE ts > now() - INTERVAL '5 minutes' GROUP BY host",
    )
    .await;
    let with_free_variable = free_variable_at(&root, "TimeRange/range", "w.c0");
    let memo = memo_of(
        vec![
            QueryRoot::Operator(root),
            QueryRoot::Operator(with_free_variable),
        ],
        &[window_free_variable("w.c0")],
    );
    assert_eq!(groups_of_kind(&memo, "TimeRange").len(), 2);
}

/// T35 (I6, I7). A free variable no declaration names, a window free variable declared as a
/// quantile level, and a relation declared with another schema are
/// refused.
#[tokio::test]
async fn undeclared_or_mistyped_free_variables_are_refused() {
    let root = lowered_sql(
        "SELECT host, sum(bytes) FROM flows WHERE ts > now() - INTERVAL '5 minutes' GROUP BY host",
    )
    .await;
    let with_free_variable =
        QueryRoot::Operator(free_variable_at(&root, "TimeRange/range", "w.c0"));
    let memo = |free_variables: &[FreeVariable]| {
        Memo::from_queries(
            std::slice::from_ref(&with_free_variable),
            &[None],
            &data(),
            free_variables,
        )
    };
    assert!(
        matches!(memo(&[]), Err(MemoGroupError::UndeclaredFreeVariable(ref h)) if *h == id("w.c0")),
        "{:?}",
        memo(&[]).map(|_| ())
    );
    let quantile = choice("w.c0", vec![(FreeVariableValue::QuantileLevel(0.5), 1.0)]);
    assert!(
        matches!(memo(&[quantile]), Err(MemoGroupError::FreeVariableKindMismatch { ref free_variable, .. }) if *free_variable == id("w.c0")),
    );
    let other_schema = relation_free_variable(
        "triage.Y",
        &Schema::new(vec![Field::plain("host", DataType::Int64, false)]),
    );
    assert!(matches!(
        Memo::from_queries(
            &[QueryRoot::Operator(auth_semi_join_y("triage.Y"))],
            &[None],
            &data(),
            &[other_schema]
        ),
        Err(MemoGroupError::FreeVariableKindMismatch { .. })
    ));
}

/// The memos without free variables T36 compares with their pre-change form: a PromQL
/// rate, an SQL rollup, and the triage intent's binder).
async fn roots_without_free_variables() -> Vec<(&'static str, Vec<QueryRoot>)> {
    let promql: PlanningWorkload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "query_batch": null, "repeating_queries": [{
            "query": "sum by (job) (rate(http_requests_total[5m]))",
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": null,
    }))
    .unwrap();
    let rollup = vec![
        QueryRoot::Operator(
            lowered_sql("SELECT host, user, count(*) FROM auth GROUP BY host, user").await,
        ),
        QueryRoot::Operator(lowered_sql("SELECT host, count(*) FROM auth GROUP BY host").await),
    ];
    let triage = vec![QueryRoot::Operator(
        query(&with_free_variables("triage", TRIAGE_Q1).await, "q1")
            .root
            .clone(),
    )];
    vec![
        (
            "promql_rate",
            lower_promql_query_workload(&promql).expect("PromQL lowers"),
        ),
        ("sql_rollup", rollup),
        ("triage_binder", triage),
    ]
}

const BASELINE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/free_variables_step2_memos_without_free_variables.json"
);

/// T36 (I3, I8). Memos without free variables are unchanged: every group reads no
/// free variable and is bound at ingestion when it scans a source, else at
/// planning; the groups' expressions, in id order, equal the pre-change
/// dump in `tests/fixtures/free_variables_step2_memos_without_free_variables.json` (written from
/// the base branch with `ASAP_WRITE_FREE_VARIABLES_BASELINE=1`).
#[tokio::test]
async fn memos_without_free_variables_are_unchanged() {
    let mut memos = Vec::new();
    let mut dump = serde_json::Map::new();
    for (name, roots) in roots_without_free_variables().await {
        let targets = vec![None; roots.len()];
        let memo = Memo::from_queries(&roots, &targets, &data(), &[]).expect("a valid memo");
        dump.insert(name.to_string(), Value::Array(expressions(&memo)));
        memos.push((name, memo));
    }
    let dump = Value::Object(dump);
    if std::env::var_os("ASAP_WRITE_FREE_VARIABLES_BASELINE").is_some() {
        std::fs::write(BASELINE, serde_json::to_string_pretty(&dump).unwrap()).unwrap();
    }
    let baseline: Value =
        serde_json::from_str(&std::fs::read_to_string(BASELINE).unwrap()).unwrap();
    assert_eq!(dump, baseline);
    for (name, memo) in memos {
        for (index, g) in memo.groups().iter().enumerate() {
            assert!(
                g.group_properties.reads_free_variables.is_empty(),
                "{name} group {index}"
            );
            let expected = if g.group_properties.scanned_sources.is_empty() {
                BindingTime::Planning
            } else {
                BindingTime::Ingestion
            };
            assert_eq!(
                g.group_properties.binding_time, expected,
                "{name} group {index}"
            );
        }
        assert_properties_are_monotone(&memo);
    }
}

// ── 2.5 The planner never plans a free variable ──────────────────────────────────

/// T37 (I9). A free variable that reaches Stages 1 to 3 is refused with an error,
/// never a panic and never read as a value: a semi-join over a free variable
/// relation, and a window whose range is a free variable.
#[tokio::test]
async fn planning_a_free_variable_is_refused_cleanly() {
    let window = lowered_sql(
        "SELECT host, sum(bytes) FROM flows WHERE ts > now() - INTERVAL '5 minutes' GROUP BY host",
    )
    .await;
    let roots = [
        auth_semi_join_y("triage.Y"),
        free_variable_at(&window, "TimeRange/range", "w.c0"),
    ];
    for root in roots {
        let workload: PlanningWorkload = serde_json::from_value(json!({
            "query_workload": {"language": {"sql": "datafusion_sql"}, "query_batch": null, "repeating_queries": [{
                "query": "SELECT 1",
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {},
                "predictability": {"predictable": {"known_at": null}},
            }]},
            "data_workload": serde_json::to_value(data()).unwrap(),
        }))
        .unwrap();
        let parsed = ParsedWorkload::from_roots(workload, vec![QueryRoot::Operator(root)]).unwrap();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            optimize(
                &Stage1ToStage3Pass,
                OptimizationInput::new(&parsed, PlanningModels::builtin()),
            )
            .map(|_| ())
        }));
        let result = outcome.expect("planning a free variable must not panic");
        assert!(result.is_err(), "a free variable was planned");
    }
}

/// T45 (the asker case, design "Free variables bound by the asker"). A row free variable no
/// query of the intent binds is bound by the asker at each ask: `host =
/// $H` with `$H` unbound is a semi-join with a one-row relation of
/// `[host Utf8]`, `max_rows` 1, `expected_rows` 1, bound by `Asker`, and
/// the root's binding time is `Ask`, not `Round`. SIL refuses an unbound
/// variable today (`SilError::UnboundVariable`).
#[tokio::test]
async fn an_unbound_variable_is_a_row_free_variable_the_asker_binds() {
    let p = with_free_variables(
        "a",
        "q2 EVERY 10s: SELECT count(*) AS n FROM auth WHERE host = $H REQUIRE EXACT;",
    )
    .await;
    let q2 = query(&p, "q2");
    let joins = joins_over(&q2.root, "a.H");
    assert_eq!(joins.len(), 1);
    let (kind, pred, left, _) = join_parts(&joins[0]);
    assert_eq!(kind, JoinKind::Semi);
    assert!(
        is_comparison(pred, HOST, CompareOpKind::Eq, left.schema.fields.len()),
        "{pred:?}"
    );
    assert_eq!(
        free_variables_of(&p, q2),
        vec![FreeVariable {
            id: id("a.H"),
            domain: FreeVariableDomain::Relation {
                schema: host_schema(),
                max_rows: 1,
                expected_rows: Some(1),
                holds_heaviest_values: false,
            },
            bound_by: FreeVariableSource::Asker,
        }]
    );
    let memo = memo(&p);
    assert_eq!(
        root_group(&memo, 0).group_properties.binding_time,
        BindingTime::Ask
    );
}

/// T47. `host NOT IN $Y` over a `host` that may be NULL also keeps
/// `host IS NOT NULL`: SQL drops a row whose `host` is NULL, which the
/// anti-join on `host = Y.host` alone would keep.
#[tokio::test]
async fn not_in_over_a_nullable_column_drops_its_nulls() {
    let p = with_free_variables(
        "triage",
        &format!(
            "{TRIAGE_Q1}\nq2: SELECT count(*) AS n FROM events WHERE host NOT IN $Y REQUIRE EXACT;"
        ),
    )
    .await;
    let q2 = query(&p, "q2");
    let joins = joins_over(&q2.root, "triage.Y");
    assert_eq!(joins.len(), 1);
    assert_eq!(join_parts(&joins[0]).0, JoinKind::Anti);
    let not_null = ScalarExpr::IsNotNull(Box::new(column(HOST)));
    let held = nodes(&q2.root).iter().any(|node| match &node.operator {
        Operator::NonASAP(NonASAPOp::Scan { predicates, .. }) => predicates
            .iter()
            .any(|p| p.0.conjuncts().contains(&&not_null)),
        Operator::NonASAP(NonASAPOp::Filter { pred, .. }) => {
            pred.0.conjuncts().contains(&&not_null)
        }
        _ => false,
    });
    assert!(held, "{:#?}", q2.root);
}

/// T48. A variable the asker binds takes the type of the expression it is
/// compared with, even when another variable of the same query is Int64:
/// `bytes > $H` gives a Float64 relation `[bytes]`.
#[tokio::test]
async fn an_asker_variable_takes_the_type_of_its_own_comparison() {
    let p = with_free_variables(
        "a",
        "q1 EVERY 10s: ($P, _) := SELECT port, count(*) AS c FROM packets
             GROUP BY port ORDER BY c DESC LIMIT 3 REQUIRE EXACT;
         q2: SELECT count(*) AS n FROM packets WHERE port IN $P AND bytes > $H REQUIRE EXACT;",
    )
    .await;
    let q2 = query(&p, "q2");
    let asker = free_variables_of(&p, q2)
        .into_iter()
        .find(|free_variable| free_variable.id == id("a.H"))
        .expect("the asker's free variable");
    assert_eq!(
        asker.domain,
        FreeVariableDomain::Relation {
            schema: Schema::new(vec![Field::plain("bytes", DataType::Float64, false)]),
            max_rows: 1,
            expected_rows: Some(1),
            holds_heaviest_values: false,
        }
    );
    assert_eq!(asker.bound_by, FreeVariableSource::Asker);
}

// ── Step 3: sizing a free variable by its largest value ─────────────────────────────

/// Pass 1 and Pass 2 (every listed θ) over the memo of `lowered`, each query
/// with accuracy target `target` (the one its `REQUIRE` clause states),
/// over `data`, with the deployment's measured accuracy `evidence`.
pub(super) fn sized(
    lowered: &Lowered,
    target: AccuracyTarget,
    data: &DataWorkload,
    evidence: &dyn AccuracyEvidence,
) -> LogicalASAPMemoCandidates {
    let targets = vec![target; lowered.queries.len()];
    sized_with_targets(lowered, &targets, data, evidence)
}

/// [`sized`] with one target per query of `lowered`, in its order.
pub(super) fn sized_with_targets(
    lowered: &Lowered,
    targets: &[AccuracyTarget],
    data: &DataWorkload,
    evidence: &dyn AccuracyEvidence,
) -> LogicalASAPMemoCandidates {
    let roots: Vec<QueryRoot> = lowered
        .queries
        .iter()
        .map(|q| QueryRoot::Operator(q.root.clone()))
        .collect();
    let targets: Vec<Option<AccuracyTarget>> = targets.iter().cloned().map(Some).collect();
    passes_1_and_2(&roots, &targets, &lowered.free_variables, data, evidence)
}

/// [`passes_1_and_2`] over the one query `root` under `target` with free variable
/// table `free_variables`, over [`data`], with no measured accuracy.
pub(super) fn passes_over_root(
    root: Rc<OperatorNode>,
    target: AccuracyTarget,
    free_variables: &[FreeVariable],
) -> LogicalASAPMemoCandidates {
    passes_1_and_2(
        &[QueryRoot::Operator(root)],
        &[Some(target)],
        free_variables,
        &data(),
        &NoMeasuredGuarantees,
    )
}

/// Pass 1 and Pass 2 (every listed θ) over the memo of `roots` with
/// `targets` and free variable table `free_variables`, over `data`, with `evidence`; every
/// query every 10 s.
pub(super) fn passes_1_and_2(
    roots: &[QueryRoot],
    targets: &[Option<AccuracyTarget>],
    free_variables: &[FreeVariable],
    data: &DataWorkload,
    evidence: &dyn AccuracyEvidence,
) -> LogicalASAPMemoCandidates {
    passes_1_and_2_serving(
        roots,
        targets,
        free_variables,
        data,
        evidence,
        FreeVariableServing::StaticStates,
    )
}

/// [`passes_1_and_2`] with Pass 2 under `free_variable_serving`.
pub(super) fn passes_1_and_2_serving(
    roots: &[QueryRoot],
    targets: &[Option<AccuracyTarget>],
    free_variables: &[FreeVariable],
    data: &DataWorkload,
    evidence: &dyn AccuracyEvidence,
    free_variable_serving: FreeVariableServing,
) -> LogicalASAPMemoCandidates {
    let memo = Memo::from_queries(roots, targets, data, free_variables).expect("a valid memo");
    let memo = pass1_memo(memo, &[]).expect("Pass 1 runs");
    let entry = QueryWorkloadEntry::from(&RepeatingEntry {
        query: Query("q".into()),
        demand: RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(10_000),
            evaluation_phase: TimestampMs(0),
            requested_fraction: None,
            exclusive_choice: None,
            alternative_index: None,
        },
        requirements: QueryRequirements::default(),
        predictability: Predictability::Predictable { known_at: None },
        range_evaluation: None,
    });
    let mut every_theta = SearchSpacePruning::default();
    every_theta
        .set("threshold_theta", false)
        .expect("a pruning rule");
    generate_logical_asap_memo_candidates(
        memo,
        &vec![entry; roots.len()],
        evidence,
        &[],
        every_theta,
        free_variable_serving,
    )
    .expect("Pass 2 runs")
}

/// The parameters of every build Pass 2 keeps (not pruned).
pub(super) fn kept_parameters(logical: &LogicalASAPMemoCandidates) -> Vec<SketchParams> {
    let pruned: BTreeSet<_> = logical.pruned.iter().map(|p| p.candidate).collect();
    logical
        .memo
        .groups()
        .iter()
        .enumerate()
        .flat_map(|(group, g)| {
            g.candidates
                .iter()
                .enumerate()
                .map(move |(index_in_group, candidate)| {
                    (
                        CandidateForMemoGroupId {
                            group: MemoGroupId(group as u32),
                            index_in_group,
                        },
                        candidate,
                    )
                })
        })
        .filter(|(id, _)| !pruned.contains(id))
        .filter_map(|(_, candidate)| candidate.logical_properties.parameters().cloned())
        .collect()
}

/// T49. A `k` free variable is sized by its largest `k`: Pass 1 builds the top-k as
/// for `LIMIT 50`, so Pass 2's heap check prunes exactly the listed heaps
/// smaller than 50 (the listed sizes are 10, 20, 50, …, 10 000), and for
/// `{3, 20}` those smaller than 20. (Under any target a top-k ranked by
/// estimates accepts no error metric, so the metric rule prunes every heap
/// too; the heap check is the one that names `k`.)
#[tokio::test]
async fn a_top_k_free_variable_prunes_the_heaps_smaller_than_its_largest_k() {
    const HEAPS: [u32; 10] = [10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10_000];
    for (limit, largest) in [("{3: 0.5, 50: 0.5}", 50), ("{3: 0.5, 20: 0.5}", 20)] {
        let p = with_choice_free_variables(
            "w",
            &format!(
                "q7 EVERY 10s: SELECT host, count(*) AS c FROM flows GROUP BY host
                     ORDER BY c DESC LIMIT {limit} REQUIRE EXACT;"
            ),
            &[ChoiceAt {
                query_id: "q7",
                key: "k",
                alternatives: vec![
                    (FreeVariableValue::RowCount(3), 0.5),
                    (FreeVariableValue::RowCount(largest as usize), 0.5),
                ],
            }],
        )
        .await;
        let logical = sized(&p, AccuracyTarget::exact(), &data(), &NoMeasuredGuarantees);
        let heap_size = |candidate: CandidateForMemoGroupId| match logical
            .memo
            .candidate(candidate)
            .logical_properties
            .parameters()
        {
            Some(SketchParams::CmsWithHeap { heap_size, .. }) => Some(*heap_size),
            _ => None,
        };
        let pruned_by_heap_check: BTreeSet<u32> = logical
            .pruned
            .iter()
            .filter(|pruned| {
                pruned.causes.iter().any(|cause| {
                    matches!(cause.root, RootPruneReason::HeapSmallerThanTopK { k, .. } if k == largest as usize)
                })
            })
            .filter_map(|pruned| heap_size(pruned.candidate))
            .collect();
        let expected: BTreeSet<u32> = HEAPS.into_iter().filter(|&h| h < largest).collect();
        assert_eq!(pruned_by_heap_check, expected, "{limit}");
    }
}

/// `data()` with `bytes` declared non-negative, so DDSketch has a
/// guarantee.
fn data_with_non_negative_bytes() -> DataWorkload {
    serde_json::from_value(json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {
            "flows": {"distinct_values_per_label": {"host": 300, "user": 1000},
                      "rows_held": 100_000_000, "column_signs": {"bytes": "non_negative"}},
        },
    }))
    .unwrap()
}

/// A query of a quantile level choice (0.5 or 0.99) with accuracy
/// `require`, a `REQUIRE` clause.
fn quantile_choice(require: &str) -> String {
    format!(
        "q6 EVERY 10s: SELECT approx_percentile_cont(bytes, {{0.5: 0.3, 0.99: 0.7}}) AS p
        FROM flows REQUIRE {require};"
    )
}

/// The levels 0.5 (`p05`) and 0.99 of query `query_id`'s quantile choice.
fn quantile_levels(query_id: &str, p05: f64) -> ChoiceAt<'_> {
    ChoiceAt {
        query_id,
        key: "q",
        alternatives: vec![
            (FreeVariableValue::QuantileLevel(0.5), p05),
            (FreeVariableValue::QuantileLevel(0.99), 1.0 - p05),
        ],
    }
}

/// [`quantile_choice`] as one query `q6` reading its level choice `q6.c0`.
async fn with_quantile_choice(require: &str) -> Lowered {
    with_choice_free_variables(
        "w",
        &quantile_choice(require),
        &[quantile_levels("q6", 0.3)],
    )
    .await
}

/// The KLL `k`s of `kept`, ascending, each once.
fn kll_ks(kept: &[SketchParams]) -> Vec<u32> {
    kept.iter()
        .filter_map(|p| match p {
            SketchParams::Kll { k } => Some(*k),
            _ => None,
        })
        .collect::<BTreeSet<u32>>()
        .into_iter()
        .collect()
}

/// T55. A quantile-level free variable keeps the builds whose guarantee holds for
/// every level: KLL's rank error (`2.296 / k^0.9723`: 0.0199 at k 132,
/// 0.0100 at k 269) and DDSketch's relative error (`alpha`) do not depend
/// on `q`. Under rank 0.01 the kept KLL builds are k 269, 547, 1404 and
/// 2863 and no DDSketch; under relative 0.01 the kept DDSketch builds are
/// alpha 0.01, 0.005, 0.002 and 0.001 and no KLL.
#[tokio::test]
async fn a_quantile_level_free_variable_keeps_the_builds_that_hold_for_every_level() {
    let rank = AccuracyTarget::max_error(0.01)
        .failure_probability(0.05)
        .accuracy_metric(AccuracyMetric::Rank);
    let relative = AccuracyTarget::max_error(0.01)
        .failure_probability(0.05)
        .accuracy_metric(AccuracyMetric::Relative);
    let ddsketch = |kept: &[SketchParams]| -> Vec<f64> {
        kept.iter()
            .filter_map(|p| match p {
                SketchParams::DDSketch { alpha } => Some(*alpha),
                _ => None,
            })
            .collect()
    };
    let p = with_quantile_choice("ERROR rank <= 0.01 DELTA 0.05").await;
    let kept = kept_parameters(&sized(
        &p,
        rank,
        &data_with_non_negative_bytes(),
        &NoMeasuredGuarantees,
    ));
    assert_eq!(kll_ks(&kept), vec![269, 547, 1404, 2863], "rank: {kept:?}");
    assert!(ddsketch(&kept).is_empty(), "rank: {kept:?}");

    let p = with_quantile_choice("ERROR rel <= 0.01 DELTA 0.05").await;
    let kept = kept_parameters(&sized(
        &p,
        relative,
        &data_with_non_negative_bytes(),
        &NoMeasuredGuarantees,
    ));
    let mut alphas = ddsketch(&kept);
    alphas.sort_by(|a, b| b.total_cmp(a));
    alphas.dedup();
    assert_eq!(
        alphas,
        vec![0.01, 0.005, 0.002, 0.001],
        "relative: {kept:?}"
    );
    assert!(kll_ks(&kept).is_empty(), "relative: {kept:?}");
}

/// T67. Measured accuracy is checked at every level of a quantile-level
/// free variable, not only at the largest one Pass 1 sizes the readout by. The
/// deployment measured KLL k = 547 at rank error 0.008 for the 0.99
/// quantile but 0.012 for the 0.5 quantile (δ = 0.01): under rank 0.01 the
/// 0.5 alternative would miss, so k 547 is not kept. k 269, 1404 and 2863
/// have no measurement and keep their theoretical guarantee (0.0100 at
/// k 269), which does not depend on the level.
#[tokio::test]
async fn measured_accuracy_is_checked_at_every_level_of_a_quantile_level_free_variable() {
    let measured_at = |q: f64, error: f64| MeasuredAccuracyEntry {
        sketch: SketchParams::Kll { k: 547 },
        statistic: SketchStatistic::Quantile { q },
        accuracy_metric: AccuracyMetric::Rank,
        trials: 1_000,
        max_distinct_measured: None,
        error_at: vec![ErrorAtFailureProbability {
            failure_probability: 0.01,
            error,
        }],
    };
    let evidence = MeasuredSketchAccuracy {
        entries: vec![measured_at(0.99, 0.008), measured_at(0.5, 0.012)],
    };
    let rank = AccuracyTarget::max_error(0.01)
        .failure_probability(0.05)
        .accuracy_metric(AccuracyMetric::Rank);
    let p = with_quantile_choice("ERROR rank <= 0.01 DELTA 0.05").await;
    let kept = kept_parameters(&sized(&p, rank, &data(), &evidence));
    assert_eq!(kll_ks(&kept), vec![269, 1404, 2863], "{kept:?}");
}

/// T68. A readout two queries share, each reading a quantile-level choice
/// with its own target, gets two required levels, and Pass 2 drops a level
/// only when the builds meeting it are those meeting the stricter one, at
/// every level of the choice. q6 asks rank 0.009 and q8 rank 0.005 (δ
/// 0.05), both over `{0.5, 0.99}`. The deployment measured KLL k = 547 at
/// rank error 0.004 for the 0.99 quantile and 0.008 for the 0.5 quantile
/// (δ 0.01): it meets 0.009 at both levels, and 0.005 only at 0.99.
/// Checked at 0.99 alone, the builds meeting 0.009 and 0.005 would both
/// be k 547, 1404 and 2863, the 0.009 level would be dropped, and k 547
/// pruned at 0.005; checked at both levels they differ, so k 547 (for q6),
/// 1404 and 2863 (0.0020 in theory) are kept, and k 269 (0.0100) is not.
#[tokio::test]
async fn a_level_is_dropped_only_when_its_builds_match_a_stricter_one_at_every_level() {
    let measured_at = |q: f64, error: f64| MeasuredAccuracyEntry {
        sketch: SketchParams::Kll { k: 547 },
        statistic: SketchStatistic::Quantile { q },
        accuracy_metric: AccuracyMetric::Rank,
        trials: 1_000,
        max_distinct_measured: None,
        error_at: vec![ErrorAtFailureProbability {
            failure_probability: 0.01,
            error,
        }],
    };
    let evidence = MeasuredSketchAccuracy {
        entries: vec![measured_at(0.99, 0.004), measured_at(0.5, 0.008)],
    };
    let rank = |max_error: f64| {
        AccuracyTarget::max_error(max_error)
            .failure_probability(0.05)
            .accuracy_metric(AccuracyMetric::Rank)
    };
    let p = with_choice_free_variables(
        "w",
        "q6 EVERY 10s: SELECT approx_percentile_cont(bytes, {0.5: 0.3, 0.99: 0.7}) AS p
            FROM flows REQUIRE ERROR rank <= 0.009 DELTA 0.05;
         q8 EVERY 10s: SELECT approx_percentile_cont(bytes, {0.5: 0.5, 0.99: 0.5}) AS p
            FROM flows REQUIRE ERROR rank <= 0.005 DELTA 0.05;",
        &[quantile_levels("q6", 0.3), quantile_levels("q8", 0.5)],
    )
    .await;
    let kept = kept_parameters(&sized_with_targets(
        &p,
        &[rank(0.009), rank(0.005)],
        &data(),
        &evidence,
    ));
    assert_eq!(kll_ks(&kept), vec![547, 1404, 2863], "{kept:?}");
}
