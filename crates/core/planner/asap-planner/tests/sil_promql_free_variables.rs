//! SIL free variables in PromQL queries. A query written `PROMQL <text>` is
//! a PromQL query. Its free variables stand at two positions: a label
//! matcher's value set (`{host=~"$H"}`, a row free variable bound by an upstream
//! query) and a range or offset duration written as a weighted choice
//! (`[{5m: 0.6, 1h: 0.4}]`, one query per alternative). The lowering with
//! free variables restores a label value set as the SQL path does: a semi-join with
//! the free variable's `FreeVariableRelation`.
//!
//! Expected values are written by hand from the SIL text, never computed by
//! the code under test.

use std::rc::Rc;

use asap_frontend_sil::{parse_intents, FreeVariablePosition, SilError};
use asap_planner::intent::{
    lower_intents_with_free_variables, IntentError, IntentPlanningMode, IntentPlanningOptions,
};
use asap_planner::{plan_installable, FrontendInput, PlanningModels, SqlCatalog, UserInput};
use asap_types::ir::operator::agg_intent::AggIntent;
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{FreeVariableId, NonASAPOp, OperatorNode, Slot};
use asap_types::test_support::free_variables::walk;
use asap_types::workload::{
    DataWorkload, FreeVariable, FreeVariableDomain, FreeVariableSource, PlanningWorkload,
    QueryLanguage,
};
use serde_json::{json, Value};

use super::sil_free_variables::{
    column, compare, free_variables_of, id, join_parts, joins_over, plan_in_mode, query, Lowered,
    MODES,
};
use super::sil_intents::round_query_of;

/// `requests_total`: 300 series, one per host; `logins_total`: 3,000
/// series over 300 hosts and 1,000 users. Counters sampled every second.
pub(super) fn data() -> DataWorkload {
    serde_json::from_value(json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {
            "requests_total": {"series_count": 300, "metric_type": "counter",
                "sample_interval": 1000, "distinct_values_per_label": {"host": 300}},
            "logins_total": {"series_count": 3000, "metric_type": "counter",
                "sample_interval": 1000, "distinct_values_per_label": {"host": 300, "user": 1000}},
        },
    }))
    .unwrap()
}

/// q1 binds `$H` to the 100 busiest hosts. Its result is a top-k,
/// `[topk_100, host]`, so `$H` is its column 1.
const Q1_TOP_HOSTS: &str = "q1 EVERY 10s: ($H) := KEYS ~100
    PROMQL topk(100, sum by (host) (rate(requests_total[5m]))) REQUIRE EXACT;";

/// The issue's q2: logins per user of `$H`'s hosts over a window of 5
/// minutes (asked 60% of the time) or 1 hour (40%).
const Q2_LOGINS: &str =
    "q2: PROMQL sum by (user) (rate(logins_total{host=~\"$H\"}[{5m: 0.6, 1h: 0.4}]))
    REQUIRE EXACT;";

/// `queries` as intent `web`, every 10 s.
fn intent_text(queries: &str) -> String {
    format!("INTENT web EVERY 10s;\n{queries}")
}

/// `queries` (intent `web`) lowered with their free variables in the IR.
pub(super) async fn with_free_variables(queries: &str) -> Lowered {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    lower_intents_with_free_variables(
        &intents,
        &SqlCatalog::new(),
        &data(),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent lowers with free variables")
    .into()
}

/// Every node of `root`'s tree whose operator is `kind`, as JSON.
fn operators_of_kind(root: &Rc<OperatorNode>, kind: &str) -> Vec<Value> {
    let json = serde_json::to_value(root.as_ref()).unwrap();
    let mut found = Vec::new();
    walk(&json, String::new(), &mut |_, value| {
        if let Some(operator) = value.pointer(&format!("/NonASAP/{kind}")) {
            found.push(operator.clone());
        }
    });
    found
}

/// `PROMQL` marks a PromQL query, and a weighted choice in a range
/// selector's brackets is one query per alternative: `q2#0` over 5 minutes,
/// `q2#1` over 1 hour, each reading `$H` through its semi-join; no choice
/// free variable is declared.
#[tokio::test]
async fn a_window_range_choice_is_one_query_per_alternative() {
    let intents = parse_intents(&intent_text(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}")))
        .expect("a PromQL intent parses");
    let queries = &intents[0].queries;
    assert!(queries
        .iter()
        .all(|query| query.language == QueryLanguage::PromQL));
    // q1, then q2's two alternatives.
    assert_eq!(
        queries
            .iter()
            .map(|q| q.query_id.as_str())
            .collect::<Vec<_>>(),
        ["q1", "q2#0", "q2#1"]
    );

    let p = with_free_variables(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}")).await;
    for (alternative, secs) in [("q2#0", 300), ("q2#1", 3600)] {
        let q2 = query(&p, alternative);
        let ranges = operators_of_kind(&q2.root, "TimeRange");
        assert_eq!(ranges.len(), 1, "{:#?}", q2.root);
        assert_eq!(ranges[0]["range"], json!({"secs": secs, "nanos": 0}));
        assert_eq!(joins_over(&q2.root, "web.H").len(), 1, "{alternative}");
    }
    assert!(p
        .free_variables
        .iter()
        .all(|free_variable| matches!(free_variable.domain, FreeVariableDomain::Relation { .. })));
}

/// `{host=~"$H"}` reads `$H` as a set of values (an IN-list free variable) and
/// lowers to a semi-join of the series on `host` with `H`'s relation:
/// `[host Utf8]`, at most 100 rows (q1's top 100), expected 100 (q1's
/// `KEYS ~100`), bound by q1's column 1.
/// No regex matcher on `host` is left.
#[tokio::test]
async fn a_label_value_set_is_a_semi_join_with_the_free_variable_relation() {
    let intents = parse_intents(&intent_text(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}"))).unwrap();
    let q2 = &intents[0].queries[1];
    assert_eq!(q2.free_variables.len(), 1);
    assert_eq!(q2.free_variables[0].variable, "H");
    assert_eq!(q2.free_variables[0].position, FreeVariablePosition::InList);

    let p = with_free_variables(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}")).await;
    let q2 = query(&p, "q2#0");
    let joins = joins_over(&q2.root, "web.H");
    assert_eq!(joins.len(), 1, "{:#?}", q2.root);
    let (kind, pred, left, _) = join_parts(&joins[0]);
    assert_eq!(kind, JoinKind::Semi);
    // `logins_total`'s columns are `[ts, value, host, user]`.
    let host = 2;
    assert_eq!(
        *pred,
        compare(
            column(host),
            CompareOpKind::Eq,
            column(left.schema.fields.len())
        )
    );
    let json = serde_json::to_string(&q2.root).unwrap();
    assert!(!json.contains("Regex"), "a regex matcher is left: {json}");
    assert!(free_variables_of(&p, q2).contains(&FreeVariable {
        id: id("web.H"),
        domain: FreeVariableDomain::Relation {
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
            max_rows: 100,
            expected_rows: Some(100),
            holds_heaviest_values: false,
        },
        bound_by: FreeVariableSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    }));
}

/// A PromQL `topk` ranked by a row count over every row, `topk(100, count
/// by (host) (requests_total))`, binds `$H` to the hosts with the most
/// rows: `holds_heaviest_values` is true. Its plan is the promoted top-k,
/// a `Project` restoring the ranking's columns `[host, count]` over the
/// heavy-hitter `TopK` (`[topk_100, host]`): `$H` is bound by the
/// `Project`'s column 0, which reads the `TopK`'s host.
#[tokio::test]
async fn a_count_ranked_promql_topk_binds_the_heaviest_values_through_its_project() {
    let p = with_free_variables(&format!(
        "q1 EVERY 10s: ($H) := KEYS ~100
            PROMQL topk(100, count by (host) (requests_total)) REQUIRE EXACT;
        {Q2_LOGINS}"
    ))
    .await;
    let q1 = query(&p, "q1");
    let Some(NonASAPOp::Project { child, .. }) = q1.root.non_asap() else {
        panic!("a Project over the promoted top-k: {:#?}", q1.root);
    };
    assert!(
        matches!(child.non_asap(), Some(NonASAPOp::Aggregate { measures, .. })
            if matches!(measures.as_slice(), [Slot::Value(AggIntent::TopK { .. })])),
        "{child:#?}"
    );
    let names: Vec<&str> = q1
        .root
        .schema
        .fields
        .iter()
        .map(|field| field.name.as_str())
        .collect();
    assert_eq!(names, ["host", "count"]);
    let q2 = query(&p, "q2#0");
    assert!(free_variables_of(&p, q2).contains(&FreeVariable {
        id: id("web.H"),
        domain: FreeVariableDomain::Relation {
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
            max_rows: 100,
            expected_rows: Some(100),
            holds_heaviest_values: true,
        },
        bound_by: FreeVariableSource::Upstream {
            query_index: 0,
            output_positions: vec![0],
        },
    }));
}

/// A weighted choice after `offset` is one query per alternative,
/// each with its own time shift.
#[tokio::test]
#[ignore = "needs TimeShift's offset as a slot (#1609)"]
async fn an_offset_choice_is_a_time_shift_per_alternative() {
    let p = with_free_variables(
        "q3 EVERY 10s: PROMQL sum(rate(logins_total[5m] offset {5m: 0.5, 1h: 0.5})) REQUIRE EXACT;",
    )
    .await;
    for (alternative, offset_ms) in [("q3#0", 300_000), ("q3#1", 3_600_000)] {
        let q3 = query(&p, alternative);
        let shifts = operators_of_kind(&q3.root, "TimeShift");
        assert_eq!(shifts.len(), 1, "{:#?}", q3.root);
        assert_eq!(shifts[0]["shift"]["offset_ms"], json!(offset_ms));
    }
}

/// A free variable anywhere else in a PromQL query is refused by name:
/// a metric name, a grouping label, a function, a bare duration, and a
/// label matcher other than `=~`. So is a program mixing SQL and PromQL
/// queries, which plans as one workload of one language.
#[tokio::test]
async fn free_variables_elsewhere_are_refused() {
    for (text, variable) in [
        ("q2: PROMQL sum(rate($m[5m])) REQUIRE EXACT;", "m"),
        (
            "q2: PROMQL sum by ($k) (rate(logins_total[5m])) REQUIRE EXACT;",
            "k",
        ),
        ("q2: PROMQL $f(logins_total[5m]) REQUIRE EXACT;", "f"),
        ("q2: PROMQL sum(rate(logins_total[$W])) REQUIRE EXACT;", "W"),
        (
            "q2: PROMQL sum(rate(logins_total{host=\"$H\"}[5m])) REQUIRE EXACT;",
            "H",
        ),
    ] {
        let error =
            parse_intents(&intent_text(&format!("{Q1_TOP_HOSTS}\n{text}"))).expect_err(text);
        assert_eq!(
            error,
            SilError::FreeVariableInNonConstantPosition {
                query_id: "q2".into(),
                variable: variable.into(),
            },
            "{text}"
        );
    }

    let mixed = intent_text(&format!(
        "{Q1_TOP_HOSTS}\nq3 EVERY 10s: SELECT count(*) AS n FROM flows REQUIRE EXACT;"
    ));
    let intents = parse_intents(&mixed).expect("each query parses alone");
    let catalog = SqlCatalog::new().with_table(
        "flows",
        Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("host", DataType::Utf8, false),
            ],
            0,
            vec![],
        ),
    );
    let error = lower_intents_with_free_variables(&intents, &catalog, &data(), &Default::default())
        .await
        .expect_err("SQL and PromQL in one program");
    assert!(
        matches!(&error, IntentError::MixedQueryLanguages { query_id } if query_id == "q3"),
        "{error}"
    );
}

/// The PromQL workload of one query, every 10 s at phase 0, exact.
fn promql_workload(query: &str) -> PlanningWorkload {
    serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": query,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"max_error": 0.0}},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": data(),
    }))
    .unwrap()
}

/// A quoted `$…` that is not a matcher's value set stays as written:
/// a `label_replace` replacement (`"$1"`) and a regex that names no
/// variable (`=~"$^"`, the empty value).
#[test]
fn a_dollar_outside_a_value_set_is_not_a_variable() {
    for text in [
        r#"q1 EVERY 10s: PROMQL sum by (dst) (label_replace(rate(logins_total[5m]), "dst", "$1", "host", "(.*)")) REQUIRE EXACT;"#,
        r#"q1 EVERY 10s: PROMQL sum(rate(logins_total{host=~"$^"}[5m])) REQUIRE EXACT;"#,
    ] {
        let intents = parse_intents(&intent_text(text)).unwrap_or_else(|e| panic!("{text}: {e}"));
        let q1 = &intents[0].queries[0];
        assert!(q1.free_variables.is_empty(), "{text}");
        assert!(q1.text_template.contains("$"), "{text}");
    }
}

/// The issue's q2 with its variables bound to values (`$H` to two
/// hosts, the window choice to its 5-minute alternative) is the written-out
/// PromQL, and plans, as a SIL intent, to the same plan and cost as the
/// PromQL workload of that text. `$H` is written as the regex of its values,
/// which reads the same rows as exact membership when no value holds a
/// regex metacharacter.
#[tokio::test]
async fn a_bound_query_plans_as_the_written_out_promql() {
    let intents = parse_intents(&intent_text(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}"))).unwrap();
    let five_minutes = intents[0]
        .queries
        .iter()
        .find(|q| q.query_id == "q2#0")
        .expect("the 5-minute alternative");
    let (with_parameter, variables) = five_minutes.text_with_query_parameters();
    assert_eq!(
        with_parameter,
        "sum by (user) (rate(logins_total{host=~\"$1\"}[5m]))"
    );
    assert_eq!(variables, ["H"]);
    let bound = with_parameter.replace("$1", "web-1|web-2");
    let written_out = "sum by (user) (rate(logins_total{host=~\"web-1|web-2\"}[5m]))";
    assert_eq!(bound, written_out);

    let alone = parse_intents(&intent_text(&format!(
        "q1 EVERY 10s: PROMQL {bound} REQUIRE EXACT;"
    )))
    .unwrap();
    let (planned, report) = plan_in_mode(
        &alone,
        &SqlCatalog::new(),
        &data(),
        PlanningModels::builtin(),
        IntentPlanningMode::IntentOnDemandFreeVariables,
    )
    .await
    .expect("a PromQL intent plans");
    let workload = promql_workload(written_out);
    let (plan, written) = plan_installable(UserInput::new(
        &workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .expect("the PromQL workload plans");
    assert_eq!(planned.plan.dag, plan.dag);
    assert_eq!(report.cost_per_second, written.cost_per_second);
}

/// The two-query intent (q1 binds `$H`, q2 reads it over a
/// 5-minute window) plans in each of the three modes: q2 reads free variable
/// `web.H` (at most 100 rows) through a semi-join with its free variable relation.
/// A rate over a counter has no key
/// selection over a kept state (its state is not keyed by the free variable's
/// column alone), so the full intent costs what on-demand free variables cost.
#[tokio::test]
async fn a_two_query_promql_intent_plans_in_every_mode() {
    let queries = format!(
        "{Q1_TOP_HOSTS}
q2: PROMQL sum by (user) (rate(logins_total{{host=~\"$H\"}}[5m])) REQUIRE EXACT;"
    );
    let intents = parse_intents(&intent_text(&queries)).unwrap();
    let mut costs = Vec::new();
    for mode in MODES {
        let (planned, report) = plan_in_mode(
            &intents,
            &SqlCatalog::new(),
            &data(),
            PlanningModels::builtin(),
            mode,
        )
        .await
        .unwrap_or_else(|error| panic!("{mode:?}: {error}"));
        assert!(report.cost_per_second.is_some(), "{mode:?}");
        let q2 = round_query_of(&planned, "q2");
        assert_eq!(
            q2.free_variables,
            [FreeVariableId::new("web.H")],
            "{mode:?}"
        );
        let installed = &planned.plan.free_variables;
        assert_eq!(installed.len(), 1, "{mode:?}");
        let readers = &installed[0].reader_node_ids;
        assert!(!readers.is_empty(), "{mode:?}");
        let dag = &planned.plan.dag;
        assert!(
            dag.nodes.iter().any(|node| {
                serde_json::to_value(&node.payload).unwrap()["NonASAP"]["Join"]["kind"] == "Semi"
                    && node.producers().iter().any(|p| readers.contains(p))
            }),
            "{mode:?}: no semi-join reads the free variable relation"
        );
        costs.push(report.cost_per_second.unwrap());
    }
    // [query at a time, on-demand free variables, full].
    assert!(
        (costs[2] - costs[1]).abs() <= 1e-9 * costs[1],
        "full {} vs on-demand {}",
        costs[2],
        costs[1]
    );
}
