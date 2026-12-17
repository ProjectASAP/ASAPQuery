//! SIL free variables in PromQL queries (tests R1 to R6 of the test plan).
//! A query written `PROMQL <text>` is a PromQL query. Its free variables
//! stand at two positions: a label matcher's value set
//! (`{host=~"$H"}`, a row hole bound by an upstream query) and a range or
//! offset duration written as a weighted choice
//! (`[{5m: 0.6, 1h: 0.4}]`, a choice hole). The lowering with holes
//! restores them as the SQL path does: a semi-join with the hole's
//! `HoleRelation`, and `Slot::Hole` at the duration.
//!
//! Expected values are written by hand from the SIL text, never computed by
//! the code under test.

use std::rc::Rc;
use std::time::Duration;

use asap_frontend_sil::{parse_intents, HolePosition, SilError};
use asap_planner::intent::{
    lower_intents, lower_intents_with_holes, plan_intents, IntentError, IntentPlanningMode,
    IntentPlanningOptions, IntentsWithHoles,
};
use asap_planner::{plan_installable, FrontendInput, PlanningModels, SqlCatalog, UserInput};
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{HoleId, OperatorNode};
use asap_types::test_support::holes::walk;
use asap_types::workload::{
    DataWorkload, Hole, HoleDomain, HoleSource, HoleValue, PlanningWorkload, QueryLanguage,
    WeightedValue,
};
use serde_json::{json, Value};

use super::sil_holes::{column, compare, holes_of, id, join_parts, joins_over, query};

/// `requests_total`: 300 series, one per host; `logins_total`: 3,000
/// series over 300 hosts and 1,000 users. Counters sampled every second.
fn data() -> DataWorkload {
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

/// `queries` lowered with their holes in the IR.
async fn with_holes(queries: &str) -> IntentsWithHoles {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    let lowered = lower_intents(
        &intents,
        &SqlCatalog::new(),
        &data(),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent lowers");
    lower_intents_with_holes(&intents, &lowered, &SqlCatalog::new())
        .await
        .expect("the lowering with holes runs")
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

fn choice(hole: &str, alternatives: Vec<(HoleValue, f64)>) -> Hole {
    Hole {
        id: HoleId::new(hole),
        domain: HoleDomain::Choice {
            alternatives: alternatives
                .into_iter()
                .map(|(value, probability)| WeightedValue { value, probability })
                .collect(),
        },
        bound_by: HoleSource::Asker,
    }
}

/// R1. `PROMQL` marks a PromQL query, and a weighted choice in a range
/// selector's brackets is one query whose `TimeRange.range` is the
/// choice's hole, with both alternatives and their chances.
#[tokio::test]
async fn a_window_range_choice_is_a_time_range_hole() {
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

    let p = with_holes(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}")).await;
    assert!(p.unsupported.is_empty(), "{:?}", p.unsupported);
    let q2 = query(&p, "q2");
    let ranges = operators_of_kind(&q2.root, "TimeRange");
    assert_eq!(ranges.len(), 1, "{:#?}", q2.root);
    assert_eq!(ranges[0]["range"], json!({"hole": "q2.c0"}));
    assert!(holes_of(&p, q2).contains(&choice(
        "q2.c0",
        vec![
            (HoleValue::WindowRange(Duration::from_secs(300)), 0.6),
            (HoleValue::WindowRange(Duration::from_secs(3600)), 0.4),
        ],
    )));
}

/// R2. `{host=~"$H"}` reads `$H` as a set of values (an IN-list hole) and
/// lowers to a semi-join of the series on `host` with `H`'s relation:
/// `[host Utf8]`, at most 100 rows (q1's top 100), bound by q1's column 1.
/// No regex matcher on `host` is left.
#[tokio::test]
async fn a_label_value_set_is_a_semi_join_with_the_hole_relation() {
    let intents = parse_intents(&intent_text(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}"))).unwrap();
    let q2 = &intents[0].queries[1];
    assert_eq!(q2.holes.len(), 1);
    assert_eq!(q2.holes[0].variable, "H");
    assert_eq!(q2.holes[0].position, HolePosition::InList);

    let p = with_holes(&format!("{Q1_TOP_HOSTS}\n{Q2_LOGINS}")).await;
    let q2 = query(&p, "q2");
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
    assert!(holes_of(&p, q2).contains(&Hole {
        id: id("web.H"),
        domain: HoleDomain::Relation {
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
            max_rows: 100,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: HoleSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    }));
}

/// R3. A weighted choice after `offset` is one query whose time shift's
/// offset is the choice's hole. Needs the offset as a slot (#1609).
#[tokio::test]
#[ignore = "needs TimeShift's offset as a slot (#1609)"]
async fn an_offset_choice_is_a_time_shift_hole() {
    let p = with_holes(
        "q3 EVERY 10s: PROMQL sum(rate(logins_total[5m] offset {5m: 0.5, 1h: 0.5})) REQUIRE EXACT;",
    )
    .await;
    assert!(p.unsupported.is_empty(), "{:?}", p.unsupported);
    let q3 = query(&p, "q3");
    let shifts = operators_of_kind(&q3.root, "TimeShift");
    assert_eq!(shifts.len(), 1, "{:#?}", q3.root);
    assert_eq!(shifts[0]["shift"]["offset_ms"], json!({"hole": "q3.c0"}));
    let declared = serde_json::to_value(&p.holes).unwrap();
    assert_eq!(
        declared,
        json!([{
            "id": "q3.c0",
            "domain": {"Choice": {"alternatives": [
                {"value": {"WindowOffset": {"secs": 300, "nanos": 0}}, "probability": 0.5},
                {"value": {"WindowOffset": {"secs": 3600, "nanos": 0}}, "probability": 0.5},
            ]}},
            "bound_by": "Asker",
        }])
    );
}

/// R4. A free variable anywhere else in a PromQL query is refused by name:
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
            SilError::HoleInNonConstantPosition {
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
    let error = lower_intents(&intents, &catalog, &data(), &Default::default())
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

/// R4b. A quoted `$…` that is not a matcher's value set stays as written:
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
        assert!(q1.holes.is_empty(), "{text}");
        assert!(q1.text_template.contains("$"), "{text}");
    }
}

/// R5. The issue's q2 with its variables bound to values (`$H` to two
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
    let bound = five_minutes.text_with_placeholders(&std::collections::BTreeMap::from([(
        "H".to_string(),
        vec!["web-1".to_string(), "web-2".to_string()],
    )]));
    let written_out = "sum by (user) (rate(logins_total{host=~\"web-1|web-2\"}[5m]))";
    assert_eq!(bound, written_out);

    let alone = parse_intents(&intent_text(&format!(
        "q1 EVERY 10s: PROMQL {bound} REQUIRE EXACT;"
    )))
    .unwrap();
    let (planned, report) = plan_intents(
        &alone,
        &SqlCatalog::new(),
        &data(),
        PlanningModels::builtin(),
        &IntentPlanningOptions {
            mode: IntentPlanningMode::IntentOnDemandHoles,
            ..Default::default()
        },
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

/// R6. The two-query intent (q1 binds `$H`, q2 reads it over a 5-minute
/// window) plans in each of the three modes: q2's bind slot is planned
/// with 100 values and names the query-time plan nodes that read them.
#[tokio::test]
async fn a_two_query_promql_intent_plans_in_every_mode() {
    let queries = format!(
        "{Q1_TOP_HOSTS}
q2: PROMQL sum by (user) (rate(logins_total{{host=~\"$H\"}}[5m])) REQUIRE EXACT;"
    );
    let intents = parse_intents(&intent_text(&queries)).unwrap();
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let (planned, report) = plan_intents(
            &intents,
            &SqlCatalog::new(),
            &data(),
            PlanningModels::builtin(),
            &IntentPlanningOptions {
                mode,
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{mode:?}: {error}"));
        assert!(report.cost_per_second.is_some(), "{mode:?}");
        let q2 = planned
            .intent_rounds
            .iter()
            .flat_map(|round| &round.queries)
            .find(|query| query.query_id == "q2")
            .expect("q2 is in a round");
        assert_eq!(q2.depends_on.len(), 1, "{mode:?}");
        assert_eq!(q2.bind_slots.len(), 1, "{mode:?}");
        assert_eq!(q2.bind_slots[0].planned_value_count, 100, "{mode:?}");
        assert!(!q2.bind_slots[0].plan_node_ids.is_empty(), "{mode:?}");
    }
}
