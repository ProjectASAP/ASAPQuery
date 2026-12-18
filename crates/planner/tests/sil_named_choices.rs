//! Intent-level named choices (`$W := {5m: 0.6, 1h: 0.4};`) and the window
//! shared by a query with a row hole and one without (tests N4, N7 to N9,
//! N12, N13 and S1, S2, S4 of the test plan). Until choice holes are
//! planned, a named choice is one query per alternative (`q1#0`, `q1#1`),
//! every reader of `$W` takes the same alternative in a round, and a
//! variable bound by an alternative is one hole per alternative
//! (`ddos.U#0` bound by `q1#0`). A row hole's semi-join sits above the
//! window, so two readers of one window share its group.

use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use asap_frontend_sil::parse_intents;
use asap_planner::intent::{
    lower_intents_with_holes, plan_intents, IntentPlanningMode, IntentPlanningOptions,
};
use asap_planner::{PlanningModels, SqlCatalog};
use asap_stage0_memo::memo_of_queries;
use asap_types::ir::{HoleId, NonASAPOp, Operator, OperatorNode, QueryRoot, Slot};
use asap_types::stages::Memo;
use asap_types::workload::{DataWorkload, Hole, HoleDomain, HoleSource, RepeatedDemand};
use serde_json::json;

use super::sil_holes::{catalog, data, join_parts, joins_over, nodes, query, with_holes, Lowered};

/// The approved example, all SQL: q1 binds the top 100 users over the last
/// `$W`, q3 counts their flows by host over the same `$W`.
const DDOS: &str = "$W := {5m: 0.6, 1h: 0.4};
q1 EVERY 10s: ($U) := KEYS ~100 SELECT user, count(*) AS c FROM flows
    WHERE ts > $now - $W GROUP BY user ORDER BY c DESC LIMIT 100 REQUIRE EXACT;
q3: SELECT host, count(*) AS c FROM flows
    WHERE user IN $U AND ts > $now - $W GROUP BY host REQUIRE EXACT;";

/// Hole `id`, at most `max_rows` rows of column `column` (Utf8), bound by
/// column `position` of query `query_index`.
fn upstream_hole(
    id: &str,
    column: &str,
    max_rows: u64,
    query_index: usize,
    position: usize,
) -> Hole {
    Hole {
        id: HoleId::new(id),
        domain: HoleDomain::Relation {
            schema: asap_types::ir::schema::Schema::new(vec![
                asap_types::ir::schema::Field::plain(
                    column,
                    asap_types::ir::schema::DataType::Utf8,
                    false,
                ),
            ]),
            max_rows,
            // `KEYS ~100`.
            expected_rows: Some(100),
            holds_heaviest_values: true,
        },
        bound_by: HoleSource::Upstream {
            query_index,
            output_positions: vec![position],
        },
    }
}

/// A window of `secs` seconds, as a `TimeRange.range` serializes.
fn window_of(secs: u64) -> serde_json::Value {
    serde_json::to_value(Slot::Value(Duration::from_secs(secs))).unwrap()
}

fn intent_text(queries: &str) -> String {
    format!("INTENT ddos EVERY 10s;\n{queries}")
}

/// Each entry of `queries`' workload: (text kept short, exclusive choice,
/// alternative index, requested fraction), for the intent's own queries.
async fn demands(queries: &str) -> Vec<(Option<String>, Option<usize>, Option<f64>)> {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    let options = IntentPlanningOptions {
        mode: IntentPlanningMode::IntentOnDemandHoles,
        ..Default::default()
    };
    let lowered = lower_intents_with_holes(&intents, &catalog(), &data(), &options)
        .await
        .expect("the intent lowers");
    lowered
        .parsed
        .query_workload()
        .repeating_queries
        .clone()
        .unwrap()
        .into_iter()
        .map(|entry| match entry.demand {
            RepeatedDemand::FixedIntervalAt {
                requested_fraction,
                exclusive_choice,
                alternative_index,
                ..
            } => (exclusive_choice, alternative_index, requested_fraction),
            other => panic!("{other:?}"),
        })
        .collect()
}

fn close(a: Option<f64>, b: f64) -> bool {
    a.is_some_and(|a| (a - b).abs() < 1e-12)
}

/// N4. The four alternatives are one exclusive choice `ddos.W`, indexed by
/// `$W`'s alternative, each asked at its alternative's chance: q3#i runs
/// with q1#i, so it is not asked at 0.6 × 0.6. A trigger rate of 0.1 on q3
/// scales q3's alternatives only.
#[tokio::test]
async fn readers_of_one_choice_take_the_same_alternative() {
    for (q3_rate, q3_fractions) in [("", [0.6, 0.4]), ("WITH RATE 0.1 ", [0.06, 0.04])] {
        let queries = DDOS.replace("q3: ", &format!("q3: {q3_rate}"));
        let entries = demands(&queries).await;
        assert_eq!(entries.len(), 4, "{entries:?}");
        for (entry, (index, fraction)) in entries.iter().zip([
            (0, 0.6),
            (1, 0.4),
            (0, q3_fractions[0]),
            (1, q3_fractions[1]),
        ]) {
            assert_eq!(entry.0.as_deref(), Some("ddos.W"), "{entries:?}");
            assert_eq!(entry.1, Some(index), "{entries:?}");
            assert!(close(entry.2, fraction), "{entries:?}");
        }
    }
}

/// N4b. A reader of a named choice with a second upstream outside the
/// choice: q3#0 runs when `$W` takes 5m (0.6) and q5 binds `$X` (0.5 of the
/// rounds, independent of `$W`), so 0.6 × 0.5 = 0.3; q3#1 0.4 × 0.5 = 0.2.
#[tokio::test]
async fn a_named_choice_reader_with_another_upstream_multiplies_its_chance() {
    let queries = format!(
        "{DDOS}
q0 EVERY 10s: ($T) := SELECT max(bytes) AS t FROM flows REQUIRE EXACT;
q5: ($X) := WITH RATE 0.5 SELECT max(bytes) AS x FROM flows WHERE bytes < $T REQUIRE EXACT;"
    )
    .replace(
        "WHERE user IN $U AND",
        "WHERE user IN $U AND bytes > $X AND",
    );
    let intents = parse_intents(&intent_text(&queries)).expect("a well-formed intent");
    let lowered = lower_intents_with_holes(
        &intents,
        &catalog(),
        &data(),
        &IntentPlanningOptions {
            mode: IntentPlanningMode::IntentOnDemandHoles,
            ..Default::default()
        },
    )
    .await
    .expect("the intent lowers");
    let entries = lowered
        .parsed
        .query_workload()
        .repeating_queries
        .clone()
        .unwrap();
    let fraction = |id: &str| {
        let index = lowered
            .intent_rounds
            .iter()
            .flat_map(|round| &round.queries)
            .find(|q| q.query_id == id)
            .unwrap_or_else(|| panic!("no {id}"))
            .query_index;
        match &entries[index].demand {
            RepeatedDemand::FixedIntervalAt {
                requested_fraction, ..
            } => *requested_fraction,
            other => panic!("{other:?}"),
        }
    };
    assert!(close(fraction("q3#0"), 0.3), "{:?}", fraction("q3#0"));
    assert!(close(fraction("q3#1"), 0.2), "{:?}", fraction("q3#1"));
    assert!(close(fraction("q5"), 0.5), "{:?}", fraction("q5"));
}

/// N7. A named choice is one query per alternative, each reader taking
/// the alternative's window (`q1#0` and `q3#0` 5 minutes, `q1#1` and
/// `q3#1` 1 hour), and `$U`, bound by each alternative of q1, one hole per
/// alternative: `ddos.U#0` bound by `q1#0` (entry 0), `ddos.U#1` by `q1#1`
/// (entry 1), each the top 100 users. No choice hole is declared.
#[tokio::test]
async fn a_named_choice_is_one_query_per_alternative() {
    let p = with_holes("ddos", DDOS).await;
    for (id, secs) in [("q1#0", 300), ("q3#0", 300), ("q1#1", 3600), ("q3#1", 3600)] {
        assert_eq!(
            window_ranges(&query(&p, id).root),
            [window_of(secs)],
            "{id}"
        );
    }
    assert_eq!(
        p.holes,
        [
            upstream_hole("ddos.U#0", "user", 100, 0, 1),
            upstream_hole("ddos.U#1", "user", 100, 1, 1),
        ]
    );
    for index in [0, 1] {
        assert_eq!(
            joins_over(
                &query(&p, &format!("q3#{index}")).root,
                &format!("ddos.U#{index}")
            )
            .len(),
            1
        );
    }
}

/// Each `TimeRange.range` of `root`, as JSON.
fn window_ranges(root: &Rc<OperatorNode>) -> Vec<serde_json::Value> {
    nodes(root)
        .iter()
        .filter_map(|node| match &node.operator {
            Operator::NonASAP(NonASAPOp::TimeRange { range, .. }) => {
                Some(serde_json::to_value(range).unwrap())
            }
            _ => None,
        })
        .collect()
}

/// `requests_total` (300 hosts) and `logins_total` (300 hosts, 1000 users),
/// counters sampled every second.
fn promql_data() -> DataWorkload {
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

/// The PromQL variant: q1 binds `$H` over `[$W]`, q2 reads `$H` over `[$W]`.
const WEB: &str = r#"$W := {5m: 0.6, 1h: 0.4};
q1 EVERY 10s: ($H) := KEYS ~100
    PROMQL topk(100, sum by (host) (rate(requests_total[$W]))) REQUIRE EXACT;
q2: PROMQL sum by (user) (rate(logins_total{host=~"$H"}[$W])) REQUIRE EXACT;"#;

async fn promql_with_holes(queries: &str) -> Lowered {
    let intents = parse_intents(&format!("INTENT web EVERY 10s;\n{queries}")).unwrap();
    lower_intents_with_holes(
        &intents,
        &SqlCatalog::new(),
        &promql_data(),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent lowers with holes")
    .into()
}

/// N8. A named choice in a PromQL range selector is one query per
/// alternative, and `$H`, bound by each alternative of q1, one hole per
/// alternative (`web.H#0`, `web.H#1`).
#[tokio::test]
async fn a_named_choice_in_promql_is_one_query_per_alternative() {
    let p = promql_with_holes(WEB).await;
    for (id, secs) in [("q1#0", 300), ("q2#0", 300), ("q1#1", 3600), ("q2#1", 3600)] {
        assert!(
            window_ranges(&query(&p, id).root).contains(&window_of(secs)),
            "{id}"
        );
    }
    let ids: Vec<&str> = p.holes.iter().map(|hole| hole.id.0.as_str()).collect();
    assert_eq!(ids, ["web.H#0", "web.H#1"]);
}

/// N9. A named number choice in `LIMIT` is one query per row count.
#[tokio::test]
async fn a_named_number_choice_is_one_query_per_row_count() {
    let p = with_holes(
        "ddos",
        "$K := {10: 0.5, 100: 0.5};
q1 EVERY 10s: SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT $K REQUIRE EXACT;",
    )
    .await;
    let ids: Vec<&str> = p.queries.iter().map(|q| q.query_id.as_str()).collect();
    assert_eq!(ids, ["q1#0", "q1#1"]);
    assert!(p.holes.is_empty());
}

/// N12. The example plans in each mode; each round lists q1's and q3's
/// alternatives with the choice variable, and q3#i reads `ddos.U#i`, which
/// the plan installs bound by q1#i.
#[tokio::test]
async fn the_named_choice_intent_plans_in_every_mode() {
    let intents = parse_intents(&intent_text(DDOS)).unwrap();
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let (planned, _) = plan_intents(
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
        .unwrap_or_else(|error| panic!("{mode:?}: {error}"));
        let queries: Vec<_> = planned
            .intent_rounds
            .iter()
            .flat_map(|round| &round.queries)
            .collect();
        for index in [0, 1] {
            let q3 = queries
                .iter()
                .find(|q| q.query_id == format!("q3#{index}"))
                .expect("q3's alternative");
            let choice = q3.exclusive_choice.as_ref().expect("an alternative");
            assert_eq!(choice.choice_variable.as_deref(), Some("W"), "{mode:?}");
            assert_eq!(choice.alternative_index, index, "{mode:?}");
            let hole = HoleId::new(format!("ddos.U#{index}"));
            assert_eq!(q3.holes, std::slice::from_ref(&hole), "{mode:?}");
            let q1 = queries
                .iter()
                .find(|q| q.query_id == format!("q1#{index}"))
                .expect("q1's alternative");
            let installed = planned
                .plan
                .holes
                .iter()
                .find(|installed| installed.id == hole)
                .expect("installed");
            assert!(
                matches!(&installed.bound_by, HoleSource::Upstream { query_index, .. } if *query_index == q1.query_index),
                "{mode:?}: {installed:?}"
            );
        }
    }
}

/// The cost per second of `queries` planned jointly under cost model 1.
async fn cost(queries: &str) -> f64 {
    let intents = parse_intents(&intent_text(queries)).unwrap();
    let (_, report) = plan_intents(
        &intents,
        &catalog(),
        &data(),
        PlanningModels::builtin(),
        &IntentPlanningOptions {
            mode: IntentPlanningMode::IntentOnDemandHoles,
            ..Default::default()
        },
    )
    .await
    .expect("the intent plans");
    report.cost_per_second.expect("cost model 1")
}

/// N13. Two queries reading one named window cost no more than the same
/// queries each with its own in-place choice of the same windows.
#[tokio::test]
async fn a_shared_choice_costs_no_more_than_independent_choices() {
    let shared = "$W := {5m: 0.6, 1h: 0.4};
q1 EVERY 10s: SELECT user, count(*) AS c FROM flows WHERE ts > $now - $W GROUP BY user REQUIRE EXACT;
q3 EVERY 10s: SELECT host, count(*) AS c FROM flows WHERE ts > $now - $W GROUP BY host REQUIRE EXACT;";
    let independent = shared.replace("$W := {5m: 0.6, 1h: 0.4};\n", "").replace(
        "$now - $W",
        "$now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.4}",
    );
    let (shared, independent) = (cost(shared).await, cost(&independent).await);
    assert!(shared <= independent, "{shared} > {independent}");
}

/// The memo of every query lowered with holes.
fn memo(p: &Lowered, data: &DataWorkload) -> Memo {
    let roots: Vec<QueryRoot> = p
        .queries
        .iter()
        .map(|q| QueryRoot::Operator(q.root.clone()))
        .collect();
    memo_of_queries(&roots, &vec![None; roots.len()], data, &p.holes).expect("a valid memo")
}

/// S1. q3's semi-join with `$U` sits above its window: q3#0 is
/// `… Semi(TimeRange(5 minutes, Scan flows), HoleRelation ddos.U#0)`.
#[tokio::test]
async fn a_hole_join_sits_above_the_window() {
    let p = with_holes("ddos", DDOS).await;
    let joins = joins_over(&query(&p, "q3#0").root, "ddos.U#0");
    assert_eq!(joins.len(), 1);
    let (_, _, left, _) = join_parts(&joins[0]);
    let Operator::NonASAP(NonASAPOp::TimeRange { range, child, .. }) = &left.operator else {
        panic!(
            "the join's left input is not the window: {:?}",
            left.operator
        );
    };
    assert_eq!(*range, Slot::Value(Duration::from_secs(300)));
    assert!(matches!(
        child.operator,
        Operator::NonASAP(NonASAPOp::Scan { .. })
    ));
}

/// S2. The ddos memo has one `TimeRange` group over `Scan flows` per
/// window, each read by the alternatives taking it: 5 minutes by q1#0 and
/// q3#0 (entries 0, 2), 1 hour by q1#1 and q3#1 (entries 1, 3). In-place
/// choices of the same windows give the same two groups.
#[tokio::test]
async fn the_ddos_readers_share_one_time_range_group_per_window() {
    let p = with_holes("ddos", DDOS).await;
    let memo = memo(&p, &data());
    let windows: Vec<_> = time_range_groups(&memo);
    assert_eq!(windows.len(), 2, "{windows:?}");
    let reached: BTreeSet<BTreeSet<usize>> = windows
        .iter()
        .map(|&window| {
            memo.groups()[window]
                .reached_by_queries()
                .iter()
                .copied()
                .collect()
        })
        .collect();
    assert_eq!(
        reached,
        BTreeSet::from([BTreeSet::from([0, 2]), BTreeSet::from([1, 3])])
    );

    let in_place = with_holes(
        "ddos",
        "q1 EVERY 10s: SELECT user, count(*) AS c FROM flows
    WHERE ts > $now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.4} GROUP BY user REQUIRE EXACT;
q3 EVERY 10s: SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - {INTERVAL '5 minutes': 0.6, INTERVAL '1 hour': 0.4} GROUP BY host REQUIRE EXACT;",
    )
    .await;
    assert_eq!(time_range_groups(&memo_of(&in_place)).len(), 2);
}

fn memo_of(p: &Lowered) -> Memo {
    memo(p, &data())
}

/// The groups whose expression is a `TimeRange`.
fn time_range_groups(memo: &Memo) -> Vec<usize> {
    (0..memo.groups().len())
        .filter(|&g| {
            matches!(
                memo.groups()[g].expression,
                Operator::NonASAP(NonASAPOp::TimeRange { .. })
            )
        })
        .collect()
}

/// S4. A PromQL label hole's semi-join sits above the range selector's
/// window too.
#[tokio::test]
async fn promql_label_holes_sit_above_the_range_selector() {
    let p = promql_with_holes(
        r#"q1 EVERY 10s: ($H) := KEYS ~100
    PROMQL topk(100, sum by (host) (rate(requests_total[5m]))) REQUIRE EXACT;
q2: PROMQL sum by (user) (rate(logins_total{host=~"$H"}[5m])) REQUIRE EXACT;"#,
    )
    .await;
    let joins = joins_over(&query(&p, "q2").root, "web.H");
    assert_eq!(joins.len(), 1);
    let (_, _, left, _) = join_parts(&joins[0]);
    assert!(
        matches!(
            left.operator,
            Operator::NonASAP(NonASAPOp::TimeRange { .. })
        ),
        "{:?}",
        left.operator
    );
}
