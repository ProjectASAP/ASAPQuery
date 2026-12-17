//! Intent-level named choices (`$W := {5m: 0.6, 1h: 0.4};`) and the window
//! shared by a query with a row hole and one without (tests N4, N7 to N9,
//! N12, N13 and S1, S2, S4 of the test plan). One declaration is one hole
//! (`ddos.W`), every reader of `$W` takes the same alternative in a round,
//! and a row hole's semi-join sits above the window, so two readers of one
//! window share its group.

use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use asap_frontend_sil::parse_intents;
use asap_planner::intent::{
    lower_intents, plan_intents, IntentPlanningMode, IntentPlanningOptions, IntentsWithHoles,
};
use asap_planner::{PlanningModels, SqlCatalog};
use asap_stage0_memo::memo_of_queries;
use asap_types::ir::{HoleId, NonASAPOp, Operator, OperatorNode, QueryRoot, Slot};
use asap_types::stages::Memo;
use asap_types::workload::{
    DataWorkload, Hole, HoleDomain, HoleSource, HoleValue, RepeatedDemand, WeightedValue,
};
use serde_json::json;

use super::sil_holes::{catalog, data, join_parts, joins_over, nodes, query, with_holes};

/// The approved example, all SQL: q1 binds the top 100 users over the last
/// `$W`, q3 counts their flows by host over the same `$W`.
const DDOS: &str = "$W := {5m: 0.6, 1h: 0.4};
q1 EVERY 10s: ($U) := KEYS ~100 SELECT user, count(*) AS c FROM flows
    WHERE ts > $now - $W GROUP BY user ORDER BY c DESC LIMIT 100 REQUIRE EXACT;
q3: SELECT host, count(*) AS c FROM flows
    WHERE user IN $U AND ts > $now - $W GROUP BY host REQUIRE EXACT;";

fn window_choice(hole: &str) -> Hole {
    Hole {
        id: HoleId::new(hole),
        domain: HoleDomain::Choice {
            alternatives: vec![
                WeightedValue {
                    value: HoleValue::WindowRange(Duration::from_secs(300)),
                    probability: 0.6,
                },
                WeightedValue {
                    value: HoleValue::WindowRange(Duration::from_secs(3600)),
                    probability: 0.4,
                },
            ],
        },
        bound_by: HoleSource::Asker,
    }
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
    let lowered = lower_intents(&intents, &catalog(), &data(), &options)
        .await
        .expect("the intent lowers");
    lowered
        .workload
        .query_workload
        .repeating_queries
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
    let lowered = lower_intents(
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
    let entries = lowered.workload.query_workload.repeating_queries.unwrap();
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

/// N7. One declaration is one hole: q1 and q3 each read `Slot::Hole(ddos.W)`
/// at their `TimeRange.range`, and the hole table holds `ddos.W` once,
/// bound by the asker, with the declaration's chances; no per-query
/// `q1.c0` or `q3.c0`.
#[tokio::test]
async fn one_declaration_is_one_hole() {
    let p = with_holes("ddos", DDOS).await;
    assert!(p.unsupported.is_empty(), "{:?}", p.unsupported);
    for id in ["q1", "q3"] {
        assert_eq!(
            window_ranges(&query(&p, id).root),
            [json!({"hole": "ddos.W"})],
            "{id}"
        );
    }
    let choices: Vec<&Hole> = p
        .holes
        .iter()
        .filter(|h| matches!(h.domain, HoleDomain::Choice { .. }))
        .collect();
    assert_eq!(choices, [&window_choice("ddos.W")]);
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

async fn promql_with_holes(queries: &str) -> IntentsWithHoles {
    let intents = parse_intents(&format!("INTENT web EVERY 10s;\n{queries}")).unwrap();
    let lowered = lower_intents(
        &intents,
        &SqlCatalog::new(),
        &promql_data(),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent lowers");
    asap_planner::intent::lower_intents_with_holes(&intents, &lowered, &SqlCatalog::new())
        .await
        .expect("the lowering with holes runs")
}

/// N8. A named choice in a PromQL range selector is the same hole.
#[tokio::test]
async fn a_named_choice_in_promql_is_a_range_hole() {
    let p = promql_with_holes(WEB).await;
    assert!(p.unsupported.is_empty(), "{:?}", p.unsupported);
    for id in ["q1", "q2"] {
        assert_eq!(
            window_ranges(&query(&p, id).root),
            [json!({"hole": "web.W"})],
            "{id}"
        );
    }
    assert!(p.holes.contains(&window_choice("web.W")));
}

/// N9. A named number choice in `LIMIT` is a `Limit.n` hole of row counts.
#[tokio::test]
async fn a_named_number_choice_is_a_limit_hole() {
    let p = with_holes(
        "ddos",
        "$K := {10: 0.5, 100: 0.5};
q1 EVERY 10s: SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT $K REQUIRE EXACT;",
    )
    .await;
    assert!(p.unsupported.is_empty(), "{:?}", p.unsupported);
    let json = serde_json::to_string(&query(&p, "q1").root).unwrap();
    assert!(json.contains(r#"{"hole":"ddos.K"}"#), "{json}");
    assert!(p.holes.contains(&Hole {
        id: HoleId::new("ddos.K"),
        domain: HoleDomain::Choice {
            alternatives: vec![
                WeightedValue {
                    value: HoleValue::RowCount(10),
                    probability: 0.5,
                },
                WeightedValue {
                    value: HoleValue::RowCount(100),
                    probability: 0.5,
                },
            ],
        },
        bound_by: HoleSource::Asker,
    }));
}

/// N12. The example plans in each mode; each round lists q1's and q3's
/// alternatives with the choice variable, and q3#i depends on q1#i.
#[tokio::test]
#[ignore = "Stage 3 cost's fold assertion under a choice over an IN-list hole, on main too (#1617)"]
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
            assert_eq!(
                q3.depends_on[0].upstream_query_id,
                format!("q1#{index}"),
                "{mode:?}"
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
fn memo(p: &IntentsWithHoles, data: &DataWorkload) -> Memo {
    let roots: Vec<QueryRoot> = p
        .queries
        .iter()
        .map(|q| QueryRoot::Operator(q.root.clone()))
        .collect();
    memo_of_queries(&roots, &vec![None; roots.len()], data, &p.holes).expect("a valid memo")
}

/// S1. q3's semi-join with `$U` sits above its window: q3 is
/// `… Semi(TimeRange(Hole ddos.W, Scan flows), HoleRelation ddos.U)`.
#[tokio::test]
async fn a_hole_join_sits_above_the_window() {
    let p = with_holes("ddos", DDOS).await;
    let joins = joins_over(&query(&p, "q3").root, "ddos.U");
    assert_eq!(joins.len(), 1);
    let (_, _, left, _) = join_parts(&joins[0]);
    let Operator::NonASAP(NonASAPOp::TimeRange { range, child, .. }) = &left.operator else {
        panic!(
            "the join's left input is not the window: {:?}",
            left.operator
        );
    };
    assert_eq!(*range, Slot::Hole(HoleId::new("ddos.W")));
    assert!(matches!(
        child.operator,
        Operator::NonASAP(NonASAPOp::Scan { .. })
    ));
}

/// S2. The ddos memo has one `TimeRange` group over `Scan flows`, read by
/// q1 and q3. With in-place choices (q1 and q3 binding nothing), the two
/// windows are two holes (`q1.c0`, `q3.c0`), so two groups: the named
/// choice is what makes them one.
#[tokio::test]
async fn the_ddos_readers_share_one_time_range_group() {
    let p = with_holes("ddos", DDOS).await;
    let memo = memo(&p, &data());
    let windows: Vec<_> = time_range_groups(&memo);
    assert_eq!(windows.len(), 1, "{windows:?}");
    let reached: BTreeSet<usize> = memo.groups()[windows[0]]
        .reached_by_queries()
        .iter()
        .copied()
        .collect();
    assert_eq!(reached, BTreeSet::from([0, 1]));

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

fn memo_of(p: &IntentsWithHoles) -> Memo {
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
