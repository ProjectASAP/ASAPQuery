//! Planning a SIL intent (`asap_planner::intent`): the size of each
//! hole from the planner's own estimate of its binder's result rows, the
//! lowering with holes to a `PlanningWorkload` (each hole a semi-join with
//! its hole relation, rates as schedules, per-query requirements, group
//! latency bounds), the round metadata a data plane runs the plan with,
//! the installed holes and the query-time nodes reading them, and the
//! three planning modes.

mod measured_cost_file;

use std::collections::{BTreeMap, BTreeSet};

use asap_frontend_sil::parse_intents;
use asap_planner::intent::{
    lower_intents_with_holes, plan_intents, IntentError, IntentPlan, IntentPlanningMode,
    IntentPlanningOptions, IntentsWithHoles,
};
use asap_planner::InstalledHole;
use asap_planner::{PlanningModels, SqlCatalog};
use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{HoleId, NonASAPOp, Operator, QueryRoot};
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::stages::Lifetime;
use asap_types::workload::{
    DataWorkload, HoleDomain, HoleSource, QueryRecurrence, RepeatedDemand, RepetitionInterval,
};

/// `(ts, host, user, dst, bytes)`.
fn table_schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
            Field::plain("user", DataType::Utf8, false),
            Field::plain("dst", DataType::Utf8, false),
            Field::plain("bytes", DataType::Float64, false),
        ],
        0,
        vec![],
    )
}

/// `flows` and `auth` with the schema above; `events` too, with no facts.
fn catalog() -> SqlCatalog {
    SqlCatalog::new()
        .with_table("flows", table_schema())
        .with_table("auth", table_schema())
        .with_table("events", table_schema())
}

/// `flows` and `auth`, each `rows_per_second` rows a second, with `hosts`
/// hosts and `users` users declared; `events` declares nothing.
fn data(hosts: u64, users: u64, rows_per_second: f64) -> DataWorkload {
    serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": rows_per_second}},
        "sources": {
            "flows": {"distinct_values_per_label": {"host": hosts, "user": users}, "rows_held": 100_000_000},
            "auth": {"distinct_values_per_label": {"host": hosts, "user": users}, "rows_held": 100_000_000},
        },
    }))
    .unwrap()
}

/// `queries` (full statements) as one intent every 10 s.
fn intent_text(queries: &str) -> String {
    format!("INTENT t EVERY 10s;\n{queries}")
}

async fn lowered_with(
    queries: &str,
    data: &DataWorkload,
    options: &IntentPlanningOptions,
) -> Result<IntentsWithHoles, IntentError> {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    lower_intents_with_holes(&intents, &catalog(), data, options).await
}

async fn lowered(queries: &str) -> IntentsWithHoles {
    lowered_with(
        queries,
        &data(300, 1000, 1000.0),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent lowers")
}

async fn planned_with(
    queries: &str,
    data: &DataWorkload,
    options: &IntentPlanningOptions,
) -> (IntentPlan, f64) {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    let (plan, report) = plan_intents(
        &intents,
        &catalog(),
        data,
        PlanningModels::builtin(),
        options,
    )
    .await
    .expect("the intent plans");
    (plan, report.cost_per_second.expect("cost model 1"))
}

/// The text query `query_id` lowered to.
fn text_of<'a>(lowered: &'a IntentsWithHoles, query_id: &str) -> &'a str {
    let index = query_index(lowered, query_id);
    let entries: Vec<_> = lowered.parsed.query_workload().entries().collect();
    // Leak to keep the signature simple in tests.
    Box::leak(entries[index].query.0.clone().into_boxed_str())
}

fn query_index(lowered: &IntentsWithHoles, query_id: &str) -> usize {
    round_query(lowered, query_id).query_index
}

/// Query `query_id` in whichever clock's entry holds it.
fn round_query<'a>(
    lowered: &'a IntentsWithHoles,
    query_id: &str,
) -> &'a asap_planner::intent::IntentRoundQuery {
    lowered
        .intent_rounds
        .iter()
        .flat_map(|round| &round.queries)
        .find(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no query {query_id}"))
}

/// The declaration of the only hole `query_id` reads.
fn hole_read_by<'a>(
    lowered: &'a IntentsWithHoles,
    query_id: &str,
) -> &'a asap_types::workload::Hole {
    let holes = &round_query(lowered, query_id).holes;
    assert_eq!(holes.len(), 1, "{query_id}: {holes:?}");
    lowered
        .parsed
        .query_workload()
        .holes
        .iter()
        .find(|hole| hole.id == holes[0])
        .unwrap_or_else(|| panic!("{:?} is not declared", holes[0]))
}

/// The most rows the only hole `query_id` reads holds (`max_rows`).
fn slot_size(lowered: &IntentsWithHoles, query_id: &str) -> u64 {
    match &hole_read_by(lowered, query_id).domain {
        HoleDomain::Relation { max_rows, .. } => *max_rows,
        other => panic!("{query_id} reads a choice: {other:?}"),
    }
}

/// The root of `query_id` lowered with its holes.
fn root_of(
    lowered: &IntentsWithHoles,
    query_id: &str,
) -> std::rc::Rc<asap_types::ir::OperatorNode> {
    match &lowered.parsed.roots()[query_index(lowered, query_id)] {
        QueryRoot::Operator(root) => root.clone(),
        QueryRoot::Scalar(_) => panic!("{query_id} has a scalar root"),
    }
}

/// Whether `root` holds a semi- (or anti-) join of kind `kind` whose right
/// input is hole relation `hole`.
fn joins_hole(root: &asap_types::ir::OperatorNode, kind: JoinKind, hole: &str) -> bool {
    if let Operator::NonASAP(NonASAPOp::Join {
        kind: join_kind,
        right,
        ..
    }) = &root.operator
    {
        if *join_kind == kind
            && matches!(&right.operator, Operator::NonASAP(NonASAPOp::HoleRelation { id, .. }) if id.0 == hole)
        {
            return true;
        }
    }
    root.operator
        .children()
        .into_iter()
        .any(|child| joins_hole(child, kind.clone(), hole))
}

const Q1_TOP_10_HOSTS: &str = "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10
    REQUIRE ERROR rank <= 0.01 DELTA 0.05, LATENCY <= 50ms;";

const Q2_USERS_OF_Y: &str = "q2: SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user
    REQUIRE EXACT, LATENCY <= 100ms;";

/// T85. `LIMIT 10` bounds `$Y` to 10 rows, below the 300 hosts: the hole
/// `t.Y` holds at most 10 rows, an upstream hole expects none in
/// particular, and q2's text reads it as a query parameter
/// (`host IN ($1)`), its root as a semi-join with the hole relation.
#[tokio::test]
async fn in_list_size_from_limit() {
    let lowered = lowered(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")).await;
    assert_eq!(slot_size(&lowered, "q2"), 10);
    let HoleDomain::Relation { expected_rows, .. } = &hole_read_by(&lowered, "q2").domain else {
        panic!("a relation");
    };
    assert_eq!(*expected_rows, None);
    let text = text_of(&lowered, "q2");
    assert!(text.contains("host IN ($1)"), "{text}");
    assert!(joins_hole(&root_of(&lowered, "q2"), JoinKind::Semi, "t.Y"));
}

/// Without a LIMIT, `GROUP BY host` returns at most the 300 declared hosts.
#[tokio::test]
async fn in_list_size_from_group_by() {
    let lowered = lowered(&format!(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host REQUIRE EXACT;\n{Q2_USERS_OF_Y}"
    ))
    .await;
    assert_eq!(slot_size(&lowered, "q2"), 300);
}

/// HAVING has no selectivity in the planner: `$Y` keeps the GROUP BY
/// bound.
#[tokio::test]
async fn in_list_size_after_having_is_the_group_by_bound() {
    let lowered = lowered(&format!(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host HAVING count(*) > 5 REQUIRE EXACT;\n{Q2_USERS_OF_Y}"
    ))
    .await;
    assert_eq!(slot_size(&lowered, "q2"), 300);
}

/// An ungrouped aggregate binds one value, which a comparison reads.
#[tokio::test]
async fn scalar_hole_from_an_ungrouped_aggregate() {
    let lowered = lowered(
        "q1: ($T) := SELECT max(bytes) FROM flows WHERE ts > $now - INTERVAL '1 minute' REQUIRE EXACT;
         q2: SELECT count(*) FROM flows WHERE bytes > $T AND ts > $now - INTERVAL '1 minute' REQUIRE EXACT;",
    )
    .await;
    assert_eq!(slot_size(&lowered, "q2"), 1);
    assert_eq!(hole_read_by(&lowered, "q2").id, HoleId::new("t.T"));
    let text = text_of(&lowered, "q2");
    assert!(text.contains("bytes > $1"), "{text}");
}

/// A comparison with a variable that may hold many values is refused.
#[tokio::test]
async fn scalar_hole_bound_to_many_rows_is_rejected() {
    let error = lowered_with(
        "q1: ($Y) := SELECT max(bytes) FROM flows GROUP BY host REQUIRE EXACT;
         q2: SELECT count(*) FROM flows WHERE bytes > $Y REQUIRE EXACT;",
        &data(300, 1000, 1000.0),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect_err("$Y may hold 300 values");
    assert!(
        matches!(
            error,
            IntentError::ScalarHoleNeedsOneRow { values: 300, .. }
        ),
        "{error:?}"
    );
}

/// The hole's rows `(max_rows, expected_rows)` that `query_id` reads.
fn slot_rows(lowered: &IntentsWithHoles, query_id: &str) -> (u64, Option<u64>) {
    match &hole_read_by(lowered, query_id).domain {
        HoleDomain::Relation {
            max_rows,
            expected_rows,
            ..
        } => (*max_rows, *expected_rows),
        other => panic!("{query_id} reads a choice: {other:?}"),
    }
}

/// `KEYS ~n` is an estimate: it sets the hole's expected rows (what cost
/// reads), never its most rows (what accuracy splits a failure
/// probability over). The most rows are the planner's bound on the
/// binder; without one, the bound column's declared distinct values;
/// without either, lowering fails.
#[tokio::test]
async fn keys_sets_only_the_expected_rows() {
    let reader = "q2: SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;";
    let declared = format!(
        "q1: ($Y, _) := KEYS ~50 SELECT host, count(*) FROM flows GROUP BY host REQUIRE EXACT;\n{reader}"
    );
    assert_eq!(slot_rows(&lowered(&declared).await, "q2"), (300, Some(50)));
    // `(host, bytes)` groups have no bound (`bytes` declares nothing),
    // and `host` declares 300 values.
    let by_column = format!(
        "q1: ($Y, _, _) := KEYS ~50 SELECT host, bytes, count(*) FROM flows GROUP BY host, bytes REQUIRE EXACT;\n{reader}"
    );
    assert_eq!(slot_rows(&lowered(&by_column).await, "q2"), (300, Some(50)));
    for binder in [
        "q1: ($Y, _) := KEYS ~50 SELECT host, count(*) FROM events GROUP BY host REQUIRE EXACT;",
        "q1: ($Y, _) := SELECT host, count(*) FROM events GROUP BY host REQUIRE EXACT;",
    ] {
        let error = lowered_with(
            &format!("{binder}\n{reader}"),
            &data(300, 1000, 1000.0),
            &Default::default(),
        )
        .await
        .expect_err("no bound on $Y");
        assert!(
            matches!(error, IntentError::BindingSizeUnknown { .. }),
            "{binder}: {error:?}"
        );
    }
}

/// C2. `KEYS ~10` over a binder that may return 40 hosts (its `(host,
/// bytes)` groups have no bound; `host` declares 40) leaves the hole at
/// most 40 rows, so the reader's failure probability splits over 40
/// values, not 10.
#[tokio::test]
async fn keys_does_not_shrink_the_values_a_failure_probability_splits_over() {
    let lowered = lowered_with(
        "q1: ($Y, _, _) := KEYS ~10 SELECT host, bytes, count(*) FROM flows GROUP BY host, bytes REQUIRE EXACT;
         q2: SELECT host, count(*) FROM auth WHERE host IN $Y GROUP BY host REQUIRE EXACT;",
        &data(40, 1000, 1000.0),
        &Default::default(),
    )
    .await
    .expect("the intent lowers");
    assert_eq!(slot_rows(&lowered, "q2"), (40, Some(10)));
    let q2 = query_index(&lowered, "q2");
    let memo = asap_stage0_memo::memo_of_queries(
        &lowered.parsed.roots()[q2..=q2],
        &[None],
        &data(40, 1000, 1000.0),
        &lowered.parsed.query_workload().holes.clone(),
    )
    .expect("a valid memo");
    assert_eq!(
        memo.queries()[0].number_of_values_per_query_evaluation,
        Some(40)
    );
}

/// A smaller expected binding costs less (A3): q1's `KEYS ~3`, `~30` and
/// `~300` set `$Y`'s expected rows, which the semi-join of q2's scan with
/// the hole reads, so q2 scans fewer of `auth`'s rows; the hole's most rows
/// stay the planner's bound, 300, in every case.
#[tokio::test]
async fn a_smaller_expected_binding_costs_less() {
    let program = |keys: u64| {
        format!(
            "q1: ($Y, _) := KEYS ~{keys} SELECT host, count(*) FROM flows GROUP BY host HAVING count(*) > 9 REQUIRE EXACT;
             q2: SELECT user, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;"
        )
    };
    let mut costs = Vec::new();
    for keys in [3, 30, 300] {
        let options = IntentPlanningOptions {
            mode: IntentPlanningMode::QueryAtATime,
            ..Default::default()
        };
        let lowered = lowered_with(&program(keys), &data(300, 1000, 1000.0), &options)
            .await
            .unwrap();
        assert_eq!(slot_rows(&lowered, "q2"), (300, Some(keys)));
        let (_, cost) = planned_with(&program(keys), &data(300, 1000, 1000.0), &options).await;
        costs.push(cost);
    }
    assert!(costs[0] < costs[1] && costs[1] < costs[2], "{costs:?}");
}

/// Exceeded targets carry the intent's own ids: in every mode q1's target
/// and the group's, which no plan meets, are marked by `q1` and
/// `GROUP (q1, q2)`, with the target and the predicted latency.
#[tokio::test]
async fn exceeded_latency_targets_are_named_by_the_intents_ids() {
    let program = "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
             WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host ORDER BY c DESC LIMIT 5
             REQUIRE EXACT, LATENCY <= 0.000001ms;
         q2: SELECT user, count(*) AS c FROM auth
             WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;
         GROUP (q1, q2) LATENCY <= 0.000001ms;";
    let intents = parse_intents(&intent_text(program)).expect("a well-formed intent");
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let options = IntentPlanningOptions {
            mode,
            ..Default::default()
        };
        let data = data(300, 1000, 1000.0);
        let (plan, report) = plan_intents(
            &intents,
            &catalog(),
            &data,
            PlanningModels::builtin(),
            &options,
        )
        .await
        .unwrap_or_else(|error| panic!("{mode:?}: {error}"));
        let marked = &report.exceeded_latency_targets;
        let names: Vec<Option<String>> = marked
            .iter()
            .map(|exceeded| plan.latency_target_name(exceeded.target))
            .collect();
        assert_eq!(
            names,
            [Some("q1".to_string()), Some("GROUP (q1, q2)".to_string())],
            "{mode:?}: {marked:?}"
        );
        for target in marked {
            assert!(
                target.predicted_latency_ms > target.max_latency_ms,
                "{mode:?}: {marked:?}"
            );
        }
    }
}

/// q2 is lowered with `$Y` substituted, so its own LIMIT bounds `$U`.
#[tokio::test]
async fn binding_size_propagates_down_a_chain() {
    let lowered = lowered(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
         q2: ($U, _) := SELECT user, count(*) AS c FROM auth WHERE host IN $Y GROUP BY user ORDER BY c DESC LIMIT 20 REQUIRE EXACT;
         q3: SELECT dst, count(*) FROM flows WHERE user IN $U GROUP BY dst REQUIRE EXACT;",
    )
    .await;
    assert_eq!(slot_size(&lowered, "q2"), 5);
    assert_eq!(slot_size(&lowered, "q3"), 20);
}

/// The interval (ms) and requested fraction of `query_id`'s lowered entry.
fn schedule_of(lowered: &IntentsWithHoles, query_id: &str) -> (u32, Option<f64>) {
    let entries: Vec<_> = lowered.parsed.query_workload().entries().collect();
    match &entries[query_index(lowered, query_id)].recurrence {
        QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(ms),
            evaluation_phase,
            requested_fraction,
            ..
        }) => {
            assert_eq!(evaluation_phase.0, 0);
            (*ms, *requested_fraction)
        }
        other => panic!("{other:?}"),
    }
}

/// Fractions compared to 1e-12 (`p · min f_u` is a float product).
fn close(a: Option<f64>, b: Option<f64>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => (a - b).abs() < 1e-12,
        (a, b) => a == b,
    }
}

/// L2: q2 is triggered in 40% of q1's rounds and q3 in 40% of q2's: all
/// on q1's 10 s clock, requested at fractions 1, 0.4, 0.16 (no rounding to
/// every k-th round).
#[tokio::test]
async fn rate_propagates_and_sets_the_schedule() {
    let lowered = lowered(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
         q2: ($U, _) := WITH RATE 0.4 SELECT user, count(*) AS c FROM auth WHERE host IN $Y GROUP BY user ORDER BY c DESC LIMIT 20 REQUIRE EXACT;
         q3: WITH RATE 0.4 SELECT dst, count(*) FROM flows WHERE user IN $U GROUP BY dst REQUIRE EXACT;",
    )
    .await;
    let schedules: Vec<_> = ["q1", "q2", "q3"]
        .iter()
        .map(|id| schedule_of(&lowered, id))
        .collect();
    assert_eq!(
        schedules.iter().map(|s| s.0).collect::<Vec<_>>(),
        [10_000, 10_000, 10_000]
    );
    for (got, want) in schedules
        .iter()
        .map(|s| s.1)
        .zip([None, Some(0.4), Some(0.16)])
    {
        assert!(close(got, want), "{schedules:?}");
    }
}

/// A rate override replaces the text's rate (the sensitivity sweep).
#[tokio::test]
async fn rate_overrides_replace_the_texts_rate() {
    let options = IntentPlanningOptions {
        trigger_rate_overrides: BTreeMap::from([("q2".to_string(), 0.1)]),
        ..Default::default()
    };
    let lowered = lowered_with(
        &format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}"),
        &data(300, 1000, 1000.0),
        &options,
    )
    .await
    .unwrap();
    assert_eq!(schedule_of(&lowered, "q2"), (10_000, Some(0.1)));
    let bad = IntentPlanningOptions {
        trigger_rate_overrides: BTreeMap::from([("q9".to_string(), 0.5)]),
        ..Default::default()
    };
    assert!(matches!(
        lowered_with(
            &format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}"),
            &data(300, 1000, 1000.0),
            &bad
        )
        .await,
        Err(IntentError::InvalidRateOverride(_))
    ));
}

/// A reader of `$Y` reads hole `t.Y`, which q1 binds from column 1 of its
/// result (SQL's `ORDER BY c DESC LIMIT 10` is a top-k, whose result is
/// `[topk_10, host]`); q1 reads no hole. The upstream is said once, in the
/// hole table (a data plane skips q2 on an empty binding).
#[tokio::test]
async fn a_hole_names_its_binder_column() {
    let lowered = lowered(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")).await;
    let q1 = round_query(&lowered, "q1");
    assert!(q1.holes.is_empty());
    assert_eq!(q1.output_variables, [Some("Y".to_string()), None]);
    assert_eq!(round_query(&lowered, "q2").holes, [HoleId::new("t.Y")]);
    assert_eq!(
        hole_read_by(&lowered, "q2").bound_by,
        HoleSource::Upstream {
            query_index: 0,
            output_positions: vec![1]
        }
    );
    let order: Vec<_> = lowered.intent_rounds[0]
        .queries
        .iter()
        .map(|q| q.query_id.as_str())
        .collect();
    assert_eq!(order, ["q1", "q2"]);
}

/// Each lowered entry carries its own query's accuracy and latency.
#[tokio::test]
async fn accuracy_and_latency_are_carried_per_query() {
    let lowered = lowered(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")).await;
    let entries: Vec<_> = lowered.parsed.query_workload().entries().collect();
    let q1 = &entries[query_index(&lowered, "q1")].requirements;
    assert_eq!(
        q1.accuracy,
        AccuracyTarget::max_error(0.01)
            .failure_probability(0.05)
            .accuracy_metric(AccuracyMetric::Rank)
    );
    assert_eq!(q1.max_latency_ms, Some(50.0));
    let q2 = &entries[query_index(&lowered, "q2")].requirements;
    assert_eq!(q2.accuracy, AccuracyTarget::exact());
    assert_eq!(q2.max_latency_ms, Some(100.0));
    assert_eq!(
        round_query(&lowered, "q2").accuracy,
        AccuracyTarget::exact()
    );
}

/// `GROUP (q1, q2)` becomes a bound over their entry indices.
#[tokio::test]
async fn group_latency_lowers_to_query_indices() {
    let lowered = lowered(&format!(
        "{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}\nGROUP (q1, q2) LATENCY <= 15ms;"
    ))
    .await;
    let bounds = serde_json::to_value(lowered.parsed.query_workload()).unwrap();
    assert_eq!(
        bounds["group_latency_bounds"],
        serde_json::json!([{"query_indices": [0, 1], "max_latency_ms": 15.0}])
    );
    assert_eq!(
        lowered.intent_rounds[0].group_latency_bounds[0].query_ids,
        ["q1", "q2"]
    );
}

/// Each dependent runs after its binder: q2 reads `$Y`, which q1 binds,
/// so the lowered workload's dependencies, derived from its holes
/// (`ParsedWorkload::query_dependencies`, which Stage 3 reads for a
/// group's critical path), are q1 before q2.
#[tokio::test]
async fn dependencies_follow_the_intents_holes() {
    let lowered = lowered(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")).await;
    assert_eq!(
        lowered.parsed.query_dependencies(),
        vec![asap_types::workload::QueryDependency {
            upstream: query_index(&lowered, "q1"),
            dependent: query_index(&lowered, "q2"),
        }]
    );
}

/// The reader of the probe on main: `count(*)` by user over `host IN $Y`
/// folds the IN-list into an ingestion-time Scan without the guard.
const Q2_COUNT_BY_USER: &str = "q2: SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;";

const Q1_TOP_5_HOSTS_EXACT: &str = "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;";

/// The nodes of `dag` that read a hole: a hole relation, or a node one of
/// whose inputs reads one.
fn nodes_reading_holes(dag: &PhysicalASAPDAG) -> BTreeSet<usize> {
    let mut reading = BTreeSet::new();
    // Producers come before their consumers in a plan's node list only by
    // convention, so iterate to a fixed point.
    loop {
        let before = reading.len();
        for node in &dag.nodes {
            let own = matches!(
                node.payload,
                asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload::NonASAP(
                    NonASAPOp::HoleRelation { .. }
                )
            );
            if own || node.producers().iter().any(|p| reading.contains(p)) {
                reading.insert(node.id);
            }
        }
        if reading.len() == before {
            return reading;
        }
    }
}

const Q3_COUNT_BY_HOST: &str = "q3: SELECT host, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY host REQUIRE EXACT;";

const MODES: [IntentPlanningMode; 3] = [
    IntentPlanningMode::QueryAtATime,
    IntentPlanningMode::IntentOnDemandHoles,
    IntentPlanningMode::IntentFull,
];

/// T87. In every mode, a node that reads a hole (a hole relation, or a
/// node above one) runs at query time and is not kept across evaluations;
/// at least one node reads a hole.
#[tokio::test]
async fn every_node_reading_a_hole_runs_at_query_time_within_one_evaluation() {
    for mode in MODES {
        let options = IntentPlanningOptions {
            mode,
            ..Default::default()
        };
        let (planned, _) = planned_with(
            &format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}\n{Q3_COUNT_BY_HOST}"),
            &data(20, 50, 10_000.0),
            &options,
        )
        .await;
        let dag = &planned.plan.dag;
        let reading = nodes_reading_holes(dag);
        assert!(!reading.is_empty(), "{mode:?}");
        for node in dag.nodes.iter().filter(|n| reading.contains(&n.id)) {
            assert_eq!(
                node.output_state.timing,
                ExecutionTiming::QueryTime,
                "{mode:?}: node {} at ingestion",
                node.id
            );
            assert!(
                !matches!(node.lifetime, Lifetime::AcrossEvaluations(_)),
                "{mode:?}: node {} kept",
                node.id
            );
        }
    }
}

/// The id of the hole relation node of `hole` in `dag`, each one.
fn hole_relation_nodes(dag: &PhysicalASAPDAG, hole: &str) -> Vec<usize> {
    dag.nodes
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
}

/// T84. In each mode the plan reads `$Y` through hole relation
/// `triage.Y`: one per DAG reading it (one in the joint modes), under a
/// semi-join; q2's query text reads it as a query parameter.
#[tokio::test]
async fn plan_intents_plans_the_ir_with_holes() {
    for mode in MODES {
        let intents = parse_intents(&format!(
            "INTENT triage EVERY 10s;\n{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}"
        ))
        .unwrap();
        let (planned, _) = plan_intents(
            &intents,
            &catalog(),
            &data(20, 50, 10_000.0),
            PlanningModels::builtin(),
            &IntentPlanningOptions {
                mode,
                ..Default::default()
            },
        )
        .await
        .expect("the intent plans");
        let dag = &planned.plan.dag;
        let relations = hole_relation_nodes(dag, "triage.Y");
        assert_eq!(relations.len(), 1, "{mode:?}");
        assert!(
            dag.nodes.iter().any(|node| matches!(
                &node.payload,
                asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload::NonASAP(
                    NonASAPOp::Join { kind: JoinKind::Semi, .. }
                ) if node.producers().contains(&relations[0])
            )),
            "{mode:?}: no semi-join reads the relation"
        );
        assert!(
            planned.plan.query_texts[1].contains("host IN ($1)"),
            "{mode:?}: {}",
            planned.plan.query_texts[1]
        );
    }
}

/// T86. The installed plan names each hole, who binds it and its reader
/// nodes (the hole relation leaves); the round query lists the holes it
/// reads. `$Y` is column 1 of q1's top-k result `[topk_5, host]`. The ddos
/// intent installs three holes, `ddos.theta` bound by the asker.
#[tokio::test]
async fn installed_holes_name_their_reader_nodes() {
    for mode in [
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let intents = parse_intents(&format!(
            "INTENT triage EVERY 10s;\n{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}"
        ))
        .unwrap();
        let (planned, _) = plan_intents(
            &intents,
            &catalog(),
            &data(20, 50, 10_000.0),
            PlanningModels::builtin(),
            &IntentPlanningOptions {
                mode,
                ..Default::default()
            },
        )
        .await
        .expect("the intent plans");
        assert_eq!(
            planned.plan.holes,
            [InstalledHole {
                id: HoleId::new("triage.Y"),
                // q1's `LIMIT 5`: a runtime refuses a binding of more rows.
                domain: HoleDomain::Relation {
                    schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
                    max_rows: 5,
                    expected_rows: None,
                    holds_heaviest_values: true,
                },
                bound_by: HoleSource::Upstream {
                    query_index: 0,
                    output_positions: vec![1]
                },
                reader_node_ids: hole_relation_nodes(&planned.plan.dag, "triage.Y"),
            }],
            "{mode:?}"
        );
        assert_eq!(
            round_query_of(&planned, "q2").holes,
            [HoleId::new("triage.Y")]
        );
    }
    let ddos = super::sil_query_parameters::planned_ddos(IntentPlanningMode::IntentFull).await;
    let installed: Vec<(&str, bool)> = ddos
        .plan
        .holes
        .iter()
        .map(|hole| (hole.id.0.as_str(), hole.bound_by == HoleSource::Asker))
        .collect();
    assert_eq!(
        installed,
        [("ddos.theta", true), ("ddos.H", false), ("ddos.U", false)]
    );
}

/// S2. A plan built from a DAG and its workload's hole table
/// (`InstallablePlan::of_dag`, as the CLI writes a plan file) installs
/// the same holes as `plan_intents`.
#[tokio::test]
async fn a_plan_of_a_dag_installs_its_holes() {
    let queries = format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}");
    let intents = parse_intents(&format!("INTENT triage EVERY 10s;\n{queries}")).unwrap();
    let data = data(20, 50, 10_000.0);
    let (planned, _) = plan_intents(
        &intents,
        &catalog(),
        &data,
        PlanningModels::builtin(),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent plans");
    let lowered = lower_intents_with_holes(&intents, &catalog(), &data, &Default::default())
        .await
        .unwrap();
    let rebuilt = asap_planner::InstallablePlan::of_dag(
        planned.plan.dag.clone(),
        planned.plan.query_texts.clone(),
        &lowered.parsed.query_workload().holes.clone(),
    )
    .expect("a valid plan");
    assert_eq!(rebuilt, planned.plan);
}

/// C4. A plan whose node reading a hole runs at ingestion time is refused
/// by the plan's validation, which every path that builds or reads a plan
/// runs.
#[tokio::test]
async fn a_hole_read_at_ingestion_is_refused_by_validation() {
    let (planned, _) = planned_with(
        &format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}"),
        &data(20, 50, 10_000.0),
        &IntentPlanningOptions::default(),
    )
    .await;
    let mut plan = planned.plan.clone();
    plan.validate().expect("the planned plan is valid");
    let reader = plan.holes[0].reader_node_ids[0];
    let node = plan
        .dag
        .nodes
        .iter_mut()
        .find(|node| node.id == reader)
        .unwrap();
    node.output_state.timing = ExecutionTiming::IngestionTime;
    assert!(
        matches!(
            plan.validate(),
            Err(asap_planner::InstallablePlanError::HoleReadBeforeQueryTime { node, .. })
                if node == reader
        ),
        "{:?}",
        plan.validate()
    );
}

/// The nodes `root` reaches in `dag`.
fn reached(
    dag: &PhysicalASAPDAG,
    root: usize,
) -> Vec<&asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode> {
    let mut seen = BTreeSet::new();
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if seen.insert(id) {
            let node = dag.nodes.iter().find(|n| n.id == id).unwrap();
            stack.extend(node.producers());
        }
    }
    dag.nodes.iter().filter(|n| seen.contains(&n.id)).collect()
}

/// The keys (among `host`, `user`) of the ingestion-time states
/// `query_id` reads, each key set once (a chain and its wider levels
/// share one).
fn ingestion_states_read(planned: &IntentPlan, query_id: &str) -> Vec<Vec<String>> {
    let q = planned.intent_rounds[0]
        .queries
        .iter()
        .find(|q| q.query_id == query_id)
        .unwrap();
    let dag = &planned.plan.dag;
    reached(dag, dag.roots[q.query_index])
        .into_iter()
        .filter(|n| {
            n.output_state.timing == ExecutionTiming::IngestionTime
                && matches!(n.lifetime, Lifetime::AcrossEvaluations(_))
        })
        .map(|n| {
            n.output_schema
                .fields
                .iter()
                .map(|f| f.name.clone())
                .filter(|name| name == "host" || name == "user")
                .collect()
        })
        .collect::<BTreeSet<Vec<String>>>()
        .into_iter()
        .collect()
}

/// Whether `query_id`'s plan reads a semi-join whose right input is a hole
/// relation.
fn reads_a_hole_semi_join(planned: &IntentPlan, query_id: &str) -> bool {
    let dag = &planned.plan.dag;
    let relations: BTreeSet<usize> = dag
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                node.payload,
                asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload::NonASAP(
                    NonASAPOp::HoleRelation { .. }
                )
            )
        })
        .map(|node| node.id)
        .collect();
    reached(
        dag,
        dag.roots[round_query_of(planned, query_id).query_index],
    )
    .into_iter()
    .any(|node| {
        matches!(
            node.payload,
            asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload::NonASAP(
                NonASAPOp::Join {
                    kind: JoinKind::Semi,
                    ..
                }
            )
        ) && node.producers().iter().any(|p| relations.contains(p))
    })
}

/// T98. The value of the intent on a tiny intent, every 10 s over the last
/// 10 minutes, 20 hosts and 50 users, 10,000 rows a second per table: q1
/// the top 5 hosts of `flows`; q2 and q3 count those hosts' `auth` rows per
/// host and per user. No hole-free query reads `auth`.
/// - query at a time: q1 keeps its own per-host state of `flows`; q2 and
///   q3, reading a hole, scan `auth` rows at query time;
/// - intent, on-demand holes: the same, planned together (q2 and q3 may
///   share query-time work), no state kept for the hole;
/// - full intent: q2 reads a per-host `auth` state through a semi-join with
///   `$Y` (key selection), and q3 a per-(host, user) state, merged by user
///   after the semi-join; cheaper than scanning 6,000,000 rows every round.
/// Each mode's candidates include the previous one's, so the costs do not
/// rise.
#[tokio::test]
async fn three_modes_give_different_plans() {
    let queries = format!(
        "{Q1_TOP_5_HOSTS_EXACT}
         q2: SELECT host, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY host REQUIRE EXACT;
         q3: SELECT user, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;"
    );
    let data = data(20, 50, 10_000.0);
    let plan = |mode| {
        let queries = queries.clone();
        let data = data.clone();
        async move {
            planned_with(
                &queries,
                &data,
                &IntentPlanningOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
        }
    };
    let host = || vec!["host".to_string()];
    let host_user = || vec!["host".to_string(), "user".to_string()];

    let (alone, alone_cost) = plan(IntentPlanningMode::QueryAtATime).await;
    let (on_demand, on_demand_cost) = plan(IntentPlanningMode::IntentOnDemandHoles).await;
    let (full, full_cost) = plan(IntentPlanningMode::IntentFull).await;
    for planned in [&alone, &on_demand] {
        assert_eq!(ingestion_states_read(planned, "q1"), [host()]);
        assert!(ingestion_states_read(planned, "q2").is_empty());
        assert!(ingestion_states_read(planned, "q3").is_empty());
    }

    // q2 reads a kept state through key selection: its own per-host
    // count, or q3's per-(host, user) count merged by host when sharing it
    // is cheaper.
    let q2_states = ingestion_states_read(&full, "q2");
    assert!(
        q2_states == [host()] || q2_states == [host_user()],
        "{q2_states:?}"
    );
    assert_eq!(ingestion_states_read(&full, "q3"), [host_user()]);
    assert!(reads_a_hole_semi_join(&full, "q2"));
    assert!(reads_a_hole_semi_join(&full, "q3"));
    let dag = &full.plan.dag;
    let merges_by_user = reached(dag, dag.roots[round_query_of(&full, "q3").query_index])
        .into_iter()
        .any(|node| {
            serde_json::to_value(&node.payload).unwrap()["ASAP"]["SummaryMerge"].is_object()
                && node.output_schema.fields.iter().any(|f| f.name == "user")
                && !node.output_schema.fields.iter().any(|f| f.name == "host")
        });
    assert!(merges_by_user, "q3 merges the (host, user) states by user");
    assert_eq!(full.plan.query_texts.len(), 3);

    assert!(
        full_cost < on_demand_cost && on_demand_cost <= alone_cost,
        "full {full_cost} < on-demand {on_demand_cost} <= alone {alone_cost}"
    );
    assert_eq!(full.planning_mode, IntentPlanningMode::IntentFull);
}

/// T88. The output is JSON with the contract's keys and reads back: the
/// plan carries its installed holes, a round query the holes it reads.
#[tokio::test]
async fn intent_plan_json_round_trips() {
    let (planned, _) = planned_with(
        &format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}\nGROUP (q1, q2) LATENCY <= 15ms;"),
        &data(20, 50, 10_000.0),
        &IntentPlanningOptions::default(),
    )
    .await;
    let json = serde_json::to_value(&planned).unwrap();
    for key in ["planning_mode", "plan", "intent_rounds"] {
        assert!(json.get(key).is_some(), "{key}");
    }
    assert_eq!(json["plan"]["holes"][0]["id"], "t.Y");
    let round = &json["intent_rounds"][0];
    assert_eq!(round["round_interval_ms"], 10_000);
    assert_eq!(
        round["group_latency_bounds"][0]["query_ids"],
        serde_json::json!(["q1", "q2"])
    );
    let q2 = &round["queries"][1];
    for key in ["query_id", "query_index", "output_variables", "holes"] {
        assert!(q2.get(key).is_some(), "{key}");
    }
    assert_eq!(q2["holes"], serde_json::json!(["t.Y"]));
    let back: IntentPlan = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&back).unwrap(), json);
    assert_eq!(planned.plan.query_texts.len(), 2);
}

// ---- Per-query intervals (clocks) and the trigger rate as a cost input ----

/// The contract's example: q1 (10 s) and q3 (60 s) independent, q2 on
/// q1's clock, triggered in about 10% of its rounds (q1's HAVING).
const CLOCKS: &str = "INTENT triage;
q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host HAVING count(*) > 1000
    ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
q2: WITH RATE 0.1 SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;
q3 EVERY 60s: SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host REQUIRE EXACT;
GROUP (q1, q2) LATENCY <= 150ms;";

async fn lowered_program(
    text: &str,
    options: &IntentPlanningOptions,
) -> Result<IntentsWithHoles, IntentError> {
    let intents = parse_intents(text).expect("a well-formed intent");
    lower_intents_with_holes(&intents, &catalog(), &data(300, 1000, 1000.0), options).await
}

/// L1: each query is lowered on its own clock: q1 every 10 s, q3 every
/// 60 s, q2 every 10 s (q1's) requested at its trigger rate.
#[tokio::test]
async fn per_query_intervals_lower_to_their_own_schedules() {
    let lowered = lowered_program(CLOCKS, &IntentPlanningOptions::default())
        .await
        .unwrap();
    assert_eq!(schedule_of(&lowered, "q1"), (10_000, None));
    assert_eq!(schedule_of(&lowered, "q2"), (10_000, Some(0.1)));
    assert_eq!(schedule_of(&lowered, "q3"), (60_000, None));
}

/// L3: one `intent_rounds` entry per clock, each with its queries in round
/// order and the groups over them.
#[tokio::test]
async fn intent_rounds_has_one_entry_per_clock() {
    let lowered = lowered_program(CLOCKS, &IntentPlanningOptions::default())
        .await
        .unwrap();
    let clocks: Vec<_> = lowered
        .intent_rounds
        .iter()
        .map(|round| {
            (
                round.intent_name.as_str(),
                round.round_interval_ms,
                round
                    .queries
                    .iter()
                    .map(|q| q.query_id.as_str())
                    .collect::<Vec<_>>(),
                round
                    .group_latency_bounds
                    .iter()
                    .map(|g| g.query_ids.clone())
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        clocks,
        [
            (
                "triage",
                10_000,
                vec!["q1", "q2"],
                vec![vec!["q1".to_string(), "q2".to_string()]]
            ),
            ("triage", 60_000, vec!["q3"], vec![]),
        ]
    );
    let indices: BTreeSet<usize> = ["q1", "q2", "q3"]
        .iter()
        .map(|id| query_index(&lowered, id))
        .collect();
    assert_eq!(indices.len(), 3);
}

/// L4: a rate override applies to dependent queries only, as a rate in
/// the text does.
#[tokio::test]
async fn rate_override_on_an_independent_query_is_refused() {
    let options = IntentPlanningOptions {
        trigger_rate_overrides: BTreeMap::from([("q1".to_string(), 0.5)]),
        ..Default::default()
    };
    assert!(matches!(
        lowered_program(CLOCKS, &options).await,
        Err(IntentError::InvalidRateOverride(_))
    ));
}

/// L5: the example plans; each clock's queries index roots of the one
/// plan.
#[tokio::test]
async fn per_clock_intent_plans() {
    let intents = parse_intents(CLOCKS).unwrap();
    let (planned, _) = plan_intents(
        &intents,
        &catalog(),
        &data(20, 50, 10_000.0),
        PlanningModels::builtin(),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent plans");
    assert_eq!(planned.intent_rounds.len(), 2);
    for query in planned.intent_rounds.iter().flat_map(|r| &r.queries) {
        assert!(
            query.query_index < planned.plan.dag.roots.len(),
            "{}",
            query.query_id
        );
    }
}

/// L6: the dependent query's requests are costed at its trigger rate
/// exactly (0.3, not every round(1/0.3) = 3rd round), and a lower rate
/// makes the plan cheaper.
#[tokio::test]
async fn trigger_rate_lowers_the_dependents_cost() {
    let queries = format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}");
    let intents = parse_intents(&intent_text(&queries)).unwrap();
    let plan = |rate: f64| {
        let intents = intents.clone();
        async move {
            plan_intents(
                &intents,
                &catalog(),
                &data(20, 50, 10_000.0),
                PlanningModels::builtin(),
                &IntentPlanningOptions {
                    mode: IntentPlanningMode::IntentOnDemandHoles,
                    trigger_rate_overrides: BTreeMap::from([("q2".to_string(), rate)]),
                },
            )
            .await
            .expect("the intent plans")
        }
    };
    let (every_round, every_round_report) = plan(1.0).await;
    let (sampled, sampled_report) = plan(0.3).await;
    let per_second = |plan: &IntentPlan, report: &asap_planner::SelectedPlanReport, id: &str| {
        let q = plan
            .intent_rounds
            .iter()
            .flat_map(|r| &r.queries)
            .find(|q| q.query_id == id)
            .unwrap();
        report.predicted_usage.per_query[q.query_index].evaluations_per_second
    };
    let q1 = per_second(&sampled, &sampled_report, "q1");
    let q2 = per_second(&sampled, &sampled_report, "q2");
    assert!((q2 / q1 - 0.3).abs() < 1e-9, "q2 {q2} / q1 {q1}");
    let q2_every_round = per_second(&every_round, &every_round_report, "q2");
    assert!((q2_every_round - q1).abs() < 1e-9);
    let cost = |report: &asap_planner::SelectedPlanReport| report.cost_per_second.unwrap();
    assert!(
        cost(&sampled_report) < cost(&every_round_report),
        "{} < {}",
        cost(&sampled_report),
        cost(&every_round_report)
    );
}

// ---- Binder column resolution ----

/// `packets`: the table schema plus an Int64 `src_ip`.
fn packets_catalog() -> SqlCatalog {
    let mut fields = table_schema().fields.clone();
    fields.push(Field::plain("src_ip", DataType::Int64, false));
    catalog().with_table("packets", Schema::with_time_index(fields, 0, vec![]))
}

/// `packets` lowered with `data(300, 1000, 1000.0)` plus `packets`, which
/// declares only the rows it holds: a binder over a computed key is
/// bounded by them.
async fn lowered_packets(queries: &str) -> Result<IntentsWithHoles, IntentError> {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    let mut data = serde_json::to_value(data(300, 1000, 1000.0)).unwrap();
    data["sources"]["packets"] = serde_json::json!({"rows_held": 100_000_000});
    lower_intents_with_holes(
        &intents,
        &packets_catalog(),
        &serde_json::from_value(data).unwrap(),
        &IntentPlanningOptions::default(),
    )
    .await
}

/// `variable`'s column in its binder's result, as the hole `reader` reads
/// declares it (`t.<variable>`).
fn bound_position(lowered: &IntentsWithHoles, reader: &str, variable: &str) -> usize {
    let id = HoleId::new(format!("t.{variable}"));
    assert!(
        round_query(lowered, reader).holes.contains(&id),
        "{reader} does not read ${variable}"
    );
    let hole = lowered
        .parsed
        .query_workload()
        .holes
        .iter()
        .find(|hole| hole.id == id)
        .expect("declared");
    match &hole.bound_by {
        HoleSource::Upstream {
            output_positions, ..
        } => output_positions[0],
        HoleSource::Asker => panic!("${variable} is bound by the asker"),
    }
}

/// The type of the one column of hole `t.<variable>`.
fn hole_column_type(lowered: &IntentsWithHoles, variable: &str) -> DataType {
    let id = HoleId::new(format!("t.{variable}"));
    let hole = lowered
        .parsed
        .query_workload()
        .holes
        .iter()
        .find(|hole| hole.id == id)
        .expect("declared");
    match &hole.domain {
        HoleDomain::Relation { schema, .. } => schema.fields[0]
            .plain_dtype()
            .expect("a plain column")
            .clone(),
        other => panic!("{other:?}"),
    }
}

const Q2_PACKETS_OF_P: &str =
    "q2: SELECT count(*) AS n FROM packets WHERE src_ip / 256 IN $P REQUIRE EXACT;";

/// An aliased computed group key ranked by a top-k: the result is
/// `[topk_5, <key>]` and the plan does not keep the alias, so `$P` is
/// column 1 (the prefix), not column 0 (the byte sums), and its hole has
/// the key's type (Int64).
#[tokio::test]
async fn binder_of_an_aliased_computed_key_in_a_top_k() {
    let lowered = lowered_packets(&format!(
        "q1: ($P, _) := SELECT src_ip / 256 AS p24, sum(bytes) AS b FROM packets
             WHERE ts > $now - INTERVAL '10 minutes' GROUP BY p24 ORDER BY b DESC LIMIT 5 REQUIRE EXACT;
         {Q2_PACKETS_OF_P}"
    ))
    .await
    .unwrap();
    assert_eq!(bound_position(&lowered, "q2", "P"), 1);
    // The network workload's spelling, a cast key, binds the same column.
    let cast = lowered_packets(&format!(
        "q1: ($P, _) := SELECT CAST(src_ip / 256 AS BIGINT) AS p24, sum(bytes) AS b FROM packets
             GROUP BY p24 ORDER BY b DESC LIMIT 5 REQUIRE EXACT;
         {Q2_PACKETS_OF_P}"
    ))
    .await
    .unwrap();
    assert_eq!(bound_position(&cast, "q2", "P"), 1);
    assert_eq!(hole_column_type(&lowered, "P"), DataType::Int64);
}

/// The same key ordered by the aggregate without a LIMIT (no top-k): the
/// result keeps the select list, so `$P` is column 0 and `$B` column 1.
#[tokio::test]
async fn binder_of_an_aliased_computed_key_without_limit() {
    let lowered = lowered_packets(&format!(
        "q1: ($P, $B) := KEYS ~50 SELECT src_ip / 256 AS p24, sum(bytes) AS b FROM packets
             GROUP BY p24 ORDER BY b DESC REQUIRE EXACT;
         {Q2_PACKETS_OF_P}
         q3: SELECT count(*) AS n FROM packets WHERE bytes IN $B REQUIRE EXACT;"
    ))
    .await
    .unwrap();
    assert_eq!(bound_position(&lowered, "q2", "P"), 0);
    assert_eq!(bound_position(&lowered, "q3", "B"), 1);
}

/// An aliased plain key and the ranked measure of a top-k: `$H` (host,
/// aliased `h`) is column 1, `$C` (the ranked count) column 0.
#[tokio::test]
async fn binder_of_an_aliased_key_and_the_ranked_measure_in_a_top_k() {
    let lowered = lowered_packets(
        "q1: ($H, $C) := SELECT host AS h, count(*) AS c FROM flows
             GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
         q2: SELECT count(*) AS n FROM auth WHERE host IN $H REQUIRE EXACT;
         q3: SELECT count(*) AS n FROM auth WHERE bytes IN $C REQUIRE EXACT;",
    )
    .await
    .unwrap();
    assert_eq!(bound_position(&lowered, "q2", "H"), 1);
    assert_eq!(bound_position(&lowered, "q3", "C"), 0);
}

/// A binder whose column has no name (an unaliased expression) is refused
/// rather than bound by select position.
#[tokio::test]
async fn binder_of_an_unnamed_expression_is_refused() {
    let result = lowered_packets(&format!(
        "q1: ($P, _) := KEYS ~50 SELECT src_ip / 256, sum(bytes) AS b FROM packets
             GROUP BY src_ip / 256 REQUIRE EXACT;
         {Q2_PACKETS_OF_P}"
    ))
    .await;
    assert!(
        matches!(result, Err(IntentError::BindingColumnNotFound { ref variable, .. }) if variable == "P"),
        "{result:?}"
    );
}

/// The network entropy drill-down with the native `entropy()` aggregate:
/// q1 binds the 10 lowest-entropy hosts (destination entropy in bits,
/// `abs <= 0.1`), q2 counts their `auth` rows per user. It plans in every
/// mode (the plan installs: the executor compiles it) and keeps no UnivMon:
/// UnivMon's entropy readout has no certified bound, so the abs target is
/// met exactly.
#[tokio::test]
async fn entropy_function_intent_plans_exactly_in_every_mode() {
    let queries = "q1: ($S, _) := SELECT host, entropy(dst) AS h FROM flows
        WHERE ts > $now - INTERVAL '1 minute'
        GROUP BY host HAVING entropy(dst) < 2.0 ORDER BY h ASC LIMIT 10
        REQUIRE ERROR abs <= 0.1 DELTA 0.05, LATENCY <= 1000ms;
    q2: SELECT user, count(*) AS c FROM auth
        WHERE host IN $S AND ts > $now - INTERVAL '1 minute' GROUP BY user
        REQUIRE EXACT;";
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let (planned, cost) = planned_with(
            queries,
            &data(300, 1000, 1000.0),
            &IntentPlanningOptions {
                mode,
                ..Default::default()
            },
        )
        .await;
        assert!(cost.is_finite() && cost > 0.0, "{mode:?}: {cost}");
        let q2 = round_query_of(&planned, "q2");
        assert_eq!(q2.holes, [HoleId::new("t.S")], "{mode:?}");
        let univmon = planned.plan.dag.nodes.iter().any(|node| {
            node.output_schema.fields.iter().any(|field| {
                matches!(
                    field.dtype,
                    asap_types::ir::schema::FieldDataType::Sketch(
                        asap_types::summary_type::SketchAlgorithm::UnivMon
                    )
                )
            })
        });
        assert!(!univmon, "{mode:?}: UnivMon has no entropy bound");
    }
}

/// Query `query_id` in whichever round of `planned` holds it.
fn round_query_of<'a>(
    planned: &'a IntentPlan,
    query_id: &str,
) -> &'a asap_planner::intent::IntentRoundQuery {
    planned
        .intent_rounds
        .iter()
        .flat_map(|round| &round.queries)
        .find(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no query {query_id}"))
}

/// The exclusive choice of `query_id`'s lowered entry.
fn exclusive_choice_of(lowered: &IntentsWithHoles, query_id: &str) -> Option<String> {
    let entries: Vec<_> = lowered.parsed.query_workload().entries().collect();
    match &entries[query_index(lowered, query_id)].recurrence {
        QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
            exclusive_choice, ..
        }) => exclusive_choice.clone(),
        other => panic!("{other:?}"),
    }
}

/// T91. A choice lowers to one entry per alternative, requested at its
/// probability times the query's own fraction (here a dependent at rate
/// 0.5) and marked with the choice, and to one round query per
/// alternative saying which choice it is one alternative of. Each
/// alternative reading `$Y` reads it through a semi-join with its hole
/// relation; the hole table holds no choice hole.
#[tokio::test]
async fn a_choice_lowers_to_exclusive_alternatives() {
    let lowered = lowered(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;
         q2: SELECT host, {count: 0.25, approx_distinct: 0.75}(dst) AS v FROM flows GROUP BY host REQUIRE EXACT;
         q3: WITH RATE 0.5 SELECT {count: 0.5, sum: 0.5}(bytes) FROM auth WHERE host IN $Y REQUIRE EXACT;",
    )
    .await;
    assert_eq!(exclusive_choice_of(&lowered, "q1"), None);
    for (query_id, choice, fraction) in [
        ("q2#0", "q2", 0.25),
        ("q2#1", "q2", 0.75),
        ("q3#0", "q3", 0.25),
        ("q3#1", "q3", 0.25),
    ] {
        assert_eq!(
            exclusive_choice_of(&lowered, query_id).as_deref(),
            Some(choice)
        );
        assert!(
            close(schedule_of(&lowered, query_id).1, Some(fraction)),
            "{query_id}"
        );
        let round = round_query(&lowered, query_id);
        let alternative = round.exclusive_choice.as_ref().expect("an alternative");
        assert_eq!(alternative.choice_query_id, choice);
    }
    assert!(text_of(&lowered, "q2#1").contains("approx_distinct(dst)"));
    assert!(round_query(&lowered, "q1").exclusive_choice.is_none());
    for alternative in ["q3#0", "q3#1"] {
        assert!(
            joins_hole(&root_of(&lowered, alternative), JoinKind::Semi, "t.Y"),
            "{alternative}"
        );
        assert_eq!(
            round_query(&lowered, alternative).holes,
            [HoleId::new("t.Y")]
        );
    }
    assert!(lowered
        .parsed
        .query_workload()
        .holes
        .iter()
        .all(|hole| matches!(hole.domain, HoleDomain::Relation { .. })));
}

/// Structural free variables planned jointly: a free GROUP BY over
/// {host}, {host, user} and a free window over {10 min, 1 h} each lower
/// to exclusive alternatives, and planning them together costs less than
/// planning each alternative alone (the coarser grouping rolls up from the
/// finer one, the windows share a chain).
#[tokio::test]
async fn structural_free_variables_are_cheaper_planned_jointly() {
    for queries in [
        "q1: SELECT {host: 0.7, (host, user): 0.3}, sum(bytes) AS b FROM flows
             WHERE ts > $now - INTERVAL '1 hour' GROUP BY {host: 0.7, (host, user): 0.3} REQUIRE EXACT;",
        "q1: SELECT host, sum(bytes) AS b FROM flows
             WHERE ts > $now - {INTERVAL '10 minutes': 0.5, INTERVAL '1 hour': 0.5} GROUP BY host REQUIRE EXACT;",
    ] {
        let lowered = lowered(queries).await;
        assert_eq!(exclusive_choice_of(&lowered, "q1#0").as_deref(), Some("q1"));
        assert_eq!(exclusive_choice_of(&lowered, "q1#1").as_deref(), Some("q1"));
        let data = data(20, 50, 10_000.0);
        let cost = |mode| {
            let data = data.clone();
            async move {
                planned_with(
                    queries,
                    &data,
                    &IntentPlanningOptions {
                        mode,
                        ..Default::default()
                    },
                )
                .await
                .1
            }
        };
        let alone = cost(IntentPlanningMode::QueryAtATime).await;
        let joint = cost(IntentPlanningMode::IntentOnDemandHoles).await;
        assert!(joint < alone, "{queries}: joint {joint} vs alone {alone}");
    }
}

// ---- IntentFull plans once ----

/// T101. `IntentFull` plans the intent once, under cost model 1 and cost
/// model 3: its plan is the one direct plan of the intent's workload with
/// holes under `HoleServing::StaticStates` (no second pass, no plan of
/// extra queries).
#[tokio::test]
async fn intent_full_plans_once_under_every_cost_model() {
    use asap_planner::{
        optimize, ClusterLimits, ClusterObjective, CostInputs, CostModel, OptimizationInput,
        Stage1ToStage3Pass,
    };
    let queries = format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}");
    let intents = parse_intents(&intent_text(&queries)).unwrap();
    let data = data(20, 50, 10_000.0);
    let cluster = CostModel::ClusterCapacity(ClusterLimits {
        memory_bytes: 1 << 40,
        disk_bytes: 1 << 50,
        cpu_cores: None,
        objective: ClusterObjective::LowestMeanLatency,
    });
    // `plan_intents` plans with the executor's summaries when the
    // deployment leaves them unrestricted.
    let capabilities = asap_planner::DeploymentCapabilities {
        supported_summaries: Some(asap_executor::supported_summary_families()),
        ..Default::default()
    };
    for cost_model in [CostInputs::default().cost_model, cluster] {
        let cost_inputs = CostInputs {
            cost_model: cost_model.clone(),
            latency_calibration: asap_cost::LatencyCalibration::UncalibratedForTesting,
            ..CostInputs::default()
        };
        let models = PlanningModels::builtin().with_cost_inputs(&cost_inputs);
        let (planned, _) = plan_intents(
            &intents,
            &catalog(),
            &data,
            models,
            &IntentPlanningOptions::default(),
        )
        .await
        .expect("the intent plans");
        let lowered = lower_intents_with_holes(
            &intents,
            &catalog(),
            &data,
            &IntentPlanningOptions::default(),
        )
        .await
        .unwrap();
        let parsed = lowered.parsed;
        let direct = optimize(
            &Stage1ToStage3Pass,
            OptimizationInput::new(
                &parsed,
                models
                    .with_deployment_capabilities(&capabilities)
                    .with_hole_serving(asap_types::stages::HoleServing::StaticStates),
            ),
        )
        .expect("the workload with holes plans");
        assert_eq!(planned.plan.dag, direct.plan, "{cost_model:?}");
    }
}

/// A top-k binder over an aggregate with two measures binds the measure
/// it names, never the ranked one: a top-k result is `[topk_5, host]`
/// (the ranked sum at column 0), so `$C` (the count) is either refused or
/// bound to a column other than 0.
#[tokio::test]
async fn binder_of_an_unranked_measure_in_a_top_k_is_not_the_ranked_column() {
    let result = lowered_packets(
        "q1: (_, $C, _) := SELECT host, count(*) AS c, sum(bytes) AS s FROM packets
             GROUP BY host ORDER BY s DESC LIMIT 5 REQUIRE EXACT;
         q2: SELECT count(*) AS n FROM packets WHERE bytes IN $C REQUIRE EXACT;",
    )
    .await;
    match result {
        Ok(lowered) => assert_ne!(
            bound_position(&lowered, "q2", "C"),
            0,
            "$C bound to the ranked sum"
        ),
        Err(error) => assert!(
            matches!(error, IntentError::BindingColumnNotFound { ref variable, .. } if variable == "C"),
            "{error:?}"
        ),
    }
}

// IN-list selectivity:
// the cost of a dependent query reads |$Y| from its IN-list.

/// `intent` (full statements) planned in `mode` over `data` under the
/// built-in models with `excluded` candidates added: the plan, its report.
async fn planned_excluding(
    queries: &str,
    data: &DataWorkload,
    mode: IntentPlanningMode,
    excluded: serde_json::Value,
) -> (IntentPlan, asap_planner::SelectedPlanReport) {
    let mut capabilities = PlanningModels::builtin().deployment_capabilities.clone();
    capabilities
        .excluded_candidates
        .extend(serde_json::from_value::<Vec<_>>(excluded).unwrap());
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    plan_intents(
        &intents,
        &catalog(),
        data,
        PlanningModels::builtin().with_deployment_capabilities(&capabilities),
        &IntentPlanningOptions {
            mode,
            ..Default::default()
        },
    )
    .await
    .expect("the intent plans")
}

/// The cost per second of each node `query_id` reads that no other query
/// of the intent reads, with its operator.
fn own_costs(
    plan: &IntentPlan,
    report: &asap_planner::SelectedPlanReport,
    query_id: &str,
) -> Vec<(asap_planner::OperatorKind, f64)> {
    let dag = &plan.plan.dag;
    let root_of = |q: &asap_planner::intent::IntentRoundQuery| dag.roots[q.query_index];
    let queries = &plan.intent_rounds[0].queries;
    let own: BTreeSet<usize> = queries
        .iter()
        .filter(|q| q.query_id == query_id)
        .flat_map(|q| reached(dag, root_of(q)).into_iter().map(|n| n.id))
        .collect();
    let others: BTreeSet<usize> = queries
        .iter()
        .filter(|q| q.query_id != query_id)
        .flat_map(|q| reached(dag, root_of(q)).into_iter().map(|n| n.id))
        .collect();
    report
        .predicted_usage
        .per_node
        .iter()
        .filter(|node| own.contains(&node.node_id) && !others.contains(&node.node_id))
        .map(|node| (node.operator, node.cost_per_second.expect("cost model 1")))
        .collect()
}

/// q1 the top `k` of 1,000 hosts, q2 the users of those hosts' `auth`
/// rows over 10 minutes.
fn top_k_hosts_then_their_users(k: usize) -> String {
    format!(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
            WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host ORDER BY c DESC LIMIT {k} REQUIRE EXACT;
         {Q2_COUNT_BY_USER}"
    )
}

/// With the hole read at query time (on-demand holes), q2 reads the
/// rows of the |$Y| bound hosts: binding 50 of 1,000 hosts costs it more
/// than binding 5, and the semi-join with the hole keeps 10x as many rows,
/// so the aggregate over them costs more. (The scan and its window are
/// charged for the rows the join keeps once T103's scan pushdown is
/// costed; until then they read every row whatever |$Y|.)
#[tokio::test]
async fn dependent_query_cost_grows_with_the_binding_size() {
    let data = data(1_000, 1_000, 10_000.0);
    let q2_costs = |k| {
        let queries = top_k_hosts_then_their_users(k);
        let data = data.clone();
        async move {
            let (plan, report) = planned_excluding(
                &queries,
                &data,
                IntentPlanningMode::IntentOnDemandHoles,
                serde_json::json!([]),
            )
            .await;
            let lowered = lowered_with(&queries, &data, &IntentPlanningOptions::default())
                .await
                .unwrap();
            assert_eq!(slot_size(&lowered, "q2"), k as u64);
            own_costs(&plan, &report, "q2")
        }
    };
    let total =
        |costs: &[(asap_planner::OperatorKind, f64)]| costs.iter().map(|(_, c)| c).sum::<f64>();
    let of = |costs: &[(asap_planner::OperatorKind, f64)], kind| {
        costs
            .iter()
            .filter(|(operator, _)| *operator == kind)
            .map(|(_, c)| c)
            .sum::<f64>()
    };
    let five = q2_costs(5).await;
    let fifty = q2_costs(50).await;
    assert!(total(&fifty) > total(&five), "{fifty:?} vs {five:?}");
    let aggregate = asap_planner::OperatorKind::Aggregate;
    assert!(
        of(&fifty, aggregate) > of(&five, aggregate),
        "{fifty:?} vs {five:?}"
    );
}

/// The `drill_cnt` intent's facts at scale x1: `flows` 20,000 rows/s over 10,000 hosts,
/// `auth` 10,000 rows/s over 10,000 hosts and 100,000 users.
fn drill_cnt_x1_data() -> DataWorkload {
    serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 30_000, "max_out_of_order_ms": 2_000}},
        "sources": {
            "flows": {"series_count": 10_000, "sample_interval": 500,
                "distinct_values_per_label": {"host": 10_000}, "rows_held": 72_000_000,
                "max_distinct_per_evaluation": 100_000},
            "auth": {"series_count": 100_000, "sample_interval": 10_000,
                "distinct_values_per_label": {"host": 10_000, "user": 100_000},
                "rows_held": 6_000_000, "max_distinct_per_evaluation": 100_000},
        },
    }))
    .unwrap()
}

/// The `drill_cnt` intent (q1 the top 10 hosts of `flows` over 1 h, q2
/// their users' `auth` rows over 10 min).
const DRILL_CNT: &str = "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10
    REQUIRE ERROR rel <= 0.05 DELTA 0.05;
q2: SELECT user, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes'
    GROUP BY user REQUIRE ERROR rel <= 0.05 DELTA 0.05;";

/// `drill_cnt`'s q1 ranks the hosts of `flows` and q2 reads its top 10
/// in `auth`: q2's IN-list is costed as `auth`'s 10 heaviest hosts, which
/// the report lists as an assumed data fact (cost only). Ranked over
/// `auth` itself, the binding needs no such assumption.
#[tokio::test]
async fn a_binding_ranked_over_another_source_is_an_assumed_data_fact() {
    use asap_types::workload::{AssumedDataFact, DataFactAssumption};
    let data = drill_cnt_x1_data();
    let (_, report) = planned_excluding(
        DRILL_CNT,
        &data,
        IntentPlanningMode::IntentOnDemandHoles,
        serde_json::json!([]),
    )
    .await;
    let fact = AssumedDataFact {
        sources: vec!["auth".into()],
        assumption: DataFactAssumption::HeaviestValuesOfAnotherSource {
            variable: "Y".into(),
            ranked_sources: vec!["flows".into()],
        },
    };
    assert!(
        report.assumed_data_facts.contains(&fact),
        "{:?}",
        report.assumed_data_facts
    );
    assert!(!fact.accuracy_target_depends_on_it());
    let (_, same_source) = planned_excluding(
        &DRILL_CNT.replace("FROM flows", "FROM auth"),
        &data,
        IntentPlanningMode::IntentOnDemandHoles,
        serde_json::json!([]),
    )
    .await;
    assert!(!same_source.assumed_data_facts.iter().any(|fact| matches!(
        fact.assumption,
        DataFactAssumption::HeaviestValuesOfAnotherSource { .. }
    )));
}

/// At `drill_cnt` x1, 10 of 10,000 hosts bound, q2 reading them at
/// query time (≈0.15/s) is far cheaper than keeping a (host, user) state
/// for every binding (≈68/s): the full intent keeps none and costs what
/// the on-demand plan costs.
#[tokio::test]
async fn full_intent_keeps_no_state_for_a_small_binding() {
    let data = drill_cnt_x1_data();
    let (full, full_report) = planned_excluding(
        DRILL_CNT,
        &data,
        IntentPlanningMode::IntentFull,
        serde_json::json!([]),
    )
    .await;
    let (_, on_demand_report) = planned_excluding(
        DRILL_CNT,
        &data,
        IntentPlanningMode::IntentOnDemandHoles,
        serde_json::json!([]),
    )
    .await;
    assert!(ingestion_states_read(&full, "q2").is_empty());
    assert_eq!(
        full_report.cost_per_second,
        on_demand_report.cost_per_second
    );
}
