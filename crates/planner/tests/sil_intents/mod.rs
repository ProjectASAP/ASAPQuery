//! Planning a SIL intent (`asap_planner::intent`): the size of each
//! binding from the planner's own estimate of the upstream's result rows,
//! the lowering to a `PlanningWorkload` (IN-lists of placeholders, rates as
//! schedules, per-query requirements, group latency bounds), the round
//! metadata a data plane runs the plan with, the guard that keeps every
//! hole at query time, and the three planning modes.

mod measured_cost_file;

use std::collections::{BTreeMap, BTreeSet};

use asap_frontend_sil::{parse_intents, HolePosition};
use asap_planner::intent::{
    lower_intents, plan_intents, IntentError, IntentPlan, IntentPlanningMode,
    IntentPlanningOptions, LoweredIntents,
};
use asap_planner::{plan_installable, FrontendInput, PlanningModels, SqlCatalog, UserInput};
use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::ir::properties::selection::{constraint_of, Constraint};
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::scalar::expr_ir::ScalarValue;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{NonASAPOp, Operator, OperatorNode};
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::stages::Lifetime;
use asap_types::workload::{DataWorkload, QueryRecurrence, RepeatedDemand, RepetitionInterval};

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
) -> Result<LoweredIntents, IntentError> {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    lower_intents(&intents, &catalog(), data, options).await
}

async fn lowered(queries: &str) -> LoweredIntents {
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
fn text_of<'a>(lowered: &'a LoweredIntents, query_id: &str) -> &'a str {
    let index = query_index(lowered, query_id);
    let entries: Vec<_> = lowered.workload.query_workload.entries().collect();
    // Leak to keep the signature simple in tests.
    Box::leak(entries[index].query.0.clone().into_boxed_str())
}

fn query_index(lowered: &LoweredIntents, query_id: &str) -> usize {
    round_query(lowered, query_id).query_index
}

/// Query `query_id` in whichever clock's entry holds it.
fn round_query<'a>(
    lowered: &'a LoweredIntents,
    query_id: &str,
) -> &'a asap_planner::intent::IntentRoundQuery {
    lowered
        .intent_rounds
        .iter()
        .flat_map(|round| &round.queries)
        .find(|q| q.query_id == query_id)
        .unwrap_or_else(|| panic!("no query {query_id}"))
}

/// The planned value count of `query_id`'s only bind slot.
fn slot_size(lowered: &LoweredIntents, query_id: &str) -> u64 {
    let slots = &round_query(lowered, query_id).bind_slots;
    assert_eq!(slots.len(), 1, "{query_id}: {slots:?}");
    slots[0].planned_value_count
}

/// Number of `'__sil_…'` placeholder literals in `text`.
fn placeholders_in(text: &str) -> usize {
    text.matches("'__sil_").count()
}

const Q1_TOP_10_HOSTS: &str = "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10
    REQUIRE ERROR rank <= 0.01 DELTA 0.05, LATENCY <= 50ms;";

const Q2_USERS_OF_Y: &str = "q2: SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user
    REQUIRE EXACT, LATENCY <= 100ms;";

/// `LIMIT 10` bounds `$Y` to 10 values, below the 300 hosts: q2's text has
/// 10 distinct placeholders, and its lowered filter is `Constraint::In` of
/// 10 values.
#[tokio::test]
async fn in_list_size_from_limit() {
    let lowered = lowered(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")).await;
    assert_eq!(slot_size(&lowered, "q2"), 10);
    let text = text_of(&lowered, "q2");
    assert_eq!(placeholders_in(text), 10, "{text}");
    let slot = &round_query(&lowered, "q2").bind_slots[0];
    let distinct: BTreeSet<String> = slot
        .placeholder_values
        .iter()
        .map(|v| format!("{v:?}"))
        .collect();
    assert_eq!(distinct.len(), 10);
    // The SQL frontend's IN-list is a 10-value `Constraint::In`.
    let root = asap_frontend_sql::lower_sql(text, &catalog())
        .await
        .unwrap();
    let in_values = in_constraint_sizes(&root);
    assert_eq!(in_values, [10], "{text}");
}

/// The size of each `Constraint::In` a Filter or Scan predicate of `root`
/// states.
fn in_constraint_sizes(root: &std::rc::Rc<OperatorNode>) -> Vec<usize> {
    let mut sizes = Vec::new();
    let mut stack = vec![root.clone()];
    while let Some(node) = stack.pop() {
        if let Operator::NonASAP(op) = &node.operator {
            if matches!(op, NonASAPOp::Filter { .. } | NonASAPOp::Scan { .. }) {
                for expr in op.scalar_exprs() {
                    let conjuncts = match expr {
                        asap_types::ir::ScalarExpr::BoolAnd(items) => items.iter().collect(),
                        other => vec![other],
                    };
                    for conjunct in conjuncts {
                        if let Some((_, Constraint::In(values))) = constraint_of(conjunct) {
                            sizes.push(values.len());
                        }
                    }
                }
            }
        }
        stack.extend(node.children().into_iter().cloned());
    }
    sizes
}

/// Without a LIMIT, `GROUP BY host` returns at most the 300 declared hosts.
#[tokio::test]
async fn in_list_size_from_group_by() {
    let lowered = lowered(&format!(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host REQUIRE EXACT;\n{Q2_USERS_OF_Y}"
    ))
    .await;
    assert_eq!(slot_size(&lowered, "q2"), 300);
    assert_eq!(placeholders_in(text_of(&lowered, "q2")), 300);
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
    let slot = &round_query(&lowered, "q2").bind_slots[0];
    assert_eq!(slot.position, HolePosition::Comparison);
    assert_eq!(slot.planned_value_count, 1);
    assert_eq!(slot.placeholder_values.len(), 1);
    assert!(
        !text_of(&lowered, "q2").contains("$T"),
        "{}",
        text_of(&lowered, "q2")
    );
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

/// `KEYS ~n` is used only when the planner cannot bound the binder's
/// rows; with neither, lowering fails.
#[tokio::test]
async fn keys_is_only_a_fallback() {
    let reader = "q2: SELECT count(*) FROM auth WHERE host IN $Y REQUIRE EXACT;";
    let unknown = format!(
        "q1: ($Y, _) := KEYS ~50 SELECT host, count(*) FROM events GROUP BY host REQUIRE EXACT;\n{reader}"
    );
    assert_eq!(slot_size(&lowered(&unknown).await, "q2"), 50);
    let declared = format!(
        "q1: ($Y, _) := KEYS ~50 SELECT host, count(*) FROM flows GROUP BY host REQUIRE EXACT;\n{reader}"
    );
    assert_eq!(slot_size(&lowered(&declared).await, "q2"), 300);
    let neither = format!(
        "q1: ($Y, _) := SELECT host, count(*) FROM events GROUP BY host REQUIRE EXACT;\n{reader}"
    );
    let error = lowered_with(&neither, &data(300, 1000, 1000.0), &Default::default())
        .await
        .expect_err("no bound on $Y");
    assert!(
        matches!(error, IntentError::BindingSizeUnknown { .. }),
        "{error:?}"
    );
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
fn schedule_of(lowered: &LoweredIntents, query_id: &str) -> (u32, Option<f64>) {
    let entries: Vec<_> = lowered.workload.query_workload.entries().collect();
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

/// A reader of `$Y` depends on q1's column 0 (a data plane skips it on an
/// empty binding); q1 depends on nothing.
#[tokio::test]
async fn depends_on_names_the_upstream_column() {
    let lowered = lowered(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")).await;
    let q1 = round_query(&lowered, "q1");
    assert!(q1.depends_on.is_empty());
    assert_eq!(q1.output_variables, [Some("Y".to_string()), None]);
    let q2 = round_query(&lowered, "q2");
    assert_eq!(q2.depends_on.len(), 1);
    assert_eq!(
        (
            q2.depends_on[0].variable.as_str(),
            q2.depends_on[0].upstream_query_id.as_str(),
            q2.depends_on[0].output_position
        ),
        // Column 1 of the plan's result: SQL's `ORDER BY c DESC LIMIT 10`
        // is a top-k, whose result is `[topk_10, host]`.
        ("Y", "q1", 1)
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
    let entries: Vec<_> = lowered.workload.query_workload.entries().collect();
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
    let bounds = serde_json::to_value(&lowered.workload.query_workload).unwrap();
    assert_eq!(
        bounds["group_latency_bounds"],
        serde_json::json!([{"query_indices": [0, 1], "max_latency_ms": 15.0}])
    );
    assert_eq!(
        lowered.intent_rounds[0].group_latency_bounds[0].query_ids,
        ["q1", "q2"]
    );
}

/// The reader of the probe on main: `count(*)` by user over `host IN $Y`
/// folds the IN-list into an ingestion-time Scan without the guard.
const Q2_COUNT_BY_USER: &str = "q2: SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;";

const Q1_TOP_5_HOSTS_EXACT: &str = "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;";

/// Whether `node`'s scalar expressions (payload JSON) hold a placeholder.
fn holds_placeholder(node: &asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode) -> bool {
    serde_json::to_string(&node.payload)
        .unwrap()
        .contains("__sil_")
}

/// In every mode, a node holding a placeholder runs at query time within
/// one evaluation, and the bind slots name exactly such nodes, together
/// holding every placeholder of the slot.
#[tokio::test]
async fn hole_filter_never_runs_at_ingestion_and_bind_slots_name_it() {
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let options = IntentPlanningOptions {
            mode,
            ..Default::default()
        };
        let (planned, _) = planned_with(
            &format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}"),
            &data(20, 50, 10_000.0),
            &options,
        )
        .await;
        let dag = &planned.plan.dag;
        for node in &dag.nodes {
            if holds_placeholder(node) {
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
        let q2 = planned.intent_rounds[0]
            .queries
            .iter()
            .find(|q| q.query_id == "q2")
            .unwrap();
        assert!(q2.query_index < dag.roots.len(), "{mode:?}");
        let slot = &q2.bind_slots[0];
        assert!(!slot.plan_node_ids.is_empty(), "{mode:?}");
        let mut text = String::new();
        for id in &slot.plan_node_ids {
            let node = dag.nodes.iter().find(|n| n.id == *id).unwrap();
            assert_eq!(node.output_state.timing, ExecutionTiming::QueryTime);
            text += &serde_json::to_string(&node.payload).unwrap();
        }
        for value in &slot.placeholder_values {
            let shown = serde_json::to_string(value).unwrap();
            assert!(text.contains(&shown), "{mode:?}: {shown} in no slot node");
        }
    }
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

/// The value of the intent on a tiny intent, every 10 s over the last 10
/// minutes, 20 hosts and 50 users, 10,000 rows a second per table: q1 the
/// top 5 hosts of `flows`; q2 and q3 count those hosts' `auth` rows per
/// host and per user. No hole-free query reads `auth`, so only the
/// lightcone keeps `auth` state for every binding.
/// - query at a time: q1 keeps its own per-host state of `flows`; q2 and
///   q3, reading a hole, scan `auth` rows at query time;
/// - intent, on-demand holes: the same, planned together (q2 and q3 may
///   share query-time work), no lightcone;
/// - full intent: q2 and q3 read `auth` states kept per host, and per
///   (host, user), for every binding; cheaper than scanning 6,000,000
///   rows every round. The lightcone queries that brought those states
///   are not answered, so the plan has no root for them.
/// Each mode's plans include the previous one's, so the costs do not rise.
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
    assert_eq!(ingestion_states_read(&alone, "q1"), [host()]);
    assert!(ingestion_states_read(&alone, "q2").is_empty());
    assert!(ingestion_states_read(&alone, "q3").is_empty());
    assert!(alone.lightcone_query_indices.is_empty());

    assert_eq!(ingestion_states_read(&on_demand, "q1"), [host()]);
    assert!(ingestion_states_read(&on_demand, "q2").is_empty());
    assert!(ingestion_states_read(&on_demand, "q3").is_empty());
    assert!(on_demand.lightcone_query_indices.is_empty());

    assert_eq!(ingestion_states_read(&full, "q3"), [host_user()]);
    assert!(!ingestion_states_read(&full, "q2").is_empty());
    // The lightcone queries' states are read by q2 and q3; the plan
    // answers no lightcone query (answering one only adds cost), so none is
    // in the plan.
    assert!(full.lightcone_query_indices.is_empty());
    assert_eq!(full.plan.query_texts.len(), 3);

    assert!(
        full_cost < on_demand_cost && on_demand_cost <= alone_cost,
        "full {full_cost} < on-demand {on_demand_cost} <= alone {alone_cost}"
    );
    assert_eq!(full.planning_mode, IntentPlanningMode::IntentFull);
}

/// The output is JSON with the contract's keys and reads back.
#[tokio::test]
async fn intent_plan_json_round_trips() {
    let (planned, _) = planned_with(
        &format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}\nGROUP (q1, q2) LATENCY <= 15ms;"),
        &data(20, 50, 10_000.0),
        &IntentPlanningOptions::default(),
    )
    .await;
    let json = serde_json::to_value(&planned).unwrap();
    for key in [
        "planning_mode",
        "plan",
        "lightcone_query_indices",
        "intent_rounds",
    ] {
        assert!(json.get(key).is_some(), "{key}");
    }
    let round = &json["intent_rounds"][0];
    assert_eq!(round["round_interval_ms"], 10_000);
    assert_eq!(
        round["group_latency_bounds"][0]["query_ids"],
        serde_json::json!(["q1", "q2"])
    );
    // Deleted: always 0, or derivable from the other keys.
    for key in ["round_phase_ms", "group_latency_ms"] {
        assert!(round.get(key).is_none(), "{key}");
    }
    let q2 = &round["queries"][1];
    for key in [
        "query_id",
        "query_index",
        "output_variables",
        "depends_on",
        "bind_slots",
    ] {
        assert!(q2.get(key).is_some(), "{key}");
    }
    // `plan_root` is `plan.dag.roots[query_index]`; `skip_if_empty` is
    // `!depends_on.is_empty()`; `rate` was a record no reader used.
    for key in ["plan_root", "rate", "skip_if_empty"] {
        assert!(q2.get(key).is_none(), "{key}");
    }
    assert_eq!(q2["bind_slots"][0]["position"], "in_list");
    let back: IntentPlan = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&back).unwrap(), json);
    // The plan's query texts are the intent's, then the lightcone queries.
    assert_eq!(
        planned.plan.query_texts.len(),
        2 + planned.lightcone_query_indices.len()
    );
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
) -> Result<LoweredIntents, IntentError> {
    let intents = parse_intents(text).expect("a well-formed intent");
    lower_intents(&intents, &catalog(), &data(300, 1000, 1000.0), options).await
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

async fn lowered_packets(queries: &str) -> Result<LoweredIntents, IntentError> {
    let intents = parse_intents(&intent_text(queries)).expect("a well-formed intent");
    lower_intents(
        &intents,
        &packets_catalog(),
        &data(300, 1000, 1000.0),
        &IntentPlanningOptions::default(),
    )
    .await
}

/// `variable`'s column in its binder's result, as q2's dependency names it.
fn bound_position(lowered: &LoweredIntents, reader: &str, variable: &str) -> usize {
    round_query(lowered, reader)
        .depends_on
        .iter()
        .find(|d| d.variable == variable)
        .unwrap_or_else(|| panic!("{reader} does not read ${variable}"))
        .output_position
}

const Q2_PACKETS_OF_P: &str =
    "q2: SELECT count(*) AS n FROM packets WHERE src_ip / 256 IN $P REQUIRE EXACT;";

/// An aliased computed group key ranked by a top-k: the result is
/// `[topk_5, <key>]` and the plan does not keep the alias, so `$P` is
/// column 1 (the prefix), not column 0 (the byte sums), and its
/// placeholders have the key's type (Int64).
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
    let slot = &round_query(&lowered, "q2").bind_slots[0];
    assert!(
        matches!(slot.placeholder_values[0], ScalarValue::Int64(_)),
        "{:?}",
        slot.placeholder_values[0]
    );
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
        assert_eq!(q2.bind_slots.len(), 1, "{mode:?}");
        assert_eq!(q2.bind_slots[0].planned_value_count, 10, "{mode:?}");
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
fn exclusive_choice_of(lowered: &LoweredIntents, query_id: &str) -> Option<String> {
    let entries: Vec<_> = lowered.workload.query_workload.entries().collect();
    match &entries[query_index(lowered, query_id)].recurrence {
        QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
            exclusive_choice, ..
        }) => exclusive_choice.clone(),
        other => panic!("{other:?}"),
    }
}

/// A choice lowers to one entry per alternative, requested at its
/// probability times the query's own fraction (here a dependent at rate
/// 0.5) and marked with the choice, and to one round query per
/// alternative saying which choice it is one alternative of.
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

/// The cost per second of the plan the two-pass `IntentFull` kept: the
/// cheaper of the intent planned without lightcone queries
/// (`IntentOnDemandHoles`) and with every lightcone query answered (a
/// failed plan with them is dropped, as the two passes did).
async fn two_pass_cost(
    text: &str,
    catalog: &SqlCatalog,
    data: &DataWorkload,
    models: PlanningModels<'_>,
) -> f64 {
    let intents = parse_intents(text).expect("a well-formed intent");
    let (_, without) = plan_intents(
        &intents,
        catalog,
        data,
        models,
        &IntentPlanningOptions {
            mode: IntentPlanningMode::IntentOnDemandHoles,
            ..Default::default()
        },
    )
    .await
    .expect("the intent plans without lightcones");
    let without = without.cost_per_second.expect("cost model 1");
    let lowered = lower_intents(&intents, catalog, data, &IntentPlanningOptions::default())
        .await
        .expect("the intent lowers");
    if lowered.lightcone_query_indices.is_empty() {
        return without;
    }
    let mut capabilities = models.deployment_capabilities.clone();
    capabilities
        .excluded_candidates
        .extend(lowered.hole_exclusions.iter().cloned());
    let with = plan_installable(UserInput::new(
        &lowered.workload,
        FrontendInput::Sql { catalog },
        models.with_deployment_capabilities(&capabilities),
    ))
    .await
    .ok()
    .and_then(|(_, report)| report.cost_per_second);
    with.map_or(without, |with| with.min(without))
}

/// `IntentFull`'s cost per second, planned as `plan_intents` plans it, and
/// its plan.
async fn intent_full(
    text: &str,
    catalog: &SqlCatalog,
    data: &DataWorkload,
    models: PlanningModels<'_>,
) -> (IntentPlan, f64) {
    let intents = parse_intents(text).expect("a well-formed intent");
    let (plan, report) = plan_intents(
        &intents,
        catalog,
        data,
        models,
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("the intent plans");
    (plan, report.cost_per_second.expect("cost model 1"))
}

/// Planned once with the lightcone queries left unanswered, `IntentFull`
/// is never dearer than the cheaper of the two plans it used to make
/// (without lightcone queries, and with all of them answered), and the
/// plan answers only the intent's own queries.
#[tokio::test]
async fn intent_full_once_is_no_dearer_than_two_passes() {
    let programs = [
        intent_text(&format!(
            "{Q1_TOP_5_HOSTS_EXACT}
             q2: SELECT host, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY host REQUIRE EXACT;
             q3: SELECT user, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;"
        )),
        intent_text(&format!("{Q1_TOP_5_HOSTS_EXACT}\n{Q2_COUNT_BY_USER}")),
        intent_text(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")),
        CLOCKS.to_string(),
    ];
    for (hosts, users, rows_per_second) in [(20, 50, 10_000.0), (300, 1000, 1000.0)] {
        let data = data(hosts, users, rows_per_second);
        for text in &programs {
            let models = PlanningModels::builtin();
            let (once, once_cost) = intent_full(text, &catalog(), &data, models).await;
            let two_passes = two_pass_cost(text, &catalog(), &data, models).await;
            assert!(
                once_cost <= two_passes * (1.0 + 1e-9),
                "{text}: once {once_cost} > two passes {two_passes}"
            );
            assert!(once.lightcone_query_indices.is_empty(), "{text}");
            let intent_queries: usize = once.intent_rounds.iter().map(|r| r.queries.len()).sum();
            assert_eq!(once.plan.query_texts.len(), intent_queries, "{text}");
        }
    }
}

/// The same check on every intent config under the directory
/// `ASAP_SIL_INTENT_CONFIGS` names whose name ends in `.c1r1`: each holds
/// `intent.sil`, `tables.json` (`{table: [[column, type], ...]}`, `ts`
/// added first) and `data.json`, planned under cost model 1 with raw data
/// retained, query-time results not kept and final results cached.
/// Skipped when the variable is unset.
#[tokio::test]
#[ignore = "needs ASAP_SIL_INTENT_CONFIGS"]
async fn intent_full_once_is_no_dearer_on_intent_configs() {
    let Ok(root) = std::env::var("ASAP_SIL_INTENT_CONFIGS") else {
        return;
    };
    let mut dirs: Vec<_> = std::fs::read_dir(&root)
        .expect("a config directory")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(".c1r1"))
        .collect();
    dirs.sort();
    assert!(!dirs.is_empty(), "no *.c1r1 config under {root}");
    let capabilities = asap_planner::DeploymentCapabilities {
        supported_summaries: None,
        raw_data_retained: true,
        query_time_results_retained: false,
        final_query_results_cached: true,
        ..Default::default()
    };
    let cost_inputs = asap_planner::CostInputs::default();
    for dir in dirs {
        let read = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap();
        let tables: BTreeMap<String, Vec<(String, String)>> =
            serde_json::from_str(&read("tables.json")).unwrap();
        let mut catalog = SqlCatalog::new();
        for (table, columns) in &tables {
            let mut fields = vec![Field::plain("ts", DataType::Timestamp, false)];
            for (name, data_type) in columns {
                let data_type = match data_type.as_str() {
                    "Utf8" => DataType::Utf8,
                    "Int64" => DataType::Int64,
                    "Float64" => DataType::Float64,
                    other => panic!("column type {other}"),
                };
                fields.push(Field::plain(name, data_type, false));
            }
            catalog = catalog.with_table(table, Schema::with_time_index(fields, 0, vec![]));
        }
        let data: DataWorkload = serde_json::from_str(&read("data.json")).unwrap();
        let text = read("intent.sil");
        let models = PlanningModels::builtin()
            .with_deployment_capabilities(&capabilities)
            .with_cost_inputs(&cost_inputs);
        let started = std::time::Instant::now();
        let two_passes = two_pass_cost(&text, &catalog, &data, models).await;
        let two_passes_s = started.elapsed().as_secs_f64();
        let started = std::time::Instant::now();
        let (once, once_cost) = intent_full(&text, &catalog, &data, models).await;
        let once_s = started.elapsed().as_secs_f64();
        eprintln!(
            "{}: two passes {two_passes} ({two_passes_s:.3} s), once {once_cost} ({once_s:.3} s)",
            dir.display()
        );
        assert!(
            once_cost <= two_passes * (1.0 + 1e-9),
            "{}: once {once_cost} > two passes {two_passes}",
            dir.display()
        );
        assert!(once.lightcone_query_indices.is_empty(), "{}", dir.display());
    }
}

// ---- Placeholders are distinct across variables and intents ----

/// Every bind slot's placeholders are its own: two Int64 variables read by
/// one query, and one variable name (`$Y`) bound in two intents, get
/// disjoint placeholder values, so no plan node (and no memo group shared
/// by hash-consing) holds the placeholders of two variables.
#[tokio::test]
async fn placeholders_are_distinct_across_variables_and_intents() {
    let text = "INTENT a EVERY 10s;
        q1: ($P, $B) := SELECT src_ip / 256 AS p24, sum(bytes) AS b FROM packets
            GROUP BY p24 ORDER BY b DESC LIMIT 5 REQUIRE EXACT;
        q2: SELECT count(*) AS n FROM packets WHERE src_ip / 256 IN $P AND bytes IN $B REQUIRE EXACT;
        q3: ($Y) := SELECT host FROM flows GROUP BY host ORDER BY host LIMIT 5 REQUIRE EXACT;
        q4: SELECT count(*) AS n FROM auth WHERE host IN $Y REQUIRE EXACT;
        INTENT b EVERY 10s;
        r1: ($Y) := SELECT host FROM flows GROUP BY host ORDER BY host LIMIT 5 REQUIRE EXACT;
        r2: SELECT count(*) AS n FROM auth WHERE host IN $Y REQUIRE EXACT;";
    let intents = parse_intents(text).expect("a well-formed program");
    let lowered = lower_intents(
        &intents,
        &packets_catalog(),
        &data(300, 1000, 1000.0),
        &IntentPlanningOptions::default(),
    )
    .await
    .unwrap();
    let mut seen: Vec<(String, String)> = Vec::new();
    for round in &lowered.intent_rounds {
        for query in &round.queries {
            for slot in &query.bind_slots {
                for value in &slot.placeholder_values {
                    let owner = format!(
                        "{}.{}.${}",
                        round.intent_name, query.query_id, slot.variable
                    );
                    let value = format!("{value:?}");
                    if let Some((other, _)) = seen.iter().find(|(_, v)| *v == value) {
                        panic!("{value} is a placeholder of both {other} and {owner}");
                    }
                    seen.push((owner, value));
                }
            }
        }
    }
    assert!(seen.len() >= 4 * 5, "{seen:?}");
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
/// than binding 5, and its time range over the rows read costs 10x as
/// much (the scan's raw data kept, the per-request cost and the
/// aggregate's per-group work do not scale with |$Y|).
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
            assert_eq!(slot_size_of(&plan, "q2"), k as u64);
            own_costs(&plan, &report, "q2")
        }
    };
    let total =
        |costs: &[(asap_planner::OperatorKind, f64)]| costs.iter().map(|(_, c)| c).sum::<f64>();
    let range = |costs: &[(asap_planner::OperatorKind, f64)]| {
        costs
            .iter()
            .filter(|(operator, _)| *operator == asap_planner::OperatorKind::TimeRange)
            .map(|(_, c)| c)
            .sum::<f64>()
    };
    let five = q2_costs(5).await;
    let fifty = q2_costs(50).await;
    assert!(total(&fifty) > total(&five), "{fifty:?} vs {five:?}");
    let ratio = range(&fifty) / range(&five);
    assert!(
        (ratio - 10.0).abs() < 0.1,
        "time range {ratio}x: {fifty:?} vs {five:?}"
    );
}

/// The planned value count of `query_id`'s only bind slot in a plan.
fn slot_size_of(plan: &IntentPlan, query_id: &str) -> u64 {
    plan.intent_rounds[0]
        .queries
        .iter()
        .find(|q| q.query_id == query_id)
        .unwrap()
        .bind_slots[0]
        .planned_value_count
}

/// The lightcone's state is kept for every host whatever the binding
/// (the hole guard keeps the IN-list at query time): the full-mode
/// workload planned with the hole guard and no query-time scan (so q2
/// reads the lightcone) builds the same chains at the same costs for
/// |$Y| = 5 and 50 (the wider levels kept over them may differ: they trade
/// off against the query-time merge, which shrinks with |$Y|). (`plan_intents` cannot force it: its plan without
/// the lightcone must be feasible too.)
#[tokio::test]
async fn the_lightcone_build_does_not_shrink_with_the_binding_size() {
    let data = data(60, 1_000, 10_000.0);
    let ingestion_costs = |k| {
        let queries = top_k_hosts_then_their_users(k);
        let data = data.clone();
        async move {
            let full = IntentPlanningOptions {
                mode: IntentPlanningMode::IntentFull,
                ..Default::default()
            };
            let lowered = lowered_with(&queries, &data, &full).await.unwrap();
            assert!(!lowered.lightcone_query_indices.is_empty(), "|$Y| = {k}");
            let mut capabilities = PlanningModels::builtin().deployment_capabilities.clone();
            capabilities
                .excluded_candidates
                .extend(lowered.hole_exclusions.iter().cloned());
            capabilities.excluded_candidates.push(
                serde_json::from_value(
                    serde_json::json!({"timing": "query_time", "operator": "Scan"}),
                )
                .unwrap(),
            );
            let catalog = catalog();
            let (plan, report) = asap_planner::plan_installable(asap_planner::UserInput::new(
                &lowered.workload,
                asap_planner::FrontendInput::Sql { catalog: &catalog },
                PlanningModels::builtin().with_deployment_capabilities(&capabilities),
            ))
            .await
            .expect("the full-mode workload plans");
            let q2 = plan.dag.roots[query_index(&lowered, "q2")];
            assert!(
                reached(&plan.dag, q2).iter().any(|node| {
                    node.output_state.timing == ExecutionTiming::IngestionTime
                        && node.output_schema.fields.iter().any(|f| f.name == "user")
                        && node.output_schema.fields.iter().any(|f| f.name == "host")
                }),
                "|$Y| = {k}: q2 reads the (host, user) lightcone"
            );
            let mut costs: Vec<String> = report
                .predicted_usage
                .per_node
                .iter()
                .filter(|node| {
                    node.timing == ExecutionTiming::IngestionTime
                        && node.operator == asap_planner::OperatorKind::SummaryTumblingWindowChain
                })
                .map(|node| format!("{:?} {:.9e}", node.operator, node.cost_per_second.unwrap()))
                .collect();
            costs.sort();
            costs
        }
    };
    assert_eq!(ingestion_costs(5).await, ingestion_costs(50).await);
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
/// query time (≈0.15/s) is far cheaper than keeping the (host, user)
/// lightcone (≈68/s): the full intent keeps no lightcone query and costs
/// what the on-demand plan costs.
#[tokio::test]
async fn full_intent_drops_the_lightcone_for_a_small_binding() {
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
    assert!(full.lightcone_query_indices.is_empty());
    assert_eq!(
        full_report.cost_per_second,
        on_demand_report.cost_per_second
    );
}

/// A count-ranked `ORDER BY … DESC LIMIT k` binds the heaviest hosts: the
/// lowering lists its binding's placeholders in the data workload's
/// `heaviest_value_placeholders`, which the cost model reads with a
/// declared skew; a `GROUP BY` without a ranking binds no heaviest values.
#[tokio::test]
async fn a_count_ranked_binding_marks_its_placeholders_heaviest() {
    use asap_types::ir::scalar::ScalarValue;
    let top = lowered(&format!("{Q1_TOP_10_HOSTS}\n{Q2_USERS_OF_Y}")).await;
    assert_eq!(
        top.workload
            .data_workload
            .as_ref()
            .unwrap()
            .heaviest_value_placeholders,
        (0..10)
            .map(|i| ScalarValue::Utf8(format!("__sil_Y_{i}")))
            .collect::<Vec<_>>()
    );
    let all = lowered(&format!(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host REQUIRE EXACT;\n{Q2_USERS_OF_Y}"
    ))
    .await;
    assert!(all
        .workload
        .data_workload
        .as_ref()
        .unwrap()
        .heaviest_value_placeholders
        .is_empty());
}

/// A binding ranked by a sum (`ORDER BY sum(bytes) DESC LIMIT 10`) holds
/// the hosts with the most bytes, not the hosts with the most rows: its
/// placeholders are not listed heaviest, so `host IN $Y` keeps k/N of the
/// rows under a declared skew, not H_k/H_N.
#[tokio::test]
async fn a_sum_ranked_binding_marks_no_placeholder_heaviest() {
    let by_bytes = lowered(&format!(
        "q1: ($Y, _) := SELECT host, sum(bytes) AS b FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY b DESC LIMIT 10 REQUIRE EXACT;\n{Q2_USERS_OF_Y}"
    ))
    .await;
    assert!(by_bytes
        .workload
        .data_workload
        .as_ref()
        .unwrap()
        .heaviest_value_placeholders
        .is_empty());
}

/// The top 10 (host, user) pairs by count do not hold the 10 heaviest
/// hosts (one heavy host may fill several of them), and the top 10 hosts
/// among the rows with `dst = 'db'` are the heaviest of those rows, not of
/// the column: neither binding marks its placeholders heaviest, so
/// `host IN $Y` keeps k/N of the rows.
#[tokio::test]
async fn a_binding_ranked_over_several_keys_or_filtered_rows_marks_no_placeholder_heaviest() {
    for binder in [
        "q1: ($Y, _, _) := SELECT host, user, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host, user ORDER BY c DESC LIMIT 10 REQUIRE EXACT;",
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE dst = 'db' AND ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10 REQUIRE EXACT;",
    ] {
        let lowered = lowered(&format!("{binder}\n{Q2_USERS_OF_Y}")).await;
        assert!(
            lowered
                .workload
                .data_workload
                .as_ref()
                .unwrap()
                .heaviest_value_placeholders
                .is_empty(),
            "{binder}"
        );
    }
}

/// A count-ranked `LIMIT 1` read by `host = $Y` binds the heaviest host
/// as an `IN`-list of one does: its placeholder is listed heaviest, so the
/// equality keeps the top host's share under a declared skew (H_1/H_N,
/// 0.102 of 10,000 at s = 1), not 1/N.
#[tokio::test]
async fn a_top_1_binding_read_by_an_equality_marks_its_placeholder_heaviest() {
    let top = lowered(
        "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 1 REQUIRE EXACT;
         q2: SELECT user, count(*) AS c FROM auth WHERE host = $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;",
    )
    .await;
    assert_eq!(
        round_query(&top, "q2").bind_slots[0].position,
        HolePosition::Comparison
    );
    assert_eq!(
        top.workload
            .data_workload
            .as_ref()
            .unwrap()
            .heaviest_value_placeholders
            .len(),
        1
    );
}
