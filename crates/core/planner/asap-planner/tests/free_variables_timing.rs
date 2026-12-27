//! The planner plans a workload whose queries read free variables. Stage 2 takes
//! each group's execution timing from its binding time, the planning modes
//! differ by which candidates may serve a free variable (`FreeVariableServing`), a free variable
//! relation is costed by its declared rows, and the executor reads a free variable
//! relation from the rows bound to it for the run. The triage tables have
//! 300 hosts and 1000 users (`data()`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use asap_accuracy::NoMeasuredGuarantees;
use asap_executor::physical_planner::compile;
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::sources::{BoundFreeVariableRelations, InMemoryDataStore};
use asap_executor::values::Value;
use asap_executor::Batch;
use asap_frontend_sil::parse_intents;
use asap_planner::intent::IntentPlanningMode;
use asap_planner::{
    optimize, OptimizationInput, OptimizationInputError, OptimizeError, PlanningModels,
    Stage1ToStage3Pass,
};
use asap_stage2_physical_optimization::generate_physical_asap_memo_candidates;
use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::deployment_capabilities::{
    CandidateExclusion, DeploymentCapabilities, ExclusionSource,
};
use asap_types::ir::operator::arguments::Source;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::{ASAPOp, FreeVariableId, NonASAPOp, Operator, QueryRoot};
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPOperatorPayload};
use asap_types::stages::{
    BindingTime, FreeVariableServing, LogicalASAPMemoCandidates, MemoGroupId,
    OriginOfCandidateForMemoGroup, PhysicalASAPMemoCandidates, PhysicalCandidate, PruneReason,
    SearchSpacePruning,
};
use asap_types::summary_type::{SketchAlgorithm, StatisticKind};
use asap_types::workload::parsed_workload::ParsedWorkload;
use asap_types::workload::{
    DataWorkload, FreeVariableDomain, FreeVariableValue, PlanningWorkload, Predictability, Query,
    QueryLanguage, QueryRequirements, QueryWorkload, RepeatedDemand, RepeatingEntry,
    RepetitionInterval, SqlDialect, TimestampMs,
};
use futures::{executor::block_on, TryStreamExt};

use super::free_variables_lift::triage;
use super::sil_free_variables::{
    catalog, data, free_variable_relation_nodes, intent_text, passes_1_and_2_serving, plan_in_mode,
    sized_with_targets, table_schema, with_choice_free_variables, with_free_variables, ChoiceAt,
    Lowered, MODES, THR_Q1, TRIAGE_Q1, TRIAGE_Q2, WINDOW_CHOICE,
};
use super::sil_intents::data as ingesting;
use super::sil_intents::round_query_of;

// ── Fixtures ────────────────────────────────────────────────────────────

/// The Stage 2 output of the triage intent (q2 the triage q2), every
/// query `REQUIRE EXACT`, Pass 2 with every candidate.
async fn triage_stage2() -> PhysicalASAPMemoCandidates {
    let logical = triage(TRIAGE_Q2, AccuracyTarget::exact()).await;
    generate_physical_asap_memo_candidates(&logical, &data(), &[], SearchSpacePruning::default())
}

/// The groups of `logical` whose binding time is `Round` or `Ask` (they
/// read a free variable), by index.
fn groups_reading_free_variables(logical: &LogicalASAPMemoCandidates) -> Vec<usize> {
    logical
        .memo
        .groups()
        .iter()
        .enumerate()
        .filter(|(_, group)| group.group_properties.binding_time > BindingTime::Ingestion)
        .map(|(index, _)| index)
        .collect()
}

/// Every Stage 2 alternative of group `group`, kept or pruned.
fn alternatives_of(
    physical: &PhysicalASAPMemoCandidates,
    group: usize,
) -> Vec<asap_types::stages::PhysicalProperties> {
    physical
        .physical_candidates
        .iter()
        .chain(
            physical
                .pruned_candidates
                .iter()
                .map(|pruned| &pruned.candidate),
        )
        .filter(|candidate| candidate.logical_candidate_id.group.0 as usize == group)
        .map(|candidate| candidate.physical_properties)
        .collect()
}

/// `lowered`'s queries as one workload, every query every 10 s, query `i`
/// under `targets[i]`, its free variable table declared.
fn workload_of(
    lowered: &Lowered,
    targets: &[AccuracyTarget],
    data: &DataWorkload,
) -> ParsedWorkload {
    let entry = |target: &AccuracyTarget| RepeatingEntry {
        query: Query("q".into()),
        demand: RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(10_000),
            evaluation_phase: TimestampMs(0),
            requested_fraction: None,
            exclusive_choice: None,
            alternative_index: None,
        },
        requirements: QueryRequirements {
            accuracy: target.clone(),
            max_latency_ms: None,
            exact_bounds: false,
        },
        predictability: Predictability::Predictable { known_at: None },
        range_evaluation: None,
    };
    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language: QueryLanguage::SQL(SqlDialect::DataFusionSQL),
            query_batch: None,
            repeating_queries: Some(targets.iter().map(entry).collect()),
            group_latency_bounds: Vec::new(),
            free_variables: lowered.free_variables.clone(),
        },
        data_workload: Some(data.clone()),
    };
    let roots = lowered
        .queries
        .iter()
        .map(|query| QueryRoot::Operator(query.root.clone()))
        .collect();
    ParsedWorkload::from_roots(workload, roots).expect("one root per query")
}

/// The selected plan of `lowered`, query `i` under `targets[i]`, over
/// `data`, with `models`.
fn plan_of(
    lowered: &Lowered,
    targets: &[AccuracyTarget],
    data: &DataWorkload,
    models: PlanningModels<'_>,
) -> PhysicalASAPDAG {
    let parsed = workload_of(lowered, targets, data);
    optimize(&Stage1ToStage3Pass, OptimizationInput::new(&parsed, models))
        .expect("a workload with free variables plans")
        .plan
}

/// The triage tables at rest (no ingestion pipeline: every node runs at
/// query time), 300 hosts and 1000 users declared.
fn data_at_rest() -> DataWorkload {
    serde_json::from_value(serde_json::json!({
        "arrival": "at_rest",
        "sources": {
            "flows": {"distinct_values_per_label": {"host": 300, "user": 1000}, "rows_held": 1000},
            "auth": {"distinct_values_per_label": {"host": 300, "user": 1000}, "rows_held": 1000},
        },
    }))
    .unwrap()
}

/// The evaluation time of every query run.
const EVALUATION_MS: i64 = 1_800_000_000_000;

/// 12 `auth` rows in the last 10 minutes: host `h{i % 3}`, user `u{i % 4}`.
fn auth_rows() -> Batch {
    let schema = Arc::new(table_schema());
    let rows = (0..12)
        .map(|i: i64| {
            vec![
                Value::Timestamp(EVALUATION_MS - 60_000 * (i % 9) - 1_000),
                Value::Utf8(format!("h{}", i % 3).into()),
                Value::Utf8(format!("u{}", i % 4).into()),
                Value::Utf8("d".into()),
                Value::Float64(100.0),
                Value::Float64(1.0),
                Value::Utf8("r".into()),
                Value::Utf8("s".into()),
            ]
        })
        .collect();
    Batch::try_new(schema, rows).unwrap()
}

/// The rows query `root` of `dag` answers at [`EVALUATION_MS`] over
/// [`auth_rows`] (also bound as `flows`), with each free variable of `bound` bound to
/// its hosts (a one-column `host` relation).
fn run_query(
    dag: &PhysicalASAPDAG,
    root: usize,
    bound: &[(&str, &[&str])],
) -> Result<Vec<Vec<Value>>, String> {
    let roots = [dag.roots[root] as u64];
    let compiled = compile(dag, &[], &roots).map_err(|e| e.to_string())?;
    let table = auth_rows();
    let mut store = InMemoryDataStore::default();
    for name in ["auth", "flows"] {
        store = store
            .with_raw_data(
                Source::Table {
                    table_ref: name.into(),
                },
                table.schema().clone(),
                vec![table.clone()],
            )
            .unwrap();
    }
    let mut store = BoundFreeVariableRelations::new(Arc::new(store));
    for (free_variable, hosts) in bound {
        let schema = dag
            .nodes
            .iter()
            .find_map(|node| match &node.payload {
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::FreeVariableRelation {
                    id,
                    schema,
                }) if id.0 == *free_variable => Some(Arc::new(schema.clone())),
                _ => None,
            })
            .expect("the plan reads the free variable");
        let rows = hosts
            .iter()
            .map(|host| vec![Value::Utf8((*host).into())])
            .collect();
        store = store.bind(
            FreeVariableId::new(*free_variable),
            vec![Batch::try_new(schema, rows).unwrap()],
        );
    }
    // A run's store need not be shared across threads (its streams are
    // local).
    #[allow(clippy::arc_with_non_send_sync)]
    let store = Arc::new(store);
    let instance = compiled.instantiate(store).map_err(|e| e.to_string())?;
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: EVALUATION_MS,
        },
        Limits::default(),
    )
    .unwrap();
    let outputs = instance
        .execute(compiled.roots(), context)
        .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for output in outputs {
        for batch in block_on(output.try_collect::<Vec<_>>()).map_err(|e| e.to_string())? {
            rows.extend(batch.to_rows());
        }
    }
    rows.sort_by_key(|row| format!("{row:?}"));
    Ok(rows)
}

// ── Stage 2: timing from binding time ───────────────────────────────────

/// A group that reads a free variable (the free variable relation, the semi-join of `auth`
/// with `$Y`, the states over the bound rows and q2's root) is offered at
/// query time only and within one evaluation: its rows change with each
/// round's binding.
#[tokio::test]
async fn a_group_reading_a_free_variable_is_offered_query_time_within_one_evaluation() {
    let physical = triage_stage2().await;
    let groups = groups_reading_free_variables(&physical.logical_candidates);
    assert!(!groups.is_empty(), "the triage memo reads $Y");
    let mut offered = 0;
    for group in groups {
        for properties in alternatives_of(&physical, group) {
            offered += 1;
            assert_eq!(
                properties.timing(),
                ExecutionTiming::QueryTime,
                "group {group} offered {properties:?}"
            );
            assert!(
                !properties.is_across_evaluations(),
                "group {group} offered {properties:?}"
            );
        }
    }
    assert!(offered > 0, "the groups reading $Y have alternatives");
}

/// A state kept without the free variable stays offered at ingestion
/// time and across evaluations: the key selection's fine state, the exact
/// count per (host, user) of `auth`, reads no free variable. Its chain of panes
/// (below the `TimeRange` the selection reads over panes) is kept at
/// ingestion time.
#[tokio::test]
async fn a_static_state_below_a_free_variable_is_offered_ingestion_time() {
    let physical = triage_stage2().await;
    let memo = &physical.logical_candidates.memo;
    let mut fine_states = Vec::new();
    for selection in super::free_variables_lift::key_selections(memo) {
        let fine = selection.fine;
        fine_states.push(fine.0 as usize);
        if let asap_types::ir::Operator::NonASAP(NonASAPOp::TimeRange { child, .. }) =
            &memo.groups()[fine.0 as usize].expression
        {
            fine_states.push(child.0 as usize);
        }
    }
    assert!(!fine_states.is_empty(), "q2 has a key selection");
    for &group in &fine_states {
        assert_eq!(
            memo.groups()[group].group_properties.binding_time,
            BindingTime::Ingestion,
            "fine state {group}"
        );
    }
    assert!(
        fine_states.iter().any(|&group| {
            alternatives_of(&physical, group).iter().any(|properties| {
                properties.timing() == ExecutionTiming::IngestionTime
                    && properties.is_across_evaluations()
            })
        }),
        "some fine state is kept at ingestion time: {fine_states:?}"
    );
}

// ── Planning a workload with free variables ──────────────────────────────────────

/// A workload whose queries read free variables, with its free variable table, plans: q2's
/// plan reads `FreeVariableRelation(triage.Y)`, at query time and not kept across
/// evaluations.
#[tokio::test]
async fn a_workload_with_free_variables_plans() {
    let lowered = with_free_variables("triage", &format!("{TRIAGE_Q1}\n{TRIAGE_Q2}")).await;
    let dag = plan_of(
        &lowered,
        &[AccuracyTarget::exact(), AccuracyTarget::exact()],
        &data(),
        PlanningModels::builtin(),
    );
    let [relation] = free_variable_relation_nodes(&dag, "triage.Y")[..] else {
        panic!("one triage.Y relation: {dag:#?}");
    };
    let relation = dag.nodes.iter().find(|node| node.id == relation).unwrap();
    assert_eq!(relation.output_state.timing, ExecutionTiming::QueryTime);
    assert!(!matches!(
        relation.lifetime,
        asap_types::stages::Lifetime::AcrossEvaluations(_)
    ));
}

/// A query reading a choice free variable (q5's window, `TimeRange.range` a choice
/// of 5 minutes and 1 hour), which the planner does not plan, is refused
/// with `ChoiceFreeVariableInQuery`, never a panic.
#[tokio::test]
async fn a_query_reading_a_choice_free_variable_is_refused() {
    let lowered = with_choice_free_variables(
        "w",
        WINDOW_CHOICE,
        &[ChoiceAt {
            query_id: "q5",
            key: "range",
            alternatives: vec![
                (
                    FreeVariableValue::WindowRange(Duration::from_secs(300)),
                    0.6,
                ),
                (
                    FreeVariableValue::WindowRange(Duration::from_secs(3600)),
                    0.4,
                ),
            ],
        }],
    )
    .await;
    let [free_variable] = lowered.free_variables.as_slice() else {
        panic!("one free variable: {:?}", lowered.free_variables);
    };
    assert!(
        matches!(free_variable.domain, FreeVariableDomain::Choice { .. }),
        "{free_variable:?}"
    );
    let parsed = workload_of(&lowered, &[AccuracyTarget::exact()], &data());
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        optimize(
            &Stage1ToStage3Pass,
            OptimizationInput::new(&parsed, PlanningModels::builtin()),
        )
        .map(|_| ())
    }))
    .expect("a choice free variable is refused, not a panic");
    match outcome {
        Err(OptimizeError::Input(OptimizationInputError::ChoiceFreeVariableInQuery {
            free_variable: refused,
            query_index,
        })) => {
            assert_eq!(refused, free_variable.id);
            assert_eq!(query_index, 0);
        }
        other => panic!("expected ChoiceFreeVariableInQuery: {other:?}"),
    }
}

/// A threshold free variable in a `HAVING` (`COUNT(DISTINCT dst) > $theta`, the
/// ddos intent's q1) lowers to a semi-join of the `Aggregate`'s rows with
/// the one-row free variable relation; the join keeps some of those rows, so it
/// keeps their unique key (`host`), and the intent plans.
#[tokio::test]
async fn a_having_threshold_free_variable_keeps_its_aggregate_s_key_and_plans() {
    let lowered = with_free_variables("ddos", super::sil_query_parameters::DDOS).await;
    let targets: Vec<AccuracyTarget> = lowered
        .queries
        .iter()
        .map(|_| AccuracyTarget::exact())
        .collect();
    let dag = plan_of(&lowered, &targets, &data(), PlanningModels::builtin());
    assert_eq!(dag.roots.len(), lowered.queries.len());
}

// ── The planning modes' switch ──────────────────────────────────────────

/// Under `FreeVariableServing::QueryTimeOnly`, Pass 2 adds no candidate of
/// origin `Lift` (no state kept without the free variable serves it); under
/// `StaticStates` the triage q2 gets its key selection.
#[tokio::test]
async fn on_demand_free_variables_keeps_no_lift_candidate() {
    let lowered = with_free_variables("triage", &format!("{TRIAGE_Q1}\n{TRIAGE_Q2}")).await;
    let roots: Vec<QueryRoot> = lowered
        .queries
        .iter()
        .map(|query| QueryRoot::Operator(query.root.clone()))
        .collect();
    let targets = vec![Some(AccuracyTarget::exact()); roots.len()];
    // Each group's candidates, each as (origin, expression), keyed by the
    // group's name ([`group_names`]): a group both memos hold has one key
    // in both, however Pass 2 numbered it.
    let candidates = |serving| {
        let logical = passes_1_and_2_serving(
            &roots,
            &targets,
            &lowered.free_variables,
            &data(),
            &NoMeasuredGuarantees,
            serving,
        );
        let names = group_names(&logical.memo);
        let mut candidates = BTreeMap::new();
        for (group, name) in logical.memo.groups().iter().zip(&names) {
            let named: Vec<(OriginOfCandidateForMemoGroup, String)> = group
                .candidates
                .iter()
                .map(|candidate| {
                    (
                        candidate.origin.clone(),
                        with_group_names(&format!("{:?}", candidate.expression), &names),
                    )
                })
                .collect();
            candidates.insert(name.clone(), named);
        }
        candidates
    };
    let query_time_only = candidates(FreeVariableServing::QueryTimeOnly);
    let static_states = candidates(FreeVariableServing::StaticStates);
    let lift = |candidates: &BTreeMap<String, Vec<(OriginOfCandidateForMemoGroup, String)>>| {
        candidates
            .values()
            .flatten()
            .filter(|(origin, _)| *origin == OriginOfCandidateForMemoGroup::Lift)
            .count()
    };
    assert_eq!(lift(&query_time_only), 0);
    assert!(lift(&static_states) > 0);
    // Every other candidate of a group both hold is the same under both
    // (`StaticStates` also holds the groups its key selections add, the
    // fine states and their windows).
    for (group, candidates) in &query_time_only {
        let not_lift = |candidates: &[(OriginOfCandidateForMemoGroup, String)]| {
            candidates
                .iter()
                .filter(|(origin, _)| *origin != OriginOfCandidateForMemoGroup::Lift)
                .cloned()
                .collect::<Vec<_>>()
        };
        let under_static_states = static_states
            .get(group)
            .unwrap_or_else(|| panic!("StaticStates lacks group {group}"));
        assert_eq!(
            not_lift(candidates),
            not_lift(under_static_states),
            "group {group}"
        );
    }
}

/// Each group of `memo` named by its expression, each child group by its
/// own name, so a group two memos both hold has one name in both however
/// each numbered its groups.
fn group_names(memo: &asap_types::stages::Memo) -> Vec<String> {
    fn name(group: usize, memo: &asap_types::stages::Memo, names: &mut [Option<String>]) -> String {
        if let Some(name) = &names[group] {
            return name.clone();
        }
        let expression = format!("{:?}", memo.groups()[group].expression);
        let mut children = BTreeMap::new();
        for child in group_ids_in(&expression) {
            children.insert(child, name(child, memo, names));
        }
        let named = replace_group_ids(&expression, |child| children[&child].clone());
        names[group] = Some(named.clone());
        named
    }
    let mut names = vec![None; memo.groups().len()];
    (0..names.len())
        .map(|group| name(group, memo, &mut names))
        .collect()
}

/// `text` with each `MemoGroupId(i)` replaced by group i's name.
fn with_group_names(text: &str, names: &[String]) -> String {
    replace_group_ids(text, |group| names[group].clone())
}

/// The group ids `MemoGroupId(i)` in `text`.
fn group_ids_in(text: &str) -> Vec<usize> {
    let mut ids = Vec::new();
    replace_group_ids(text, |group| {
        ids.push(group);
        String::new()
    });
    ids
}

/// `text` with each `MemoGroupId(i)` replaced by `{name(i)}`.
fn replace_group_ids(text: &str, mut name: impl FnMut(usize) -> String) -> String {
    const ID: &str = "MemoGroupId(";
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find(ID) {
        out.push_str(&rest[..start]);
        let after = &rest[start + ID.len()..];
        let end = after.find(')').expect("a closed MemoGroupId");
        out.push('{');
        out.push_str(&name(after[..end].parse().expect("a group index")));
        out.push('}');
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

// ── The binder's values are the heaviest ────────────────────────────────

/// A free variable holds the heaviest values of its column when its upstream
/// is a top-k ranked by `count(*)`, grouped by that one column, over every
/// row of its source in the window. (a) does; a ranking by a sum (b), two
/// keys (c), filtered rows (d) or an ordering by the key (f) do not. (e)
/// adds a `HAVING`, which the SQL lowering keeps as `Limit(Sort(Filter(…)))`
/// rather than a top-k, so it is not recognized either.
#[tokio::test]
async fn a_count_ranked_upstream_binds_the_heaviest_values() {
    let reader = "q2: SELECT count(*) AS n FROM auth WHERE host IN $Y REQUIRE EXACT;";
    for (binder, heaviest) in [
        ("q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10 REQUIRE EXACT;", true),
        ("q1 EVERY 10s: ($Y, _) := SELECT host, sum(bytes) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10 REQUIRE EXACT;", false),
        ("q1 EVERY 10s: ($Y, _, _) := SELECT host, user, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host, user ORDER BY c DESC LIMIT 10 REQUIRE EXACT;", false),
        ("q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE dst = 'db' AND ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY c DESC LIMIT 10 REQUIRE EXACT;", false),
        ("q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host HAVING count(*) > 5 ORDER BY c DESC LIMIT 10 REQUIRE EXACT;", false),
        ("q1 EVERY 10s: ($Y, _) := SELECT host, count(*) AS c FROM flows WHERE ts > $now - INTERVAL '1 hour' GROUP BY host ORDER BY host LIMIT 10 REQUIRE EXACT;", false),
    ] {
        let lowered = with_free_variables("triage", &format!("{binder}\n{reader}")).await;
        let free_variable = lowered
            .free_variables
            .iter()
            .find(|free_variable| free_variable.id.0 == "triage.Y")
            .unwrap_or_else(|| panic!("{binder}: $Y not declared"));
        let FreeVariableDomain::Relation {
            holds_heaviest_values,
            ..
        } = &free_variable.domain
        else {
            panic!("$Y is a relation");
        };
        assert_eq!(*holds_heaviest_values, heaviest, "{binder}");
    }
}

// ── The executor reads a bound free variable relation ────────────────────────────

/// The triage q2 planned at rest (every node at
/// query time) compiles, and a run with `$Y` bound to hosts `h0` and `h1`
/// counts the users of those hosts' rows only: of the 12 rows (host
/// `h{i % 3}`, user `u{i % 4}`), rows 0, 1, 3, 4, 6, 7, 9, 10, which give
/// `u0` 2, `u1` 2, `u2` 2, `u3` 2. Unbound, the run fails.
#[tokio::test]
async fn the_executor_reads_the_rows_bound_to_a_free_variable() {
    let lowered = with_free_variables(
        "triage",
        &format!(
            "{TRIAGE_Q1}\nq2: SELECT user, count(*) AS c FROM auth WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;"
        ),
    )
    .await;
    let dag = plan_of(
        &lowered,
        &[AccuracyTarget::exact(), AccuracyTarget::exact()],
        &data_at_rest(),
        PlanningModels::builtin(),
    );
    let rows = run_query(&dag, 1, &[("triage.Y", &["h0", "h1"])]).expect("q2 runs");
    let counts: BTreeMap<String, String> = rows
        .iter()
        .map(|row| (format!("{:?}", row[0]), format!("{:?}", row[1])))
        .collect();
    let expected: BTreeMap<String, String> = ["u0", "u1", "u2", "u3"]
        .iter()
        .map(|user| {
            (
                format!("{:?}", Value::Utf8((*user).into())),
                format!("{:?}", Value::Int64(2)),
            )
        })
        .collect();
    assert_eq!(counts, expected);
    assert!(
        run_query(&dag, 1, &[]).is_err(),
        "an unbound free variable is an error"
    );
}

/// The plan of `count(*) … WHERE host = $H` (`$H` bound by the asker) under
/// an absolute error target, with the exact counts, the key-selection
/// merge and a count over the bound rows excluded: a per-binding readout.
async fn per_binding_readout_plan() -> PhysicalASAPDAG {
    let lowered = with_free_variables(
        "triage",
        "q2 EVERY 10s: SELECT count(*) AS n FROM auth WHERE host = $H AND ts > $now - INTERVAL '10 minutes' REQUIRE ERROR abs <= 0.01 DELTA 0.05;",
    )
    .await;
    let exclusions: Vec<CandidateExclusion> = serde_json::from_value(serde_json::json!([
        {"summary_family": {"exact": "Count"}},
        {"operator": "SummaryMerge"},
        {"aggregate_measure": "count"},
    ]))
    .unwrap();
    let capabilities = DeploymentCapabilities {
        excluded_candidates: exclusions,
        ..DeploymentCapabilities::default()
    };
    plan_of(
        &lowered,
        &[AccuracyTarget::max_error(0.01)
            .failure_probability(0.05)
            .accuracy_metric(AccuracyMetric::ABSOLUTE_STREAM_L1)],
        &data_at_rest(),
        PlanningModels::builtin().with_deployment_capabilities(&capabilities),
    )
}

/// The count in `row`'s first column, as a float.
fn count_of(row: &[Value]) -> f64 {
    match &row[0] {
        Value::Int64(n) => *n as f64,
        Value::Float64(n) => *n,
        other => panic!("a count: {other:?}"),
    }
}

/// `count(*) … WHERE host = $H` (`$H` bound
/// by the asker, one row) under an absolute error target, with the exact
/// counts, the key-selection merge and a count over the bound rows
/// excluded, plans the per-binding readout (`SummaryJoin` of `$H` with one
/// Count-Min over `host`), which the executor runs: with `$H` = `h0` the
/// count is 4 (rows 0, 3, 6, 9), within the Count-Min's bound.
#[tokio::test]
async fn the_executor_runs_a_per_binding_readout() {
    let dag = per_binding_readout_plan().await;
    assert!(
        dag.nodes.iter().any(|node| matches!(
            node.payload,
            PhysicalASAPOperatorPayload::ASAP(asap_types::ir::ASAPOp::SummaryJoin { .. })
        )),
        "{dag:#?}"
    );
    let rows = run_query(&dag, 0, &[("triage.H", &["h0"])]).expect("q2 runs");
    let [row] = rows.as_slice() else {
        panic!("one row: {rows:?}");
    };
    let count = count_of(row);
    assert!((4.0..=4.0 + 0.01 * 12.0).contains(&count), "{count}");
}

/// With `$H` bound to `h9`, a host
/// no row has, the readout finds no state and counts 0; with `$H` bound to
/// no row, the query's `coalesce` over no readout gives 0.
#[tokio::test]
async fn a_per_binding_readout_of_a_missing_or_empty_binding_counts_zero() {
    let dag = per_binding_readout_plan().await;
    for hosts in [&["h9"][..], &[][..]] {
        let rows = run_query(&dag, 0, &[("triage.H", hosts)]).expect("q2 runs");
        let [row] = rows.as_slice() else {
            panic!("one row for {hosts:?}: {rows:?}");
        };
        assert_eq!(count_of(row), 0.0, "{hosts:?}");
    }
}

// ── Readouts the executor does not support ──────────────────────────────

/// The default deployment over the executor's summaries, with `algorithm`'s
/// `statistic` readout left out, and the caller's `excluded_candidates`.
fn executor_without_readout(
    algorithm: SketchAlgorithm,
    statistic: StatisticKind,
    excluded_candidates: Vec<CandidateExclusion>,
) -> DeploymentCapabilities {
    let mut supported = asap_executor::supported_summary_families();
    for summary in &mut supported {
        if summary.summary_type == algorithm {
            summary.readouts.retain(|readout| *readout != statistic);
        }
    }
    DeploymentCapabilities {
        supported_summaries: Some(supported),
        excluded_candidates,
        ..DeploymentCapabilities::default()
    }
}

/// Whether `operator` reads `statistic` from a state of `algorithm`: a
/// `SummaryEstimate` from its input, a `SummaryJoin` from its `inner`
/// states. `state_type` gives an input's state type.
fn reads_readout<C: Copy>(
    operator: &Operator<C>,
    state_type: impl Fn(C) -> Option<FieldDataType>,
    algorithm: SketchAlgorithm,
    statistic: StatisticKind,
) -> bool {
    let Operator::ASAP(operator) = operator else {
        return false;
    };
    operator
        .read_state_and_statistic()
        .is_some_and(|(input, read)| {
            read == statistic && state_type(*input) == Some(FieldDataType::Sketch(algorithm))
        })
}

/// With `algorithm`'s `statistic` readout left out of the executor's
/// summaries, Stage 2 prunes every candidate reading it (a per-binding
/// `SummaryJoin` among them) as `ReadoutNotSupported`, and `lowered`
/// (query `i` under `targets[i]`) still plans over `data`, with no node
/// reading it. `excluded_candidates_for_plan` are further exclusions for
/// the planning step only; the Stage 2 checks run without them.
fn assert_unsupported_readout_is_never_read(
    lowered: &Lowered,
    targets: &[AccuracyTarget],
    data: DataWorkload,
    algorithm: SketchAlgorithm,
    statistic: StatisticKind,
    excluded_candidates_for_plan: Vec<CandidateExclusion>,
) {
    let capabilities = executor_without_readout(algorithm, statistic, Vec::new());
    let logical = sized_with_targets(lowered, targets, &data, &NoMeasuredGuarantees);
    let physical = generate_physical_asap_memo_candidates(
        &logical,
        &data,
        &capabilities.exclusions(),
        SearchSpacePruning::default(),
    );
    let memo = &physical.logical_candidates.memo;
    let operator = |candidate: &PhysicalCandidate| {
        &memo
            .candidate(candidate.logical_candidate_id)
            .expression
            .operator
    };
    let reads = |candidate: &PhysicalCandidate| {
        reads_readout(
            operator(candidate),
            |group: MemoGroupId| {
                memo.groups()[group.0 as usize]
                    .group_properties
                    .schema
                    .summary_state_type()
                    .cloned()
            },
            algorithm,
            statistic,
        )
    };
    let kept: Vec<_> = physical
        .physical_candidates
        .iter()
        .filter(|candidate| reads(candidate))
        .map(operator)
        .collect();
    assert!(kept.is_empty(), "kept readouts of {statistic:?}: {kept:#?}");
    assert!(
        physical.pruned_candidates.iter().any(|pruned| {
            reads(&pruned.candidate)
                && matches!(
                    operator(&pruned.candidate),
                    Operator::ASAP(ASAPOp::SummaryJoin { .. })
                )
                && pruned.reason
                    == PruneReason::ExcludedByDeployment(ExclusionSource::ReadoutNotSupported)
        }),
        "no per-binding readout of {statistic:?} was pruned"
    );
    let capabilities = executor_without_readout(algorithm, statistic, excluded_candidates_for_plan);
    let plan = plan_of(
        lowered,
        targets,
        &data,
        PlanningModels::builtin().with_deployment_capabilities(&capabilities),
    );
    let state_type = |id| {
        plan.nodes
            .iter()
            .find(|node| node.id == id)
            .and_then(|node| node.output_schema.summary_state_type().cloned())
    };
    assert!(
        !plan.nodes.iter().any(|node| reads_readout(
            &node.payload,
            state_type,
            algorithm,
            statistic
        )),
        "{plan:#?}"
    );
}

/// KLL `Rank` left out: `count(*) … WHERE bytes > $T` (`$T` one row) is
/// not read as the KLL's per-binding count above `$T` (its rank at +Inf
/// less its rank at `$T`), and plans without it.
#[tokio::test]
async fn an_unsupported_kll_rank_is_never_read_by_a_per_binding_readout() {
    let lowered = with_free_variables(
        "thr",
        &format!(
            "{THR_Q1}\nq2: SELECT count(*) AS n FROM auth WHERE bytes > $T
                REQUIRE ERROR abs <= 0.01 DELTA 0.05;"
        ),
    )
    .await;
    let absolute = AccuracyTarget::max_error(0.01)
        .failure_probability(0.05)
        .accuracy_metric(AccuracyMetric::ABSOLUTE_STREAM_L1);
    assert_unsupported_readout_is_never_read(
        &lowered,
        &[AccuracyTarget::exact(), absolute],
        data_at_rest(),
        SketchAlgorithm::KLL,
        StatisticKind::Rank,
        Vec::new(),
    );
}

/// Count-Min `ItemFrequency` left out: `count(*) … WHERE host = $H` is not
/// read as the Count-Min's per-binding count of `$H`, and plans as the
/// exact count over the raw rows. The key-selection merge is excluded from
/// the planning step only (Stage 2 is checked with it): costing it next to
/// the exact per-host count trips a debug assertion in Stage 3 for this
/// query, with or without any exclusion (#1010).
#[tokio::test]
async fn an_unsupported_count_min_item_frequency_is_never_read_by_a_per_binding_readout() {
    let lowered = with_free_variables(
        "triage",
        "q2 EVERY 10s: SELECT count(*) AS n FROM auth WHERE host = $H AND ts > $now - INTERVAL '10 minutes' REQUIRE ERROR abs <= 0.01 DELTA 0.05;",
    )
    .await;
    assert_unsupported_readout_is_never_read(
        &lowered,
        &[AccuracyTarget::max_error(0.01)
            .failure_probability(0.05)
            .accuracy_metric(AccuracyMetric::ABSOLUTE_STREAM_L1)],
        data(),
        SketchAlgorithm::CountMinSketch,
        StatisticKind::ItemFrequency,
        serde_json::from_value(serde_json::json!([{"operator": "SummaryMerge"}])).unwrap(),
    );
}

// ── Scans selected by a free variable, and the answers ───────────────────────────

/// The cost per second of each plan node of operator `kind`, in node order.
fn node_costs(
    report: &asap_planner::SelectedPlanReport,
    kind: asap_planner::OperatorKind,
) -> Vec<f64> {
    report
        .predicted_usage
        .per_node
        .iter()
        .filter(|node| node.operator == kind)
        .map(|node| node.cost_per_second.expect("cost model 1"))
        .collect()
}

/// `auth` (and `flows`) 10,000 rows a second, 20 hosts and 50 users.
fn twenty_hosts() -> DataWorkload {
    ingesting(20, 50, 10_000.0)
}

const TOP_5: &str = "q1: ($Y, _) := SELECT host, count(*) AS c FROM flows
    WHERE ts > $now - INTERVAL '10 minutes' GROUP BY host ORDER BY c DESC LIMIT 5 REQUIRE EXACT;";

/// A `Scan` whose rows a free variable semi-join selects (through its window)
/// is charged for the rows the join keeps, as a scan of the written-out
/// IN-list is: q2 over `auth` (6,000,000 rows in 10 minutes, `$Y` 5 of 20
/// hosts, uniform) charges its scan and window for 1,500,000 rows, the same
/// as `host IN ('h1', …, 'h5')`; the semi-join adds no per-row work on top.
/// Every candidate runs at query time (no ingestion-time candidate), so
/// both programs scan `flows` (q1) and `auth` (q2) at query time.
#[tokio::test]
async fn a_scan_selected_by_a_free_variable_is_charged_for_the_rows_it_keeps() {
    use asap_planner::OperatorKind;
    let q2 = "q2: SELECT user, count(*) AS c FROM auth
        WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;";
    let capabilities = DeploymentCapabilities {
        excluded_candidates: serde_json::from_value(serde_json::json!([
            {"timing": "ingestion_time"}
        ]))
        .unwrap(),
        ..DeploymentCapabilities::default()
    };
    let report_of = |queries: String| {
        let capabilities = capabilities.clone();
        async move {
            let intents =
                parse_intents(&intent_text("triage", &format!("{TOP_5}\n{queries}"))).unwrap();
            plan_in_mode(
                &intents,
                &catalog(),
                &twenty_hosts(),
                PlanningModels::builtin().with_deployment_capabilities(&capabilities),
                IntentPlanningMode::IntentOnDemandFreeVariables,
            )
            .await
            .expect("the intent plans")
            .1
        }
    };
    let with_free_variable = report_of(q2.to_string()).await;
    let literal = report_of(q2.replace("$Y", "('h1', 'h2', 'h3', 'h4', 'h5')")).await;
    let close = |a: f64, b: f64| (a - b).abs() <= 1e-9 * a.abs().max(b.abs());
    for kind in [OperatorKind::Scan, OperatorKind::TimeRange] {
        let (free_variable, written) = (
            node_costs(&with_free_variable, kind).iter().sum::<f64>(),
            node_costs(&literal, kind).iter().sum::<f64>(),
        );
        assert!(
            close(free_variable, written),
            "{kind:?}: {free_variable} vs {written}"
        );
    }
    let scan: f64 = node_costs(&with_free_variable, OperatorKind::Scan)
        .iter()
        .sum();
    let join: f64 = node_costs(&with_free_variable, OperatorKind::Join)
        .iter()
        .sum();
    assert!(join <= 1e-3 * scan, "join {join} vs scan {scan}");
}

/// The rows of `query_id` of `queries` (statements of intent `triage`)
/// planned at rest under `serving`, run with `$Y` bound to `hosts`.
async fn answers(
    queries: &str,
    query_id: &str,
    serving: FreeVariableServing,
    hosts: &[&str],
) -> Vec<Vec<Value>> {
    let lowered = with_free_variables("triage", queries).await;
    let index = lowered
        .queries
        .iter()
        .position(|query| query.query_id == query_id)
        .unwrap();
    let targets = vec![AccuracyTarget::exact(); lowered.queries.len()];
    let dag = plan_of(
        &lowered,
        &targets,
        &data_at_rest(),
        PlanningModels::builtin().with_free_variable_serving(serving),
    );
    let bound: Vec<(&str, &[&str])> = match hosts.is_empty() && !queries.contains("$Y") {
        true => Vec::new(),
        false => vec![("triage.Y", hosts)],
    };
    run_query(&dag, index, &bound).expect("the query runs")
}

/// A plan reading a free variable answers as the query with the bound values
/// written out: q2 (users of `$Y`'s hosts) with `$Y` = {h0, h2}, under
/// both free variable servings, and `NOT IN`, equal the rows of the same query
/// with `('h0', 'h2')` in place of `$Y`, on the same 12 rows.
#[tokio::test]
async fn free_variable_plans_answer_as_the_written_out_query() {
    let q2 = "q2: SELECT user, count(*) AS c FROM auth WHERE host IN $Y
        AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;";
    for reader in [q2.to_string(), q2.replace("host IN $Y", "host NOT IN $Y")] {
        let written_out = reader.replace("$Y", "('h0', 'h2')");
        let expected = answers(&written_out, "q2", FreeVariableServing::QueryTimeOnly, &[]).await;
        assert!(!expected.is_empty(), "{written_out}");
        for serving in [
            FreeVariableServing::QueryTimeOnly,
            FreeVariableServing::StaticStates,
        ] {
            let got = answers(
                &format!("{TRIAGE_Q1}\n{reader}"),
                "q2",
                serving,
                &["h0", "h2"],
            )
            .await;
            assert_eq!(
                format!("{got:?}"),
                format!("{expected:?}"),
                "{serving:?}: {reader}"
            );
        }
    }
}

/// Whether query `query_id` of `plan` reads a state kept at ingestion time
/// whose keys include `host` and `user`.
fn reads_host_user_state(plan: &asap_planner::intent::IntentPlan, query_id: &str) -> bool {
    let dag = &plan.plan.dag;
    let mut pending = vec![dag.roots[round_query_of(plan, query_id).query_index]];
    let mut seen = std::collections::BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let node = dag.nodes.iter().find(|n| n.id == id).unwrap();
        let names: Vec<&str> = node
            .output_schema
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        if node.output_state.timing == ExecutionTiming::IngestionTime
            && names.contains(&"host")
            && names.contains(&"user")
        {
            return true;
        }
        pending.extend(node.producers());
    }
    false
}

/// Under `REQUIRE EXACT`, the triage q2 reads a kept (host, user)
/// count through key selection and a merge by user (C1) when that is
/// cheaper, and counts the bound rows at query time (C13) when it is not:
/// (a) 20 hosts and 50 users, q2 every round: C1, cheaper than the plan
/// without kept states for the free variable (on-demand free variables); (b) 300 hosts and
/// 1,000,000 users, q2 in 1% of the rounds: C13, at the on-demand plan's
/// cost.
#[tokio::test]
async fn triage_q2_under_require_exact_picks_c1_or_c13_by_cost() {
    let q2 = "q2: SELECT user, count(*) AS c FROM auth
        WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;";
    for (data, reader, kept) in [
        (twenty_hosts(), q2.to_string(), true),
        (
            ingesting(300, 1_000_000, 10_000.0),
            q2.replace("q2: SELECT", "q2: WITH RATE 0.01 SELECT"),
            false,
        ),
    ] {
        let intents = parse_intents(&intent_text("triage", &format!("{TOP_5}\n{reader}"))).unwrap();
        let plan = |mode| {
            let (intents, data) = (intents.clone(), data.clone());
            async move {
                plan_in_mode(&intents, &catalog(), &data, PlanningModels::builtin(), mode)
                    .await
                    .expect("the intent plans")
            }
        };
        let (full, full_report) = plan(IntentPlanningMode::IntentFull).await;
        let (_, on_demand_report) = plan(IntentPlanningMode::IntentOnDemandFreeVariables).await;
        let full_cost = full_report.cost_per_second.unwrap();
        let on_demand_cost = on_demand_report.cost_per_second.unwrap();
        assert_eq!(reads_host_user_state(&full, "q2"), kept, "{reader}");
        match kept {
            true => assert!(
                full_cost < on_demand_cost,
                "{full_cost} vs {on_demand_cost}"
            ),
            false => assert!(
                (full_cost - on_demand_cost).abs() <= 1e-9 * on_demand_cost,
                "{full_cost} vs {on_demand_cost}"
            ),
        }
    }
}

/// A binding of more than 10,000 rows plans: `$U` (the users of a
/// `GROUP BY user` over 20,000 declared users) holds at most 20,000 rows.
#[tokio::test]
async fn a_binding_of_more_than_ten_thousand_rows_plans() {
    use asap_planner::intent::{
        lower_intents_with_free_variables, plan_intents, IntentPlanningOptions,
    };
    let data = ingesting(300, 20_000, 1_000.0);
    let intents = parse_intents(
        "INTENT big EVERY 10s;
         q1: ($U, _) := SELECT user, count(*) AS c FROM flows
             WHERE ts > $now - INTERVAL '10 minutes' GROUP BY user REQUIRE EXACT;
         q2: SELECT count(*) AS n FROM auth
             WHERE user IN $U AND ts > $now - INTERVAL '10 minutes' REQUIRE EXACT;",
    )
    .unwrap();
    let catalog = catalog();
    let lowered = lower_intents_with_free_variables(
        &intents,
        &catalog,
        &data,
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("a binding of 20,000 rows lowers");
    let free_variable = &lowered.parsed.query_workload().free_variables[0];
    assert!(
        matches!(
            free_variable.domain,
            FreeVariableDomain::Relation {
                max_rows: 20_000,
                ..
            }
        ),
        "{free_variable:?}"
    );
    plan_intents(
        &intents,
        &catalog,
        &data,
        PlanningModels::builtin(),
        &IntentPlanningOptions::default(),
    )
    .await
    .expect("a binding of 20,000 rows plans");
}

/// Mode inversion. A brute-force login intent (`q1` binds the users failing
/// most, `q2` their sources, `q3` the targets of those sources) over
/// `login_fail` at 5,000 rows a second: each mode searches a superset of
/// the plans of the one before it (query at a time, the intent with free variables
/// bound on demand, the intent in full), so its plan never costs more.
#[tokio::test]
async fn an_intent_mode_never_costs_more_than_a_narrower_one() {
    modes_nest(
        "INTENT SB EVERY 10s;
q1: ($U, _) := SELECT user, count(*) AS v FROM login_fail WHERE ts > $now - INTERVAL '10 minutes' GROUP BY user HAVING count(*) > 20000 ORDER BY v DESC LIMIT 20
    REQUIRE ERROR rel <= 0.05 DELTA 0.05, LATENCY <= 1000ms;
q2: ($A, _) := WITH RATE 0.6 SELECT src, count(*) AS v FROM login_fail WHERE user IN $U AND ts > $now - INTERVAL '10 minutes' GROUP BY src ORDER BY v DESC LIMIT 10
    REQUIRE EXACT, LATENCY <= 1000ms;
q3: WITH RATE 0.6 SELECT target, count(DISTINCT user) AS v FROM login_fail WHERE src IN $A AND ts > $now - INTERVAL '1 hour' GROUP BY target ORDER BY v DESC LIMIT 20
    REQUIRE ERROR rel <= 0.05 DELTA 0.05, LATENCY <= 1000ms;
GROUP (q1, q2, q3) LATENCY <= 2000ms;",
        "login_fail",
        &["user", "src", "target"],
        serde_json::json!({
            "series_count": 18_000_000,
            "sample_interval": 3_600_000,
            "distinct_values_per_label": {"user": 100_000, "src": 50_000, "target": 2000},
            "rows_held": 20_000_000,
            "column_signs": {"value": "non_negative"},
            "column_magnitudes": {"value": {"min_abs": 1.0, "max_abs": 1.0}},
        }),
    )
    .await;
}

/// Mode inversion, error spike: q1 binds the services erring most over a
/// minute, q2 their top codes, q3 the hosts of both (two free variables in one
/// query); the modes' costs nest as in
/// [`an_intent_mode_never_costs_more_than_a_narrower_one`].
#[tokio::test]
#[ignore = "the intent modes cost more when a dependent query has WITH RATE (ProjectASAP/ASAPPlanner#1629)"]
async fn an_intent_mode_never_costs_more_with_two_free_variables_in_one_query() {
    modes_nest(
        "INTENT errspike EVERY 10s;
q1: ($S, _) := SELECT service, count(*) AS v FROM errlog WHERE ts > $now - INTERVAL '1 minute' GROUP BY service HAVING count(*) > 40000
    REQUIRE ERROR rel <= 0.05 DELTA 0.05, LATENCY <= 1000ms;
q2: ($C, _) := WITH RATE 0.1 SELECT code, count(*) AS v FROM errlog WHERE service IN $S AND ts > $now - INTERVAL '1 minute' GROUP BY code ORDER BY v DESC LIMIT 3
    REQUIRE EXACT, LATENCY <= 1000ms;
q3: WITH RATE 0.1 SELECT host, count(DISTINCT value) AS v FROM errlog WHERE service IN $S AND code IN $C AND ts > $now - INTERVAL '1 minute' GROUP BY host ORDER BY v DESC LIMIT 10
    REQUIRE ERROR rel <= 0.05 DELTA 0.05, LATENCY <= 1000ms;
GROUP (q1, q2, q3) LATENCY <= 2000ms;",
        "errlog",
        &["service", "code", "host"],
        serde_json::json!({
            "series_count": 800_000,
            "sample_interval": 160_000,
            "distinct_values_per_label": {"service": 2000, "code": 20, "host": 40_000},
            "rows_held": 20_000_000,
            "column_signs": {"value": "non_negative"},
            "distinct_values_per_label_set": [
                {"labels": ["service", "host"], "distinct_values": 40_000}
            ],
            "column_magnitudes": {"value": {"min_abs": 1.0, "max_abs": 100_000_000.0}},
        }),
    )
    .await;
}

/// Plans `sil` over `table` (`ts`, the Utf8 `labels`, a Float64 `value`)
/// at 5,000 rows a second with `source` its facts, in the three modes, and
/// asserts full <= on-demand <= query at a time.
async fn modes_nest(sil: &str, table: &str, labels: &[&str], source: serde_json::Value) {
    use asap_planner::SqlCatalog;
    use asap_types::ir::schema::{DataType, Field, Schema};
    let intents = parse_intents(sil).expect("a well-formed intent");
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 5000, "max_out_of_order_ms": 2000}},
        "sources": {table: source},
    }))
    .unwrap();
    let mut fields = vec![Field::plain("ts", DataType::Timestamp, false)];
    for label in labels {
        fields.push(Field::plain(*label, DataType::Utf8, false));
    }
    fields.push(Field::plain("value", DataType::Float64, false));
    let catalog = SqlCatalog::new().with_table(table, Schema::with_time_index(fields, 0, vec![]));
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        final_query_results_cached: true,
        ..DeploymentCapabilities::default()
    };
    let mut costs = Vec::new();
    for mode in MODES {
        let (_, report) = plan_in_mode(
            &intents,
            &catalog,
            &data,
            PlanningModels::builtin().with_deployment_capabilities(&capabilities),
            mode,
        )
        .await
        .unwrap_or_else(|error| panic!("{mode:?}: {error}"));
        costs.push((mode, report.cost_per_second.expect("cost model 1")));
    }
    for pair in costs.windows(2) {
        let ((narrower, narrower_cost), (wider, wider_cost)) = (pair[0], pair[1]);
        assert!(
            wider_cost <= narrower_cost * (1.0 + 1e-9),
            "{wider:?} {wider_cost} > {narrower:?} {narrower_cost}: {costs:?}"
        );
    }
}
