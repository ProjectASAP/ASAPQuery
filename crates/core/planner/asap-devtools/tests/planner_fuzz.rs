//! `planner_fuzz` finds the open missed-reuse issues on today's main.
//!
//! Each test plans an issue's workload and checks the relation that issue
//! breaks. They are open bugs, so each expects a violation. When the bug
//! is fixed the relation holds: flip the expectation to
//! `Outcome::Holds` (and keep the test as the fix's regression test).

use std::path::Path;

use asap_devtools::planner_fuzz::generate::{
    OuterAggregation, OuterOp, PromqlSpec, QuerySpec, RangeFunction, SqlAggregate, SqlSpec,
};
use asap_devtools::planner_fuzz::relations::{evaluate, Check, Outcome, Relation, Witness};
use asap_devtools::planner_fuzz::{read_seed_file, FuzzSettings, FuzzWorkload, Planner};

fn seed(name: &str) -> FuzzWorkload {
    read_seed_file(
        &Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/planner_fuzz_seeds")
            .join(name),
    )
    .expect("the seed file reads")
}

fn check(relation: Relation, workload: FuzzWorkload, target: usize) -> Outcome {
    evaluate(
        &mut Planner::new(FuzzSettings::default()),
        &Check {
            relation,
            workload,
            target,
            added: None,
        },
    )
}

/// Asserts the related plan reads W's finished result through a `Filter`,
/// as the witness does: it holds, and the planner's plan costs no more than
/// the witness's, up to rounding.
fn assert_reads_the_finished_result_through_a_filter(outcome: Outcome) {
    let Outcome::Holds(m) = outcome else {
        panic!("expected the filtered query to read the grouped result, got {outcome:?}");
    };
    let witness = m.witness.expect("a marginal relation has a witness");
    assert!(matches!(witness.derivation, Some(Witness::Filter { .. })));
    assert!(m.related_plan.contains("Filter"), "{}", m.related_plan);
    assert!(
        m.related_cost_per_second <= witness.cost_per_second + 1e-9,
        "the planner's plan costs {}/s, the witness's {}/s\nplanner: {}\nwitness: {}",
        m.related_cost_per_second,
        witness.cost_per_second,
        m.related_plan,
        witness.plan
    );
}

/// Q3 = p90 per city; the same query for `city = 'city1'` selects its
/// group from Q3's finished result: one `Filter` over Q3's estimates, as
/// the witness does (about 0.00001/s), not a filter of Q3's KLL states
/// merged by city and read out again (about 0.080/s).
#[test]
fn filter_on_group_key_reads_the_grouped_quantile() {
    let mut workload = seed("issue902.json");
    let per_city = SqlSpec {
        table: "metrics".into(),
        aggregate: SqlAggregate::Quantile(0.9),
        group_by: vec!["city".into()],
        filters: vec![],
        window_ms: 300_000,
    };
    workload.queries = vec![
        workload.queries[0].clone(),
        workload.queries[2].with_spec(QuerySpec::Sql(per_city)),
    ];
    assert_reads_the_finished_result_through_a_filter(check(
        Relation::FilterOnGroupKey,
        workload,
        1,
    ));
}

/// The per-container CPU rate filtered on `cluster` reads the grouped
/// rate's finished result through one `Filter`, as the witness does
/// (0.000039/s over W's 0.421706/s), not a `Filter` and then a sum by the
/// same four labels, which regroups 1,000 rows into the same 1,000 groups
/// (0.092502/s).
#[test]
fn issue_891_filtered_rate_reads_the_grouped_rate() {
    let mut workload = seed("issue891.workload.json");
    let grouped = PromqlSpec {
        metric: "container_cpu_usage_seconds_total".into(),
        matchers: vec![],
        range: Some(RangeFunction::Rate),
        window_ms: 300_000,
        outer: Some(OuterAggregation {
            op: OuterOp::Sum,
            labels: vec![
                "cluster".into(),
                "namespace".into(),
                "pod".into(),
                "container".into(),
            ],
            without: false,
        }),
    };
    workload.queries = vec![workload.queries[0].with_spec(QuerySpec::Promql(grouped))];
    assert_reads_the_finished_result_through_a_filter(check(
        Relation::FilterOnGroupKey,
        workload,
        0,
    ));
}

/// A relation that holds: an exact duplicate of a query the planner shares.
#[test]
fn exact_duplicate_of_a_shared_query_holds() {
    let mut workload = seed("issue903.workload.json");
    workload.queries.truncate(1);
    assert!(
        matches!(
            check(Relation::ExactDuplicate, workload, 0),
            Outcome::Holds(_)
        ),
        "a duplicate is answered from the same node"
    );
}

/// A bounded worker campaign writes the summary with the design-doc coverage
/// table and one draft per finding, including cases stopped by its time limit.
#[test]
fn campaign_writes_summary_coverage_and_drafts() {
    use asap_devtools::planner_fuzz::report::{run_campaign, Campaign};
    let out = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("planner_fuzz_campaign_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out);
    let campaign = Campaign {
        seed: 7,
        cases: 2,
        time_budget_s: 600.0,
        relations: vec![Relation::ExactDuplicate, Relation::OtherRepeatInterval],
        seeds: vec![seed("issue903.workload.json")],
        out_dir: out.clone(),
        max_shrink_attempts: 5,
        // The report test must honor case_timeout_s even when an individual
        // case performs many planner calls; in-process campaigns cannot do so.
        worker: Some(env!("CARGO_BIN_EXE_planner_fuzz").into()),
        case_timeout_s: 60.0,
    };
    let summary = run_campaign(&campaign, FuzzSettings::default()).expect("the campaign runs");
    assert_eq!(summary.cases_run, 2);
    assert!(
        summary
            .failed_cases
            .iter()
            .all(|case| case.error.starts_with("timed out after ")),
        "worker failures other than the configured timeout: {:?}",
        summary.failed_cases
    );
    let markdown = std::fs::read_to_string(out.join("summary.md")).expect("summary.md");
    assert!(markdown.contains("## Design-doc reuse patterns"));
    assert!(markdown.contains("`f-exact-duplicate`"));
    for finding in &summary.findings {
        let draft = std::fs::read_to_string(&finding.draft).expect("the draft");
        assert!(draft.starts_with("# "));
        assert!(draft.contains("## Example"));
    }
}

/// One generated query exact or at ε = 0.01, δ = 0.001.
fn generated(spec: QuerySpec, approximate: bool) -> FuzzWorkload {
    use asap_devtools::planner_fuzz::generate::generated_workload;
    use asap_devtools::planner_fuzz::{FuzzQuery, Language};
    use asap_types::accuracy::AccuracyTarget;
    let language = match spec {
        QuerySpec::Promql(_) => Language::Promql,
        QuerySpec::Sql(_) => Language::Sql,
    };
    let accuracy = if approximate {
        AccuracyTarget::max_error(0.01).failure_probability(0.001)
    } else {
        AccuracyTarget::exact()
    };
    generated_workload(
        language,
        vec![FuzzQuery::generated(spec, accuracy, 10_000, None)],
        1_000,
        15_000,
    )
}

fn promql(
    metric: &str,
    range: Option<RangeFunction>,
    outer: Option<(OuterOp, &[&str])>,
) -> QuerySpec {
    QuerySpec::Promql(PromqlSpec {
        metric: metric.into(),
        matchers: vec![],
        range,
        window_ms: 300_000,
        outer: outer.map(|(op, labels)| OuterAggregation {
            op,
            labels: labels.iter().map(|l| l.to_string()).collect(),
            without: false,
        }),
    })
}

/// The witness `relation` builds for `workload`'s query, which must build
/// and cost (the check is conclusive).
fn witness_of(relation: Relation, workload: FuzzWorkload) -> Witness {
    match check(relation, workload, 0) {
        Outcome::Holds(m) | Outcome::Violated(m) => m
            .witness
            .and_then(|w| w.derivation)
            .expect("a marginal relation has a witness"),
        Outcome::Inconclusive { reason } => panic!("{relation:?} is inconclusive: {reason}"),
    }
}

/// The sketch rollup witness builds and costs for a grouped quantile:
/// a `SummaryMerge` with `group_by` over the finer per-group KLL. The
/// query must select a KLL, or there is no sketch to roll up. The
/// generated PromQL `quantile by (job, instance)` reads only each series'
/// latest samples (a 15 s range), too few rows for a sketch, and plans an
/// exact quantile. p90 per (city, host) over 1 h at 100,000 rows/s
/// (4 cities x 5 hosts, ε 0.05, δ 0.01) reads a KLL tumbling-window
/// chain, and p90 per city rolls up from it. The deployment builds only
/// KLL: a DDSketch, which costs less, would be selected otherwise.
#[test]
fn sketch_rollup_witness_costs_for_a_grouped_quantile() {
    use asap_types::accuracy::AccuracyTarget;
    use asap_types::summary_type::SketchAlgorithm;
    let mut workload = seed("issue902.json");
    let per_city_and_host = SqlSpec {
        table: "metrics".into(),
        aggregate: SqlAggregate::Quantile(0.9),
        group_by: vec!["city".into(), "host".into()],
        filters: vec![],
        window_ms: 3_600_000,
    };
    workload.queries = vec![workload.queries[2]
        .with_spec(QuerySpec::Sql(per_city_and_host))
        .with_accuracy(AccuracyTarget::max_error(0.05).failure_probability(0.01))];
    workload.data = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 100_000.0}},
        "sources": {"metrics": {
            "series_count": 100,
            "distinct_values_per_label": {"city": 4, "host": 5},
        }},
    }))
    .expect("the data facts deserialize");
    workload.sketch_families = Some(vec![SketchAlgorithm::KLL]);
    match check(Relation::CoarserGrouping, workload, 0) {
        Outcome::Holds(m) | Outcome::Violated(m) => {
            assert!(m.base_plan.contains("KLL"), "{}", m.base_plan);
            assert_eq!(
                m.witness.and_then(|w| w.derivation),
                Some(Witness::SketchRollup {
                    labels: vec!["city".into()]
                })
            );
        }
        Outcome::Inconclusive { reason } => panic!("CoarserGrouping is inconclusive: {reason}"),
    }
}

/// The exact rollup witness builds and costs for a grouped count (a sum
/// of the finer counts).
#[test]
fn exact_rollup_witness_costs_for_a_grouped_count() {
    let q = promql(
        "m_gauge",
        None,
        Some((OuterOp::Count, &["instance", "region"])),
    );
    assert!(matches!(
        witness_of(Relation::CoarserGrouping, generated(q, false)),
        Witness::ExactRollup { .. }
    ));
}

/// The quantile-rank witness builds and costs from the same KLL.
#[test]
fn quantile_rank_witness_costs_from_the_same_sketch() {
    let q = promql("m_gauge", Some(RangeFunction::QuantileOverTime(0.9)), None);
    assert_eq!(
        witness_of(Relation::OtherQuantileRank, generated(q, true)),
        Witness::QuantileRank { from: 0.9, to: 0.5 }
    );
}

/// The smaller top-k witness builds and costs over the same input.
#[test]
fn smaller_topk_witness_costs_over_the_same_input() {
    let q = promql(
        "m_counter",
        Some(RangeFunction::Rate),
        Some((OuterOp::Topk(10), &["job"])),
    );
    assert_eq!(
        witness_of(Relation::SmallerTopK, generated(q, false)),
        Witness::SmallerTopK { from: 10, to: 3 }
    );
}

/// (l): a filtered share of a grouped rate reads the rate from q's result
/// (ASAPWorkloads #12): a witness builds and costs. The numerator's label
/// matcher keeps its share of the rows (IN-list selectivity), so the plain
/// graft over the raw rate of that one label value can be the cheapest, and
/// the witness plans with the operand costed.
#[test]
fn ratio_witness_costs_over_the_shared_rate() {
    let q = promql(
        "m_counter",
        Some(RangeFunction::Rate),
        Some((OuterOp::Sum, &["job"])),
    );
    assert!(matches!(
        witness_of(Relation::BinaryOverResult, generated(q, false)),
        Witness::GraftWithOperand { .. } | Witness::Graft { .. }
    ));
}

/// (l), avg as sum / count: the sum is read from q's result.
#[test]
fn sum_over_count_witness_costs_over_the_shared_sum() {
    let q = promql(
        "m_gauge",
        Some(RangeFunction::SumOverTime),
        Some((OuterOp::Sum, &["job"])),
    );
    assert!(matches!(
        witness_of(Relation::BinaryOverResult, generated(q, false)),
        Witness::GraftWithOperand { .. } | Witness::Graft { .. }
    ));
}

/// (o): `increase` is q's `rate` times the window.
#[test]
fn increase_witness_costs_as_the_scaled_rate() {
    let q = promql(
        "m_counter",
        Some(RangeFunction::Rate),
        Some((OuterOp::Sum, &["job"])),
    );
    assert!(matches!(
        witness_of(Relation::EquivalentRangeFunction, generated(q, false)),
        Witness::Graft { .. }
    ));
}

/// (g): a threshold over a grouped minimum reads q's result.
#[test]
fn threshold_witness_costs_over_the_result() {
    let q = promql(
        "m_gauge",
        Some(RangeFunction::MaxOverTime),
        Some((OuterOp::Min, &["job"])),
    );
    assert!(matches!(
        witness_of(Relation::OuterOverResult, generated(q, false)),
        Witness::Graft { .. }
    ));
}

/// An exact `sum by (labels) (sum_over_time(m_gauge[5m]))` every minute at
/// phase 0 over 1,000 series sampled every second: reading a chain of
/// tumbling windows is cheaper than scanning 5 minutes of raw data, so
/// `W`'s plan reads one, through a `TimeRange`. (At 30 minutes, a plan of
/// wider chain levels with a cover over them is cheaper, and the relation
/// needs a `TimeRange` over one chain, so this uses 5 minutes.)
fn summed_over_a_chain(labels: &[&str]) -> FuzzWorkload {
    use asap_devtools::planner_fuzz::generate::generated_workload;
    use asap_devtools::planner_fuzz::{FuzzQuery, Language};
    use asap_types::accuracy::AccuracyTarget;
    use asap_types::workload::{RepeatedDemand, RepetitionInterval, TimestampMs};
    let QuerySpec::Promql(mut spec) = promql(
        "m_gauge",
        Some(RangeFunction::SumOverTime),
        Some((OuterOp::Sum, labels)),
    ) else {
        unreachable!("a PromQL spec")
    };
    spec.window_ms = 300_000;
    let mut query = FuzzQuery::generated(
        QuerySpec::Promql(spec),
        AccuracyTarget::exact(),
        60_000,
        None,
    );
    query.entry.demand = RepeatedDemand::FixedIntervalAt {
        interval: RepetitionInterval(60_000),
        evaluation_phase: TimestampMs(0),
        requested_fraction: None,
        exclusive_choice: None,
        alternative_index: None,
    };
    generated_workload(Language::Promql, vec![query], 1_000, 1_000)
}

/// (m): a longer window is a longer `TimeRange` over the chain `q`'s plan
/// reads, the same chain.
#[test]
fn longer_window_witness_costs_over_the_same_chain() {
    assert!(matches!(
        witness_of(Relation::LongerWindow, summed_over_a_chain(&["job"])),
        Witness::LongerWindow { rollup: None, .. }
    ));
}

/// (n): the longer range over q's chain rolled up to one key fewer.
#[test]
fn longer_window_rollup_witness_costs() {
    assert!(matches!(
        witness_of(
            Relation::LongerWindowRollup,
            summed_over_a_chain(&["job", "region"])
        ),
        Witness::LongerWindow {
            rollup: Some(_),
            ..
        }
    ));
}

/// (h): a distinct count of the high-cardinality column next to its
/// frequency L2 reads one UnivMon, from q's own state or from `W ∪ {q'}`
/// planned with UnivMon only (planner-layering Example 2).
#[test]
fn other_frequency_statistic_witness_costs_from_one_univmon() {
    use asap_devtools::planner_fuzz::generate::generated_workload;
    use asap_devtools::planner_fuzz::{FuzzQuery, Language};
    use asap_types::accuracy::AccuracyTarget;
    let l2 = QuerySpec::Sql(SqlSpec {
        table: "metrics".into(),
        aggregate: SqlAggregate::FrequencyL2("src_ip".into()),
        group_by: vec![],
        filters: vec![],
        window_ms: 60_000,
    });
    let w = generated_workload(
        Language::Sql,
        vec![FuzzQuery::generated(
            l2,
            AccuracyTarget::max_error(0.05).failure_probability(0.01),
            10_000,
            None,
        )],
        10_000,
        15_000,
    );
    assert!(matches!(
        witness_of(Relation::OtherStatistic, w),
        Witness::OtherStatistic { .. } | Witness::UnivMonOnly
    ));
}

/// `W`'s selected plan, costed outside the search, costs what the search
/// selected it for: the witness's reference point is on the same footing.
#[test]
fn the_selected_plan_costs_what_the_search_selected_it_for() {
    let mut workload = seed("issue903.workload.json");
    workload.queries.truncate(1);
    let mut planner = Planner::new(FuzzSettings::default());
    let planned = planner.plan(&workload).expect("W plans");
    let costed = planner
        .reference_cost(&workload, &planned)
        .expect("W's plan costs");
    assert!(
        (costed.cost_per_second - planned.cost_per_second).abs()
            <= 1e-9 * planned.cost_per_second.abs(),
        "{} vs {}",
        costed.cost_per_second,
        planned.cost_per_second
    );
}
