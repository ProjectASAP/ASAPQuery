//! Holes step 4b: per-binding readouts (R3) and threshold readouts (R2),
//! and the accuracy of what they serve (T50 to T53, T56 moved from step
//! 3). A per-binding readout is a `SummaryJoin`: one estimate per row of
//! the hole relation, read from a state kept over a static input.

use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use asap_accuracy::{ErrorMetricsOfMemo, NoMeasuredGuarantees};
use asap_stage0_memo::memo_of_queries;
use asap_stage1_pass1_per_computation_candidates::pass1_memo;
use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::operator::{AggIntent, Reduction};
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::scalar::ScalarValue;
use asap_types::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_types::ir::{
    ASAPOp, NonASAPOp, Operator, OperatorNode, QueryRoot, ScalarExpr, Slot, TimeRangeKind,
};
use asap_types::stages::{
    CandidateForMemoGroupId, LogicalASAPMemoCandidates, Memo, MemoGroupId,
    OriginOfCandidateForMemoGroup,
};
use asap_types::summary_type::{SketchAlgorithm, SketchParams, StatisticKind};
use asap_types::test_support::holes::hole_relation;
use asap_types::workload::{Hole, HoleDomain};

use super::holes_lift::{
    exact_count, expression, fine_state, key_selections, names, pruned, reads_holes, triage,
};
use super::sil_holes::{
    column, compare, data, join, passes_1_and_2, relation_hole, scan, sized, with_holes, BYTES,
    HOST, THR_Q1, TRIAGE_Q1, WIDTH,
};

// ── Fixtures ────────────────────────────────────────────────────────────

/// `count(*)` of the last 10 minutes of `auth` over the hosts in `$Y`,
/// under `require`.
fn count_over_y(require: &str) -> String {
    format!(
        "q8: SELECT count(*) AS n FROM auth WHERE host IN $Y
            AND ts > $now - INTERVAL '10 minutes' REQUIRE {require};"
    )
}

/// An absolute error in multiples of the stream's L1 norm (N), Count-Min's
/// and a rank's metric. SIL's `ERROR abs` has no scale, so the target is
/// passed here rather than read from the query text.
fn absolute(max_error: f64) -> AccuracyTarget {
    AccuracyTarget::max_error(max_error)
        .failure_probability(0.05)
        .accuracy_metric(AccuracyMetric::ABSOLUTE_STREAM_L1)
}

fn relative(max_error: f64) -> AccuracyTarget {
    AccuracyTarget::max_error(max_error)
        .failure_probability(0.05)
        .accuracy_metric(AccuracyMetric::Relative)
}

/// One `SummaryJoin` candidate of the memo, with its arguments.
#[derive(Debug, Clone)]
struct PerBindingReadout {
    candidate: CandidateForMemoGroupId,
    outer: MemoGroupId,
    inner: MemoGroupId,
    partition_keys: Vec<(usize, usize)>,
    query: StatisticKind,
    parameter: usize,
}

fn per_binding_readouts(memo: &Memo) -> Vec<PerBindingReadout> {
    memo.groups()
        .iter()
        .enumerate()
        .flat_map(|(group, g)| {
            g.candidates
                .iter()
                .enumerate()
                .filter_map(move |(index_in_group, candidate)| {
                    let Operator::ASAP(ASAPOp::SummaryJoin {
                        outer,
                        inner,
                        partition_keys,
                        query,
                        parameter,
                    }) = &candidate.expression.operator
                    else {
                        return None;
                    };
                    Some(PerBindingReadout {
                        candidate: CandidateForMemoGroupId {
                            group: MemoGroupId(group as u32),
                            index_in_group,
                        },
                        outer: *outer,
                        inner: *inner,
                        partition_keys: partition_keys.clone(),
                        query: *query,
                        parameter: *parameter,
                    })
                })
        })
        .collect()
}

/// The summary type of the state group `group`, its partition columns by
/// name, and its update (item and weight) as text.
fn state_of(memo: &Memo, group: MemoGroupId) -> Option<(FieldDataType, Vec<String>, String)> {
    let Operator::ASAP(ASAPOp::SummaryAgg {
        summary_type,
        reduction,
        input,
        child,
        ..
    }) = expression(memo, group)
    else {
        return None;
    };
    let rows = names(memo, *child);
    let partitions = reduction
        .group_keys()
        .map(|by| by.keys().iter().map(|&key| rows[key].clone()).collect())
        .unwrap_or_default();
    Some((summary_type.clone(), partitions, format!("{input:?}")))
}

/// The θ of the builds of `group` Pass 2 keeps.
fn kept_builds(logical: &LogicalASAPMemoCandidates, group: MemoGroupId) -> Vec<SketchParams> {
    let pruned = pruned(logical);
    logical.memo.groups()[group.0 as usize]
        .candidates
        .iter()
        .enumerate()
        .filter(|(index_in_group, _)| {
            !pruned.contains(&CandidateForMemoGroupId {
                group,
                index_in_group: *index_in_group,
            })
        })
        .filter_map(|(_, candidate)| candidate.logical_properties.parameters().cloned())
        .collect()
}

/// The widths of the Count-Min builds Pass 2 keeps for the inner state of
/// every `ItemFrequency` per-binding readout.
fn kept_count_min_widths(logical: &LogicalASAPMemoCandidates) -> BTreeSet<u32> {
    per_binding_readouts(&logical.memo)
        .iter()
        .filter(|readout| readout.query == StatisticKind::ItemFrequency)
        .flat_map(|readout| kept_builds(logical, readout.inner))
        .filter_map(|parameters| match parameters {
            SketchParams::Cms { width, .. } => Some(width),
            _ => None,
        })
        .collect()
}

/// The binding rows a readout reads: its outer group, seen through a
/// `Dedup` (the distinct rows of `$Y`).
fn binding_rows(memo: &Memo, outer: MemoGroupId) -> &Operator<MemoGroupId> {
    match expression(memo, outer) {
        Operator::NonASAP(NonASAPOp::Dedup { child, .. }) => expression(memo, *child),
        operator => operator,
    }
}

/// Whether the `count(*)` group over the hole's rows (an `Aggregate` of
/// `Count` that reads a hole) has a `Lift` candidate reading `readout`:
/// `sum(count)` over it (through `Filter(count > 0)` when grouped), or
/// `coalesce(sum, 0)` over that sum.
fn count_reads_readout(memo: &Memo, readout: MemoGroupId) -> bool {
    let reads = |group: MemoGroupId| {
        group == readout
            || matches!(
                expression(memo, group),
                Operator::NonASAP(NonASAPOp::Filter { child, .. }) if *child == readout
            )
    };
    let sums_readout = |operator: &Operator<MemoGroupId>| {
        matches!(
            operator,
            Operator::NonASAP(NonASAPOp::Aggregate { child, measures, .. })
                if matches!(measures.as_slice(), [Slot::Value(AggIntent::Sum { .. })])
                    && reads(*child)
        )
    };
    memo.groups().iter().enumerate().any(|(index, group)| {
        let count = matches!(
            &group.expression,
            Operator::NonASAP(NonASAPOp::Aggregate { measures, .. })
                if matches!(measures.as_slice(), [Slot::Value(AggIntent::Count)])
        );
        count
            && reads_holes(memo, MemoGroupId(index as u32))
            && group.candidates.iter().any(|candidate| {
                let operator = &candidate.expression.operator;
                candidate.origin == OriginOfCandidateForMemoGroup::Lift
                    && (sums_readout(operator)
                        || matches!(
                            operator,
                            Operator::NonASAP(NonASAPOp::Project { child, .. })
                                if sums_readout(expression(memo, *child))
                        ))
            })
    })
}

/// `count(*)` over `auth ⋉ relation on pred` within 10 minutes:
/// `TimeRange(10m, auth) ⋉ relation` as SIL lowers it when
/// `join_above_window`, else `TimeRange(10m, auth ⋉ relation)`. The rules
/// take either.
fn global_count_over(
    pred: ScalarExpr,
    relation: Rc<OperatorNode>,
    join_above_window: bool,
) -> Rc<OperatorNode> {
    let windowed = |child| {
        Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::TimeRange {
                range: Slot::Value(Duration::from_secs(600)),
                kind: TimeRangeKind::Range,
                child,
            }))
            .expect("a window"),
        )
    };
    let window = match join_above_window {
        true => join(JoinKind::Semi, pred, windowed(scan("auth")), relation),
        false => windowed(join(JoinKind::Semi, pred, scan("auth"), relation)),
    };
    Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::by(vec![])),
            measures: vec![Slot::Value(AggIntent::Count)],
            output_names: vec!["n".into()],
            filters: vec![],
            having: None,
            child: window,
        }))
        .expect("a global count"),
    )
}

// ── Tests ───────────────────────────────────────────────────────────────

/// T80. A per-binding readout reads one estimate per bound row: the count
/// over the hosts in `$Y` is the sum of one Count-Min over `host` (one
/// state, `K = ∅`, kept over the last 10 minutes of `auth`) read for
/// `ItemFrequency` at each row of `Y`. Its rows are `Y`'s columns then the
/// estimate, and the state reads no hole.
#[tokio::test]
async fn a_per_binding_readout_reads_one_estimate_per_bound_row() {
    let logical = triage(
        &count_over_y("ERROR abs <= 0.01 DELTA 0.05"),
        absolute(0.01),
    )
    .await;
    let memo = &logical.memo;
    let readouts = per_binding_readouts(memo);
    let readout = readouts
        .iter()
        .find(|readout| readout.query == StatisticKind::ItemFrequency)
        .unwrap_or_else(|| panic!("no ItemFrequency readout: {readouts:#?}"));
    assert!(matches!(
        expression(memo, readout.outer),
        Operator::NonASAP(NonASAPOp::Dedup { .. })
    ));
    assert!(matches!(
        binding_rows(memo, readout.outer),
        Operator::NonASAP(NonASAPOp::HoleRelation { .. })
    ));
    assert_eq!(readout.partition_keys, vec![]);
    assert_eq!(readout.parameter, 0, "the item is Y.host");
    let (summary_type, partitions, item) = state_of(memo, readout.inner).expect("a state");
    assert_eq!(
        summary_type,
        FieldDataType::Sketch(SketchAlgorithm::CountMinSketch)
    );
    assert!(partitions.is_empty(), "{partitions:?}");
    assert!(item.contains("host"), "{item}");
    assert!(!reads_holes(memo, readout.inner));
    let schema = names(memo, readout.candidate.group);
    assert_eq!(schema.len(), 2, "{schema:?}");
    assert_eq!(schema[0], "host");
    assert!(
        count_reads_readout(memo, readout.candidate.group),
        "the count group does not read the readout"
    );
}

/// T81. A sum in absolute error over rows a hole relation bounds scales
/// the error by the relation's `max_rows`: over `$Y` (at most 3 rows) its
/// contract is β = 3. Over an unbounded input (`auth`) it has none, as
/// today.
#[test]
fn a_sum_over_bound_rows_scales_the_absolute_error_by_max_rows() {
    let values = Schema::new(vec![
        Field::plain("host", DataType::Utf8, false),
        Field::plain("x", DataType::Float64, false),
    ]);
    let sum_of = |child: Rc<OperatorNode>, column: usize| {
        Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::Aggregate {
                reduction: Slot::Value(Reduction::by(vec![])),
                measures: vec![Slot::Value(AggIntent::Sum { col: Some(column) })],
                output_names: vec!["s".into()],
                filters: vec![],
                having: None,
                child,
            }))
            .expect("a global sum"),
        )
    };
    let contract_of_root = |root: Rc<OperatorNode>, holes: &[asap_types::workload::Hole]| {
        let memo = memo_of_queries(
            &[QueryRoot::Operator(root)],
            &[Some(absolute(0.01))],
            &data(),
            holes,
        )
        .expect("a valid memo");
        let memo = pass1_memo(memo, &[]).expect("Pass 1 runs");
        let order = memo.topological_order().expect("no cycle");
        let root_group = memo.output_groups()[0].1;
        let group = &memo.groups()[root_group.0 as usize];
        let own = group
            .candidates
            .iter()
            .position(|candidate| candidate.expression.operator == group.expression)
            .expect("the sum's own expression");
        ErrorMetricsOfMemo::of(&memo, &order)
            .error_contract(
                CandidateForMemoGroupId {
                    group: root_group,
                    index_in_group: own,
                },
                AccuracyMetric::ABSOLUTE_STREAM_L1,
            )
            .map(|contract| {
                (
                    contract.error_factor_per_input.clone(),
                    contract.linear_bound_holds_up_to_per_input.clone(),
                )
            })
    };
    let declared = [relation_hole("t.Y", &values)];
    assert_eq!(
        contract_of_root(sum_of(hole_relation("t.Y", &values), 1), &declared),
        Some((vec![3.0], vec![None]))
    );
    assert_eq!(contract_of_root(sum_of(scan("auth"), BYTES), &[]), None);
    // Over `auth ⋉ Y` the rows read `$Y`, but `auth` bounds them, not `$Y`.
    let hosts = Schema::new(vec![Field::plain("host", DataType::Utf8, false)]);
    let semi = join(
        JoinKind::Semi,
        compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
        scan("auth"),
        hole_relation("t.Y", &hosts),
    );
    let declared = [relation_hole("t.Y", &hosts)];
    assert_eq!(contract_of_root(sum_of(semi, BYTES), &declared), None);
}

/// T82. A per-host threshold `host = Y.host AND bytes > Y.thresh` (IR
/// only, as T5) reads, per row of `Y`, the count of values above the row's
/// threshold from the KLL over `bytes` kept for that row's host: the KLL's
/// exact count minus its rank at the threshold.
#[test]
fn a_per_host_threshold_reads_each_hosts_kll_at_its_threshold() {
    let thresholds = Schema::new(vec![
        Field::plain("host", DataType::Utf8, false),
        Field::plain("thresh", DataType::Float64, false),
    ]);
    for join_above_window in [true, false] {
        let root = global_count_over(
            ScalarExpr::BoolAnd(vec![
                compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
                compare(column(BYTES), CompareOpKind::Gt, column(WIDTH + 1)),
            ]),
            hole_relation("t.Y", &thresholds),
            join_above_window,
        );
        let logical = passes_1_and_2(
            &[QueryRoot::Operator(root)],
            &[Some(absolute(0.01))],
            &[relation_hole("t.Y", &thresholds)],
            &data(),
            &NoMeasuredGuarantees,
        );
        let memo = &logical.memo;
        let readouts = per_binding_readouts(memo);
        let rank = readouts
            .iter()
            .find(|readout| readout.query == StatisticKind::Rank)
            .unwrap_or_else(|| panic!("no Rank readout: {readouts:#?}"));
        let (summary_type, partitions, item) = state_of(memo, rank.inner).expect("a state");
        assert_eq!(summary_type, FieldDataType::Sketch(SketchAlgorithm::KLL));
        assert_eq!(partitions, vec!["host".to_string()]);
        assert!(item.contains("bytes"), "{item}");
        let inner_names = names(memo, rank.inner);
        assert_eq!(rank.partition_keys.len(), 1);
        let (outer_column, inner_column) = rank.partition_keys[0];
        assert_eq!(outer_column, 0, "Y.host");
        assert_eq!(inner_names[inner_column], "host");
        assert_eq!(rank.parameter, 1, "the lowest threshold of the row's host");
        assert!(!reads_holes(memo, rank.inner));
        // Per host, the lowest of its thresholds: a row above any counts once.
        assert!(
            matches!(
                expression(memo, rank.outer),
                Operator::NonASAP(NonASAPOp::Aggregate { measures, .. })
                    if matches!(measures.as_slice(), [Slot::Value(AggIntent::Min { .. })])
            ),
            "{:?}",
            expression(memo, rank.outer)
        );
        assert!(
            count_reads_readout(memo, rank.candidate.group),
            "the count group does not read the readout"
        );
    }
}

/// T87. A threshold without equal columns is read only from a one-row
/// hole: over a `$T` of up to 3 rows a row counts once (for the lowest
/// threshold) where a sum over the rows would count it up to 3 times, so no
/// per-binding readout is added.
#[test]
fn a_threshold_over_several_rows_is_refused() {
    let thresholds = Schema::new(vec![Field::plain("thresh", DataType::Float64, false)]);
    for join_above_window in [true, false] {
        let root = global_count_over(
            compare(column(BYTES), CompareOpKind::Gt, column(WIDTH)),
            hole_relation("t.T", &thresholds),
            join_above_window,
        );
        let logical = passes_1_and_2(
            &[QueryRoot::Operator(root)],
            &[Some(absolute(0.01))],
            &[relation_hole("t.T", &thresholds)],
            &data(),
            &NoMeasuredGuarantees,
        );
        assert!(
            per_binding_readouts(&logical.memo).is_empty(),
            "{:#?}",
            per_binding_readouts(&logical.memo)
        );
        // Its twin: from a one-row `$T`, the count above `$T` is read.
        let one_row = Hole {
            domain: HoleDomain::Relation {
                schema: thresholds.clone(),
                max_rows: 1,
                expected_rows: None,
                holds_heaviest_values: false,
            },
            ..relation_hole("t.T", &thresholds)
        };
        let root = global_count_over(
            compare(column(BYTES), CompareOpKind::Gt, column(WIDTH)),
            hole_relation("t.T", &thresholds),
            join_above_window,
        );
        let logical = passes_1_and_2(
            &[QueryRoot::Operator(root)],
            &[Some(absolute(0.01))],
            &[one_row],
            &data(),
            &NoMeasuredGuarantees,
        );
        assert!(per_binding_readouts(&logical.memo)
            .iter()
            .any(|readout| readout.query == StatisticKind::Rank));
    }
}

/// T88. With `$Y` of `(host, user)` and `host = Y.host`, a host bound
/// with two users is one bound key: the readout reads `$Y`'s distinct
/// hosts (`Dedup` by the host column alone), so its count is summed once.
#[test]
fn a_binding_is_deduplicated_by_its_bound_key() {
    let pairs = Schema::new(vec![
        Field::plain("host", DataType::Utf8, false),
        Field::plain("user", DataType::Utf8, false),
    ]);
    for join_above_window in [true, false] {
        let root = global_count_over(
            compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
            hole_relation("t.Y", &pairs),
            join_above_window,
        );
        let logical = passes_1_and_2(
            &[QueryRoot::Operator(root)],
            &[Some(absolute(0.01))],
            &[relation_hole("t.Y", &pairs)],
            &data(),
            &NoMeasuredGuarantees,
        );
        let memo = &logical.memo;
        let readout = per_binding_readouts(memo)
            .into_iter()
            .find(|readout| readout.query == StatisticKind::ItemFrequency)
            .expect("a per-binding readout");
        assert_eq!(readout.parameter, 0, "the item is Y.host");
        assert!(
            matches!(
                expression(memo, readout.outer),
                Operator::NonASAP(NonASAPOp::Dedup { cols, .. }) if cols == &vec![0]
            ),
            "{:?}",
            expression(memo, readout.outer)
        );
    }
}

/// T86. A binder whose bound column repeats (q1's top 3 `(host, user)`
/// pairs binding `host`) may bind a host twice; the per-binding readout
/// reads `$Y`'s distinct hosts (`Dedup` by the bound key), so each host's
/// count is summed once, as the semi-join counts each row once.
#[tokio::test]
async fn a_repeated_binding_is_counted_once() {
    let lowered = with_holes(
        "triage",
        &format!(
            "q1 EVERY 10s: ($Y, _, _) := SELECT host, user, count(*) AS c FROM flows
                WHERE ts > $now - INTERVAL '1 hour' GROUP BY host, user
                ORDER BY c DESC LIMIT 3 REQUIRE EXACT;\n{}",
            count_over_y("ERROR abs <= 0.01 DELTA 0.05")
        ),
    )
    .await;
    let logical = sized(&lowered, absolute(0.01), &data(), &NoMeasuredGuarantees);
    let memo = &logical.memo;
    let readouts = per_binding_readouts(memo);
    assert!(!readouts.is_empty(), "no per-binding readout");
    for readout in &readouts {
        let Operator::NonASAP(NonASAPOp::Dedup { cols, child }) = expression(memo, readout.outer)
        else {
            panic!(
                "not the distinct rows: {:?}",
                expression(memo, readout.outer)
            );
        };
        assert!(matches!(
            expression(memo, *child),
            Operator::NonASAP(NonASAPOp::HoleRelation { .. })
        ));
        assert_eq!(cols, &vec![readout.parameter], "dedupes by the bound key");
    }
}

/// T83. A per-binding readout lists only the bound rows' keys (R7): `GROUP
/// BY host` over `host IN $Y` gets one, its keys being `Y`'s rows; `GROUP
/// BY user` gets none, as no state lists the users (the pairing with a key
/// set is not added).
#[tokio::test]
async fn a_per_binding_readout_lists_only_the_bound_keys() {
    let grouped = |key: &str| {
        format!(
            "q3: SELECT {key}, count(*) AS c FROM auth WHERE host IN $Y
                AND ts > $now - INTERVAL '10 minutes' GROUP BY {key}
                REQUIRE ERROR abs <= 0.01 DELTA 0.05;"
        )
    };
    let logical = triage(&grouped("host"), absolute(0.01)).await;
    let memo = &logical.memo;
    let readout = per_binding_readouts(memo)
        .into_iter()
        .find(|readout| readout.query == StatisticKind::ItemFrequency)
        .expect("a per-binding readout for GROUP BY host");
    // A bound host with no row has no group, as in the exact count: the
    // sum reads the readout's rows with a count above 0.
    let filters: Vec<&Operator<MemoGroupId>> = memo
        .groups()
        .iter()
        .map(|group| &group.expression)
        .filter(|operator| {
            matches!(
                operator,
                Operator::NonASAP(NonASAPOp::Filter { child, .. }) if *child == readout.candidate.group
            )
        })
        .collect();
    assert_eq!(filters.len(), 1, "{filters:?}");
    let count = names(memo, readout.candidate.group).len() - 1;
    let Operator::NonASAP(NonASAPOp::Filter { pred, .. }) = filters[0] else {
        unreachable!()
    };
    assert!(
        matches!(
            &pred.0,
            ScalarExpr::Compare { left, op: CompareOpKind::Gt, right, .. }
                if matches!(left.as_ref(), ScalarExpr::Column(c) if *c == count)
                    && matches!(right.as_ref(), ScalarExpr::Literal(ScalarValue::Int64(0)))
        ),
        "{pred:?}"
    );
    assert!(count_reads_readout(memo, readout.candidate.group));
    let logical = triage(&grouped("user"), absolute(0.01)).await;
    assert!(
        per_binding_readouts(&logical.memo).is_empty(),
        "{:#?}",
        per_binding_readouts(&logical.memo)
    );
}

/// T50 (moved from step 3). An item frequency summed over a binding of at
/// most `m` rows errs by at most `m · e / width · N`, failing with
/// probability at most `m · e^{-depth}`. Under absolute (stream-L1) 0.01
/// at δ 0.05 with `m = 3` (q1's `LIMIT 3`), the listed Count-Min widths
/// kept are those with 3e/width ≤ 0.01: 1360 and 2719 (544 gives 0.0150);
/// every listed depth meets δ / 3 (e⁻⁵ = 0.0067). With `m = 1` (`LIMIT
/// 1`): e/width ≤ 0.01, widths 272, 544, 1360 and 2719 (e/272 = 0.00999).
#[tokio::test]
async fn item_frequency_summed_over_a_binding_scales_its_error_by_the_largest_binding() {
    let query = count_over_y("ERROR abs <= 0.01 DELTA 0.05");
    for (limit, widths) in [
        ("LIMIT 3", vec![1360, 2719]),
        ("LIMIT 1", vec![272, 544, 1360, 2719]),
    ] {
        let lowered = with_holes(
            "triage",
            &format!("{}\n{query}", TRIAGE_Q1.replace("LIMIT 3", limit)),
        )
        .await;
        let logical = sized(&lowered, absolute(0.01), &data(), &NoMeasuredGuarantees);
        assert_eq!(
            kept_count_min_widths(&logical),
            widths.into_iter().collect(),
            "{limit}"
        );
    }
}

/// T51 (moved from step 3). Key selection with a merge keeps the union's
/// error: the KLL states kept per host over `bytes`, selected by `$Y` and
/// merged into one, err as if built over the union (U), whatever `max_rows`
/// is. Under rank 0.01 at δ 0.05 the kept builds are k 269, 547, 1404 and
/// 2863 for `LIMIT 3` and for `LIMIT 10`, while T50's per-binding builds
/// shrink with `max_rows`. (Pass 1 keeps a `count(*)` exact, so the moved
/// example's Count-Min per host is a KLL per host here.)
#[tokio::test]
async fn key_selection_with_a_merge_keeps_the_union_error() {
    let query = "q8: SELECT approx_percentile_cont(bytes, 0.99) AS p FROM auth WHERE host IN $Y
        AND ts > $now - INTERVAL '10 minutes' REQUIRE ERROR rank <= 0.01 DELTA 0.05;";
    let rank = AccuracyTarget::max_error(0.01)
        .failure_probability(0.05)
        .accuracy_metric(AccuracyMetric::Rank);
    for limit in ["LIMIT 3", "LIMIT 10"] {
        let lowered = with_holes(
            "triage",
            &format!("{}\n{query}", TRIAGE_Q1.replace("LIMIT 3", limit)),
        )
        .await;
        let logical = sized(&lowered, rank.clone(), &data(), &NoMeasuredGuarantees);
        let kept: BTreeSet<u32> = key_selections(&logical.memo)
            .iter()
            .filter(|selection| {
                fine_state(&logical.memo, selection.fine).is_some_and(|fine| {
                    fine.summary_type == FieldDataType::Sketch(SketchAlgorithm::KLL)
                        && fine.partition_columns == BTreeSet::from(["host".to_string()])
                })
            })
            .flat_map(|selection| kept_builds(&logical, selection.fine))
            .filter_map(|parameters| match parameters {
                SketchParams::Kll { k } => Some(k),
                _ => None,
            })
            .collect();
        assert_eq!(kept, BTreeSet::from([269, 547, 1404, 2863]), "{limit}");
    }
}

/// T52 (moved from step 3). A relative target on a key's count is served
/// only by an exact state: `ItemFrequency` bounds only an absolute error,
/// so no per-binding Count-Min build is kept at any width, while the exact
/// count per `host` read by key selection is.
#[tokio::test]
async fn a_relative_target_on_a_key_count_is_served_only_by_an_exact_state() {
    let logical = triage(
        "q3: SELECT host, count(*) AS c FROM auth WHERE host IN $Y
            AND ts > $now - INTERVAL '10 minutes' GROUP BY host
            REQUIRE ERROR rel <= 0.05 DELTA 0.05;",
        relative(0.05),
    )
    .await;
    assert_eq!(kept_count_min_widths(&logical), BTreeSet::new());
    let pruned = pruned(&logical);
    assert!(key_selections(&logical.memo).iter().any(|selection| {
        !pruned.contains(&selection.candidate)
            && fine_state(&logical.memo, selection.fine)
                .is_some_and(|fine| fine.summary_type == exact_count())
    }));
}

/// T53 (moved from step 3). An asker-bound key must hold for its lightest
/// value: `host = $H` (no query binds `$H`, at most one row) under relative
/// 0.05 keeps no per-binding Count-Min; under absolute (stream-L1) 0.001
/// it keeps the widths with e/width ≤ 0.001: 2719 only (e/2719 =
/// 0.0009997).
#[tokio::test]
async fn an_asker_bound_key_must_hold_for_the_lightest_value() {
    let query = |require: &str| {
        format!(
            "q7 EVERY 10s: SELECT count(*) AS n FROM auth WHERE host = $H
                AND ts > $now - INTERVAL '10 minutes' REQUIRE {require};"
        )
    };
    let lowered = with_holes("w", &query("ERROR rel <= 0.05 DELTA 0.05")).await;
    let logical = sized(&lowered, relative(0.05), &data(), &NoMeasuredGuarantees);
    assert_eq!(kept_count_min_widths(&logical), BTreeSet::new());
    let lowered = with_holes("w", &query("ERROR abs <= 0.001 DELTA 0.05")).await;
    let logical = sized(&lowered, absolute(0.001), &data(), &NoMeasuredGuarantees);
    assert_eq!(kept_count_min_widths(&logical), BTreeSet::from([2719]));
}

/// T56 (moved from step 3). A threshold hole `bytes > $T` (`$T` = q1's
/// `max(bytes)`, one row) keeps the KLL builds whose rank error meets the
/// target: under absolute (stream-L1) 0.01 at δ 0.05, k 269, 547, 1404 and
/// 2863 (2.296 / k^0.9723 = 0.0100 at k 269). DDSketch has no `Rank`
/// readout and is never read at a threshold.
#[tokio::test]
async fn a_threshold_hole_keeps_the_kll_builds_whose_rank_error_meets_the_target() {
    let lowered = with_holes(
        "thr",
        &format!(
            "{THR_Q1}\nq2: SELECT count(*) AS n FROM auth WHERE bytes > $T
                REQUIRE ERROR abs <= 0.01 DELTA 0.05;"
        ),
    )
    .await;
    let logical = sized(&lowered, absolute(0.01), &data(), &NoMeasuredGuarantees);
    let readouts: Vec<PerBindingReadout> = per_binding_readouts(&logical.memo)
        .into_iter()
        .filter(|readout| readout.query == StatisticKind::Rank)
        .collect();
    assert!(!readouts.is_empty(), "no Rank readout");
    let mut ks = BTreeSet::new();
    for readout in &readouts {
        let (summary_type, _, _) = state_of(&logical.memo, readout.inner).expect("a state");
        assert_eq!(summary_type, FieldDataType::Sketch(SketchAlgorithm::KLL));
        for parameters in kept_builds(&logical, readout.inner) {
            if let SketchParams::Kll { k } = parameters {
                ks.insert(k);
            }
        }
    }
    assert_eq!(ks, BTreeSet::from([269, 547, 1404, 2863]));
}
