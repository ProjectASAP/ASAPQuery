use super::*;
use crate::NoMeasuredGuarantees;
use asap_types::accuracy::AccuracyTarget;
use asap_types::ir::operator::arguments::Reduction;
use asap_types::ir::operator::AggIntent;
use asap_types::ir::scalar::expr_ir::ArithmeticOpKind;
use asap_types::ir::scalar::{CompareOpKind, ScalarValue};
use asap_types::ir::Slot;
use asap_types::ir::{ExprSemantics, NonASAPOp, Operator, Predicate};
use asap_types::plan::ValueSign;
use asap_types::stages::{MemoQuery, RootPruneReason};
use asap_types::summary_type::{SketchAlgorithm, SketchStatistic};
use asap_types::test_support::memo_builders::{
    estimate, group, own_candidate, quantile_over_time, quantile_over_time_readouts, query,
    scan_group, QuantileReadout, QuantileReadouts,
};
use asap_types::test_support::memo_fixtures::{arithmetic, compare, range};
use asap_types::workload::{DataWorkload, SourceFacts};
use std::collections::BTreeMap;

fn error_metrics(memo: &Memo) -> ErrorMetricsOfMemo {
    ErrorMetricsOfMemo::of(memo, &memo.topological_order().expect("acyclic"))
}

/// The metrics `group`'s output may be off in.
fn allowed_at_output(memo: &Memo, group: MemoGroupId) -> Option<Vec<AccuracyMetric>> {
    error_metrics(memo).error_metrics_allowed_at_output[group.0 as usize].clone()
}

/// The metrics `consumer` allows on its input `input`.
fn allowed_on_input(
    memo: &Memo,
    consumer: CandidateForMemoGroupId,
    input: usize,
) -> Option<Vec<AccuracyMetric>> {
    error_metrics(memo).error_metrics_allowed_on_input_edge(consumer, input)
}

/// $\alpha^{\log}$ of the edge from `producer` into input `input` of
/// `consumer`, with the metric rule of `memo`'s queries.
fn edge(
    memo: &Memo,
    producer: CandidateForMemoGroupId,
    consumer: CandidateForMemoGroupId,
    input: usize,
) -> Result<(), RootPruneReason> {
    error_metrics(memo).edge_meets_logical_requirements(
        memo,
        producer,
        consumer,
        input,
        &NoMeasuredGuarantees,
    )
}

/// The edge on which `readout` introduces its error into `consumer`'s
/// input `input`: from the readout candidate itself into `consumer`
/// when the quantile group reads it directly, else into the renaming
/// `Project` that reads it.
fn readout_edge(
    memo: &Memo,
    readout: &QuantileReadout,
    consumer: CandidateForMemoGroupId,
    input: usize,
) -> Result<(), RootPruneReason> {
    if readout.readout == readout.candidate_of_result {
        edge(memo, readout.readout, consumer, input)
    } else {
        edge(memo, readout.readout, readout.candidate_of_result, 0)
    }
}

/// `quantile_over_time(q, m[5m])` per series of `m` by `job` with KLL
/// and DDSketch readouts beside the exact quantile.
fn quantile_readouts(memo: &mut Memo, q: f64) -> QuantileReadouts {
    let input = scan_group(memo, "m", &["job"], vec![]);
    let window = group(memo, range(300_000, input));
    quantile_over_time_readouts(
        memo,
        window,
        q,
        &[SketchAlgorithm::KLL, SketchAlgorithm::DDSketch],
    )
}

/// A ratio reads no rank error: with a relative target, the KLL
/// readout's metric, rank, is accepted neither by the ratio nor at its
/// own output, so its edge into the division fails the metric rule.
#[test]
fn a_ratio_reads_no_rank_error() {
    let mut memo = Memo::new(&DataWorkload::default());
    let (_, state, p99) = quantile_over_time(&mut memo, SketchAlgorithm::KLL, 0.99, 300);
    let p50 = estimate(&mut memo, state, SketchStatistic::Quantile { q: 0.5 });
    let ratio = group(&mut memo, arithmetic(ArithmeticOpKind::Div, p99, p50));
    let target = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative);
    query(&mut memo, ratio, Some(target));
    let relative = Some(vec![AccuracyMetric::Relative]);
    assert_eq!(allowed_at_output(&memo, p99), relative);
    assert_eq!(allowed_on_input(&memo, own_candidate(ratio), 0), relative);
    assert!(matches!(
        edge(&memo, own_candidate(p99), own_candidate(ratio), 0),
        Err(RootPruneReason::MetricRule {
            producer_metric: AccuracyMetric::Rank,
            ..
        })
    ));
}

/// The metric rule cuts edges, not candidates.
/// `avg by (job)(q0.5 / q0.5 + q0.9)` at absolute error 0.05, each
/// quantile per series with KLL, DDSketch and exact candidates: the `+`
/// carries absolute error only, so the division's inputs accept no
/// metric and the edges from the DDSketch and KLL readouts into it are
/// cut; the exact quantile's edge into the division and the division's
/// edge into the `+` hold.
#[test]
fn the_metric_rule_cuts_the_readout_edges_and_keeps_the_exact_division() {
    let mut memo = Memo::new(&DataWorkload::default());
    let p50 = quantile_readouts(&mut memo, 0.5);
    let window = *memo.groups()[p50.result.0 as usize].expression.children()[0];
    let p90 = quantile_over_time_readouts(
        &mut memo,
        window,
        0.9,
        &[SketchAlgorithm::KLL, SketchAlgorithm::DDSketch],
    );
    let ratio = group(
        &mut memo,
        arithmetic(ArithmeticOpKind::Div, p50.result, p50.result),
    );
    let sum = group(
        &mut memo,
        arithmetic(ArithmeticOpKind::Add, ratio, p90.result),
    );
    let avg = group(
        &mut memo,
        Operator::NonASAP(NonASAPOp::Aggregate {
            child: sum,
            reduction: Slot::Value(Reduction::by(vec![0])),
            measures: vec![Slot::Value(AggIntent::Avg { col: None })],
            output_names: vec!["avg".into()],
            filters: vec![None],
            having: None,
        }),
    );
    let target = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::ABSOLUTE);
    query(&mut memo, avg, Some(target));
    let division = own_candidate(ratio);
    assert_eq!(allowed_on_input(&memo, division, 0), Some(vec![]));
    let result = edge(&memo, division, own_candidate(sum), 0);
    assert!(result.is_ok(), "{result:?}");
    for input in 0..2 {
        let result = edge(&memo, own_candidate(p50.result), division, input);
        assert!(result.is_ok(), "{result:?}");
        for readout in &p50.by_algorithm {
            assert!(
                matches!(
                    readout_edge(&memo, readout, division, input),
                    Err(RootPruneReason::MetricRule { .. })
                ),
                "{:?}",
                readout.algorithm
            );
        }
    }
}

/// A `Filter` whose predicate reads only label columns keeps or drops
/// whole rows, so a value's error passes through it unchanged.
/// `quantile_over_time(0.99, latency[5m])` behind `job = "api"`,
/// relative error 0.05: the filter accepts relative error on its input
/// and the DDSketch readout's edge holds.
#[test]
fn a_key_only_filter_keeps_the_ddsketch_readout_admissible() {
    let mut memo = Memo::new(&DataWorkload::default());
    let input = scan_group(&mut memo, "latency", &["job"], vec![]);
    let window = group(&mut memo, range(300_000, input));
    let p99 = quantile_over_time_readouts(&mut memo, window, 0.99, &[SketchAlgorithm::DDSketch]);
    let job = memo.groups()[p99.result.0 as usize]
        .group_properties
        .schema
        .fields
        .iter()
        .position(|field| field.name == "job")
        .expect("the result keeps the job label");
    let filtered = group(
        &mut memo,
        Operator::NonASAP(NonASAPOp::Filter {
            pred: Predicate(compare(
                job,
                CompareOpKind::Eq,
                ScalarValue::Utf8("api".into()),
                ExprSemantics::Promql,
            )),
            child: p99.result,
        }),
    );
    let target = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative);
    query(&mut memo, filtered, Some(target));
    assert_eq!(
        allowed_on_input(&memo, own_candidate(filtered), 0),
        Some(vec![AccuracyMetric::Relative])
    );
    let result = readout_edge(&memo, &p99.by_algorithm[0], own_candidate(filtered), 0);
    assert!(result.is_ok(), "{result:?}");
}

/// A relative bound on a mean needs its values' signs, and `m`'s are
/// not declared. So `avg(quantile_over_time(0.99, m[5m]))` with a
/// relative target cuts the edges from the sketch readouts into the
/// `avg`: it reads the exact quantile only.
#[test]
fn avg_of_readouts_under_a_relative_target_reads_exact_only() {
    let mut memo = Memo::new(&DataWorkload::default());
    let p99 = quantile_readouts(&mut memo, 0.99);
    let avg = group(
        &mut memo,
        Operator::NonASAP(NonASAPOp::Aggregate {
            child: p99.result,
            reduction: Slot::Value(Reduction::by(vec![])),
            measures: vec![Slot::Value(AggIntent::Avg { col: None })],
            output_names: vec!["avg".into()],
            filters: vec![None],
            having: None,
        }),
    );
    let target = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative);
    query(&mut memo, avg, Some(target));
    for readout in &p99.by_algorithm {
        assert!(
            matches!(
                readout_edge(&memo, readout, own_candidate(avg), 0),
                Err(RootPruneReason::MetricRule { .. })
            ),
            "a sketch readout is admissible into avg: {:?}",
            readout.algorithm
        );
    }
    let result = edge(&memo, own_candidate(p99.result), own_candidate(avg), 0);
    assert!(result.is_ok(), "{result:?}");
}

/// `avg(quantile_over_time(0.99, m[5m]))` with a relative target, where
/// `m` is declared non-negative or non-positive: a 0.99-quantile of
/// values of one sign has that sign, so the `avg` aggregates values of
/// one sign and carries their relative error with factor 1. The
/// DDSketch readout's edge into the `avg` holds; the KLL readout's
/// rank error is still cut.
#[test]
fn avg_of_readouts_of_values_of_one_sign_keeps_the_ddsketch_edge() {
    for sign in [ValueSign::NonNegative, ValueSign::NonPositive] {
        let data = DataWorkload {
            sources: BTreeMap::from([(
                "m".to_string(),
                SourceFacts {
                    column_signs: BTreeMap::from([("value".to_string(), sign)]),
                    ..SourceFacts::default()
                },
            )]),
            ..DataWorkload::default()
        };
        let mut memo = Memo::new(&data);
        let p99 = quantile_readouts(&mut memo, 0.99);
        let avg = group(
            &mut memo,
            Operator::NonASAP(NonASAPOp::Aggregate {
                child: p99.result,
                reduction: Slot::Value(Reduction::by(vec![])),
                measures: vec![Slot::Value(AggIntent::Avg { col: None })],
                output_names: vec!["avg".into()],
                filters: vec![None],
                having: None,
            }),
        );
        let target = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative);
        query(&mut memo, avg, Some(target));
        for readout in &p99.by_algorithm {
            let result = readout_edge(&memo, readout, own_candidate(avg), 0);
            match readout.algorithm {
                SketchAlgorithm::DDSketch => assert!(result.is_ok(), "{sign:?}: {result:?}"),
                _ => assert!(
                    matches!(
                        result,
                        Err(RootPruneReason::MetricRule {
                            producer_metric: AccuracyMetric::Rank,
                            ..
                        })
                    ),
                    "{sign:?}: {:?} {result:?}",
                    readout.algorithm
                ),
            }
        }
    }
}

/// `sum(-quantile_over_time(0.99, m[5m]))` and
/// `sum(abs(quantile_over_time(0.99, m[5m])))` with a relative target,
/// `m` declared non-negative: the negation's values are non-positive and
/// `abs`'s non-negative, so the `sum` reads values of one sign and keeps
/// their relative error; the negation and `abs` keep each value's
/// relative error (q = 10, q̂ = 10.5: −q̂ = −10.5 is 5% off −10). The
/// DDSketch readout's edge into the `Project` holds, as does the
/// `Project`'s edge into the `sum`; the KLL readout's rank error is cut.
#[test]
fn a_sum_of_negated_or_absolute_readouts_keeps_the_ddsketch_edge() {
    use asap_types::ir::scalar::{resolve_column_ref, ColumnRef, ProjectItem, ScalarExpr};
    let data = DataWorkload {
        sources: BTreeMap::from([(
            "m".to_string(),
            SourceFacts {
                column_signs: BTreeMap::from([("value".to_string(), ValueSign::NonNegative)]),
                ..SourceFacts::default()
            },
        )]),
        ..DataWorkload::default()
    };
    let negated = |column| ScalarExpr::Negative {
        expr: Box::new(ScalarExpr::Column(column)),
        semantics: ExprSemantics::Promql,
    };
    let absolute = |column| ScalarExpr::FunctionCall {
        name: "promql_abs".into(),
        args: vec![ScalarExpr::Column(column)],
    };
    for (function, sign) in [
        (
            &negated as &dyn Fn(usize) -> ScalarExpr<MemoGroupId>,
            ValueSign::NonPositive,
        ),
        (&absolute, ValueSign::NonNegative),
    ] {
        let mut memo = Memo::new(&data);
        let p99 = quantile_readouts(&mut memo, 0.99);
        let schema = memo.groups()[p99.result.0 as usize]
            .group_properties
            .schema
            .clone();
        let value = resolve_column_ref(&ColumnRef::SampleValue, &schema).unwrap();
        let mapped = group(
            &mut memo,
            Operator::NonASAP(NonASAPOp::Project {
                cols: schema
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(column, field)| ProjectItem {
                        alias: Some(field.name.clone()),
                        expr: if column == value {
                            function(column)
                        } else {
                            ScalarExpr::Column(column)
                        },
                    })
                    .collect(),
                child: p99.result,
            }),
        );
        assert_eq!(
            memo.groups()[mapped.0 as usize]
                .group_properties
                .column_signs[value],
            sign
        );
        let sum = group(
            &mut memo,
            Operator::NonASAP(NonASAPOp::Aggregate {
                child: mapped,
                reduction: Slot::Value(Reduction::by(vec![])),
                measures: vec![Slot::Value(AggIntent::Sum { col: None })],
                output_names: vec!["sum".into()],
                filters: vec![None],
                having: None,
            }),
        );
        let target = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative);
        query(&mut memo, sum, Some(target));
        let into_sum = edge(&memo, own_candidate(mapped), own_candidate(sum), 0);
        assert!(into_sum.is_ok(), "{sign:?}: {into_sum:?}");
        for readout in &p99.by_algorithm {
            let result = readout_edge(&memo, readout, own_candidate(mapped), 0);
            match readout.algorithm {
                SketchAlgorithm::DDSketch => assert!(result.is_ok(), "{sign:?}: {result:?}"),
                _ => assert!(
                    matches!(
                        result,
                        Err(RootPruneReason::MetricRule {
                            producer_metric: AccuracyMetric::Rank,
                            ..
                        })
                    ),
                    "{sign:?}: {:?} {result:?}",
                    readout.algorithm
                ),
            }
        }
    }
}

/// A scalar root's operands are roots: `scalar(v)` returns the value
/// it reads, so `scalar(quantile_over_time(0.99, m[5m]))` at a relative
/// target allows relative error at the quantile group, and the DDSketch
/// readout's edge holds; `scalar(v) * 2` has no error contract, so its
/// operand allows no metric and every readout edge below it is cut.
#[test]
fn a_scalar_roots_operands_are_roots() {
    let target = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative);
    fn scalar_of(result: MemoGroupId) -> ScalarExpr<MemoGroupId> {
        ScalarExpr::PromqlScalarFromVector(result)
    }
    fn doubled(result: MemoGroupId) -> ScalarExpr<MemoGroupId> {
        ScalarExpr::Arithmetic {
            op: ArithmeticOpKind::Mul,
            left: Box::new(scalar_of(result)),
            right: Box::new(ScalarExpr::Literal(ScalarValue::Float64(2.0))),
            semantics: ExprSemantics::Promql,
        }
    }
    let check = |root: fn(MemoGroupId) -> ScalarExpr<MemoGroupId>,
                 allowed: Vec<AccuracyMetric>,
                 ddsketch_holds: bool| {
        let mut memo = Memo::new(&DataWorkload::default());
        let p99 = quantile_readouts(&mut memo, 0.99);
        memo.add_query(MemoQuery {
            root: QueryRoot::Scalar(root(p99.result)),
            accuracy_target: Some(target.clone()),
            number_of_values_per_query_evaluation: Some(1),
        });
        assert_eq!(allowed_at_output(&memo, p99.result), Some(allowed));
        let ddsketch = p99
            .by_algorithm
            .iter()
            .find(|readout| readout.algorithm == SketchAlgorithm::DDSketch)
            .expect("a DDSketch readout");
        let edge = readout_edge(&memo, ddsketch, ddsketch.candidate_of_result, 0);
        assert_eq!(edge.is_ok(), ddsketch_holds, "{edge:?}");
    };
    check(scalar_of, vec![AccuracyMetric::Relative], true);
    check(doubled, vec![], false);
}

/// `count(quantile_over_time(0.99, m[5m]))` at an exact target: the
/// count of the quantiles does not depend on their values (its error
/// factor on its input is 0), so the quantile, its readouts and their
/// states are not exact-only for the query: the count's own group is,
/// and the raw window and scan below are (read only by the exact
/// quantile and the sketch builds, which pass no error). A
/// `count` beside a `sum` in `avg = sum / count` is such a path: it no
/// longer makes the quantile exact-only for a relative `avg`.
#[test]
fn a_count_reads_its_input_in_any_metric() {
    let mut memo = Memo::new(&DataWorkload::default());
    let p99 = quantile_readouts(&mut memo, 0.99);
    let count = group(
        &mut memo,
        Operator::NonASAP(NonASAPOp::Aggregate {
            child: p99.result,
            reduction: Slot::Value(Reduction::by(vec![])),
            measures: vec![Slot::Value(AggIntent::Count)],
            output_names: vec!["count".into()],
            filters: vec![None],
            having: None,
        }),
    );
    query(&mut memo, count, Some(AccuracyTarget::exact()));
    let order = memo.topological_order().expect("acyclic");
    let exact_only = error_metrics(&memo).exact_only_groups_of_query(
        &memo,
        &order,
        &BTreeSet::new(),
        &BTreeMap::new(),
    );
    let [exact_only] = exact_only.as_slice() else {
        panic!("one query: {exact_only:?}");
    };
    assert!(exact_only.contains(&count));
    let mut quantile_groups = vec![p99.result];
    for readout in &p99.by_algorithm {
        quantile_groups.extend([readout.state, readout.readout.group]);
    }
    for group in quantile_groups {
        assert!(!exact_only.contains(&group), "{group:?} in {exact_only:?}");
    }
    assert_eq!(exact_only.len(), 3, "{exact_only:?}");
}

/// A `count`'s output does not depend on its input's error (error factor
/// 0 in every metric), so the metric rule lets its input be off in any
/// metric, on its edges as in `exact_only_groups_of_query`.
/// `count(quantile_over_time(0.99, m[5m]))` with a relative target, the
/// count reading the KLL readout directly: the readout's rank error is not
/// one the output allows, but its edge into the `count` holds.
#[test]
fn a_counts_input_edge_from_a_readout_holds_in_a_metric_its_output_does_not_allow() {
    let mut memo = Memo::new(&DataWorkload::default());
    let (_, _, p99) = quantile_over_time(&mut memo, SketchAlgorithm::KLL, 0.99, 300);
    let count = group(
        &mut memo,
        Operator::NonASAP(NonASAPOp::Aggregate {
            child: p99,
            reduction: Slot::Value(Reduction::by(vec![])),
            measures: vec![Slot::Value(AggIntent::Count)],
            output_names: vec!["count".into()],
            filters: vec![None],
            having: None,
        }),
    );
    let relative = AccuracyTarget::max_error(0.05).accuracy_metric(AccuracyMetric::Relative);
    query(&mut memo, count, Some(relative));
    let result = edge(&memo, own_candidate(p99), own_candidate(count), 0);
    assert!(result.is_ok(), "{result:?}");
}
