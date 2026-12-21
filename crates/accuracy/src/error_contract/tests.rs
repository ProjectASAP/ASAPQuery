use super::*;
use asap_types::ir::operator::arguments::{PromQLVectorSetOpKind, Reduction};
use asap_types::ir::scalar::CompareOpKind;
use asap_types::ir::schema::{DataType, PROMQL_SERIES_IDENTITY};
use asap_types::ir::{ExprSemantics, Predicate, ProjectItem};
use asap_types::stages::ValueSign;
use asap_types::summary_type::{SketchAlgorithm, SketchStatistic, SummaryUpdate};
use asap_types::test_support::memo_fixtures::{
    aggregate, arithmetic, compare, readout, scan, set_operator,
};
use asap_types::workload::{DataWorkload, SourceFacts};
use std::collections::BTreeMap;

/// Constant error contracts. A `Filter` whose
/// predicate reads only columns copied from a source keeps or drops
/// whole rows: β = 1 in every metric. Over a readout of a KLL state of
/// `latency` by `job`, `job = "api"` reads such a column; `value > 0.5`
/// compares the computed estimate and has no contract. A `Project` of
/// `abs`, `clamp` or a negation of the value changes it by at most its
/// error: β = 1 for absolute errors. `abs` and a negation also keep its
/// magnitude, so they keep its relative error too (β = 1): q = 10,
/// q̂ = 10.5 gives −q̂ = −10.5, 5% off −10. A clamp does not: it is not
/// judged in relative error. One scaling it by a nonzero constant keeps
/// its relative error: β = 1 for relative errors. Only
/// the items reading the estimate are judged, so the series identity
/// `promql_drop_metric_name` computes does not count. A cast of the value
/// to Float64 is the same number: β = 1 in every metric.
#[test]
fn key_filters_and_value_preserving_projects_have_unit_contracts() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[("job", DataType::Utf8)], vec![]))
        .unwrap();
    let state = memo
        .find_or_add_group(Operator::ASAP(ASAPOp::SummaryAgg {
            child: g1,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(asap_types::ir::scalar::ColumnRef::SampleValue),
            reduction: Reduction::by(vec![2]),
            filter: None,
        }))
        .unwrap();
    let readout = memo
        .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.9 }, state))
        .unwrap();
    let lineage = &memo.groups()[readout.0 as usize]
        .group_properties
        .column_lineage;
    let column_where = |copied: bool| {
        lineage
            .iter()
            .position(|l| matches!(l, ColumnLineage::SourceColumn(_)) == copied)
            .expect("the readout has a label and an estimate")
    };
    let (job, estimate) = (column_where(true), column_where(false));
    let filter = |pred| {
        Operator::NonASAP(NonASAPOp::Filter {
            pred: Predicate(pred),
            child: readout,
        })
    };
    let by_job = filter(compare(
        job,
        CompareOpKind::Eq,
        ScalarValue::Utf8("api".into()),
        ExprSemantics::Promql,
    ));
    let by_value = filter(compare(
        estimate,
        CompareOpKind::Gt,
        ScalarValue::Float64(0.5),
        ExprSemantics::Promql,
    ));
    for metric in AccuracyMetric::ALL {
        assert_eq!(
            error_contract(&memo, &by_job, metric).map(|contract| contract.error_factor_per_input),
            Some(vec![1.0]),
            "key-only filter, {metric:?}"
        );
        assert_eq!(
            error_contract(&memo, &by_value, metric),
            None,
            "a filter comparing the estimate, {metric:?}"
        );
    }
    // A `Project` over the readout, as the PromQL frontend lowers a
    // function of the value: the time and every label copied, the series
    // identity through `promql_drop_metric_name`, the estimate replaced.
    let value = || Box::new(ScalarExpr::Column(estimate));
    let literal = |x: f64| ScalarExpr::Literal(ScalarValue::Float64(x));
    let project_value = |expr: ScalarExpr<MemoGroupId>| {
        let fields = &memo.groups()[readout.0 as usize]
            .group_properties
            .schema
            .fields;
        Operator::NonASAP(NonASAPOp::Project {
            cols: fields
                .iter()
                .enumerate()
                .map(|(column, field)| ProjectItem {
                    alias: Some(field.name.clone()),
                    expr: if column == estimate {
                        expr.clone()
                    } else if field.name == PROMQL_SERIES_IDENTITY {
                        ScalarExpr::FunctionCall {
                            name: "promql_drop_metric_name".into(),
                            args: vec![ScalarExpr::Column(column)],
                        }
                    } else {
                        ScalarExpr::Column(column)
                    },
                })
                .collect(),
            child: readout,
        })
    };
    let factor = |project: &Operator<MemoGroupId>, metric| {
        error_contract(&memo, project, metric).map(|contract| contract.error_factor_per_input)
    };
    let one_lipschitz = [
        ScalarExpr::FunctionCall {
            name: "promql_abs".into(),
            args: vec![*value()],
        },
        ScalarExpr::FunctionCall {
            name: "promql_clamp".into(),
            args: vec![*value(), literal(0.0), literal(100.0)],
        },
        ScalarExpr::FunctionCall {
            name: "promql_clamp_max".into(),
            args: vec![*value(), literal(5.0)],
        },
        ScalarExpr::Negative {
            expr: value(),
            semantics: ExprSemantics::Promql,
        },
    ];
    for expr in one_lipschitz {
        let project = project_value(expr.clone());
        assert_eq!(
            factor(&project, AccuracyMetric::ABSOLUTE),
            Some(vec![1.0]),
            "{expr:?}"
        );
        let keeps_magnitude = match &expr {
            ScalarExpr::Negative { .. } => true,
            ScalarExpr::FunctionCall { name, .. } => name == "promql_abs",
            _ => false,
        };
        assert_eq!(
            factor(&project, AccuracyMetric::Relative),
            keeps_magnitude.then(|| vec![1.0]),
            "{expr:?}"
        );
        assert_eq!(factor(&project, AccuracyMetric::Rank), None, "{expr:?}");
    }
    // Scaling by a nonzero constant keeps a relative error: `q / 2`,
    // `q * 2`, `2 * q`; scaling by 0 has no contract.
    let scaled = |op, left, right| ScalarExpr::Arithmetic {
        op,
        left: Box::new(left),
        right: Box::new(right),
        semantics: ExprSemantics::Promql,
    };
    for expr in [
        scaled(ArithmeticOpKind::Div, *value(), literal(2.0)),
        scaled(ArithmeticOpKind::Mul, *value(), literal(2.0)),
        scaled(ArithmeticOpKind::Mul, literal(2.0), *value()),
    ] {
        let project = project_value(expr.clone());
        assert_eq!(
            factor(&project, AccuracyMetric::Relative),
            Some(vec![1.0]),
            "{expr:?}"
        );
        assert_eq!(factor(&project, AccuracyMetric::Rank), None, "{expr:?}");
    }
    let times_zero = project_value(scaled(ArithmeticOpKind::Mul, *value(), literal(0.0)));
    assert_eq!(factor(&times_zero, AccuracyMetric::Relative), None);
    // Copying the value (and dropping the metric name from the series
    // identity), or casting it to Float64 (a count read as a PromQL
    // sample), keeps it in every metric.
    let copied = project_value(*value());
    let cast = project_value(ScalarExpr::Cast {
        expr: value(),
        to: DataType::Float64,
        try_cast: false,
    });
    for metric in AccuracyMetric::ALL {
        assert_eq!(factor(&copied, metric), Some(vec![1.0]), "{metric:?}");
        assert_eq!(factor(&cast, metric), Some(vec![1.0]), "cast, {metric:?}");
    }
}

/// A count (and min, max, avg) grouped by a column that is itself an
/// estimate has no contract: an estimate's error moves rows between
/// groups, so a count by it has no bound, as for a filter comparing it.
/// Over a readout of a KLL state of `latency` by `job`, `count by
/// (estimate)` and an exact count accumulator by it have none, while
/// `count by (job)` reads no value (factor 0).
#[test]
fn a_reduction_keyed_by_an_estimate_has_no_contract() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[("job", DataType::Utf8)], vec![]))
        .unwrap();
    let state = memo
        .find_or_add_group(Operator::ASAP(ASAPOp::SummaryAgg {
            child: g1,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(asap_types::ir::scalar::ColumnRef::SampleValue),
            reduction: Reduction::by(vec![2]),
            filter: None,
        }))
        .unwrap();
    let readout = memo
        .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.99 }, state))
        .unwrap();
    let lineage = &memo.groups()[readout.0 as usize]
        .group_properties
        .column_lineage;
    let column_where = |copied: bool| {
        lineage
            .iter()
            .position(|l| matches!(l, ColumnLineage::SourceColumn(_)) == copied)
            .expect("the readout has a label and an estimate")
    };
    let (job, estimate) = (column_where(true), column_where(false));
    let exact_count_by = |key: usize| {
        Operator::ASAP(ASAPOp::SummaryAgg {
            child: readout,
            summary_type: FieldDataType::exact(ExactKind::Count),
            input: SummaryUpdate::column(asap_types::ir::scalar::ColumnRef::SampleValue),
            reduction: Reduction::by(vec![key]),
            filter: None,
        })
    };
    for metric in AccuracyMetric::ALL {
        for measure in [
            AggIntent::Count,
            AggIntent::Min { col: None },
            AggIntent::Max { col: None },
            AggIntent::Avg { col: None },
        ] {
            assert_eq!(
                error_contract(
                    &memo,
                    &aggregate(Reduction::by(vec![estimate]), measure.clone(), readout),
                    metric
                ),
                None,
                "{measure:?} by the estimate, {metric:?}"
            );
        }
        assert_eq!(
            error_contract(&memo, &exact_count_by(estimate), metric),
            None,
            "an exact count by the estimate, {metric:?}"
        );
        for count_by_job in [
            aggregate(Reduction::by(vec![job]), AggIntent::Count, readout),
            exact_count_by(job),
        ] {
            assert_eq!(
                error_contract(&memo, &count_by_job, metric)
                    .map(|contract| contract.error_factor_per_input),
                Some(vec![0.0]),
                "a count by job, {metric:?}"
            );
        }
    }
}

/// A ratio carries relative error with factor 1/(1 − 0.1) on both
/// inputs and caps its denominator at 0.1; a count reads no value
/// (factor 0); a sum has no contract.
#[test]
fn error_contracts_of_a_ratio_a_count_and_a_sum() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[("job", DataType::Utf8)], vec![]))
        .unwrap();
    let divide = arithmetic(ArithmeticOpKind::Div, g1, g1);
    assert_eq!(
        error_contract(&memo, &divide, AccuracyMetric::Relative),
        Some(ErrorContract {
            error_factor_per_input: vec![1.0 / 0.9; 2],
            linear_bound_holds_up_to_per_input: vec![None, Some(0.1)],
        })
    );
    for metric in [AccuracyMetric::ABSOLUTE, AccuracyMetric::Rank] {
        assert_eq!(error_contract(&memo, &divide, metric), None);
    }
    let by_job = || Reduction::by(vec![2]);
    assert_eq!(
        error_contract(
            &memo,
            &aggregate(by_job(), AggIntent::Count, g1),
            AccuracyMetric::Rank
        )
        .map(|contract| contract.error_factor_per_input),
        Some(vec![0.0])
    );
    assert_eq!(
        error_contract(
            &memo,
            &aggregate(by_job(), AggIntent::Sum { col: Some(1) }, g1),
            AccuracyMetric::ABSOLUTE
        ),
        None
    );
}

/// Over values of one sign, a relative error ε on each input is at most
/// ε on their sum and on their mean: $|\sum_i (\hat{x}_i - x_i)| \le
/// \varepsilon \sum_i |x_i| = \varepsilon |\sum_i x_i|$. A `sum` and an
/// `avg` by `job` over a DDSketch 0.99-quantile readout of `latency`,
/// and an exact sum accumulator over it, carry relative error with
/// factor 1 when `latency` is declared non-negative or non-positive (the
/// quantile keeps its sign); undeclared, its values may have both signs
/// and they have none. A `sum` has no absolute contract either way (its
/// errors add up), an `avg` has one with factor 1.
#[test]
fn sums_and_averages_carry_relative_error_over_values_of_one_sign() {
    for sign in [
        ValueSign::NonNegative,
        ValueSign::NonPositive,
        ValueSign::Unknown,
    ] {
        let data = DataWorkload {
            sources: BTreeMap::from([(
                "latency".to_string(),
                SourceFacts {
                    column_signs: BTreeMap::from([("value".to_string(), sign)]),
                    ..SourceFacts::default()
                },
            )]),
            ..DataWorkload::default()
        };
        let mut memo = Memo::new(&data);
        let g1 = memo
            .find_or_add_group(scan("latency", &[("job", DataType::Utf8)], vec![]))
            .unwrap();
        let state = memo
            .find_or_add_group(Operator::ASAP(ASAPOp::SummaryAgg {
                child: g1,
                summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
                input: SummaryUpdate::column(ColumnRef::SampleValue),
                reduction: Reduction::by(vec![2]),
                filter: None,
            }))
            .unwrap();
        let readout = memo
            .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.99 }, state))
            .unwrap();
        let job = memo.groups()[readout.0 as usize]
            .group_properties
            .column_lineage
            .iter()
            .position(|l| matches!(l, ColumnLineage::SourceColumn(_)))
            .expect("the readout keeps job");
        let by_job = || Reduction::by(vec![job]);
        let sum = aggregate(by_job(), AggIntent::Sum { col: None }, readout);
        let avg = aggregate(by_job(), AggIntent::Avg { col: None }, readout);
        let exact_sum = Operator::ASAP(ASAPOp::SummaryAgg {
            child: readout,
            summary_type: FieldDataType::exact(ExactKind::Sum),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: by_job(),
            filter: None,
        });
        let factors = |consumer: &Operator<MemoGroupId>, metric| {
            error_contract(&memo, consumer, metric).map(|contract| contract.error_factor_per_input)
        };
        let relative = (sign != ValueSign::Unknown).then(|| vec![1.0]);
        for consumer in [&sum, &avg, &exact_sum] {
            assert_eq!(
                factors(consumer, AccuracyMetric::Relative),
                relative,
                "{sign:?}: {consumer:?}"
            );
            assert_eq!(factors(consumer, AccuracyMetric::Rank), None, "{sign:?}");
        }
        assert_eq!(factors(&sum, AccuracyMetric::ABSOLUTE), None, "{sign:?}");
        assert_eq!(
            factors(&exact_sum, AccuracyMetric::ABSOLUTE),
            None,
            "{sign:?}"
        );
        assert_eq!(
            factors(&avg, AccuracyMetric::ABSOLUTE),
            Some(vec![1.0]),
            "{sign:?}"
        );
    }
}

/// PromQL operators that copy values and only choose which series to
/// keep, or rewrite a label, keep their input's error in every metric:
/// - `lhs and rhs` / `lhs unless rhs` keep or drop each left series by
///   whether a right series has its labels, and copy the kept value: the
///   output's error is the left's (β = 1), and the right's values are not
///   read (β = 0). With q̂ = 10.5 for q = 10 on the left, the output is
///   10.5 or absent, whatever the right's values;
/// - `lhs or rhs` copies each value from one side: β = 1 on both;
/// - `label_replace(v, "x", "$1", "job", "(.*)")` writes label `x` from
///   label `job` and copies the value: β = 1. A rewrite reading the
///   estimate column itself has no contract.
#[test]
fn set_operators_and_relabels_copy_their_inputs_error() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[("job", DataType::Utf8)], vec![]))
        .unwrap();
    let state = memo
        .find_or_add_group(Operator::ASAP(ASAPOp::SummaryAgg {
            child: g1,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::by(vec![2]),
            filter: None,
        }))
        .unwrap();
    let readout = memo
        .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.9 }, state))
        .unwrap();
    let lineage = &memo.groups()[readout.0 as usize]
        .group_properties
        .column_lineage;
    let column_where = |copied: bool| {
        lineage
            .iter()
            .position(|l| matches!(l, ColumnLineage::SourceColumn(_)) == copied)
            .expect("the readout has a label and an estimate")
    };
    let (job, estimate) = (column_where(true), column_where(false));
    let relabel = |source_column| {
        Operator::NonASAP(NonASAPOp::PromqlRelabel {
            dst: "x".into(),
            value: ScalarExpr::FunctionCall {
                name: "label_replace".into(),
                args: vec![
                    ScalarExpr::Column(source_column),
                    ScalarExpr::Literal(ScalarValue::Utf8("(.*)".into())),
                    ScalarExpr::Literal(ScalarValue::Utf8("$1".into())),
                ],
            },
            child: readout,
        })
    };
    let factors = |consumer: &Operator<MemoGroupId>, metric| {
        error_contract(&memo, consumer, metric).map(|contract| contract.error_factor_per_input)
    };
    for metric in AccuracyMetric::ALL {
        for kind in [PromQLVectorSetOpKind::And, PromQLVectorSetOpKind::Unless] {
            assert_eq!(
                factors(&set_operator(kind.clone(), readout, readout), metric),
                Some(vec![1.0, 0.0]),
                "{kind:?}, {metric:?}"
            );
        }
        assert_eq!(
            factors(
                &set_operator(PromQLVectorSetOpKind::Or, readout, readout),
                metric
            ),
            Some(vec![1.0, 1.0]),
            "or, {metric:?}"
        );
        assert_eq!(
            factors(&relabel(job), metric),
            Some(vec![1.0]),
            "relabel from job, {metric:?}"
        );
        assert_eq!(
            factors(&relabel(estimate), metric),
            None,
            "relabel from the estimate, {metric:?}"
        );
    }
}

/// A `LIMIT` keeps input values unchanged, so it passes its input's error
/// in every metric (β = 1): the top 2 per-job p90s are each within the
/// readout's bound. Which rows it keeps may be ranked by the estimates (an
/// `ORDER BY` the p90), so its values count as chosen by estimate, as a
/// top-k readout's do, and a consumer above depends on every estimate it
/// ranked.
#[test]
fn a_limit_keeps_its_inputs_error_and_chooses_its_values_by_estimate() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[("job", DataType::Utf8)], vec![]))
        .unwrap();
    let state = memo
        .find_or_add_group(Operator::ASAP(ASAPOp::SummaryAgg {
            child: g1,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::by(vec![2]),
            filter: None,
        }))
        .unwrap();
    let readout = asap_types::test_support::memo_builders::group(
        &mut memo,
        readout(SketchStatistic::Quantile { q: 0.9 }, state),
    );
    let limit = Operator::NonASAP(NonASAPOp::Limit {
        n: Some(Slot::Value(2)),
        offset: 0,
        partition_by: Default::default(),
        child: readout,
    });
    for metric in AccuracyMetric::ALL {
        assert_eq!(
            error_contract(&memo, &limit, metric).map(|contract| contract.error_factor_per_input),
            Some(vec![1.0]),
            "{metric:?}"
        );
    }
    let limit = asap_types::test_support::memo_builders::group(&mut memo, limit);
    let order = memo.topological_order().unwrap();
    let chosen = crate::estimate_dependence::values_chosen_by_estimate(&memo, &order);
    assert!(chosen[limit.0 as usize]);
    assert!(!chosen[readout.0 as usize]);
}

/// A semi- or anti-join with a free variable relation on a key copied from a source
/// keeps or drops whole rows, as a key filter does: a key selection of the
/// KLL states of `latency` by `job` with `$J` (`job = J.job`) has β = 1 in
/// every metric, so a query under a relative target may read the states
/// it selects approximately. A join comparing the computed state with the
/// free variable (`state > J.t`) has no contract.
#[test]
fn a_key_selection_with_a_free_variable_has_a_unit_contract() {
    use asap_types::ir::operator::arguments::JoinKind;
    use asap_types::ir::schema::{Field, Schema};
    use asap_types::ir::{FreeVariableId, ScalarExpr};
    use asap_types::workload::{FreeVariable, FreeVariableDomain, FreeVariableSource};
    let job_schema = Schema::new(vec![Field::plain("job", DataType::Utf8, false)]);
    let free_variable = FreeVariable {
        id: FreeVariableId::new("i.J"),
        domain: FreeVariableDomain::Relation {
            schema: job_schema.clone(),
            max_rows: 3,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: FreeVariableSource::Upstream {
            query_index: 0,
            output_positions: vec![0],
        },
    };
    let mut memo = Memo::with_free_variables(&DataWorkload::default(), &[free_variable]);
    let g1 = memo
        .find_or_add_group(scan("latency", &[("job", DataType::Utf8)], vec![]))
        .unwrap();
    let state = memo
        .find_or_add_group(Operator::ASAP(ASAPOp::SummaryAgg {
            child: g1,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(asap_types::ir::scalar::ColumnRef::SampleValue),
            reduction: Reduction::by(vec![2]),
            filter: None,
        }))
        .unwrap();
    let relation = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::FreeVariableRelation {
            id: FreeVariableId::new("i.J"),
            schema: job_schema,
        }))
        .unwrap();
    let width = memo.groups()[state.0 as usize]
        .group_properties
        .schema
        .fields
        .len();
    let join = |kind, left_column| {
        Operator::NonASAP(NonASAPOp::Join {
            kind,
            pred: Predicate(ScalarExpr::Compare {
                left: Box::new(ScalarExpr::Column(left_column)),
                op: CompareOpKind::Eq,
                right: Box::new(ScalarExpr::Column(width)),
                semantics: ExprSemantics::Sql,
            }),
            left: state,
            right: relation,
        })
    };
    for metric in AccuracyMetric::ALL {
        for kind in [JoinKind::Semi, JoinKind::Anti] {
            assert_eq!(
                error_contract(&memo, &join(kind.clone(), 0), metric)
                    .map(|contract| contract.error_factor_per_input),
                Some(vec![1.0, 1.0]),
                "{kind:?} on job, {metric:?}"
            );
        }
        assert_eq!(
            error_contract(&memo, &join(JoinKind::Semi, width - 1), metric),
            None,
            "on the state, {metric:?}"
        );
    }
}
