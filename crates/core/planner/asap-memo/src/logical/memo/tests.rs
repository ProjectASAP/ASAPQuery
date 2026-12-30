//! The `Memo` operations other than the equality they rely on: storing
//! candidates ([`Memo::add_candidate`]), parents and queries, requirements,
//! and output schemas of pending expressions, on the concepts doc's KLL
//! example (section 1: G1 the latency scan, G2 its KLL state).

use super::*;
use crate::logical::group::MemoGroupAsInput;
use crate::test_support::memo_builders::{query, try_candidate};
use crate::test_support::memo_fixtures::{readout, scan, state, state_grouped_by};
use crate::LogicalPropertiesError;
use asap_types::ir::operator::arguments::Reduction;
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::NonASAPOp;
use asap_types::ir::Slot;
use asap_types::summary_type::{SketchAlgorithm, SketchParams, SketchStatistic};

/// `Project(input)` keeping its first column.
fn project_first_column(input: MemoGroupId) -> Operator<MemoGroupId> {
    Operator::NonASAP(NonASAPOp::Project {
        cols: vec![asap_types::ir::ProjectItem {
            alias: None,
            expr: asap_types::ir::ScalarExpr::Column(0),
        }],
        child: input,
    })
}

/// KLL `k`.
pub(super) fn kll_k(k: u32) -> Option<SketchParams> {
    Some(SketchParams::Kll { k })
}

/// A new group is a parent of each of its input groups, listed once.
#[test]
fn find_or_add_group_lists_the_new_group_among_its_inputs_parents() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let g2 = memo
        .find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1))
        .unwrap();
    memo.find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1))
        .unwrap();
    assert_eq!(memo.groups()[g1.0 as usize].parent_groups(), &[g2]);
    assert!(memo.groups()[g2.0 as usize].parent_groups().is_empty());
}

/// A new candidate makes its group a parent of each group it reads, and
/// the group's queries reach those groups and every group below them.
#[test]
fn add_candidate_maintains_parents_and_queries() {
    // Query 0 is G3 = SummaryEstimate[q=0.95](G2) over G2 = KLL(G1).
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let g2 = memo
        .find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1))
        .unwrap();
    let g3 = memo
        .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.95 }, g2))
        .unwrap();
    assert_eq!(query(&mut memo, g3, None), 0);
    // A rule adds a state group G5 over another scan G4: no query
    // reaches them yet.
    let g4 = memo
        .find_or_add_group(scan("latency_copy", &[], vec![]))
        .unwrap();
    let g5 = memo
        .find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::KLL), g4))
        .unwrap();
    assert!(memo.groups()[g5.0 as usize].reached_by_queries().is_empty());
    // G3 gains a candidate reading G5: G5 and G4 now serve query 0.
    try_candidate(
        &mut memo,
        g3,
        readout(SketchStatistic::Quantile { q: 0.95 }, g5),
        None,
    )
    .unwrap();
    assert_eq!(memo.groups()[g5.0 as usize].parent_groups(), &[g3]);
    assert_eq!(memo.groups()[g4.0 as usize].parent_groups(), &[g5]);
    assert_eq!(memo.groups()[g5.0 as usize].reached_by_queries(), &[0]);
    assert_eq!(memo.groups()[g4.0 as usize].reached_by_queries(), &[0]);
    // Query 1 is G6 = Project(G3): it reaches G3 and everything below
    // it, through expressions and candidates, in ascending order.
    let g6 = memo.find_or_add_group(project_first_column(g3)).unwrap();
    assert_eq!(query(&mut memo, g6, None), 1);
    for group in [g1, g2, g3, g4, g5] {
        assert_eq!(
            memo.groups()[group.0 as usize].reached_by_queries(),
            &[0, 1],
            "group {group:?}"
        );
    }
    assert_eq!(memo.groups()[g3.0 as usize].parent_groups(), &[g6]);
}

/// A candidate that computes another result than its group's (a
/// readout offered for a state group) is rejected and changes nothing.
#[test]
fn add_candidate_rejects_a_candidate_whose_output_differs_from_its_group() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let g2 = memo
        .find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1))
        .unwrap();
    let before = format!("{memo:?}");
    assert!(matches!(
        try_candidate(&mut memo, g2, readout(SketchStatistic::Quantile { q: 0.5 }, g2), None),
        Err(CandidateError::OutputDiffersFromGroup { group }) if group == g2
    ));
    assert_eq!(
        format!("{memo:?}"),
        before,
        "a rejected candidate changes nothing"
    );
}

/// A candidate whose expression fails input validation (a readout of
/// raw rows instead of summary state) is rejected and changes nothing.
#[test]
fn add_candidate_rejects_a_candidate_whose_inputs_fail_validation() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let g2 = memo
        .find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1))
        .unwrap();
    let g3 = memo
        .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.95 }, g2))
        .unwrap();
    let over_raw_rows =
        readout(SketchStatistic::Quantile { q: 0.95 }, g1).map_children(|&group_id| {
            MemoGroupAsInput {
                memo: &memo,
                group_id,
            }
        });
    assert!(
        over_raw_rows.output_schema().is_ok(),
        "fixture: the schema derives; only input validation rejects it"
    );
    let before = format!("{memo:?}");
    assert!(matches!(
        try_candidate(
            &mut memo,
            g3,
            readout(SketchStatistic::Quantile { q: 0.95 }, g1),
            None
        ),
        Err(CandidateError::NotValidOverInputGroups(_))
    ));
    assert_eq!(
        format!("{memo:?}"),
        before,
        "a rejected candidate changes nothing"
    );
}

/// An expression with no output schema (a group-by column out of range)
/// is an error, and no group is added.
#[test]
fn find_or_add_group_returns_an_error_for_an_expression_with_no_schema() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let out_of_range = Operator::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::by(vec![9])),
        measures: vec![Slot::Value(
            asap_types::ir::operator::agg_intent::AggIntent::Sum { col: Some(1) },
        )],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: g1,
    });
    assert!(memo.find_or_add_group(out_of_range).is_err());
    assert_eq!(memo.groups().len(), 1);
    assert!(memo.groups()[g1.0 as usize].parent_groups().is_empty());
}

/// A KLL state over the latency scan and its p99 readout, both pending: the
/// readout's schema is the one its group gets once both are added, and
/// nothing is added while deriving it.
#[test]
fn output_schema_of_a_pending_expression_is_its_groups_schema() {
    let mut memo = Memo::new(&DataWorkload::default());
    let latency = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let state_expression = state(FieldDataType::Sketch(SketchAlgorithm::KLL), latency);
    let pending_state = MemoGroupId(memo.groups().len() as u32);
    let readout_expression = readout(SketchStatistic::Quantile { q: 0.99 }, pending_state);
    let before = format!("{memo:?}");
    let state_schema = memo
        .output_schema_of_pending_expression(&[], &state_expression)
        .unwrap();
    let readout_schema = memo
        .output_schema_of_pending_expression(
            &[(state_expression.clone(), state_schema.clone())],
            &readout_expression,
        )
        .unwrap();
    assert_eq!(format!("{memo:?}"), before);
    let state_group = memo.find_or_add_group(state_expression).unwrap();
    let readout_group = memo
        .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.99 }, state_group))
        .unwrap();
    let schema_of = |group: MemoGroupId| &memo.groups()[group.0 as usize].group_properties.schema;
    assert_eq!(schema_of(state_group), &state_schema);
    assert_eq!(schema_of(readout_group), &readout_schema);
}

/// A pending expression whose schema does not derive (a readout of a scan,
/// not of a summary state) is an error, as `find_or_add_group` gives it.
#[test]
fn output_schema_of_a_pending_expression_rejects_what_find_or_add_group_rejects() {
    let mut memo = Memo::new(&DataWorkload::default());
    let latency = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let bad = readout(SketchStatistic::Quantile { q: 0.99 }, latency);
    assert!(memo.output_schema_of_pending_expression(&[], &bad).is_err());
    assert!(memo.find_or_add_group(bad).is_err());
}

/// One readout's required accuracy.
fn required(max_error: f64) -> Vec<LogicalRequirements> {
    vec![LogicalRequirements {
        required_accuracy: Some(crate::RequiredAccuracy {
            metric: asap_types::accuracy::AccuracyMetric::Rank,
            max_error,
            failure_probability: 1.0,
        }),
    }]
}

/// `Memo::set_candidate_input_requirements`
/// replaces $r^{\log}$ of the one candidate it names; two readouts of one
/// state with different required accuracy are two candidates.
#[test]
fn set_candidate_input_requirements_replaces_only_the_named_candidate() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let g2 = memo
        .find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1))
        .unwrap();
    let p90 = || readout(SketchStatistic::Quantile { q: 0.9 }, g2);
    let g3 = memo.find_or_add_group(p90()).unwrap();
    let first = try_candidate(&mut memo, g3, p90(), None).unwrap();
    memo.set_candidate_input_requirements(first, required(0.01));
    let second = try_candidate(&mut memo, g3, p90(), None).unwrap();
    assert_ne!(first, second, "an unset copy is a new candidate");
    memo.set_candidate_input_requirements(second, required(0.02));
    let requirements: Vec<_> = memo.groups()[g3.0 as usize]
        .candidates
        .iter()
        .map(|c| c.input_requirements.clone())
        .collect();
    assert_eq!(requirements, vec![required(0.01), required(0.02)]);
}

/// A merge of KLL states carries the θ of the
/// states it reads. Without one it is rejected; `merge[k=547]` reads only
/// the k = 547 build of its input group.
#[test]
fn a_merge_carries_the_parameters_of_the_states_it_reads() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let kll_state = || state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1);
    let g2 = memo.find_or_add_group(kll_state()).unwrap();
    for k in [269, 547] {
        try_candidate(&mut memo, g2, kll_state(), kll_k(k)).unwrap();
    }
    let merge = Operator::ASAP(asap_types::ir::ASAPOp::SummaryMerge {
        children: vec![g2],
        group_by: None,
    });
    let g3 = memo.find_or_add_group(merge.clone()).unwrap();
    assert!(matches!(
        try_candidate(&mut memo, g3, merge.clone(), None),
        Err(CandidateError::LogicalProperties(
            LogicalPropertiesError::SketchBuildWithoutParameters
        ))
    ));
    let merged = try_candidate(&mut memo, g3, merge, kll_k(547)).unwrap();
    assert_eq!(
        memo.producers(merged, 0),
        vec![CandidateForMemoGroupId {
            group: g2,
            index_in_group: 1
        }]
    );
}

/// One requirement per input group, or a panic.
#[test]
#[should_panic(expected = "one input requirement per input group")]
fn set_candidate_input_requirements_panics_on_a_length_mismatch() {
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let kll_state = || state(FieldDataType::Sketch(SketchAlgorithm::KLL), g1);
    let g2 = memo.find_or_add_group(kll_state()).unwrap();
    let build = try_candidate(&mut memo, g2, kll_state(), kll_k(269)).unwrap();
    memo.set_candidate_input_requirements(build, Vec::new());
}

/// `add_candidate` checks θ against the group's output, for every operator
/// kind: a sketch state's candidates (a build, a chain, a merge) need θ of
/// its algorithm from its list; any other candidate (an exact build, a
/// readout) has none. No Hydra θ is listed yet, so no Hydra build is valid.
#[test]
fn add_candidate_checks_parameters_against_the_groups_output() {
    use asap_types::ir::operator::arguments::Reduction;
    use asap_types::ir::scalar::expr_ir::ColumnRef;
    use asap_types::ir::ASAPOp;
    use asap_types::summary_type::{ExactKind, HydraParams, SummaryUpdate};
    use LogicalPropertiesError as Invalid;
    let mut memo = Memo::new(&DataWorkload::default());
    let g1 = memo
        .find_or_add_group(scan("latency", &[], vec![]))
        .unwrap();
    let kll = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let kll_state = memo.find_or_add_group(state(kll.clone(), g1)).unwrap();
    let kll_chain = Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: g1,
        summary_type: kll.clone(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
        tumbling_window_width_ms: 5_000,
    });
    let merge = Operator::ASAP(ASAPOp::SummaryMerge {
        children: vec![kll_state],
        group_by: None,
    });
    // k = 270 is KLL's structure but not in its list.
    let parameters = [
        None,
        kll_k(269),
        Some(SketchParams::Cms {
            width: 272,
            depth: 5,
        }),
        Some(SketchParams::Hydra(HydraParams::HydraCms {
            width: 272,
            depth: 5,
            shared_rows: 3,
            shared_columns: 1_024,
        })),
        kll_k(270),
    ];
    let no_parameters = Err(Invalid::ParametersOnExactOperator);
    let needs_parameters = Err(Invalid::SketchBuildWithoutParameters);
    let not_in_list = Err(Invalid::ParametersNotInList);
    let exact = [
        Ok(()),
        no_parameters,
        no_parameters,
        no_parameters,
        no_parameters,
    ];
    // Another algorithm's parameters are not in KLL's list either.
    let kll_state_output = [
        needs_parameters,
        Ok(()),
        not_in_list,
        not_in_list,
        not_in_list,
    ];
    // Per operator: the result for each of `parameters`.
    let table = [
        (state(kll, g1), kll_state_output),
        (
            state(
                FieldDataType::Sketch(SketchAlgorithm::HydraCountMinSketch),
                g1,
            ),
            [
                needs_parameters,
                not_in_list,
                not_in_list,
                not_in_list,
                not_in_list,
            ],
        ),
        (state(FieldDataType::exact(ExactKind::Sum), g1), exact),
        (kll_chain, kll_state_output),
        (
            readout(SketchStatistic::Quantile { q: 0.5 }, kll_state),
            exact,
        ),
        (merge, kll_state_output),
    ];
    for (operator, by_parameters) in table {
        let group = memo.find_or_add_group(operator.clone()).unwrap();
        for (parameters, expected) in parameters.iter().zip(by_parameters) {
            let added = try_candidate(&mut memo, group, operator.clone(), parameters.clone());
            let added = match added {
                Ok(_) => Ok(()),
                Err(CandidateError::LogicalProperties(error)) => Err(error),
                Err(error) => panic!("{error}"),
            };
            assert_eq!(added, expected, "{:?} {parameters:?}", operator.kind_name());
        }
    }
}

/// A readout returns at most the series scanned below it, the declared
/// distinct values of its state's keys, and one value without keys: over
/// `latency` with 1000 series and 20 declared jobs, a per-series KLL
/// readout returns at most 1000 values, one by `job` 20, one with no key 1.
#[test]
fn max_values_per_evaluation_bounds_a_readout_by_its_states_keys() {
    let data = asap_types::workload::DataWorkload {
        sources: [(
            "latency".to_string(),
            asap_types::workload::SourceFacts {
                series_count: Some(1000),
                distinct_values_per_label: [("job".to_string(), 20)].into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    let mut memo = Memo::new(&data);
    let input = memo
        .find_or_add_group(scan(
            "latency",
            &[("job", asap_types::ir::schema::DataType::Utf8)],
            vec![],
        ))
        .unwrap();
    let job = memo.groups()[input.0 as usize]
        .group_properties
        .schema
        .fields
        .iter()
        .position(|field| field.name == "job")
        .expect("the scan lists job");
    for (reduction, values) in [
        (Reduction::PerEntity, 1000),
        (Reduction::by(vec![job]), 20),
        (Reduction::by(vec![]), 1),
    ] {
        let state = memo
            .find_or_add_group(state_grouped_by(
                FieldDataType::Sketch(SketchAlgorithm::KLL),
                reduction,
                input,
            ))
            .unwrap();
        let quantile = memo
            .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.9 }, state))
            .unwrap();
        assert_eq!(memo.max_values_per_evaluation(quantile), Some(values));
    }
}

/// A top-k readout estimates every distinct item of each state it ranks:
/// over `latency` with 1000 series, 20 jobs and at most 30 distinct items
/// per evaluation declared, a heap per job estimates at most 20 × 30 =
/// 600 items (fewer than the 1000 series its rows come from), and one
/// heap over everything 30. Without the distinct bound, the series bound
/// it: 1000. A quantile estimates its values, one per state.
#[test]
fn max_estimates_per_evaluation_counts_every_item_a_top_k_ranks() {
    for (max_distinct, reduction_is_by_job, estimates) in [
        (Some(30), true, 600),
        (Some(30), false, 30),
        (None, true, 1000),
    ] {
        let data = asap_types::workload::DataWorkload {
            sources: [(
                "latency".to_string(),
                asap_types::workload::SourceFacts {
                    series_count: Some(1000),
                    distinct_values_per_label: [("job".to_string(), 20)].into(),
                    max_distinct_per_evaluation: max_distinct,
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        let mut memo = Memo::new(&data);
        let input = memo
            .find_or_add_group(scan(
                "latency",
                &[("job", asap_types::ir::schema::DataType::Utf8)],
                vec![],
            ))
            .unwrap();
        let job = memo.groups()[input.0 as usize]
            .group_properties
            .schema
            .fields
            .iter()
            .position(|field| field.name == "job")
            .expect("the scan lists job");
        let reduction = if reduction_is_by_job {
            Reduction::by(vec![job])
        } else {
            Reduction::by(vec![])
        };
        let state_of = |memo: &mut Memo, algorithm| {
            memo.find_or_add_group(state_grouped_by(
                FieldDataType::Sketch(algorithm),
                reduction.clone(),
                input,
            ))
            .unwrap()
        };
        let heap = state_of(&mut memo, SketchAlgorithm::CountMinSketchWithHeap);
        let top_k = memo
            .find_or_add_group(readout(SketchStatistic::TopK { k: 5 }, heap))
            .unwrap();
        assert_eq!(
            memo.max_estimates_per_evaluation(top_k),
            Some(estimates),
            "{max_distinct:?} {reduction_is_by_job}"
        );
        let kll = state_of(&mut memo, SketchAlgorithm::KLL);
        let quantile = memo
            .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.9 }, kll))
            .unwrap();
        assert_eq!(
            memo.max_estimates_per_evaluation(quantile),
            memo.max_values_per_evaluation(quantile)
        );
    }
}

/// A distinct count over `events`, bounded at 9,636 distinct items per
/// evaluation, counts at most 9,636 in every group above the scan; a join
/// of two bounded sources counts at most their sum; a source without a
/// bound bounds nothing.
#[test]
fn max_distinct_per_evaluation_sums_the_scanned_sources_bounds() {
    let bounded = |bound: Option<u64>| asap_types::workload::SourceFacts {
        max_distinct_per_evaluation: bound,
        ..Default::default()
    };
    let data = asap_types::workload::DataWorkload {
        sources: [
            ("events".to_string(), bounded(Some(9_636))),
            ("clicks".to_string(), bounded(Some(364))),
            ("logs".to_string(), bounded(None)),
        ]
        .into(),
        ..Default::default()
    };
    let mut memo = Memo::new(&data);
    let mut scan_of = |source: &str| memo.find_or_add_group(scan(source, &[], vec![])).unwrap();
    let (events, clicks, logs) = (scan_of("events"), scan_of("clicks"), scan_of("logs"));
    let state = memo
        .find_or_add_group(state(FieldDataType::Sketch(SketchAlgorithm::HLL), events))
        .unwrap();
    assert_eq!(memo.max_distinct_per_evaluation(events), Some(9_636));
    assert_eq!(memo.max_distinct_per_evaluation(state), Some(9_636));
    assert_eq!(memo.max_distinct_per_evaluation(logs), None);
    let both = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Concat {
            children: vec![events, clicks],
        }))
        .unwrap();
    assert_eq!(memo.max_distinct_per_evaluation(both), Some(10_000));
}

/// A distinct count's per-group bound comes from the label its groups are
/// keyed by: over `flows` declaring at most 7,200 distinct items per
/// `host`, a state by `host` (or by `host` and `dst`) counts at most 7,200
/// per state; by `dst` alone, over everything, or over a self-join of
/// `flows` (whose paired rows the bound says nothing about), no bound.
#[test]
fn max_distinct_per_evaluation_reads_the_grouping_keys_bound() {
    use asap_types::ir::schema::DataType;
    let data = asap_types::workload::DataWorkload {
        sources: [(
            "flows".to_string(),
            asap_types::workload::SourceFacts {
                max_distinct_per_group_per_evaluation: [("host".to_string(), 7_200)].into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    let mut memo = Memo::new(&data);
    // `flows(ts, value, host, dst)`, a SQL table (which a join reads).
    let field = |name: &str, dtype| asap_types::ir::schema::Field::plain(name, dtype, false);
    let flows = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: "flows".into(),
            },
            predicates: vec![],
            schema: asap_types::ir::schema::Schema::with_time_index(
                vec![
                    field("ts", DataType::Timestamp),
                    field("value", DataType::Float64),
                    field("host", DataType::Utf8),
                    field("dst", DataType::Utf8),
                ],
                0,
                vec![],
            ),
        }))
        .unwrap();
    let position = |memo: &Memo, group: MemoGroupId, name: &str| {
        memo.groups()[group.0 as usize]
            .group_properties
            .schema
            .fields
            .iter()
            .position(|field| field.name == name)
            .unwrap()
    };
    let (host, dst) = (
        position(&memo, flows, "host"),
        position(&memo, flows, "dst"),
    );
    let hll = FieldDataType::Sketch(SketchAlgorithm::HLL);
    let bound_by = |memo: &mut Memo, keys: Vec<usize>, input: MemoGroupId| {
        let state = memo
            .find_or_add_group(state_grouped_by(hll.clone(), Reduction::by(keys), input))
            .unwrap();
        memo.max_distinct_per_evaluation(state)
    };
    assert_eq!(bound_by(&mut memo, vec![host], flows), Some(7_200));
    assert_eq!(bound_by(&mut memo, vec![host, dst], flows), Some(7_200));
    assert_eq!(bound_by(&mut memo, vec![dst], flows), None);
    assert_eq!(bound_by(&mut memo, vec![], flows), None);
    // A self-join pairs each host's rows with every row: grouped by the
    // left side's `host`, a state counts the right side's `dst` values too.
    let self_join = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Join {
            kind: asap_types::ir::operator::arguments::JoinKind::Cross,
            pred: asap_types::ir::Predicate(asap_types::ir::ScalarExpr::Literal(
                asap_types::ir::scalar::ScalarValue::Boolean(true),
            )),
            left: flows,
            right: flows,
        }))
        .unwrap();
    assert_eq!(bound_by(&mut memo, vec![host], self_join), None);
}

/// A readout of a state grouped by a computed key or a time has no bound
/// from the facts: over `latency` with 1000 series and 20 declared jobs,
/// grouped by `date_trunc('minute', ts)` it returns one value per minute
/// bucket of the range it reads, however many series there are; by `job`
/// and the bucket, up to 20 per bucket; by the time `ts` itself, one per
/// timestamp. Grouped by `job` through the same projection, still 20.
#[test]
fn max_values_per_evaluation_is_unbounded_for_a_computed_or_time_key() {
    use asap_types::ir::scalar::ScalarValue;
    use asap_types::ir::{ProjectItem, ScalarExpr};
    let data = asap_types::workload::DataWorkload {
        sources: [(
            "latency".to_string(),
            asap_types::workload::SourceFacts {
                series_count: Some(1000),
                distinct_values_per_label: [("job".to_string(), 20)].into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    let mut memo = Memo::new(&data);
    let input = memo
        .find_or_add_group(scan(
            "latency",
            &[("job", asap_types::ir::schema::DataType::Utf8)],
            vec![],
        ))
        .unwrap();
    // `[ts, value, job, date_trunc('minute', ts)]`.
    let column = |index| ProjectItem {
        alias: None,
        expr: ScalarExpr::Column(index),
    };
    let bucketed = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Project {
            cols: vec![
                column(0),
                column(1),
                column(2),
                ProjectItem {
                    alias: Some("minute".into()),
                    expr: ScalarExpr::FunctionCall {
                        name: "date_trunc".into(),
                        args: vec![
                            ScalarExpr::Literal(ScalarValue::Utf8("minute".into())),
                            ScalarExpr::Column(0),
                        ],
                    },
                },
            ],
            child: input,
        }))
        .unwrap();
    for (keys, values) in [
        (vec![3], None),
        (vec![2, 3], None),
        (vec![0], None),
        (vec![2], Some(20)),
    ] {
        let state = memo
            .find_or_add_group(state_grouped_by(
                FieldDataType::Sketch(SketchAlgorithm::KLL),
                Reduction::by(keys.clone()),
                bucketed,
            ))
            .unwrap();
        let quantile = memo
            .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.9 }, state))
            .unwrap();
        assert_eq!(
            memo.max_values_per_evaluation(quantile),
            values,
            "by {keys:?}"
        );
    }
}

/// Keys copied from two scans of one source bound the values by the
/// product of each scan's combinations, not by the source's alone: over
/// the table `flows` with 20 declared `src` values, a self-join's readout
/// grouped by both sides' `src` returns up to 20 × 20 = 400 values, and
/// one grouped by the left side's `src` alone up to 20.
#[test]
fn max_values_per_evaluation_multiplies_the_keys_of_different_scans() {
    use asap_types::ir::operator::arguments::{JoinKind, Source};
    use asap_types::ir::scalar::ScalarValue;
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::ir::{Predicate, ScalarExpr};
    let data = asap_types::workload::DataWorkload {
        sources: [(
            "flows".to_string(),
            asap_types::workload::SourceFacts {
                series_count: Some(1000),
                distinct_values_per_label: [("src".to_string(), 20)].into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    let mut memo = Memo::new(&data);
    // `flows(ts, bytes, src)`.
    let flows = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: "flows".into(),
            },
            predicates: vec![],
            schema: Schema::with_time_index(
                vec![
                    Field::plain("ts", DataType::Timestamp, false),
                    Field::plain("value", DataType::Float64, false),
                    Field::plain("src", DataType::Utf8, false),
                ],
                0,
                vec![],
            ),
        }))
        .unwrap();
    // `[ts, value, src, ts, value, src]`.
    let joined = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Join {
            kind: JoinKind::Cross,
            pred: Predicate(ScalarExpr::Literal(ScalarValue::Boolean(true))),
            left: flows,
            right: flows,
        }))
        .unwrap();
    for (keys, values) in [(vec![2, 5], 400), (vec![2], 20)] {
        let state = memo
            .find_or_add_group(state_grouped_by(
                FieldDataType::Sketch(SketchAlgorithm::KLL),
                Reduction::by(keys.clone()),
                joined,
            ))
            .unwrap();
        let quantile = memo
            .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.9 }, state))
            .unwrap();
        assert_eq!(
            memo.max_values_per_evaluation(quantile),
            Some(values),
            "by {keys:?}"
        );
    }
}

/// The one-column relation of `job`s.
fn job_schema() -> asap_types::ir::schema::Schema {
    use asap_types::ir::schema::{DataType, Field, Schema};
    Schema::new(vec![Field::plain("job", DataType::Utf8, false)])
}

/// A memo declaring 20 `job`s on `latency` and free variable `i.J`, a relation of
/// at most 3 jobs, with `input` and the free variable relation added; gives the memo
/// and the two groups.
fn memo_with_job_free_variable(input: Operator<MemoGroupId>) -> (Memo, MemoGroupId, MemoGroupId) {
    use asap_types::ir::FreeVariableId;
    use asap_types::workload::{FreeVariable, FreeVariableDomain, FreeVariableSource};
    let data = DataWorkload {
        sources: [(
            "latency".to_string(),
            asap_types::workload::SourceFacts {
                series_count: Some(1000),
                distinct_values_per_label: [("job".to_string(), 20)].into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    let free_variable = FreeVariable {
        id: FreeVariableId::new("i.J"),
        domain: FreeVariableDomain::Relation {
            schema: job_schema(),
            max_rows: 3,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: FreeVariableSource::Upstream {
            query_index: 0,
            output_positions: vec![0],
        },
    };
    let mut memo = Memo::with_free_variables(&data, std::slice::from_ref(&free_variable));
    let input = memo.find_or_add_group(input).unwrap();
    let relation = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::FreeVariableRelation {
            id: free_variable.id,
            schema: job_schema(),
        }))
        .unwrap();
    (memo, input, relation)
}

/// `left` `kind`-joined with `right` on `job` (column 2 of `latency`)
/// `op` `right`'s first column.
fn join_on_job(
    memo: &mut Memo,
    kind: asap_types::ir::operator::arguments::JoinKind,
    op: asap_types::ir::scalar::expr_ir::CompareOpKind,
    left: MemoGroupId,
    right: MemoGroupId,
) -> MemoGroupId {
    use asap_types::ir::{ExprSemantics, Predicate, ScalarExpr};
    let width = memo.groups()[left.0 as usize]
        .group_properties
        .schema
        .fields
        .len();
    memo.find_or_add_group(Operator::NonASAP(NonASAPOp::Join {
        kind,
        pred: Predicate(ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(2)),
            op,
            right: Box::new(ScalarExpr::Column(width)),
            semantics: ExprSemantics::Sql,
        }),
        left,
        right,
    }))
    .unwrap()
}

/// The most values the 0.9-quantile of a KLL per `job` over `input` reads
/// per evaluation.
fn max_values_of_a_quantile_per_job(memo: &mut Memo, input: MemoGroupId) -> Option<u64> {
    let state = memo
        .find_or_add_group(state_grouped_by(
            FieldDataType::Sketch(SketchAlgorithm::KLL),
            Reduction::by(vec![2]),
            input,
        ))
        .unwrap();
    let quantile = memo
        .find_or_add_group(readout(SketchStatistic::Quantile { q: 0.9 }, state))
        .unwrap();
    memo.max_values_per_evaluation(quantile)
}

/// A semi-join with a free variable relation on `job = $J` keeps at most the free variable's
/// rows of `job`'s values: a KLL per job above `Semi(latency, $J)` with
/// `$J` of at most 3 rows reads at most 3 values (a query's δ splits over
/// 3, not 20); an anti-join, or a comparison other than equality, keeps
/// the 20.
#[test]
fn max_values_per_evaluation_bounds_a_key_selected_by_a_free_variable() {
    use asap_types::ir::operator::arguments::JoinKind;
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::schema::DataType;
    let (mut memo, input, relation) =
        memo_with_job_free_variable(scan("latency", &[("job", DataType::Utf8)], vec![]));
    for (kind, op, values) in [
        (JoinKind::Semi, CompareOpKind::Eq, 3),
        (JoinKind::Anti, CompareOpKind::Eq, 20),
        (JoinKind::Semi, CompareOpKind::Gt, 20),
    ] {
        let selected = join_on_job(&mut memo, kind.clone(), op.clone(), input, relation);
        assert_eq!(
            max_values_of_a_quantile_per_job(&mut memo, selected),
            Some(values),
            "{kind:?} {op:?}"
        );
    }
}

/// A free variable's key restriction holds through a semi-join that is not a free variable
/// join (a SQL `job IN (SELECT job FROM jobs)` subquery) above it: it keeps
/// some of its left input's rows, so a KLL per job over
/// `Semi(Semi(latency, $J), jobs)` still reads at most `$J`'s 3 values.
#[test]
fn a_free_variable_restriction_holds_through_a_subquery_semi_join_above_it() {
    use asap_types::ir::operator::arguments::{JoinKind, Source};
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::schema::DataType;
    // The table `latency`: a SQL subquery joins relations.
    let Operator::NonASAP(NonASAPOp::Scan { schema, .. }) =
        scan("latency", &[("job", DataType::Utf8)], vec![])
    else {
        unreachable!("a scan")
    };
    let (mut memo, input, relation) =
        memo_with_job_free_variable(Operator::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: "latency".into(),
            },
            predicates: vec![],
            schema,
        }));
    // The subquery's rows: a relation of jobs.
    let jobs = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Values {
            rows: vec![],
            schema: job_schema(),
        }))
        .unwrap();
    let selected = join_on_job(
        &mut memo,
        JoinKind::Semi,
        CompareOpKind::Eq,
        input,
        relation,
    );
    let in_subquery = join_on_job(&mut memo, JoinKind::Semi, CompareOpKind::Eq, selected, jobs);
    assert_eq!(
        max_values_of_a_quantile_per_job(&mut memo, in_subquery),
        Some(3)
    );
}
