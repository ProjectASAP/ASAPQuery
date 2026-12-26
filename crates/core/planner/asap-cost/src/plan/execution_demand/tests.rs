use super::*;
use asap_types::ir::operator::AtModifier;
use asap_types::ir::NonASAPOp;
use asap_types::ir::Slot;
use asap_types::workload::{DemandEstimate, Rate, RepetitionInterval, TimestampMs};

fn fixed(interval: u32, phase: u64) -> QueryRecurrence {
    QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
        interval: RepetitionInterval(interval),
        evaluation_phase: TimestampMs(phase),
        requested_fraction: None,
        exclusive_choice: None,
        alternative_index: None,
    })
}

fn close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
}

// Equal phases share evaluations; separate phases add.
#[test]
fn chosen_readers_preserve_phase_accounting() {
    let queries = [
        fixed(20_000, 5_000),
        fixed(20_000, 25_000),
        fixed(20_000, 0),
    ];
    close(
        evaluation_rate(queries[..2].iter().map(|r| (r, None)), 3600.0).unwrap(),
        1.0 / 20.0,
    );
    close(
        evaluation_rate(queries.iter().map(|r| (r, None)), 3600.0).unwrap(),
        2.0 / 20.0,
    );
    // No global subset cache: each caller's selected queries determine the rate.
    close(evaluation_rate(std::iter::empty(), 3600.0).unwrap(), 0.0);
}

// Range offsets union within one cadence; retained state instead uses requests.
#[test]
fn range_offsets_and_request_rates_stay_distinct() {
    let recurrence = fixed(60_000, 0);
    let ranges = [
        Some(RangeEvaluation {
            step_ms: 60_000,
            span_ms: 3_600_000,
        }),
        Some(RangeEvaluation {
            step_ms: 30_000,
            span_ms: 600_000,
        }),
        None,
    ];
    close(
        evaluation_rate(ranges.iter().map(|r| (&recurrence, *r)), 3600.0).unwrap(),
        71.0 / 60.0,
    );
    close(
        evaluation_rate(ranges.iter().map(|_| (&recurrence, None)), 3600.0).unwrap(),
        1.0 / 60.0,
    );
}

// Different fixed intervals remain additive even if timestamps can coincide.
#[test]
fn different_intervals_preserve_existing_conservative_rate() {
    let queries = [fixed(20_000, 0), fixed(30_000, 0)];
    close(
        evaluation_rate(queries.iter().map(|r| (r, None)), 3600.0).unwrap(),
        1.0 / 20.0 + 1.0 / 30.0,
    );
}

// Estimates add with range multiplicity; scheduled/one-off/unknown use a maximum.
#[test]
fn estimated_and_batched_nonrepeating_demand_keep_their_policy() {
    let estimate = QueryRecurrence::Repeated(RepeatedDemand::EstimatedRate(DemandEstimate {
        expected_rate: Rate(2.0),
        observed_at: None,
        valid_for: None,
    }));
    let scheduled = QueryRecurrence::Repeated(RepeatedDemand::Scheduled(vec![
        TimestampMs(0),
        TimestampMs(10),
    ]));
    let once = QueryRecurrence::OneTime {
        invocations: 4,
        execute_at: None,
    };
    let unknown = QueryRecurrence::Unknown;
    let range = Some(RangeEvaluation {
        step_ms: 1000,
        span_ms: 2000,
    });
    close(
        evaluation_rate(
            [
                (&estimate, range),
                (&estimate, None),
                (&scheduled, range),
                (&once, None),
                (&unknown, None),
            ],
            100.0,
        )
        .unwrap(),
        8.0 + 6.0 / 100.0,
    );
}

#[test]
fn billion_offset_mixed_ranges_are_counted_arithmetically() {
    let recurrence = fixed(1000, 0);
    let rate = evaluation_rate(
        [
            (
                &recurrence,
                Some(RangeEvaluation {
                    span_ms: 1_000_000_000,
                    step_ms: 2,
                }),
            ),
            (
                &recurrence,
                Some(RangeEvaluation {
                    span_ms: 1_000_000_000,
                    step_ms: 3,
                }),
            ),
        ],
        60.0,
    )
    .unwrap();
    assert_eq!(rate, 666_666_668.0);
}

#[test]
fn arithmetic_union_matches_small_explicit_offset_sets() {
    for left_step in 1..=7 {
        for right_step in 1..=7 {
            for left_span in [0, 5, 17, 30] {
                for right_span in [0, 9, 23, 30] {
                    let mut ranges = BTreeMap::new();
                    for (step, span) in [(left_step, left_span), (right_step, right_span), (11, 29)]
                    {
                        let longest = ranges.entry(step).or_insert(0u64);
                        *longest = (*longest).max(span);
                    }
                    let mut oracle = BTreeSet::new();
                    for (&step, &span) in &ranges {
                        oracle.extend((0..=span / step).map(|k| k * step));
                    }
                    assert_eq!(
                        distinct_instants_per_request(&ranges),
                        oracle.len() as f64,
                        "{ranges:?}"
                    );
                }
            }
        }
    }
    let large = 1u64 << 63;
    assert_eq!(
        offset_intersection_count(&[(large - 1, large), (large - 3, large)]),
        1
    );
}

/// One workload entry per recurrence, each with `range_evaluation`.
fn entries(
    recurrence: &[QueryRecurrence],
    range_evaluation: Option<RangeEvaluation>,
) -> Vec<QueryWorkloadEntry> {
    recurrence
        .iter()
        .map(|recurrence| QueryWorkloadEntry {
            query: asap_types::workload::Query("q".into()),
            requirements: Default::default(),
            predictability: Default::default(),
            recurrence: recurrence.clone(),
            range_evaluation,
        })
        .collect()
}

/// A plan node `id` running `payload` with `timing` and `lifetime`.
fn node(
    id: PhysicalASAPNodeId,
    payload: Operator<PhysicalASAPNodeId>,
    timing: ExecutionTiming,
    lifetime: Lifetime,
) -> asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode {
    use asap_types::ir::properties::{DataPrimitive, ExecutionDataState};
    use asap_types::ir::schema::{DataType, Field, FieldDataType, Schema};
    asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode {
        id,
        output_state: ExecutionDataState {
            timing,
            primitive: DataPrimitive::of(&payload, asap_types::ir::OperatorResultKind::RangeVector),
        },
        parameters: matches!(payload, Operator::ASAP(_))
            .then_some(asap_types::summary_type::SketchParams::Kll { k: 200 }),
        payload,
        lifetime,
        output_schema: Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::new("value", FieldDataType::Plain(DataType::Float64), false),
            ],
            0,
            vec![],
        ),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    }
}

fn scan() -> Operator<PhysicalASAPNodeId> {
    use asap_types::ir::operator::Source;
    use asap_types::ir::schema::{DataType, Field, Schema};
    Operator::NonASAP(asap_types::ir::NonASAPOp::Scan {
        source: Source::TimeSeries { metric: "m".into() },
        predicates: vec![],
        schema: Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
            ],
            0,
            vec![],
        ),
    })
}

fn last(seconds: u64, child: PhysicalASAPNodeId) -> Operator<PhysicalASAPNodeId> {
    Operator::NonASAP(asap_types::ir::NonASAPOp::TimeRange {
        range: Slot::Value(std::time::Duration::from_secs(seconds)),
        kind: asap_types::ir::TimeRangeKind::Range,
        child,
    })
}

/// `m[5m]` read by three queries: two every 10 s at phase 0, one every
/// 30 s. The two on the 10 s grid are one execution context, which
/// computes the not-materialized range and scan once for both: two
/// contexts, 1/10 + 1/30 per second.
#[test]
fn a_not_materialized_node_is_computed_once_per_evaluation_grid() {
    let query_time = ExecutionTiming::QueryTime;
    let dag = PhysicalASAPDAG::new(
        vec![
            node(0, scan(), query_time, Lifetime::None),
            node(1, last(300, 0), query_time, Lifetime::None),
        ],
        vec![1, 1, 1],
        vec![],
    )
    .unwrap();
    let recurrence = [fixed(10_000, 0), fixed(10_000, 0), fixed(30_000, 0)];
    let rates = computations(&dag, &entries(&recurrence, None), None, 3600.0, 86_400.0).unwrap();
    for id in [0, 1] {
        assert_eq!(rates[&id].0, 2);
        close(rates[&id].1, 1.0 / 10.0 + 1.0 / 30.0);
    }
}

/// `max_over_time(m[5m] @ end())` requested every 60 s over the last
/// hour at a 10 s step (361 steps per request): the shift runs at
/// every step, its input (the range and the scan) once per request,
/// at the request end: 1/60 per second, not 361/60.
#[test]
fn a_range_query_computes_its_at_end_subtree_once_per_request() {
    use asap_types::ir::operator::TimeShift;
    let query_time = ExecutionTiming::QueryTime;
    let at_end = Operator::NonASAP(NonASAPOp::TimeShift {
        shift: TimeShift {
            offset_ms: 0,
            at: Some(AtModifier::End),
        },
        child: 1,
    });
    let dag = PhysicalASAPDAG::new(
        vec![
            node(0, scan(), query_time, Lifetime::None),
            node(1, last(300, 0), query_time, Lifetime::None),
            node(2, at_end, query_time, Lifetime::None),
        ],
        vec![2],
        vec![],
    )
    .unwrap();
    let hour = RangeEvaluation {
        step_ms: 10_000,
        span_ms: 3_600_000,
    };
    let rates = computations(
        &dag,
        &entries(&[fixed(60_000, 0)], Some(hour)),
        None,
        3600.0,
        86_400.0,
    )
    .unwrap();
    close(rates[&2].1, 361.0 / 60.0);
    for id in [0, 1] {
        assert_eq!(rates[&id].0, 1);
        close(rates[&id].1, 1.0 / 60.0);
    }
}

/// `TimeShift { offset_ms, at: End }`, `@ end() offset <offset>` (front
/// ends lower `@ start()` as `@ end() offset <span>`), over `child`.
fn at_end_offset(offset_ms: i64, child: PhysicalASAPNodeId) -> Operator<PhysicalASAPNodeId> {
    use asap_types::ir::operator::TimeShift;
    Operator::NonASAP(NonASAPOp::TimeShift {
        shift: TimeShift {
            offset_ms,
            at: Some(AtModifier::End),
        },
        child,
    })
}

/// `m[5m]` below `@ end() offset <offset_ms>`, the shift a `OneEvaluation`
/// result read by every query (`roots`).
fn anchored_dag(offset_ms: i64, roots: Vec<PhysicalASAPNodeId>) -> PhysicalASAPDAG {
    use asap_types::stages::StorageMedium;
    let query_time = ExecutionTiming::QueryTime;
    PhysicalASAPDAG::new(
        vec![
            node(0, scan(), query_time, Lifetime::None),
            node(1, last(300, 0), query_time, Lifetime::None),
            node(
                2,
                at_end_offset(offset_ms, 1),
                query_time,
                Lifetime::OneEvaluation(StorageMedium::Memory),
            ),
        ],
        roots,
        vec![],
    )
    .unwrap()
}

/// Two range queries every 300 s at a 30 s step over 600 s (21 steps per
/// request) share one `OneEvaluation` `@ end()` shift: it runs at every
/// step of their one context, 21/300 per second, and its input once per
/// request, 1/300: a walk goes through a `OneEvaluation` node.
#[test]
fn a_shared_one_evaluation_at_end_shift_runs_its_input_once_per_request() {
    let span = RangeEvaluation {
        step_ms: 30_000,
        span_ms: 600_000,
    };
    let recurrence = [fixed(300_000, 0), fixed(300_000, 0)];
    let rates = computations(
        &anchored_dag(0, vec![2, 2]),
        &entries(&recurrence, Some(span)),
        None,
        3600.0,
        86_400.0,
    )
    .unwrap();
    assert_eq!(rates[&2].0, 1);
    close(rates[&2].1, 21.0 / 300.0);
    for id in [0, 1] {
        assert_eq!(rates[&id].0, 1);
        close(rates[&id].1, 1.0 / 300.0);
    }
}

/// A range query every 60 s at a 30 s step over 90 s, its `@ start()`
/// lowered as `@ end() offset 90s`: its input runs once per request, at
/// `k · 60 s − 90 s`, on the grid gcd(60 s, 90 s) = 30 s. The same query
/// twice runs it once per request (ProjectASAP/ASAPPlanner#1294).
#[test]
fn an_offset_at_end_input_runs_once_per_request_on_its_request_time_grid() {
    let entry = QueryWorkloadEntry {
        query: asap_types::workload::Query("q".into()),
        requirements: Default::default(),
        predictability: Default::default(),
        recurrence: fixed(60_000, 0),
        range_evaluation: Some(RangeEvaluation {
            step_ms: 30_000,
            span_ms: 90_000,
        }),
    };
    let shift = |offset_ms| asap_types::ir::operator::TimeShift {
        offset_ms,
        at: Some(AtModifier::End),
    };
    assert_eq!(entry.request_time_grid_ms(shift(90_000)), 30_000);
    assert_eq!(entry.request_time_grid_ms(shift(0)), 60_000);
    let twice = [entry.clone(), entry];
    let rates = computations(
        &anchored_dag(90_000, vec![2, 2]),
        &twice,
        None,
        3600.0,
        86_400.0,
    )
    .unwrap();
    for id in [0, 1] {
        assert_eq!(rates[&id].0, 1);
        close(rates[&id].1, 1.0 / 60.0);
    }
}

/// `sum_over_time(m[5m] @ end()) - sum_over_time(m[5m] @ start())` in one
/// range query of span 600 s: two shifts over one `m[5m]`, `@ end()` and
/// `@ end() offset 600s`. Their inputs are computed at two times of each
/// request, so `consumers` keeps the query once per shift, and `m[5m]` is
/// computed in two contexts, each once per request (ProjectASAP/ASAPPlanner#1294).
#[test]
fn consumers_separate_two_shifts_of_one_query_by_offset() {
    use asap_types::ir::operator::TimeShift;
    let query_time = ExecutionTiming::QueryTime;
    let dag = PhysicalASAPDAG::new(
        vec![
            node(0, scan(), query_time, Lifetime::None),
            node(1, last(300, 0), query_time, Lifetime::None),
            node(2, at_end_offset(0, 1), query_time, Lifetime::None),
            node(3, at_end_offset(600_000, 1), query_time, Lifetime::None),
            node(
                4,
                Operator::NonASAP(NonASAPOp::Concat {
                    children: vec![2, 3],
                }),
                query_time,
                Lifetime::None,
            ),
        ],
        vec![4],
        vec![],
    )
    .unwrap();
    let span = RangeEvaluation {
        step_ms: 60_000,
        span_ms: 600_000,
    };
    let entries = entries(&[fixed(300_000, 0)], Some(span));
    let shift = |offset_ms| TimeShift {
        offset_ms,
        at: Some(AtModifier::End),
    };
    assert_eq!(
        consumers(&dag, &entries)[&1],
        [
            Consumer::QueryRequest {
                query: 0,
                shift: shift(0)
            },
            Consumer::QueryRequest {
                query: 0,
                shift: shift(600_000)
            },
        ]
    );
    let rates = computations(&dag, &entries, None, 3600.0, 86_400.0).unwrap();
    assert_eq!(rates[&1].0, 2);
    close(rates[&1].1, 2.0 / 300.0);
}

// Invalid fixed intervals and estimated rates still produce the evaluator's error.
#[test]
fn invalid_recurrence_is_rejected() {
    assert!(matches!(
        evaluation_rate([(&fixed(0, 0), None)], 3600.0),
        Err(AnalyticalCostError::InvalidRecurrence)
    ));
    let invalid = QueryRecurrence::Repeated(RepeatedDemand::EstimatedRate(DemandEstimate {
        expected_rate: Rate(-1.0),
        observed_at: None,
        valid_for: None,
    }));
    assert!(matches!(
        evaluation_rate([(&invalid, None)], 3600.0),
        Err(AnalyticalCostError::InvalidRecurrence)
    ));
}

/// `m[5m]` below an `@ end()` shift read by an instant query every 60 s,
/// and read directly by another instant query every 60 s: the anchor is
/// the evaluation time, so the range and the scan are computed in the one
/// evaluation context, once per minute.
#[test]
fn an_instant_at_end_input_runs_in_the_evaluation_context() {
    let rates = computations(
        &anchored_dag(0, vec![2, 1]),
        &entries(&[fixed(60_000, 0), fixed(60_000, 0)], None),
        None,
        3600.0,
        86_400.0,
    )
    .unwrap();
    for id in [0, 1] {
        assert_eq!(rates[&id].0, 1);
        close(rates[&id].1, 1.0 / 60.0);
    }
}

/// An ingestion-time chain of 60 s windows over `m` (1,000 rows per
/// second), read back 5 minutes at query time every 60 s, reading either
/// a `Scan` that is not materialized or raw rows `m` kept at ingestion for
/// an hour: either way it folds in one arriving batch per second
/// (`reads_one_batch_of`), so `plan_cost` charges it the same, not as if
/// it read the hour of stored rows.
#[test]
fn an_ingestion_time_reader_of_raw_rows_kept_at_ingestion_reads_one_batch() {
    use asap_types::ir::operator::Reduction;
    use asap_types::ir::scalar::ColumnRef;
    use asap_types::ir::schema::FieldDataType;
    use asap_types::stages::StorageMedium;
    use asap_types::summary_type::{ExactKind, ExactParams, SummaryUpdate};
    use asap_types::workload::{DataWorkload, DurationMs};
    let ingestion = ExecutionTiming::IngestionTime;
    let chain = Operator::ASAP(asap_types::ir::ASAPOp::SummaryTumblingWindowChain {
        child: 0,
        summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
        tumbling_window_width_ms: 60_000,
    });
    let mut data = DataWorkload::sampled_every(["m".to_string()], DurationMs(1_000));
    for facts in data.sources.values_mut() {
        facts.series_count = Some(1_000);
    }
    let chain_cost = |scan_lifetime: Lifetime, scan_retention_ms: Option<u64>| {
        let mut stored_chain = node(
            1,
            chain.clone(),
            ingestion,
            Lifetime::AcrossEvaluations(StorageMedium::Memory),
        );
        stored_chain.retention_ms = Some(300_000);
        let mut raw = node(0, scan(), ingestion, scan_lifetime);
        raw.retention_ms = scan_retention_ms;
        let dag = PhysicalASAPDAG::new(
            vec![
                raw,
                stored_chain,
                node(2, last(300, 1), ExecutionTiming::QueryTime, Lifetime::None),
            ],
            vec![2],
            vec![],
        )
        .unwrap();
        let (cost, _) = crate::plan_cost(
            &dag,
            &entries(&[fixed(60_000, 0)], None),
            &data,
            &crate::CostInputs::default(),
            &[],
        )
        .unwrap();
        cost.per_node[&1].cost_per_second.unwrap()
    };
    let over_arriving_rows = chain_cost(Lifetime::None, None);
    let over_kept_rows = chain_cost(
        Lifetime::AcrossEvaluations(StorageMedium::Memory),
        Some(3_600_000),
    );
    close(over_kept_rows, over_arriving_rows);
}

/// A query-time node computed once per evaluation (not kept across
/// evaluations) read by a 1 h range at 15 s steps every 20 s runs at every
/// step of every request, 241 per 20 s; with an answer cache, at the steps
/// a request computes, 4 per 20 s, as `context_executions_per_second`
/// counts them (`computed_range`). A node kept across evaluations runs once
/// per request either way.
#[test]
fn a_query_time_node_runs_at_the_steps_a_request_computes() {
    let range = RangeEvaluation {
        step_ms: 15_000,
        span_ms: 3_600_000,
    };
    let entries = entries(&[fixed(20_000, 0)], Some(range));
    let answers = Some(crate::AnswerCache {
        retention_margin_ms: 60_000,
        max_bytes: None,
    });
    let one_evaluation = Lifetime::OneEvaluation(asap_types::stages::StorageMedium::Memory);
    let across = Lifetime::AcrossEvaluations(asap_types::stages::StorageMedium::Memory);
    let rate = |lifetime, answer_cache| {
        executions_per_second(
            ExecutionTiming::QueryTime,
            lifetime,
            None,
            &entries,
            answer_cache,
            3600.0,
            86_400.0,
        )
        .unwrap()
    };
    close(rate(one_evaluation, None), 241.0 / 20.0);
    close(rate(one_evaluation, answers), 4.0 / 20.0);
    close(rate(across, None), 1.0 / 20.0);
    close(rate(across, answers), 1.0 / 20.0);
}

/// K1: a fixed interval requested at a fraction of its evaluation times
/// is evaluated at that fraction of the interval's rate; on one schedule
/// with a query requested every time, every time (the larger).
#[test]
fn requested_fraction_scales_the_evaluation_rate() {
    let sampled = QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
        interval: RepetitionInterval(10_000),
        evaluation_phase: TimestampMs(0),
        requested_fraction: Some(0.1),
        exclusive_choice: None,
        alternative_index: None,
    });
    close(
        evaluation_rate([(&sampled, None)], 3600.0).unwrap(),
        0.1 / 10.0,
    );
    let every = fixed(10_000, 0);
    close(
        evaluation_rate([(&sampled, None), (&every, None)], 3600.0).unwrap(),
        1.0 / 10.0,
    );
}

/// A fixed interval requested at `fraction` of its times, one alternative
/// of the exclusive choice `group` when given.
fn alternative(fraction: f64, group: Option<&str>) -> QueryRecurrence {
    QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
        interval: RepetitionInterval(10_000),
        evaluation_phase: TimestampMs(0),
        requested_fraction: Some(fraction),
        exclusive_choice: group.map(str::to_string),
        alternative_index: None,
    })
}

/// A reader of alternative `index` of the named choice `ddos.W`, requested
/// at `fraction` of its times.
fn named_alternative(fraction: f64, index: usize) -> QueryRecurrence {
    QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
        interval: RepetitionInterval(10_000),
        evaluation_phase: TimestampMs(0),
        requested_fraction: Some(fraction),
        exclusive_choice: Some("ddos.W".into()),
        alternative_index: Some(index),
    })
}

/// Readers of one alternative of a named choice are asked together: a
/// node `q1#0` and `q3#0` (0.6 each) both read is computed at 0.6, not 1.2;
/// one `q1#0` (0.6) and `q3#1` (0.4) read is computed at 1.0. A reader at
/// a lower fraction of the same alternative (q3 triggered 0.1 of q1's
/// rounds: 0.06) adds nothing to 0.6.
#[test]
fn readers_of_one_alternative_are_computed_once() {
    let (q1_0, q3_0, q3_1) = (
        named_alternative(0.6, 0),
        named_alternative(0.6, 0),
        named_alternative(0.4, 1),
    );
    close(
        evaluation_rate([(&q1_0, None), (&q3_0, None)], 3600.0).unwrap(),
        0.6 / 10.0,
    );
    close(
        evaluation_rate([(&q1_0, None), (&q3_1, None)], 3600.0).unwrap(),
        1.0 / 10.0,
    );
    let triggered = named_alternative(0.06, 0);
    close(
        evaluation_rate([(&q1_0, None), (&triggered, None)], 3600.0).unwrap(),
        0.6 / 10.0,
    );
}

/// Exclusive alternatives (one of them asked per round, each with its
/// fraction) add: a node both read is computed at 0.3 + 0.7 of the
/// rounds, not at the larger 0.7. Without the marker the readers are
/// nested (a dependent below its upstream) and the larger stays.
#[test]
fn exclusive_alternatives_add_their_fractions() {
    let (a, b) = (alternative(0.3, Some("q1")), alternative(0.7, Some("q1")));
    close(
        evaluation_rate([(&a, None), (&b, None)], 3600.0).unwrap(),
        1.0 / 10.0,
    );
    let (a, b) = (alternative(0.3, None), alternative(0.7, None));
    close(
        evaluation_rate([(&a, None), (&b, None)], 3600.0).unwrap(),
        0.7 / 10.0,
    );
}

/// One choice's sum is one reader among the others on its schedule: the
/// largest of the sum (0.2 + 0.3) and an independent reader (0.4), or of
/// two choices' sums; a sum above 1 is capped at every round.
#[test]
fn an_exclusive_choice_is_one_reader_at_its_summed_fraction() {
    let (a, b, other) = (
        alternative(0.2, Some("q1")),
        alternative(0.3, Some("q1")),
        alternative(0.4, None),
    );
    close(
        evaluation_rate([(&a, None), (&b, None), (&other, None)], 3600.0).unwrap(),
        0.5 / 10.0,
    );
    let (c, d) = (alternative(0.25, Some("q2")), alternative(0.5, Some("q2")));
    close(
        evaluation_rate([(&a, None), (&b, None), (&c, None), (&d, None)], 3600.0).unwrap(),
        0.75 / 10.0,
    );
    let (e, f) = (alternative(0.6, Some("q3")), alternative(0.7, Some("q3")));
    close(
        evaluation_rate([(&e, None), (&f, None)], 3600.0).unwrap(),
        1.0 / 10.0,
    );
}

/// A free variable relation is costed at its declared rows, wherever the plan is
/// costed (`plan_cost` reads them from the free variable table it is given): the
/// `Dedup` over `$Y` passes the expected 2 rows when `expected_rows` is
/// declared, else `max_rows` 3, and the 1-row default only without the
/// declaration.
#[test]
fn plan_cost_reads_a_free_variable_relations_declared_rows() {
    use asap_types::ir::schema::{DataType, Field, Schema};
    use asap_types::ir::FreeVariableId;
    use asap_types::workload::{
        DataWorkload, FreeVariable, FreeVariableDomain, FreeVariableSource,
    };
    let hosts = Schema::new(vec![Field::plain("host", DataType::Utf8, false)]);
    let query_time = ExecutionTiming::QueryTime;
    let dag = PhysicalASAPDAG::new(
        vec![
            node(
                0,
                Operator::NonASAP(NonASAPOp::FreeVariableRelation {
                    id: FreeVariableId::new("triage.Y"),
                    schema: hosts.clone(),
                }),
                query_time,
                Lifetime::None,
            ),
            node(
                1,
                Operator::NonASAP(NonASAPOp::Dedup {
                    cols: vec![0],
                    child: 0,
                }),
                query_time,
                Lifetime::None,
            ),
        ],
        vec![1],
        vec![],
    )
    .unwrap();
    let free_variable = |expected_rows| FreeVariable {
        id: FreeVariableId::new("triage.Y"),
        domain: FreeVariableDomain::Relation {
            schema: hosts.clone(),
            max_rows: 3,
            expected_rows,
            holds_heaviest_values: false,
        },
        bound_by: FreeVariableSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    };
    let dedup_detail = |free_variables: &[FreeVariable]| {
        let (cost, _) = crate::plan_cost(
            &dag,
            &entries(&[fixed(10_000, 0)], None),
            &DataWorkload::default(),
            &crate::CostInputs::default(),
            free_variables,
        )
        .unwrap();
        cost.per_node[&1].detail.clone()
    };
    for (free_variables, passes) in [
        (vec![free_variable(Some(2))], "pass 2 rows"),
        (vec![free_variable(None)], "pass 3 rows"),
        (vec![], "pass 1 rows"),
    ] {
        let detail = dedup_detail(&free_variables);
        assert!(detail.contains(passes), "{detail}");
    }
}
