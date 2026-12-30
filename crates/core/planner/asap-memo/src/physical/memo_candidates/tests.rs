use super::*;
use crate::{producer_satisfies_physical_requirements, CandidateForMemoGroupId, ExecutionContext};
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::Slot;
use asap_types::ir::{ASAPOp, Operator};
use asap_types::plan::{Lifetime, PhysicalProperties};
use asap_types::workload::{DataArrival, DataWorkload};

use asap_types::plan::materialized_view::RefreshWindow;

use crate::test_support::memo_fixtures::{aggregate, range, scan, shift};
use asap_types::ir::operator::arguments::{AtModifier, GroupKeys, Reduction, Source};
use asap_types::ir::operator::AggIntent;

use asap_types::ir::scalar::expr_ir::{ColumnRef, ScalarValue};
use asap_types::ir::ScalarExpr;

use asap_types::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_types::summary_type::{SketchAlgorithm, SketchParams, SummaryUpdate};

use asap_types::ir::{NonASAPOp, TimeRangeKind};

use asap_types::plan::StorageMedium;

use asap_types::plan::EvaluationGrid;

use crate::{
    CandidateForMemoGroup, LogicalASAPMemoCandidates, Memo, MemoGroupId,
    OriginOfCandidateForMemoGroup,
};

use ExecutionTiming::{IngestionTime, QueryTime};

/// The KLL build over the scan: not a chain.
const BUILD: CandidateForMemoGroupId = CandidateForMemoGroupId {
    group: MemoGroupId(1),
    index_in_group: 0,
};

/// The chain of tumbling windows 5 s wide over the scan.
const WINDOWS_5S: CandidateForMemoGroupId = CandidateForMemoGroupId {
    group: MemoGroupId(2),
    index_in_group: 0,
};

/// The chain of tumbling windows 10 s wide over the scan.
const WINDOWS_10S: CandidateForMemoGroupId = CandidateForMemoGroupId {
    group: MemoGroupId(3),
    index_in_group: 0,
};

/// X = the scan's last 5 minutes (`m[5m]`): a result that depends on
/// the evaluation time and is not a chain.
const LAST_5M: CandidateForMemoGroupId = CandidateForMemoGroupId {
    group: MemoGroupId(4),
    index_in_group: 0,
};

/// Group 1, KLL states over the scan group 0, groups 2 and 3, chains
/// of KLL states over it 5 s and 10 s wide, and group 4, the scan's last
/// 5 minutes, each with its own expression as its one candidate. Built
/// through `find_or_add_group` and `add_candidate`.
fn memo() -> Memo {
    let mut memo = Memo::new(&DataWorkload::default());
    let scan = memo
        .find_or_add_group(Operator::NonASAP(NonASAPOp::Scan {
            source: Source::TimeSeries {
                metric: "latency".into(),
            },
            predicates: vec![],
            schema: Schema::with_time_index(
                vec![
                    Field::plain("ts", DataType::Timestamp, false),
                    Field::plain("value", DataType::Float64, false),
                ],
                0,
                vec![],
            ),
        }))
        .unwrap();
    let kll = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let build = Operator::ASAP(ASAPOp::SummaryAgg {
        child: scan,
        summary_type: kll.clone(),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
    });
    let chain = |tumbling_window_width_ms| {
        Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: scan,
            summary_type: kll.clone(),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms,
        })
    };
    for operator in [build, chain(5_000), chain(10_000)] {
        let group = memo.find_or_add_group(operator.clone()).unwrap();
        let candidate = CandidateForMemoGroup::new(
            operator,
            Some(SketchParams::Kll { k: 269 }),
            OriginOfCandidateForMemoGroup::Pass1,
            vec![],
        );
        memo.add_candidate(group, candidate).unwrap();
    }
    let operator = Operator::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(std::time::Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: scan,
    });
    let group = memo.find_or_add_group(operator.clone()).unwrap();
    let candidate =
        CandidateForMemoGroup::new(operator, None, OriginOfCandidateForMemoGroup::Pass1, vec![]);
    memo.add_candidate(group, candidate).unwrap();
    memo
}

/// Stage 2's candidates over `memo`, with `evaluation_grid_of_group`;
/// `delivers_on` reads nothing else.
fn candidates(
    memo: Memo,
    evaluation_grid_of_group: Vec<Option<EvaluationGrid>>,
) -> PhysicalASAPMemoCandidates {
    PhysicalASAPMemoCandidates::new(
        LogicalASAPMemoCandidates {
            memo,
            edges: vec![],
            failing_logical_edges: vec![],
            pruned: vec![],
            evaluation_grid_of_group,
            exact_only_groups_of_query: vec![],
            readout_values_of_query: vec![],
        },
        vec![],
        vec![],
        vec![],
    )
}

fn candidate(
    logical_candidate_id: CandidateForMemoGroupId,
    timing: ExecutionTiming,
    lifetime: Lifetime,
) -> PhysicalCandidate {
    PhysicalCandidate {
        logical_candidate_id,
        physical_properties: PhysicalProperties::new(timing, lifetime).unwrap(),
    }
}

/// [`PhysicalASAPMemoCandidates::delivers_on`] of `producer`, added as the
/// last candidate of `candidates`.
fn delivers_on(
    candidates: &PhysicalASAPMemoCandidates,
    producer: &PhysicalCandidate,
    context: &ExecutionContext,
) -> bool {
    let mut with_producer = candidates.clone();
    with_producer.physical_candidates.push(*producer);
    let v = PhysicalCandidateId(with_producer.physical_candidates.len() - 1);
    with_producer.delivers_on(v, context)
}

fn evaluation(period_ms: u64, phase_ms: u64) -> ExecutionContext {
    ExecutionContext::Evaluation {
        grid: EvaluationGrid {
            period_ms,
            phase_ms,
        },
    }
}

fn ingestion(width_ms: u64, phase_ms: u64) -> ExecutionContext {
    ExecutionContext::IngestionPipeline(RefreshWindow { width_ms, phase_ms })
}

const MEMORY: StorageMedium = StorageMedium::Memory;

/// A `None` producer runs in the consumer's context and delivers on
/// every one; a `OneEvaluation` producer only on an evaluation context,
/// the one evaluation its result belongs to. Neither reads the memo.
#[test]
fn delivers_on_by_lifetime_without_windows() {
    let candidates = candidates(Memo::new(&DataWorkload::default()), vec![]);
    let unmaterialized = candidate(BUILD, QueryTime, Lifetime::None);
    let one_evaluation = candidate(BUILD, QueryTime, Lifetime::OneEvaluation(MEMORY));
    let materialized = ExecutionContext::Materialized(PhysicalCandidateId(0));
    for (producer, context, delivers) in [
        (&unmaterialized, evaluation(7_000, 3_000), true),
        (&unmaterialized, ingestion(5_000, 0), true),
        (&unmaterialized, materialized, true),
        (&one_evaluation, evaluation(7_000, 3_000), true),
        (&one_evaluation, ingestion(5_000, 0), false),
        (&one_evaluation, materialized, false),
    ] {
        assert_eq!(
            delivers_on(&candidates, producer, &context),
            delivers,
            "{:?} in {context:?}",
            producer.physical_properties
        );
    }
}

/// A chain producer with `AcrossEvaluations` of width $w$ (grid at phase
/// 0) delivers when $w$ divides the context's period (or refresh-window
/// width) and phase. With phases 0 and 5 s every 10 s, only w = 5 s
/// serves both.
#[test]
fn delivers_on_a_chain_when_its_width_divides_the_context_times() {
    let candidates = candidates(memo(), vec![None; 5]);
    let across_5s = candidate(WINDOWS_5S, QueryTime, Lifetime::AcrossEvaluations(MEMORY));
    let ingestion_10s = candidate(
        WINDOWS_10S,
        IngestionTime,
        Lifetime::AcrossEvaluations(MEMORY),
    );
    for (producer, context, delivers) in [
        // Evaluation grids: w divides period and phase.
        (&across_5s, evaluation(10_000, 0), true),
        (&across_5s, evaluation(10_000, 5_000), true),
        (&across_5s, evaluation(10_000, 2_000), false),
        (&across_5s, evaluation(7_000, 0), false),
        (&ingestion_10s, evaluation(10_000, 0), true),
        (&ingestion_10s, evaluation(10_000, 5_000), false),
        // Refresh windows: w divides width and phase.
        (&across_5s, ingestion(5_000, 0), true),
        (&across_5s, ingestion(10_000, 5_000), true),
        (&across_5s, ingestion(10_000, 2_500), false),
        (&ingestion_10s, ingestion(5_000, 0), false),
    ] {
        assert_eq!(
            delivers_on(&candidates, producer, &context),
            delivers,
            "{:?} {:?} in {context:?}",
            producer.logical_candidate_id,
            producer.physical_properties
        );
    }
}

/// A stored result that is not a chain delivers when its group's
/// evaluation grid holds every time of the context: X =
/// `sum_over_time(m[5m])`'s range, read every 60 s and every 120 s, is
/// evaluated on 60 s @ 0, so it serves both but not a 30 s grid or
/// another phase. Without a known grid it serves none.
#[test]
fn delivers_on_a_stored_result_on_its_group_grid() {
    let grid_60s = Some(EvaluationGrid {
        period_ms: 60_000,
        phase_ms: 0,
    });
    let on_grid = candidates(memo(), vec![None, None, None, None, grid_60s]);
    let without_grid = candidates(memo(), vec![None; 5]);
    let x = candidate(LAST_5M, QueryTime, Lifetime::AcrossEvaluations(MEMORY));
    for (candidates, context, delivers) in [
        (&on_grid, evaluation(60_000, 0), true),
        (&on_grid, evaluation(120_000, 0), true),
        (&on_grid, evaluation(120_000, 60_000), true),
        (&on_grid, evaluation(30_000, 0), false),
        (&on_grid, evaluation(60_000, 15_000), false),
        (&on_grid, ingestion(60_000, 0), true),
        (&without_grid, evaluation(60_000, 0), false),
    ] {
        assert_eq!(
            delivers_on(candidates, &x, &context),
            delivers,
            "{context:?}"
        );
    }
}

/// T = 1,700,000,000 s, in ms: the instant an `@ T` pins.
const AT_T: Option<AtModifier> = Some(AtModifier::Timestamp(1_700_000_000_000));

/// The top groups of the finality examples, each with its own expression as
/// its one candidate, over a memo whose data arrives as `arrival`.
struct FinalityExamples {
    candidates: PhysicalASAPMemoCandidates,
    /// SQL `SELECT count(*) FROM metrics`: no time bound.
    count_of_table: CandidateForMemoGroupId,
    /// `sum_over_time(latency[5m] @ T)`: a window that ends at T.
    sum_over_window_at_t: CandidateForMemoGroupId,
    /// `max_over_time((rate(latency[5m] @ end()))[10m:1m] @ T)`: `@ T`
    /// pins the subquery, but not the `@ end()` inside it.
    max_over_subquery_at_t: CandidateForMemoGroupId,
    /// PromQL `vector(1)`: reads no source.
    constant_vector: CandidateForMemoGroupId,
}

/// [`FinalityExamples`] over data arriving as `arrival`, every group
/// evaluated on the grid 60 s @ 0.
fn finality_examples(arrival: DataArrival) -> FinalityExamples {
    let mut memo = Memo::new(&DataWorkload {
        arrival,
        ..DataWorkload::default()
    });
    let mut add = |operator: Operator<MemoGroupId>| {
        let group = memo.find_or_add_group(operator.clone()).unwrap();
        let candidate = CandidateForMemoGroup::new(
            operator,
            None,
            OriginOfCandidateForMemoGroup::Pass1,
            vec![],
        );
        memo.add_candidate(group, candidate).unwrap();
        group
    };
    let first_candidate = |group| CandidateForMemoGroupId {
        group,
        index_in_group: 0,
    };
    let table = add(Operator::NonASAP(NonASAPOp::Scan {
        source: Source::Table {
            table_ref: "metrics".into(),
        },
        predicates: vec![],
        schema: Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
            ],
            0,
            vec![],
        ),
    }));
    let count_of_table = add(aggregate(
        Reduction::Reduce(GroupKeys::none()),
        AggIntent::Count,
        table,
    ));
    let series = add(scan("latency", &[], vec![]));
    let at_t = add(shift(0, AT_T, series));
    let window_at_t = add(range(300_000, at_t));
    let sum_over_window_at_t = add(aggregate(
        Reduction::PerEntity,
        AggIntent::Sum { col: Some(1) },
        window_at_t,
    ));
    let window = add(range(300_000, series));
    let rate = add(aggregate(Reduction::PerEntity, AggIntent::Rate, window));
    let rate_at_end = add(shift(0, Some(AtModifier::End), rate));
    let subquery = add(Operator::NonASAP(NonASAPOp::PromqlSubquery {
        range: std::time::Duration::from_secs(600),
        resolution: Some(std::time::Duration::from_secs(60)),
        child: rate_at_end,
    }));
    let subquery_at_t = add(shift(0, AT_T, subquery));
    let max_over_subquery_at_t = add(aggregate(
        Reduction::PerEntity,
        AggIntent::Max { col: Some(1) },
        subquery_at_t,
    ));
    let constant_vector = add(Operator::NonASAP(NonASAPOp::PromqlVectorFromScalar(
        ScalarExpr::Literal(ScalarValue::Float64(1.0)),
    )));
    let grid_60s = Some(EvaluationGrid {
        period_ms: 60_000,
        phase_ms: 0,
    });
    let group_count = memo.groups().len();
    FinalityExamples {
        candidates: candidates(memo, vec![grid_60s; group_count]),
        count_of_table: first_candidate(count_of_table),
        sum_over_window_at_t: first_candidate(sum_over_window_at_t),
        max_over_subquery_at_t: first_candidate(max_over_subquery_at_t),
        constant_vector: first_candidate(constant_vector),
    }
}

/// Every arrival under which rows keep arriving: an unknown arrival counts
/// as arriving.
const ARRIVING: [DataArrival; 3] = [
    DataArrival::Ingesting {
        rows_per_second: 1_000.0,
        max_out_of_order_ms: None,
    },
    DataArrival::Mixed {
        rows_per_second: 1_000.0,
        max_out_of_order_ms: None,
    },
    DataArrival::Unknown,
];

/// Whether `producer` of `examples`, stored across evaluations at
/// `timing`, delivers on its own grid (60 s @ 0) and on every context
/// (the finer 30 s grid, which its stored times do not hold).
fn delivers_on_grid_and_off_it(
    examples: &FinalityExamples,
    producer: CandidateForMemoGroupId,
    timing: ExecutionTiming,
) -> (bool, bool) {
    let stored = candidate(producer, timing, Lifetime::AcrossEvaluations(MEMORY));
    (
        delivers_on(&examples.candidates, &stored, &evaluation(60_000, 0)),
        delivers_on(&examples.candidates, &stored, &evaluation(30_000, 0)),
    )
}

/// Case (a) of ProjectASAP/ASAPPlanner#1264: SQL `SELECT count(*) FROM metrics` reads no time, but
/// rows keep arriving, so its result is never final. Computed at query time
/// and stored, it is a snapshot of its own evaluation time and delivers on
/// its own grid only. Kept up to date at ingestion time it delivers on
/// every context, and so does any result over data at rest.
#[test]
fn a_count_over_arriving_rows_computed_at_query_time_delivers_on_its_own_grid_only() {
    for arrival in ARRIVING {
        let examples = finality_examples(arrival);
        let producer = examples.count_of_table;
        assert_eq!(
            delivers_on_grid_and_off_it(&examples, producer, QueryTime),
            (true, false),
            "{arrival:?}"
        );
        assert_eq!(
            delivers_on_grid_and_off_it(&examples, producer, IngestionTime),
            (true, true),
            "{arrival:?}"
        );
    }
    let at_rest = finality_examples(DataArrival::AtRest);
    assert_eq!(
        delivers_on_grid_and_off_it(&at_rest, at_rest.count_of_table, QueryTime),
        (true, true)
    );
}

/// A view kept up to date at ingestion time with no window (SQL
/// `count(*)` over the arriving rows, stored across evaluations) folds in
/// every arriving batch, so it is current at every time: it delivers on
/// every evaluation grid and every ingestion pipeline, whatever its period
/// and phase, not only on its group's 60 s grid.
#[test]
fn an_ingestion_time_view_without_a_window_delivers_on_every_context() {
    for arrival in ARRIVING {
        let examples = finality_examples(arrival);
        let stored = candidate(
            examples.count_of_table,
            IngestionTime,
            Lifetime::AcrossEvaluations(MEMORY),
        );
        for context in [
            evaluation(60_000, 0),
            evaluation(30_000, 0),
            evaluation(45_000, 15_000),
            evaluation(7_000, 3_000),
            ingestion(1_000, 0),
            ingestion(60_000, 30_000),
        ] {
            assert!(
                delivers_on(&examples.candidates, &stored, &context),
                "{arrival:?} {context:?}"
            );
        }
    }
}

/// Case (b) of ProjectASAP/ASAPPlanner#1264: in `max_over_time((rate(latency[5m] @ end()))[10m:1m]
/// @ T)`, `@ T` pins only the subquery's own time; the inner `@ end()`
/// still moves with the request. Even over data at rest, a stored result
/// delivers on its own grid only.
#[test]
fn an_end_anchor_under_at_t_keeps_a_stored_result_on_its_own_grid() {
    for arrival in [DataArrival::AtRest, DataArrival::Unknown] {
        let examples = finality_examples(arrival);
        let producer = examples.max_over_subquery_at_t;
        assert_eq!(
            delivers_on_grid_and_off_it(&examples, producer, QueryTime),
            (true, false),
            "{arrival:?}"
        );
    }
}

/// PromQL `vector(1)` reads no source, so nothing it read can change: stored
/// at query time it delivers on every context even while rows of other
/// sources keep arriving.
#[test]
fn a_result_reading_no_source_delivers_on_every_context() {
    for arrival in ARRIVING {
        let examples = finality_examples(arrival);
        assert_eq!(
            delivers_on_grid_and_off_it(&examples, examples.constant_vector, QueryTime),
            (true, true),
            "{arrival:?}"
        );
    }
}

/// Case (c) of ProjectASAP/ASAPPlanner#1264: `sum_over_time(latency[5m] @ T)` reads the fixed
/// window `(T - 5m, T]`, which does not move with the evaluation time.
/// Over data at rest, or kept up to date at ingestion time, it delivers on
/// every context. Computed at query time over arriving rows it is final
/// only from T on (no row arrives out of order), and no context says
/// whether its times are past T, so it delivers on its own grid only
/// (ProjectASAP/ASAPPlanner#1298).
#[test]
fn a_window_pinned_by_at_t_delivers_on_every_context_once_nothing_changes_it() {
    let at_rest = finality_examples(DataArrival::AtRest);
    assert_eq!(
        delivers_on_grid_and_off_it(&at_rest, at_rest.sum_over_window_at_t, QueryTime),
        (true, true)
    );
    for arrival in ARRIVING {
        let examples = finality_examples(arrival);
        let producer = examples.sum_over_window_at_t;
        assert_eq!(
            delivers_on_grid_and_off_it(&examples, producer, QueryTime),
            (true, false),
            "{arrival:?}"
        );
        assert_eq!(
            delivers_on_grid_and_off_it(&examples, producer, IngestionTime),
            (true, true),
            "{arrival:?}"
        );
    }
}

/// In `Materialized(v)` a producer delivers on $v$'s own times: a
/// 5 s chain inside the computation of a 10 s chain (every 10 s) and of
/// X = the scan's last 5 minutes stored on its 60 s grid, but not a
/// 10 s chain inside X's computation every 25 s, nor anything
/// time-dependent inside a build with neither a width nor a grid.
#[test]
fn delivers_on_the_own_times_of_a_materialized_computation() {
    let grid = |period_ms| {
        Some(EvaluationGrid {
            period_ms,
            phase_ms: 0,
        })
    };
    let materialized = |grid_of_x| {
        let mut candidates = candidates(memo(), vec![None, None, None, None, grid_of_x]);
        candidates.physical_candidates = vec![
            candidate(WINDOWS_10S, QueryTime, Lifetime::AcrossEvaluations(MEMORY)),
            candidate(LAST_5M, QueryTime, Lifetime::AcrossEvaluations(MEMORY)),
            candidate(BUILD, QueryTime, Lifetime::AcrossEvaluations(MEMORY)),
        ];
        candidates
    };
    let across_5s = candidate(WINDOWS_5S, QueryTime, Lifetime::AcrossEvaluations(MEMORY));
    let across_10s = candidate(
        WINDOWS_10S,
        IngestionTime,
        Lifetime::AcrossEvaluations(MEMORY),
    );
    let in_computation_of = |v| ExecutionContext::Materialized(PhysicalCandidateId(v));
    for (candidates, producer, context, delivers) in [
        (
            materialized(grid(60_000)),
            &across_5s,
            in_computation_of(0),
            true,
        ),
        (
            materialized(grid(60_000)),
            &across_5s,
            in_computation_of(1),
            true,
        ),
        (
            materialized(grid(25_000)),
            &across_10s,
            in_computation_of(1),
            false,
        ),
        (
            materialized(grid(60_000)),
            &across_5s,
            in_computation_of(2),
            false,
        ),
    ] {
        assert_eq!(
            delivers_on(&candidates, producer, &context),
            delivers,
            "{:?} in {context:?}",
            producer.logical_candidate_id
        );
    }
}

/// `producer_satisfies_physical_requirements` over every valid producer state and every valid
/// consumer state: a query-time producer serves only query-time
/// consumers, an ingestion-time producer that is not materialized only
/// ingestion-time consumers, and one materialized across evaluations
/// serves both. Chain widths do not matter: alignment is Stage 3's
/// per-context check.
#[test]
fn producer_satisfies_physical_requirements_over_every_valid_timing_and_lifetime() {
    let states = |medium| {
        [
            candidate(BUILD, QueryTime, Lifetime::None),
            candidate(BUILD, QueryTime, Lifetime::OneEvaluation(medium)),
            candidate(WINDOWS_10S, QueryTime, Lifetime::AcrossEvaluations(medium)),
            candidate(BUILD, IngestionTime, Lifetime::None),
            candidate(
                WINDOWS_5S,
                IngestionTime,
                Lifetime::AcrossEvaluations(medium),
            ),
        ]
    };
    // Rows: producer state; columns: consumer state, in `states` order.
    let expected = [
        [true, true, true, false, false],
        [true, true, true, false, false],
        [true, true, true, false, false],
        [false, false, false, true, true],
        [true, true, true, true, true],
    ];
    for producer_medium in [StorageMedium::Memory, StorageMedium::Disk] {
        for consumer_medium in [StorageMedium::Memory, StorageMedium::Disk] {
            for (producer, row) in states(producer_medium).iter().zip(expected) {
                for (consumer, satisfies) in states(consumer_medium).iter().zip(row) {
                    assert_eq!(
                        producer_satisfies_physical_requirements(
                            producer,
                            consumer.physical_properties.timing()
                        ),
                        satisfies,
                        "{:?} -> {:?}",
                        producer.physical_properties,
                        consumer.physical_properties
                    );
                }
            }
        }
    }
}

/// The edge from candidate `producer` into input 0 of `consumer`.
fn physical_edge(
    producer: usize,
    consumer: usize,
    satisfies_logical_requirement: bool,
    satisfies_physical_requirement: bool,
) -> PhysicalEdge {
    PhysicalEdge {
        producer_candidate_id: PhysicalCandidateId(producer),
        consumer_candidate_id: PhysicalCandidateId(consumer),
        input_index_of_consumer: 0,
        satisfies_logical_requirement,
        satisfies_physical_requirement,
    }
}

/// An edge is admissible only when it satisfies both the logical and the
/// physical requirement.
#[test]
fn an_edge_is_admissible_when_both_requirements_hold() {
    for (logical, physical) in [(false, false), (false, true), (true, false), (true, true)] {
        assert_eq!(
            physical_edge(0, 1, logical, physical).is_logically_and_physically_admissible(),
            logical && physical,
            "alpha_log {logical}, alpha_phys {physical}"
        );
    }
}

/// `new` indexes only the admissible edges, into each (consumer, input)
/// and out of each producer; every edge stays in `edges()`. The last
/// 5 minutes read by a query-time KLL build (admissible), by an
/// ingestion-time chain (not physically admissible) and by a query-time
/// chain that misses the logical requirement.
#[test]
fn new_indexes_only_admissible_edges() {
    let physical_candidates = vec![
        candidate(LAST_5M, QueryTime, Lifetime::None),
        candidate(BUILD, QueryTime, Lifetime::None),
        candidate(
            WINDOWS_5S,
            IngestionTime,
            Lifetime::AcrossEvaluations(MEMORY),
        ),
        candidate(WINDOWS_10S, QueryTime, Lifetime::AcrossEvaluations(MEMORY)),
    ];
    let edges = vec![
        physical_edge(0, 1, true, true),
        physical_edge(0, 2, true, false),
        physical_edge(0, 3, false, true),
    ];
    let candidates = PhysicalASAPMemoCandidates::new(
        LogicalASAPMemoCandidates {
            memo: memo(),
            edges: vec![],
            failing_logical_edges: vec![],
            pruned: vec![],
            evaluation_grid_of_group: vec![None; 5],
            exact_only_groups_of_query: vec![],
            readout_values_of_query: vec![],
        },
        physical_candidates,
        edges.clone(),
        vec![],
    );
    assert_eq!(
        candidates.edges().map(|(_, edge)| edge).collect::<Vec<_>>(),
        edges
    );
    assert_eq!(
        candidates.admissible_edges_into(PhysicalCandidateId(1), 0),
        [PhysicalEdgeId(0)]
    );
    for consumer in [2, 3] {
        assert!(candidates
            .admissible_edges_into(PhysicalCandidateId(consumer), 0)
            .is_empty());
    }
    assert_eq!(
        candidates.admissible_edges_out_of(PhysicalCandidateId(0)),
        [PhysicalEdgeId(0)]
    );
    for producer in 1..4 {
        assert!(candidates
            .admissible_edges_out_of(PhysicalCandidateId(producer))
            .is_empty());
    }
}

/// Stored at ingestion time, a result is stored at the ends of the refresh
/// windows the installed plan refreshes it on
/// ([`RefreshWindow::computed_from`]), not on its group's evaluation grid:
/// `sum(TimeRange(5m))` read every 60 s is refreshed every 5 min, so it
/// delivers on a 5 min grid but not on the 60 s one. A chain of 60 s
/// windows over `TimeShift(30s)` is stored at phase 30 s at either timing
/// (its windows end 30 s before the evaluation time); computed at query
/// time, `sum(TimeRange(5m))` is stored on its group's 60 s grid.
#[test]
fn a_stored_chain_and_an_ingestion_time_result_are_stored_on_their_refresh_window() {
    let mut memo = Memo::new(&DataWorkload::default());
    let mut add = |operator: Operator<MemoGroupId>, parameters| {
        let group = memo.find_or_add_group(operator.clone()).unwrap();
        let candidate = CandidateForMemoGroup::new(
            operator,
            parameters,
            OriginOfCandidateForMemoGroup::Pass1,
            vec![],
        );
        memo.add_candidate(group, candidate).unwrap();
        CandidateForMemoGroupId {
            group,
            index_in_group: 0,
        }
    };
    let series = add(scan("latency", &[], vec![]), None);
    let last_5m = add(range(300_000, series.group), None);
    let sum = add(
        aggregate(
            Reduction::PerEntity,
            AggIntent::Sum { col: Some(1) },
            last_5m.group,
        ),
        None,
    );
    let shifted = add(shift(30_000, None, series.group), None);
    let chain = add(
        Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: shifted.group,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 60_000,
        }),
        Some(SketchParams::Kll { k: 269 }),
    );
    let grid_60s = Some(EvaluationGrid {
        period_ms: 60_000,
        phase_ms: 0,
    });
    let group_count = memo.groups().len();
    let stored = Lifetime::AcrossEvaluations(MEMORY);
    let candidates_at = |timing: ExecutionTiming| {
        PhysicalASAPMemoCandidates::new(
            LogicalASAPMemoCandidates {
                memo: memo.clone(),
                edges: vec![],
                failing_logical_edges: vec![],
                pruned: vec![],
                evaluation_grid_of_group: vec![grid_60s; group_count],
                exact_only_groups_of_query: vec![],
                readout_values_of_query: vec![],
            },
            vec![
                candidate(series, timing, Lifetime::None),
                candidate(last_5m, timing, Lifetime::None),
                candidate(sum, timing, stored),
                candidate(shifted, timing, Lifetime::None),
                candidate(chain, timing, stored),
            ],
            vec![
                physical_edge(0, 1, true, true),
                physical_edge(1, 2, true, true),
                physical_edge(0, 3, true, true),
                physical_edge(3, 4, true, true),
            ],
            vec![],
        )
    };
    let (sum, chain) = (PhysicalCandidateId(2), PhysicalCandidateId(4));
    let ingestion_time = candidates_at(IngestionTime);
    assert_eq!(
        RefreshWindow::computed_from(&ingestion_time, sum),
        Some(RefreshWindow {
            width_ms: 300_000,
            phase_ms: 0
        })
    );
    let chain_stored = EvaluationGrid {
        period_ms: 60_000,
        phase_ms: 30_000,
    };
    let query_time = candidates_at(QueryTime);
    assert_eq!(ingestion_time.stored_times(chain), Some(chain_stored));
    assert_eq!(query_time.stored_times(chain), Some(chain_stored));
    assert_eq!(query_time.stored_times(sum), grid_60s);
    for (candidates, producer, context, delivers) in [
        (&ingestion_time, sum, evaluation(60_000, 0), false),
        (&ingestion_time, sum, evaluation(300_000, 0), true),
        (&ingestion_time, sum, evaluation(600_000, 300_000), true),
        (&ingestion_time, sum, ingestion(300_000, 0), true),
        (&ingestion_time, chain, evaluation(60_000, 0), false),
        (&ingestion_time, chain, evaluation(60_000, 30_000), true),
        (&ingestion_time, chain, evaluation(120_000, 90_000), true),
        (&ingestion_time, chain, ingestion(60_000, 0), false),
        (&query_time, sum, evaluation(60_000, 0), true),
        (&query_time, sum, evaluation(60_000, 30_000), false),
        (&query_time, chain, evaluation(60_000, 0), false),
        (&query_time, chain, evaluation(60_000, 30_000), true),
        (&query_time, chain, evaluation(120_000, 90_000), true),
    ] {
        assert_eq!(
            candidates.delivers_on(producer, &context),
            delivers,
            "{producer:?} in {context:?} at {:?}",
            candidates.physical_candidates[producer.0]
                .physical_properties
                .timing()
        );
    }
}
