//! Tests of [`super::node_resource_usage_and_cost`].

use asap_types::ir::Slot;
use std::time::Duration;

use asap_types::ir::properties::ExecutionDataState;
use asap_types::ir::scalar::ColumnRef;
use asap_types::ir::schema::Field;
use asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode;
use asap_types::plan::time_window::{InputTimeAccess, TimeIndexedPlan};
use asap_types::summary_type::{ExactKind, ExactParams, SummaryUpdate};

use super::*;
use crate::read_back_ms;

fn node(payload: Payload) -> PhysicalASAPDAGNode {
    PhysicalASAPDAGNode {
        id: 0,
        payload,
        output_state: ExecutionDataState::QUERY_ROWS,
        lifetime: Lifetime::None,
        parameters: None,
        output_schema: Schema::default(),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    }
}

fn produced<'a>(
    node: &'a PhysicalASAPDAGNode,
    usage: &NodeResourceUsageAndCost<'a>,
) -> ProducerOutput<'a> {
    usage.producer_output(&node.payload, &node.output_schema)
}

/// A merge of the five 60 s windows a 5m `TimeRange` selects from a
/// chain of 1000 states per window reads 5000 states and outputs one
/// state per group, 1000, not one per state read.
#[test]
fn a_merge_over_a_chain_s_windows_outputs_one_state_per_group() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let chain = node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: 0,
        summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
        tumbling_window_width_ms: 60_000,
    }));
    let chain_output = ProducerOutput {
        payload: &chain.payload,
        output_schema: &chain.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 16_000,
            },
            sources: BTreeSet::new(),
            family: StateFamily::Exact(&ExactKind::Sum),
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: Some(60_000),
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let windows = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let windows_usage = node_resource_usage_and_cost(
        &windows,
        &[chain_output],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(windows_usage.output_facts.statistics.rows, 5_000);
    assert_eq!(windows_usage.output_facts.tumbling_windows, 5.0);
    let merge = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0],
        group_by: None,
    }));
    let merge_usage = node_resource_usage_and_cost(
        &merge,
        &[produced(&windows, &windows_usage)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(merge_usage.output_facts.statistics.rows, 1_000);
    assert_eq!(merge_usage.output_facts.statistics.bytes, 16_000);
    assert!(
        merge_usage
            .cost
            .detail
            .starts_with("merge 5000 states into 1000;"),
        "{}",
        merge_usage.cost.detail
    );
}

/// o11y q21's shape, `sum(rate(m[5m] offset 1h))` over a chain of 60 s
/// windows: a `TimeShift` by 1 h between the chain and the 5m
/// `TimeRange`, or above the `TimeRange`, changes nothing; nor does a
/// `Filter` or a `Project`, which keep each row's window
/// (`Operator::keeps_input_window`). The range selects five windows of
/// 1000 states, and the merge over them reads 5000 states into 1000, as
/// with nothing between (it read 1000, one window).
#[test]
fn an_operator_keeping_its_input_window_over_a_chain_or_its_windows_selects_what_the_range_does() {
    use asap_types::ir::operator::TimeShift;
    use asap_types::ir::scalar::{Predicate, ProjectItem, ScalarExpr, ScalarValue};
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let chain = node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: 0,
        summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
        tumbling_window_width_ms: 60_000,
    }));
    let shift = node(Payload::NonASAP(NonASAPOp::TimeShift {
        shift: TimeShift {
            offset_ms: 3_600_000,
            at: None,
        },
        child: 0,
    }));
    let filter = node(Payload::NonASAP(NonASAPOp::Filter {
        pred: Predicate(ScalarExpr::Literal(ScalarValue::Boolean(true))),
        child: 0,
    }));
    let project = node(Payload::NonASAP(NonASAPOp::Project {
        cols: vec![ProjectItem {
            alias: None,
            expr: ScalarExpr::Column(0),
        }],
        child: 0,
    }));
    let range = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let merge = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0],
        group_by: None,
    }));
    // The merge's cost detail and output over `path`, costed bottom-up
    // from the chain's one window of 1000 states.
    let merge_over = |path: &[&PhysicalASAPDAGNode]| -> (String, EdgeStatistics) {
        let mut below = ProducerOutput {
            payload: &chain.payload,
            output_schema: &chain.output_schema,
            output_facts: OutputFacts {
                statistics: EdgeStatistics {
                    rows: 1_000,
                    bytes: 16_000,
                },
                sources: BTreeSet::new(),
                family: StateFamily::Exact(&ExactKind::Sum),
                unchanged_columns: BTreeSet::new(),
                tumbling_windows: 1.0,
                chain_tumbling_window_width_ms: Some(60_000),
                raw_rows_span_ms: None,
                raw_rows_per_ms: None,
                folded_per_row: None,
                raw_rows_short_of_range: None,
                state_data_span_ms: None,
                raw_rows_shifted_back_ms: 0,
                raw_rows_retained_at_ingestion: false,
                states_last_merged: false,
                state_input_rows: None,
                kept_values_per_column: BTreeMap::new(),
                key_group_count_bound: None,
                selected_by_hole: None,
            },
        };
        for &step in path {
            let usage = node_resource_usage_and_cost(
                step,
                &[below],
                (1, 1.0),
                None,
                None,
                &data,
                &settings,
                &[],
                None,
            )
            .unwrap();
            below = produced(step, &usage);
        }
        let usage = node_resource_usage_and_cost(
            &merge,
            &[below],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        (usage.cost.detail, usage.output_facts.statistics)
    };
    let direct = merge_over(&[&range]);
    assert!(
        direct.0.starts_with("merge 5000 states into 1000;"),
        "{}",
        direct.0
    );
    for keeping in [&shift, &filter, &project] {
        for path in [[keeping, &range], [&range, keeping]] {
            assert_eq!(merge_over(&path), direct, "{:?}", keeping.payload);
        }
    }
}

/// A merge over a time range of a DDSketch chain's windows reads DDSketch
/// states, though the time range itself has no family: the merge's θ names
/// it, so each of the 5,000 states read costs a DDSketch merge (2,500
/// operations), not an exact accumulator's (230).
#[test]
fn a_merge_over_a_chain_s_windows_is_costed_by_the_chain_s_family() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let windows = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let windows_output = ProducerOutput {
        payload: &windows.payload,
        output_schema: &windows.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 5_000,
                bytes: 5_000 * 4_096,
            },
            sources: BTreeSet::new(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 5.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let mut merge = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0],
        group_by: None,
    }));
    merge.parameters = Some(SketchParams::DDSketch { alpha: 0.01 });
    let merge_usage = node_resource_usage_and_cost(
        &merge,
        &[windows_output],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert!(matches!(
        merge_usage.output_facts.family,
        StateFamily::Sketch(SketchParams::DDSketch { .. })
    ));
    assert_eq!(
        merge_usage.cpu_ops_per_second,
        5_000.0 * crate::node::operations_per_unit::DDSKETCH_MERGE_OPERATIONS_PER_STATE
            + crate::node::operations_per_unit::merge_output_terms(
                merge_usage.output_facts.family,
                1_000
            )
            .operations()
    );
}

/// A `Project` or `Filter` over merged KLL states passes them on
/// unchanged: its states keep the KLL family and stay merged, so an
/// estimate reading them is costed as a KLL quantile over sorted levels,
/// as over the merge itself, and each row holds only the columns it keeps
/// beside its state (a `Project` dropping `job` drops its 16 bytes).
#[test]
fn a_project_or_filter_over_states_passes_their_family_on() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let kll = SketchParams::Kll { k: 547 };
    let state_field = Field {
        name: "state".into(),
        dtype: FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::KLL),
        nullable: false,
    };
    let states = PhysicalASAPDAGNode {
        output_schema: Schema {
            fields: vec![
                state_field.clone(),
                Field::plain("job", asap_types::ir::schema::DataType::Utf8, false),
            ],
            ..Schema::default()
        },
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let states_output = ProducerOutput {
        payload: &states.payload,
        output_schema: &states.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 1_000 * 4_844,
            },
            sources: BTreeSet::new(),
            family: StateFamily::Sketch(&kll),
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: true,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    for passing in [
        Payload::NonASAP(NonASAPOp::Project {
            cols: Vec::new(),
            child: 0,
        }),
        Payload::NonASAP(NonASAPOp::Filter {
            pred: asap_types::ir::scalar::Predicate(asap_types::ir::ScalarExpr::Literal(
                asap_types::ir::scalar::ScalarValue::Boolean(true),
            )),
            child: 0,
        }),
    ] {
        let mut passing = node(passing);
        // Without `job`, as a `Project` keeping only the state.
        passing.output_schema = Schema {
            fields: vec![state_field.clone()],
            ..Schema::default()
        };
        let usage = node_resource_usage_and_cost(
            &passing,
            std::slice::from_ref(&states_output),
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let name = passing.payload.kind_name();
        assert!(
            matches!(
                usage.output_facts.family,
                StateFamily::Sketch(SketchParams::Kll { .. })
            ),
            "{name}"
        );
        // Merged states stay merged: an estimate over them reads sorted
        // levels.
        assert!(usage.output_facts.states_last_merged, "{name}");
        // The same 4,828-byte states, without `job`'s 16 bytes a row.
        assert_eq!(
            usage.output_facts.statistics.bytes,
            1_000 * (4_844 - 16),
            "{name}"
        );
    }
}

/// A merge over a time range of a counter chain's windows reads counter
/// accumulator states, though the time range has no family and the merge
/// no θ: its output's state column names the family, so each of the 5,000
/// states read costs a counter-increase merge (350 operations), not a
/// plain exact accumulator's (230).
#[test]
fn a_merge_over_a_rate_chain_s_windows_is_costed_by_the_rate_accumulator() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let windows = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let windows_output = ProducerOutput {
        payload: &windows.payload,
        output_schema: &windows.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 5_000,
                bytes: 5_000 * asap_types::summary_type::ExactKind::Counter.sealed_state_bytes(),
            },
            sources: BTreeSet::new(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 5.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let mut merge = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0],
        group_by: None,
    }));
    merge.output_schema = Schema::new(vec![Field::new(
        "state",
        FieldDataType::ExactAggregate(ExactKind::Counter, ExactParams::Counter),
        false,
    )]);
    let merge_usage = node_resource_usage_and_cost(
        &merge,
        &[windows_output],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        merge_usage.output_facts.family,
        StateFamily::Exact(&ExactKind::Counter)
    );
    assert_eq!(
        merge_usage.cpu_ops_per_second,
        5_000.0 * crate::node::operations_per_unit::COUNTER_MERGE_OPERATIONS_PER_STATE
            + crate::node::operations_per_unit::merge_output_terms(
                merge_usage.output_facts.family,
                1_000
            )
            .operations()
    );
}

/// 1,000 series each of `latency` (a non-negative gauge) and
/// `requests_total` (a counter), sampled every `sample_interval_ms`.
fn thousand_series_sampled_every(sample_interval_ms: u64) -> DataWorkload {
    serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 2_000_000.0 / sample_interval_ms as f64}},
        "sources": {
            "latency": {"series_count": 1000, "metric_type": "gauge",
                "column_signs": {"value": "non_negative"}, "sample_interval": sample_interval_ms},
            "requests_total": {"series_count": 1000, "metric_type": "counter",
                "sample_interval": sample_interval_ms}
        }
    }))
    .unwrap()
}

/// `rows` raw rows of `metric` spanning `span_ms`, as `producer` outputs
/// them to a grouping.
fn raw_rows<'a>(
    producer: &'a PhysicalASAPDAGNode,
    metric: &'static str,
    rows: u64,
    span_ms: u64,
) -> ProducerOutput<'a> {
    ProducerOutput {
        payload: &producer.payload,
        output_schema: &producer.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows,
                bytes: rows * 48,
            },
            sources: BTreeSet::from([metric]),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: Some(span_ms),
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    }
}

/// The output schema of a per-series grouping that carries `job` beside
/// the series identity (its key), with a `state` column of `state_type`
/// when it builds states.
fn per_series_carrying_job(state_type: Option<FieldDataType>) -> Schema {
    use asap_types::ir::schema::{DataType, PROMQL_SERIES_IDENTITY};
    let mut fields = vec![Field::new(
        "ts",
        FieldDataType::Plain(DataType::Timestamp),
        false,
    )];
    fields.extend(state_type.map(|state_type| Field::new("state", state_type, false)));
    fields.extend(
        ["job", PROMQL_SERIES_IDENTITY]
            .map(|label| Field::new(label, FieldDataType::Plain(DataType::Utf8), false)),
    );
    Schema::new(fields)
}

/// A per-series counter chain carrying `job` in 300 s windows at ingestion
/// time over 1,000 series of `requests_total`: measured 106.3 ns per
/// arriving row at 1 Hz and 87.6 at 10 Hz (a stored-only plan's ingestion
/// CPU over its rows), 1.21x; an earlier run measured 125.6 and 85.7, as 1 Hz
/// ingestion varies between runs. Its per-row work is the same at both
/// rates; what differs is how often it visits each series' state, once per
/// 10 s raw batch, which holds 10 rows of a series at 1 Hz and 100 at
/// 10 Hz. Charged a time range per row instead, the two rates differed by
/// 5%.
#[test]
fn an_ingestion_time_chain_costs_more_per_row_at_a_lower_sample_rate() {
    let settings = CostInputs::default();
    let rate = FieldDataType::ExactAggregate(ExactKind::Counter, ExactParams::Counter);
    let scan = node(metric_scan("requests_total"));
    let chain = PhysicalASAPDAGNode {
        retention_ms: Some(300_000),
        output_state: ExecutionDataState::INGESTION_SUMMARY,
        output_schema: per_series_carrying_job(Some(rate.clone())),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: rate.clone(),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 300_000,
        }))
    };
    // One second of arriving rows per execution, one execution per second.
    let ns_per_row = |sample_interval_ms: u64| {
        let rows_per_second = 1_000 * 1_000 / sample_interval_ms;
        let usage = node_resource_usage_and_cost(
            &chain,
            &[raw_rows(&scan, "requests_total", rows_per_second, 1_000)],
            (1, 1.0),
            None,
            None,
            &thousand_series_sampled_every(sample_interval_ms),
            &settings,
            &[],
            None,
        )
        .unwrap();
        usage.cpu_ops_per_second / rows_per_second as f64
    };
    let (one_hz, ten_hz) = (ns_per_row(1_000), ns_per_row(100));
    for (charged, measured) in [(one_hz, 106.3), (ten_hz, 87.6)] {
        assert!(
            (0.8..=1.25).contains(&(charged / measured)),
            "charged {charged:.1} ns per row, measured {measured}"
        );
    }
    assert!(
        (1.1..=1.4).contains(&(one_hz / ten_hz)),
        "1 Hz charged {one_hz:.1} ns per row, 10 Hz {ten_hz:.1}; measured 1.21x"
    );
}

/// A per-series `max_over_time(latency[5m])` hash aggregate at query time
/// over 1,000 series measures 40.5 ns per row at 1 Hz (300,000 rows) and
/// 20.9 at 10 Hz (3,000,000 rows), its output rows included. The executor
/// visits each series' group once per 10 s raw batch, 10 rows of it at
/// 1 Hz and 100 at 10 Hz. Charged per row alone, the 10 Hz aggregate was
/// 1.33x over-charged, and at 1 Hz an exact scan looked cheaper than the
/// stored plan it measured 1.24x more than.
#[test]
fn a_per_series_aggregate_costs_more_per_row_at_a_lower_sample_rate() {
    use asap_types::ir::operator::AggIntent;
    let settings = CostInputs::default();
    let range = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let aggregate = PhysicalASAPDAGNode {
        output_schema: {
            use asap_types::ir::schema::{DataType, PROMQL_SERIES_IDENTITY};
            Schema::new(vec![
                Field::new("value", FieldDataType::Plain(DataType::Float64), false),
                Field::new(
                    PROMQL_SERIES_IDENTITY,
                    FieldDataType::Plain(DataType::Utf8),
                    false,
                ),
            ])
        },
        ..node(Payload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::PerEntity),
            measures: vec![Slot::Value(AggIntent::Max { col: None })],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: 0,
        }))
    };
    let ns_per_row = |sample_interval_ms: u64| {
        let rows = 300 * 1_000 * 1_000 / sample_interval_ms;
        let usage = node_resource_usage_and_cost(
            &aggregate,
            &[raw_rows(&range, "latency", rows, 300_000)],
            (1, 1.0),
            None,
            None,
            &thousand_series_sampled_every(sample_interval_ms),
            &settings,
            &[],
            None,
        )
        .unwrap();
        usage.work_ms_per_execution * 1e6 / rows as f64
    };
    for (sample_interval_ms, measured) in [(1_000, 40.5), (100, 20.9)] {
        let charged = ns_per_row(sample_interval_ms);
        assert!(
            (0.85..=1.18).contains(&(charged / measured)),
            "every {sample_interval_ms} ms: charged {charged:.1} ns per row, measured {measured}"
        );
    }
}

/// A grouping visits each group's state once per raw batch of the
/// deployment's `raw_batch_width_ms`: the per-series aggregate over 5 min
/// of 1,000 series at 1 Hz visits each series 30 times in 10 s batches and
/// 300 times in 1 s batches (one row each), 270,000 visits × 170
/// operations more.
#[test]
fn a_grouping_visits_each_group_once_per_raw_batch_of_the_declared_width() {
    use crate::node::operations_per_unit::OPERATIONS_PER_GROUP_PER_RAW_BATCH;
    use asap_types::ir::operator::AggIntent;
    let range = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::PerEntity),
        measures: vec![Slot::Value(AggIntent::Max { col: None })],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: 0,
    }));
    let cpu_ops = |raw_batch_width_ms: u64| {
        let mut settings = CostInputs::default();
        settings.resource_speed.raw_batch_width_ms = raw_batch_width_ms;
        node_resource_usage_and_cost(
            &aggregate,
            &[raw_rows(&range, "latency", 300_000, 300_000)],
            (1, 1.0),
            None,
            None,
            &thousand_series_sampled_every(1_000),
            &settings,
            &[],
            None,
        )
        .unwrap()
        .cpu_ops_per_second
    };
    let extra = cpu_ops(1_000) - cpu_ops(10_000);
    assert!(
        (extra - 270_000.0 * OPERATIONS_PER_GROUP_PER_RAW_BATCH).abs() < 1.0,
        "1 s batches cost {extra} operations more"
    );
}

/// A per-series exact counter carrying `job`, built at query time from 5 min
/// of 1,000 series of `requests_total`, measures 85.9 ns per row at 1 Hz
/// and 68.8 at 10 Hz (1.25x): its update is the same per row, and it visits
/// each series' state once per 10 s raw batch. Charged per row alone, both
/// were charged the same.
#[test]
fn a_query_time_rate_build_costs_more_per_row_at_a_lower_sample_rate() {
    let settings = CostInputs::default();
    let rate = FieldDataType::ExactAggregate(ExactKind::Counter, ExactParams::Counter);
    let range = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let build = PhysicalASAPDAGNode {
        output_schema: per_series_carrying_job(Some(rate.clone())),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: rate.clone(),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
        }))
    };
    let ns_per_row = |sample_interval_ms: u64| {
        let rows = 300 * 1_000 * 1_000 / sample_interval_ms;
        let usage = node_resource_usage_and_cost(
            &build,
            &[raw_rows(&range, "requests_total", rows, 300_000)],
            (1, 1.0),
            None,
            None,
            &thousand_series_sampled_every(sample_interval_ms),
            &settings,
            &[],
            None,
        )
        .unwrap();
        usage.work_ms_per_execution * 1e6 / rows as f64
    };
    let (one_hz, ten_hz) = (ns_per_row(1_000), ns_per_row(100));
    for (charged, measured) in [(one_hz, 85.9), (ten_hz, 68.8)] {
        assert!(
            (0.8..=1.25).contains(&(charged / measured)),
            "charged {charged:.1} ns per row, measured {measured}"
        );
    }
    assert!(
        (1.1..=1.4).contains(&(one_hz / ten_hz)),
        "1 Hz charged {one_hz:.1} ns per row, 10 Hz {ten_hz:.1}; measured 1.25x"
    );
}

/// A query-time chain reads its scan's lookback and keeps each row in its
/// window's range, as a `TimeRange` over the same rows does, besides
/// updating the row's state and visiting its group once per raw batch.
/// Example: a sum in 60 s windows over 36,000 raw rows of unknown rate (one
/// batch), retaining five windows of one group, costs 36,000 × 40
/// operations (29 to update, 11 to keep in range), one group visit × 170
/// and five emitted exact states × 1,500.
#[test]
fn a_query_time_chain_pays_the_time_range_over_the_rows_it_reads() {
    use crate::node::operations_per_unit::{
        EXACT_UPDATE_OPERATIONS_PER_ROW, OPERATIONS_PER_GROUP_PER_RAW_BATCH,
        TIME_RANGE_OPERATIONS_PER_ROW,
    };
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let scan = node(Payload::NonASAP(NonASAPOp::Scan {
        source: Source::TimeSeries {
            metric: "latency".to_string(),
        },
        predicates: vec![],
        schema: Schema::default(),
    }));
    let rows = ProducerOutput {
        payload: &scan.payload,
        output_schema: &scan.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 36_000,
                bytes: 36_000 * 16,
            },
            sources: BTreeSet::new(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let chain = PhysicalASAPDAGNode {
        retention_ms: Some(300_000),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::by(vec![]),
            filter: None,
            tumbling_window_width_ms: 60_000,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &chain,
        &[rows],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        usage.cpu_ops_per_second,
        36_000.0 * (EXACT_UPDATE_OPERATIONS_PER_ROW + TIME_RANGE_OPERATIONS_PER_ROW)
            + OPERATIONS_PER_GROUP_PER_RAW_BATCH
            + 5.0 * 1_500.0
    );
}

/// A query-time scan of 5 min of `latency` (1,000 series at 1 Hz, 300,000
/// rows) under a filter that keeps a tenth of each series' rows, e.g.
/// `latency > 100`: the 30,000 rows left still span 5 min, 30 raw batches
/// of 10 s, so a per-series grouping visits each of its 1,000 groups 30
/// times, at most once per row: 30,000 visits. Counted from its input rows
/// over the sources' rate, the rows spanned 30 s, 3 batches, 3,000 visits.
/// A `Filter` passes its input's span on, as a `TimeRange` and the
/// operators that keep each row's window do.
#[test]
fn a_grouping_counts_raw_batches_from_the_time_its_input_spans() {
    use asap_types::ir::operator::AggIntent;
    use asap_types::ir::scalar::{Predicate, ScalarExpr, ScalarValue};
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let scan = node(metric_scan("latency"));
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(300_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(scan_usage.output_facts.statistics.rows, 300_000);
    let filter = node(Payload::NonASAP(NonASAPOp::Filter {
        pred: Predicate(ScalarExpr::Literal(ScalarValue::Boolean(true))),
        child: 0,
    }));
    let filter_usage = node_resource_usage_and_cost(
        &filter,
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    // The filter keeps a tenth of the rows; the cost model passes every
    // row on, so the test sets what it keeps.
    let mut kept = produced(&filter, &filter_usage);
    kept.output_facts.statistics.rows = 30_000;
    kept.output_facts.statistics.bytes /= 10;
    let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::PerEntity),
        measures: vec![Slot::Value(AggIntent::Max { col: None })],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: 0,
    }));
    let usage = node_resource_usage_and_cost(
        &aggregate,
        &[kept],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert!(
        usage.cost.detail.contains(", 30000 group visits"),
        "{}",
        usage.cost.detail
    );
}

/// A sort, a limit and a dedup pass raw rows on as they are, so they pass
/// on the time those rows span, as a `Filter` does; a concat of raw rows
/// spans the longest of its inputs'. Example: a 5 min scan of 1,000 series
/// at 1 Hz sorted spans 300,000 ms, 30 batches of 10 s, so a per-series
/// grouping over it visits each group 30 times: 30,000 visits, where
/// without a span it counted one batch, 1,000.
#[test]
fn a_sort_limit_dedup_and_concat_pass_on_the_time_their_raw_rows_span() {
    use asap_types::ir::operator::GroupKeys;
    use asap_types::ir::scalar::{ScalarExpr, ScalarValue, SortKey};
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let scan = node(metric_scan("latency"));
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(300_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let short_scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(60_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let span_of = |payload: Payload, producers: Vec<ProducerOutput<'_>>| {
        node_resource_usage_and_cost(
            &node(payload),
            &producers,
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap()
        .output_facts
        .raw_rows_span_ms
    };
    let raw = || produced(&scan, &scan_usage);
    for payload in [
        Payload::NonASAP(NonASAPOp::Sort {
            keys: vec![SortKey {
                expr: ScalarExpr::Literal(ScalarValue::Float64(1.0)),
                ascending: true,
                nulls_first: false,
            }],
            partition_by: GroupKeys::default(),
            child: 0,
        }),
        Payload::NonASAP(NonASAPOp::Limit {
            n: Some(Slot::Value(10)),
            offset: 0,
            partition_by: GroupKeys::default(),
            child: 0,
        }),
        Payload::NonASAP(NonASAPOp::Dedup {
            cols: vec![],
            child: 0,
        }),
    ] {
        assert_eq!(
            span_of(payload.clone(), vec![raw()]),
            Some(300_000),
            "{payload:?}"
        );
    }
    let concat = || {
        Payload::NonASAP(NonASAPOp::Concat {
            children: vec![0, 1],
        })
    };
    assert_eq!(
        span_of(concat(), vec![raw(), produced(&scan, &short_scan_usage)]),
        Some(300_000)
    );
    // A concat with an input that is not raw rows outputs no raw rows.
    let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::PerEntity),
        measures: vec![Slot::Value(asap_types::ir::operator::AggIntent::Max {
            col: None,
        })],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: 0,
    }));
    let aggregate_usage = node_resource_usage_and_cost(
        &aggregate,
        &[raw()],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        span_of(
            concat(),
            vec![raw(), produced(&aggregate, &aggregate_usage)]
        ),
        None
    );
}

/// A query-time chain of 60 s windows over the same filtered scan (30,000
/// rows over 5 min): each window holds the rows of its 60 s, 6,000, so
/// each of its 1,000 per-series states folds 6 rows. Sized by the sources'
/// rate, a window held 60,000 rows (all 30,000 read), 30 per state.
#[test]
fn a_query_time_chain_sizes_its_windows_from_the_time_its_input_spans() {
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let scan = node(metric_scan("latency"));
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(300_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let mut kept = produced(&scan, &scan_usage);
    kept.output_facts.statistics.rows = 30_000;
    kept.output_facts.statistics.bytes /= 10;
    let chain = PhysicalASAPDAGNode {
        retention_ms: Some(300_000),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::KLL),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 60_000,
        }))
    };
    let chain = PhysicalASAPDAGNode {
        parameters: Some(SketchParams::Kll { k: 547 }),
        ..chain
    };
    let usage = node_resource_usage_and_cost(
        &chain,
        &[kept],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        usage
            .output_facts
            .state_input_rows
            .and_then(|rows| rows.rows_per_state()),
        Some(6)
    );
}

/// A merge that reads one state per group passes each state through: the
/// executor moves a group's first state into its slot without merging it
/// (`merge_objects`), so it pays only each group's row. Merging the one
/// 10 s window a time range selects from a KLL chain (k = 547, 1,000
/// series at 10 Hz, 100 rows per state) measures 1.0 ms, and from a
/// DDSketch chain 0.97 ms; charged as merges, they were 29.3 and 3.45 ms.
#[test]
fn a_merge_reading_one_state_per_group_passes_it_through() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let window = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(10)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    for (parameters, measured_ms) in [
        (SketchParams::Kll { k: 547 }, 1.0),
        (SketchParams::DDSketch { alpha: 0.01 }, 0.97),
    ] {
        let state_bytes = crate::node::state_bytes::sketch_state_bytes(
            &parameters,
            StateInputRows {
                folded_rows_per_state: Some((100) as f64),
                non_negative: true,
                value_magnitude_range: None,
                distinct_values: None,
            },
        );
        let one_window = ProducerOutput {
            payload: &window.payload,
            output_schema: &window.output_schema,
            output_facts: OutputFacts {
                statistics: EdgeStatistics {
                    rows: 1_000,
                    bytes: 1_000 * state_bytes,
                },
                sources: BTreeSet::new(),
                family: StateFamily::None,
                unchanged_columns: BTreeSet::new(),
                tumbling_windows: 1.0,
                chain_tumbling_window_width_ms: None,
                raw_rows_span_ms: None,
                raw_rows_per_ms: None,
                folded_per_row: None,
                raw_rows_short_of_range: None,
                state_data_span_ms: None,
                raw_rows_shifted_back_ms: 0,
                raw_rows_retained_at_ingestion: false,
                states_last_merged: false,
                state_input_rows: Some(StateInputRows {
                    folded_rows_per_state: Some((100) as f64),
                    non_negative: true,
                    value_magnitude_range: None,
                    distinct_values: None,
                }),
                kept_values_per_column: BTreeMap::new(),
                key_group_count_bound: None,
                selected_by_hole: None,
            },
        };
        let merge = PhysicalASAPDAGNode {
            parameters: Some(parameters.clone()),
            ..node(Payload::ASAP(ASAPOp::SummaryMerge {
                children: vec![0],
                group_by: None,
            }))
        };
        let usage = node_resource_usage_and_cost(
            &merge,
            &[one_window],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let charged_ms = usage.work_ms_per_execution;
        assert!(
            (0.8..=1.25).contains(&(measured_ms / charged_ms)),
            "{parameters:?}: charged {charged_ms:.3} ms, measured {measured_ms}"
        );
    }
}

/// A SQL table `t` of 1,000 groups of rows (`instance`) sampled every
/// second, 10 `job`s and 4 `region`s, whose `user_id` takes
/// `user_ids` distinct values; 300,000 of its rows, as a time range
/// passes them to a grouping.
fn sql_rows_of_t(user_ids: u64) -> (DataWorkload, Schema) {
    use asap_types::ir::schema::DataType;
    let data = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {"t": {"series_count": 1000, "sample_interval": 1000,
            "distinct_values_per_label": {"job": 10, "region": 4, "instance": 1000,
                "user_id": user_ids}}}
    }))
    .unwrap();
    let schema = Schema::new(vec![
        Field::new("ts", FieldDataType::Plain(DataType::Timestamp), false),
        Field::new("job", FieldDataType::Plain(DataType::Utf8), false),
        Field::new("region", FieldDataType::Plain(DataType::Utf8), false),
        Field::new("instance", FieldDataType::Plain(DataType::Utf8), false),
        Field::new("user_id", FieldDataType::Plain(DataType::Float64), false),
        Field::new("value", FieldDataType::Plain(DataType::Float64), false),
    ]);
    (data, schema)
}

/// The CPU operations per input row a query-time hash aggregate of
/// `measures` grouped by `keys` charges over [`sql_rows_of_t`]'s 300,000
/// rows.
fn sql_aggregate_operations_per_row(
    keys: Vec<usize>,
    measures: Vec<asap_types::ir::operator::AggIntent>,
    user_ids: u64,
) -> f64 {
    let settings = CostInputs::default();
    let (data, schema) = sql_rows_of_t(user_ids);
    let range = PhysicalASAPDAGNode {
        output_schema: schema,
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(300)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let mut rows = raw_rows(&range, "t", 300_000, 300_000);
    rows.output_schema = &range.output_schema;
    rows.output_facts.unchanged_columns = ["job", "region", "instance", "user_id", "value"].into();
    let names = measures.iter().map(|_| String::new()).collect();
    let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::by(keys)),
        measures: measures.into_iter().map(Slot::Value).collect(),
        output_names: names,
        filters: vec![],
        having: None,
        child: 0,
    }));
    let usage = node_resource_usage_and_cost(
        &aggregate,
        &[rows],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    usage.cpu_ops_per_second / 300_000.0
}

/// A SQL hash aggregate pays per row for each grouping key beyond the
/// first and for each measure, as measured on the executor (300,000 rows
/// of 1,000 groups, 100 rows per group per raw batch, so the group visits
/// are negligible): `GROUP BY job, instance` costs 34.0 ns per row more
/// than `GROUP BY instance`, `GROUP BY job, region, instance` 50.4 more,
/// and `MAX, MIN, SUM, COUNT` 11.9 more than `MAX` alone. Charged 15 per
/// key and 3 per measure, the second and third keys were 0.44x and 0.60x
/// their measured cost.
#[test]
fn a_hash_aggregate_pays_each_further_key_and_measure_as_measured() {
    use asap_types::ir::operator::AggIntent;
    let max = || vec![AggIntent::Max { col: Some(5) }];
    let four = || {
        vec![
            AggIntent::Max { col: Some(5) },
            AggIntent::Min { col: Some(5) },
            AggIntent::Sum { col: Some(5) },
            AggIntent::Count,
        ]
    };
    let one_key = sql_aggregate_operations_per_row(vec![3], max(), 1);
    for (charged, measured, what) in [
        (
            sql_aggregate_operations_per_row(vec![1, 3], max(), 1) - one_key,
            34.0,
            "a second key",
        ),
        (
            sql_aggregate_operations_per_row(vec![1, 2, 3], max(), 1) - one_key,
            50.4,
            "two more keys",
        ),
        (
            sql_aggregate_operations_per_row(vec![3], four(), 1) - one_key,
            11.9,
            "three more measures",
        ),
    ] {
        assert!(
            (0.8..=1.25).contains(&(charged / measured)),
            "{what}: charged {charged:.1} ns per row more, measured {measured}"
        );
    }
}

/// An exact `COUNT(DISTINCT user_id)` over 300,000 rows interns each value
/// in a table of every distinct value read, then keeps each group's
/// (group, value) pairs: its time per row grows with the distinct values.
/// Measured on the executor with one group: 115 ns per row over 10,000
/// distinct users and 589 over 1,000,000 (259,000 of them among the rows);
/// charged 18 at both.
#[test]
fn an_exact_distinct_count_costs_more_per_row_with_more_distinct_values() {
    use asap_types::ir::operator::AggIntent;
    for (user_ids, measured) in [(10_000, 115.0), (1_000_000, 589.0)] {
        let charged = sql_aggregate_operations_per_row(
            vec![],
            vec![AggIntent::Cardinality { cols: vec![4] }],
            user_ids,
        );
        assert!(
            (0.75..=1.33).contains(&(charged / measured)),
            "{user_ids} distinct: charged {charged:.1} ns per row, measured {measured}"
        );
    }
}

/// A grouped exact `COUNT(DISTINCT user_id)` pays its grouping key and its
/// group visits once: its own terms were fitted with them fixed at their
/// constants. Measured on the executor over 300,000 rows by `job` (10
/// groups): 60.2 ns per row of 100 distinct users and 81.3 of 1,000. With
/// the key and the visits also inside the count's fitted constant, they
/// were charged 83 and 97, 1.38x and 1.19x. The count's terms are fitted
/// to within 0.76–1.32x of 119 measured counts, so the bound is that
/// range: they are charged 80 and 82. The bound is wider than 0.8–1.25
/// because the 100-user point is noisy: over the same 300,000 rows of 100
/// users, the count by `job` takes 60.2 ns per row and the one by `region`
/// (4 groups) 86.1, 1.43x apart at the same values, and the four grouped counts
/// over 100 values span 60–92. Every count under 1,000 values is charged
/// as at 1,000, so the 60.2 point is charged 1.33x, near the bound.
#[test]
fn a_grouped_exact_distinct_count_pays_its_key_and_visits_once() {
    use asap_types::ir::operator::AggIntent;
    for (user_ids, measured) in [(100, 60.2), (1_000, 81.3)] {
        let charged = sql_aggregate_operations_per_row(
            vec![1],
            vec![AggIntent::Cardinality { cols: vec![4] }],
            user_ids,
        );
        assert!(
            (0.75..=1.35).contains(&(charged / measured)),
            "by job of {user_ids} users: charged {charged:.1} ns per row, measured {measured}"
        );
    }
}

/// The CPU operations per input row a query-time exact
/// `COUNT(DISTINCT user_id)` grouped by `keys` charges over `rows` rows of
/// `http` (10,000 series at one row per second each, so the rows span
/// `rows` ÷ 10,000 s; `region` takes 10 values, `service` 100 and
/// `instance` 10,000). `user_ids` declares the distinct `user_id`s and
/// `max_distinct_per_evaluation` the source's bound on each group's distinct
/// count; either may be absent.
fn http_distinct_count_operations_per_row(
    keys: Vec<usize>,
    rows: u64,
    user_ids: Option<u64>,
    max_distinct_per_evaluation: Option<u64>,
) -> f64 {
    use asap_types::ir::operator::AggIntent;
    use asap_types::ir::schema::DataType;
    let settings = CostInputs::default();
    let mut labels = serde_json::json!({"region": 10, "service": 100, "instance": 10_000});
    if let Some(user_ids) = user_ids {
        labels["user_id"] = user_ids.into();
    }
    let mut source = serde_json::json!({"series_count": 10_000, "sample_interval": 1000,
        "distinct_values_per_label": labels});
    if let Some(bound) = max_distinct_per_evaluation {
        source["max_distinct_per_evaluation"] = bound.into();
    }
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 10_000.0}},
        "sources": {"http": source}
    }))
    .unwrap();
    let schema = Schema::new(
        [
            ("ts", DataType::Timestamp),
            ("region", DataType::Utf8),
            ("service", DataType::Utf8),
            ("instance", DataType::Utf8),
            ("user_id", DataType::Float64),
        ]
        .map(|(name, dtype)| Field::new(name, FieldDataType::Plain(dtype), false))
        .to_vec(),
    );
    let range = PhysicalASAPDAGNode {
        output_schema: schema,
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(rows / 10_000)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let mut input = raw_rows(&range, "http", rows, rows / 10);
    input.output_schema = &range.output_schema;
    input.output_facts.unchanged_columns = ["region", "service", "instance", "user_id"].into();
    let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::by(keys)),
        measures: vec![Slot::Value(AggIntent::Cardinality { cols: vec![4] })],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: 0,
    }));
    let usage = node_resource_usage_and_cost(
        &aggregate,
        &[input],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    usage.cpu_ops_per_second / rows as f64
}

/// An exact `COUNT(DISTINCT user_id)` looks each row's value up in a table
/// of every distinct value read, then its (group, value) pair in a set of
/// every pair kept: a lookup misses the cache once its table outgrows it,
/// so the time per row follows the values and the pairs, not the rows.
/// Measured on the executor over 12,000,000 rows of 10,000 series (10 rows
/// per series per batch, median of 3 runs on one pinned core): 1,000 users
/// by `instance` (10,000 groups, 7.0 M pairs) take 179 ns per row; 10,000
/// ungrouped 106; 1,000,000 ungrouped 381, by `service` 488 and 10,000,000
/// by (`region`, `service`) 811. Charged per square root of the values and
/// per inserted entry, they were 139, 99, 587, 665 and 1,141: 0.78x to
/// 1.54x.
#[test]
fn an_exact_distinct_count_costs_per_value_and_pair_it_looks_up() {
    for (keys, user_ids, measured) in [
        (vec![3], 1_000, 179.1),
        (vec![], 10_000, 106.2),
        (vec![], 1_000_000, 381.1),
        (vec![2], 1_000_000, 488.4),
        (vec![1, 2], 10_000_000, 811.3),
    ] {
        let charged =
            http_distinct_count_operations_per_row(keys.clone(), 12_000_000, Some(user_ids), None);
        assert!(
            (0.8..=1.25).contains(&(charged / measured)),
            "by {keys:?} of {user_ids} users: charged {charged:.1} ns per row, measured {measured}"
        );
    }
}

/// `max_distinct_per_evaluation` bounds the distinct items of each group,
/// so a grouped count's table of every distinct value may hold that bound
/// times the groups: 10,000 `instance`s of 1,000 users each are 10,000,000
/// users. A workload whose users are shared across the groups declares the
/// column-wide `distinct_values_per_label`, which caps the table instead.
/// `COUNT(DISTINCT user_id)` by `instance` over 120,000,000 rows of
/// 1,000,000 users at most, with the per-group bound also 1,000,000, is
/// charged as over the 1,000,000 declared values; with the per-group bound
/// alone, as over the rows read (1,000,000 × 10,000 is more).
#[test]
fn an_exact_distinct_count_reads_at_most_its_column_s_declared_distinct_values() {
    let declared_and_bounded = http_distinct_count_operations_per_row(
        vec![3],
        120_000_000,
        Some(1_000_000),
        Some(1_000_000),
    );
    let declared =
        http_distinct_count_operations_per_row(vec![3], 120_000_000, Some(1_000_000), None);
    let bounded =
        http_distinct_count_operations_per_row(vec![3], 120_000_000, None, Some(1_000_000));
    assert!(
        (declared_and_bounded - declared).abs() < 1e-9 * declared,
        "declared and bounded {declared_and_bounded:.1} ns per row, declared {declared:.1}"
    );
    assert!(
        bounded > declared,
        "bounded per group {bounded:.1} ns per row, declared {declared:.1}"
    );
}

/// A KMV state compares each row's hash with the hashes it retains until
/// it holds `k` of them, then only hashes below its largest
/// (`asap_sketchlib`'s duplicate check). Over 300,000 rows of 100,000
/// distinct `user_id`s, one state at k = 4,323 fills early and measures
/// 329 ns per row; four states by `region` at k = 26,656 (75,000 rows
/// each) stay below `k` for most rows and measure 8,357 (median of 3
/// runs of 3). Charged a fixed 48 per row, the grouped build looked
/// cheaper than an exact distinct count it measures 25x more than.
#[test]
fn a_kmv_build_costs_per_retained_hash_it_compares() {
    use asap_types::summary_type::SketchAlgorithm;
    let settings = CostInputs::default();
    let (data, schema) = sql_rows_of_t(100_000);
    let range = PhysicalASAPDAGNode {
        output_schema: schema,
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(300)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    for (keys, k, measured) in [(vec![], 4_323, 329.0), (vec![2], 26_656, 8_357.0)] {
        let mut rows = raw_rows(&range, "t", 300_000, 300_000);
        rows.output_schema = &range.output_schema;
        rows.output_facts.unchanged_columns =
            ["job", "region", "instance", "user_id", "value"].into();
        let build = PhysicalASAPDAGNode {
            parameters: Some(SketchParams::Kmv { k }),
            ..node(Payload::ASAP(ASAPOp::SummaryAgg {
                child: 0,
                summary_type: FieldDataType::Sketch(SketchAlgorithm::KMV),
                input: SummaryUpdate::column(ColumnRef::Named("user_id".into())),
                reduction: Reduction::by(keys.clone()),
                filter: None,
            }))
        };
        let usage = node_resource_usage_and_cost(
            &build,
            &[rows],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let charged = usage.cpu_ops_per_second / 300_000.0;
        assert!(
            (0.75..=1.33).contains(&(charged / measured)),
            "k = {k}, keys {keys:?}: charged {charged:.1} ns per row, measured {measured}"
        );
    }
}

/// The cost detail of an `algorithm` sketch over `user_id` (`parameters`), built by a
/// `SummaryAgg` or, with `chain`, a 60 s tumbling-window chain, from
/// 300,000 rows of a 5 min time range over 100,000 users.
fn user_id_sketch_detail(
    parameters: SketchParams,
    algorithm: asap_types::summary_type::SketchAlgorithm,
    chain: bool,
) -> String {
    let settings = CostInputs::default();
    let (data, schema) = sql_rows_of_t(100_000);
    let range = PhysicalASAPDAGNode {
        output_schema: schema,
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(300)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let mut rows = raw_rows(&range, "t", 300_000, 300_000);
    rows.output_schema = &range.output_schema;
    rows.output_facts.unchanged_columns = ["job", "region", "instance", "user_id", "value"].into();
    let summary_type = FieldDataType::Sketch(algorithm);
    let input = SummaryUpdate::column(ColumnRef::Named("user_id".into()));
    let reduction = Reduction::by(vec![]);
    let build = PhysicalASAPDAGNode {
        parameters: Some(parameters),
        ..node(Payload::ASAP(if chain {
            ASAPOp::SummaryTumblingWindowChain {
                child: 0,
                summary_type,
                input,
                reduction,
                filter: None,
                tumbling_window_width_ms: 60_000,
            }
        } else {
            ASAPOp::SummaryAgg {
                child: 0,
                summary_type,
                input,
                reduction,
                filter: None,
            }
        }))
    };
    node_resource_usage_and_cost(
        &build,
        &[rows],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap()
    .cost
    .detail
}

/// An operation count prints to three decimals without trailing zeros:
/// whole counts as before, fractional ones with their value, float noise
/// hidden.
#[test]
fn an_operation_count_prints_to_three_decimals() {
    assert_eq!(operations_text(121.0), "121");
    assert_eq!(operations_text(304.925_613_569_675_9), "304.926");
    assert_eq!(operations_text(69.999_933_338_068_93), "70");
    assert_eq!(operations_text(14.700_000_000_000_001), "14.7");
    assert_eq!(operations_text(0.3), "0.3");
}

/// A build's detail prints its fractional operations per row (a KMV's
/// compared hashes) through `operations_text`, not in full.
#[test]
fn a_build_detail_prints_its_operations_per_row_to_three_decimals() {
    use asap_types::summary_type::SketchAlgorithm;
    let detail = user_id_sketch_detail(SketchParams::Kmv { k: 4_323 }, SketchAlgorithm::KMV, false);
    assert!(detail.contains("300000 rows x 304.926 ops"), "{detail}");
}

/// A tumbling-window chain's detail prints its operations per row the same
/// way.
#[test]
fn a_chain_detail_prints_its_operations_per_row_to_three_decimals() {
    use asap_types::summary_type::SketchAlgorithm;
    let detail = user_id_sketch_detail(SketchParams::Kmv { k: 4_323 }, SketchAlgorithm::KMV, true);
    assert!(detail.contains("300000 rows x 714.976 ops"), "{detail}");
}

/// A Count-Min state's allocation, 7 counters at 2.1 operations each, is
/// 14.700000000000001 in floating point and prints as 14.7.
#[test]
fn a_state_allocation_prints_to_three_decimals() {
    use asap_types::summary_type::SketchAlgorithm;
    let detail = user_id_sketch_detail(
        SketchParams::Cms { width: 7, depth: 1 },
        SketchAlgorithm::CountMinSketch,
        false,
    );
    assert!(
        detail.contains(", 14.7 ops to allocate each state"),
        "{detail}"
    );
}

/// A KMV build's time per row, measured on the executor (median of 3 runs
/// on one pinned core) over `user_id`s drawn from 1,000,000 values, in 10
/// states by `job` and 1,000 by `instance`, from 1,200 to 60,000 rows per
/// state at k = 1,081 to 106,263. Charged 65 per row and 0.5 per compared
/// hash, these builds were charged 0.62–0.84 of their time: 400 states at
/// k = 4,323 over 60,000 rows each were charged 553 ns per row and
/// measure 712.
#[test]
fn a_kmv_build_charges_its_measured_time_per_row() {
    use asap_types::summary_type::SketchAlgorithm;
    let settings = CostInputs::default();
    let (data, schema) = sql_rows_of_t(1_000_000);
    let range = PhysicalASAPDAGNode {
        output_schema: schema,
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(300)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    // (grouping keys, input rows, k, measured ns per row)
    for (keys, rows, k, measured) in [
        (vec![1], 600_000, 1_081, 176.4),
        (vec![1], 600_000, 4_323, 733.6),
        (vec![1], 120_000, 26_656, 3_611.3),
        (vec![3], 1_200_000, 4_323, 513.0),
        (vec![3], 12_000_000, 4_323, 1_645.4),
        (vec![3], 12_000_000, 106_263, 3_911.4),
    ] {
        let mut input = raw_rows(&range, "t", rows, 300_000);
        input.output_schema = &range.output_schema;
        input.output_facts.unchanged_columns =
            ["job", "region", "instance", "user_id", "value"].into();
        let build = PhysicalASAPDAGNode {
            parameters: Some(SketchParams::Kmv { k }),
            ..node(Payload::ASAP(ASAPOp::SummaryAgg {
                child: 0,
                summary_type: FieldDataType::Sketch(SketchAlgorithm::KMV),
                input: SummaryUpdate::column(ColumnRef::Named("user_id".into())),
                reduction: Reduction::by(keys.clone()),
                filter: None,
            }))
        };
        let usage = node_resource_usage_and_cost(
            &build,
            &[input],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let charged = usage.cpu_ops_per_second / rows as f64;
        assert!(
            (0.8..=1.25).contains(&(charged / measured)),
            "k = {k}, keys {keys:?}, {rows} rows: charged {charged:.1} ns per row, \
             measured {measured}"
        );
    }
}

/// A KMV merge's time per input state, measured on the executor's
/// `SummaryMerge` over stored KMV states (median of 3 runs on one pinned
/// core): states of `user_id`s drawn from 1,000,000 values (or 20,000),
/// merged 5 per group (a 5-minute range of 1-minute windows) and 10 to 200
/// per group (a rollup), at k = 1,081 to 106,263. Charged 65 per hash and
/// 0.5 per compared hash, every hash taken as distinct, these merges were
/// charged 0.87x to 4.9x their time: 200 states per group of 1,200 rows
/// each at k = 1,081 were charged 88,151 ns per state and measure 18,109.
/// States of 20,000 users share many hashes, and each shared one walks
/// until it finds itself.
#[test]
fn a_kmv_merge_charges_its_measured_time_per_state() {
    use crate::node::operations_per_unit::merge_terms_per_state;
    // (k, input states per group, rows each state folds, distinct users,
    // measured ns per state)
    for (k, states, rows, users, measured) in [
        (4_323, 5, 12_000, 1_000_000, 3_115_412.0),
        (1_081, 200, 1_200, 1_000_000, 18_109.0),
        (26_656, 50, 12_000, 1_000_000, 22_587_600.0),
        (106_263, 10, 12_000, 1_000_000, 299_052_000.0),
        (4_323, 200, 60_000, 1_000_000, 361_479.0),
        (4_323, 10, 60_000, 20_000, 3_330_600.0),
    ] {
        let parameters = SketchParams::Kmv { k };
        let input_rows = StateInputRows {
            folded_rows_per_state: Some((rows) as f64),
            distinct_values: Some(users),
            ..StateInputRows::UNKNOWN
        };
        let charged = merge_terms_per_state(
            StateFamily::Sketch(&parameters),
            0,
            0,
            Some(input_rows),
            states,
        )
        .operations();
        assert!(
            (0.8..=1.25).contains(&(charged / measured)),
            "k = {k}, {states} states per group of {rows} rows of {users} users: charged \
             {charged:.0} ns per state, measured {measured}"
        );
    }
}

/// A KMV state whose rows are unknown (built at ingestion) retains at most
/// the distinct values its column takes: merging states of 500 users at
/// k = 4,323 is charged as states that folded all 500, not 4,323 hashes
/// each.
#[test]
fn a_kmv_merge_of_states_with_unknown_rows_retains_at_most_the_column_s_values() {
    use crate::node::operations_per_unit::merge_terms_per_state;
    let parameters = SketchParams::Kmv { k: 4_323 };
    let charge = |rows_per_state: Option<u64>, distinct_values| {
        merge_terms_per_state(
            StateFamily::Sketch(&parameters),
            0,
            0,
            Some(StateInputRows {
                folded_rows_per_state: rows_per_state.map(|rows: u64| rows as f64),
                distinct_values,
                ..StateInputRows::UNKNOWN
            }),
            10,
        )
        .operations()
    };
    let unknown_rows = charge(None, Some(500));
    let all_values_folded = charge(Some(1_000_000), Some(500));
    assert!(
        (unknown_rows / all_values_folded - 1.0).abs() < 1e-6,
        "unknown rows {unknown_rows:.0}, every value folded {all_values_folded:.0}"
    );
    assert!(unknown_rows < charge(None, None) / 8.0);
}

/// A rollup merge of KMV states updates each group's state with every hash
/// each input state retains (`asap_sketchlib`'s merge), so it compares
/// those hashes with the ones the group's state already retains. Measured
/// on the executor: 1,000 states by (region, service) at k = 106,263, each
/// built from 12,000 rows of 1,000,000 distinct users, merged into 100
/// groups by service take 299 s (299 ms per state, median of 3 runs on
/// one pinned core). Charged per byte of state, they were 0.1 s.
#[test]
fn a_kmv_rollup_merge_costs_per_hash_it_inserts() {
    use asap_types::ir::schema::DataType;
    use asap_types::summary_type::SketchAlgorithm;
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 2_000_000.0}},
        "sources": {"http": {"distinct_values_per_label": {"service": 100, "region": 10}}}
    }))
    .unwrap();
    let parameters = SketchParams::Kmv { k: 106_263 };
    let rows = StateInputRows {
        folded_rows_per_state: Some((12_000) as f64),
        non_negative: false,
        value_magnitude_range: None,
        distinct_values: Some(1_000_000),
    };
    let state_bytes = crate::node::state_bytes::sketch_state_bytes(&parameters, rows);
    let build = PhysicalASAPDAGNode {
        parameters: Some(parameters.clone()),
        output_schema: Schema::new(vec![
            Field::new("region", FieldDataType::Plain(DataType::Utf8), false),
            Field::new("service", FieldDataType::Plain(DataType::Utf8), false),
            Field::new("state", FieldDataType::Sketch(SketchAlgorithm::KMV), false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KMV),
            input: SummaryUpdate::column(ColumnRef::Named("user_id".into())),
            reduction: Reduction::by(vec![0, 1]),
            filter: None,
        }))
    };
    let states = ProducerOutput {
        payload: &build.payload,
        output_schema: &build.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 1_000 * (state_bytes + 32),
            },
            sources: BTreeSet::from(["http"]),
            family: StateFamily::Sketch(&parameters),
            unchanged_columns: ["region", "service"].into(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: Some(rows),
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let rollup = PhysicalASAPDAGNode {
        parameters: Some(parameters.clone()),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: Some(vec![1]),
        }))
    };
    let usage = node_resource_usage_and_cost(
        &rollup,
        &[states],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 100);
    let charged_s = usage.work_ms_per_execution / 1_000.0;
    assert!(
        (0.8..=1.25).contains(&(299.0 / charged_s)),
        "charged {charged_s:.1} s, measured 299"
    );
}

/// A rollup merges every state its keys put in one group, even when the
/// estimates give it as many groups as states: with no declared label
/// values, KMV states by (region, service) and their rollup by `service`
/// both estimate 1,000 groups, yet each service's states merge into one.
/// Only a merge that keeps its input's groups (no `group_by`, or the
/// input's own keys) passes one state per group through.
#[test]
fn a_rollup_merges_its_states_when_its_group_estimate_ties_its_input() {
    use asap_types::ir::schema::DataType;
    use asap_types::summary_type::SketchAlgorithm;
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 2_000_000.0}},
        "sources": {"http": {}}
    }))
    .unwrap();
    let parameters = SketchParams::Kmv { k: 26_656 };
    let rows = StateInputRows {
        folded_rows_per_state: Some((12_000) as f64),
        non_negative: false,
        value_magnitude_range: None,
        distinct_values: None,
    };
    let state_bytes = crate::node::state_bytes::sketch_state_bytes(&parameters, rows);
    let build = PhysicalASAPDAGNode {
        parameters: Some(parameters.clone()),
        output_schema: Schema::new(vec![
            Field::new("region", FieldDataType::Plain(DataType::Utf8), false),
            Field::new("service", FieldDataType::Plain(DataType::Utf8), false),
            Field::new("state", FieldDataType::Sketch(SketchAlgorithm::KMV), false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KMV),
            input: SummaryUpdate::column(ColumnRef::Named("user_id".into())),
            reduction: Reduction::by(vec![0, 1]),
            filter: None,
        }))
    };
    let states = ProducerOutput {
        payload: &build.payload,
        output_schema: &build.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 1_000 * (state_bytes + 32),
            },
            sources: BTreeSet::from(["http"]),
            family: StateFamily::Sketch(&parameters),
            unchanged_columns: ["region", "service"].into(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: Some(rows),
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let merge_ms = |group_by: Option<Vec<usize>>| {
        let merge = PhysicalASAPDAGNode {
            parameters: Some(parameters.clone()),
            ..node(Payload::ASAP(ASAPOp::SummaryMerge {
                children: vec![0],
                group_by,
            }))
        };
        let usage = node_resource_usage_and_cost(
            &merge,
            std::slice::from_ref(&states),
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        assert_eq!(
            usage.output_facts.statistics.rows, 1_000,
            "{}",
            usage.cost.detail
        );
        usage.work_ms_per_execution
    };
    let kept_groups_ms = merge_ms(None);
    assert_eq!(merge_ms(Some(vec![0, 1])), kept_groups_ms);
    assert_eq!(merge_ms(Some(vec![1, 0])), kept_groups_ms);
    let rollup_ms = merge_ms(Some(vec![1]));
    assert!(
        rollup_ms > 100.0 * kept_groups_ms,
        "rollup charged {rollup_ms:.3} ms, a pass-through {kept_groups_ms:.3} ms"
    );
}

/// A query-time node holds its state only
/// while it computes: bytes × its work per execution × its executions
/// per second, with no query latency. A KLL state of 2 MB whose own
/// work takes 3 ms, run 0.1 times per second, holds 2,000,000 × 0.003 ×
/// 0.1 = 600 byte·s per second; here, a `OneEvaluation` merge run 0.1
/// times per second.
#[test]
fn query_time_memory_is_held_only_while_the_node_computes() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let input = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let states = ProducerOutput {
        payload: &input.payload,
        output_schema: &input.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 5_000,
                bytes: 80_000,
            },
            sources: BTreeSet::new(),
            family: StateFamily::Exact(&ExactKind::Sum),
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let merge = PhysicalASAPDAGNode {
        lifetime: Lifetime::OneEvaluation(StorageMedium::Memory),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &merge,
        &[states],
        (1, 0.1),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let held: u64 = usage
        .cost
        .detail
        .split("holds ")
        .nth(1)
        .and_then(|rest| rest.split(' ').next())
        .and_then(|bytes| bytes.parse().ok())
        .expect("the held bytes are in the detail");
    assert!(held > 0);
    let expected = held as f64 * usage.work_ms_per_execution / 1_000.0 * 0.1;
    assert!(
        (usage.cost.memory_and_disk.average_memory_bytes - expected).abs() <= 1e-9 * expected,
        "{} vs {expected}",
        usage.cost.memory_and_disk.average_memory_bytes
    );
}

/// A query-time `Scan` keeps what its
/// `retention_ms` covers but reads, per execution, only the most its
/// consumers read (no range-evaluation span): under a `TimeRange` of 1 s
/// over 1,000 rows per second it reads 1,000 rows while it keeps
/// 3,601,000 (a 1 h range query with step 1 s over an instant
/// selector).
#[test]
fn a_query_time_scan_reads_what_its_consumers_read_and_keeps_its_retention() {
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::workload::DurationMs;
    let settings = CostInputs::default();
    let mut data = DataWorkload::sampled_every(["x".to_string()], DurationMs(1_000));
    for facts in data.sources.values_mut() {
        facts.series_count = Some(1_000);
    }
    let scan = PhysicalASAPDAGNode {
        retention_ms: Some(3_601_000),
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ]),
        ..node(Payload::NonASAP(NonASAPOp::Scan {
            source: Source::TimeSeries { metric: "x".into() },
            predicates: vec![],
            schema: Schema::default(),
        }))
    };
    let instant = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(1)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    // The scan (0) read by the range (1).
    struct ScanReadByRange<'a>([&'a PhysicalASAPDAGNode; 2]);
    impl TimeIndexedPlan for ScanReadByRange<'_> {
        type Node = usize;
        type Child = usize;
        fn readers_of(&self, node: usize) -> Vec<usize> {
            if node == 0 {
                vec![1]
            } else {
                vec![]
            }
        }
        fn inputs_of(&self, node: usize) -> Vec<usize> {
            if node == 1 {
                vec![0]
            } else {
                vec![]
            }
        }
        fn input_time_access(&self, node: usize) -> InputTimeAccess {
            let node = self.0[node];
            InputTimeAccess::of(&node.payload, ExecutionTiming::QueryTime, node.lifetime)
        }
        fn current_time_read_needs_every_row(&self, node: usize) -> bool {
            node == 0
        }
        fn operator_of(&self, node: usize) -> &Payload {
            &self.0[node].payload
        }
    }
    let read_ms = read_back_ms(&ScanReadByRange([&scan, &instant]), 0, |_| 0);
    assert_eq!(read_ms, Some(1_000));
    let usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        read_ms,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 1_000);
    let (_, kept_bytes) = usage.raw_scan.expect("a query-time scan keeps raw data");
    assert_eq!(
        kept_bytes,
        (usage.output_facts.statistics.bytes * 3_601) as f64
    );
}

/// A view materialized across evaluations without a retention is read
/// unbounded (here `sum_over_time(m[5m] offset -5m)`: a `TimeShift` by
/// -5 m over the arriving rows, which no retention covers), so nothing
/// bounds what it keeps and it cannot be installed: it is not costed,
/// rather than charged for one output and selected as the cheapest.
#[test]
fn a_view_without_retention_is_not_costed() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let scan = node(Payload::NonASAP(NonASAPOp::Scan {
        source: Source::TimeSeries { metric: "m".into() },
        predicates: vec![],
        schema: Schema::default(),
    }));
    let one_second_of_rows = ProducerOutput {
        payload: &scan.payload,
        output_schema: &scan.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 64_000,
            },
            sources: BTreeSet::new(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let shift = PhysicalASAPDAGNode {
        output_state: ExecutionDataState::INGESTION_ROWS,
        lifetime: Lifetime::AcrossEvaluations(StorageMedium::Memory),
        retention_ms: None,
        ..node(Payload::NonASAP(NonASAPOp::TimeShift {
            shift: asap_types::ir::operator::arguments::TimeShift {
                offset_ms: -300_000,
                at: None,
            },
            child: 0,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &shift,
        std::slice::from_ref(&one_second_of_rows),
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    );
    assert!(matches!(
        usage,
        Err(AnalyticalCostError::MissingOrZero("retention_ms"))
    ));
}

/// A view over an ingestion-time chain of 60 s windows is refreshed once
/// per chain window, not once per second: `TimeShift(1h)` over the chain
/// is refreshed on the chain's 60 s window (its refresh window,
/// `RefreshWindow::computed_from`, is the chain's), and,
/// retained for 1 h 5 m (its 5-minute reader and its offset), keeps 65
/// windows' outputs and the one being built, as many as the chain below
/// it, not 3,901 seconds' worth.
#[test]
fn a_view_over_an_ingestion_time_chain_keeps_one_output_per_chain_window() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let chain = node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: 0,
        summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
        tumbling_window_width_ms: 60_000,
    }));
    let shift = PhysicalASAPDAGNode {
        id: 1,
        output_state: ExecutionDataState::INGESTION_ROWS,
        lifetime: Lifetime::AcrossEvaluations(StorageMedium::Memory),
        retention_ms: Some(3_900_000),
        ..node(Payload::NonASAP(NonASAPOp::TimeShift {
            shift: asap_types::ir::operator::arguments::TimeShift {
                offset_ms: 3_600_000,
                at: None,
            },
            child: 0,
        }))
    };
    let window_ms = Some(60_000);
    let one_window_of_states = ProducerOutput {
        payload: &chain.payload,
        output_schema: &chain.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 16_000,
            },
            sources: BTreeSet::new(),
            family: StateFamily::Exact(&ExactKind::Sum),
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: Some(60_000),
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let usage = node_resource_usage_and_cost(
        &shift,
        &[one_window_of_states],
        (1, 1.0),
        window_ms,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.cost.memory_and_disk.peak_memory_bytes, 16_000 * 66);
}

/// The bytes of a DDSketch state at α = 0.01 built over `column` of the
/// 600 rows `producer` emits from `source`, which passes on
/// `unchanged_columns` unchanged.
fn ddsketch_state_bytes(
    data: &DataWorkload,
    producer: Payload,
    source: &str,
    column: &str,
    unchanged_columns: BTreeSet<&str>,
) -> u64 {
    ddsketch_build_cost(data, producer, source, column, unchanged_columns).0
}

/// [`ddsketch_state_bytes`] and the build's [`NodeCost`].
fn ddsketch_build_cost(
    data: &DataWorkload,
    producer: Payload,
    source: &str,
    column: &str,
    unchanged_columns: BTreeSet<&str>,
) -> (u64, NodeCost) {
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::summary_type::SketchAlgorithm;
    let producer = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain(column, DataType::Float64, false),
        ]),
        ..node(producer)
    };
    let build = PhysicalASAPDAGNode {
        parameters: Some(SketchParams::DDSketch { alpha: 0.01 }),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            input: SummaryUpdate::column(ColumnRef::Named(column.to_string())),
            reduction: Reduction::Reduce(GroupKeys::default()),
            filter: None,
        }))
    };
    let producer_output = ProducerOutput {
        payload: &producer.payload,
        output_schema: &producer.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 600,
                bytes: 9_600,
            },
            sources: BTreeSet::from([source]),
            family: StateFamily::None,
            unchanged_columns,
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let settings = CostInputs::default();
    let usage = node_resource_usage_and_cost(
        &build,
        &[producer_output],
        (1, 1.0),
        None,
        None,
        data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    (usage.output_facts.statistics.bytes, usage.cost)
}

/// The bytes `sketch_state_bytes` gives a DDSketch state at α = 0.01 over 600
/// rows of the given sign and magnitude range.
fn ddsketch_costed_bytes(
    non_negative: bool,
    value_magnitude_range: Option<asap_types::workload::ValueMagnitudeRange>,
) -> u64 {
    use crate::node::state_bytes::{sketch_state_bytes, StateInputRows};
    sketch_state_bytes(
        &SketchParams::DDSketch { alpha: 0.01 },
        StateInputRows {
            folded_rows_per_state: Some((600) as f64),
            non_negative,
            value_magnitude_range,
            distinct_values: None,
        },
    )
}

/// A scan of PromQL metric `metric`.
fn metric_scan(metric: &str) -> Payload {
    Payload::NonASAP(NonASAPOp::Scan {
        source: Source::TimeSeries {
            metric: metric.into(),
        },
        predicates: vec![],
        schema: Schema::default(),
    })
}

/// A data workload whose one source `source` declares `facts`.
fn declaring(source: &str, facts: asap_types::workload::SourceFacts) -> DataWorkload {
    DataWorkload {
        sources: BTreeMap::from([(source.to_string(), facts)]),
        ..DataWorkload::default()
    }
}

/// A DDSketch built over a scan's `value` is costed within its source's
/// declared `column_magnitudes` ([0.001, 10000] here), which cap and floor
/// the spread its rows are charged; undeclared, or a column its producer
/// does not pass on unchanged, within the assumed range.
#[test]
fn a_ddsketch_over_a_scan_is_costed_at_its_declared_value_magnitude_range() {
    use asap_types::workload::{SourceFacts, ValueMagnitudeRange};
    let latency = ValueMagnitudeRange {
        min_abs: 0.001,
        max_abs: 10_000.0,
    };
    let data = |range: Option<ValueMagnitudeRange>| {
        declaring(
            "latency",
            SourceFacts {
                column_magnitudes: range
                    .map(|range| ("value".to_string(), range))
                    .into_iter()
                    .collect(),
                ..SourceFacts::default()
            },
        )
    };
    let state_bytes = |data: &DataWorkload, unchanged_columns| {
        ddsketch_state_bytes(
            data,
            metric_scan("latency"),
            "latency",
            "value",
            unchanged_columns,
        )
    };
    let unchanged = || BTreeSet::from(["ts", "value"]);
    assert_eq!(
        state_bytes(&data(Some(latency)), unchanged()),
        ddsketch_costed_bytes(false, Some(latency))
    );
    assert_eq!(
        state_bytes(&data(None), unchanged()),
        ddsketch_costed_bytes(false, None)
    );
    assert_eq!(
        state_bytes(&data(Some(latency)), BTreeSet::from(["ts"])),
        ddsketch_costed_bytes(false, None)
    );
    // A stored state is charged at most the buckets its column's range
    // spans: 600 rows within a declared seven decades are charged less
    // than within the assumed nine.
    assert!(ddsketch_costed_bytes(false, Some(latency)) < ddsketch_costed_bytes(false, None));
}

/// A DDSketch over a scan of `latency` whose `value` declares no
/// `column_magnitudes` is costed over the assumed nine decades, and its
/// node cost names that assumption: the source, the column and the range
/// [1, 1e9]. The DDSketch store grows without collapsing buckets, so its α
/// holds whatever the range and the assumption is about cost only.
/// Declared, there is none.
#[test]
fn a_ddsketch_over_an_undeclared_magnitude_range_names_the_assumed_range() {
    use asap_types::workload::ValueMagnitudeRange;
    use asap_types::workload::{AssumedDataFact, DataFactAssumption, SourceFacts};
    let unchanged = || BTreeSet::from(["ts", "value"]);
    let (_, undeclared) = ddsketch_build_cost(
        &DataWorkload::default(),
        metric_scan("latency"),
        "latency",
        "value",
        unchanged(),
    );
    let assumed = AssumedDataFact {
        sources: vec!["latency".to_string()],
        assumption: DataFactAssumption::DDSketchValueMagnitudeRange {
            column: Some("value".to_string()),
            assumed_range: ValueMagnitudeRange {
                min_abs: 1.0,
                max_abs: 1e9,
            },
        },
    };
    assert_eq!(undeclared.assumed_data_facts, vec![assumed.clone()]);
    assert!(!assumed.accuracy_target_depends_on_it());
    let declared = declaring(
        "latency",
        SourceFacts {
            column_magnitudes: BTreeMap::from([(
                "value".to_string(),
                ValueMagnitudeRange {
                    min_abs: 0.001,
                    max_abs: 10_000.0,
                },
            )]),
            ..SourceFacts::default()
        },
    );
    let (_, declared) = ddsketch_build_cost(
        &declared,
        metric_scan("latency"),
        "latency",
        "value",
        unchanged(),
    );
    assert!(declared.assumed_data_facts.is_empty());
}

/// Two sources folded into one DDSketch, one declaring its `value`'s
/// magnitudes and one not: the assumption names only the source that
/// declares none, since the union of their ranges is unknown.
#[test]
fn a_ddsketch_assumption_names_only_the_sources_that_declare_no_range() {
    use asap_types::workload::{DataFactAssumption, SourceFacts, ValueMagnitudeRange};
    let declared_range = ValueMagnitudeRange {
        min_abs: 0.001,
        max_abs: 10.0,
    };
    let data = DataWorkload {
        sources: BTreeMap::from([(
            "a".to_string(),
            SourceFacts {
                column_magnitudes: BTreeMap::from([("value".to_string(), declared_range)]),
                ..SourceFacts::default()
            },
        )]),
        ..DataWorkload::default()
    };
    let facts = ddsketch_assumed_facts_over_sources(&data, &["a", "b"]);
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].sources, vec!["b".to_string()]);
    assert!(matches!(
        facts[0].assumption,
        DataFactAssumption::DDSketchValueMagnitudeRange { .. }
    ));
}

/// The assumed facts of a DDSketch build over `value` of a producer that
/// reads every source of `sources` and passes `value` on unchanged.
fn ddsketch_assumed_facts_over_sources(
    data: &DataWorkload,
    sources: &[&str],
) -> Vec<asap_types::workload::AssumedDataFact> {
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::summary_type::SketchAlgorithm;
    let producer = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ]),
        ..node(metric_scan(sources[0]))
    };
    let build = PhysicalASAPDAGNode {
        parameters: Some(SketchParams::DDSketch { alpha: 0.01 }),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            input: SummaryUpdate::column(ColumnRef::Named("value".to_string())),
            reduction: Reduction::Reduce(GroupKeys::default()),
            filter: None,
        }))
    };
    let producer_output = ProducerOutput {
        payload: &producer.payload,
        output_schema: &producer.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 600,
                bytes: 9_600,
            },
            sources: sources.iter().copied().collect(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::from(["ts", "value"]),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            state_input_rows: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let settings = CostInputs::default();
    node_resource_usage_and_cost(
        &build,
        &[producer_output],
        (1, 1.0),
        None,
        None,
        data,
        &settings,
        &[],
        None,
    )
    .unwrap()
    .cost
    .assumed_data_facts
}

/// A DDSketch over a SQL table's `latency` column that the table declares
/// non-negative keeps one store: the sign is read for the folded column,
/// not for a PromQL `value`. Undeclared, it keeps both stores.
#[test]
fn a_ddsketch_over_a_sql_column_declared_non_negative_keeps_one_store() {
    use asap_types::stages::ValueSign;
    use asap_types::workload::SourceFacts;
    let table_scan = || {
        Payload::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: "requests".into(),
            },
            predicates: vec![],
            schema: Schema::default(),
        })
    };
    let declared = declaring(
        "requests",
        SourceFacts {
            column_signs: BTreeMap::from([("latency".to_string(), ValueSign::NonNegative)]),
            ..SourceFacts::default()
        },
    );
    let state_bytes = |data: &DataWorkload| {
        ddsketch_state_bytes(
            data,
            table_scan(),
            "requests",
            "latency",
            BTreeSet::from(["ts", "latency"]),
        )
    };
    assert_eq!(state_bytes(&declared), ddsketch_costed_bytes(true, None));
    assert_eq!(
        state_bytes(&DataWorkload::default()),
        ddsketch_costed_bytes(false, None)
    );
    assert!(ddsketch_costed_bytes(true, None) < ddsketch_costed_bytes(false, None));
}

/// A DDSketch over a filter on a scan of a source declared non-negative
/// keeps one store: the filter passes `value` on unchanged. A producer
/// that computes `value` (not among its unchanged columns) keeps both.
#[test]
fn a_ddsketch_over_a_filter_on_a_non_negative_scan_keeps_one_store() {
    use asap_types::ir::scalar::{Predicate, ScalarExpr, ScalarValue};
    use asap_types::stages::ValueSign;
    use asap_types::workload::SourceFacts;
    let filter = || {
        Payload::NonASAP(NonASAPOp::Filter {
            pred: Predicate(ScalarExpr::Literal(ScalarValue::Boolean(true))),
            child: 0,
        })
    };
    let data = declaring(
        "latency",
        SourceFacts {
            column_signs: BTreeMap::from([("value".to_string(), ValueSign::NonNegative)]),
            ..SourceFacts::default()
        },
    );
    let state_bytes = |unchanged_columns| {
        ddsketch_state_bytes(&data, filter(), "latency", "value", unchanged_columns)
    };
    assert_eq!(
        state_bytes(BTreeSet::from(["ts", "value"])),
        ddsketch_costed_bytes(true, None)
    );
    assert_eq!(
        state_bytes(BTreeSet::from(["ts"])),
        ddsketch_costed_bytes(false, None)
    );
}

/// A counter's `value` is non-negative unless the source declares another
/// sign for it: a counter `requests_total` declaring `{"value": "unknown"}`
/// keeps both stores, the sign the memo gives its `Scan` too. Without the
/// declaration it keeps one store.
#[test]
fn a_ddsketch_over_a_counter_declaring_its_value_unknown_keeps_both_stores() {
    use asap_types::stages::ValueSign;
    use asap_types::workload::{PrometheusMetricType, SourceFacts};
    let counter = |column_signs| {
        declaring(
            "requests_total",
            SourceFacts {
                metric_type: Some(PrometheusMetricType::Counter),
                column_signs,
                ..SourceFacts::default()
            },
        )
    };
    let state_bytes = |data: &DataWorkload| {
        ddsketch_state_bytes(
            data,
            metric_scan("requests_total"),
            "requests_total",
            "value",
            BTreeSet::from(["ts", "value"]),
        )
    };
    assert_eq!(
        state_bytes(&counter(BTreeMap::from([(
            "value".to_string(),
            ValueSign::Unknown
        )]))),
        ddsketch_costed_bytes(false, None)
    );
    assert_eq!(
        state_bytes(&counter(BTreeMap::new())),
        ddsketch_costed_bytes(true, None)
    );
}

/// A schema of a window's time, `state` of `state_type` and the labels
/// `labels` (strings).
fn state_schema(state_type: FieldDataType, labels: &[&str]) -> Schema {
    use asap_types::ir::schema::DataType;
    let mut fields = vec![
        Field::new(
            "window_end",
            FieldDataType::Plain(DataType::Timestamp),
            false,
        ),
        Field::new("state", state_type, false),
    ];
    fields.extend(
        labels
            .iter()
            .map(|label| Field::new(*label, FieldDataType::Plain(DataType::Utf8), false)),
    );
    Schema::new(fields)
}

/// A query-time merge of a 1h `TimeRange` over an ingestion-time chain of
/// KLL states in 10 s tumbling windows of 1,000 series sampled at 1 Hz
/// (`quantile_over_time(0.99, latency[1h])` at a 1% rank target): CPU
/// operations per second of the merge at KLL `k`.
fn kll_merge_cpu_ops(k: u32) -> f64 {
    kll_merge_cpu_ops_over(k, 10_000, 3_600)
}

/// [`kll_merge_cpu_ops`] over windows of `window_ms` and a `TimeRange` of
/// `range_s` seconds: at one execution every 10 s, the CPU operations per
/// second of a merge of `range_s` / `window_ms` states per series.
fn kll_merge_cpu_ops_over(k: u32, window_ms: u64, range_s: u64) -> f64 {
    use asap_types::ir::properties::ExecutionDataState;
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {"latency": {"series_count": 1000, "metric_type": "gauge",
            "column_signs": {"value": "non_negative"}, "sample_interval": 1000}}
    }))
    .unwrap();
    let scan_schema = Schema::default();
    let scan = node(Payload::NonASAP(NonASAPOp::Scan {
        source: Source::TimeSeries {
            metric: "latency".into(),
        },
        predicates: vec![],
        schema: scan_schema,
    }));
    let scan_output = ProducerOutput {
        payload: &scan.payload,
        output_schema: &scan.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 48_000,
            },
            sources: ["latency"].into(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let mut chain = node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child: 0,
        summary_type: FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::KLL),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
        tumbling_window_width_ms: window_ms,
    }));
    chain.output_state = ExecutionDataState::INGESTION_ROWS;
    chain.lifetime = Lifetime::AcrossEvaluations(StorageMedium::Memory);
    chain.retention_ms = Some(range_s * 1_000);
    chain.parameters = Some(SketchParams::Kll { k });
    chain.output_schema = state_schema(
        FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::KLL),
        &[asap_types::ir::schema::PROMQL_SERIES_IDENTITY],
    );
    let chain_usage = node_resource_usage_and_cost(
        &chain,
        &[scan_output],
        (1, 1.0),
        Some(window_ms),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let mut windows = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(range_s)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    windows.output_schema = chain.output_schema.clone();
    let windows_usage = node_resource_usage_and_cost(
        &windows,
        &[produced(&chain, &chain_usage)],
        (1, 0.1),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        windows_usage.output_facts.statistics.rows,
        1_000 * range_s * 1_000 / window_ms
    );
    let mut merge = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0],
        group_by: None,
    }));
    merge.parameters = Some(SketchParams::Kll { k });
    merge.output_schema = chain.output_schema.clone();
    let merge_usage = node_resource_usage_and_cost(
        &merge,
        &[produced(&windows, &windows_usage)],
        (1, 0.1),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(merge_usage.output_facts.statistics.rows, 1_000);
    merge_usage.cpu_ops_per_second
}

/// Stage 2 offers stored KLL windows of the same shape at k = 1,404 and
/// k = 547 for `quantile_over_time(0.99, latency[1h])` at a 1% rank
/// target. Merging each series' 360 windows of 10 rows measures 4.8 ms per
/// series at k = 1,404 and 1.7 ms at k = 547 in the executor, since each
/// window is merged into the group's state, which grows towards its `k`. A
/// merge charged per state alone cost both the same. The charge per series
/// is within 2x of each measurement, the merged state charged at the bytes
/// the planner gives it (17.0 KB at k = 547, where the library holds 8.9).
#[test]
fn a_kll_merge_costs_more_at_a_larger_k() {
    let small = kll_merge_cpu_ops(547);
    let large = kll_merge_cpu_ops(1_404);
    assert!(
        large > 1.5 * small,
        "k = 1,404: {large} ops/s, k = 547: {small}; measured 2.8x"
    );
    // Operations per second at one merge every 10 s, over 1,000 series, at
    // the default 1e-6 ms per operation.
    let ms_per_series = |ops_per_second: f64| ops_per_second * 10.0 / 1_000.0 * 1e-6;
    for (k, ops_per_second, measured_ms) in [(547, small, 1.7), (1_404, large, 4.8)] {
        let charged_ms = ms_per_series(ops_per_second);
        assert!(
            (0.5..=2.0).contains(&(charged_ms / measured_ms)),
            "k = {k}: charged {charged_ms:.2} ms per series, measured {measured_ms}"
        );
    }
}

/// Finalizing 1,000 exact accumulators into their output rows measures
/// 2.5 µs per group (1.8–15 over 135 nodes); charged as one row's update
/// (40 ns) it made stored windows look cheaper than a query-time
/// accumulator grouped into 10 rows.
#[test]
fn a_finalize_charges_each_group_its_measured_time() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let merged = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0],
        group_by: None,
    }));
    let merged_output = ProducerOutput {
        payload: &merged.payload,
        output_schema: &merged.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 56_000,
            },
            sources: BTreeSet::new(),
            family: StateFamily::Exact(&ExactKind::Sum),
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let finalize = node(Payload::ASAP(ASAPOp::FinalizeExactAccumulator {
        child: 0,
        counter_readout: None,
    }));
    let usage = node_resource_usage_and_cost(
        &finalize,
        &[merged_output],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert!(
        usage.work_ms_per_execution >= 1_000.0 * 2.0e-3,
        "finalize of 1,000 groups charged {} ms, measured 2.5",
        usage.work_ms_per_execution
    );
}

/// A per-series exact aggregate that carries `job` beside the series
/// identity (under `sum by (job) (sum_over_time(latency[5m]))`) measures
/// 51–77 ns per row, one carrying nothing 18–38: the carried label costs
/// 37 ns per row more.
#[test]
fn a_per_series_aggregate_charges_the_labels_it_carries() {
    use asap_types::ir::operator::AggIntent;
    use asap_types::ir::schema::{DataType, PROMQL_SERIES_IDENTITY};
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let rows = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let rows_output = ProducerOutput {
        payload: &rows.payload,
        output_schema: &rows.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 300_000,
                bytes: 300_000 * 48,
            },
            sources: BTreeSet::new(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let ms_per_row = |labels: &[&str]| {
        let mut aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::PerEntity),
            measures: vec![Slot::Value(AggIntent::Sum { col: None })],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: 0,
        }));
        let mut fields = vec![
            Field::new("ts", FieldDataType::Plain(DataType::Timestamp), false),
            Field::new("value", FieldDataType::Plain(DataType::Float64), false),
        ];
        fields.extend(
            labels
                .iter()
                .map(|label| Field::new(*label, FieldDataType::Plain(DataType::Utf8), false)),
        );
        aggregate.output_schema = Schema::new(fields);
        node_resource_usage_and_cost(
            &aggregate,
            std::slice::from_ref(&rows_output),
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap()
        .work_ms_per_execution
            / 300_000.0
    };
    let carrying_job = ms_per_row(&["job", PROMQL_SERIES_IDENTITY]);
    let carrying_nothing = ms_per_row(&[PROMQL_SERIES_IDENTITY]);
    let carried_ns = (carrying_job - carrying_nothing) * 1e6;
    assert!(
        (30.0..=45.0).contains(&carried_ns),
        "the carried job costs {carried_ns} ns per row, measured 37"
    );
}

/// A merge of few KLL states per group pays more per group than its
/// states' merges: `quantile_over_time(0.99, latency[5m])` at a 1% rank
/// target over stored 60 s windows of 1,000 series at 1 Hz merges 5
/// states of 60 rows per series, which the executor measures at 33 µs per
/// series (32 at 10,000 series), where the states' merges alone are
/// charged 14.
#[test]
fn a_kll_merge_of_few_states_charges_each_group_its_measured_time() {
    // One merge every 10 s over 1,000 series, at 1e-6 ms per operation.
    let us_per_series = kll_merge_cpu_ops_over(547, 60_000, 300) * 10.0 / 1_000.0 * 1e-3;
    assert!(
        (0.5..=2.0).contains(&(us_per_series / 33.0)),
        "charged {us_per_series:.1} µs per series, measured 33"
    );
}

/// Merging exact Max (or Min) states measures 113–153 ns per state over
/// 100 to 10,000 groups (a fit of 125 per state and 0.86 µs per group);
/// Sum and Count states measure about 230.
#[test]
fn a_max_merge_charges_its_measured_time_per_state() {
    use crate::node::operations_per_unit::merge_terms_per_state;
    for kind in [ExactKind::Max, ExactKind::Min] {
        let max = merge_terms_per_state(StateFamily::Exact(&kind), 56, 56, None, 1).operations();
        assert!((100.0..=150.0).contains(&max), "{kind:?}: {max} per state");
    }
    let sum =
        merge_terms_per_state(StateFamily::Exact(&ExactKind::Sum), 56, 56, None, 1).operations();
    assert!((200.0..=260.0).contains(&sum), "Sum: {sum} per state");
}

/// A merge over several inputs sizes each group's merged state for the
/// rows every input's states fold, not the first input's alone: over
/// 1,000 series, one input gives each series 360 KLL windows of 10 rows
/// and the other 60 windows of 100 rows, so its merged state folds
/// 3,600 + 6,000 = 9,600 rows (sized from the first input alone, 420
/// states of 10 rows: 4,200), at k = 4,000 more bytes than 4,200 rows
/// take.
#[test]
fn a_merge_over_several_inputs_sizes_its_state_for_all_of_them() {
    use crate::node::state_bytes::{sketch_state_bytes, StateInputRows};
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let k = 4_000;
    let windows = PhysicalASAPDAGNode {
        output_schema: state_schema(
            FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::KLL),
            &[asap_types::ir::schema::PROMQL_SERIES_IDENTITY],
        ),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(3_600)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let rows = StateInputRows {
        folded_rows_per_state: Some((10) as f64),
        non_negative: true,
        value_magnitude_range: None,
        distinct_values: None,
    };
    let input = ProducerOutput {
        payload: &windows.payload,
        output_schema: &windows.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 360_000,
                bytes: 360_000 * 944,
            },
            sources: BTreeSet::new(),
            family: StateFamily::Sketch(&SketchParams::Kll { k }),
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 360.0,
            chain_tumbling_window_width_ms: Some(10_000),
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: Some(rows),
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let wider = ProducerOutput {
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 60_000,
                bytes: 60_000 * 1_328,
            },
            tumbling_windows: 60.0,
            chain_tumbling_window_width_ms: Some(60_000),
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: Some(StateInputRows {
                folded_rows_per_state: Some((100) as f64),
                ..rows
            }),
            ..input.output_facts.clone()
        },
        ..input.clone()
    };
    let mut merge = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0, 1],
        group_by: None,
    }));
    merge.parameters = Some(SketchParams::Kll { k });
    merge.output_schema = windows.output_schema.clone();
    let usage = node_resource_usage_and_cost(
        &merge,
        &[input, wider],
        (1, 0.1),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 1_000);
    let merged = StateInputRows {
        folded_rows_per_state: Some((9_600) as f64),
        ..rows
    };
    assert_eq!(
        usage
            .output_facts
            .state_input_rows
            .and_then(|rows| rows.rows_per_state()),
        Some(9_600)
    );
    let from_first_alone = StateInputRows {
        folded_rows_per_state: Some((4_200) as f64),
        ..rows
    };
    assert!(
        sketch_state_bytes(&SketchParams::Kll { k }, merged)
            > sketch_state_bytes(&SketchParams::Kll { k }, from_first_alone)
    );
    assert!(
        usage.output_facts.statistics.bytes_per_row()
            > sketch_state_bytes(&SketchParams::Kll { k }, merged),
        "merged state sized for 9,600 rows"
    );
}

/// The KLL estimate of `quantile_over_time(0.99, latency[5m])` at a 1%
/// rank target (k = 547) over 1,000 series, per group, after `producer`
/// outputs states of `rows_per_state` rows each, charged `state_bytes`.
fn kll_estimate_us_per_group(producer: Payload, rows_per_state: u64, state_bytes: u64) -> f64 {
    use asap_types::summary_type::{SketchParams, SketchStatistic};
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let kll = SketchParams::Kll { k: 547 };
    let states = node(producer);
    let state_output = ProducerOutput {
        payload: &states.payload,
        output_schema: &states.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 1_000,
                bytes: 1_000 * state_bytes,
            },
            sources: BTreeSet::new(),
            family: StateFamily::Sketch(&kll),
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            // A merge leaves its states merged.
            states_last_merged: matches!(
                states.payload,
                Payload::ASAP(ASAPOp::SummaryMerge { .. })
            ),
            state_input_rows: Some(StateInputRows {
                folded_rows_per_state: Some((rows_per_state) as f64),
                non_negative: true,
                value_magnitude_range: None,
                distinct_values: None,
            }),
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let estimate = node(Payload::ASAP(ASAPOp::SummaryEstimate {
        summary_input: 0,
        query: SketchStatistic::Quantile { q: 0.99 },
    }));
    let usage = node_resource_usage_and_cost(
        &estimate,
        &[state_output],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    usage.work_ms_per_execution * 1e3 / 1_000.0
}

/// A KLL quantile sorts the items its state holds. A merge leaves each
/// level sorted, so reading a merged state measures 5.9 µs per group
/// (300 rows per series at k = 547, 1,000 series); a state built by
/// updates keeps its newest items unsorted, at most `k` of them, and
/// measures nearly the same at 300 rows per state (13.1–14.3 µs over 100
/// to 10,000 series) as at 3,000 (14.7–27.3, median 18.9). Charged per byte
/// of the state (4,844 bytes at 300 rows, 17,000 at 3,000), the 3,000-row
/// state was charged 33.1, 3x the 300-row one.
#[test]
fn a_kll_estimate_over_a_state_built_by_updates_charges_its_measured_time() {
    let merged = kll_estimate_us_per_group(
        Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }),
        300,
        4_844,
    );
    assert!(
        (0.67..=1.5).contains(&(merged / 5.9)),
        "after a merge: charged {merged:.1} µs per group, measured 5.9"
    );
    let built = |rows_per_state, state_bytes| {
        kll_estimate_us_per_group(
            Payload::ASAP(ASAPOp::SummaryAgg {
                child: 0,
                summary_type: FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::KLL),
                input: SummaryUpdate::column(ColumnRef::SampleValue),
                reduction: Reduction::PerEntity,
                filter: None,
            }),
            rows_per_state,
            state_bytes,
        )
    };
    let (few, many) = (built(300, 4_844), built(3_000, 17_000));
    for (rows, charged, measured) in [(300, few, 13.4), (3_000, many, 18.9)] {
        assert!(
            (0.67..=1.5).contains(&(charged / measured)),
            "after updates of {rows} rows: charged {charged:.1} µs per group, measured {measured}"
        );
    }
    assert!(
        many < 2.0 * few,
        "3,000 rows charged {many:.1} µs, 300 rows {few:.1}; measured 1.4x"
    );
}

// ---------------------------------------------------------------------
// `node_cost_terms`: the formula CPU split into named per-unit constants.
// "Formula CPU per execution" is `node_resource_usage_and_cost`'s
// `cpu_ops_per_second` at one execution per second.
// ---------------------------------------------------------------------

/// The formula CPU per execution of `node` under `settings`.
fn formula_cpu_per_execution<'a>(
    node: &'a PhysicalASAPDAGNode,
    producers: &[ProducerOutput<'a>],
    window_ms: Option<u64>,
    data: &DataWorkload,
    settings: &'a CostInputs,
) -> f64 {
    node_resource_usage_and_cost(
        node,
        producers,
        (1, 1.0),
        window_ms,
        None,
        data,
        settings,
        &[],
        None,
    )
    .unwrap()
    .cpu_ops_per_second
}

/// The terms of `node` at the built-in constant values.
fn charged_by_terms(terms: &crate::NodeCostTerms) -> f64 {
    terms.operations_with(crate::CostConstant::operations_per_unit)
}

/// `a`, `b` equal within `relative` of the larger.
fn assert_close(a: f64, b: f64, relative: f64, what: &str) {
    assert!(
        (a - b).abs() <= relative * a.abs().max(b.abs()),
        "{what}: {a} against {b}"
    );
}

/// [`a_grouping_visits_each_group_once_per_raw_batch_of_the_declared_width`]'s
/// query-time per-series aggregate of `measure` over 5 min of `latency`.
fn per_series_aggregate(measure: asap_types::ir::operator::AggIntent) -> PhysicalASAPDAGNode {
    node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::PerEntity),
        measures: vec![Slot::Value(measure)],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: 0,
    }))
}

/// A 5 min `TimeRange` (its producer in [`raw_rows`]).
fn five_minute_range() -> PhysicalASAPDAGNode {
    node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(300)),
        kind: TimeRangeKind::Range,
        child: 0,
    }))
}

/// A per-series `max_over_time(latency[5m])` at query time over 1,000
/// series at 1 Hz (300,000 rows) is, by hand, one hash-aggregate key and
/// one measure per row (300,000 each), 1,000 groups visited in each of 30
/// raw batches of 10 s (30,000), and 1,000 output groups; 16 + 4 = 20 per
/// row needs no rounding, and the output schema carries no label. At the
/// built-in values: 4.8 M + 1.2 M + 5.1 M + 2.5 M = 13.6 M, the formula
/// CPU (observed: 13,600,000, "20 ops per row, 30000 group visits").
#[test]
fn a_per_series_max_aggregate_is_rows_visits_and_output_groups() {
    use crate::CostConstant::*;
    use asap_types::ir::operator::AggIntent;
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let range = five_minute_range();
    let aggregate = per_series_aggregate(AggIntent::Max { col: None });
    let rows = || [raw_rows(&range, "latency", 300_000, 300_000)];
    let terms = crate::node_cost_terms(&aggregate, &rows(), None, &data, &settings).unwrap();
    assert_eq!(
        terms.units_per_constant,
        BTreeMap::from([
            (HashAggregateOperationsPerRow, 300_000.0),
            (AggregateMeasureOperationsPerRow, 300_000.0),
            (OperationsPerGroupPerRawBatch, 30_000.0),
            (OutputRowOperationsPerGroup, 1_000.0),
        ])
    );
    assert_eq!(terms.operations_without_constant, 0.0);
    assert_close(charged_by_terms(&terms), 13_600_000.0, 1e-12, "by hand");
    assert_close(
        charged_by_terms(&terms),
        formula_cpu_per_execution(&aggregate, &rows(), None, &data, &settings),
        1e-9,
        "the formula",
    );
}

/// An ingestion-time per-series KLL chain (k = 547) of 60 s windows
/// carrying `job`, over one second of 1,000 series at 1 Hz (1,000 rows):
/// 1,000 KLL updates, 1,000 arriving rows routed to their window, 100
/// group visits (1,000 groups × 1 s of a 10 s batch, at most one per
/// row), 1,000 × 1,000 / 60,000 = 16.67 states emitted per second, and
/// one carried label per row. At the built-in values: 84,000 + 14,000 +
/// 17,000 + 41,667 + 37,000 = 193,667, the formula CPU (observed:
/// 193,666.67, "1000 rows x 121 ops, 100 group visits, 16.7 states
/// emitted").
#[test]
fn an_ingestion_time_kll_chain_is_updates_routing_visits_emits_and_a_carried_label() {
    use crate::CostConstant::*;
    use asap_types::summary_type::SketchAlgorithm;
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let kll = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let scan = node(metric_scan("latency"));
    let chain = PhysicalASAPDAGNode {
        retention_ms: Some(300_000),
        output_state: ExecutionDataState::INGESTION_SUMMARY,
        output_schema: per_series_carrying_job(Some(kll.clone())),
        parameters: Some(SketchParams::Kll { k: 547 }),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: kll,
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 60_000,
        }))
    };
    let rows = || [raw_rows(&scan, "latency", 1_000, 1_000)];
    let terms = crate::node_cost_terms(&chain, &rows(), None, &data, &settings).unwrap();
    let units = &terms.units_per_constant;
    assert_eq!(units.len(), 5, "{units:?}");
    assert_eq!(units[&KllUpdateOperationsPerRow], 1_000.0);
    assert_eq!(units[&ChainOperationsPerArrivingRow], 1_000.0);
    assert_eq!(units[&OperationsPerGroupPerRawBatch], 100.0);
    assert_close(
        units[&SketchChainEmitOperationsPerState],
        1_000.0 * 1_000.0 / 60_000.0,
        1e-12,
        "states emitted",
    );
    assert_eq!(units[&CarriedLabelOperationsPerRowPerLabel], 1_000.0);
    assert_eq!(terms.operations_without_constant, 0.0);
    assert_close(
        charged_by_terms(&terms),
        84_000.0 + 14_000.0 + 17_000.0 + 2_500.0 * 1_000.0 / 60.0 + 37_000.0,
        1e-12,
        "by hand",
    );
    assert_close(
        charged_by_terms(&terms),
        formula_cpu_per_execution(&chain, &rows(), None, &data, &settings),
        1e-9,
        "the formula",
    );
}

/// The per-series aggregate of `quantile_over_time(0.99, latency[5m])`
/// (300 rows per group) sorts each group: 300,000 × log2(300) =
/// 2,468,646 units of `SortOperationsPerRowPerLevel`, beside one key and
/// one measure per row, 30,000 visits and 1,000 output groups. The
/// formula rounds its per-row operations up, 16 + 4 + 5.5 × log2(300) =
/// 65.2585 to 66; the 0.7415 × 300,000 ≈ 222,450 operations of that
/// rounding are charged without a constant, so no charge changes. Sum:
/// 300,000 × 66 + 5.1 M + 2.5 M = 27.4 M, the formula CPU (observed).
#[test]
fn a_quantile_aggregate_keeps_its_rounding_outside_the_constants() {
    use crate::CostConstant::*;
    use asap_types::ir::operator::AggIntent;
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let range = five_minute_range();
    let aggregate = per_series_aggregate(AggIntent::Quantile {
        q: Slot::Value(0.99),
        col: None,
    });
    let rows = || [raw_rows(&range, "latency", 300_000, 300_000)];
    let terms = crate::node_cost_terms(&aggregate, &rows(), None, &data, &settings).unwrap();
    let units = &terms.units_per_constant;
    assert_eq!(units.len(), 5, "{units:?}");
    let levels = 300f64.log2();
    assert_close(
        units[&SortOperationsPerRowPerLevel],
        300_000.0 * levels,
        1e-12,
        "sort units",
    );
    assert_eq!(units[&HashAggregateOperationsPerRow], 300_000.0);
    assert_eq!(units[&AggregateMeasureOperationsPerRow], 300_000.0);
    assert_eq!(units[&OperationsPerGroupPerRawBatch], 30_000.0);
    assert_eq!(units[&OutputRowOperationsPerGroup], 1_000.0);
    let rounding = (66.0 - (16.0 + 4.0 + 5.5 * levels)) * 300_000.0;
    assert_close(
        terms.operations_without_constant,
        rounding,
        1e-9,
        "rounding",
    );
    assert!((222_000.0..223_000.0).contains(&rounding), "{rounding}");
    assert_close(
        charged_by_terms(&terms),
        300_000.0 * 66.0 + 5_100_000.0 + 2_500_000.0,
        1e-9,
        "by hand",
    );
    assert_close(
        charged_by_terms(&terms),
        formula_cpu_per_execution(&aggregate, &rows(), None, &data, &settings),
        1e-9,
        "the formula",
    );
}

/// A query-time scan of 5 min of `latency` (1,000 series at 1 Hz) charges
/// `SCAN_OPERATIONS_PER_ROW` per row read: 300,000 units of
/// `ScanOperationsPerRow` (1 operation each), nothing without a constant;
/// its bytes are priced as scanned bytes, apart.
#[test]
fn a_scan_charges_each_row_it_reads_by_a_named_constant() {
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let scan = node(metric_scan("latency"));
    let terms = crate::node_cost_terms(&scan, &[], Some(300_000), &data, &settings).unwrap();
    assert_eq!(
        terms.units_per_constant,
        [(CostConstant::ScanOperationsPerRow, 300_000.0)].into()
    );
    assert_eq!(terms.operations_without_constant, 0.0);
    assert_close(
        charged_by_terms(&terms),
        formula_cpu_per_execution(&scan, &[], Some(300_000), &data, &settings),
        1e-9,
        "the formula",
    );
}

/// A scan's predicates are evaluated on each row it reads, as a filter's:
/// `FILTER_OPERATIONS_PER_ROW` per row and
/// `FILTER_OPERATIONS_PER_ROW_PER_COMPARED_VALUE` per value each row is
/// compared with (an IN-list's values, an equality's one). An
/// ingestion-time scan of `auth` under `host IN (10 values)` reads every
/// arriving row, 10,000 a second: 10,000 units of `ScanOperationsPerRow`
/// and of `FilterOperationsPerRow`, 100,000 of
/// `FilterOperationsPerRowPerComparedValue`. (At query time a series store
/// reads only the selected series' rows, and the terms follow those.)
#[test]
fn a_scan_charges_its_predicates_per_row_and_compared_value() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let scan = auth_scan(vec![in_list(HOST, "h", 10)], ExecutionTiming::IngestionTime);
    let terms = crate::node_cost_terms(&scan, &[], None, &data, &settings).unwrap();
    assert_eq!(
        terms.units_per_constant,
        [
            (CostConstant::ScanOperationsPerRow, 10_000.0),
            (CostConstant::FilterOperationsPerRow, 10_000.0),
            (
                CostConstant::FilterOperationsPerRowPerComparedValue,
                30_000.0
            ),
        ]
        .into()
    );
    assert_close(
        charged_by_terms(&terms),
        formula_cpu_per_execution(&scan, &[], None, &data, &settings),
        1e-9,
        "the formula",
    );
}

/// A `Filter` over 100,000 rows of `auth` charges
/// `FILTER_OPERATIONS_PER_ROW` per row it reads and
/// `FILTER_OPERATIONS_PER_ROW_PER_COMPARED_VALUE` per value compared: `host
/// IN (2 values)` 100,000 and 200,000 units; `host IN (10 values)`, a hash
/// lookup, 100,000 and 300,000; `TRUE` (no value compared) 100,000 and none.
#[test]
fn a_filter_charges_each_row_and_each_value_it_compares() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let terms_of = |pred: ScalarExpr<usize>| {
        let filter = filter_node(pred, auth_schema());
        crate::node_cost_terms(
            &filter,
            &[auth_rows(&rows, 100_000)],
            None,
            &data,
            &settings,
        )
        .unwrap()
        .units_per_constant
    };
    assert_eq!(
        terms_of(in_list(HOST, "h", 2)),
        [
            (CostConstant::FilterOperationsPerRow, 100_000.0),
            (
                CostConstant::FilterOperationsPerRowPerComparedValue,
                200_000.0
            ),
        ]
        .into()
    );
    assert_eq!(
        terms_of(in_list(HOST, "h", 10)),
        [
            (CostConstant::FilterOperationsPerRow, 100_000.0),
            (
                CostConstant::FilterOperationsPerRowPerComparedValue,
                300_000.0
            ),
        ]
        .into()
    );
    assert_eq!(
        terms_of(ScalarExpr::Literal(
            asap_types::ir::scalar::ScalarValue::Boolean(true)
        )),
        [(CostConstant::FilterOperationsPerRow, 100_000.0)].into()
    );
}

/// The invariant: for every node these tests cost, the terms at the
/// built-in values are the formula CPU per execution, so the formula and
/// its terms cannot drift. Each case is a fixture of a test above.
#[test]
fn terms_reproduce_the_formula_cpu_of_every_costed_node() {
    use asap_types::ir::operator::AggIntent;
    use asap_types::ir::scalar::{ScalarExpr, ScalarValue, SortKey};
    use asap_types::ir::schema::{DataType, PROMQL_SERIES_IDENTITY};
    use asap_types::summary_type::{SketchAlgorithm, SketchStatistic};
    let settings = CostInputs::default();
    fn check<'a>(
        what: &str,
        node: &'a PhysicalASAPDAGNode,
        producers: &[ProducerOutput<'a>],
        window_ms: Option<u64>,
        data: &DataWorkload,
    ) {
        let settings = CostInputs::default();
        let formula = formula_cpu_per_execution(node, producers, window_ms, data, &settings);
        let terms = crate::node_cost_terms(node, producers, window_ms, data, &settings)
            .unwrap_or_else(|error| panic!("{what}: {error}"));
        assert_close(charged_by_terms(&terms), formula, 1e-9, what);
    }
    let gauge = thousand_series_sampled_every(1_000);
    let none = DataWorkload::default();

    // Counter chains, at ingestion time and at query time.
    let rate = FieldDataType::ExactAggregate(ExactKind::Counter, ExactParams::Counter);
    let counter_scan = node(metric_scan("requests_total"));
    let rate_chain = |output_state| PhysicalASAPDAGNode {
        retention_ms: Some(300_000),
        output_state,
        output_schema: per_series_carrying_job(Some(rate.clone())),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: rate.clone(),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 300_000,
        }))
    };
    for (what, output_state, rows, span_ms) in [
        (
            "ingestion-time Counter chain",
            ExecutionDataState::INGESTION_SUMMARY,
            1_000,
            1_000,
        ),
        (
            "query-time Counter chain",
            ExecutionDataState::QUERY_ROWS,
            300_000,
            300_000,
        ),
    ] {
        let chain = rate_chain(output_state);
        check(
            what,
            &chain,
            &[raw_rows(&counter_scan, "requests_total", rows, span_ms)],
            None,
            &gauge,
        );
    }

    // Per-series Max and quantile aggregates; a query-time Rate build.
    let range = five_minute_range();
    for measure in [
        AggIntent::Max { col: None },
        AggIntent::Quantile {
            q: Slot::Value(0.99),
            col: None,
        },
        AggIntent::Sum { col: None },
    ] {
        let aggregate = per_series_aggregate(measure.clone());
        check(
            &format!("per-series {measure:?}"),
            &aggregate,
            &[raw_rows(&range, "latency", 300_000, 300_000)],
            None,
            &gauge,
        );
    }
    let rate_build = PhysicalASAPDAGNode {
        output_schema: per_series_carrying_job(Some(rate.clone())),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: rate.clone(),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
        }))
    };
    check(
        "query-time Rate build",
        &rate_build,
        &[raw_rows(&range, "requests_total", 300_000, 300_000)],
        None,
        &gauge,
    );

    // A `TimeRange` over a chain's windows, and merges over them: exact
    // Sum, Rate and Max, KLL at k = 547 and 1,404.
    let kll = |k| SketchParams::Kll { k };
    let (kll_547, kll_1404) = (kll(547), kll(1_404));
    let merged_families: [(&str, FieldDataType, StateFamily<'_>, Option<SketchParams>); 5] = [
        (
            "Sum",
            FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
            StateFamily::Exact(&ExactKind::Sum),
            None,
        ),
        (
            "Rate",
            rate.clone(),
            StateFamily::Exact(&ExactKind::Counter),
            None,
        ),
        (
            "Max",
            FieldDataType::ExactAggregate(ExactKind::Max, ExactParams::Max),
            StateFamily::Exact(&ExactKind::Max),
            None,
        ),
        (
            "KLL k = 547",
            FieldDataType::Sketch(SketchAlgorithm::KLL),
            StateFamily::Sketch(&kll_547),
            Some(kll_547.clone()),
        ),
        (
            "KLL k = 1,404",
            FieldDataType::Sketch(SketchAlgorithm::KLL),
            StateFamily::Sketch(&kll_1404),
            Some(kll_1404.clone()),
        ),
    ];
    for (what, state_type, family, parameters) in merged_families {
        let chain = PhysicalASAPDAGNode {
            parameters: parameters.clone(),
            output_schema: state_schema(state_type.clone(), &[PROMQL_SERIES_IDENTITY]),
            ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
                child: 0,
                summary_type: state_type,
                input: SummaryUpdate::column(ColumnRef::SampleValue),
                reduction: Reduction::PerEntity,
                filter: None,
                tumbling_window_width_ms: 60_000,
            }))
        };
        let rows_per_state = StateInputRows {
            folded_rows_per_state: Some((60) as f64),
            non_negative: true,
            value_magnitude_range: None,
            distinct_values: None,
        };
        // A KLL state's bytes grow with its `k`; an exact state is 56 bytes.
        let state_bytes = parameters.as_ref().map_or(56, |parameters| {
            crate::node::state_bytes::sketch_state_bytes(parameters, rows_per_state)
        });
        let chain_output = ProducerOutput {
            payload: &chain.payload,
            output_schema: &chain.output_schema,
            output_facts: OutputFacts {
                statistics: EdgeStatistics {
                    rows: 1_000,
                    bytes: 1_000 * state_bytes,
                },
                sources: BTreeSet::from(["latency"]),
                family,
                unchanged_columns: BTreeSet::new(),
                tumbling_windows: 1.0,
                chain_tumbling_window_width_ms: Some(60_000),
                raw_rows_span_ms: None,
                raw_rows_per_ms: None,
                folded_per_row: None,
                raw_rows_short_of_range: None,
                state_data_span_ms: None,
                raw_rows_shifted_back_ms: 0,
                raw_rows_retained_at_ingestion: false,
                states_last_merged: false,
                state_input_rows: Some(rows_per_state),
                kept_values_per_column: BTreeMap::new(),
                key_group_count_bound: None,
                selected_by_hole: None,
            },
        };
        let windows = PhysicalASAPDAGNode {
            output_schema: chain.output_schema.clone(),
            ..five_minute_range()
        };
        check(
            &format!("TimeRange over a {what} chain"),
            &windows,
            std::slice::from_ref(&chain_output),
            None,
            &gauge,
        );
        let windows_usage = node_resource_usage_and_cost(
            &windows,
            &[chain_output],
            (1, 1.0),
            None,
            None,
            &gauge,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let merge = PhysicalASAPDAGNode {
            parameters,
            output_schema: chain.output_schema.clone(),
            ..node(Payload::ASAP(ASAPOp::SummaryMerge {
                children: vec![0],
                group_by: None,
            }))
        };
        check(
            &format!("merge over a {what} chain's windows"),
            &merge,
            &[produced(&windows, &windows_usage)],
            None,
            &gauge,
        );
    }

    // A KMV build, ungrouped and by `region`, and exact distinct counts,
    // ungrouped and by `job`.
    let (distinct_data, distinct_schema) = sql_rows_of_t(100_000);
    let sql_range = PhysicalASAPDAGNode {
        output_schema: distinct_schema,
        ..five_minute_range()
    };
    let sql_rows = || {
        let mut rows = raw_rows(&sql_range, "t", 300_000, 300_000);
        rows.output_schema = &sql_range.output_schema;
        rows.output_facts.unchanged_columns =
            ["job", "region", "instance", "user_id", "value"].into();
        rows
    };
    for (keys, k) in [(vec![], 4_323), (vec![2], 26_656)] {
        let build = PhysicalASAPDAGNode {
            parameters: Some(SketchParams::Kmv { k }),
            ..node(Payload::ASAP(ASAPOp::SummaryAgg {
                child: 0,
                summary_type: FieldDataType::Sketch(SketchAlgorithm::KMV),
                input: SummaryUpdate::column(ColumnRef::Named("user_id".into())),
                reduction: Reduction::by(keys.clone()),
                filter: None,
            }))
        };
        check(
            &format!("KMV build by {keys:?}"),
            &build,
            &[sql_rows()],
            None,
            &distinct_data,
        );
    }
    for keys in [vec![], vec![1]] {
        let count = node(Payload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::by(keys.clone())),
            measures: vec![Slot::Value(AggIntent::Cardinality { cols: vec![4] })],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: 0,
        }));
        check(
            &format!("exact distinct count by {keys:?}"),
            &count,
            &[sql_rows()],
            None,
            &distinct_data,
        );
    }

    // A KMV rollup merge (from `a_kmv_rollup_merge_costs_per_hash_it_inserts`).
    let rollup_data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 2_000_000.0}},
        "sources": {"http": {"distinct_values_per_label": {"service": 100, "region": 10}}}
    }))
    .unwrap();
    let kmv = SketchParams::Kmv { k: 106_263 };
    let kmv_rows = StateInputRows {
        folded_rows_per_state: Some((12_000) as f64),
        non_negative: false,
        value_magnitude_range: None,
        distinct_values: None,
    };
    let kmv_build = PhysicalASAPDAGNode {
        parameters: Some(kmv.clone()),
        output_schema: Schema::new(vec![
            Field::new("region", FieldDataType::Plain(DataType::Utf8), false),
            Field::new("service", FieldDataType::Plain(DataType::Utf8), false),
            Field::new("state", FieldDataType::Sketch(SketchAlgorithm::KMV), false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KMV),
            input: SummaryUpdate::column(ColumnRef::Named("user_id".into())),
            reduction: Reduction::by(vec![0, 1]),
            filter: None,
        }))
    };
    let kmv_rollup = PhysicalASAPDAGNode {
        parameters: Some(kmv.clone()),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: Some(vec![1]),
        }))
    };
    let kmv_state_bytes = crate::node::state_bytes::sketch_state_bytes(&kmv, kmv_rows);
    check(
        "KMV rollup merge",
        &kmv_rollup,
        &[ProducerOutput {
            payload: &kmv_build.payload,
            output_schema: &kmv_build.output_schema,
            output_facts: OutputFacts {
                statistics: EdgeStatistics {
                    rows: 1_000,
                    bytes: 1_000 * (kmv_state_bytes + 32),
                },
                sources: BTreeSet::from(["http"]),
                family: StateFamily::Sketch(&kmv),
                unchanged_columns: ["region", "service"].into(),
                tumbling_windows: 1.0,
                chain_tumbling_window_width_ms: None,
                raw_rows_span_ms: None,
                raw_rows_per_ms: None,
                folded_per_row: None,
                raw_rows_short_of_range: None,
                state_data_span_ms: None,
                raw_rows_shifted_back_ms: 0,
                raw_rows_retained_at_ingestion: false,
                states_last_merged: false,
                state_input_rows: Some(kmv_rows),
                kept_values_per_column: BTreeMap::new(),
                key_group_count_bound: None,
                selected_by_hole: None,
            },
        }],
        None,
        &rollup_data,
    );

    // A DDSketch build at α = 0.01 over 600 rows of a scan.
    let latency_scan = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ]),
        ..node(metric_scan("latency"))
    };
    let ddsketch_build = PhysicalASAPDAGNode {
        parameters: Some(SketchParams::DDSketch { alpha: 0.01 }),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            input: SummaryUpdate::column(ColumnRef::Named("value".to_string())),
            reduction: Reduction::Reduce(GroupKeys::default()),
            filter: None,
        }))
    };
    let mut six_hundred_rows = raw_rows(&latency_scan, "latency", 600, 60_000);
    six_hundred_rows.output_facts.raw_rows_span_ms = None;
    check(
        "DDSketch build",
        &ddsketch_build,
        &[six_hundred_rows],
        None,
        &gauge,
    );

    // KLL estimates (k = 547) after updates and after a merge.
    let estimate = node(Payload::ASAP(ASAPOp::SummaryEstimate {
        summary_input: 0,
        query: SketchStatistic::Quantile { q: 0.99 },
    }));
    let kll_updates = node(Payload::ASAP(ASAPOp::SummaryAgg {
        child: 0,
        summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
    }));
    let kll_merge = node(Payload::ASAP(ASAPOp::SummaryMerge {
        children: vec![0],
        group_by: None,
    }));
    for (what, states, rows_per_state, state_bytes) in [
        ("KLL estimate after updates", &kll_updates, 3_000, 17_000),
        ("KLL estimate after a merge", &kll_merge, 300, 4_844),
    ] {
        check(
            what,
            &estimate,
            &[ProducerOutput {
                payload: &states.payload,
                output_schema: &states.output_schema,
                output_facts: OutputFacts {
                    statistics: EdgeStatistics {
                        rows: 1_000,
                        bytes: 1_000 * state_bytes,
                    },
                    sources: BTreeSet::new(),
                    family: StateFamily::Sketch(&kll_547),
                    unchanged_columns: BTreeSet::new(),
                    tumbling_windows: 1.0,
                    chain_tumbling_window_width_ms: None,
                    raw_rows_span_ms: None,
                    raw_rows_per_ms: None,
                    folded_per_row: None,
                    raw_rows_short_of_range: None,
                    state_data_span_ms: None,
                    raw_rows_shifted_back_ms: 0,
                    raw_rows_retained_at_ingestion: false,
                    states_last_merged: false,
                    state_input_rows: Some(StateInputRows {
                        folded_rows_per_state: Some((rows_per_state) as f64),
                        non_negative: true,
                        value_magnitude_range: None,
                        distinct_values: None,
                    }),
                    kept_values_per_column: BTreeMap::new(),
                    key_group_count_bound: None,
                    selected_by_hole: None,
                },
            }],
            None,
            &none,
        );
    }

    // `FinalizeExactAccumulator` of 1,000 merged Sum states.
    let finalize = node(Payload::ASAP(ASAPOp::FinalizeExactAccumulator {
        child: 0,
        counter_readout: None,
    }));
    check(
        "FinalizeExactAccumulator",
        &finalize,
        &[ProducerOutput {
            payload: &kll_merge.payload,
            output_schema: &kll_merge.output_schema,
            output_facts: OutputFacts {
                statistics: EdgeStatistics {
                    rows: 1_000,
                    bytes: 56_000,
                },
                sources: BTreeSet::new(),
                family: StateFamily::Exact(&ExactKind::Sum),
                unchanged_columns: BTreeSet::new(),
                tumbling_windows: 1.0,
                chain_tumbling_window_width_ms: None,
                raw_rows_span_ms: None,
                raw_rows_per_ms: None,
                folded_per_row: None,
                raw_rows_short_of_range: None,
                state_data_span_ms: None,
                raw_rows_shifted_back_ms: 0,
                raw_rows_retained_at_ingestion: false,
                states_last_merged: false,
                state_input_rows: None,
                kept_values_per_column: BTreeMap::new(),
                key_group_count_bound: None,
                selected_by_hole: None,
            },
        }],
        None,
        &none,
    );

    // `Sort`, `Limit`, `Dedup` and `Concat` over a 5 min scan.
    let scan = node(metric_scan("latency"));
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(300_000),
        None,
        &gauge,
        &settings,
        &[],
        None,
    )
    .unwrap();
    for payload in [
        Payload::NonASAP(NonASAPOp::Sort {
            keys: vec![SortKey {
                expr: ScalarExpr::Literal(ScalarValue::Float64(1.0)),
                ascending: true,
                nulls_first: false,
            }],
            partition_by: GroupKeys::default(),
            child: 0,
        }),
        Payload::NonASAP(NonASAPOp::Limit {
            n: Some(Slot::Value(10)),
            offset: 0,
            partition_by: GroupKeys::default(),
            child: 0,
        }),
        Payload::NonASAP(NonASAPOp::Dedup {
            cols: vec![],
            child: 0,
        }),
    ] {
        let operator = node(payload);
        check(
            &format!("{:?}", operator.payload),
            &operator,
            &[produced(&scan, &scan_usage)],
            None,
            &gauge,
        );
    }
    let concat = node(Payload::NonASAP(NonASAPOp::Concat {
        children: vec![0, 1],
    }));
    check(
        "Concat",
        &concat,
        &[produced(&scan, &scan_usage), produced(&scan, &scan_usage)],
        None,
        &gauge,
    );
}

/// A refit of one constant changes the charge by its units times the
/// change, i.e. the new charge is the old charge plus the change times the
/// units: the per-series Max aggregate's 13.6 M with 140 operations per group visit instead of 170 is
/// 13.6 M − 30 × 30,000 = 12.7 M.
#[test]
fn replacing_a_constant_changes_the_charge_by_its_units() {
    use crate::CostConstant;
    use asap_types::ir::operator::AggIntent;
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let range = five_minute_range();
    let aggregate = per_series_aggregate(AggIntent::Max { col: None });
    let terms = crate::node_cost_terms(
        &aggregate,
        &[raw_rows(&range, "latency", 300_000, 300_000)],
        None,
        &data,
        &settings,
    )
    .unwrap();
    let refit = terms.operations_with(|constant| {
        if constant == CostConstant::OperationsPerGroupPerRawBatch {
            140.0
        } else {
            constant.operations_per_unit()
        }
    });
    assert_close(refit, 12_700_000.0, 1e-12, "refit charge");
}

/// The terms describe the formulas: a measured table entry for the node
/// and a frozen calibration factor change its price (`cost_source` becomes
/// `Measured`) but not its terms. Node: a query-time KLL build at k = 547
/// over 600 rows.
#[test]
fn terms_ignore_the_measured_table_and_the_calibration_factor() {
    use crate::{MeasuredOperationCosts, OperatorCost, OperatorKind};
    use asap_types::summary_type::SketchAlgorithm;
    let data = thousand_series_sampled_every(1_000);
    let range = five_minute_range();
    let build = PhysicalASAPDAGNode {
        parameters: Some(SketchParams::Kll { k: 547 }),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
        }))
    };
    let rows = || [raw_rows(&range, "latency", 600, 300_000)];
    let formulas = CostInputs::default();
    let measured = CostInputs {
        measured_operation_costs: MeasuredOperationCosts {
            operators: vec![OperatorCost {
                operator: OperatorKind::SummaryAgg,
                phase: None,
                sketch: Some(SketchParams::Kll { k: 547 }),
                exact: None,
                measure: None,
                ns_per_unit: 10.0,
                ns_per_series: 0.0,
                ns_per_invocation: 0.0,
                memory_bytes_per_state: None,
                stored_bytes_per_state: None,
                ns_per_state_emitted: 0.0,
                measured_series_count: None,
                measures: Vec::new(),
                repeated_read: None,
                filtered_read: None,
            }],
            ..MeasuredOperationCosts::default()
        },
        frozen_calibration_factor: Some(2.0),
        ..CostInputs::default()
    };
    let usage = node_resource_usage_and_cost(
        &build,
        &rows(),
        (1, 1.0),
        None,
        None,
        &data,
        &measured,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.cost.cost_source, NodeCostSource::Measured);
    assert_eq!(
        crate::node_cost_terms(&build, &rows(), None, &data, &measured).unwrap(),
        crate::node_cost_terms(&build, &rows(), None, &data, &formulas).unwrap()
    );
}

/// A node `node_resource_usage_and_cost` cannot cost has no terms either,
/// with the same error: a view materialized across evaluations without a
/// retention (`a_view_without_retention_is_not_costed`).
#[test]
fn terms_fail_where_the_node_cannot_be_costed() {
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let scan = node(metric_scan("m"));
    let mut one_second_of_rows = raw_rows(&scan, "m", 1_000, 1_000);
    one_second_of_rows.output_facts.statistics.bytes = 64_000;
    one_second_of_rows.output_facts.sources = BTreeSet::new();
    one_second_of_rows.output_facts.raw_rows_span_ms = None;
    let view = PhysicalASAPDAGNode {
        output_state: ExecutionDataState::INGESTION_ROWS,
        lifetime: Lifetime::AcrossEvaluations(StorageMedium::Memory),
        retention_ms: None,
        ..node(Payload::NonASAP(NonASAPOp::TimeShift {
            shift: asap_types::ir::operator::arguments::TimeShift {
                offset_ms: -300_000,
                at: None,
            },
            child: 0,
        }))
    };
    assert!(matches!(
        crate::node_cost_terms(&view, &[one_second_of_rows], None, &data, &settings),
        Err(AnalyticalCostError::MissingOrZero("retention_ms"))
    ));
}

/// The group-visit units follow the deployment's raw batch width: the
/// per-series Max aggregate over 5 min of 1,000 series at 1 Hz visits
/// each series 300 times in 1 s batches (300,000, one per row) and 30
/// times in 10 s batches (30,000). The 270,000 visits between them times
/// 170 are `a_grouping_visits_each_group_once_per_raw_batch_of_the_declared_width`'s
/// difference.
#[test]
fn group_visit_units_follow_the_raw_batch_width() {
    use crate::CostConstant::OperationsPerGroupPerRawBatch;
    use asap_types::ir::operator::AggIntent;
    let data = thousand_series_sampled_every(1_000);
    let range = five_minute_range();
    let aggregate = per_series_aggregate(AggIntent::Max { col: None });
    let visits = |raw_batch_width_ms: u64| {
        let mut settings = CostInputs::default();
        settings.resource_speed.raw_batch_width_ms = raw_batch_width_ms;
        crate::node_cost_terms(
            &aggregate,
            &[raw_rows(&range, "latency", 300_000, 300_000)],
            None,
            &data,
            &settings,
        )
        .unwrap()
        .units_per_constant[&OperationsPerGroupPerRawBatch]
    };
    assert_eq!(visits(1_000), 300_000.0);
    assert_eq!(visits(10_000), 30_000.0);
}

/// A query-time producer of `rows` plain rows, for a node under test.
fn rows_of<'a>(producer: &'a PhysicalASAPDAGNode, rows: u64) -> ProducerOutput<'a> {
    ProducerOutput {
        payload: &producer.payload,
        output_schema: &producer.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows,
                bytes: rows * 16,
            },
            sources: BTreeSet::new(),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::new(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            state_input_rows: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    }
}

/// A one-minute `TimeRange` over node 0.
fn one_minute_range() -> PhysicalASAPDAGNode {
    node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(60)),
        kind: TimeRangeKind::Range,
        child: 0,
    }))
}

/// A query-time `SummaryAgg` of an exact sum over 600 input rows, with a
/// measured entry of 10 ns per row and 500 ns per computation, takes
/// 600 · 10 + 500 = 6,500 ns = 0.0065 ms per execution; computed once a
/// second, 6.5e-6 core-seconds per second, from the table.
#[test]
fn node_priced_by_hand() {
    let mut settings = CostInputs::default();
    settings.resource_speed.ms_per_cpu_op = 1e-6;
    settings
        .measured_operation_costs
        .operators
        .push(crate::OperatorCost {
            operator: OperatorKind::SummaryAgg,
            phase: Some(ExecutionTiming::QueryTime),
            sketch: None,
            exact: Some(ExactKind::Sum),
            measure: None,
            ns_per_unit: 10.0,
            ns_per_series: 0.0,
            ns_per_invocation: 500.0,
            memory_bytes_per_state: None,
            stored_bytes_per_state: None,
            ns_per_state_emitted: 0.0,
            measured_series_count: None,
            measures: Vec::new(),
            repeated_read: None,
            filtered_read: None,
        });
    let data = DataWorkload::default();
    let range = one_minute_range();
    let build = node(Payload::ASAP(ASAPOp::SummaryAgg {
        child: 0,
        summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::PerEntity,
        filter: None,
    }));
    let usage = node_resource_usage_and_cost(
        &build,
        &[rows_of(&range, 600)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.cost.cost_source, NodeCostSource::Measured);
    assert!(
        (usage.work_ms_per_execution - 0.0065).abs() < 1e-12,
        "{}",
        usage.work_ms_per_execution
    );
    assert!(
        (usage.cost.cpu_core_seconds_per_second - 6.5e-6).abs() < 1e-15,
        "{}",
        usage.cost.cpu_core_seconds_per_second
    );
}

/// An `Aggregate` is priced from the table only when each of its measures
/// has an entry: with an entry for `sum` (10 ns per row) and none for
/// `quantile`, `Aggregate[sum, quantile]` keeps the formulas, and
/// `Aggregate[sum]` over 600 rows takes 600 · 10 = 6,000 ns.
#[test]
fn aggregate_needs_every_measure() {
    let mut settings = CostInputs::default();
    settings.resource_speed.ms_per_cpu_op = 1e-6;
    settings
        .measured_operation_costs
        .operators
        .push(crate::OperatorCost {
            operator: OperatorKind::Aggregate,
            phase: None,
            sketch: None,
            exact: None,
            measure: Some("sum".into()),
            ns_per_unit: 10.0,
            ns_per_series: 0.0,
            ns_per_invocation: 0.0,
            memory_bytes_per_state: None,
            stored_bytes_per_state: None,
            ns_per_state_emitted: 0.0,
            measured_series_count: None,
            measures: Vec::new(),
            repeated_read: None,
            filtered_read: None,
        });
    let data = DataWorkload::default();
    let range = one_minute_range();
    let aggregate = |measures: Vec<AggIntent>| {
        node(Payload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::Reduce(GroupKeys::none())),
            output_names: vec![String::new(); measures.len()],
            filters: vec![None; measures.len()],
            measures: measures.into_iter().map(Slot::Value).collect(),
            having: None,
            child: 0,
        }))
    };
    let both = aggregate(vec![
        AggIntent::Sum { col: None },
        AggIntent::Quantile {
            col: None,
            q: Slot::Value(0.5),
        },
    ]);
    let usage = node_resource_usage_and_cost(
        &both,
        &[rows_of(&range, 600)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.cost.cost_source, NodeCostSource::Analytical);
    let sum = aggregate(vec![AggIntent::Sum { col: None }]);
    let usage = node_resource_usage_and_cost(
        &sum,
        &[rows_of(&range, 600)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.cost.cost_source, NodeCostSource::Measured);
    assert!(
        (usage.work_ms_per_execution - 0.006).abs() < 1e-12,
        "{}",
        usage.work_ms_per_execution
    );
}

/// What one counter-matrix sketch (Count-Min or Count Sketch with heap,
/// UnivMon) measured on the executor did: `groups` states of
/// `rows_per_state` rows each, every row one of `items` distinct items, as
/// [`counter_sketch_charges_ms`] charges them.
struct CounterSketchShape {
    parameters: SketchParams,
    groups: u64,
    rows_per_state: u64,
    items: u64,
}

/// What a [`CounterSketchShape`] is charged, in ms per execution: the
/// query-time build (a `SummaryAgg` keyed by `key`, one state per `g`, over
/// finalized rows, not raw ones), its readout (a top-10 or an L2), a merge
/// of every state into one, and the same build at ingestion time (a
/// tumbling-window chain of 60 s windows, each the shape's rows).
struct CounterSketchCharges {
    build_ms: f64,
    readout_ms: f64,
    merge_ms: f64,
    ingestion_build_ms: f64,
}

fn counter_sketch_charges_ms(shape: &CounterSketchShape) -> CounterSketchCharges {
    use asap_types::ir::schema::DataType;
    use asap_types::summary_type::{SketchAlgorithm, SummaryInputExpr};
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {"t": {"distinct_values_per_label": {"g": shape.groups, "key": shape.items}}}
    }))
    .unwrap();
    let keyed = |weight| SummaryUpdate {
        item: Some(SummaryInputExpr::Column(ColumnRef::Named("key".into()))),
        weight,
    };
    let value = || SummaryInputExpr::Column(ColumnRef::Named("value".into()));
    let top_10 = SketchStatistic::TopK { k: 10 };
    let (algorithm, update, statistic) = match shape.parameters {
        SketchParams::UnivMon { .. } => (
            SketchAlgorithm::UnivMon,
            keyed(SummaryInputExpr::Constant(1.0)),
            SketchStatistic::FrequencyL2,
        ),
        SketchParams::CmsWithHeap { .. } => (
            SketchAlgorithm::CountMinSketchWithHeap,
            keyed(value()),
            top_10,
        ),
        SketchParams::CountSketchWithHeap { .. } => {
            (SketchAlgorithm::CountSketchWithHeap, keyed(value()), top_10)
        }
        SketchParams::Cms { .. }
        | SketchParams::CountSketch { .. }
        | SketchParams::Hydra(_)
        | SketchParams::Kll { .. }
        | SketchParams::DDSketch { .. }
        | SketchParams::Hll { .. }
        | SketchParams::Kmv { .. } => panic!("a counter-matrix sketch measured on the executor"),
    };
    let rows_schema = Schema::new(vec![
        Field::new("g", FieldDataType::Plain(DataType::Utf8), false),
        Field::new("key", FieldDataType::Plain(DataType::Utf8), false),
        Field::new("value", FieldDataType::Plain(DataType::Float64), false),
    ]);
    let rows_node = PhysicalASAPDAGNode {
        output_schema: rows_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(60)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let rows = |count: u64| ProducerOutput {
        payload: &rows_node.payload,
        output_schema: &rows_node.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: count,
                bytes: count * 48,
            },
            sources: BTreeSet::from(["t"]),
            family: StateFamily::None,
            unchanged_columns: ["g", "key", "value"].into(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let family = FieldDataType::Sketch(algorithm);
    let states_schema = Schema::new(vec![
        Field::new("g", FieldDataType::Plain(DataType::Utf8), false),
        Field::new("state", family.clone(), false),
    ]);
    let build = PhysicalASAPDAGNode {
        parameters: Some(shape.parameters.clone()),
        output_schema: states_schema.clone(),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: family.clone(),
            input: update.clone(),
            reduction: Reduction::by(vec![0]),
            filter: None,
        }))
    };
    let all_rows = shape.groups * shape.rows_per_state;
    let build_usage = node_resource_usage_and_cost(
        &build,
        &[rows(all_rows)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(build_usage.output_facts.statistics.rows, shape.groups);
    let readout = node(Payload::ASAP(ASAPOp::SummaryEstimate {
        summary_input: 0,
        query: statistic,
    }));
    let readout_usage = node_resource_usage_and_cost(
        &readout,
        &[produced(&build, &build_usage)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let merge = PhysicalASAPDAGNode {
        parameters: Some(shape.parameters.clone()),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: Some(vec![]),
        }))
    };
    let merge_usage = node_resource_usage_and_cost(
        &merge,
        &[produced(&build, &build_usage)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(merge_usage.output_facts.statistics.rows, 1);
    // At ingestion time, one second of a 60 s window's rows.
    let mut chain = PhysicalASAPDAGNode {
        parameters: Some(shape.parameters.clone()),
        output_schema: states_schema,
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: family,
            input: update,
            reduction: Reduction::by(vec![0]),
            filter: None,
            tumbling_window_width_ms: 60_000,
        }))
    };
    chain.output_state = ExecutionDataState::INGESTION_ROWS;
    chain.lifetime = Lifetime::AcrossEvaluations(StorageMedium::Memory);
    chain.retention_ms = Some(60_000);
    let chain_usage = node_resource_usage_and_cost(
        &chain,
        &[rows(all_rows.div_ceil(60))],
        (1, 1.0),
        Some(60_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    CounterSketchCharges {
        build_ms: build_usage.work_ms_per_execution,
        readout_ms: readout_usage.work_ms_per_execution,
        merge_ms: merge_usage.work_ms_per_execution,
        ingestion_build_ms: chain_usage.cpu_ops_per_second * 60.0 * 1e-6,
    }
}

/// A Count Sketch with heap built at query time costs more the wider it
/// is, as the executor measures it: the top-10 by `url` over 100 rows of
/// 100 URLs into one state at depth 81 measures 3.08 ms at width 300 and
/// 6.35 ms at width 30,000, which allocates and zeroes 2.4 M counters more
/// (the executor's per-group keyed build, thread CPU, median of 3 runs on
/// one pinned core). Charged per row alone, both cost 0.15 ms. The ratio
/// of the charges is within the build fit's leave-one-setting-out error
/// (0.313 RMS log, a factor of 1.37) of the measured ratio.
#[test]
fn a_wider_query_time_count_sketch_costs_more_as_the_executor_measures() {
    let charged = |width| {
        counter_sketch_charges_ms(&CounterSketchShape {
            parameters: SketchParams::CountSketchWithHeap {
                width,
                depth: 81,
                heap_size: 10,
            },
            groups: 1,
            rows_per_state: 100,
            items: 100,
        })
        .build_ms
    };
    let (narrow, wide) = (charged(300), charged(30_000));
    let measured_ratio = 6.351 / 3.076;
    assert!(
        wide > narrow && (1.0 / 1.37..=1.37).contains(&(wide / narrow / measured_ratio)),
        "width 300 charged {narrow:.3} ms (measured 3.076), width 30,000 {wide:.3} ms (measured 6.351)"
    );
}

/// Counter-matrix sketches measured on the executor, at query and at
/// ingestion time, are charged within the fit's range of measured ÷
/// charged over its whole grid (235 builds, 158 readouts, 126 merges, 17
/// ingestion builds; see `operations_per_unit`), rounded outwards: builds
/// 0.54–4.94, readouts of 10 states or more 0.65–2.66, merges 0.79–2.76,
/// ingestion builds 0.61–2.37.
/// Charged per row alone, without a state's counters, its heap's
/// re-estimates or its size, the builds were 12–800x under.
#[test]
fn counter_matrix_sketches_are_charged_their_measured_time() {
    let cms = |width, depth| SketchParams::CmsWithHeap {
        width,
        depth,
        heap_size: 10,
    };
    let count_sketch = |width, depth| SketchParams::CountSketchWithHeap {
        width,
        depth,
        heap_size: 10,
    };
    let univmon = |sketch_cols| SketchParams::UnivMon {
        heap_size: 1,
        sketch_rows: 5,
        sketch_cols,
        layers: 1,
    };
    let shape = |parameters, groups, rows_per_state, items| CounterSketchShape {
        parameters,
        groups,
        rows_per_state,
        items,
    };
    // (term, shape, measured ms)
    let points = [
        ("build", shape(count_sketch(300, 81), 1, 100, 100), 3.076),
        ("build", shape(count_sketch(30_000, 81), 1, 100, 100), 6.351),
        (
            "build",
            shape(count_sketch(7_500, 81), 100, 100, 100),
            670.96,
        ),
        ("build", shape(cms(272, 5), 100, 100, 100), 32.13),
        ("build", shape(cms(2_719, 12), 1_000, 10, 10), 150.92),
        ("build", shape(univmon(624), 1, 100_000, 10_000), 62.29),
        ("build", shape(univmon(56_817), 100, 1_000, 1_000), 208.99),
        ("readout", shape(cms(1_360, 12), 1_000, 10, 10), 15.53),
        (
            "readout",
            shape(count_sketch(7_500, 81), 100, 100, 100),
            7.10,
        ),
        ("merge", shape(cms(2_719, 12), 1_000, 10, 10), 91.28),
        (
            "merge",
            shape(count_sketch(7_500, 81), 100, 100, 100),
            192.73,
        ),
        ("merge", shape(univmon(56_817), 100, 100, 100), 97.16),
        (
            "ingestion build",
            shape(cms(2_719, 12), 100, 100, 100),
            73.09,
        ),
        ("ingestion build", shape(univmon(624), 1_000, 10, 10), 9.99),
        (
            "ingestion build",
            shape(count_sketch(300, 81), 100, 100, 100),
            416.44,
        ),
    ];
    for (term, shape, measured) in points {
        let charges = counter_sketch_charges_ms(&shape);
        let (charged, range) = match term {
            "build" => (charges.build_ms, 0.54..=4.94),
            "readout" => (charges.readout_ms, 0.65..=2.66),
            "merge" => (charges.merge_ms, 0.79..=2.76),
            _ => (charges.ingestion_build_ms, 0.61..=2.37),
        };
        assert!(
            range.contains(&(measured / charged)),
            "{term} of {:?}, {} states of {} rows of {} items: charged {charged:.3} ms, measured {measured}",
            shape.parameters,
            shape.groups,
            shape.rows_per_state,
            shape.items
        );
    }
}

/// A heap's top-k read and its merge estimate the items the heap holds,
/// which are the distinct items its state folded, at most its size: a heap
/// of 10 over 1,000 rows of 5 URLs holds 5, as its updates count them, not
/// 10. Its read is charged 55 operations per counter of depth less for each
/// item it does not hold, its merge 53.
#[test]
fn a_heap_over_few_distinct_items_is_read_and_merged_for_the_items_it_holds() {
    let charges = |items| {
        counter_sketch_charges_ms(&CounterSketchShape {
            parameters: SketchParams::CmsWithHeap {
                width: 272,
                depth: 10,
                heap_size: 10,
            },
            groups: 10,
            rows_per_state: 1_000,
            items,
        })
    };
    let (few, many) = (charges(5), charges(10_000));
    let fewer_residents_ms = |per_counter: f64| 10.0 * 5.0 * per_counter * 10.0 * 1e-6;
    assert!(
        (many.readout_ms - few.readout_ms - fewer_residents_ms(55.0)).abs() < 1e-9,
        "readout {} ms over 5 items, {} over 10,000",
        few.readout_ms,
        many.readout_ms
    );
    assert!(
        (many.merge_ms - few.merge_ms - fewer_residents_ms(53.0)).abs() < 1e-9,
        "merge {} ms over 5 items, {} over 10,000",
        few.merge_ms,
        many.merge_ms
    );
}

/// A DDSketch build holds its states open while it runs and passes them on
/// sealed: a query-time build over 600 rows of unknown sign into one group
/// holds the open state (a 1 KiB first block per store beyond the sealed
/// one), and its output
/// edge carries the sealed state.
#[test]
fn a_ddsketch_build_holds_open_states_and_keeps_sealed_ones() {
    use crate::node::state_bytes::{open_sketch_state_bytes, sketch_state_bytes, StateInputRows};
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::summary_type::SketchAlgorithm;
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let params = SketchParams::DDSketch { alpha: 0.01 };
    let producer = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ]),
        ..node(metric_scan("a"))
    };
    let producer_output = |rows| ProducerOutput {
        payload: &producer.payload,
        output_schema: &producer.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows,
                bytes: rows * 16,
            },
            sources: BTreeSet::from(["a"]),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::from(["ts", "value"]),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            state_input_rows: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let rows = StateInputRows {
        folded_rows_per_state: Some((600) as f64),
        // The scan's values are of unknown sign: two stores.
        non_negative: false,
        value_magnitude_range: None,
        distinct_values: None,
    };
    let (sealed, open) = (
        sketch_state_bytes(&params, rows),
        open_sketch_state_bytes(&params, rows),
    );
    assert!(open > sealed + 1_000, "{open} open, {sealed} sealed");
    let build = PhysicalASAPDAGNode {
        parameters: Some(params.clone()),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            input: SummaryUpdate::column(ColumnRef::Named("value".to_string())),
            reduction: Reduction::Reduce(GroupKeys::default()),
            filter: None,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &build,
        &[producer_output(600)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        usage.output_facts.statistics.bytes, sealed,
        "{}",
        usage.cost.detail
    );
    assert_eq!(
        usage.cost.memory_and_disk.peak_memory_bytes, open,
        "{}",
        usage.cost.detail
    );
}

/// A measured table's bytes per state replace the DDSketch estimate: a
/// deployment fits them from its own sealed states (e.g. a data plane's
/// stored window bytes per state on its workload) where the estimate is far
/// from them. Here a `SummaryAgg` DDSketch entry of 900 bytes per state
/// prices the build's output at 900 bytes per state, open or sealed.
#[test]
fn a_measured_ddsketch_state_size_replaces_the_estimate() {
    use crate::measured::{MeasuredOperationCosts, OperatorCost, OperatorKind};
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::summary_type::SketchAlgorithm;
    let data = DataWorkload::default();
    let params = SketchParams::DDSketch { alpha: 0.01 };
    let producer = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ]),
        ..node(metric_scan("a"))
    };
    let producer_output = ProducerOutput {
        payload: &producer.payload,
        output_schema: &producer.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 600,
                bytes: 9_600,
            },
            sources: BTreeSet::from(["a"]),
            family: StateFamily::None,
            unchanged_columns: BTreeSet::from(["ts", "value"]),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            state_input_rows: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let build = PhysicalASAPDAGNode {
        parameters: Some(params.clone()),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            input: SummaryUpdate::column(ColumnRef::Named("value".to_string())),
            reduction: Reduction::Reduce(GroupKeys::default()),
            filter: None,
        }))
    };
    let analytical = CostInputs::default();
    let estimated = node_resource_usage_and_cost(
        &build,
        std::slice::from_ref(&producer_output),
        (1, 1.0),
        None,
        None,
        &data,
        &analytical,
        &[],
        None,
    )
    .unwrap();
    let measured = CostInputs {
        measured_operation_costs: MeasuredOperationCosts {
            operators: vec![OperatorCost {
                operator: OperatorKind::SummaryAgg,
                phase: None,
                sketch: Some(params.clone()),
                exact: None,
                measure: None,
                ns_per_unit: 100.0,
                ns_per_series: 0.0,
                ns_per_invocation: 0.0,
                memory_bytes_per_state: Some(900.0),
                stored_bytes_per_state: None,
                ns_per_state_emitted: 0.0,
                measured_series_count: None,
                measures: Vec::new(),
                repeated_read: None,
                filtered_read: None,
            }],
            ns_per_evaluation: 0.0,
            ..MeasuredOperationCosts::default()
        },
        ..CostInputs::default()
    };
    let usage = node_resource_usage_and_cost(
        &build,
        &[producer_output],
        (1, 1.0),
        None,
        None,
        &data,
        &measured,
        &[],
        None,
    )
    .unwrap();
    assert_ne!(
        estimated.output_facts.statistics.bytes, 900,
        "{}",
        estimated.cost.detail
    );
    assert_eq!(
        usage.output_facts.statistics.bytes, 900,
        "{}",
        usage.cost.detail
    );
    assert_eq!(
        usage.cost.memory_and_disk.peak_memory_bytes, 900,
        "{}",
        usage.cost.detail
    );
}

/// A chain folds the same rows per window whether it is built at
/// ingestion time (one second of rows) or at query time (a range of
/// them), at a fractional arrival rate and over a share of it, as a filter
/// keeping a third of the series would pass on: 10,000 series every 15 s
/// (666.67 rows a second, which one second's rows rounds to 667) in 60 s
/// windows hold 40,000 rows, not 40,020; a third of them 13,333.33, not
/// 13,320 (222 rows a second). Without the rate the rounded rows are all
/// there is, and the two timings differ. In 10 s windows a window holds
/// 6,666.67 rows, not rounded, so 30 of them merged are the 200,000 a
/// 300 s build folds.
#[test]
fn a_chain_folds_the_same_rows_at_ingestion_and_at_query_time() {
    let width_ms = 60_000;
    let rows_over =
        |rows_per_ms: f64, span_ms: u64| ((rows_per_ms * span_ms as f64).round() as u64).max(1);
    let close = |a: f64, b: f64| (a - b).abs() <= 1e-9 * b.abs().max(1.0);
    for (rows_per_ms, expected) in [
        (10_000.0 / 15_000.0, 40_000.0),
        (10_000.0 / 15_000.0 / 3.0, 40_000.0 / 3.0),
    ] {
        let input = |span_ms: u64, rate: Option<f64>| SourceRowsInput {
            rows: rows_over(rows_per_ms, span_ms),
            raw_rows_span_ms: Some(span_ms),
            raw_rows_per_ms: rate,
            source_rows_per_row: 1.0,
        };
        let at_ingestion =
            source_rows_in_window(input(1_000, Some(rows_per_ms)), width_ms, true, 5);
        let at_query_time =
            source_rows_in_window(input(300_000, Some(rows_per_ms)), width_ms, false, 5);
        assert!(
            close(at_ingestion, expected) && close(at_query_time, expected),
            "{rows_per_ms} rows per ms: {at_ingestion} and {at_query_time}, not {expected}"
        );
        // The rounded rows alone: 667 x 60 and 222 x 60.
        let rounded = source_rows_in_window(input(1_000, None), width_ms, true, 5);
        assert!(!close(rounded, expected), "{rows_per_ms} rows per ms");
        // Thirty 10 s windows hold what 300 s do.
        let ten_seconds =
            source_rows_in_window(input(300_000, Some(rows_per_ms)), 10_000, false, 30);
        assert!(close(30.0 * ten_seconds, rows_per_ms * 300_000.0));
    }
    // A rate its rows do not match (they were narrowed after it) is not
    // used: the rows over the window's share of their span.
    let narrowed = SourceRowsInput {
        rows: 30_000,
        raw_rows_span_ms: Some(300_000),
        raw_rows_per_ms: Some(1.0),
        source_rows_per_row: 1.0,
    };
    assert!(close(
        source_rows_in_window(narrowed, width_ms, false, 5),
        6_000.0
    ));
    // Rows an `Aggregate` built count the source rows behind them: 1,000
    // per-series sums of 300 samples each over 300 s hold 60,000 source
    // rows a 60 s window.
    let sums = SourceRowsInput {
        rows: 1_000,
        raw_rows_span_ms: Some(300_000),
        raw_rows_per_ms: None,
        source_rows_per_row: 300.0,
    };
    assert!(close(
        source_rows_in_window(sums, width_ms, false, 5),
        60_000.0
    ));
}

/// End to end: an ingestion-time chain over one second of a scan's rows
/// and a query-time chain over a 300 s scan, 10,000 series every 15 s,
/// fold the same rows per state (4: 40,000 rows a 60 s window over 10,000
/// series), as a merge above either is then costed alike.
#[test]
fn ingestion_and_query_time_chains_over_a_fractional_rate_fold_the_same_rows() {
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 10_000.0 / 15.0}},
        "sources": {
            "latency": {"series_count": 10_000, "metric_type": "gauge",
                "column_signs": {"value": "non_negative"}, "sample_interval": 15_000}
        }
    }))
    .unwrap();
    let chain_at = |output_state: ExecutionDataState| PhysicalASAPDAGNode {
        retention_ms: Some(300_000),
        output_state,
        parameters: Some(SketchParams::Kll { k: 547 }),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::KLL),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 60_000,
        }))
    };
    let folded = |scan_state: ExecutionDataState, window_ms: u64, chain: PhysicalASAPDAGNode| {
        let scan = PhysicalASAPDAGNode {
            output_state: scan_state,
            ..node(metric_scan("latency"))
        };
        let scan_usage = node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            Some(window_ms),
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let usage = node_resource_usage_and_cost(
            &chain,
            &[produced(&scan, &scan_usage)],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        (
            scan_usage.output_facts.statistics.rows,
            usage
                .output_facts
                .state_input_rows
                .and_then(|rows| rows.rows_per_state()),
        )
    };
    let at_ingestion = folded(
        ExecutionDataState::INGESTION_ROWS,
        60_000,
        chain_at(ExecutionDataState::INGESTION_SUMMARY),
    );
    let at_query_time = folded(
        ExecutionDataState::QUERY_ROWS,
        300_000,
        chain_at(ExecutionDataState::QUERY_ROWS),
    );
    assert_eq!(at_ingestion, (667, Some(4)));
    assert_eq!(at_query_time, (200_000, Some(4)));
}

/// Counts of failed logins by `user`: 400,000 users, rows arriving at
/// `rows_per_second`, through the operators `steps` names over a chain of
/// 10 s windows built at ingestion (`ingestion`) or at query time over an
/// hour of rows. Each step's output rows, and the rows its states fold in
/// all.
fn login_counts(rows_per_second: u64, ingestion: bool, steps: &[&str]) -> Vec<(u64, f64)> {
    use asap_types::ir::schema::DataType;
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": rows_per_second as f64}},
        "sources": {"login_fail": {"distinct_values_per_label": {"user": 400_000}}}
    }))
    .unwrap();
    let count = FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count);
    let user = Field::new("user", FieldDataType::Plain(DataType::Utf8), false);
    let states = Schema::new(vec![
        user.clone(),
        Field::new("count", count.clone(), false),
    ]);
    let hour = Duration::from_secs(3_600);
    let window_at =
        |output_state: ExecutionDataState, payload: ASAPOp<usize>| PhysicalASAPDAGNode {
            retention_ms: Some(3_600_000),
            output_state,
            output_schema: states.clone(),
            ..node(Payload::ASAP(payload))
        };
    let chain_state = match ingestion {
        true => ExecutionDataState::INGESTION_SUMMARY,
        false => ExecutionDataState::QUERY_ROWS,
    };
    let mut nodes = vec![
        PhysicalASAPDAGNode {
            output_schema: Schema::new(vec![user]),
            ..node(metric_scan("login_fail"))
        },
        window_at(
            chain_state,
            ASAPOp::SummaryTumblingWindowChain {
                child: 0,
                summary_type: count,
                input: SummaryUpdate::column(ColumnRef::SampleValue),
                reduction: Reduction::by(vec![0]),
                filter: None,
                tumbling_window_width_ms: 10_000,
            },
        ),
    ];
    nodes.extend(steps.iter().map(|&step| match step {
        "wider" => window_at(
            ExecutionDataState::INGESTION_SUMMARY,
            ASAPOp::SummaryMergeWindows {
                child: 0,
                tumbling_window_width_ms: 60_000,
            },
        ),
        "hour" => PhysicalASAPDAGNode {
            output_schema: states.clone(),
            ..node(Payload::NonASAP(NonASAPOp::TimeRange {
                range: Slot::Value(hour),
                kind: TimeRangeKind::Range,
                child: 0,
            }))
        },
        "40 users" => PhysicalASAPDAGNode {
            output_schema: states.clone(),
            ..node(Payload::NonASAP(NonASAPOp::Filter {
                pred: asap_types::ir::Predicate(in_list(0, "u", 40)),
                child: 0,
            }))
        },
        "merge" => PhysicalASAPDAGNode {
            output_schema: states.clone(),
            ..node(Payload::ASAP(ASAPOp::SummaryMerge {
                children: vec![0],
                group_by: None,
            }))
        },
        other => panic!("{other}"),
    }));
    let (rows, span_ms) = match ingestion {
        true => (rows_per_second, 1_000),
        false => (rows_per_second * 3_600, 3_600_000),
    };
    let mut input = raw_rows(&nodes[0], "login_fail", rows, span_ms);
    input.output_facts.unchanged_columns = ["user"].into();
    let mut outputs = Vec::new();
    for node in &nodes[1..] {
        let window_ms = Some(10_000);
        let inputs = [input];
        let usage = node_resource_usage_and_cost(
            node,
            &inputs,
            (1, 1.0),
            window_ms,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let rows = usage.output_facts.statistics.rows;
        let folded = usage.output_facts.state_input_rows.unwrap();
        outputs.push((rows, rows as f64 * folded.folded_rows_per_state.unwrap()));
        input = produced(node, &usage);
    }
    outputs
}

/// C1. A chain's window holds at most as many keyed groups as rows fall in
/// it, whichever builds it: 20,000 rows a second in 10 s windows are
/// 200,000 states a window, at ingestion time and over an hour of rows read
/// at query time alike.
#[test]
fn c1_a_window_holds_the_same_groups_at_either_timing() {
    for ingestion in [true, false] {
        assert_eq!(login_counts(20_000, ingestion, &[])[0].0, 200_000);
    }
}

/// C2. An hour of those windows merged holds every user, not one window's:
/// 400,000 groups folding the hour's 72,000,000 rows, from either chain.
#[test]
fn c2_a_merge_holds_the_groups_of_all_its_windows() {
    for ingestion in [true, false] {
        let merged = login_counts(20_000, ingestion, &["hour", "merge"])[2];
        assert_eq!(merged.0, 400_000, "ingestion: {ingestion}");
        assert!((merged.1 - 72e6).abs() < 1.0, "{merged:?}");
    }
}

/// C3. A 60 s window merged from 10 s ones holds the users of its 1,200,000
/// rows, and the hour of them every user.
#[test]
fn c3_a_wider_window_holds_the_groups_of_its_narrower_ones() {
    let outputs = login_counts(20_000, true, &["wider", "hour", "merge"]);
    assert_eq!(outputs[1].0, 400_000);
    assert!((outputs[1].1 - 1.2e6).abs() < 1.0, "{outputs:?}");
    assert_eq!(outputs[3].0, 400_000);
    assert!((outputs[3].1 - 72e6).abs() < 1.0, "{outputs:?}");
}

/// C4. Fewer rows than users: 10 a second reach at most 100 users a window
/// and 36,000 an hour.
#[test]
fn c4_sparse_keys_stay_within_the_rows() {
    for ingestion in [true, false] {
        let outputs = login_counts(10, ingestion, &["hour", "merge"]);
        assert_eq!((outputs[0].0, outputs[2].0), (100, 36_000));
    }
}

/// C5. Forty users kept below the merge or above it: 40 groups folding the
/// same rows, 40 of 400,000 users' share of the hour's.
#[test]
fn c5_a_key_filter_below_or_above_the_merge_keeps_the_same_groups() {
    for ingestion in [true, false] {
        let below = login_counts(20_000, ingestion, &["hour", "40 users", "merge"])[3];
        let above = login_counts(20_000, ingestion, &["hour", "merge", "40 users"])[3];
        for kept in [below, above] {
            assert_eq!(kept.0, 40, "{below:?} {above:?}");
            assert!((kept.1 - 7_200.0).abs() < 1e-6, "{below:?} {above:?}");
        }
    }
}

/// A projection that computes a column keeps the rows an `Aggregate` folded
/// but not their sign fact: `-sum_over_time(m[5m])` of non-negative samples
/// is not non-negative, so a summary over it is not costed as one. A
/// projection leaving its columns as they are passes the fact on.
#[test]
fn a_negating_projection_drops_the_non_negative_fact() {
    use asap_types::ir::scalar::{ExprSemantics, ProjectItem};
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let sums = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::PerEntity),
        measures: vec![Slot::Value(AggIntent::Sum { col: None })],
        output_names: vec![String::new()],
        filters: vec![],
        having: None,
        child: 0,
    }));
    let summed = ProducerOutput {
        output_facts: OutputFacts {
            folded_per_row: Some(StateInputRows {
                folded_rows_per_state: Some(300.0),
                non_negative: true,
                ..StateInputRows::UNKNOWN
            }),
            ..raw_rows(&sums, "latency", 1_000, 300_000)
                .output_facts
                .clone()
        },
        ..raw_rows(&sums, "latency", 1_000, 300_000)
    };
    let projected = |expr| {
        let project = node(Payload::NonASAP(NonASAPOp::Project {
            cols: vec![ProjectItem { alias: None, expr }],
            child: 0,
        }));
        node_resource_usage_and_cost(
            &project,
            std::slice::from_ref(&summed),
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap()
        .output_facts
        .folded_per_row
        .unwrap()
    };
    let negated = projected(ScalarExpr::Negative {
        expr: Box::new(ScalarExpr::Column(0)),
        semantics: ExprSemantics::Promql,
    });
    assert!(!negated.non_negative);
    assert_eq!(negated.rows_per_state(), Some(300));
    assert!(projected(ScalarExpr::Column(0)).non_negative);
}

/// A `Scan` of `m` (1,000 series sampled every second) kept at ingestion
/// time for 390 s scans the 1,000 rows arriving each second, as the same
/// `Scan` not kept does, and its detail says so; its readers read the
/// 390,000 rows it keeps.
#[test]
fn a_scan_kept_at_ingestion_time_describes_the_rows_it_scans() {
    use asap_types::workload::DurationMs;
    let settings = CostInputs::default();
    let mut data = DataWorkload::sampled_every(["m".to_string()], DurationMs(1_000));
    for facts in data.sources.values_mut() {
        facts.series_count = Some(1_000);
    }
    let usage = |lifetime: Lifetime, retention_ms: Option<u64>| {
        let scan = PhysicalASAPDAGNode {
            output_state: ExecutionDataState::INGESTION_ROWS,
            lifetime,
            retention_ms,
            ..node(metric_scan("m"))
        };
        let usage = node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        (
            usage.cost.detail,
            usage.cpu_ops_per_second,
            usage.output_facts.statistics.rows,
        )
    };
    let (kept_detail, kept_cpu_ops_per_second, kept_rows_read) = usage(
        Lifetime::AcrossEvaluations(StorageMedium::Memory),
        Some(390_000),
    );
    let (_, arriving_cpu_ops_per_second, _) = usage(Lifetime::None, None);
    assert!(
        kept_detail.starts_with("scan 1000 samples"),
        "{kept_detail}"
    );
    assert_eq!(kept_cpu_ops_per_second, arriving_cpu_ops_per_second);
    assert_eq!(kept_rows_read, 390_000);
}

// IN-list selectivity:
// a predicate `column IN (k values)` on a source column passed on unchanged
// whose `distinct_values_per_label` the sources declare (N) keeps k/N of
// the rows, wherever it is evaluated; anything else keeps every row.

/// `auth`: 100,000 series of `(ts, host, user, value)` sampled every 10 s
/// (10,000 rows per second, 10 per ms), 10,000 hosts and 100,000 users;
/// `host` declared only when `host_declared`.
fn auth_data(host_declared: bool) -> DataWorkload {
    let labels = match host_declared {
        true => serde_json::json!({"host": 10_000, "user": 100_000}),
        false => serde_json::json!({"user": 100_000}),
    };
    serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 10_000.0}},
        "sources": {"auth": {"series_count": 100_000, "sample_interval": 10_000,
            "distinct_values_per_label": labels}}
    }))
    .unwrap()
}

/// `auth`'s rows: `(ts, host, user, value)`.
fn auth_schema() -> Schema {
    use asap_types::ir::schema::DataType;
    Schema::new(vec![
        Field::plain("ts", DataType::Timestamp, false),
        Field::plain("host", DataType::Utf8, false),
        Field::plain("user", DataType::Utf8, false),
        Field::plain("value", DataType::Float64, false),
    ])
}

/// `auth`'s column `host`, `user` or `value` in [`auth_schema`].
const HOST: usize = 1;
const USER: usize = 2;
const VALUE: usize = 3;

/// The literal `'{prefix}{i}'`.
fn text(prefix: &str, i: usize) -> ScalarExpr<usize> {
    ScalarExpr::Literal(asap_types::ir::scalar::ScalarValue::Utf8(format!(
        "{prefix}{i}"
    )))
}

/// `column IN ('{prefix}0', …)` of `values` values.
fn in_list(column: usize, prefix: &str, values: usize) -> ScalarExpr<usize> {
    ScalarExpr::InList {
        expr: Box::new(ScalarExpr::Column(column)),
        list: (0..values).map(|i| text(prefix, i)).collect(),
        negated: false,
    }
}

/// `column = '{prefix}i'`.
fn equals(column: usize, prefix: &str, i: usize) -> ScalarExpr<usize> {
    ScalarExpr::Compare {
        left: Box::new(ScalarExpr::Column(column)),
        op: asap_types::ir::scalar::CompareOpKind::Eq,
        right: Box::new(text(prefix, i)),
        semantics: asap_types::ir::scalar::ExprSemantics::Sql,
    }
}

/// `column = '{prefix}0' OR …` of `values` equalities: Pass 2's
/// compensation shape (`rules/rollup/compensation.rs`).
fn or_of_equalities(column: usize, prefix: &str, values: usize) -> ScalarExpr<usize> {
    ScalarExpr::BoolOr((0..values).map(|i| equals(column, prefix, i)).collect())
}

/// A query-time `Filter(pred)` with output schema `schema`.
fn filter_node(pred: ScalarExpr<usize>, schema: Schema) -> PhysicalASAPDAGNode {
    PhysicalASAPDAGNode {
        output_schema: schema,
        ..node(Payload::NonASAP(NonASAPOp::Filter {
            pred: asap_types::ir::scalar::Predicate(pred),
            child: 0,
        }))
    }
}

/// A `Scan` of `auth` under `predicates`, at `timing`.
fn auth_scan(predicates: Vec<ScalarExpr<usize>>, timing: ExecutionTiming) -> PhysicalASAPDAGNode {
    PhysicalASAPDAGNode {
        output_state: match timing {
            ExecutionTiming::IngestionTime => ExecutionDataState::INGESTION_ROWS,
            ExecutionTiming::QueryTime => ExecutionDataState::QUERY_ROWS,
        },
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: "auth".into(),
            },
            predicates: predicates
                .into_iter()
                .map(asap_types::ir::scalar::Predicate)
                .collect(),
            schema: auth_schema(),
        }))
    }
}

/// `rows` raw rows of `auth` spanning 10 s, as `producer` (of
/// [`auth_schema`]) outputs them: `host`, `user` and `value` unchanged.
fn auth_rows(producer: &PhysicalASAPDAGNode, rows: u64) -> ProducerOutput<'_> {
    let mut output = raw_rows(producer, "auth", rows, 10_000);
    output.output_facts.unchanged_columns = ["host", "user", "value"].into();
    output
}

/// The usage of `filter` over `input` (query time) under `data`.
fn filtered<'a>(
    filter: &'a PhysicalASAPDAGNode,
    input: ProducerOutput<'a>,
    data: &DataWorkload,
    settings: &'a CostInputs,
) -> NodeResourceUsageAndCost<'a> {
    node_resource_usage_and_cost(
        filter,
        &[input],
        (1, 1.0),
        None,
        None,
        data,
        settings,
        &[],
        None,
    )
    .unwrap()
}

/// A query-time `host IN (10 values)` over 100,000 raw rows of `auth`
/// (10,000 hosts declared) keeps 10/10,000 of them, 100, and evaluates its
/// predicate on each of the 100,000 it reads, as a `TRUE` filter does.
#[test]
fn a_filter_keeps_its_in_list_share_of_rows() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let rows = node(Payload::NonASAP(NonASAPOp::TimeRange {
        range: Slot::Value(Duration::from_secs(10)),
        kind: TimeRangeKind::Range,
        child: 0,
    }));
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..rows
    };
    let selecting = filter_node(in_list(HOST, "h", 10), auth_schema());
    let usage = filtered(&selecting, auth_rows(&rows, 100_000), &data, &settings);
    assert_eq!(usage.output_facts.statistics.rows, 100);
    assert!(
        usage
            .cost
            .detail
            .starts_with("filter: keep 100 of 100000 rows"),
        "{}",
        usage.cost.detail
    );
    let all = filter_node(
        ScalarExpr::Literal(asap_types::ir::scalar::ScalarValue::Boolean(true)),
        auth_schema(),
    );
    let all = filtered(&all, auth_rows(&rows, 100_000), &data, &settings);
    // A lookup for each of the 100,000 rows.
    assert_close(
        usage.cpu_ops_per_second - all.cpu_ops_per_second,
        100_000.0
            * 3.0
            * crate::node::operations_per_unit::FILTER_OPERATIONS_PER_ROW_PER_COMPARED_VALUE,
        1e-9,
        "the IN-list's compared values",
    );
}

/// Pass 2's compensation `host = 'h0' OR … OR host = 'h9'` is the same
/// 10-value IN-list: it keeps 100 of 100,000 rows.
#[test]
fn an_or_of_equalities_keeps_the_share_of_its_in_list() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let selecting = filter_node(or_of_equalities(HOST, "h", 10), auth_schema());
    let usage = filtered(&selecting, auth_rows(&rows, 100_000), &data, &settings);
    assert_eq!(usage.output_facts.statistics.rows, 100);
}

/// `host = 'h1'` keeps one host of 10,000: 10 of 100,000 rows.
#[test]
fn an_equality_keeps_one_value() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let selecting = filter_node(equals(HOST, "h", 1), auth_schema());
    let usage = filtered(&selecting, auth_rows(&rows, 100_000), &data, &settings);
    assert_eq!(usage.output_facts.statistics.rows, 10);
}

/// A query-time scan of 10 min of `auth` under `host IN (10 values)`
/// selects the 10 hosts' series before reading their samples (a label
/// IN-list selects series): it reads and outputs 6,000 of the 6,000,000
/// rows, which still span 10 min, at 0.01 rows per ms.
#[test]
fn a_query_time_scan_keeps_its_predicates_share() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let scan = |predicates| {
        let scan = auth_scan(predicates, ExecutionTiming::QueryTime);
        let usage = node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            Some(600_000),
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        (
            usage.output_facts.statistics.rows,
            usage.output_facts.raw_rows_span_ms,
            usage.output_facts.raw_rows_per_ms,
            usage.scanned_bytes_per_second,
        )
    };
    let (all_rows, _, _, all_scanned) = scan(vec![]);
    assert_eq!(all_rows, 6_000_000);
    let (rows, span_ms, rows_per_ms, scanned) = scan(vec![in_list(HOST, "h", 10)]);
    assert_eq!(rows, 6_000);
    assert_eq!(span_ms, Some(600_000));
    assert_eq!(rows_per_ms, Some(0.01));
    // It reads the selected rows only.
    assert_eq!(scanned * 1_000.0, all_scanned);
}

/// The raw data a query-time scan keeps is every row its window holds,
/// whatever its predicates select: the 10 min of `auth` under `host IN (10
/// values)` keep the 6,000,000 rows' bytes, not the 6,000 it reads.
#[test]
fn a_query_time_scan_keeps_every_raw_row_whatever_it_selects() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let kept_bytes = |predicates| {
        let scan = auth_scan(predicates, ExecutionTiming::QueryTime);
        node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            Some(600_000),
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap()
        .raw_scan
        .expect("a query-time scan keeps raw data")
        .1
    };
    assert_eq!(kept_bytes(vec![in_list(HOST, "h", 10)]), kept_bytes(vec![]));
}

/// An ingestion-time scan under `host IN (10 values)` sees every
/// arriving row (10,000 a second, the CPU of an unfiltered scan plus its
/// predicate on each, 1 + 3 x 2.4 operations) and passes on the 10 a
/// second of the selected hosts, at 0.01 rows per ms.
#[test]
fn an_ingestion_time_scan_reads_every_arriving_row() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let all = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let all =
        node_resource_usage_and_cost(&all, &[], (1, 1.0), None, None, &data, &settings, &[], None)
            .unwrap();
    assert_eq!(all.output_facts.statistics.rows, 10_000);
    let selecting = auth_scan(vec![in_list(HOST, "h", 10)], ExecutionTiming::IngestionTime);
    let usage = node_resource_usage_and_cost(
        &selecting,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 10);
    assert_eq!(usage.output_facts.raw_rows_per_ms, Some(0.01));
    assert_close(
        usage.cpu_ops_per_second,
        all.cpu_ops_per_second + 10_000.0 * (1.0 + 3.0 * 2.4),
        1e-9,
        "every arriving row and its predicate",
    );
}

/// A 10 s count-by-user chain at ingestion time over an ingestion-time
/// scan of `auth` under `host IN (10 values)` counts the selected hosts'
/// rows: 100 a window (0.01 rows per ms), into at most
/// 100 users' states, not 100,000.
#[test]
fn an_ingestion_time_chain_over_a_filtered_scan_counts_the_kept_rows_and_groups() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let scan = auth_scan(vec![in_list(HOST, "h", 10)], ExecutionTiming::IngestionTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let chain = PhysicalASAPDAGNode {
        output_state: ExecutionDataState::INGESTION_SUMMARY,
        retention_ms: Some(600_000),
        output_schema: Schema::new(vec![
            Field::new(
                "state",
                FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
                false,
            ),
            Field::plain("user", asap_types::ir::schema::DataType::Utf8, false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
            input: SummaryUpdate::column(ColumnRef::Wildcard),
            reduction: Reduction::by(vec![USER]),
            filter: None,
            tumbling_window_width_ms: 10_000,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &chain,
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 100);
    assert!(
        usage.cost.detail.contains("for 100 groups"),
        "{}",
        usage.cost.detail
    );
}

/// The usage of a query-time `count(*) GROUP BY key` over a query-time
/// scan of 10 min of `auth` under `host IN (10 values)`.
fn count_by_over_selected_hosts(key: usize) -> u64 {
    count_by_over_selected_hosts_of(key, &auth_data(true))
}

/// [`count_by_over_selected_hosts`] over `data`.
fn count_by_over_selected_hosts_of(key: usize, data: &DataWorkload) -> u64 {
    let settings = CostInputs::default();
    let scan = auth_scan(vec![in_list(HOST, "h", 10)], ExecutionTiming::QueryTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::by(vec![key])),
        measures: vec![Slot::Value(asap_types::ir::operator::AggIntent::Count)],
        output_names: vec!["c".into()],
        filters: vec![],
        having: None,
        child: 0,
    }));
    let usage = node_resource_usage_and_cost(
        &aggregate,
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        None,
        None,
        data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let detail = &usage.cost.detail;
    let groups = detail
        .split(" groups")
        .next()
        .and_then(|head| head.rsplit(' ').next())
        .and_then(|groups| groups.parse().ok());
    groups.unwrap_or_else(|| panic!("no group count in {detail}"))
}

/// What two inputs' IN-lists on `host` leave, each 2 of 10,000 hosts:
/// `m{host=~"a|b"} or m{host=~"c|d"}` passes on the rows of both, 4 hosts
/// and their 0.0004 of the rows; a merge of windows filtered by the same
/// IN-list keeps its 2.
#[test]
fn a_union_of_one_source_sums_its_inputs_kept_values_and_a_merge_keeps_the_most() {
    let two = || {
        BTreeMap::from([(
            "host",
            KeptValues {
                distinct_value_count: 2,
                row_share: 0.0002,
            },
        )])
    };
    let (kept, sources) = (two(), BTreeSet::from(["m"]));
    let input = || UnionInput {
        kept_values_per_column: &kept,
        sources: &sources,
        source_rows_per_ms: Some(10.0),
    };
    let union = kept_values_of_union(&[input(), input()]);
    assert_eq!(union["host"].distinct_value_count, 4);
    assert!((union["host"].row_share - 0.0004).abs() < 1e-12);
    let mut merge = two();
    keep_columns_restricted_in(&mut merge, &two());
    assert_eq!(merge, two());
}

/// `a{host IN $Y} or b{host IN $Y}`, the heaviest hosts holding 0.3 of
/// each source's rows: together they hold 0.3 of the rows of both, not
/// 0.6; with `b` receiving three times `a`'s rows and its hosts holding
/// 0.1 of them, 0.15 (each share weighted by its source's rows).
#[test]
fn a_union_of_several_sources_weights_each_share_by_its_rows() {
    let of = |row_share: f64| {
        BTreeMap::from([(
            "host",
            KeptValues {
                distinct_value_count: 10,
                row_share,
            },
        )])
    };
    let (a, b) = (BTreeSet::from(["a"]), BTreeSet::from(["b"]));
    let union = |a_share: f64, b_share: f64, b_rate: f64| {
        let (a_kept, b_kept) = (of(a_share), of(b_share));
        kept_values_of_union(&[
            UnionInput {
                kept_values_per_column: &a_kept,
                sources: &a,
                source_rows_per_ms: Some(10.0),
            },
            UnionInput {
                kept_values_per_column: &b_kept,
                sources: &b,
                source_rows_per_ms: Some(b_rate),
            },
        ])["host"]
    };
    assert!((union(0.3, 0.3, 10.0).row_share - 0.3).abs() < 1e-12);
    assert!((union(0.3, 0.1, 30.0).row_share - 0.15).abs() < 1e-12);
    assert_eq!(union(0.3, 0.3, 10.0).distinct_value_count, 20);
}

/// A union, a `Concat` and a PromQL `or` pass on the rows of all their
/// inputs; a join and a PromQL `and` do not.
#[test]
fn unions_concats_and_promql_or_pass_on_every_inputs_rows() {
    use asap_types::ir::operator::arguments::{
        BinaryOpKind, PromQLVectorSetOpKind, RelationalSetOpKind,
    };
    use asap_types::ir::BinaryOperator;
    let set = |kind: PromQLVectorSetOpKind| {
        Payload::NonASAP(NonASAPOp::BinaryOp {
            operator: BinaryOperator {
                checked_relative_division: false,
                checked_finite_division: false,
                kind: BinaryOpKind::Set(kind),
                vector_match: None,
            },
            return_bool: false,
            lhs: 0,
            rhs: 1,
        })
    };
    let union = Payload::NonASAP(NonASAPOp::SetOp {
        kind: RelationalSetOpKind::Union,
        all: true,
        left: 0,
        right: 1,
    });
    let concat = Payload::NonASAP(NonASAPOp::Concat {
        children: vec![0, 1],
    });
    for payload in [union, concat, set(PromQLVectorSetOpKind::Or)] {
        assert!(passes_on_every_inputs_rows(&payload), "{payload:?}");
    }
    assert!(!passes_on_every_inputs_rows(&set(
        PromQLVectorSetOpKind::And
    )));
}
/// `GROUP BY host` under `host IN (10 values)` has the 10 kept hosts
/// as its groups, not min(10,000 hosts, 6,000 rows).
#[test]
fn a_restricted_group_key_has_its_kept_values_as_groups() {
    assert_eq!(count_by_over_selected_hosts(HOST), 10);
}

/// `GROUP BY user` under `host IN (10 values)`: each series has one
/// host, so the selected series are 100,000 x 10/10,000 = 100, which bound
/// the users, not min(100,000 users, 6,000 rows).
#[test]
fn a_grouping_on_another_label_is_bounded_by_the_selected_series() {
    assert_eq!(count_by_over_selected_hosts(USER), 100);
}

/// `(state, host, user)` rows of exact count states.
fn host_user_count_states_schema() -> Schema {
    use asap_types::ir::schema::DataType;
    Schema::new(vec![
        Field::new(
            "state",
            FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
            false,
        ),
        Field::plain("host", DataType::Utf8, false),
        Field::plain("user", DataType::Utf8, false),
    ])
}

/// A key filter over kept states: `host = 'h0' OR …` (10 hosts) over
/// 100,000 `(host, user)` count states of `auth` keeps 100 of them, and a
/// merge by user over those merges 100 states into 100 groups, not
/// 100,000 into 100,000.
#[test]
fn a_merge_by_key_over_a_filtered_state_merges_the_kept_states() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let states = PhysicalASAPDAGNode {
        output_schema: host_user_count_states_schema(),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let states_output = ProducerOutput {
        payload: &states.payload,
        output_schema: &states.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows: 100_000,
                bytes: 100_000 * 40,
            },
            sources: BTreeSet::from(["auth"]),
            family: StateFamily::Exact(&ExactKind::Count),
            unchanged_columns: ["host", "user"].into(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: true,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    };
    let compensation = filter_node(
        or_of_equalities(HOST, "h", 10),
        host_user_count_states_schema(),
    );
    let kept = filtered(&compensation, states_output, &data, &settings);
    assert_eq!(kept.output_facts.statistics.rows, 100);
    let merge = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::new(
                "state",
                FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
                false,
            ),
            Field::plain("user", asap_types::ir::schema::DataType::Utf8, false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: Some(vec![USER]),
        }))
    };
    let usage = node_resource_usage_and_cost(
        &merge,
        &[produced(&compensation, &kept)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert!(
        usage.cost.detail.starts_with("merge 100 states into 100;"),
        "{}",
        usage.cost.detail
    );
}

/// `host IN (100 values)` at the scan, then `host IN (10 of them)`
/// above it: the second keeps 10 of the 100 hosts left, not 10 of 10,000,
/// so together they keep 10/10,000 of the 6,000,000 rows, 6,000.
#[test]
fn a_second_in_list_on_the_same_column_narrows_the_kept_values() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let scan = auth_scan(vec![in_list(HOST, "h", 100)], ExecutionTiming::QueryTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(scan_usage.output_facts.statistics.rows, 60_000);
    let narrower = filter_node(in_list(HOST, "h", 10), auth_schema());
    let usage = filtered(&narrower, produced(&scan, &scan_usage), &data, &settings);
    assert_eq!(usage.output_facts.statistics.rows, 6_000);
}

/// IN-lists on two independent columns multiply: `host IN (10)` and
/// `user IN (5,000)` keep 10/10,000 x 5,000/100,000 of 6,000,000 rows,
/// 300. (5,000 users rather than 5, whose 0.3 rows would round
/// to the 1-row floor and hide the product.)
#[test]
fn in_lists_on_two_columns_multiply() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let scan = auth_scan(vec![], ExecutionTiming::QueryTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let both = filter_node(
        ScalarExpr::BoolAnd(vec![in_list(HOST, "h", 10), in_list(USER, "u", 5_000)]),
        auth_schema(),
    );
    let usage = filtered(&both, produced(&scan, &scan_usage), &data, &settings);
    assert_eq!(usage.output_facts.statistics.rows, 300);
}

/// An IN-list of more values than the column takes (20,000
/// of 10,000 hosts) keeps every row.
#[test]
fn more_values_than_the_column_takes_keep_every_row() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let selecting = filter_node(in_list(HOST, "h", 20_000), auth_schema());
    let usage = filtered(&selecting, auth_rows(&rows, 100_000), &data, &settings);
    assert_eq!(usage.output_facts.statistics.rows, 100_000);
}

/// Without `host` in `distinct_values_per_label`, an IN-list
/// on it keeps every row: a filter, a query-time scan and a grouping see
/// what they see without the predicate, and cost that plus evaluating it,
/// 10 compared values per row read
/// (`FILTER_OPERATIONS_PER_ROW_PER_COMPARED_VALUE`; a scan's predicates
/// also `FILTER_OPERATIONS_PER_ROW`).
#[test]
fn an_undeclared_column_keeps_every_row() {
    let settings = CostInputs::default();
    let data = auth_data(false);
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let selecting = filter_node(in_list(HOST, "h", 10), auth_schema());
    let all = filter_node(
        ScalarExpr::Literal(asap_types::ir::scalar::ScalarValue::Boolean(true)),
        auth_schema(),
    );
    let selected = filtered(&selecting, auth_rows(&rows, 100_000), &data, &settings);
    let every = filtered(&all, auth_rows(&rows, 100_000), &data, &settings);
    assert_eq!(
        selected.output_facts.statistics,
        every.output_facts.statistics
    );
    use crate::node::operations_per_unit::{
        FILTER_OPERATIONS_PER_ROW, FILTER_OPERATIONS_PER_ROW_PER_COMPARED_VALUE,
    };
    let cost_per_op = crate::ResourceUnitCost::illustrative().cost_per_cpu_op;
    assert_close(
        selected.cost.cost_per_second.unwrap() - every.cost.cost_per_second.unwrap(),
        100_000.0 * 3.0 * FILTER_OPERATIONS_PER_ROW_PER_COMPARED_VALUE * cost_per_op,
        1e-6,
        "the filter's compared values",
    );
    let scan = |predicates| {
        let scan = auth_scan(predicates, ExecutionTiming::QueryTime);
        let usage = node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            Some(600_000),
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        (
            usage.output_facts.statistics,
            usage.output_facts.raw_rows_per_ms,
            usage.cost.cost_per_second.unwrap(),
        )
    };
    let (selected_rows, selected_rate, selected_cost) = scan(vec![in_list(HOST, "h", 10)]);
    let (every_rows, every_rate, every_cost) = scan(vec![]);
    assert_eq!((selected_rows, selected_rate), (every_rows, every_rate));
    assert_close(
        selected_cost - every_cost,
        6_000_000.0
            * (FILTER_OPERATIONS_PER_ROW + 3.0 * FILTER_OPERATIONS_PER_ROW_PER_COMPARED_VALUE)
            * cost_per_op,
        1e-6,
        "the scan's predicate",
    );
}

/// Only `In` constraints have a share: `host NOT IN
/// (…)`, `value > 3` and `lower(host) IN (…)` (a computed column) keep
/// every row.
#[test]
fn not_in_ranges_and_computed_columns_keep_every_row() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let not_in = ScalarExpr::InList {
        expr: Box::new(ScalarExpr::Column(HOST)),
        list: (0..10).map(|i| text("h", i)).collect(),
        negated: true,
    };
    let range = ScalarExpr::Compare {
        left: Box::new(ScalarExpr::Column(VALUE)),
        op: asap_types::ir::scalar::CompareOpKind::Gt,
        right: Box::new(ScalarExpr::Literal(
            asap_types::ir::scalar::ScalarValue::Float64(3.0),
        )),
        semantics: asap_types::ir::scalar::ExprSemantics::Sql,
    };
    let computed = ScalarExpr::InList {
        expr: Box::new(ScalarExpr::FunctionCall {
            name: "lower".into(),
            args: vec![ScalarExpr::Column(HOST)],
        }),
        list: (0..10).map(|i| text("h", i)).collect(),
        negated: false,
    };
    for pred in [not_in, range, computed] {
        let shown = format!("{pred:?}");
        let selecting = filter_node(pred, auth_schema());
        let usage = filtered(&selecting, auth_rows(&rows, 100_000), &data, &settings);
        assert_eq!(usage.output_facts.statistics.rows, 100_000, "{shown}");
    }
}

/// A share never rounds a non-empty input to no rows: 3 rows
/// under `host IN (10 of 10,000)` keep 1; no rows keep none.
#[test]
fn the_share_never_rounds_rows_to_zero() {
    let settings = CostInputs::default();
    let data = auth_data(true);
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let selecting = filter_node(in_list(HOST, "h", 10), auth_schema());
    let three = filtered(&selecting, auth_rows(&rows, 3), &data, &settings);
    assert_eq!(three.output_facts.statistics.rows, 1);
    let mut none = auth_rows(&rows, 0);
    none.output_facts.statistics = EdgeStatistics { rows: 0, bytes: 0 };
    let none = filtered(&selecting, none, &data, &settings);
    assert_eq!(none.output_facts.statistics.rows, 0);
}

/// Rows per host are assumed uniform: a filter whose IN-list
/// keeps a share of `auth`'s rows names that assumption once, for `auth`
/// and `host`; an IN-list on an undeclared column (share 1) assumes
/// nothing.
#[test]
fn an_in_list_share_names_the_uniform_rows_per_value_assumption() {
    let settings = CostInputs::default();
    let rows = PhysicalASAPDAGNode {
        output_schema: auth_schema(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(10)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let selecting = filter_node(in_list(HOST, "h", 10), auth_schema());
    let declared = auth_data(true);
    let usage = filtered(&selecting, auth_rows(&rows, 100_000), &declared, &settings);
    assert_eq!(
        usage.cost.assumed_data_facts,
        [AssumedDataFact {
            sources: vec!["auth".into()],
            assumption: DataFactAssumption::UniformRowsPerValue {
                column: "host".into()
            },
        }]
    );
    let undeclared = auth_data(false);
    let usage = filtered(
        &selecting,
        auth_rows(&rows, 100_000),
        &undeclared,
        &settings,
    );
    assert!(usage.cost.assumed_data_facts.is_empty());
}

// Cost calibration against a deployment's measurements: the per-series scan
// unit, named scan and filter constants, and the groups a window reaches.

/// A deployment's measured cost file with one query-time `Scan` entry:
/// `ns_per_row` per row read and `ns_per_series` per series visited.
fn measured_scan(ns_per_row: f64, ns_per_series: f64) -> CostInputs {
    use crate::{MeasuredOperationCosts, OperatorCost};
    CostInputs {
        measured_operation_costs: MeasuredOperationCosts {
            operators: vec![OperatorCost {
                operator: OperatorKind::Scan,
                phase: Some(ExecutionTiming::QueryTime),
                sketch: None,
                exact: None,
                measure: None,
                ns_per_unit: ns_per_row,
                ns_per_series,
                ns_per_invocation: 0.0,
                memory_bytes_per_state: None,
                stored_bytes_per_state: None,
                ns_per_state_emitted: 0.0,
                measured_series_count: None,
                measures: vec![],
                repeated_read: None,
                filtered_read: None,
            }],
            ..MeasuredOperationCosts::default()
        },
        ..CostInputs::default()
    }
}

/// `auth` declaring `series` series, each sampled so that the source
/// receives 10,000 rows per second.
fn auth_data_with_series(series: u64) -> DataWorkload {
    let mut data = auth_data(true);
    for facts in data.sources.values_mut() {
        facts.series_count = Some(series);
        facts.sample_interval = Some(asap_types::workload::DurationMs(series / 10));
    }
    data
}

/// A measured `Scan` entry charges each series the scan visits beside
/// each row it reads: 10 min of `auth` (6,000,000 rows) at 41 ns per row
/// and 8,700 ns per series is 246 + 870 = 1,116 ms over its 100,000
/// series and 246 + 87 = 333 ms over 10,000. Without `ns_per_series` the
/// two read the same 246 ms.
#[test]
fn a_measured_scan_charges_each_series_it_visits() {
    let scan = auth_scan(vec![], ExecutionTiming::QueryTime);
    let work_ms = |settings: &CostInputs, series: u64| {
        node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            Some(600_000),
            None,
            &auth_data_with_series(series),
            settings,
            &[],
            None,
        )
        .unwrap()
        .work_ms_per_execution
    };
    let with_series = measured_scan(41.0, 8_700.0);
    assert_close(
        work_ms(&with_series, 100_000),
        1_116.0,
        1e-9,
        "100,000 series",
    );
    assert_close(work_ms(&with_series, 10_000), 333.0, 1e-9, "10,000 series");
    let rows_only = measured_scan(41.0, 0.0);
    assert_close(work_ms(&rows_only, 100_000), 246.0, 1e-9, "per row only");
}

/// `ns_per_series` is a number like every other measured cost: a negative one
/// is refused.
#[test]
fn a_negative_ns_per_series_is_refused() {
    let settings = measured_scan(41.0, -1.0);
    assert!(settings.validate().is_err());
}

/// A 10 s count chain at ingestion time over every arriving row of `auth`
/// (10,000 rows per second), grouped by `keys`, retained 10 min.
fn auth_count_chain(keys: Vec<usize>) -> PhysicalASAPDAGNode {
    PhysicalASAPDAGNode {
        output_state: ExecutionDataState::INGESTION_SUMMARY,
        retention_ms: Some(600_000),
        lifetime: Lifetime::AcrossEvaluations(StorageMedium::Memory),
        output_schema: Schema::new(vec![
            Field::new(
                "state",
                FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
                false,
            ),
            Field::plain("host", asap_types::ir::schema::DataType::Utf8, false),
            Field::plain("user", asap_types::ir::schema::DataType::Utf8, false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
            input: SummaryUpdate::column(ColumnRef::Wildcard),
            reduction: Reduction::by(keys),
            filter: None,
            tumbling_window_width_ms: 10_000,
        }))
    }
}

/// `auth` arriving at 10,000 rows per second with no sample interval
/// declared, so its rows fall on the groups at random.
fn auth_data_unsampled() -> DataWorkload {
    let mut data = auth_data(true);
    for facts in data.sources.values_mut() {
        facts.sample_interval = None;
    }
    data
}

/// A window holds a state only for the groups its rows reach: a 10 s
/// window of `auth` (rows at random, no sample interval) holds 100,000
/// rows over its 100,000 (host, user) groups, of which 100,000 · (1 −
/// e^−1) = 63,212 appear (`expected_distinct_values`). So the chain emits
/// 6,321.2 states per second, not 10,000, and keeps its 60 sealed windows
/// and the one being built at 63,212 states each.
#[test]
fn a_chain_emits_and_keeps_states_only_for_the_groups_its_windows_reach() {
    let settings = CostInputs::default();
    let data = auth_data_unsampled();
    let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let chain = auth_count_chain(vec![HOST, USER]);
    let usage = node_resource_usage_and_cost(
        &chain,
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    // Its readers read every group's state per window (the measured merge
    // costs were fitted on those counts); its memory holds those reached.
    assert_eq!(usage.output_facts.statistics.rows, 100_000, "the groups");
    assert!(
        usage.cost.detail.contains("6321.2 states emitted"),
        "{}",
        usage.cost.detail
    );
    let window_bytes = usage.output_facts.statistics.bytes as f64 * -(-1.0_f64).exp_m1();
    assert_close(
        usage.cost.memory_and_disk.average_memory_bytes,
        61.0 * window_bytes,
        1e-3,
        "61 windows of the groups reached",
    );
}

/// A stored window's file bytes count only the states its rows reach,
/// as its decoded bytes do: the chain above, kept on disk with a measured
/// 8 file bytes per state, stores 63,212 × 8 bytes per window, so its
/// stored-to-decoded ratio is 8 bytes per state over the decoded bytes per
/// state, whatever share of the groups a window reaches.
#[test]
fn a_stored_window_counts_the_file_bytes_of_the_groups_it_reaches() {
    let data = auth_data_unsampled();
    let disk_bytes = |stored_bytes_per_state: Option<f64>| {
        let mut settings = CostInputs::default();
        settings
            .measured_operation_costs
            .operators
            .push(crate::OperatorCost {
                operator: OperatorKind::SummaryTumblingWindowChain,
                phase: Some(ExecutionTiming::IngestionTime),
                sketch: None,
                exact: Some(ExactKind::Count),
                measure: None,
                ns_per_unit: 10.0,
                ns_per_series: 0.0,
                ns_per_invocation: 0.0,
                memory_bytes_per_state: None,
                stored_bytes_per_state,
                ns_per_state_emitted: 0.0,
                measured_series_count: None,
                measures: Vec::new(),
                repeated_read: None,
                filtered_read: None,
            });
        let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
        let scan_usage = node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let chain = PhysicalASAPDAGNode {
            lifetime: Lifetime::AcrossEvaluations(StorageMedium::Disk),
            ..auth_count_chain(vec![HOST, USER])
        };
        let usage = node_resource_usage_and_cost(
            &chain,
            &[produced(&scan, &scan_usage)],
            (1, 1.0),
            Some(10_000),
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        (
            usage.cost.memory_and_disk.disk_bytes as f64,
            usage.output_facts.statistics,
        )
    };
    let (decoded, statistics) = disk_bytes(None);
    let (stored, _) = disk_bytes(Some(8.0));
    let decoded_bytes_per_state = statistics.bytes as f64 / statistics.rows as f64;
    assert_close(
        stored / decoded,
        8.0 / decoded_bytes_per_state,
        1e-3,
        "stored over decoded bytes",
    );
}

/// Periodic series: `auth`'s 100,000 series each sampled every 10 s
/// put exactly one row of every series in a 10 s window, so the window
/// holds all 100,000 states (random draws would say 63,212); 10,000 series
/// every 15 s in 10 s windows hold 2/3 of them.
#[test]
fn a_chain_over_periodic_series_reaches_rows_over_groups_of_them() {
    let settings = CostInputs::default();
    let emitted = |data: &DataWorkload| {
        let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
        let scan_usage = node_resource_usage_and_cost(
            &scan,
            &[],
            (1, 1.0),
            None,
            None,
            data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let chain = auth_count_chain(vec![HOST, USER]);
        node_resource_usage_and_cost(
            &chain,
            &[produced(&scan, &scan_usage)],
            (1, 1.0),
            Some(10_000),
            None,
            data,
            &settings,
            &[],
            None,
        )
        .unwrap()
        .cost
        .detail
    };
    assert!(
        emitted(&auth_data(true)).contains("10000.0 states emitted"),
        "{}",
        emitted(&auth_data(true))
    );
    let mut sparse = auth_data(true);
    for facts in sparse.sources.values_mut() {
        facts.series_count = Some(100_000);
        facts.sample_interval = Some(asap_types::workload::DurationMs(15_000));
    }
    assert!(
        emitted(&sparse).contains("6666.7 states emitted"),
        "{}",
        emitted(&sparse)
    );
}

/// A declared skew does not change what periodic series reach: each of
/// `auth`'s 100,000 series still samples once per 10 s window, so with
/// `host` declared Zipf(1) the window still holds all 100,000 (host, user)
/// states; the skew decides reach only for a source without a sample
/// interval.
#[test]
fn periodic_series_reach_every_group_whatever_skew_is_declared() {
    let settings = CostInputs::default();
    let mut data = auth_data(true);
    for facts in data.sources.values_mut() {
        facts.zipf_exponent_per_label.insert("host".into(), 1.0);
    }
    let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let detail = node_resource_usage_and_cost(
        &auth_count_chain(vec![HOST, USER]),
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap()
    .cost
    .detail;
    assert!(detail.contains("10000.0 states emitted"), "{detail}");
}

/// A dense chain is unchanged: 1,000 series at 1 Hz put 10,000 rows in
/// each 10 s window, so every series appears (periodic: 10,000 / 1,000,
/// capped at all of them) and the chain emits 100 states per second.
#[test]
fn a_dense_chain_emits_a_state_for_every_group() {
    let settings = CostInputs::default();
    let data = thousand_series_sampled_every(1_000);
    let scan = PhysicalASAPDAGNode {
        output_state: ExecutionDataState::INGESTION_ROWS,
        ..node(metric_scan("latency"))
    };
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let chain = PhysicalASAPDAGNode {
        output_state: ExecutionDataState::INGESTION_SUMMARY,
        retention_ms: Some(600_000),
        output_schema: per_series_carrying_job(None),
        ..node(Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::ExactAggregate(ExactKind::Max, ExactParams::Max),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 10_000,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &chain,
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert!(
        usage.cost.detail.contains("100.0 states emitted"),
        "{}",
        usage.cost.detail
    );
}

/// The per-series scan charge over a selecting scan: at query time a series store reads only the
/// series its label predicates select. 10 min of `auth` under `host IN (10
/// of 10,000)` reads 6,000 rows of 100 of its 100,000 series: 6,000 x 41
/// + 100 x 8,700 ns = 1.116 ms.
#[test]
fn a_measured_scan_visits_only_the_series_its_predicates_select() {
    let scan = auth_scan(vec![in_list(HOST, "h", 10)], ExecutionTiming::QueryTime);
    let settings = measured_scan(41.0, 8_700.0);
    let usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        &auth_data_with_series(100_000),
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 6_000);
    assert_close(usage.work_ms_per_execution, 1.116, 1e-9, "100 series");
}

/// A measured scan that keeps raw data at ingestion is charged per row it
/// retains, as on main, standing for its query-time readers' reads of
/// them: 10 min of `auth` (6,000,000 rows) at 150 ns is 900 ms per
/// execution, not the 1.5 ms of one second's 10,000 arriving rows.
#[test]
fn a_measured_scan_keeping_raw_data_at_ingestion_is_charged_per_retained_row() {
    let scan = PhysicalASAPDAGNode {
        lifetime: Lifetime::AcrossEvaluations(StorageMedium::Memory),
        retention_ms: Some(600_000),
        ..auth_scan(vec![], ExecutionTiming::IngestionTime)
    };
    let mut settings = measured_scan(150.0, 0.0);
    settings.measured_operation_costs.operators[0].phase = Some(ExecutionTiming::IngestionTime);
    let usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &auth_data(true),
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_close(
        usage.work_ms_per_execution,
        900.0,
        1e-9,
        "6,000,000 retained rows",
    );
}

/// An ingestion-time scan sees every arriving row whatever its predicates
/// select, so a measured entry charges each of them: one second of `auth`
/// (10,000 rows) under `host IN (10 of 10,000)` at 150 ns per row is
/// 1.5 ms, not the 0.0015 ms of the 10 rows it passes on.
#[test]
fn a_measured_ingestion_time_scan_charges_every_arriving_row() {
    let scan = auth_scan(vec![in_list(HOST, "h", 10)], ExecutionTiming::IngestionTime);
    let mut settings = measured_scan(150.0, 0.0);
    settings.measured_operation_costs.operators[0].phase = Some(ExecutionTiming::IngestionTime);
    let usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &auth_data(true),
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 10);
    assert_close(
        usage.work_ms_per_execution,
        1.5,
        1e-9,
        "10,000 arriving rows",
    );
}

/// The groups a window reaches under a declared skew
/// (`SourceFacts::zipf_exponent_per_label`): with
/// `host` declared Zipf(1), a 10 s window of `auth` (100,000 rows over
/// 10,000 hosts of 10 users each) reaches Σ 10·(1 − e^(−100,000·p_i/10))
/// = 28,134 of its 100,000 (host, user) groups, not the 63,212 uniform
/// rows would: 2,813 states emitted per second.
#[test]
fn a_chain_under_a_declared_skew_reaches_fewer_groups() {
    let settings = CostInputs::default();
    let mut data = auth_data_unsampled();
    for facts in data.sources.values_mut() {
        facts.zipf_exponent_per_label.insert("host".into(), 1.0);
    }
    let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let chain = auth_count_chain(vec![HOST, USER]);
    let usage = node_resource_usage_and_cost(
        &chain,
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let emitted: f64 = usage
        .cost
        .detail
        .split(" states emitted")
        .next()
        .and_then(|head| head.rsplit(", ").next())
        .and_then(|number| number.parse().ok())
        .unwrap_or_else(|| panic!("{}", usage.cost.detail));
    assert_close(emitted, 2_813.4, 0.02, "states emitted per second");
}

/// An ingestion-time scan visits no series: its arriving rows come
/// sample by sample, so a phase-less measured entry's `ns_per_series`
/// charges nothing there; 10,000 arriving rows of `auth` at 41 ns are
/// 0.41 ms per second.
#[test]
fn an_ingestion_time_scan_pays_no_per_series_charge() {
    let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let mut settings = measured_scan(41.0, 8_700.0);
    settings.measured_operation_costs.operators[0].phase = None;
    let usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &auth_data(true),
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_close(usage.work_ms_per_execution, 0.41, 1e-9, "rows only");
}

/// What one producer outputs, for the key-selection test below: `rows`
/// rows of `bytes_per_row` bytes each, read from `sources`, of `family`,
/// passing its plain columns on unchanged from those sources.
fn produced_rows<'a>(
    node: &'a PhysicalASAPDAGNode,
    rows: u64,
    bytes_per_row: u64,
    sources: &[&'a str],
    family: StateFamily<'a>,
) -> ProducerOutput<'a> {
    ProducerOutput {
        payload: &node.payload,
        output_schema: &node.output_schema,
        output_facts: OutputFacts {
            statistics: EdgeStatistics {
                rows,
                bytes: rows * bytes_per_row,
            },
            sources: sources.iter().copied().collect(),
            family,
            unchanged_columns: node
                .output_schema
                .fields
                .iter()
                .filter(|field| field.is_plain())
                .map(|field| field.name.as_str())
                .collect(),
            tumbling_windows: 1.0,
            chain_tumbling_window_width_ms: None,
            raw_rows_span_ms: None,
            raw_rows_per_ms: None,
            folded_per_row: None,
            raw_rows_short_of_range: None,
            state_data_span_ms: None,
            raw_rows_shifted_back_ms: 0,
            raw_rows_retained_at_ingestion: false,
            states_last_merged: false,
            state_input_rows: None,
            kept_values_per_column: BTreeMap::new(),
            key_group_count_bound: None,
            selected_by_hole: None,
        },
    }
}

/// T79 (holes step 4a). A key selection with a merge is costed per
/// selected partition and pane: the HLL states of the last 60 panes of
/// `auth` kept per `(host, dst)` are 300 × 50 × 60 = 900 000 rows; the
/// semi-join with `$Y` (3 hosts bound, of the 300 `auth` declares) keeps
/// 900 000 × 3 / 300 = 9000 of them, not all 900 000 (today it passes its
/// left input's rows on), and the merge by `dst` above it merges those
/// 9000 states into 50.
#[test]
fn a_key_selection_merge_is_costed_per_selected_partition_and_pane() {
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::schema::DataType;
    use asap_types::ir::{HoleId, Predicate, ScalarExpr};
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {"auth": {"distinct_values_per_label": {"host": 300, "dst": 50},
                             "rows_held": 100_000_000}},
    }))
    .unwrap();
    let hll = FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::HLL);
    let hll_params = SketchParams::Hll { precision: 12 };
    let states = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("window_end", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
            Field::plain("dst", DataType::Utf8, false),
            Field::new("state", hll.clone(), false),
        ]),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(600)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let binding = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
        ..node(Payload::NonASAP(NonASAPOp::HoleRelation {
            id: HoleId::new("triage.Y"),
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
        }))
    };
    // `$Y`, declared as q1's top 3 hosts: its node is costed at 3 rows.
    let declared = asap_types::workload::Hole {
        id: HoleId::new("triage.Y"),
        domain: asap_types::workload::HoleDomain::Relation {
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
            max_rows: 3,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: asap_types::workload::HoleSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    };
    let binding_usage = node_resource_usage_and_cost(
        &binding,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        std::slice::from_ref(&declared),
        None,
    )
    .unwrap();
    let semi = PhysicalASAPDAGNode {
        output_schema: states.output_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::Join {
            kind: asap_types::ir::operator::arguments::JoinKind::Semi,
            pred: Predicate(ScalarExpr::Compare {
                left: Box::new(ScalarExpr::Column(1)),
                op: CompareOpKind::Eq,
                right: Box::new(ScalarExpr::Column(4)),
                semantics: asap_types::ir::ExprSemantics::Sql,
            }),
            left: 0,
            right: 1,
        }))
    };
    let semi_usage = node_resource_usage_and_cost(
        &semi,
        &[
            produced_rows(
                &states,
                900_000,
                4_096,
                &["auth"],
                StateFamily::Sketch(&hll_params),
            ),
            produced(&binding, &binding_usage),
        ],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(semi_usage.output_facts.statistics.rows, 9_000);
    let merge = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("dst", DataType::Utf8, false),
            Field::new("state", hll, false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: Some(vec![2]),
        }))
    };
    let merge_usage = node_resource_usage_and_cost(
        &merge,
        &[produced(&semi, &semi_usage)],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert!(
        merge_usage
            .cost
            .detail
            .starts_with("merge 9000 states into 50;"),
        "{}",
        merge_usage.cost.detail
    );
}

/// A semi-join with a hole relation on a key no source declares distinct
/// values for is costed as keeping every row, and records the assumption
/// (cost only).
#[test]
fn a_key_selection_on_an_undeclared_key_keeps_every_row_and_says_so() {
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::schema::DataType;
    use asap_types::ir::{HoleId, Predicate, ScalarExpr};
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 1000.0}},
        "sources": {"auth": {"rows_held": 100_000_000}},
    }))
    .unwrap();
    let hll_params = SketchParams::Hll { precision: 12 };
    let states = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("host", DataType::Utf8, false),
            Field::new(
                "state",
                FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::HLL),
                false,
            ),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let binding = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
        ..node(Payload::NonASAP(NonASAPOp::HoleRelation {
            id: HoleId::new("triage.Y"),
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
        }))
    };
    let semi = PhysicalASAPDAGNode {
        output_schema: states.output_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::Join {
            kind: asap_types::ir::operator::arguments::JoinKind::Semi,
            pred: Predicate(ScalarExpr::Compare {
                left: Box::new(ScalarExpr::Column(0)),
                op: CompareOpKind::Eq,
                right: Box::new(ScalarExpr::Column(2)),
                semantics: asap_types::ir::ExprSemantics::Sql,
            }),
            left: 0,
            right: 1,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &semi,
        &[
            produced_rows(
                &states,
                300,
                4_096,
                &["auth"],
                StateFamily::Sketch(&hll_params),
            ),
            produced_rows(&binding, 3, 16, &[], StateFamily::None),
        ],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 300);
    assert_eq!(
        usage.cost.assumed_data_facts,
        vec![AssumedDataFact {
            sources: vec!["auth".into()],
            assumption: DataFactAssumption::HoleKeyDistinctValues {
                columns: vec!["host".into()],
            },
        }]
    );
}

/// A per-binding readout reads one estimate per binding row from the state
/// the row selects: over one Count-Min and 3 bound rows it outputs 3 rows
/// and is charged 3 readouts, not one per state.
#[test]
fn a_per_binding_readout_reads_one_estimate_per_binding_row() {
    use asap_types::ir::schema::DataType;
    use asap_types::ir::HoleId;
    use asap_types::summary_type::StatisticKind;
    let settings = CostInputs::default();
    let data = DataWorkload::default();
    let cms = SketchParams::Cms {
        width: 1360,
        depth: 5,
    };
    let states = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![Field::new(
            "state",
            FieldDataType::Sketch(asap_types::summary_type::SketchAlgorithm::CountMinSketch),
            false,
        )]),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let binding = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
        ..node(Payload::NonASAP(NonASAPOp::HoleRelation {
            id: HoleId::new("triage.Y"),
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
        }))
    };
    let readout = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("host", DataType::Utf8, false),
            Field::plain("count", DataType::Int64, false),
        ]),
        ..node(Payload::ASAP(ASAPOp::SummaryJoin {
            outer: 1,
            inner: 0,
            partition_keys: vec![],
            query: StatisticKind::ItemFrequency,
            parameter: 0,
        }))
    };
    let usage = node_resource_usage_and_cost(
        &readout,
        &[
            produced_rows(&states, 1, 27_200, &["auth"], StateFamily::Sketch(&cms)),
            produced_rows(&binding, 3, 16, &[], StateFamily::None),
        ],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 3);
    assert!(
        usage
            .cost
            .detail
            .starts_with("read 3 bindings from 1 states"),
        "{}",
        usage.cost.detail
    );
}

// Series keys (deployment input `series_key_columns`): a query-time scan
// selects series only by predicates on the columns that identify a series
// in the data plane's store. A predicate on any other column is evaluated
// on every row of the window read, as a filter.

/// `measured_scan` with `auth`'s series identified by `key` alone.
fn measured_scan_keyed(key: &[&str]) -> CostInputs {
    CostInputs {
        series_key_columns: Some(
            [(
                "auth".to_string(),
                key.iter().map(|c| c.to_string()).collect(),
            )]
            .into(),
        ),
        ..measured_scan(41.0, 8_700.0)
    }
}

/// The measured scan of 10 min of `auth` (100,000 series, 6,000,000 rows)
/// under `predicates` with `settings`: (rows out, work ms).
fn keyed_scan(predicates: Vec<ScalarExpr<usize>>, settings: &CostInputs) -> (u64, f64) {
    let scan = auth_scan(predicates, ExecutionTiming::QueryTime);
    let usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        &auth_data_with_series(100_000),
        settings,
        &[],
        None,
    )
    .unwrap();
    (
        usage.output_facts.statistics.rows,
        usage.work_ms_per_execution,
    )
}

/// K1. `auth`'s series keyed by `user`: `host IN (10 of 10,000)` cannot
/// select series, so the scan reads all 6,000,000 rows of its 100,000
/// series (246 + 870 = 1,116 ms) and keeps the 6,000 rows of the 10 hosts.
#[test]
fn a_predicate_off_the_series_key_reads_every_row_of_the_window() {
    let (rows, work_ms) = keyed_scan(
        vec![in_list(HOST, "h", 10)],
        &measured_scan_keyed(&["user"]),
    );
    assert_eq!(rows, 6_000);
    assert_close(work_ms, 1_116.0, 1e-9, "every series and row");
}

/// K2. Keyed by `host`, the store holds one series per host (10,000, K6),
/// so the same predicate selects 10 series and reads their 6,000 rows:
/// 6,000 x 41 + 10 x 8,700 ns = 0.333 ms.
#[test]
fn a_predicate_on_the_series_key_selects_series() {
    let (rows, work_ms) = keyed_scan(
        vec![in_list(HOST, "h", 10)],
        &measured_scan_keyed(&["host"]),
    );
    assert_eq!(rows, 6_000);
    assert_close(work_ms, 0.333, 1e-9, "10 host series");
}

/// K3. Keyed by `user`: `user IN (10 of 100,000)` selects 10 series and
/// reads 600 rows, and `host IN (10)` above it only filters them: 600 rows
/// read, 0.6 kept (at least one), 600 x 41 + 10 x 8,700 ns = 0.1116 ms.
#[test]
fn only_the_key_conjuncts_select_series() {
    let settings = measured_scan_keyed(&["user"]);
    let (rows, work_ms) = keyed_scan(
        vec![in_list(USER, "u", 10), in_list(HOST, "h", 10)],
        &settings,
    );
    assert_eq!(rows, 1);
    assert_close(work_ms, 0.1116, 1e-9, "10 series");
}

/// K6. Keyed by `host` (10,000 values), the store holds 10,000 series
/// whatever the source declares (100,000 series, one per host and user):
/// `user IN (10 of 100,000)` selects no store series, so the scan reads all
/// 6,000,000 rows and visits each of the 10,000 host series:
/// 246 + 87 = 333 ms, not 246 + 870 for the declared 100,000.
#[test]
fn a_keyed_store_holds_one_series_per_key_value() {
    let (rows, work_ms) = keyed_scan(
        vec![in_list(USER, "u", 10)],
        &measured_scan_keyed(&["host"]),
    );
    assert_eq!(rows, 600);
    assert_close(work_ms, 333.0, 1e-9, "one series per host");
}

/// K7. Keyed by `host`, a hole's key selection pushed into the scan
/// (`Semi(Scan(auth), $Y)` on `host = Y.host`, `$Y` 10 hosts) selects series
/// as `host IN (10)` does in K2: 10 series, their 6,000 rows, 0.333 ms. Keyed
/// by `user`, it selects none and the scan reads every row, as in K1. Neither
/// assumes the hole key's distinct values: `host`'s are declared.
#[test]
fn a_hole_selection_on_the_series_key_selects_series() {
    use asap_types::ir::operator::arguments::JoinKind;
    let scan = auth_scan(Vec::new(), ExecutionTiming::QueryTime);
    let (_, join) = joined_with_host_hole(JoinKind::Semi, &auth_schema(), HOST);
    let Payload::NonASAP(NonASAPOp::Join { pred, .. }) = &join.payload else {
        unreachable!("a join")
    };
    let hole = host_hole_of_10(false);
    let (rows, work_ms, facts) = hole_selected_scan(&scan, &pred.0, &hole, "host");
    assert_eq!(rows, 6_000);
    assert_close(work_ms, 0.333, 1e-9, "10 host series");
    assert!(!assumes_hole_key_values(&facts), "{facts:?}");
    let (rows, work_ms, facts) = hole_selected_scan(&scan, &pred.0, &hole, "user");
    assert_eq!(rows, 6_000);
    assert_close(work_ms, 1_116.0, 1e-9, "every series and row");
    assert!(!assumes_hole_key_values(&facts), "{facts:?}");
}

/// K8. A hole of `(host, user)` pairs, 10 rows, keyed by `host` alone: the
/// pairs bind at most 10 hosts, so the scan reads those 10 host series (0.333
/// ms), and the pairs' `user` filters the rows read. The key's distinct
/// values are declared, so none are assumed.
#[test]
fn a_hole_selection_partly_on_the_series_key_selects_by_that_part() {
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::schema::DataType;
    use asap_types::ir::{HoleId, ScalarExpr};
    use asap_types::workload::{Hole, HoleDomain, HoleSource};
    let scan = auth_scan(Vec::new(), ExecutionTiming::QueryTime);
    let width = auth_schema().fields.len();
    let equal = |left: usize, right: usize| ScalarExpr::Compare {
        left: Box::new(ScalarExpr::Column(left)),
        op: CompareOpKind::Eq,
        right: Box::new(ScalarExpr::Column(right)),
        semantics: asap_types::ir::ExprSemantics::Sql,
    };
    let pred = ScalarExpr::BoolAnd(vec![equal(HOST, width), equal(USER, width + 1)]);
    let hole = Hole {
        id: HoleId::new("triage.Y"),
        domain: HoleDomain::Relation {
            schema: Schema::new(vec![
                Field::plain("host", DataType::Utf8, false),
                Field::plain("user", DataType::Utf8, false),
            ]),
            max_rows: 10,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: HoleSource::Upstream {
            query_index: 0,
            output_positions: vec![1, 2],
        },
    };
    let (_, work_ms, facts) = hole_selected_scan(&scan, &pred, &hole, "host");
    assert_close(work_ms, 0.333, 1e-9, "10 host series");
    assert!(!assumes_hole_key_values(&facts), "{facts:?}");
}

/// Whether `facts` assume a hole key's distinct values.
fn assumes_hole_key_values(facts: &[AssumedDataFact]) -> bool {
    facts.iter().any(|fact| {
        matches!(
            fact.assumption,
            asap_types::workload::DataFactAssumption::HoleKeyDistinctValues { .. }
        )
    })
}

/// The measured scan of 10 min of `auth` (100,000 series) keyed by `key`,
/// with `hole`'s key selection `pred` pushed in: (rows out, work ms, assumed
/// data facts).
fn hole_selected_scan(
    scan: &PhysicalASAPDAGNode,
    pred: &ScalarExpr<PhysicalASAPNodeId>,
    hole: &asap_types::workload::Hole,
    key: &str,
) -> (u64, f64, Vec<AssumedDataFact>) {
    let settings = measured_scan_keyed(&[key]);
    let usage = node_resource_usage_and_cost(
        scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        &auth_data_with_series(100_000),
        &settings,
        std::slice::from_ref(hole),
        Some(HoleSelectionOfScan {
            hole: &hole.id,
            pred,
        }),
    )
    .unwrap();
    (
        usage.output_facts.statistics.rows,
        usage.work_ms_per_execution,
        usage.cost.assumed_data_facts,
    )
}

/// K4. A table the input does not list keeps today's rule (every label
/// column selects series), as does no input at all.
#[test]
fn an_unlisted_table_selects_series_by_every_label() {
    let mut settings = measured_scan_keyed(&["user"]);
    settings.series_key_columns =
        Some([("login_fail".to_string(), ["user".to_string()].into())].into());
    let (rows, work_ms) = keyed_scan(vec![in_list(HOST, "h", 10)], &settings);
    assert_eq!(rows, 6_000);
    assert_close(work_ms, 1.116, 1e-9, "100 series");
}

/// K5. The input is part of a cost inputs file.
#[test]
fn series_key_columns_load_from_a_cost_inputs_file() {
    let settings: CostInputs =
        serde_json::from_value(serde_json::json!({"series_key_columns": {"login_fail": ["user"]}}))
            .unwrap();
    assert_eq!(
        settings.series_key_columns,
        Some([("login_fail".to_string(), ["user".to_string()].into())].into())
    );
    let round_trip: CostInputs =
        serde_json::from_str(&serde_json::to_string(&settings).unwrap()).unwrap();
    assert_eq!(round_trip, settings);
    assert!(!serde_json::to_string(&CostInputs::default())
        .unwrap()
        .contains("series_key_columns"));
}

/// A wider window's merge emits a state per group when it closes, and its
/// measured price per emitted state counts: 9,000 users, every one in every 5
/// minute window of 300,000 rows, merged into 15 minute windows with measured
/// exact prices of 2 ns per input state and 2,983 ns per emitted state. Per
/// second it merges 9,000 / 300 = 30 input states and emits 9,000 / 900 = 10:
/// 60 + 29,830 ns.
#[test]
fn a_merge_of_windows_pays_for_the_states_it_emits() {
    let mut settings = CostInputs::default();
    settings.resource_speed.ms_per_cpu_op = 1e-6;
    let entry = |operator, ns_per_unit, ns_per_state_emitted| crate::OperatorCost {
        operator,
        phase: Some(ExecutionTiming::IngestionTime),
        sketch: None,
        exact: Some(ExactKind::Count),
        measure: None,
        ns_per_unit,
        ns_per_series: 0.0,
        ns_per_invocation: 0.0,
        memory_bytes_per_state: None,
        stored_bytes_per_state: None,
        ns_per_state_emitted,
        measured_series_count: None,
        measures: Vec::new(),
        repeated_read: None,
        filtered_read: None,
    };
    let operators = &mut settings.measured_operation_costs.operators;
    operators.push(entry(
        OperatorKind::SummaryTumblingWindowChain,
        69.0,
        2_983.0,
    ));
    operators.push(entry(OperatorKind::SummaryMergeWindows, 2.0, 2_983.0));
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 1_000.0}},
        "sources": {"logins": {"distinct_values_per_label": {"user": 9_000}}}
    }))
    .unwrap();
    use asap_types::ir::schema::DataType;
    let count = FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count);
    let user = Field::new("user", FieldDataType::Plain(DataType::Utf8), false);
    let states = Schema::new(vec![
        user.clone(),
        Field::new("count", count.clone(), false),
    ]);
    let window = |payload| PhysicalASAPDAGNode {
        retention_ms: Some(3_600_000),
        output_state: ExecutionDataState::INGESTION_SUMMARY,
        output_schema: states.clone(),
        ..node(Payload::ASAP(payload))
    };
    let scan = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![user]),
        ..node(metric_scan("logins"))
    };
    let chain = window(ASAPOp::SummaryTumblingWindowChain {
        child: 0,
        summary_type: count,
        input: SummaryUpdate::column(ColumnRef::SampleValue),
        reduction: Reduction::by(vec![0]),
        filter: None,
        tumbling_window_width_ms: 300_000,
    });
    let merge = window(ASAPOp::SummaryMergeWindows {
        child: 0,
        tumbling_window_width_ms: 900_000,
    });
    let mut rows = raw_rows(&scan, "logins", 1_000, 1_000);
    rows.output_facts.unchanged_columns = ["user"].into();
    let window_ms = Some(300_000);
    let chain_usage = node_resource_usage_and_cost(
        &chain,
        &[rows],
        (1, 1.0),
        window_ms,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let narrower = [produced(&chain, &chain_usage)];
    let merged = node_resource_usage_and_cost(
        &merge,
        &narrower,
        (1, 1.0),
        window_ms,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(merged.cost.cost_source, NodeCostSource::Measured);
    let expected_ns = 30.0 * 2.0 + 10.0 * 2_983.0;
    let cpu_ns = merged.cost.cpu_core_seconds_per_second * 1e9;
    assert!(
        (cpu_ns - expected_ns).abs() < 1e-3 * expected_ns,
        "{cpu_ns} ns, not {expected_ns}"
    );
}

/// Holes step 7 (T105). A semi-join with a hole holding the heaviest
/// values of its column (`holds_heaviest_values`: an upstream count-ranked
/// top 10 hosts) keeps the heaviest 10 hosts' share of the rows under the
/// column's declared Zipf(1) skew, H₁₀/H₁₀₀₀₀ = 0.2993; a hole of 10 other
/// hosts keeps 10/10 000.
#[test]
fn a_semi_join_on_the_heaviest_values_keeps_their_zipf_share() {
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::schema::DataType;
    use asap_types::ir::{HoleId, Predicate, ScalarExpr};
    use asap_types::workload::{Hole, HoleDomain, HoleSource};
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 10000.0}},
        "sources": {"auth": {"distinct_values_per_label": {"host": 10000},
                             "zipf_exponent_per_label": {"host": 1.0},
                             "rows_held": 100_000_000}},
    }))
    .unwrap();
    let host = || Schema::new(vec![Field::plain("host", DataType::Utf8, false)]);
    let hole = |holds_heaviest_values| Hole {
        id: HoleId::new("triage.Y"),
        domain: HoleDomain::Relation {
            schema: host(),
            max_rows: 10,
            expected_rows: None,
            holds_heaviest_values,
        },
        bound_by: HoleSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    };
    let rows = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
        ]),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(600)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let binding = PhysicalASAPDAGNode {
        output_schema: host(),
        ..node(Payload::NonASAP(NonASAPOp::HoleRelation {
            id: HoleId::new("triage.Y"),
            schema: host(),
        }))
    };
    let semi = PhysicalASAPDAGNode {
        output_schema: rows.output_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::Join {
            kind: asap_types::ir::operator::arguments::JoinKind::Semi,
            pred: Predicate(ScalarExpr::Compare {
                left: Box::new(ScalarExpr::Column(1)),
                op: CompareOpKind::Eq,
                right: Box::new(ScalarExpr::Column(2)),
                semantics: asap_types::ir::ExprSemantics::Sql,
            }),
            left: 0,
            right: 1,
        }))
    };
    let kept = |heaviest| {
        let hole = hole(heaviest);
        node_resource_usage_and_cost(
            &semi,
            &[
                produced_rows(&rows, 6_000_000, 24, &["auth"], StateFamily::None),
                produced_rows(&binding, 10, 16, &[], StateFamily::None),
            ],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            std::slice::from_ref(&hole),
            None,
        )
        .unwrap()
        .output_facts
        .statistics
        .rows
    };
    assert_eq!(kept(false), 6_000);
    assert_eq!(kept(true), 1_795_517);
}

/// `auth` with its hosts under a declared Zipf(1) skew: sampled every 10 s
/// per series when `periodic`, else rows arriving at random.
fn skewed_auth(periodic: bool) -> DataWorkload {
    let mut data = match periodic {
        true => auth_data(true),
        false => auth_data_unsampled(),
    };
    for facts in data.sources.values_mut() {
        facts.zipf_exponent_per_label.insert("host".into(), 1.0);
    }
    data
}

/// `$Y` (`triage.Y`), a one-column `host` relation of 10 rows bound by an
/// upstream query, holding the heaviest hosts when `holds_heaviest_values`.
fn host_hole_of_10(holds_heaviest_values: bool) -> asap_types::workload::Hole {
    use asap_types::ir::schema::DataType;
    use asap_types::ir::HoleId;
    use asap_types::workload::{Hole, HoleDomain, HoleSource};
    Hole {
        id: HoleId::new("triage.Y"),
        domain: HoleDomain::Relation {
            schema: Schema::new(vec![Field::plain("host", DataType::Utf8, false)]),
            max_rows: 10,
            expected_rows: None,
            holds_heaviest_values,
        },
        bound_by: HoleSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    }
}

/// `left_schema`'s rows joined with `$Y` ([`host_hole_of_10`]) on `host`
/// (column `host_column` of `left_schema`), as a `kind` join: the hole
/// relation's node and the join's.
fn joined_with_host_hole(
    kind: asap_types::ir::operator::arguments::JoinKind,
    left_schema: &Schema,
    host_column: usize,
) -> (PhysicalASAPDAGNode, PhysicalASAPDAGNode) {
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    use asap_types::ir::schema::DataType;
    use asap_types::ir::{HoleId, Predicate, ScalarExpr};
    let host = || Schema::new(vec![Field::plain("host", DataType::Utf8, false)]);
    let binding = PhysicalASAPDAGNode {
        output_schema: host(),
        ..node(Payload::NonASAP(NonASAPOp::HoleRelation {
            id: HoleId::new("triage.Y"),
            schema: host(),
        }))
    };
    let join = PhysicalASAPDAGNode {
        output_schema: left_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::Join {
            kind,
            pred: Predicate(ScalarExpr::Compare {
                left: Box::new(ScalarExpr::Column(host_column)),
                op: CompareOpKind::Eq,
                right: Box::new(ScalarExpr::Column(left_schema.fields.len())),
                semantics: asap_types::ir::ExprSemantics::Sql,
            }),
            left: 0,
            right: 1,
        }))
    };
    (binding, join)
}

/// The states a `kind` join with `$Y` (10 hosts, the heaviest when
/// `heaviest`) keeps of `states_count` count states of `auth` keyed by
/// `keys`, over `data`.
fn states_kept_by_key_selection(
    kind: asap_types::ir::operator::arguments::JoinKind,
    keys: &[&str],
    states_count: u64,
    heaviest: bool,
    data: &DataWorkload,
) -> u64 {
    use asap_types::ir::schema::DataType;
    let settings = CostInputs::default();
    let mut fields: Vec<Field> = keys
        .iter()
        .map(|key| Field::plain(*key, DataType::Utf8, false))
        .collect();
    fields.push(Field::new(
        "state",
        FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
        false,
    ));
    let states = PhysicalASAPDAGNode {
        output_schema: Schema::new(fields),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let host_column = keys.iter().position(|key| *key == "host").unwrap();
    let (binding, join) = joined_with_host_hole(kind, &states.output_schema, host_column);
    let hole = host_hole_of_10(heaviest);
    node_resource_usage_and_cost(
        &join,
        &[
            produced_rows(
                &states,
                states_count,
                40,
                &["auth"],
                StateFamily::Exact(&ExactKind::Count),
            ),
            produced_rows(&binding, 10, 16, &[], StateFamily::None),
        ],
        (1, 1.0),
        None,
        None,
        data,
        &settings,
        std::slice::from_ref(&hole),
        None,
    )
    .unwrap()
    .output_facts
    .statistics
    .rows
}

/// Holes step 7 (T105, states). A key selection over states keyed by
/// `host` alone, `Semi(F, $Y)` over F's 10,000 count states of `auth`
/// (one per host, Zipf(1)), keeps one state per bound host: 10 (value
/// share 0.001) whether `$Y` holds the heaviest hosts or not, since each
/// state is one host's however many rows it folds. `Anti(F, $Y)` keeps
/// the other 9,990.
#[test]
fn a_key_selection_over_states_keeps_their_value_share() {
    use asap_types::ir::operator::arguments::JoinKind;
    let data = skewed_auth(false);
    for heaviest in [false, true] {
        assert_eq!(
            states_kept_by_key_selection(JoinKind::Semi, &["host"], 10_000, heaviest, &data),
            10,
            "semi, heaviest {heaviest}"
        );
        assert_eq!(
            states_kept_by_key_selection(JoinKind::Anti, &["host"], 10_000, heaviest, &data),
            9_990,
            "anti, heaviest {heaviest}"
        );
    }
}

/// Holes step 7 (T105, states keyed beyond the key). Over `auth`'s
/// 100,000 `(host, user)` count states (one per series), a key selection
/// on `host` follows the filter's rule: when every series is sampled each
/// interval, a host's share of the states is its share of the series, so
/// the heaviest 10 hosts keep H₁₀/H₁₀₀₀₀ of them, 29,925, and 10 other
/// hosts 100; with rows at random, the hosts' value share, 100, either way.
#[test]
fn a_key_selection_over_states_keyed_beyond_the_key_follows_the_filter_rule() {
    use asap_types::ir::operator::arguments::JoinKind;
    let kept = |heaviest, periodic| {
        states_kept_by_key_selection(
            JoinKind::Semi,
            &["host", "user"],
            100_000,
            heaviest,
            &skewed_auth(periodic),
        )
    };
    let heaviest_periodic = kept(true, true);
    assert!(
        heaviest_periodic.abs_diff(29_925) <= 1,
        "{heaviest_periodic}"
    );
    assert_eq!(kept(false, true), 100);
    assert_eq!(kept(true, false), 100);
    assert_eq!(kept(false, false), 100);
}

/// Holes step 7 (review). `… WHERE host IN $Y … GROUP BY host`: the
/// semi-join with `$Y` (10 bound rows) leaves 10 of `auth`'s 10,000 hosts,
/// so the grouping by host has 10 groups, as under `host IN (10 values)`,
/// not one per declared host the rows reach; by user, the selected series,
/// 100,000 × 10/10,000 = 100.
#[test]
fn a_grouping_on_the_key_of_a_hole_has_the_bound_rows_as_groups() {
    use asap_types::ir::operator::arguments::JoinKind;
    let data = auth_data(true);
    let settings = CostInputs::default();
    let scan = auth_scan(vec![], ExecutionTiming::QueryTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let (binding, semi) = joined_with_host_hole(JoinKind::Semi, &auth_schema(), HOST);
    let hole = host_hole_of_10(false);
    let semi_usage = node_resource_usage_and_cost(
        &semi,
        &[
            produced(&scan, &scan_usage),
            produced_rows(&binding, 10, 16, &[], StateFamily::None),
        ],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        std::slice::from_ref(&hole),
        None,
    )
    .unwrap();
    let groups_by = |key: usize| {
        let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::by(vec![key])),
            measures: vec![Slot::Value(asap_types::ir::operator::AggIntent::Count)],
            output_names: vec!["c".into()],
            filters: vec![],
            having: None,
            child: 0,
        }));
        let usage = node_resource_usage_and_cost(
            &aggregate,
            &[produced(&semi, &semi_usage)],
            (1, 1.0),
            None,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap();
        let detail = usage.cost.detail;
        detail
            .split(" groups")
            .next()
            .and_then(|head| head.rsplit(' ').next())
            .and_then(|groups| groups.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("no group count in {detail}"))
    };
    assert_eq!(groups_by(HOST), 10);
    assert_eq!(groups_by(USER), 100);
}

/// Over `data`, `Semi(input, $Y)` on `input`'s `host` (column
/// `host_column` of `input_node`'s schema), `$Y` the heaviest 10 hosts
/// ([`host_hole_of_10`]): the join node and its usage.
fn heaviest_hosts_of_hole_over(
    input_node: &'static PhysicalASAPDAGNode,
    input: ProducerOutput<'static>,
    host_column: usize,
    data: &'static DataWorkload,
) -> (
    &'static PhysicalASAPDAGNode,
    NodeResourceUsageAndCost<'static>,
) {
    use asap_types::ir::operator::arguments::JoinKind;
    let settings = Box::leak(Box::new(CostInputs::default()));
    let (binding, mut semi) =
        joined_with_host_hole(JoinKind::Semi, &input_node.output_schema, host_column);
    semi.output_state = ExecutionDataState {
        timing: ExecutionTiming::QueryTime,
        ..input_node.output_state
    };
    let (binding, semi) = (Box::leak(Box::new(binding)), Box::leak(Box::new(semi)));
    let hole = Box::leak(Box::new(host_hole_of_10(true)));
    let usage = node_resource_usage_and_cost(
        semi,
        &[
            input,
            produced_rows(binding, 10, 16, &[], StateFamily::None),
        ],
        (1, 1.0),
        None,
        None,
        data,
        settings,
        std::slice::from_ref(hole),
        None,
    )
    .unwrap();
    (semi, usage)
}

/// Over `data`, `Semi(chain, $Y)` over the count chain of `auth` by `keys`,
/// `$Y` the heaviest 10 hosts: the chain's node and usage and the join's.
fn heaviest_hole_over_chain(
    keys: Vec<usize>,
    data: &DataWorkload,
) -> (
    &'static PhysicalASAPDAGNode,
    NodeResourceUsageAndCost<'static>,
    &'static PhysicalASAPDAGNode,
    NodeResourceUsageAndCost<'static>,
) {
    let settings = Box::leak(Box::new(CostInputs::default()));
    let data: &'static DataWorkload = Box::leak(Box::new(data.clone()));
    let scan = Box::leak(Box::new(auth_scan(vec![], ExecutionTiming::IngestionTime)));
    let scan_usage =
        node_resource_usage_and_cost(scan, &[], (1, 1.0), None, None, data, settings, &[], None)
            .unwrap();
    let mut chain = auth_count_chain(keys.clone());
    if keys == vec![HOST] {
        chain.output_schema.fields.truncate(2);
    }
    let chain: &'static PhysicalASAPDAGNode = Box::leak(Box::new(chain));
    let chain_usage = node_resource_usage_and_cost(
        chain,
        &[produced(scan, &scan_usage)],
        (1, 1.0),
        Some(10_000),
        None,
        data,
        settings,
        &[],
        None,
    )
    .unwrap();
    let chain_usage: &'static NodeResourceUsageAndCost<'static> = Box::leak(Box::new(chain_usage));
    let chain_states = produced(chain, chain_usage);
    let host_column = chain
        .output_schema
        .fields
        .iter()
        .position(|field| field.name == "host")
        .unwrap();
    let (semi, semi_usage) = heaviest_hosts_of_hole_over(chain, chain_states, host_column, data);
    (chain, chain_usage.clone(), semi, semi_usage)
}

/// The hole form of
/// [`a_heaviest_filter_over_states_keyed_by_the_restricted_column_keeps_its_values`]:
/// states keyed by `host` alone, one per host; a semi-join with `$Y`
/// holding the heaviest 10 hosts keeps 10 of the 10,000 states, however
/// many series they hold, and each kept state folds its heavier host's
/// rows (0.2993 of the rows over 10 states, not 10/10,000 of them).
#[test]
fn a_heaviest_hole_over_states_keyed_by_its_key_keeps_its_values() {
    let (_, chain, _, semi) = heaviest_hole_over_chain(vec![HOST], &skewed_auth(true));
    assert_eq!(chain.output_facts.statistics.rows, 10_000);
    assert_eq!(semi.output_facts.statistics.rows, 10);
    let folded = |usage: &NodeResourceUsageAndCost<'_>| {
        usage
            .output_facts
            .state_input_rows
            .and_then(|rows| rows.folded_rows_per_state)
            .unwrap()
    };
    assert_close(
        folded(&semi) / folded(&chain),
        0.299_253 / 0.001,
        1e-4,
        "the heavier hosts' rows per state",
    );
}

/// The hole form of
/// [`a_skewed_filter_then_a_merge_folds_what_the_filter_over_the_merge_does`]:
/// over rows at random, the semi-join with `$Y` (the heaviest 10 hosts)
/// of the (host, user) states, merged by (host, user), folds exactly the
/// rows the same semi-join over the merge of every state does.
#[test]
fn a_heaviest_hole_then_a_merge_folds_what_the_hole_over_the_merge_does() {
    let data: &'static DataWorkload = Box::leak(Box::new(skewed_auth(false)));
    let settings: &'static CostInputs = Box::leak(Box::new(CostInputs::default()));
    let (chain_node, chain, semi_node, semi_first) =
        heaviest_hole_over_chain(vec![HOST, USER], data);
    let merge = |group_by: Option<Vec<usize>>| PhysicalASAPDAGNode {
        output_state: semi_node.output_state,
        output_schema: chain_node.output_schema.clone(),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by,
        }))
    };
    let merge_by_keys = merge(Some(vec![1, 2]));
    let semi_then_merged = node_resource_usage_and_cost(
        &merge_by_keys,
        &[produced(semi_node, &semi_first)],
        (1, 1.0),
        None,
        None,
        data,
        settings,
        &[],
        None,
    )
    .unwrap();
    let merge_all: &'static PhysicalASAPDAGNode = Box::leak(Box::new(merge(None)));
    let merged = node_resource_usage_and_cost(
        merge_all,
        &[produced(chain_node, &chain)],
        (1, 1.0),
        None,
        None,
        data,
        settings,
        &[],
        None,
    )
    .unwrap();
    let merged = Box::leak(Box::new(merged));
    let (_, merged_then_semi) =
        heaviest_hosts_of_hole_over(merge_all, produced(merge_all, merged), 1, data);
    let folded =
        |usage: &NodeResourceUsageAndCost<'_>| usage.output_facts.state_input_rows.unwrap();
    assert!(
        folded(&semi_then_merged).folds_the_same_as(&folded(&merged_then_semi)),
        "{:?} against {:?}",
        folded(&semi_then_merged),
        folded(&merged_then_semi)
    );
}

/// The hole form of
/// [`the_heaviest_hosts_of_periodic_series_keep_their_row_share_of_the_series`]:
/// `auth`'s 100,000 series are each sampled every 10 s; `Semi(scan, $Y)`
/// with `$Y` the heaviest 10 of its 10,000 hosts (Zipf(1)) keeps
/// H_10/H_10000 = 0.29925 of the series, and `GROUP BY user` over them is
/// bounded by those 29,925 series (the kept `host` values it records), not
/// by the 100 uniform hosts would keep.
#[test]
fn the_heaviest_hosts_of_a_hole_over_periodic_series_keep_their_row_share_of_the_series() {
    let data: &'static DataWorkload = Box::leak(Box::new(skewed_auth(true)));
    let settings: &'static CostInputs = Box::leak(Box::new(CostInputs::default()));
    let scan: &'static PhysicalASAPDAGNode =
        Box::leak(Box::new(auth_scan(vec![], ExecutionTiming::QueryTime)));
    let scan_usage = node_resource_usage_and_cost(
        scan,
        &[],
        (1, 1.0),
        Some(600_000),
        None,
        data,
        settings,
        &[],
        None,
    )
    .unwrap();
    let scan_usage = Box::leak(Box::new(scan_usage));
    let (semi, semi_usage) =
        heaviest_hosts_of_hole_over(scan, produced(scan, scan_usage), HOST, data);
    let aggregate = node(Payload::NonASAP(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::by(vec![USER])),
        measures: vec![Slot::Value(asap_types::ir::operator::AggIntent::Count)],
        output_names: vec!["c".into()],
        filters: vec![],
        having: None,
        child: 0,
    }));
    let usage = node_resource_usage_and_cost(
        &aggregate,
        &[produced(semi, &semi_usage)],
        (1, 1.0),
        None,
        None,
        data,
        settings,
        &[],
        None,
    )
    .unwrap();
    let detail = usage.cost.detail;
    let groups: u64 = detail
        .split(" groups")
        .next()
        .and_then(|head| head.rsplit(' ').next())
        .and_then(|groups| groups.parse().ok())
        .unwrap_or_else(|| panic!("no group count in {detail}"));
    assert!(groups.abs_diff(29_925) <= 1, "{groups}");
}

/// What a `kind` join of 6,000 `auth` rows (`host` declared over 10,000
/// values in `data`, `kept_hosts` the values IN-lists or holes below left
/// of it) with `$Y` ([`host_hole_of_10`], not the heaviest) compared by
/// `op` keeps: its output rows and the assumptions it records.
fn kept_by_hole_join(
    kind: asap_types::ir::operator::arguments::JoinKind,
    op: asap_types::ir::scalar::expr_ir::CompareOpKind,
    kept_hosts: Option<KeptValues>,
    data: &DataWorkload,
) -> (u64, Vec<AssumedDataFact>) {
    use asap_types::ir::schema::DataType;
    use asap_types::ir::{Predicate, ScalarExpr};
    let rows = PhysicalASAPDAGNode {
        output_schema: Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
        ]),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(600)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    let (binding, mut join) = joined_with_host_hole(kind, &rows.output_schema, 1);
    if let Payload::NonASAP(NonASAPOp::Join { pred, .. }) = &mut join.payload {
        *pred = Predicate(ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(1)),
            op,
            right: Box::new(ScalarExpr::Column(2)),
            semantics: asap_types::ir::ExprSemantics::Sql,
        });
    }
    let mut left = produced_rows(&rows, 6_000, 24, &["auth"], StateFamily::None);
    if let Some(kept) = kept_hosts {
        left.output_facts
            .kept_values_per_column
            .insert("host", kept);
    }
    let hole = host_hole_of_10(false);
    let inputs = [
        left,
        produced_rows(&binding, 10, 16, &[], StateFamily::None),
    ];
    let settings = CostInputs::default();
    let usage = node_resource_usage_and_cost(
        &join,
        &inputs,
        (1, 1.0),
        None,
        None,
        data,
        &settings,
        std::slice::from_ref(&hole),
        None,
    )
    .unwrap();
    (
        usage.output_facts.statistics.rows,
        usage.cost.assumed_data_facts,
    )
}

/// `auth` declaring 10,000 hosts, without a skew.
fn auth_of_10_000_hosts() -> DataWorkload {
    serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 10000.0}},
        "sources": {"auth": {"distinct_values_per_label": {"host": 10000},
                             "rows_held": 100_000_000}},
    }))
    .unwrap()
}

/// A hole semi-join narrows a column from the values already left, as an
/// IN-list does: `host IN ('h1', …, 'h10') AND host IN $Y` over 6,000 rows
/// of those 10 hosts keeps 10 of the 10 left, all 6,000 rows, not 10 of
/// the declared 10,000 (6). Without anything left above, `host IN $Y`
/// keeps 10/10,000 and records the uniform-rows assumption, as an
/// IN-list does when no skew is declared.
#[test]
fn a_hole_semi_join_narrows_from_the_values_left() {
    use asap_types::ir::operator::arguments::JoinKind;
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    let data = auth_of_10_000_hosts();
    let ten_hosts = KeptValues {
        distinct_value_count: 10,
        row_share: 0.001,
    };
    let (rows, _) = kept_by_hole_join(JoinKind::Semi, CompareOpKind::Eq, Some(ten_hosts), &data);
    assert_eq!(rows, 6_000);
    let (rows, assumed) = kept_by_hole_join(JoinKind::Semi, CompareOpKind::Eq, None, &data);
    assert_eq!(rows, 6);
    assert_eq!(
        assumed,
        vec![AssumedDataFact {
            sources: vec!["auth".into()],
            assumption: DataFactAssumption::UniformRowsPerValue {
                column: "host".into(),
            },
        }]
    );
}

/// `host IN $Y AND host NOT IN $Z`: over the 6,000 rows of `$Y`'s 10
/// hosts, the anti-join with 10 hosts of the 10,000 keeps the rows of
/// the hosts `$Z` does not hold, 1 - 10/10,000 of them (5,994), not the
/// 10 bound keys' complement of the declared values only.
#[test]
fn a_hole_anti_join_after_a_semi_join_keeps_the_values_left_it_does_not_bind() {
    use asap_types::ir::operator::arguments::JoinKind;
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    let ten_hosts = KeptValues {
        distinct_value_count: 10,
        row_share: 0.001,
    };
    let (rows, _) = kept_by_hole_join(
        JoinKind::Anti,
        CompareOpKind::Eq,
        Some(ten_hosts),
        &auth_of_10_000_hosts(),
    );
    assert_eq!(rows, 5_994);
}

/// Only an equality with a hole's column selects keys: `host >= $Y`
/// keeps every row and records no assumption (it is not `host IN $Y`),
/// whether or not the column declares its distinct values.
#[test]
fn a_hole_join_on_a_comparison_other_than_equality_keeps_every_row() {
    use asap_types::ir::operator::arguments::JoinKind;
    use asap_types::ir::scalar::expr_ir::CompareOpKind;
    let undeclared: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 10000.0}},
        "sources": {"auth": {"rows_held": 100_000_000}},
    }))
    .unwrap();
    for data in [auth_of_10_000_hosts(), undeclared] {
        let (rows, assumed) = kept_by_hole_join(JoinKind::Semi, CompareOpKind::Ge, None, &data);
        assert_eq!(rows, 6_000);
        assert_eq!(assumed, vec![]);
    }
}

/// `auth` arriving at 1,000 rows per second at random (no sample
/// interval) over its 100,000 users.
fn auth_data_at_1000_rows_per_second() -> DataWorkload {
    let mut data = auth_data_unsampled();
    data.arrival = asap_types::workload::DataArrival::Ingesting {
        rows_per_second: 1_000.0,
        max_out_of_order_ms: None,
    };
    data
}

/// `rows` raw rows of `auth` over `span_ms` arriving at 1 row per ms, as
/// `producer` (of [`auth_schema`]) outputs them.
fn auth_rows_at_one_per_ms(
    producer: &PhysicalASAPDAGNode,
    rows: u64,
    span_ms: u64,
) -> ProducerOutput<'_> {
    let mut output = raw_rows(producer, "auth", rows, span_ms);
    output.output_facts.unchanged_columns = ["host", "user", "value"].into();
    output.output_facts.raw_rows_per_ms = Some(1.0);
    output
}

/// [`auth_count_chain`] by `user`, built at `timing`.
fn auth_count_chain_by_user(timing: ExecutionTiming) -> PhysicalASAPDAGNode {
    let mut chain = auth_count_chain(vec![USER]);
    chain.output_schema.fields.remove(1);
    if timing == ExecutionTiming::QueryTime {
        chain.output_state = ExecutionDataState {
            timing,
            primitive: asap_types::ir::properties::DataPrimitive::SummaryState,
        };
        chain.lifetime = Lifetime::None;
        chain.retention_ms = None;
    }
    chain
}

/// A chain's groups per window are bounded by one window's rows whichever
/// timing builds it: a 10 s count chain by user over `auth` at 1,000 rows
/// a second (100,000 users) holds 10,000 groups per window built at
/// ingestion time and built at query time over 10 min of rows (which it
/// counted as the 100,000 users those 10 min reach), each state folding
/// one row.
#[test]
fn a_chain_counts_one_window_s_groups_at_either_timing() {
    let settings = CostInputs::default();
    let data = auth_data_at_1000_rows_per_second();
    let ingestion_scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let query_scan = auth_scan(vec![], ExecutionTiming::QueryTime);
    let ingestion_chain = auth_count_chain_by_user(ExecutionTiming::IngestionTime);
    let query_chain = auth_count_chain_by_user(ExecutionTiming::QueryTime);
    let built = |chain, input, window_ms| {
        node_resource_usage_and_cost(
            chain,
            &[input],
            (1, 1.0),
            window_ms,
            None,
            &data,
            &settings,
            &[],
            None,
        )
        .unwrap()
    };
    let at_ingestion = built(
        &ingestion_chain,
        auth_rows_at_one_per_ms(&ingestion_scan, 1_000, 1_000),
        Some(10_000),
    );
    let at_query_time = built(
        &query_chain,
        auth_rows_at_one_per_ms(&query_scan, 600_000, 600_000),
        None,
    );
    for usage in [&at_ingestion, &at_query_time] {
        assert_eq!(usage.output_facts.statistics.rows, 10_000);
        assert_eq!(
            usage
                .output_facts
                .state_input_rows
                .and_then(|rows| rows.rows_per_state()),
            Some(1)
        );
    }
}

/// A merge of windows outputs the groups all their rows reach, as a
/// grouping over the same rows counts them: 60 windows of the 10 s chain
/// by user above (10,000 groups each) hold 600,000 rows, which reach all
/// 100,000 users, as a query-time count by user over those 10 min does;
/// each output state folds the same 6 rows. The 10 s windows merged into
/// 60 s ones reach 60,000 users per wider window (one per row).
#[test]
fn a_merge_of_windows_counts_the_groups_all_their_rows_reach() {
    let settings = CostInputs::default();
    let data = auth_data_at_1000_rows_per_second();
    let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let chain = auth_count_chain_by_user(ExecutionTiming::IngestionTime);
    let chain_usage = node_resource_usage_and_cost(
        &chain,
        &[auth_rows_at_one_per_ms(&scan, 1_000, 1_000)],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let range = PhysicalASAPDAGNode {
        output_schema: chain.output_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(600)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    fn at_query_time<'a>(
        node: &'a PhysicalASAPDAGNode,
        input: ProducerOutput<'a>,
        data: &DataWorkload,
        settings: &'a CostInputs,
    ) -> NodeResourceUsageAndCost<'a> {
        node_resource_usage_and_cost(
            node,
            &[input],
            (1, 0.1),
            None,
            None,
            data,
            settings,
            &[],
            None,
        )
        .unwrap()
    }
    let range_usage = at_query_time(&range, produced(&chain, &chain_usage), &data, &settings);
    let merge = PhysicalASAPDAGNode {
        output_schema: chain.output_schema.clone(),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let merged = at_query_time(&merge, produced(&range, &range_usage), &data, &settings);
    let query_scan = auth_scan(vec![], ExecutionTiming::QueryTime);
    let count = PhysicalASAPDAGNode {
        output_schema: chain.output_schema.clone(),
        ..node(Payload::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
            input: SummaryUpdate::column(ColumnRef::Wildcard),
            reduction: Reduction::by(vec![USER]),
            filter: None,
        }))
    };
    let counted = at_query_time(
        &count,
        auth_rows_at_one_per_ms(&query_scan, 600_000, 600_000),
        &data,
        &settings,
    );
    let rows_per_state = |usage: &NodeResourceUsageAndCost<'_>| {
        usage
            .output_facts
            .state_input_rows
            .and_then(|rows| rows.rows_per_state())
    };
    assert_eq!(merged.output_facts.statistics.rows, 100_000);
    assert_eq!(counted.output_facts.statistics.rows, 100_000);
    assert_eq!(rows_per_state(&merged), Some(6));
    assert_eq!(rows_per_state(&merged), rows_per_state(&counted));
    let wider = PhysicalASAPDAGNode {
        output_state: ExecutionDataState::INGESTION_SUMMARY,
        lifetime: Lifetime::AcrossEvaluations(StorageMedium::Memory),
        retention_ms: Some(600_000),
        output_schema: chain.output_schema.clone(),
        ..node(Payload::ASAP(ASAPOp::SummaryMergeWindows {
            child: 0,
            tumbling_window_width_ms: 60_000,
        }))
    };
    let wider_usage = node_resource_usage_and_cost(
        &wider,
        &[produced(&chain, &chain_usage)],
        (1, 1.0),
        Some(60_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(wider_usage.output_facts.statistics.rows, 60_000);
    assert_eq!(rows_per_state(&wider_usage), Some(1));
    // 60,000 of its 60,000 groups' states, 63.2% reached, every 60 s.
    assert!(
        wider_usage.cost.detail.contains("632.1 states emitted"),
        "{}",
        wider_usage.cost.detail
    );
    // A cover of 10 min over both levels (60 s windows of 60,000 groups, 10
    // s ones of 10,000) reaches the same 100,000 users, 6 rows each.
    let cover = PhysicalASAPDAGNode {
        output_schema: chain.output_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRangeCover {
            range: Duration::from_secs(600),
            offset_ms: 0,
            levels: vec![0, 1],
        }))
    };
    let cover_usage = node_resource_usage_and_cost(
        &cover,
        &[
            produced(&wider, &wider_usage),
            produced(&chain, &chain_usage),
        ],
        (1, 0.1),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let merged_cover = at_query_time(&merge, produced(&cover, &cover_usage), &data, &settings);
    assert_eq!(merged_cover.output_facts.statistics.rows, 100_000);
    assert_eq!(rows_per_state(&merged_cover), Some(6));
}

/// A chain over rows an `Aggregate` already folded (10 source rows each)
/// counts at most one group per input row of a window: 1,000 such rows a
/// second hold 10,000 rows (100,000 source rows) in a 10 s window, so
/// 10,000 of the 100,000 users, not 100,000.
#[test]
fn a_chain_over_folded_rows_counts_at_most_one_group_per_input_row() {
    let settings = CostInputs::default();
    let data = auth_data_at_1000_rows_per_second();
    let scan = auth_scan(vec![], ExecutionTiming::IngestionTime);
    let chain = auth_count_chain_by_user(ExecutionTiming::IngestionTime);
    let mut rows = auth_rows_at_one_per_ms(&scan, 1_000, 1_000);
    rows.output_facts.folded_per_row = Some(StateInputRows {
        folded_rows_per_state: Some(10.0),
        non_negative: true,
        value_magnitude_range: None,
        distinct_values: None,
    });
    let usage = node_resource_usage_and_cost(
        &chain,
        &[rows],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(usage.output_facts.statistics.rows, 10_000);
}

/// A chain keeps the groups its keys take under the restrictions below it,
/// though it drops the restricted column, and a merge of its windows (also
/// read through a hole join) reaches no more: `auth` of 4 hosts, 20,000
/// users and 20,000 series at 1,000 rows a second at random, `host IN` 2 of
/// the hosts. The chain by user records 10,000 (the kept hosts' series);
/// 10 min of its windows (300,000 kept rows) would reach all 20,000 users,
/// but the merge outputs 10,000, as the bound passes through a time range
/// and a semi-join with a hole above it.
#[test]
fn a_merge_of_a_chain_s_windows_reaches_at_most_the_groups_its_keys_take() {
    use asap_types::ir::operator::arguments::JoinKind;
    let settings = CostInputs::default();
    let data: DataWorkload = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 1_000.0}},
        "sources": {"auth": {"series_count": 20_000,
            "distinct_values_per_label": {"host": 4, "user": 20_000}}}
    }))
    .unwrap();
    let scan = auth_scan(vec![in_list(HOST, "h", 2)], ExecutionTiming::IngestionTime);
    let scan_usage = node_resource_usage_and_cost(
        &scan,
        &[],
        (1, 1.0),
        None,
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    let chain = auth_count_chain_by_user(ExecutionTiming::IngestionTime);
    let chain_usage = node_resource_usage_and_cost(
        &chain,
        &[produced(&scan, &scan_usage)],
        (1, 1.0),
        Some(10_000),
        None,
        &data,
        &settings,
        &[],
        None,
    )
    .unwrap();
    assert_eq!(chain_usage.output_facts.key_group_count_bound, Some(10_000));
    let range = PhysicalASAPDAGNode {
        output_schema: chain.output_schema.clone(),
        ..node(Payload::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(600)),
            kind: TimeRangeKind::Range,
            child: 0,
        }))
    };
    fn at_query_time<'a>(
        node: &'a PhysicalASAPDAGNode,
        inputs: &[ProducerOutput<'a>],
        holes: &[asap_types::workload::Hole],
        data: &DataWorkload,
        settings: &'a CostInputs,
    ) -> NodeResourceUsageAndCost<'a> {
        node_resource_usage_and_cost(
            node,
            inputs,
            (1, 0.1),
            None,
            None,
            data,
            settings,
            holes,
            None,
        )
        .unwrap()
    }
    let range_usage = at_query_time(
        &range,
        &[produced(&chain, &chain_usage)],
        &[],
        &data,
        &settings,
    );
    let merge = PhysicalASAPDAGNode {
        output_schema: chain.output_schema.clone(),
        ..node(Payload::ASAP(ASAPOp::SummaryMerge {
            children: vec![0],
            group_by: None,
        }))
    };
    let merged = at_query_time(
        &merge,
        &[produced(&range, &range_usage)],
        &[],
        &data,
        &settings,
    );
    assert_eq!(merged.output_facts.statistics.rows, 10_000);
    // `Semi(TimeRange(chain), $Y)` on `user` passes the bound on.
    let (binding, semi) = joined_with_host_hole(JoinKind::Semi, &range.output_schema, 1);
    let hole = host_hole_of_10(false);
    let semi_usage = at_query_time(
        &semi,
        &[
            produced(&range, &range_usage),
            produced_rows(&binding, 10, 16, &[], StateFamily::None),
        ],
        std::slice::from_ref(&hole),
        &data,
        &settings,
    );
    assert_eq!(semi_usage.output_facts.key_group_count_bound, Some(10_000));
}
