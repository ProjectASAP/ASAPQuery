//! One node of a physical plan DAG: its resource usage and cost
//! ([`node_resource_usage_and_cost`], [`NodeCost`]).

// The rules here answer per operator, summary type or cost model, and
// each lists every variant: a wildcard arm would give a new variant a
// default answer instead of failing the build (under `-D warnings`).
// Clippy does not check `matches!` and `if let`, so they stay only for a
// check of one variant's identity, where every other variant's answer is
// "no" by definition: "is it a `Scan`" (a scan's retained raw bytes), and
// `raw_data_samples_non_negative`'s "is its producer a `Scan` or a
// `TimeRange`" (raw samples; any other producer's are not, the safe
// answer). The lifetime check "is it stored across evaluations"
// (`matches!(node.lifetime, Lifetime::AcrossEvaluations(_))`) is kept the
// same way.
#![warn(
    clippy::wildcard_enum_match_arm,
    clippy::match_wildcard_for_single_variants
)]

use asap_types::ir::{FreeVariableId, Slot};
use std::collections::{BTreeMap, BTreeSet};

use crate::measured::{filtered_read, repeated_read_at_scale};
use crate::node::analytical::{
    estimate_operator_with_terms, AnalyticalCostError, PhysicalOperator, ResourceEstimate,
};
use crate::node::cost_terms::{CostConstant, NodeCostTerms};
use crate::node::operations_per_unit::{
    chain_emit_terms_per_state, estimate_terms_per_group, expected_distinct_values,
    filter_terms_per_row, hash_aggregate_terms_per_row, merge_output_terms, merge_terms_per_state,
    pass_through_merge_terms, state_allocation_terms, update_terms_per_row, StateLastWrittenBy,
};
use crate::node::operator_statistics::{
    EdgeStatistics, OperatorStatistics, PartitionStatistics, UnaryEdgeStatistics,
};
use crate::node::state_bytes::{
    assumed_magnitude_range, keeps_every_value, open_sketch_state_bytes, open_summary_state_bytes,
    row_bytes, sketch_state_bytes, state_bytes_per_row, state_row_bytes_beside_state,
    summary_state_bytes, StateInputRows,
};
use crate::plan::kept_results::kept_per_grid;
use crate::{aggregate_lookup, lookup_at_scale, StateFamily};
use crate::{
    CalibrationFit, CostInputs, NodeCostSource, OperatorKind, COST_SOURCE, MEASURED_COST_SOURCE,
    MIXED_COST_SOURCE,
};
use asap_types::ir::operator::arguments::{
    BinaryOpKind, JoinKind, PromQLVectorSetOpKind, RelationalSetOpKind,
};
use asap_types::ir::operator::tumbling_window_chain::mean_cover_windows_per_level;
use asap_types::ir::operator::{
    free_variable_key_columns, AggIntent, GroupKeys, Reduction, Source,
};
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::scalar::{resolve_column_ref, ColumnRef, ScalarExpr};
use asap_types::ir::schema::{ColumnId, Field, FieldDataType, Schema};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator, TimeRangeKind};
use asap_types::plan::physical_asap_dag::{
    PhysicalASAPDAGNode, PhysicalASAPNodeId, PhysicalASAPOperatorPayload as Payload,
};
use asap_types::stages::EvaluationGrid;
use asap_types::stages::{Lifetime, StorageMedium};
use asap_types::summary_type::{
    SamplingKind, SamplingParams, SketchParams, SketchStatistic, StatModelKind, StatModelParams,
    SummaryInputExpr, SummaryUpdate, WaveletKind, WaveletParams,
};
use asap_types::workload::bounds::{
    declared_distinct_values, declared_non_negative, declared_series,
    declared_value_magnitude_range, group_count_bound, kept_series_share,
    samples_each_series_periodically, scaled_at_least_one, source_name, source_rows_per_ms,
    unchanged_source_columns, KeptValues,
};
use asap_types::workload::{
    AssumedDataFact, DataArrival, DataFactAssumption, DataWorkload, ONE_SECOND_MS,
};
use asap_types::workload::{FreeVariable, FreeVariableDomain};

/// One node's cost per second of wall time, with how it was measured. A
/// node is one operator node of the candidate's physical plan DAG
/// (`PhysicalASAPDAG`), keyed by its [`PhysicalASAPNodeId`] in
/// [`PlanCost::per_node`](crate::PlanCost::per_node); not a machine.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeCost {
    /// Its operator, as the measured table names it.
    pub operator: OperatorKind,
    /// When it runs: ingestion or query time.
    pub timing: ExecutionTiming,
    /// Its cost per second under cost model 1; `None` under cost models 2
    /// and 3, which cost (or limit) the whole candidate's peaks.
    pub cost_per_second: Option<f64>,
    /// Core-seconds of CPU it takes per second of wall time: its CPU
    /// operations and scanned bytes timed by
    /// [`ResourceSpeed`](crate::ResourceSpeed), what a runtime measures it
    /// against. A query's fixed per-request cost
    /// ([`MeasuredOperationCosts::ns_per_evaluation`](crate::MeasuredOperationCosts::ns_per_evaluation))
    /// is counted on the node the query reads first.
    pub cpu_core_seconds_per_second: f64,
    /// The number of consumers it is computed for, with the consumers
    /// materialized at ingestion time of one refresh window counted once
    /// (1 when materialized,
    /// [`execution_demand::computations`](crate::plan::execution_demand::computations)).
    pub multiplier: u64,
    /// How it was measured, e.g. "scan 1000 samples; x 1.0000/s; keeps
    /// ... bytes": one computation's work, the times it is computed per
    /// second and what it keeps.
    pub detail: String,
    /// Whether its CPU operations were costed from the measured table or
    /// from the formulas.
    pub cost_source: NodeCostSource,
    /// The data facts the data workload does not declare that its cost
    /// assumed, each once, e.g. a DDSketch's value magnitude range.
    pub assumed_data_facts: Vec<AssumedDataFact>,
    /// Its time by phase ([`PhaseTimes`]).
    pub phase_times: PhaseTimes,
    /// How many times sooner than its CPU time its query-time work finishes:
    /// its operator's (`MeasuredOperationCosts::query_time_speedup`), or that of
    /// its read of raw rows, part of which runs on one thread ([`RepeatedRead`]).
    ///
    /// [`RepeatedRead`]: crate::measured::RepeatedRead
    pub query_time_speedup: f64,
    /// Whether its measured price was taken from the nearest measured
    /// series count, its own being outside them
    /// ([`lookup_at_scale`](crate::lookup_at_scale)).
    pub priced_outside_measured_scale: bool,
    /// Its memory, disk and disk traffic ([`NodeMemoryAndDisk`]).
    pub memory_and_disk: NodeMemoryAndDisk,
    /// CPU ms of the one build of the views refreshed once
    /// (`IngestionRefresh::Once`) an ingestion-time node runs in: its work
    /// per second of arriving rows over each such view's window, set by
    /// [`plan_cost`](crate::plan_cost); the cost per second counts it
    /// divided by `CostInputs::plan_lifetime_seconds`. 0 for any other node.
    pub one_time_build_cpu_ms: f64,
}

/// One node's memory, disk and disk traffic, per second of wall time
/// unless the name says otherwise: what a data plane measures per view.
/// [`plan_cost`](crate::plan_cost) adds what is charged once the whole
/// plan is known (resident cached windows, partial copies, kept results
/// and answers, raw data kept (on disk or in memory,
/// `DataPlaneExecution::raw_data_medium`)), and the plan's
/// [`ResourceUsage`](crate::ResourceUsage) memory, disk and disk traffic
/// are the sums over its nodes. `bytes_per_window` and
/// `stored_bytes_per_window` are sizes, not summed.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct NodeMemoryAndDisk {
    /// Memory it holds, averaged over time.
    pub average_memory_bytes: f64,
    /// The most memory it holds at once.
    pub peak_memory_bytes: u64,
    /// An ingestion-time view's decoded bytes per window (one output), as
    /// memory holds it; 0 for any other node.
    pub bytes_per_window: u64,
    /// An ingestion-time view's bytes per window in its files, which its
    /// disk, disk writes and cold reads count: its states at the measured
    /// `stored_bytes_per_state` (file bytes per state's row), else
    /// `bytes_per_window`; 0 for any other node.
    pub stored_bytes_per_window: u64,
    /// Bytes it keeps on disk at the peak.
    pub disk_bytes: u64,
    /// Bytes it writes to disk per second: a view under the data plane's
    /// window cache writes each window to its file when the window closes.
    pub disk_written_bytes_per_second: f64,
    /// Bytes it reads back from disk per second: 0 for the node alone;
    /// [`plan_cost`](crate::plan_cost) adds the windows a cached view's
    /// readers read while they are not in the window cache.
    pub disk_read_bytes_per_second: f64,
}

/// One node's time by phase, what a runtime measures per phase. An
/// ingestion-time node's work splits into ingest work, per arriving row on
/// the ingest threads, and refresh work, once per window close on the
/// precompute threads: the states a build or chain emits, and all the
/// work of an ingestion-time node that reads closed windows (summary
/// states or a chain's windows, not raw rows). A query-time node has only
/// its time per step.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PhaseTimes {
    /// Ingest work: core-seconds per second.
    pub ingest_cpu_core_seconds_per_second: f64,
    /// Refresh work: CPU ms per window close; 0 without a refresh window.
    pub refresh_cpu_ms_per_window: f64,
    /// Refresh work's wall time per window close: its CPU plus the I/O
    /// wait per state emitted
    /// ([`RefreshIoWait`](crate::RefreshIoWait)); the wait per refresh run
    /// is the plan's, once per refresh group.
    pub refresh_wall_ms_per_window: f64,
    /// The refresh window's width in ms; `None` without one.
    pub refresh_window_width_ms: Option<u64>,
    /// At query time: ms of one computation (one step).
    pub query_ms_per_step: f64,
}

/// Whether a row of `schema` holds a summary state (a sketch or an exact
/// aggregate column), as a `Filter` or `Project` over states outputs.
fn outputs_states(schema: &Schema) -> bool {
    schema.fields.iter().any(|field| !field.is_plain())
}

/// The state family of `node` whose first producer has `producer_family`:
/// a build's own, its θ (`node.parameters`; one sketch instance per group;
/// a shared Hydra structure is not that sketch), inherited by the merges,
/// estimates and finalizations over it, none otherwise. Err
/// [`AnalyticalCostError::UnsupportedCandidate`] for a sketch build without
/// θ, a planner bug.
fn state_family<'a>(
    node: &'a asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode,
    producer_family: Option<StateFamily<'a>>,
) -> Result<StateFamily<'a>, AnalyticalCostError> {
    Ok(match &node.payload {
        Payload::ASAP(
            ASAPOp::SummaryAgg {
                summary_type: family,
                ..
            }
            | ASAPOp::SummaryTumblingWindowChain {
                summary_type: family,
                ..
            },
        ) => match family {
            FieldDataType::Sketch(..) => node
                .parameters
                .as_ref()
                .map(StateFamily::Sketch)
                .ok_or(AnalyticalCostError::UnsupportedCandidate)?,
            FieldDataType::ExactAggregate(kind, _) => StateFamily::Exact(kind),
            FieldDataType::SummarySample(kind, params) => {
                sampling_state_family(kind, params).unwrap_or(StateFamily::None)
            }
            FieldDataType::Wavelet(kind, params) => {
                wavelet_state_family(kind, params).unwrap_or(StateFamily::None)
            }
            FieldDataType::StatModel(kind, params) => {
                stat_model_state_family(kind, params).unwrap_or(StateFamily::None)
            }
            FieldDataType::Plain(_) => StateFamily::None,
        },
        // A merge over a time range of a chain's windows reads states whose
        // producer (the time range) has no family: they are its own θ's, or
        // the exact accumulator its output column holds.
        Payload::ASAP(ASAPOp::SummaryMerge { .. } | ASAPOp::SummaryMergeWindows { .. }) => {
            match producer_family {
                None | Some(StateFamily::None) => merged_state_family(node),
                Some(family) => family,
            }
        }
        Payload::ASAP(
            ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. }
            | ASAPOp::SummaryJoin { .. },
        ) => producer_family.unwrap_or(StateFamily::None),
        // A `Filter` or `Project` outputting states passes them on as they
        // are: an estimate reading them is costed by their family.
        Payload::NonASAP(NonASAPOp::Filter { .. } | NonASAPOp::Project { .. })
            if outputs_states(&node.output_schema) =>
        {
            producer_family.unwrap_or(StateFamily::None)
        }
        Payload::NonASAP(NonASAPOp::Filter { .. } | NonASAPOp::Project { .. }) => StateFamily::None,
        Payload::NonASAP(
            NonASAPOp::Scan { .. }
            | NonASAPOp::Values { .. }
            | NonASAPOp::FreeVariableRelation { .. }
            | NonASAPOp::Aggregate { .. }
            | NonASAPOp::Join { .. }
            | NonASAPOp::SetOp { .. }
            | NonASAPOp::Concat { .. }
            | NonASAPOp::Dedup { .. }
            | NonASAPOp::Sort { .. }
            | NonASAPOp::Limit { .. }
            | NonASAPOp::BinaryOp { .. }
            | NonASAPOp::SQLWindowFunc { .. }
            | NonASAPOp::TimeRange { .. }
            | NonASAPOp::TimeShift { .. }
            | NonASAPOp::TimeRangeCover { .. }
            | NonASAPOp::PromqlVectorFromScalar(..)
            | NonASAPOp::PromqlRelabel { .. }
            | NonASAPOp::PromqlInfoEnrich { .. }
            | NonASAPOp::PromqlSeriesSample { .. }
            | NonASAPOp::PromqlSubquery { .. },
        )
        | Payload::ASAP(
            ASAPOp::MaintainPopulation { .. }
            | ASAPOp::EvaluatePopulation { .. }
            | ASAPOp::SummarySubtract { .. }
            | ASAPOp::SummaryDelete { .. }
            | ASAPOp::Extension { .. },
        ) => StateFamily::None,
    })
}

/// The rows a free variable relation returns per evaluation, from its declaration
/// `free_variable`: its expected rows, else its row bound (`FreeVariableDomain::Relation`);
/// `None` for a choice. No producer feeds the leaf, so its cost reads them
/// from the free variable table. Example: `$Y`, q1's top 3 hosts, returns 3.
fn free_variable_relation_rows(free_variable: &FreeVariable) -> Option<u64> {
    match &free_variable.domain {
        FreeVariableDomain::Relation {
            max_rows,
            expected_rows,
            ..
        } => Some(expected_rows.unwrap_or(*max_rows)),
        FreeVariableDomain::Choice { .. } => None,
    }
}

/// The rows `by_predicates` keeps (all of them when `None`) that a free variable's key
/// selection `selected` keeps too: the shares multiply, and the kept values
/// are the selection's.
fn and_selected_by_free_variable<'a>(
    by_predicates: Option<kept_share::KeptShare<'a>>,
    selected: kept_share::KeptShare<'a>,
) -> kept_share::KeptShare<'a> {
    let Some(by_predicates) = by_predicates else {
        return selected;
    };
    let mut assumed_uniform_columns = by_predicates.assumed_uniform_columns;
    for column in selected.assumed_uniform_columns {
        if !assumed_uniform_columns.contains(&column) {
            assumed_uniform_columns.push(column);
        }
    }
    kept_share::KeptShare {
        share: by_predicates.share * selected.share,
        value_share: by_predicates.value_share * selected.value_share,
        kept_values_per_column: selected.kept_values_per_column,
        assumed_uniform_columns,
    }
}

/// The columns of one source a read of raw rows builds
/// ([`NodeResourceUsageAndCost::column_build`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ColumnBuild<'a> {
    /// The source, by name.
    pub source: &'a str,
    /// The CPU building them takes, ms per second.
    pub cpu_ms_per_second: f64,
}

/// A free variable's key selection pushed into a query-time `Scan` that is not
/// materialized: its one consumer is `Join { Semi, pred }(scan,
/// FreeVariableRelation(free_variable))`, so the scan reads only the rows of the keys the
/// free variable binds, as a scan of `key IN (the bound values)` does, and the join
/// passes them on. Example: `Semi(Scan(auth), Y)` on `host = Y.host`, `$Y`
/// 5 of 20 hosts: the scan reads a quarter of the rows in its window.
#[derive(Debug, Clone, Copy)]
pub struct FreeVariableSelectionOfScan<'a> {
    /// The free variable whose relation selects the rows.
    pub free_variable: &'a FreeVariableId,
    /// The join's predicate, over the scan's columns then the free variable's.
    pub pred: &'a ScalarExpr<PhysicalASAPNodeId>,
}

/// The selection `consumer` makes of `scan` ([`FreeVariableSelectionOfScan`]),
/// `payload_of` giving the payload of `consumer`'s child by its id (the
/// free variable relation, for a free variable join): `Some` when `scan` is a
/// query-time `Scan` that is not kept (`Lifetime::None`) and `consumer`
/// reads it as its left input (`input_index` 0) in a semi-join with a free variable
/// relation equating a scan column with a free variable column
/// ([`free_variable_key_columns`]); `None` otherwise (an anti-join, `n > Y.theta`,
/// a materialized scan). The node-local conditions only: the caller checks
/// that `consumer` is the scan's only reader and the scan is not a root,
/// which `plan_cost` reads from the DAG and Stage 3 from the edge.
pub fn free_variable_selection_of_scan<'a>(
    scan: &PhysicalASAPDAGNode,
    consumer: &'a Payload,
    input_index: usize,
    payload_of: impl Fn(&PhysicalASAPNodeId) -> Option<&'a Payload>,
) -> Option<FreeVariableSelectionOfScan<'a>> {
    if !matches!(scan.payload, Payload::NonASAP(NonASAPOp::Scan { .. }))
        || scan.output_state.timing != ExecutionTiming::QueryTime
        || scan.lifetime != Lifetime::None
        || input_index != 0
    {
        return None;
    }
    let Payload::NonASAP(op) = consumer else {
        return None;
    };
    let join = op.free_variable_join_where(|right| {
        payload_of(right).is_some_and(Payload::is_free_variable_relation)
    })?;
    let Payload::NonASAP(NonASAPOp::FreeVariableRelation { id, .. }) = payload_of(join.right)?
    else {
        return None;
    };
    (join.kind == JoinKind::Semi
        && !free_variable_key_columns(&join.pred.0, scan.output_schema.fields.len()).is_empty())
    .then_some(FreeVariableSelectionOfScan {
        free_variable: id,
        pred: &join.pred.0,
    })
}

/// The names of the columns of `left_fields` a free variable join's predicate
/// `pred` equates with the free variable's ([`free_variable_key_columns`]): the keys it
/// selects. Example: `host = Y.host` gives `[host]`; `n > Y.theta` none.
fn free_variable_key_column_names<'a, C>(
    pred: &ScalarExpr<C>,
    left_fields: &'a [Field],
) -> Vec<&'a str> {
    free_variable_key_columns(pred, left_fields.len())
        .into_iter()
        .map(|(column, _)| left_fields[column].name.as_str())
        .collect()
}

/// Whether free variable `free_variable` holds the heaviest values of its column.
fn holds_heaviest_values(free_variable: &FreeVariable) -> bool {
    matches!(
        free_variable.domain,
        FreeVariableDomain::Relation {
            holds_heaviest_values: true,
            ..
        }
    )
}

/// How the states an estimate reads (its first producer's) were last
/// written: a merge leaves a KLL's levels sorted; a state built by updates
/// (a `SummaryAgg`, a chain's window) is sorted when read.
fn state_last_written_by(producers: &[ProducerOutput<'_>]) -> StateLastWrittenBy {
    match producers.first() {
        Some(producer) if producer.output_facts.states_last_merged => StateLastWrittenBy::Merge {
            input_rows: producer.output_facts.state_input_rows,
        },
        producer => StateLastWrittenBy::Updates {
            input_rows: producer.and_then(|producer| producer.output_facts.state_input_rows),
        },
    }
}

/// The family of the states merge `node` outputs: its θ for a sketch, else
/// the exact accumulator of its output's state column, else none.
fn merged_state_family(
    node: &asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode,
) -> StateFamily<'_> {
    if let Some(parameters) = &node.parameters {
        return StateFamily::Sketch(parameters);
    }
    node.output_schema
        .fields
        .iter()
        .find_map(|field| match &field.dtype {
            FieldDataType::ExactAggregate(kind, _) => Some(StateFamily::Exact(kind)),
            FieldDataType::SummarySample(kind, params) => sampling_state_family(kind, params),
            FieldDataType::Wavelet(kind, params) => wavelet_state_family(kind, params),
            FieldDataType::StatModel(kind, params) => stat_model_state_family(kind, params),
            FieldDataType::Plain(_) | FieldDataType::Sketch(..) => None,
        })
        .unwrap_or(StateFamily::None)
}

/// The measured-cost family of a sampling summary's states: none yet, so
/// its nodes are costed without a family's entries.
fn sampling_state_family<'a>(
    _kind: &SamplingKind,
    _params: &SamplingParams,
) -> Option<StateFamily<'a>> {
    // TODO: implement when an executor builds sampling summaries.
    None
}

/// The measured-cost family of a wavelet summary's states: none yet, so its
/// nodes are costed without a family's entries.
fn wavelet_state_family<'a>(
    _kind: &WaveletKind,
    _params: &WaveletParams,
) -> Option<StateFamily<'a>> {
    // TODO: implement when an executor builds wavelet summaries.
    None
}

/// The measured-cost family of a statistical-model summary's states: none
/// yet, so its nodes are costed without a family's entries.
fn stat_model_state_family<'a>(
    _kind: &StatModelKind,
    _params: &StatModelParams,
) -> Option<StateFamily<'a>> {
    // TODO: implement when an executor builds statistical-model summaries.
    None
}

/// One producer of a node being costed ([`node_resource_usage_and_cost`]): its payload and
/// schema, and what it outputs.
#[derive(Debug, Clone)]
pub struct ProducerOutput<'a> {
    /// Its payload.
    pub payload: &'a Payload,
    /// Its output schema.
    pub output_schema: &'a Schema,
    /// What it outputs ([`OutputFacts`]).
    pub output_facts: OutputFacts<'a>,
}

/// What a node outputs, as its consumers read it: its output statistics,
/// the sources it reads, its state family, and the facts about its rows
/// a consumer's cost depends on. [`node_resource_usage_and_cost`] computes
/// it; [`ProducerOutput`] carries it to each consumer.
#[derive(Debug, Clone)]
pub struct OutputFacts<'a> {
    /// Its output rows and bytes.
    pub statistics: EdgeStatistics,
    /// The sources it reads.
    pub sources: BTreeSet<&'a str>,
    /// Its state family (with θ).
    pub family: StateFamily<'a>,
    /// Its output columns that still hold one source row's label (or
    /// column) values unchanged ([`unchanged_source_columns`]).
    pub unchanged_columns: BTreeSet<&'a str>,
    /// The tumbling windows its rows span: those a `TimeRange` selects
    /// from a chain (through the operators that keep each row's window),
    /// 1 for any other node.
    pub tumbling_windows: f64,
    /// The tumbling-window width of the chain whose states its rows are
    /// read from: a chain's own, kept through the operators over it that
    /// keep each row's window (`Operator::keeps_input_window`: `TimeShift`,
    /// `Filter`, `Project`), so a `TimeRange` over them selects windows;
    /// `None` for any other node.
    pub chain_tumbling_window_width_ms: Option<u64>,
    /// Whether that chain's windows are read from its store, one batch per
    /// window: a chain or window merge run at ingestion time, passed on
    /// as [`Self::chain_tumbling_window_width_ms`] is. A query-time chain
    /// builds its windows in one pass into one batch.
    pub chain_windows_stored: bool,
    /// What each summary state it outputs folds: the rows a `SummaryAgg`
    /// or chain folds per state, a `SummaryMerge`'s input rows times the
    /// states it merges per group, passed on by a `TimeRange` and the
    /// operators that keep each row's window; `None` for any other node
    /// or when unknown. Example: a 1h `TimeRange` over a chain of 10 s
    /// windows of a 1 Hz series passes on 10 rows per state, and a merge
    /// over it outputs states of 3,600 rows.
    pub state_input_rows: Option<StateInputRows>,
    /// Whether the summary states it outputs were last written by a
    /// merge (a `SummaryMerge`'s, passed on by a `Filter` or `Project` over
    /// them), which leaves a KLL's levels sorted; `false` for states built
    /// by updates and for any other node.
    pub states_last_merged: bool,
    /// The time, in ms, that the raw rows it outputs span: a scan's
    /// lookback (one second of arriving rows at ingestion time, the
    /// retained rows of raw data materialized at ingestion), narrowed by a
    /// `TimeRange`, passed on by the operators that keep each row's window
    /// and by a `Sort`, `Limit` or `Dedup` (a `Filter` or a `Limit` keeps
    /// the span of the rows it drops), the longest of a `Concat`'s raw
    /// inputs'; `None` for any other node, whose rows are not raw rows. A grouping counts the raw
    /// batches its input arrives in from it. Example: `latency > 100` over
    /// a 5 min scan spans 300,000 ms, 30 batches of 10 s, however few rows
    /// it keeps.
    pub raw_rows_span_ms: Option<u64>,
    /// The exact rate, in rows per ms, at which its raw output rows
    /// arrive, while its rows are that rate over their span
    /// (`raw_rows_span_ms`): a scan's sources' arrival rate, passed on by a
    /// `TimeRange` and the operators that keep each row's window; `None`
    /// once a node outputs other rows (a `Limit`, a `Dedup`, rows bounded
    /// by `rows_held`). Example: 10,000 series every 15 s arrive at
    /// 0.6667 rows per ms, which one second's `rows` rounds to 667.
    pub raw_rows_per_ms: Option<f64>,
    /// What each of its output rows already folds when an `Aggregate`
    /// built them from source rows (the source rows behind each, and
    /// whether their values are proven non-negative), passed on by a
    /// `TimeRange` and the operators that keep each row's window; `None`
    /// when each row is one source row. A summary built over it counts the
    /// source rows behind its rows. Example: a per-series sum over 5 min of
    /// 1 Hz samples: 300 source rows a row.
    pub folded_per_row: Option<StateInputRows>,
    /// When its raw rows are fewer than arrive over the range they are read
    /// for, because the sources hold fewer (`rows_held`): how many it has
    /// and how many the range holds. Set by a scan (or raw data
    /// materialized at ingestion time), narrowed by a `TimeRange`, passed on
    /// by the operators that keep each row's window; `None` otherwise.
    pub raw_rows_short_of_range: Option<RawRowsShortOfRange>,
    /// The time the source rows its states fold span, when a query-time
    /// chain built them from rows spanning less than its windows may cover
    /// (data at rest held over 15 min, read in 1 min windows over 1 h): a
    /// `TimeRange` selecting windows past it averages the rows over the
    /// windows it selects. Passed on by the operators that keep each row's
    /// window; `None` otherwise.
    pub state_data_span_ms: Option<u64>,
    /// How far back of the newest row its raw rows' window lies: the sum
    /// of the `offset`s of the `TimeShift`s below it (0 without one), passed
    /// on by the operators that keep each row's window. A time range over
    /// them needs rows held this far back plus its range. Example: `m[5m]
    /// offset 5m` reads the 5 min that end 5 min ago.
    pub raw_rows_shifted_back_ms: u64,
    /// Whether its rows are raw rows kept at ingestion time
    /// (`PhysicalASAPDAGNode::keeps_raw_rows_at_ingestion`): a query-time
    /// consumer reads those of its range, not all that are kept.
    pub raw_rows_retained_at_ingestion: bool,
    /// What IN-lists below it leave of each source column they restrict
    /// (`kept_share`), for the columns it passes on unchanged; a column
    /// absent is unrestricted. Example: `host IN (10 values)` over `auth`
    /// leaves `{host: 10 values, 0.001 of the rows}`, which a merge or
    /// grouping above keeps.
    pub kept_values_per_column: BTreeMap<&'a str, KeptValues>,
    /// The most groups the keys of the states it outputs take whatever
    /// their rows ([`group_count_bound`] without the row limit, under the
    /// restrictions below them): a chain's, passed on by a window merge, a
    /// `TimeRange`, a `TimeRangeCover` (the most of its levels') and the
    /// operators that keep each row's window; a merge of its windows
    /// outputs at most this many. `None` for any other node, or when
    /// nothing declares the keys' values. Example: a chain by `user` under
    /// `host IN ('a', 'b')`, 2 of 4 hosts over 20,000 series: 10,000, though
    /// `host` is not among its columns. An operator computing a new key
    /// above the chain (a time bucket) would add groups beyond it.
    pub key_group_count_bound: Option<u64>,
    /// The free variable whose key selection a `Scan` costed with one
    /// ([`FreeVariableSelectionOfScan`]) already applied to its rows; `None` for
    /// any other node. Its semi-join with that free variable passes them on with no
    /// work per row.
    pub selected_by_free_variable: Option<FreeVariableId>,
}

/// `kept` (what IN-lists leave of each restricted column, as in
/// [`OutputFacts::kept_values_per_column`]) narrowed to the columns `other`
/// restricts too, each at the most values and row share either keeps:
/// what is known of an output that is either one (one memo group's
/// candidates) or built from rows of each (a merge of windows filtered by
/// the same IN-list). Example: `{host: 10, user: 5}` and `{host: 20}`
/// give `{host: 20}`.
pub fn keep_columns_restricted_in(
    kept: &mut BTreeMap<&str, KeptValues>,
    other: &BTreeMap<&str, KeptValues>,
) {
    kept.retain(|column, values| match other.get(column) {
        Some(other_values) => {
            *values = KeptValues {
                distinct_value_count: values
                    .distinct_value_count
                    .max(other_values.distinct_value_count),
                row_share: values.row_share.max(other_values.row_share),
            };
            true
        }
        None => false,
    });
}

/// One input of a node passing on the rows of all its inputs
/// ([`kept_values_of_union`]): what IN-lists leave of its columns, its
/// sources, and the rows per ms they receive (`None`: unknown).
pub(crate) struct UnionInput<'k, 'a> {
    pub(crate) kept_values_per_column: &'k BTreeMap<&'a str, KeptValues>,
    pub(crate) sources: &'k BTreeSet<&'a str>,
    pub(crate) source_rows_per_ms: Option<f64>,
}

/// What IN-lists leave of each column restricted in every one of
/// `inputs` when a node passes on the rows of all of them (a union,
/// `Concat` or PromQL `or`): their values summed (a reader caps them at
/// the declared ones); their row shares summed, at most 1, over inputs of
/// the same sources, else each weighted by its sources' rows (equally
/// when a rate is unknown). Example: `m{host=~"a|b"} or m{host=~"c|d"}`
/// keeps 4 hosts and 0.0004 of `m`'s rows; `a{host IN $Y} or b{host IN
/// $Y}`, each 0.299 of its own rows, keeps 0.299 of their rows together.
pub(crate) fn kept_values_of_union<'a>(
    inputs: &[UnionInput<'_, 'a>],
) -> BTreeMap<&'a str, KeptValues> {
    let Some((first, rest)) = inputs.split_first() else {
        return BTreeMap::new();
    };
    let same_sources = rest.iter().all(|input| input.sources == first.sources);
    let weights: Vec<f64> = match inputs
        .iter()
        .map(|input| input.source_rows_per_ms)
        .collect()
    {
        Some(rates) if !same_sources => rates,
        _ => vec![1.0; inputs.len()],
    };
    let total_weight: f64 = weights.iter().sum();
    first
        .kept_values_per_column
        .keys()
        .filter_map(|&column| {
            let kept: Vec<KeptValues> = inputs
                .iter()
                .map(|input| input.kept_values_per_column.get(column).copied())
                .collect::<Option<_>>()?;
            let distinct_value_count = kept.iter().fold(0_u64, |total, kept| {
                total.saturating_add(kept.distinct_value_count)
            });
            let row_share = match same_sources {
                true => kept.iter().map(|kept| kept.row_share).sum::<f64>().min(1.0),
                false => {
                    kept.iter()
                        .zip(&weights)
                        .map(|(kept, weight)| kept.row_share * weight)
                        .sum::<f64>()
                        / total_weight.max(f64::MIN_POSITIVE)
                }
            };
            Some((
                column,
                KeptValues {
                    distinct_value_count,
                    row_share,
                },
            ))
        })
        .collect()
}

/// Whether `payload` passes on the rows of all its inputs: a union, a
/// `Concat` or a PromQL `or`.
pub(crate) fn passes_on_every_inputs_rows(payload: &Payload) -> bool {
    match payload {
        Payload::NonASAP(
            NonASAPOp::SetOp {
                kind: RelationalSetOpKind::Union,
                ..
            }
            | NonASAPOp::Concat { .. },
        ) => true,
        Payload::NonASAP(NonASAPOp::BinaryOp { operator, .. }) => {
            operator.kind == BinaryOpKind::Set(PromQLVectorSetOpKind::Or)
        }
        Payload::NonASAP(_) | Payload::ASAP(_) => false,
    }
}

/// How the rows of one window spread over a chain's groups, which sets
/// how many of them the window holds a state for
/// ([`groups_reached_share`]).
#[derive(Debug, Clone, Copy, PartialEq)]
enum GroupReach {
    /// Every series is sampled at its declared interval
    /// (`sample_interval`): a window of r rows over G groups reaches
    /// min(1, r/G) of them.
    Periodic,
    /// Rows fall on the groups at random, uniformly: 1 − e^(−r/G).
    Uniform,
    /// A key column's `values` values hold the rows by Zipf(`exponent`)
    /// (`zipf_exponent_per_label`), each value's groups uniformly.
    Zipf { values: u64, exponent: f64 },
}

/// Raw rows fewer than arrive over the range they are read for
/// ([`OutputFacts::raw_rows_short_of_range`]). Example: a source
/// holding 80 rows, read back 60 s at 8 rows a second: 80 of 480.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawRowsShortOfRange {
    /// The raw rows read.
    pub rows: u64,
    /// The raw rows that arrive over the range.
    pub rows_in_range: u64,
}

/// A query-time computation over raw rows its sources hold fewer of than
/// arrive over the range it reads would answer from fewer samples than its
/// query asks for, so it is not offered: the shortfall of its input
/// (`producers`), or `None` when it is not such a computation. Every node
/// that computes from rows counts (a summary build, an aggregate, a sort, a
/// join); a scan, a time range and the operators that keep each row's
/// window only pass the rows (and their shortfall) on. Example: a
/// query-time chain, or a query-time `sum` over 60 s, of a source holding
/// 80 rows that arrive at 8 a second: 80 of 480; the same chain built at
/// ingestion time sees every row.
fn query_time_computation_short_of_source_rows(
    node: &asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode,
    producers: &[ProducerOutput<'_>],
) -> Option<RawRowsShortOfRange> {
    let passes_rows_on = matches!(
        node.payload,
        Payload::NonASAP(NonASAPOp::Scan { .. } | NonASAPOp::TimeRange { .. })
    ) || node.payload.keeps_input_window();
    (!passes_rows_on && node.output_state.timing == ExecutionTiming::QueryTime)
        .then(|| {
            producers
                .iter()
                .find_map(|producer| producer.output_facts.raw_rows_short_of_range)
        })
        .flatten()
}

impl ProducerOutput<'_> {
    /// The source column `expr` reads, when `expr` is a single column this
    /// producer passes on unchanged from the sources: the column whose
    /// values a summary built over this producer folds, its weight or a
    /// keyed summary's item. E.g. `value` for a DDSketch over a scan of
    /// `latency` or over a filter on that scan, `url` for a top-k heap keyed
    /// by `url`; `None` for a computed weight such as a rate, or a tuple
    /// or entity-identity item.
    pub(crate) fn unchanged_column(&self, expr: &SummaryInputExpr) -> Option<&str> {
        let SummaryInputExpr::Column(column) = expr else {
            return None;
        };
        let index = resolve_column_ref(column, self.output_schema).ok()?;
        let name = self.output_schema.fields.get(index)?.name.as_str();
        self.output_facts
            .unchanged_columns
            .contains(name)
            .then_some(name)
    }
}

/// What one node uses and outputs ([`node_resource_usage_and_cost`]): its
/// output statistics, sources and state family for its consumers; its work
/// for one computation (one execution) in ms on one core; its usage per
/// second (query-time memory held while it computes included); what is
/// charged once the whole plan is known (an in-memory ingestion window's
/// partial copies, the raw data a query-time scan keeps, on disk or in
/// memory (`DataPlaneExecution::raw_data_medium`)); its
/// calibration fit and its [`NodeCost`].
#[derive(Debug, Clone)]
pub struct NodeResourceUsageAndCost<'a> {
    /// What it outputs, as its consumers read it ([`OutputFacts`]).
    pub output_facts: OutputFacts<'a>,
    /// Work of one execution, in ms on one core.
    pub work_ms_per_execution: f64,
    /// CPU operations per second.
    pub cpu_ops_per_second: f64,
    /// Bytes scanned per second.
    pub scanned_bytes_per_second: f64,
    /// An in-memory ingestion-time state's bytes per window.
    pub maintained: Option<u64>,
    /// An in-memory ingestion-time view's windows under the data plane's
    /// window cache (`DataPlaneExecution::view_window_cache`): every
    /// retained window is on disk (its `cost.memory_and_disk.disk_bytes`), only the window being
    /// built is in its memory, and the caller charges the resident windows
    /// as memory (`plan_cost` per its readers, Stage 3's selection per
    /// selected reader). `None` without the cache.
    pub cached_windows: Option<CachedViewWindows>,
    /// The bytes of its outputs the data plane keeps after their evaluation
    /// times (`DataPlaneExecution::kept_query_time_results`), in its
    /// average and peak memory and its cost; 0 for any other node.
    pub kept_result_bytes: f64,
    /// A query-time scan's source and the raw bytes it keeps, by their exact
    /// rate (fractional rows; linear in its retention), at the deployment's
    /// `raw_data_bytes_per_row` when given.
    pub raw_scan: Option<(&'a Source, f64)>,
    /// For a read of raw rows priced as a repeated one ([`RepeatedRead`]): its
    /// source and the CPU ms per second that build the columns of the new rows.
    /// They are in its `work_ms_per_execution`, as the reader that comes first
    /// waits for them, but not in its CPU or cost per second: a plan builds them
    /// once per source, for the selected read that builds the most.
    ///
    /// Example: two queries every 10 s over 5 and 10 minutes of one source each
    /// read their own rows; the 10 s of new rows are built once.
    ///
    /// [`RepeatedRead`]: crate::measured::RepeatedRead
    pub column_build: Option<ColumnBuild<'a>>,
    /// Its calibration fit.
    pub fit: CalibrationFit,
    /// The series its sources declare, when they all do: the scale its
    /// measured prices are taken at.
    pub series: Option<u64>,
    /// Its cost.
    pub cost: NodeCost,
}

impl<'a> NodeResourceUsageAndCost<'a> {
    /// What a consumer reads of the node with `payload` and
    /// `output_schema` that uses this.
    pub fn producer_output(
        &self,
        payload: &'a Payload,
        output_schema: &'a Schema,
    ) -> ProducerOutput<'a> {
        ProducerOutput {
            payload,
            output_schema,
            output_facts: self.output_facts.clone(),
        }
    }
}

/// `producer` as a query-time node reads it that reads `read_ms` back of it
/// (`None`: all of it): of raw rows kept at ingestion time only those.
///
/// Example: 3,900,000 rows of 65 minutes, read by a 5-minute range: 300,000.
fn read_back_to<'a>(producer: &ProducerOutput<'a>, read_ms: Option<u64>) -> ProducerOutput<'a> {
    let mut read = producer.clone();
    let facts = &mut read.output_facts;
    if let (true, Some(read_ms), Some(kept_ms)) = (
        facts.raw_rows_retained_at_ingestion,
        read_ms,
        facts.raw_rows_span_ms,
    ) {
        if read_ms < kept_ms {
            let share = read_ms as f64 / kept_ms as f64;
            let of_range = |kept: u64| (kept as f64 * share).round() as u64;
            facts.statistics.rows = of_range(facts.statistics.rows).max(1);
            facts.statistics.bytes = of_range(facts.statistics.bytes);
            facts.raw_rows_span_ms = Some(read_ms);
        }
    }
    read
}

/// Whether `consumer` reads only one batch of `producer`'s output: it runs
/// at ingestion time and `producer` keeps raw rows stored at ingestion
/// (`PhysicalASAPDAGNode::keeps_raw_rows_at_ingestion`), whose output is
/// the rows it retains, what a query-time reader reads. Such a reader reads
/// the arriving batch, as from a `Scan` that is not materialized; Stage 3
/// and [`plan_cost`](crate::plan_cost) both cost it so.
pub fn reads_one_batch_of(consumer: &PhysicalASAPDAGNode, producer: &PhysicalASAPDAGNode) -> bool {
    consumer.output_state.timing == ExecutionTiming::IngestionTime
        && producer.keeps_raw_rows_at_ingestion()
}

/// An in-memory ingestion-time view's windows under a window cache
/// ([`NodeResourceUsageAndCost::cached_windows`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CachedViewWindows {
    /// The decoded bytes of one window, as the cache holds it.
    pub bytes_per_window: u64,
    /// The bytes of one window in the view's files, as a cold read reads
    /// it ([`NodeMemoryAndDisk::stored_bytes_per_window`]).
    pub stored_bytes_per_window: u64,
    /// The width of its windows, the time between two outputs
    /// ([`output_interval_ms`]).
    pub width_ms: u64,
    /// The windows it retains (its `retention_ms` over `width_ms`, at least
    /// one), all on disk; its disk also holds the file slack
    /// (`ViewWindowCache::file_span_ms`, `retention_margin_ms`).
    pub retained: u64,
}

/// The rows a top-k over `partitions` partitions outputs: k per partition
/// (an upper bound when a partition holds fewer than k items). The one
/// rule for every candidate of a top-k's memo group, the exact
/// `Aggregate([TopK])` and the heavy-hitter `SummaryEstimate` readout
/// alike. Stage 3 costs a consumer over the most rows any candidate of its
/// input group outputs; through an operator that passes rows on (a
/// `Project`), that is the top-k group's most, which `plan_cost` charges
/// only when every candidate outputs the same rows. Example: `count(topk(2,
/// sum by (job) (m)))` counts 2 rows, read from the exact top-k or from
/// the heavy-hitter readout.
fn top_k_rows(partitions: u64, k: u64) -> Result<u64, AnalyticalCostError> {
    partitions
        .checked_mul(k)
        .ok_or(AnalyticalCostError::Overflow)
}

/// The time between two outputs of a node running `payload` that keeps
/// rows, which its retention is divided by: a chain's tumbling window,
/// else `window_ms` (the window it maintains), else one second of
/// arriving rows; at least 1 ms. Stage 3's $\pi_v$ is the cost of one
/// more of it.
pub fn output_interval_ms<C>(payload: &Operator<C>, window_ms: Option<u64>) -> u64 {
    payload
        .chain_tumbling_window_width_ms()
        .unwrap_or_else(|| window_ms.unwrap_or(ONE_SECOND_MS))
        .max(1)
}

/// Measure and cost one node of a physical DAG (one step of
/// [`plan_cost`]; Stage 3 calls it per candidate): `producers` are its
/// producers in its payload's input order (`Operator::children`), `rate`
/// its `(multiplier, per_second)` ([`computations`],
/// [`executions_per_second`]), `refreshed_once` whether it is an
/// ingestion-time view refreshed once (`IngestionRefresh::Once`,
/// [`refreshed_once_window_ms`](crate::plan::execution_demand::refreshed_once_window_ms)),
/// and `window_ms` the time
/// window one execution covers: an ingestion-time node's refresh window
/// width (`RefreshWindow::computed_from`, the rule the installed plan
/// refreshes it on), or a query-time `Scan`'s read, the
/// most offset + range its consumers read ([`read_back_ms`](crate::read_back_ms) without a span;
/// `None`: it reads what it retains). A materialized node keeps what its
/// `retention_ms` ($h_v$) covers: a tumbling-window chain its windows in
/// it, a query-time `Scan` and a `Scan` materialized at ingestion time
/// their raw rows in it,
/// any other view materialized at ingestion time one output per refresh in
/// it (one second of rows when it maintains no window). The formulas' CPU is scaled by
/// `settings.frozen_calibration_factor` (1 when unset).
///
/// `evaluation_grid` is the grid of the evaluation times the node runs at
/// (its readers'; `None` when not one grid): a `TimeRangeCover` is charged
/// its mean windows over those times. Example: a cover of 1 h over 5 min
/// and 15 s windows read every 60 s takes 27.2 windows per evaluation,
/// every 15 s 30.05.
///
/// [`executions_per_second`]: crate::plan::execution_demand::executions_per_second
///
/// `free_variables` is the workload's free variable table
/// (`QueryWorkload::free_variables`): a free variable relation returns the
/// rows its declaration expects (`expected_rows`, else `max_rows`), as no
/// producer feeds the leaf.
///
/// `free_variable_selection`, for a query-time `Scan` that is not materialized and
/// whose one consumer is a semi-join with a free variable relation
/// ([`free_variable_selection_of_scan`]): the scan reads only the rows of the keys
/// the free variable binds, and that consumer passes them on with no work per row.
#[allow(clippy::too_many_arguments)]
pub fn node_resource_usage_and_cost<'a>(
    node: &'a asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode,
    producers: &[ProducerOutput<'a>],
    rate: (u64, f64),
    refreshed_once: bool,
    window_ms: Option<u64>,
    evaluation_grid: Option<EvaluationGrid>,
    data: &DataWorkload,
    settings: &'a CostInputs,
    free_variables: &[FreeVariable],
    free_variable_selection: Option<FreeVariableSelectionOfScan<'_>>,
) -> Result<NodeResourceUsageAndCost<'a>, AnalyticalCostError> {
    node_usage_and_cost_terms(
        node,
        producers,
        rate,
        refreshed_once,
        window_ms,
        evaluation_grid,
        data,
        settings,
        free_variables,
        free_variable_selection,
    )
    .map(|(usage, _)| usage)
}

/// [`node_resource_usage_and_cost`] and the terms of its formula CPU per
/// execution ([`crate::node_cost_terms`]). The formula CPU is computed from
/// those terms, so the two cannot drift; the terms are taken before a
/// measured entry or the calibration factor replaces or scales it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn node_usage_and_cost_terms<'a>(
    node: &'a asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode,
    producers: &[ProducerOutput<'a>],
    rate: (u64, f64),
    refreshed_once: bool,
    window_ms: Option<u64>,
    evaluation_grid: Option<EvaluationGrid>,
    data: &DataWorkload,
    settings: &'a CostInputs,
    free_variables: &[FreeVariable],
    free_variable_selection: Option<FreeVariableSelectionOfScan<'_>>,
) -> Result<(NodeResourceUsageAndCost<'a>, NodeCostTerms), AnalyticalCostError> {
    // How the executor runs the plan; its row layout sets what a
    // per-series state's row holds beside its state.
    let data_plane_execution = &settings.data_plane_execution;
    // A query-time computation over raw rows short of their range is not
    // offered.
    if let Some(short) = query_time_computation_short_of_source_rows(node, producers) {
        let source = producers
            .iter()
            .find(|producer| producer.output_facts.raw_rows_short_of_range.is_some())
            .and_then(|producer| producer.output_facts.sources.first().copied())
            .unwrap_or("(none)");
        return Err(AnalyticalCostError::FewerSourceRowsThanItsRange {
            source_name: source.to_string(),
            rows: short.rows,
            rows_in_range: short.rows_in_range,
        });
    }
    // Of raw rows kept at ingestion time a query-time node reads those of its
    // range: a range filter its own, a node that reads what its readers read
    // theirs (`window_ms`), also behind an offset.
    let reads_kept_rows = node.output_state.timing == ExecutionTiming::QueryTime
        && producers
            .iter()
            .any(|producer| producer.output_facts.raw_rows_retained_at_ingestion);
    let of_its_range: Vec<ProducerOutput<'a>>;
    let producers = match reads_kept_rows {
        true => {
            let read_ms = match &node.payload {
                Payload::NonASAP(NonASAPOp::TimeRange { range, .. }) => {
                    u64::try_from(range.expect_value().as_millis()).ok()
                }
                Payload::NonASAP(_) | Payload::ASAP(_) => window_ms,
            };
            of_its_range = producers
                .iter()
                .map(|producer| read_back_to(producer, read_ms))
                .collect();
            &of_its_range
        }
        false => producers,
    };
    // The formulas' CPU scaled by the deployment's calibration, 1 unset.
    let formula_scale = settings.frozen_calibration_factor.unwrap_or(1.0);
    let table = &settings.measured_operation_costs;
    let speed = settings.resource_speed;
    let unit_costs = settings.cost_model.per_node_unit_costs();
    let sketch_size =
        |params: &SketchParams| sketch_state_bytes(params, StateInputRows::UNKNOWN) as f64;
    let mut fit = CalibrationFit::default();
    // Query-time memory held while the node computes.
    let mut held_bytes = None;
    let mut maintained = None;
    let mut raw_scan = None;
    // A query-time scan's raw rows retained.
    let mut raw_retained_rows = None;
    // The raw rows a query-time scan's window holds, before its predicates
    // select any.
    let mut raw_rows_in_window: Option<u64> = None;
    // What each summary state it outputs folds, when it builds or merges
    // states (else passed on below).
    let mut built_state_input_rows: Option<StateInputRows> = None;
    // What each output row of an `Aggregate` folds (else passed on below).
    let mut built_folded_per_row: Option<StateInputRows> = None;
    // A chain's `OutputFacts::key_group_count_bound`.
    let mut built_key_group_count_bound: Option<u64> = None;
    // The time a query-time chain's input rows span (else passed on below).
    let mut built_state_data_span_ms: Option<u64> = None;
    // A scan's or a time range's raw-row shortfall, `Some` when the node
    // reads raw rows itself (else passed on below).
    let mut read_raw_rows_short_of_range: Option<Option<RawRowsShortOfRange>> = None;
    // A summary build's output while its states still receive values
    // (each state open): what a query-time build holds while it runs and
    // what an ingestion-time chain's current window holds.
    let mut open_output_bytes: Option<u64> = None;
    // The narrower states a `SummaryMergeWindows` merges per execution.
    let mut narrower_states_merged_per_execution: u64 = 0;
    // The share of its groups one window of a chain or window merge holds a
    // state for: what its memory and emitted states count; 1 for any other
    // node.
    let mut window_group_share = 1.0_f64;
    // The time its raw output rows span, when it reads or narrows raw rows
    // (else passed on below).
    let mut read_raw_rows_span_ms: Option<u64> = None;
    let ingestion = node.output_state.timing == ExecutionTiming::IngestionTime;
    // The window of a result kept at ingestion time, other than a chain
    // (whose rows are its tumbling windows) or raw rows: each of its rows
    // holds that window, not one second of arriving rows.
    let window_kept_at_ingestion_ms = window_ms.filter(|_| {
        ingestion && node.is_view() && node.payload.chain_tumbling_window_width_ms().is_none()
    });
    // The outputs a node retains: its `retention_ms` over the time between
    // two outputs, at least one. A chain's outputs are its tumbling
    // windows; any other view materialized at ingestion time has one output
    // per refresh (per window it maintains, `window_ms`; per second of
    // arriving rows without one).
    let output_interval_ms = output_interval_ms(&node.payload, window_ms);
    // A view materialized across evaluations keeps what its retention
    // covers. Without one (a reader reads it unbounded: a negative offset,
    // an `@` anchor) nothing bounds what it keeps and it cannot be
    // installed, so it is not costed; a `Scan` keeps raw rows (below).
    if node.is_view() && node.retention_ms.is_none() {
        return Err(AnalyticalCostError::MissingOrZero("retention_ms"));
    }
    let retained_output_count = node
        .retention_ms
        .map_or(1, |retention_ms| retention_ms.div_ceil(output_interval_ms))
        .max(1);
    let inputs: Vec<EdgeStatistics> = producers
        .iter()
        .map(|p| p.output_facts.statistics)
        .collect();
    // The tumbling windows its rows span: those a `TimeRange` selects from
    // a chain (through the operators that keep each row's window, which
    // pass them on: `Operator::keeps_input_window`), 1 otherwise.
    // A cover's mean windows per level ([`cover_windows_per_level`]).
    let cover_windows =
        if let Payload::NonASAP(NonASAPOp::TimeRangeCover { range, .. }) = &node.payload {
            Some(cover_windows_per_level(range, producers, evaluation_grid))
        } else {
            None
        };
    // A cover's is its mean over the evaluation times it runs at, not a
    // whole number.
    let tumbling_windows: f64 = match &node.payload {
        Payload::NonASAP(NonASAPOp::TimeRange { range, .. })
            if chain_tumbling_window_width_ms(producers).is_some() =>
        {
            selected_tumbling_windows(range.expect_value(), producers)? as f64
        }
        Payload::NonASAP(NonASAPOp::TimeRangeCover { .. }) => cover_windows
            .as_ref()
            .map_or(1.0, |per_level| per_level.iter().sum::<f64>())
            .max(1.0),
        payload if payload.keeps_input_window() => producers
            .first()
            .map_or(1.0, |producer| producer.output_facts.tumbling_windows),
        // Any other operator spans one window: `keeps_input_window`
        // answers per operator, so listing them here would decide nothing.
        Payload::NonASAP(_) | Payload::ASAP(_) => 1.0,
    };
    let sources: BTreeSet<&str> =
        if let Payload::NonASAP(NonASAPOp::Scan { source, .. }) = &node.payload {
            [source_name(source)].into()
        } else {
            producers
                .iter()
                .flat_map(|p| p.output_facts.sources.iter().copied())
                .collect()
        };
    // The series its sources declare, when they all do.
    let series = declared_series(&sources, data);
    // The rows per ms its sources receive, which its scans and time
    // ranges read, when the data declares an arrival rate.
    let rows_per_ms = source_rows_per_ms(&sources, data);
    // Raw rows materialized at ingestion time: a `Scan` across evaluations.
    // It is a time-indexed store its consumers read back in, retaining
    // `retention_ms` ($h_v$) of rows.
    let raw_rows_materialized_at_ingestion = node.keeps_raw_rows_at_ingestion();
    // The raw rows of its sources back `lookback_ms`: (by arrival rate,
    // when known, by their exact rate, not rounded to whole rows; the rows
    // they hold, when declared).
    let raw_rows_exact = |lookback_ms: Option<u64>| -> (Option<f64>, Option<u64>) {
        let by_rate = rows_per_ms
            .zip(lookback_ms)
            .map(|(rows_per_ms, lookback_ms)| rows_per_ms * lookback_ms as f64);
        let rows_held: Option<u64> = sources
            .iter()
            .map(|source| data.sources.get(*source).and_then(|facts| facts.rows_held))
            .sum();
        (by_rate, rows_held)
    };
    // [`raw_rows_exact`] with the rows by rate rounded to whole rows.
    let raw_rows = |lookback_ms: Option<u64>| -> (Option<u64>, Option<u64>) {
        let (by_rate, rows_held) = raw_rows_exact(lookback_ms);
        (by_rate.map(|rows| rows.round() as u64), rows_held)
    };
    // The raw rows of its sources back `lookback_ms` (every row held
    // without one) by their exact rate, at most the rows they hold: what a
    // store of raw rows keeps on average over time, linear in
    // `lookback_ms` (Stage 3 charges a retention at one slope per retained
    // second, `π_v`, so the plan's cost must be linear in it too).
    let raw_rows_back_exact = |lookback_ms: Option<u64>| -> Option<f64> {
        let (by_rate, rows_held) = raw_rows_exact(lookback_ms);
        match (by_rate, rows_held.map(|rows| rows as f64)) {
            (Some(by_rate), Some(rows_held)) => Some(by_rate.min(rows_held)),
            (by_rate, rows_held) => by_rate.or(rows_held),
        }
        .map(|rows| rows.max(1.0))
    };
    // [`raw_rows_back_exact`] rounded to whole rows, which a scan reads or
    // keeps.
    let raw_rows_back = |lookback_ms: Option<u64>| -> Option<u64> {
        raw_rows_back_exact(lookback_ms).map(|rows| rows.round() as u64)
    };
    // The shortfall of the raw rows held back `lookback_ms`: the rows held
    // when fewer than arrive over it, while rows keep arriving. Data at
    // rest (or of unknown arrival) is all held: what a source holds is
    // every row there is, never short.
    let rows_keep_arriving = matches!(
        data.arrival,
        DataArrival::Ingesting { .. } | DataArrival::Mixed { .. }
    );
    let short_of = |lookback_ms: Option<u64>| match raw_rows(lookback_ms) {
        (Some(by_rate), Some(held)) if rows_keep_arriving && held < by_rate => {
            Some(RawRowsShortOfRange {
                rows: held.max(1),
                rows_in_range: by_rate,
            })
        }
        _ => None,
    };
    // The fact a rate needs, named when it is missing.
    let retained_without_a_bound = |source: &str| AnalyticalCostError::MissingSourceFact {
        source_name: source.to_string(),
        missing: "its rows_held (raw data retained without a bound)",
    };
    let missing_rate = |source: &str| AnalyticalCostError::MissingSourceFact {
        source_name: source.to_string(),
        missing: "an arrival rate (the arrival's rows_per_second, or the \
                  source's series_count with sample_interval)",
    };
    let family = state_family(node, producers.first().map(|p| p.output_facts.family))?;
    let unchanged_columns = unchanged_source_columns(
        node,
        &producers
            .iter()
            .map(|p| (p.output_schema, &p.output_facts.unchanged_columns))
            .collect::<Vec<_>>(),
    );
    // What IN-lists below it leave of a column restricted in every input:
    // the most over its inputs, or, when it passes on the rows of all of
    // them, their union ([`kept_values_of_union`]).
    let input_kept_values: BTreeMap<&'a str, KeptValues> = match producers {
        [] => BTreeMap::new(),
        _ if passes_on_every_inputs_rows(&node.payload) => kept_values_of_union(
            &producers
                .iter()
                .map(|producer| UnionInput {
                    kept_values_per_column: &producer.output_facts.kept_values_per_column,
                    sources: &producer.output_facts.sources,
                    source_rows_per_ms: source_rows_per_ms(&producer.output_facts.sources, data),
                })
                .collect::<Vec<_>>(),
        ),
        [first, rest @ ..] => {
            let mut kept = first.output_facts.kept_values_per_column.clone();
            for producer in rest {
                keep_columns_restricted_in(
                    &mut kept,
                    &producer.output_facts.kept_values_per_column,
                );
            }
            kept
        }
    };
    // The share of rows a `Scan`'s predicates, a `Filter`'s or a semi- or
    // anti-join with a free variable relation keeps, and the restricted columns'
    // values it leaves (`kept_share`); `None` for any other node.
    let mut kept_by_predicate: Option<kept_share::KeptShare<'a>> = None;
    // For a `Scan`, what its predicates on the series key keep: the series
    // (and their rows) a query-time scan selects before reading. Every
    // label column is a key unless the deployment declares the source's
    // series key (`CostInputs::series_key_columns`); a predicate on another
    // column is evaluated on every row read.
    let mut selected_by_predicate: Option<kept_share::KeptShare<'a>> = None;
    let operator = OperatorKind::of(&node.payload);
    let measured_unit_cost = match &node.payload {
        Payload::NonASAP(NonASAPOp::Aggregate { measures, .. }) => {
            aggregate_lookup(table, node.output_state.timing, measures, series)
        }
        Payload::NonASAP(
            NonASAPOp::Scan { .. }
            | NonASAPOp::Values { .. }
            | NonASAPOp::FreeVariableRelation { .. }
            | NonASAPOp::Filter { .. }
            | NonASAPOp::Project { .. }
            | NonASAPOp::Join { .. }
            | NonASAPOp::SetOp { .. }
            | NonASAPOp::Concat { .. }
            | NonASAPOp::Dedup { .. }
            | NonASAPOp::Sort { .. }
            | NonASAPOp::Limit { .. }
            | NonASAPOp::BinaryOp { .. }
            | NonASAPOp::SQLWindowFunc { .. }
            | NonASAPOp::TimeRange { .. }
            | NonASAPOp::TimeShift { .. }
            | NonASAPOp::TimeRangeCover { .. }
            | NonASAPOp::PromqlVectorFromScalar(..)
            | NonASAPOp::PromqlRelabel { .. }
            | NonASAPOp::PromqlInfoEnrich { .. }
            | NonASAPOp::PromqlSeriesSample { .. }
            | NonASAPOp::PromqlSubquery { .. },
        )
        | Payload::ASAP(
            ASAPOp::SummaryAgg { .. }
            | ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. }
            | ASAPOp::MaintainPopulation { .. }
            | ASAPOp::EvaluatePopulation { .. }
            | ASAPOp::SummaryMerge { .. }
            | ASAPOp::SummaryTumblingWindowChain { .. }
            | ASAPOp::SummaryMergeWindows { .. }
            | ASAPOp::SummarySubtract { .. }
            | ASAPOp::SummaryDelete { .. }
            | ASAPOp::SummaryJoin { .. }
            | ASAPOp::Extension { .. },
        ) => lookup_at_scale(
            table,
            operator,
            node.output_state.timing,
            // A `Filter` or `Project` passes states on without touching
            // them: it is measured as one over plain rows, whatever the
            // family of the states it passes on.
            match &node.payload {
                Payload::NonASAP(NonASAPOp::Filter { .. } | NonASAPOp::Project { .. }) => {
                    StateFamily::None
                }
                Payload::NonASAP(_) | Payload::ASAP(_) => family,
            },
            sketch_size,
            series,
        ),
    };
    // The kernel's measured bytes per state, when the table has them.
    let measured_state_bytes = measured_unit_cost
        .and_then(|p| p.memory_bytes_per_state)
        .map(|bytes| bytes.round() as u64);
    let mut cost_source = NodeCostSource::Analytical;
    // The undeclared data facts its cost assumed.
    let mut assumed_data_facts = Vec::new();
    // At ingestion time, the states it emits per second at window closes,
    // and the formula's CPU operations per second for emitting them.
    let mut states_emitted_per_second = 0.0;
    let mut formula_emit_ops_per_second = 0.0;
    // A time range's or cover's windows read from a chain's store, charged
    // by the formula whether or not the node has a measured entry.
    let mut stored_windows_read = 0.0;
    let input = inputs
        .first()
        .copied()
        .unwrap_or(EdgeStatistics { rows: 1, bytes: 1 });
    let width = row_bytes(&node.output_schema);
    let edge = |rows: u64| -> Result<EdgeStatistics, AnalyticalCostError> {
        Ok(EdgeStatistics {
            rows,
            bytes: rows
                .checked_mul(width)
                .ok_or(AnalyticalCostError::Overflow)?,
        })
    };
    // The one source column a summary built here folds
    // (`ProducerOutput::unchanged_column`; `None` for computed values), and
    // what the sources declare about its values: whether every one is
    // non-negative, and their magnitude range.
    let folded_values = |update: &SummaryUpdate| {
        let column = producers
            .first()
            .and_then(|producer| producer.unchanged_column(&update.weight));
        let (non_negative, range) = column.map_or((false, None), |column| {
            let non_negative = !sources.is_empty()
                && sources
                    .iter()
                    .all(|source| declared_non_negative(data, source, column));
            let range = declared_value_magnitude_range(data, sources.iter().copied(), column);
            (non_negative, range)
        });
        (column, non_negative, range)
    };
    // The distinct values a source column passed on unchanged takes per
    // evaluation, as every source declares them
    // (`distinct_values_per_label`, summed over the sources); `None` for a
    // computed column or when one does not.
    let declared_distinct_values =
        |column: Option<&str>| declared_distinct_values(&sources, data, column?);
    // The declared series its input keeps ([`kept_series_share`]).
    let input_series_share = kept_series_share(&input_kept_values, &sources, data);
    let kept_series = |series: u64| scaled_at_least_one(series, input_series_share);
    // `groups` unrounded when they are the series its input keeps (a
    // grouping by series labels): those series at the exact share, so a
    // state's rows are the exact rows per series, as a merge of windows
    // folds them; else `groups`.
    let exact_groups = |groups: u64| -> f64 {
        series
            .map(|series| series as f64 * input_series_share)
            .filter(|exact| (exact.round() as u64).max(1) == groups)
            .unwrap_or(groups as f64)
    };
    // What the sources declare about a column's values: its distinct
    // values and, when every source declares the same one, its skew.
    let declared_values = |column: &str| -> Option<kept_share::DeclaredValues> {
        let distinct = declared_distinct_values(Some(column))?;
        let mut exponents = sources.iter().map(|source| {
            data.sources
                .get(*source)
                .and_then(|facts| facts.zipf_exponent_per_label.get(column).copied())
        });
        let first = exponents.next().flatten();
        let zipf_exponent = first.filter(|&s| exponents.all(|other| other == Some(s)));
        Some(kept_share::DeclaredValues {
            distinct,
            zipf_exponent,
        })
    };
    // How a window of a chain or window merge spreads its rows over its
    // groups: under a key column (named in its output) with a declared
    // Zipf skew the heavy values' groups take most of them; periodic series
    // are each sampled every interval; otherwise rows fall at random.
    // Whether every source samples each series at its `sample_interval`:
    // each series then emits the same rows, so a value's row share is its
    // share of the series.
    let periodic_sources = samples_each_series_periodically(&sources, data);
    let window_reach = || -> GroupReach {
        let skewed_key = node.output_schema.fields.iter().find_map(|field| {
            let declared = declared_values(field.name.as_str())?;
            Some((declared.distinct, declared.zipf_exponent?))
        });
        // Periodic series put each series in every window whatever their
        // skew; the skew decides reach only for rows at random.
        match (periodic_sources, skewed_key) {
            (true, _) => GroupReach::Periodic,
            (false, Some((values, exponent))) => GroupReach::Zipf { values, exponent },
            (false, None) => GroupReach::Uniform,
        }
    };
    // What the sources declare about the values of key columns `columns`:
    // one column's declaration (with its skew), else their distinct values
    // multiplied; `None` without a column or a positive count.
    let declared_values_of_keys = |columns: &[&str]| -> Option<kept_share::DeclaredValues> {
        match columns {
            [] => None,
            [column] => declared_values(column),
            columns => columns
                .iter()
                .try_fold(1_u64, |product, column| {
                    Some(product.saturating_mul(declared_distinct_values(Some(column))?))
                })
                .map(|distinct| kept_share::DeclaredValues {
                    distinct,
                    zipf_exponent: None,
                }),
        }
        .filter(|declared| declared.distinct > 0)
    };
    // The share of a semi- or anti-join with a free variable (of `bound_rows` rows)
    // keeps of rows of `fields`, equal on the columns `pred` equates with
    // the free variable's ([`kept_share::share_of_rows_of_bound_keys`]), from what
    // `kept` leaves of them. A key's declared values hold only for a source
    // column the rows pass on unchanged (in `unchanged`). `None` when it
    // selects no key or a key's distinct values are unknown (keeping every
    // row; the latter recorded as an assumption).
    let mut share_of_bound_keys = |holds_heaviest_values: bool,
                                   pred: &ScalarExpr<PhysicalASAPNodeId>,
                                   fields: &'a [Field],
                                   bound_rows: u64,
                                   anti: bool,
                                   unchanged: &BTreeSet<&str>,
                                   kept: &BTreeMap<&'a str, KeptValues>|
     -> Option<kept_share::KeptShare<'a>> {
        let key_columns = free_variable_key_column_names(pred, fields);
        let declared = key_columns
            .iter()
            .all(|column| unchanged.contains(column))
            .then(|| declared_values_of_keys(&key_columns))
            .flatten();
        match declared {
            Some(declared) => Some(kept_share::share_of_rows_of_bound_keys(
                &key_columns,
                bound_rows,
                declared,
                holds_heaviest_values,
                anti,
                kept,
            )),
            None => {
                if !key_columns.is_empty() {
                    assumed_data_facts.push(AssumedDataFact {
                        sources: sources.iter().map(|s| s.to_string()).collect(),
                        assumption: DataFactAssumption::FreeVariableKeyDistinctValues {
                            columns: key_columns
                                .iter()
                                .map(|column| column.to_string())
                                .collect(),
                        },
                    });
                }
                None
            }
        }
    };
    // Whether its left input's rows are already the ones its free variable selects
    // (a semi-join over a scan costed with that free variable's selection): it then
    // passes them on with no work per row.
    let mut left_selected_by_its_free_variable = false;
    // The free variable its own rows are selected by, a `Scan` given
    // `free_variable_selection`: what its consumer reads as `left_selected_by_its_free_variable`.
    let mut selected_by_free_variable: Option<FreeVariableId> = None;
    // The bound values a scan compares each row with for `free_variable_selection`.
    let mut bound_values_compared_per_row: Option<u64> = None;
    match &node.payload {
        Payload::NonASAP(NonASAPOp::Scan {
            source,
            predicates,
            schema,
        }) => {
            let conjuncts: Vec<_> = predicates.iter().map(|p| &p.0).collect();
            if !predicates.is_empty() {
                kept_by_predicate = Some(kept_share::share_of_rows_kept(
                    &conjuncts,
                    schema,
                    &unchanged_columns,
                    &BTreeMap::new(),
                    declared_values,
                ));
            }
            // A free variable's key selection pushed into it, from what its
            // predicates leave.
            let selection = free_variable_selection.and_then(|selection| {
                let free_variable = free_variables
                    .iter()
                    .find(|free_variable| &free_variable.id == selection.free_variable)?;
                Some((
                    selection,
                    free_variable,
                    free_variable_relation_rows(free_variable)?,
                ))
            });
            if let Some((selection, free_variable, bound_rows)) = selection {
                let before = kept_by_predicate
                    .as_ref()
                    .map(|kept| kept.kept_values_per_column.clone())
                    .unwrap_or_default();
                if let Some(selected) = share_of_bound_keys(
                    holds_heaviest_values(free_variable),
                    selection.pred,
                    &schema.fields,
                    bound_rows,
                    false,
                    &unchanged_columns,
                    &before,
                ) {
                    kept_by_predicate = Some(and_selected_by_free_variable(
                        kept_by_predicate.take(),
                        selected,
                    ));
                    selected_by_free_variable = Some(free_variable.id.clone());
                    bound_values_compared_per_row = Some(bound_rows);
                }
            }
            // The series it reads: those its predicates and a free variable's
            // selection keep, on the series key's columns alone when the
            // deployment names the key.
            selected_by_predicate = match settings
                .series_key_columns
                .as_ref()
                .and_then(|keys| keys.get(source_name(source)))
            {
                Some(key) => {
                    let key_columns = unchanged_columns
                        .iter()
                        .copied()
                        .filter(|column| key.contains(*column))
                        .collect();
                    let by_predicates = (!predicates.is_empty()).then(|| {
                        kept_share::share_of_rows_kept(
                            &conjuncts,
                            schema,
                            &key_columns,
                            &BTreeMap::new(),
                            declared_values,
                        )
                    });
                    // A free variable's selection selects series by its key columns that
                    // are series-key columns, alone: `(host, port)` pairs bind
                    // at most as many hosts. Whatever its distinct values, the
                    // fact is the selection's above, not assumed again here.
                    let by_free_variable =
                        selection.and_then(|(selection, free_variable, bound_rows)| {
                            let keyed: Vec<&str> =
                                free_variable_key_column_names(selection.pred, &schema.fields)
                                    .into_iter()
                                    .filter(|column| key_columns.contains(column))
                                    .collect();
                            let declared = declared_values_of_keys(&keyed)?;
                            let before = by_predicates
                                .as_ref()
                                .map(|kept| kept.kept_values_per_column.clone())
                                .unwrap_or_default();
                            Some(kept_share::share_of_rows_of_bound_keys(
                                &keyed,
                                bound_rows,
                                declared,
                                holds_heaviest_values(free_variable),
                                false,
                                &before,
                            ))
                        });
                    match by_free_variable {
                        Some(selected) => {
                            Some(and_selected_by_free_variable(by_predicates, selected))
                        }
                        None => by_predicates,
                    }
                }
                None => kept_by_predicate.clone(),
            };
        }
        Payload::NonASAP(NonASAPOp::Filter { pred, .. }) => {
            if let Some(producer) = producers.first() {
                kept_by_predicate = Some(kept_share::share_of_rows_kept(
                    &[&pred.0],
                    producer.output_schema,
                    &producer.output_facts.unchanged_columns,
                    &input_kept_values,
                    declared_values,
                ));
            }
        }
        // A semi- or anti-join with a free variable relation keeps the rows of the
        // bound keys, as `key IN (…)` would
        // ([`kept_share::share_of_rows_of_bound_keys`]); unknown distinct
        // values keep them all. Only an equality with the free variable's column
        // selects keys: `status >= $c` or `n > $theta` keeps every row.
        // Over a scan its free variable already selected, it keeps every row.
        Payload::NonASAP(NonASAPOp::Join {
            kind: kind @ (JoinKind::Semi | JoinKind::Anti),
            pred,
            ..
        }) => {
            if let [left, right] = producers {
                if let Payload::NonASAP(NonASAPOp::FreeVariableRelation { id, .. }) = right.payload
                {
                    left_selected_by_its_free_variable = *kind == JoinKind::Semi
                        && left.output_facts.selected_by_free_variable.as_ref() == Some(id);
                    if left_selected_by_its_free_variable {
                        // Its rows are the left input's, as selected.
                        kept_by_predicate = Some(kept_share::KeptShare {
                            share: 1.0,
                            value_share: 1.0,
                            kept_values_per_column: left
                                .output_facts
                                .kept_values_per_column
                                .clone(),
                            assumed_uniform_columns: Vec::new(),
                        });
                    } else {
                        kept_by_predicate = share_of_bound_keys(
                            free_variables
                                .iter()
                                .find(|free_variable| &free_variable.id == id)
                                .is_some_and(holds_heaviest_values),
                            &pred.0,
                            &left.output_schema.fields,
                            right.output_facts.statistics.rows,
                            *kind == JoinKind::Anti,
                            &left.output_facts.unchanged_columns,
                            // Its rows are the left input's: what IN-lists
                            // and free variables below left of them.
                            &left.output_facts.kept_values_per_column,
                        );
                    }
                }
            }
        }
        Payload::NonASAP(_) | Payload::ASAP(_) => {}
    }
    // Rows per value are assumed uniform where no skew is declared: one
    // warning per column a predicate narrows so.
    for column in kept_by_predicate
        .iter()
        .flat_map(|kept| kept.assumed_uniform_columns.iter())
    {
        assumed_data_facts.push(AssumedDataFact {
            sources: sources.iter().map(|source| source.to_string()).collect(),
            assumption: DataFactAssumption::UniformRowsPerValue {
                column: column.to_string(),
            },
        });
    }
    let share_kept = kept_by_predicate.as_ref().map_or(1.0, |kept| kept.share);
    // The distinct items one output row's state holds at most per
    // evaluation (`max_distinct_per_evaluation`, summed over the sources).
    let distinct_items_per_group = || -> Option<u64> {
        if sources.is_empty() {
            return None;
        }
        sources.iter().try_fold(0_u64, |total, source| {
            Some(total.saturating_add(data.sources.get(*source)?.max_distinct_per_evaluation?))
        })
    };
    // The values the column a summary built here folds takes in one state
    // (a keyed summary's item column, e.g. the `url` a top-k heap counts;
    // else its weight column): the fewer of its declared distinct values
    // and the sources' bound per output row; `None` when neither is
    // declared.
    let folded_distinct_values = |update: &SummaryUpdate| -> Option<u64> {
        let column = producers.first().and_then(|producer| {
            producer.unchanged_column(update.item.as_ref().unwrap_or(&update.weight))
        });
        [declared_distinct_values(column), distinct_items_per_group()]
            .into_iter()
            .flatten()
            .min()
    };
    // The bytes of each summary state its first input holds.
    let input_state_bytes = || {
        producers.first().map_or(0, |producer| {
            state_bytes_per_row(
                producer.output_facts.statistics,
                producer.output_schema,
                data_plane_execution,
            )
        })
    };
    // The magnitude range a summary built here over `input_rows` of
    // `column` is costed for when its values declare none
    // (`assumed_magnitude_range`), named with the sources that declare no
    // range for that column (every source when it folds computed values,
    // `column` `None`). None when the measured table gives its bytes, which
    // assume no range.
    let assumed_magnitude_range_fact = |column: Option<&str>, input_rows: StateInputRows| {
        if measured_state_bytes.is_some() {
            return None;
        }
        let assumed_range = assumed_magnitude_range(node.parameters.as_ref()?, input_rows)?;
        let undeclared = sources
            .iter()
            .copied()
            .filter(|&source| {
                column.is_none_or(|column| {
                    declared_value_magnitude_range(data, [source], column).is_none()
                })
            })
            .map(|source| source.to_string())
            .collect();
        Some(AssumedDataFact {
            sources: undeclared,
            assumption: DataFactAssumption::DDSketchValueMagnitudeRange {
                column: column.map(str::to_string),
                assumed_range,
            },
        })
    };
    // What a summary built here over `rows_per_state` input rows per state
    // (`None`: unbounded, at ingestion time) holds and costs per row: its
    // input rows, its bytes per state (the measured table's when it has
    // them), its update terms per row (with the labels it carries), and the
    // magnitude range it assumed.
    let summary_state_build = |family: &FieldDataType,
                               update: &SummaryUpdate,
                               reduction: &Reduction,
                               folded_rows_per_state: Option<f64>|
     -> Result<SummaryStateBuild, AnalyticalCostError> {
        let (column, non_negative, value_magnitude_range) = folded_values(update);
        // Over rows an `Aggregate` built, their sign is what it proved.
        let non_negative = non_negative
            || (column.is_none()
                && producers
                    .first()
                    .and_then(|producer| producer.output_facts.folded_per_row)
                    .is_some_and(|folded| folded.non_negative));
        let input_rows = StateInputRows {
            folded_rows_per_state,
            non_negative,
            value_magnitude_range,
            distinct_values: folded_distinct_values(update),
        };
        // A measured size replaces both, and the formulas (for a KLL, a
        // run of its compaction schedule) are then not evaluated.
        let (state_bytes, open_state_bytes) = match measured_state_bytes {
            Some(bytes) => (bytes, bytes),
            None => (
                summary_state_bytes(family, node.parameters.as_ref(), input_rows)?,
                open_summary_state_bytes(family, node.parameters.as_ref(), input_rows)?,
            ),
        };
        let update_terms_per_row = update_terms_per_row(
            family,
            node.parameters.as_ref(),
            input_rows.rows_per_state(),
            input_rows.distinct_values,
        )
        .plus_terms(&carried_label_terms_per_row(&node.output_schema, reduction));
        Ok(SummaryStateBuild {
            input_rows,
            state_bytes,
            open_state_bytes,
            update_terms_per_row,
            magnitude_range_fact: assumed_magnitude_range_fact(column, input_rows),
        })
    };
    let unary = |output| UnaryEdgeStatistics {
        input,
        output,
        promql: None,
    };
    // The schema the node's group and partition keys index.
    let input_schema = producers.first().map(|p| p.output_schema);
    // The rows a grouping reads per evaluation: its input at query
    // time; at ingestion time, the arriving rows of the window it
    // maintains (one second of them does not bound its groups).
    // Query time always has its input rows; an ingestion-time grouping
    // with no window below it is an error (Stage 2 builds none).
    let rows_read = || match ingestion {
        false => Ok(input.rows.max(1)),
        true => {
            let window_ms = window_ms.ok_or(AnalyticalCostError::IngestionGroupingWithoutWindow)?;
            // Its input's rate (a filter below keeps a share of the
            // sources'), else the sources'; name a source with no rate of
            // its own.
            let rows_per_ms = producers
                .first()
                .and_then(|producer| producer.output_facts.raw_rows_per_ms)
                .or(rows_per_ms);
            let rows_per_ms = rows_per_ms.ok_or_else(|| {
                let unrated = sources
                    .iter()
                    .find(|source| source_rows_per_ms(&[**source].into(), data).is_none());
                missing_rate(unrated.copied().unwrap_or("(none)"))
            })?;
            Ok(((rows_per_ms * window_ms as f64).round() as u64).max(1))
        }
    };
    // The groups `rows` rows reach under `keys`: the most they can
    // ([`group_count_bound`]: the declared values or series, at most one
    // per row). What a grouping over them, a window of a chain and a merge
    // of windows of them output, whichever builds it. Example: 600,000
    // rows over 20,000 users reach 20,000; 10,000 rows reach 10,000.
    let groups_reached_by = |keys: &GroupKeys, rows: u64| {
        group_count_bound(
            keys,
            input_schema,
            &sources,
            producers.first().map_or(&BTreeSet::new(), |producer| {
                &producer.output_facts.unchanged_columns
            }),
            data,
            rows,
            &input_kept_values,
        )
    };
    let estimated_groups = |keys: &GroupKeys| -> Result<u64, AnalyticalCostError> {
        Ok(groups_reached_by(keys, rows_read()?))
    };
    // The groups a merge of windows of states outputs: one window holds
    // `groups_per_window`, each state folding `rows_per_state` source rows,
    // `source_rows` in all, `states` states, of keys that take at most
    // `key_group_count_bound` groups ([`OutputFacts::key_group_count_bound`]);
    // `over_levels` for a cover's windows of several widths, whose counts
    // are means over them. The keys are its input schema's plain columns
    // other than the time index (a merge keeps its input's groups). A
    // window whose rows, rounded, are more than its groups holds every
    // group its keys take, so the merge outputs the same groups.
    // Otherwise (and over a cover's levels, whose wider windows may hold
    // more groups than its narrower ones) more windows reach more groups:
    // those all their rows reach ([`groups_reached_by`], as a grouping
    // over the same rows counts them), at most one per state and the
    // keys' bound. Example: 10 s windows of 10,000 rows at random over
    // 20,000 users hold 10,000 groups each; 60 of them merged reach all
    // 20,000.
    let groups_of_windows = |source_rows: f64,
                             rows_per_state: f64,
                             groups_per_window: u64,
                             states: u64,
                             (key_group_count_bound, over_levels): (Option<u64>, bool)|
     -> u64 {
        let bounded_by_its_rows =
            groups_per_window as f64 >= (rows_per_state * groups_per_window as f64).round();
        if !bounded_by_its_rows && !over_levels {
            return groups_per_window;
        }
        let keys: Vec<ColumnId> = input_schema.map_or_else(Vec::new, |schema| {
            schema
                .fields
                .iter()
                .enumerate()
                .filter(|(column, field)| field.is_plain() && schema.time_index != Some(*column))
                .map(|(column, _)| column)
                .collect()
        });
        groups_reached_by(&GroupKeys::by(keys), (source_rows.round() as u64).max(1))
            .min(key_group_count_bound.unwrap_or(u64::MAX))
            .min(states)
            .max(groups_per_window)
    };
    // The groups of `reduction` over `rows` rows. One group per series: the
    // declared series (at most the rows when `series_capped_by_rows`), else
    // the rows, each series having at least one.
    let groups_over =
        |reduction: &Reduction, rows: u64, series_capped_by_rows: bool| match reduction {
            Reduction::Reduce(keys) if keys.keys().is_empty() && !keys.is_without() => 1,
            Reduction::Reduce(keys) => groups_reached_by(keys, rows),
            Reduction::PerEntity => match series {
                Some(series) if series_capped_by_rows => kept_series(series).min(rows).max(1),
                Some(series) => kept_series(series),
                None => rows,
            },
        };
    // A grouping's groups over the rows it reads; at query time the
    // declared series at most its input rows.
    let groups = |reduction: &Reduction| Ok(groups_over(reduction, rows_read()?, !ingestion));
    // The time its input's raw rows span, when its input is raw rows.
    let input_raw_rows_span_ms = producers
        .first()
        .and_then(|producer| producer.output_facts.raw_rows_span_ms);
    // How far back its input's raw rows' window lies.
    let input_shifted_back_ms = producers
        .first()
        .map_or(0, |producer| producer.output_facts.raw_rows_shifted_back_ms);
    // Its input's raw-row shortfall against their range, when short.
    let input_short_of_range = producers
        .first()
        .and_then(|producer| producer.output_facts.raw_rows_short_of_range);
    // A range of `range_ms` checked against what its sources hold, whatever
    // its scan's other readers: its own window, ending its offset
    // (`raw_rows_shifted_back_ms`) before the newest row, needs the rows
    // arriving over the offset and the range held; those inside it are the
    // rows held less the ones after it, and at most `rows_read`. `None` when
    // every row is held (or nothing arrives). Example: 5 min held, `[5m]
    // offset 5m`: none of the 2,400 rows its range needs; 10 min held,
    // `[1h]`: 4,800 of 28,800.
    let range_short_of_rows_held = |range_ms: u64, rows_read: u64| {
        short_of(Some(input_shifted_back_ms.saturating_add(range_ms)))
            .map(|reach| {
                let rows_after_range = raw_rows(Some(input_shifted_back_ms)).0.unwrap_or(0);
                RawRowsShortOfRange {
                    rows: reach.rows.saturating_sub(rows_after_range).min(rows_read),
                    rows_in_range: reach.rows_in_range - rows_after_range.min(reach.rows_in_range),
                }
            })
            .filter(|short| short.rows < short.rows_in_range)
    };
    // The exact rate its input's raw rows arrive at, when known.
    let input_raw_rows_per_ms = producers
        .first()
        .and_then(|producer| producer.output_facts.raw_rows_per_ms);
    // Its input rows as a summary built over them counts them
    // ([`source_rows_in_window`]): each row the source rows behind it.
    let source_rows_input = SourceRowsInput {
        rows: input.rows,
        raw_rows_span_ms: input_raw_rows_span_ms,
        raw_rows_per_ms: input_raw_rows_per_ms,
        source_rows_per_row: producers
            .first()
            .and_then(|producer| producer.output_facts.folded_per_row)
            .and_then(|folded| folded.folded_rows_per_state)
            .unwrap_or(1.0),
    };
    // The times a grouping into `group_count` groups visits a group's
    // state: once per group per batch of raw rows its input arrives in
    // (`group_raw_batch_visits`).
    let visits = |group_count: u64| {
        group_raw_batch_visits(
            input.rows,
            group_count,
            input_raw_rows_span_ms,
            speed.raw_batch_width_ms,
            ingestion,
        )
    };
    // The rows a `Scan` reads in one computation (its output keeps those
    // its predicates keep); `None` for any other node.
    let mut scan_rows_read: Option<u64> = None;
    let (out, estimate, detail) = match &node.payload {
        Payload::NonASAP(operator) => match operator {
            NonASAPOp::Scan {
                source, predicates, ..
            } => {
                // At ingestion time, one second of arriving rows; at
                // query time, the arriving rows of the window read above
                // it, at most the rows the source holds (all of them
                // without a window).
                let source = source_name(source);
                // At ingestion, one second of rows; at query time, one
                // execution reads the most its consumers read (`window_ms`),
                // else what the scan retains (its `retention_ms`, $h_v$);
                // `None` reads every row held.
                let lookback = match ingestion {
                    true => Some(ONE_SECOND_MS),
                    false => window_ms.or(node.retention_ms),
                };
                // The raw rows a query-time scan, or an ingestion-time scan
                // materialized across evaluations, keeps: back to the
                // oldest row read, its `retention_ms` ($h_v$; an offset
                // window keeps more than it reads), at most those held.
                if !ingestion || raw_rows_materialized_at_ingestion {
                    raw_retained_rows = raw_rows_back(node.retention_ms);
                }
                // Raw rows materialized at ingestion keep only the rows its
                // predicates select.
                if raw_rows_materialized_at_ingestion {
                    raw_retained_rows =
                        raw_retained_rows.map(|rows| scaled_at_least_one(rows, share_kept));
                }
                let rows = match ingestion {
                    true => raw_rows(lookback).0.ok_or_else(|| missing_rate(source))?,
                    false => raw_rows_back(lookback).ok_or_else(|| {
                        AnalyticalCostError::MissingSourceFact {
                            source_name: source.to_string(),
                            missing: match lookback {
                                Some(_) => {
                                    "an arrival rate (the arrival's rows_per_second, or the \
                                     source's series_count with sample_interval) or its \
                                     rows_held"
                                }
                                None => "its rows_held (the scan has no window, so it reads every row held)",
                            },
                        }
                    })?,
                };
                // At ingestion time it sees every arriving row; at query
                // time a series store selects the series its predicates on
                // the series key name before reading their rows, so it
                // reads only those series' rows, and keeps the rows all its
                // predicates keep.
                let selected_rows = scaled_at_least_one(rows.max(1), share_kept);
                if !ingestion {
                    raw_rows_in_window = Some(rows);
                }
                let read = edge(match ingestion {
                    true => rows.max(1),
                    false => scaled_at_least_one(
                        rows.max(1),
                        selected_by_predicate.as_ref().map_or(1.0, |s| s.share),
                    ),
                })?;
                scan_rows_read = Some(read.rows);
                // Its predicates are evaluated on each row it reads.
                let estimate = estimate_operator_with_terms(
                    PhysicalOperator::Scan,
                    OperatorStatistics::Scan {
                        edges: UnaryEdgeStatistics {
                            input: read,
                            output: read,
                            promql: None,
                        },
                        source_read_bytes: read.bytes,
                    },
                )
                .map(|(estimate, terms)| {
                    charged(
                        terms.plus_terms(
                            &filter_terms_per_row(
                                predicates.iter().map(|p| &p.0),
                                bound_values_compared_per_row,
                            )
                            .times(read.rows as f64),
                        ),
                        estimate.peak_memory_bytes(),
                        estimate.scan_bytes(),
                    )
                });
                // Raw data materialized at ingestion time: its consumers
                // read the rows it retains, not one second of them.
                let out = match raw_rows_materialized_at_ingestion {
                    true => edge(raw_retained_rows.ok_or(retained_without_a_bound(source))?)?,
                    false => edge(selected_rows)?,
                };
                // The time those rows span: one second at ingestion time,
                // the retention of raw data materialized there, at query
                // time the rows read at the sources' rate (its lookback,
                // less when fewer rows are held).
                read_raw_rows_short_of_range =
                    Some(match (ingestion, raw_rows_materialized_at_ingestion) {
                        (_, true) => short_of(node.retention_ms),
                        (true, false) => None,
                        // How far back its reads reach: its retention (back
                        // to the oldest row read, an offset or a subquery's
                        // look-back included), at least one execution's read.
                        (false, false) => short_of(match (node.retention_ms, lookback) {
                            (Some(retention_ms), Some(lookback_ms)) => {
                                Some(retention_ms.max(lookback_ms))
                            }
                            (retention_ms, lookback_ms) => retention_ms.or(lookback_ms),
                        }),
                    });
                // The time the raw rows back `lookback_ms` span (every row
                // held without one): those rows at their exact rate, fewer
                // when fewer are held, over the sources' rate. Not
                // `out.rows` over the rate: rounded to whole rows, the
                // 100.01 rows of a 10,001 ms range would span 10,000 ms,
                // where raw rows kept at ingestion span their retention,
                // 10,001 ms.
                let span_of_rows_back = |lookback_ms: Option<u64>| {
                    rows_per_ms
                        .filter(|rows_per_ms| *rows_per_ms > 0.0)
                        .zip(raw_rows_back_exact(lookback_ms))
                        .map(|(rows_per_ms, rows)| (rows / rows_per_ms).round() as u64)
                };
                read_raw_rows_span_ms = match (ingestion, raw_rows_materialized_at_ingestion) {
                    // Retained without a bound, it keeps every row held: the time
                    // they span, so its rows and span stay one rate where a
                    // reader's group takes the most of both over candidates.
                    (_, true) => node.retention_ms.or(span_of_rows_back(None)),
                    (true, false) => Some(ONE_SECOND_MS),
                    (false, false) => span_of_rows_back(lookback).or(lookback),
                };
                // Its detail names the rows it scans, not those it keeps.
                (out, estimate, format!("scan {} samples", read.rows))
            }
            NonASAPOp::Aggregate {
                reduction,
                measures,
                ..
            } => {
                let group_count = groups(reduction.expect_value())?;
                let keys = grouping_key_count(reduction.expect_value());
                // One accumulator per group; a top-k outputs its ranked
                // rows, k per group, as the heavy-hitter readout of the same
                // group does ([`top_k_rows`]).
                let groups_edge = edge(group_count)?;
                let out = match measures.as_slice() {
                    [Slot::Value(AggIntent::TopK { k: Slot::Value(k) })] => {
                        edge(top_k_rows(group_count, *k as u64)?)?
                    }
                    _ => groups_edge,
                };
                let held = input.rows.div_ceil(group_count.max(1));
                // Each output row folds its group's share of the source
                // rows read; its values are proven non-negative when every
                // measure keeps its input's sign (a sum, a min, a max, an
                // average of non-negative values) or counts.
                let measure_non_negative = |measure: &AggIntent| {
                    if matches!(measure, AggIntent::Count) {
                        return true;
                    }
                    let (AggIntent::Sum { col }
                    | AggIntent::Min { col }
                    | AggIntent::Max { col }
                    | AggIntent::Avg { col }) = measure
                    else {
                        return false;
                    };
                    let column = match col {
                        None => SummaryInputExpr::Column(ColumnRef::SampleValue),
                        Some(index) => {
                            match input_schema.and_then(|schema| schema.fields.get(*index)) {
                                Some(field) => {
                                    SummaryInputExpr::Column(ColumnRef::Named(field.name.clone()))
                                }
                                None => return false,
                            }
                        }
                    };
                    producers.first().is_some_and(|producer| {
                        match producer.unchanged_column(&column) {
                            Some(column) => {
                                !sources.is_empty()
                                    && sources
                                        .iter()
                                        .all(|source| declared_non_negative(data, source, column))
                            }
                            None => producer
                                .output_facts
                                .folded_per_row
                                .is_some_and(|folded| folded.non_negative),
                        }
                    })
                };
                // A result kept at ingestion time holds its whole window:
                // each of its rows folds the window's rows, not one
                // second's.
                let source_rows = match window_kept_at_ingestion_ms {
                    Some(window_ms) => source_rows_in_window(source_rows_input, window_ms, true, 1),
                    None => source_rows_input.source_rows_read(),
                };
                built_folded_per_row = Some(StateInputRows {
                    folded_rows_per_state: Some(source_rows / exact_groups(group_count.max(1))),
                    non_negative: !measures.is_empty()
                        && measures
                            .iter()
                            .all(|measure| measure_non_negative(measure.expect_value())),
                    value_magnitude_range: None,
                    distinct_values: None,
                });
                // The values its distinct counts and frequency statistics
                // read: the most any one's columns take together, as
                // declared for source columns passed on unchanged, else
                // every row's differs; at most each group's bound on
                // distinct items, and the rows read.
                let declared_together = |cols: &[usize]| -> Option<u64> {
                    let unchanged = &producers.first()?.output_facts.unchanged_columns;
                    cols.iter().try_fold(1_u64, |product, &col| {
                        let name = input_schema?.fields.get(col)?.name.as_str();
                        let values =
                            declared_distinct_values(unchanged.contains(name).then_some(name))?;
                        Some(product.saturating_mul(values))
                    })
                };
                let distinct_values = measures
                    .iter()
                    .filter_map(|measure| {
                        if let Slot::Value(AggIntent::Cardinality { cols }) = measure {
                            Some(cols.clone())
                        } else if let Slot::Value(AggIntent::FrequencyL2 { col })
                        | Slot::Value(AggIntent::FrequencyEntropy { col }) = measure
                        {
                            Some(col.iter().copied().collect())
                        } else {
                            None
                        }
                    })
                    .map(|cols| {
                        (!cols.is_empty())
                            .then(|| declared_together(&cols))
                            .flatten()
                            .unwrap_or(input.rows)
                    })
                    .max()
                    .into_iter()
                    .chain(distinct_items_per_group().map(|per| per.saturating_mul(group_count)))
                    .chain([input.rows])
                    .min()
                    .unwrap_or(input.rows);
                let terms_per_row = hash_aggregate_terms_per_row(
                    keys,
                    measures,
                    input.rows,
                    group_count,
                    distinct_values,
                )
                .plus_terms(&carried_label_terms_per_row(
                    &node.output_schema,
                    reduction.expect_value(),
                ));
                let operations_per_row = terms_per_row.operations();
                let group_visits = visits(group_count);
                let estimate = estimate_operator_with_terms(
                    PhysicalOperator::HashAggregate {
                        grouping_key_count: keys,
                        operations_per_row: operations_per_row.ceil() as u64,
                    },
                    OperatorStatistics::HashAggregate {
                        edges: unary(groups_edge),
                        group_count,
                        key_bytes: keys.checked_mul(16).ok_or(AnalyticalCostError::Overflow)?,
                        accumulator_bytes_per_group: measures
                            .iter()
                            .try_fold(0_u64, |total, measure| {
                                let values = if keeps_every_value(measure.expect_value()) {
                                    held
                                } else {
                                    1
                                };
                                total
                                    .checked_add(
                                        values
                                            .checked_mul(8)
                                            .ok_or(AnalyticalCostError::Overflow)?,
                                    )
                                    .ok_or(AnalyticalCostError::Overflow)
                            })?
                            .max(8),
                    },
                )
                .map(|(estimate, operator_terms)| {
                    // The operator charges its rows times the per-row
                    // operations rounded up, without a constant: those
                    // per-row terms charge all but the rounding.
                    let terms = operator_terms
                        .attributing_to_constants(&terms_per_row.times(input.rows as f64))
                        .plus(CostConstant::OperationsPerGroupPerRawBatch, group_visits);
                    charged(terms, estimate.peak_memory_bytes(), estimate.scan_bytes())
                });
                (
                    out,
                    estimate,
                    format!(
                        "hash aggregate {} rows into {group_count} groups: {operations_per_row:.0} \
                         ops per row, {group_visits:.0} group visits",
                        input.rows
                    ),
                )
            }
            NonASAPOp::Sort {
                keys, partition_by, ..
            } => {
                let partitions = if partition_by.keys().is_empty() {
                    1
                } else {
                    estimated_groups(partition_by)?
                };
                let estimate = estimate_operator_with_terms(
                    PhysicalOperator::InMemoryComparisonSort {
                        ordering_key_count: keys.len() as u64,
                        partitioned: partitions > 1,
                    },
                    OperatorStatistics::InMemoryComparisonSort {
                        edges: unary(input),
                        input_partitioning: split(input, partitions),
                    },
                );
                (
                    input,
                    estimate,
                    format!("sort {} rows in {partitions} partitions", input.rows),
                )
            }
            NonASAPOp::Limit {
                n,
                offset,
                partition_by,
                ..
            } => {
                let partitions = if partition_by.keys().is_empty() {
                    1
                } else {
                    estimated_groups(partition_by)?
                };
                let limit = n.as_ref().map_or(u64::MAX, |n| {
                    (*n.expect_value() as u64).saturating_mul(partitions)
                });
                let offset = (*offset as u64).saturating_mul(partitions);
                let out = edge(input.rows.saturating_sub(offset).min(limit))?;
                let estimate = estimate_operator_with_terms(
                    PhysicalOperator::Limit { limit, offset },
                    OperatorStatistics::Limit { edges: unary(out) },
                );
                (out, estimate, format!("limit to {} rows", out.rows))
            }
            NonASAPOp::TimeShift { .. } => {
                // At query time, of raw rows the last `window_ms`.
                let out = match (
                    ingestion,
                    window_ms,
                    input_raw_rows_per_ms.or(rows_per_ms),
                    input_raw_rows_span_ms,
                ) {
                    (false, Some(read_ms), Some(rows_per_ms), Some(_)) => {
                        let read = (rows_per_ms * read_ms as f64).round() as u64;
                        read_raw_rows_span_ms = Some(read_ms);
                        let out = edge(input.rows.min(read.max(1)))?;
                        EdgeStatistics {
                            rows: out.rows,
                            bytes: out.bytes.min(input.bytes),
                        }
                    }
                    _ => input,
                };
                (
                    out,
                    estimate_operator_with_terms(
                        PhysicalOperator::TimeShift,
                        OperatorStatistics::PassThrough {
                            edges: unary(input),
                        },
                    ),
                    format!("time shift: pass {} rows, free", input.rows),
                )
            }
            NonASAPOp::TimeRangeCover { range, .. } => {
                // Each level's mean windows per evaluation, its states per
                // window each: wider levels' states are fewer and larger,
                // and their windows reach more groups. Every level holds
                // one state per group per window: its groups times the
                // windows selected, in rows; the bytes by each level's
                // states.
                let per_level = cover_windows.clone().unwrap_or_default();
                let mut bytes = 0_u64;
                let mut states = 0.0;
                for (producer, windows) in producers.iter().zip(&per_level) {
                    bytes = bytes
                        .checked_add(
                            (producer.output_facts.statistics.bytes as f64 * windows).round()
                                as u64,
                        )
                        .ok_or(AnalyticalCostError::Overflow)?;
                    states += producer.output_facts.statistics.rows as f64 * windows;
                }
                let out = EdgeStatistics {
                    rows: (states.round() as u64).max(1),
                    bytes,
                };
                // What each selected state folds on average: the range's
                // rows over the states selected.
                built_state_input_rows = producers.last().and_then(|narrowest| {
                    let mut rows = narrowest.output_facts.state_input_rows?;
                    let narrowest_width_ms = narrowest
                        .output_facts
                        .chain_tumbling_window_width_ms?
                        .max(1);
                    let range_ms = u64::try_from(range.as_millis()).unwrap_or(u64::MAX);
                    // Exact, rounded once where read (`rows_per_state`): the
                    // range's rows over the states it outputs, so a merge
                    // multiplying by its states per group sums the range's
                    // rows: over levels of the same groups, those groups
                    // times its mean windows (exact: `out.rows` rounds
                    // them; the merge multiplies by those windows); over
                    // levels whose wider windows hold more groups,
                    // `out.rows` (the merge multiplies by its rows over its
                    // groups).
                    let narrowest_groups = narrowest.output_facts.statistics.rows as f64;
                    let levels_of_one_group_count = producers.iter().all(|level| {
                        level.output_facts.statistics.rows == narrowest.output_facts.statistics.rows
                    });
                    let states = match levels_of_one_group_count {
                        true => narrowest_groups * tumbling_windows.max(1.0),
                        false => out.rows as f64,
                    };
                    rows.folded_rows_per_state = rows.folded_rows_per_state.map(|per_window| {
                        per_window
                            * narrowest_groups
                            * (range_ms as f64 / narrowest_width_ms as f64)
                            / states
                    });
                    Some(rows)
                });
                stored_windows_read = producers
                    .iter()
                    .zip(&per_level)
                    .filter(|(level, _)| level.output_facts.chain_windows_stored)
                    .map(|(_, windows)| windows)
                    .sum();
                let estimate = with_windows_read(
                    estimate_operator_with_terms(
                        PhysicalOperator::TimeRange,
                        OperatorStatistics::PassThrough {
                            edges: UnaryEdgeStatistics {
                                input: out,
                                output: out,
                                promql: None,
                            },
                        },
                    ),
                    stored_windows_read,
                );
                let windows_text = per_level
                    .iter()
                    .map(|windows| format!("{windows:.2}"))
                    .collect::<Vec<_>>()
                    .join(" + ");
                (
                    out,
                    estimate,
                    format!(
                        "time range cover {range:?}: {windows_text} tumbling windows of states \
                         per level"
                    ),
                )
            }
            NonASAPOp::TimeRange { range, .. }
                if chain_tumbling_window_width_ms(producers).is_some() =>
            {
                // Over a chain, the windows inside the range: one
                // window's states per window.
                let windows = tumbling_windows as u64;
                let out = EdgeStatistics {
                    rows: input
                        .rows
                        .checked_mul(windows)
                        .ok_or(AnalyticalCostError::Overflow)?,
                    bytes: input
                        .bytes
                        .checked_mul(windows)
                        .ok_or(AnalyticalCostError::Overflow)?,
                };
                // States a query-time chain built from raw rows
                // (`state_data_span_ms`) hold the rows its sources held: a
                // range of them is checked as a range of those rows is.
                // An ingestion-time chain saw every row.
                read_raw_rows_short_of_range = Some(
                    producers
                        .first()
                        .and_then(|producer| producer.output_facts.state_data_span_ms)
                        .and_then(|_| {
                            range_short_of_rows_held(
                                u64::try_from(range.expect_value().as_millis()).unwrap_or(u64::MAX),
                                u64::MAX,
                            )
                        }),
                );
                // It reads those windows' states from the chain's store, a
                // batch per window; a query-time chain's are one batch.
                if producers
                    .first()
                    .is_some_and(|chain| chain.output_facts.chain_windows_stored)
                {
                    stored_windows_read = windows as f64;
                }
                let estimate = with_windows_read(
                    estimate_operator_with_terms(
                        PhysicalOperator::TimeRange,
                        OperatorStatistics::PassThrough {
                            edges: UnaryEdgeStatistics {
                                input: out,
                                output: out,
                                promql: None,
                            },
                        },
                    ),
                    stored_windows_read,
                );
                (
                    out,
                    estimate,
                    format!("time range {range:?}: {windows} tumbling windows of states"),
                )
            }
            NonASAPOp::TimeRange { range, kind, .. } => {
                // A range keeps its window's samples, at the rate its
                // input's rows arrive (what predicates and free variable
                // selections below leave of its sources' rate); an instant
                // selector the latest sample of each series.
                // Unknown rate or series: no fewer than its input.
                let retained = match kind {
                    TimeRangeKind::Range => {
                        input_raw_rows_per_ms
                            .or(rows_per_ms)
                            .map_or(input.rows, |rows_per_ms| {
                                (rows_per_ms * range.expect_value().as_millis() as f64).round()
                                    as u64
                            })
                    }
                    TimeRangeKind::Instant => series.unwrap_or(input.rows),
                };
                let out = edge(input.rows.min(retained.max(1)))?;
                let out = EdgeStatistics {
                    rows: out.rows,
                    bytes: out.bytes.min(input.bytes),
                };
                // The rows it keeps span its range, at most its input's.
                let range_ms = u64::try_from(range.expect_value().as_millis()).unwrap_or(u64::MAX);
                read_raw_rows_span_ms = Some(
                    input_raw_rows_span_ms.map_or(range_ms, |input_ms| input_ms.min(range_ms)),
                );
                // Every range of raw rows is checked against what its
                // sources hold (`range_short_of_rows_held`).
                read_raw_rows_short_of_range = Some(match kind {
                    TimeRangeKind::Range => range_short_of_rows_held(
                        u64::try_from(range.expect_value().as_millis()).unwrap_or(u64::MAX),
                        out.rows,
                    ),
                    TimeRangeKind::Instant => None,
                });
                let estimate = estimate_operator_with_terms(
                    PhysicalOperator::TimeRange,
                    OperatorStatistics::PassThrough { edges: unary(out) },
                );
                (
                    out,
                    estimate,
                    format!(
                        "time range {range:?}: keep {} of {} rows",
                        out.rows, input.rows
                    ),
                )
            }
            NonASAPOp::Values { .. }
            | NonASAPOp::FreeVariableRelation { .. }
            | NonASAPOp::Filter { .. }
            | NonASAPOp::Project { .. }
            | NonASAPOp::Join { .. }
            | NonASAPOp::SetOp { .. }
            | NonASAPOp::Concat { .. }
            | NonASAPOp::Dedup { .. }
            | NonASAPOp::BinaryOp { .. }
            | NonASAPOp::SQLWindowFunc { .. }
            | NonASAPOp::PromqlVectorFromScalar(..)
            | NonASAPOp::PromqlRelabel { .. }
            | NonASAPOp::PromqlInfoEnrich { .. }
            | NonASAPOp::PromqlSeriesSample { .. }
            | NonASAPOp::PromqlSubquery { .. } => {
                // A `Filter` or `Project` outputting states passes each
                // state on as it is, its row holding only its own columns
                // beside it: a `Project` dropping a label drops its bytes.
                let out = match (operator, producers.first()) {
                    // A free variable relation returns its declared rows.
                    (NonASAPOp::FreeVariableRelation { id, .. }, _) => {
                        match free_variables
                            .iter()
                            .find(|free_variable| &free_variable.id == id)
                            .and_then(free_variable_relation_rows)
                        {
                            Some(rows) => edge(rows)?,
                            None => input,
                        }
                    }
                    (NonASAPOp::Filter { .. } | NonASAPOp::Project { .. }, Some(producer))
                        if outputs_states(&node.output_schema) =>
                    {
                        let state_bytes = state_bytes_per_row(
                            producer.output_facts.statistics,
                            producer.output_schema,
                            data_plane_execution,
                        );
                        EdgeStatistics {
                            rows: input.rows,
                            bytes: input
                                .rows
                                .checked_mul(
                                    state_bytes
                                        + state_row_bytes_beside_state(
                                            &node.output_schema,
                                            data_plane_execution,
                                        ),
                                )
                                .ok_or(AnalyticalCostError::Overflow)?,
                        }
                    }
                    _ => input,
                };
                // It reads and passes on the same rows, each as it outputs
                // it; a filter evaluates its predicate on each row it reads.
                let estimate = estimate_operator_with_terms(
                    PhysicalOperator::PassThrough,
                    OperatorStatistics::PassThrough {
                        edges: UnaryEdgeStatistics {
                            input: out,
                            output: out,
                            promql: None,
                        },
                    },
                )
                .map(|(estimate, terms)| {
                    if let NonASAPOp::Filter { pred, .. } = operator {
                        charged(
                            filter_terms_per_row([&pred.0], None).times(input.rows as f64),
                            estimate.peak_memory_bytes(),
                            estimate.scan_bytes(),
                        )
                    } else if left_selected_by_its_free_variable {
                        charged(NodeCostTerms::default(), 0, 0)
                    } else {
                        (estimate, terms)
                    }
                });
                // Over states (one per key and window) of periodic series
                // keyed beyond the restricted columns it keeps its rows'
                // share of them (each series emits the same rows, so its
                // rows' share is its series'), else its values' share of
                // them, however many rows each folds; over rows, its rows'
                // share.
                let output_share = match outputs_states(&node.output_schema) {
                    true => {
                        // States keyed by a label beyond the restricted
                        // columns (one per series of a key, as (host, user)
                        // under `host IN …`) of periodic series: as many as
                        // the series kept, its rows' share. Keyed by the
                        // restricted columns alone (one per host): its
                        // values' share.
                        let restricted = kept_by_predicate
                            .as_ref()
                            .map(|kept| &kept.kept_values_per_column);
                        let keyed_beyond_restricted = node
                            .output_schema
                            .fields
                            .iter()
                            .enumerate()
                            .filter(|&(column, field)| {
                                field.is_plain() && node.output_schema.time_index != Some(column)
                            })
                            .any(|(_, field)| {
                                restricted
                                    .is_none_or(|kept| !kept.contains_key(field.name.as_str()))
                            });
                        let value_share = match periodic_sources && keyed_beyond_restricted {
                            true => share_kept,
                            false => kept_by_predicate
                                .as_ref()
                                .map_or(1.0, |kept| kept.value_share),
                        };
                        // Each kept state folds the rows of a heavier key:
                        // the rows' share over the states' (1 without skew).
                        if share_kept != value_share {
                            built_state_input_rows = producers
                                .first()
                                .and_then(|producer| producer.output_facts.state_input_rows)
                                .map(|mut rows| {
                                    rows.folded_rows_per_state = rows
                                        .folded_rows_per_state
                                        .map(|folded| folded * share_kept / value_share);
                                    rows
                                });
                        }
                        value_share
                    }
                    false => share_kept,
                };
                if output_share < 1.0 {
                    // Its raw rows at their exact rate when they are that
                    // rate over their span (no rounding twice), else its
                    // input rows at the share.
                    let exact = input_raw_rows_per_ms
                        .zip(input_raw_rows_span_ms)
                        .map(|(rows_per_ms, span_ms)| rows_per_ms * span_ms as f64)
                        .filter(|rows| out.rows == (rows.round() as u64).max(1));
                    let rows = match exact {
                        Some(rows) if out.rows > 0 => {
                            ((rows * output_share).round() as u64).clamp(1, out.rows)
                        }
                        _ => scaled_at_least_one(out.rows, output_share),
                    };
                    let bytes = match out.rows {
                        0 => 0,
                        all => (out.bytes as f64 * rows as f64 / all as f64).round() as u64,
                    };
                    (
                        EdgeStatistics { rows, bytes },
                        estimate,
                        format!(
                            "{}: keep {rows} of {} rows",
                            if matches!(operator, NonASAPOp::Join { .. }) {
                                "join"
                            } else {
                                "filter"
                            },
                            input.rows
                        ),
                    )
                } else {
                    (out, estimate, format!("operator: pass {} rows", input.rows))
                }
            }
        },
        Payload::ASAP(ASAPOp::SummaryAgg {
            summary_type: family,
            input: update,
            reduction,
            ..
        }) => {
            let group_count = groups(reduction)?;
            // The source rows each state folds: at query time its group's
            // share of the rows read; at ingestion time of those arriving
            // over the window it maintains, or without one of every row
            // its sources hold ([`source_rows_in_window`]; unbounded,
            // `None`, when they declare none).
            let folded_rows = match (ingestion, window_ms) {
                (false, _) => Some(source_rows_input.source_rows_read()),
                (true, Some(window_ms)) => Some(source_rows_in_window(
                    source_rows_input,
                    window_ms,
                    true,
                    retained_output_count,
                )),
                (true, None) => raw_rows(None).1.map(|rows_held| {
                    rows_held as f64 * source_rows_input.share_of_one_second(rows_per_ms)
                }),
            };
            let SummaryStateBuild {
                input_rows,
                state_bytes,
                open_state_bytes,
                update_terms_per_row: update_terms,
                magnitude_range_fact,
            } = summary_state_build(
                family,
                update,
                reduction,
                folded_rows.map(|rows| rows / exact_groups(group_count.max(1))),
            )?;
            built_state_input_rows = Some(input_rows);
            open_output_bytes = Some(
                group_count
                    .checked_mul(
                        open_state_bytes
                            + state_row_bytes_beside_state(
                                &node.output_schema,
                                data_plane_execution,
                            ),
                    )
                    .ok_or(AnalyticalCostError::Overflow)?,
            );
            assumed_data_facts.extend(magnitude_range_fact);
            let update_ops = update_terms.operations();
            let out = EdgeStatistics {
                rows: group_count,
                bytes: group_count
                    .checked_mul(
                        state_bytes
                            + state_row_bytes_beside_state(
                                &node.output_schema,
                                data_plane_execution,
                            ),
                    )
                    .ok_or(AnalyticalCostError::Overflow)?,
            };
            let group_visits = visits(group_count);
            // Each group's state allocated and zeroed (a counter-matrix
            // sketch's counters), before its first row.
            let allocation_terms = state_allocation_terms(node.parameters.as_ref());
            let allocation_ops = allocation_terms.operations();
            let allocation_detail = if allocation_ops > 0.0 {
                format!(
                    ", {} ops to allocate each state",
                    operations_text(allocation_ops)
                )
            } else {
                String::new()
            };
            let terms = update_terms
                .times(input.rows as f64)
                .plus(CostConstant::OperationsPerGroupPerRawBatch, group_visits)
                .plus_terms(&allocation_terms.times(group_count as f64));
            (
                out,
                Ok(charged(terms, out.bytes, 0)),
                format!(
                    "build {} into {group_count} states: {} rows x {} ops, \
                     {group_visits:.0} group visits{allocation_detail}",
                    summary_type_name(family),
                    input.rows,
                    operations_text(update_ops)
                ),
            )
        }
        Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            summary_type: family,
            input: update,
            reduction,
            tumbling_window_width_ms,
            ..
        }) => {
            // One window's states: each input row updates the window its
            // time falls in ([`source_rows_in_window`], the same rows
            // whether the chain is built at ingestion or at query time),
            // so its groups are bounded by one window's rows at either
            // timing (at query time not by every row it reads); the share
            // of them a window's rows reach (`window_group_share`) is what
            // it emits.
            let rows_per_tumbling_window = source_rows_in_window(
                source_rows_input,
                *tumbling_window_width_ms,
                ingestion,
                retained_output_count,
            );
            // At most one group per input row of a window (each the
            // source rows an `Aggregate` below folded); the declared series
            // at either timing.
            let window_input_rows =
                ((rows_per_tumbling_window / source_rows_input.source_rows_per_row).round() as u64)
                    .max(1);
            let group_count = groups_over(reduction, window_input_rows, false);
            // The most groups its keys take whatever its rows, which a merge
            // of its windows reaches at most.
            built_key_group_count_bound =
                Some(groups_over(reduction, u64::MAX, false)).filter(|&groups| groups < u64::MAX);
            // At query time its windows hold rows only over the time its
            // input spans.
            built_state_data_span_ms = (!ingestion).then_some(input_raw_rows_span_ms).flatten();
            let SummaryStateBuild {
                input_rows,
                state_bytes,
                open_state_bytes,
                update_terms_per_row: update_terms,
                magnitude_range_fact,
            } = summary_state_build(
                family,
                update,
                reduction,
                Some(rows_per_tumbling_window / exact_groups(group_count.max(1))),
            )?;
            built_state_input_rows = Some(input_rows);
            let reach = window_reach();
            window_group_share = groups_reached_share(rows_per_tumbling_window, group_count, reach);
            let window_groups = group_count as f64 * window_group_share;
            open_output_bytes = Some(
                group_count
                    .checked_mul(
                        open_state_bytes
                            + state_row_bytes_beside_state(
                                &node.output_schema,
                                data_plane_execution,
                            ),
                    )
                    .ok_or(AnalyticalCostError::Overflow)?,
            );
            assumed_data_facts.extend(magnitude_range_fact);
            let update_ops = update_terms.operations();
            // The states it completes in one execution, each allocated
            // when its window opens: at ingestion time one second's share
            // of each group's window (a 10 s window: a tenth of a state per
            // group); at query time every retained window's.
            // Each window emits a state for each group its rows reach.
            let emitted_states = match ingestion {
                true => window_groups * ONE_SECOND_MS as f64 / *tumbling_window_width_ms as f64,
                false => window_groups * retained_output_count as f64,
            };
            // At query time each row of the scan's lookback is kept in its
            // window's range, the work a `TimeRange` over the same rows does
            // (11 per row); at ingestion time each arriving row is routed to
            // its window's state (14 per row).
            let range_constant = match ingestion {
                true => CostConstant::ChainOperationsPerArrivingRow,
                false => CostConstant::TimeRangeOperationsPerRow,
            };
            if ingestion {
                states_emitted_per_second = emitted_states;
                formula_emit_ops_per_second = chain_emit_terms_per_state(family)
                    .plus_terms(&state_allocation_terms(node.parameters.as_ref()))
                    .times(emitted_states)
                    .operations();
            }
            // Each group's state found once per raw batch.
            let group_visits = visits(group_count);
            // Its readers read every group's state per window: the measured
            // merge prices were fitted on those state counts.
            let out = EdgeStatistics {
                rows: group_count,
                bytes: group_count
                    .checked_mul(
                        state_bytes
                            + state_row_bytes_beside_state(
                                &node.output_schema,
                                data_plane_execution,
                            ),
                    )
                    .ok_or(AnalyticalCostError::Overflow)?,
            };
            (
                out,
                Ok(charged(
                    update_terms
                        .times(input.rows as f64)
                        .plus(range_constant, input.rows as f64)
                        .plus(CostConstant::OperationsPerGroupPerRawBatch, group_visits)
                        .plus_terms(
                            &chain_emit_terms_per_state(family)
                                .plus_terms(&state_allocation_terms(node.parameters.as_ref()))
                                .times(emitted_states),
                        ),
                    out.bytes,
                    0,
                )),
                format!(
                    "build {} in tumbling windows of {tumbling_window_width_ms} ms for \
                     {group_count} groups: {} rows x {} ops, {group_visits:.0} \
                     group visits, {emitted_states:.1} states emitted",
                    summary_type_name(family),
                    input.rows,
                    operations_text(update_ops)
                ),
            )
        }
        Payload::ASAP(ASAPOp::SummaryMergeWindows {
            tumbling_window_width_ms,
            ..
        }) => {
            // Each wider window, when it ends, merges the narrower windows
            // inside it, per group: at ingestion time one second's share,
            // `group_count · 1000 / narrower width` merges and
            // `group_count · 1000 / width` states emitted per second.
            let narrower = producers
                .first()
                .ok_or(AnalyticalCostError::UnsupportedCandidate)?;
            let narrower_width_ms = narrower
                .output_facts
                .chain_tumbling_window_width_ms
                .ok_or(AnalyticalCostError::UnsupportedCandidate)?
                .max(1);
            let width_ms = (*tumbling_window_width_ms).max(1);
            let windows_per_window = (width_ms / narrower_width_ms).max(1);
            // The narrower windows' groups, each a state per window.
            let narrower_groups = narrower.output_facts.statistics.rows.max(1);
            // Stage 2 offers it at ingestion time only.
            if !ingestion {
                return Err(AnalyticalCostError::UnsupportedCandidate);
            }
            // The source rows of one narrower window.
            let narrower_rows = narrower
                .output_facts
                .state_input_rows
                .and_then(|rows| rows.folded_rows_per_state)
                .map(|per_state| per_state * narrower_groups as f64);
            // Every group: those the rows of its `windows_per_window`
            // narrower windows reach ([`groups_of_windows`]).
            let group_count = narrower_rows.map_or(narrower_groups, |rows| {
                groups_of_windows(
                    rows * windows_per_window as f64,
                    rows / narrower_groups as f64,
                    narrower_groups,
                    narrower_groups.saturating_mul(windows_per_window),
                    (narrower.output_facts.key_group_count_bound, false),
                )
            });
            // A narrower window reaches the groups its rows reach, a wider
            // one those of its `windows_per_window` narrower windows' rows.
            let reach = window_reach();
            let narrower_share = narrower_rows.map_or(1.0, |rows| {
                groups_reached_share(rows, narrower_groups, reach)
            });
            let narrower_window_groups = narrower_groups as f64 * narrower_share;
            window_group_share = narrower_rows
                .map_or(1.0, |rows| {
                    groups_reached_share(rows * windows_per_window as f64, group_count, reach)
                })
                .max(narrower_window_groups / group_count as f64);
            let merged = narrower_window_groups * ONE_SECOND_MS as f64 / narrower_width_ms as f64;
            let emitted =
                group_count as f64 * window_group_share * ONE_SECOND_MS as f64 / width_ms as f64;
            narrower_states_merged_per_execution = merged.round() as u64;
            // Each wider window emits its groups' states when it closes, as a
            // chain does: a measured `ns_per_state_emitted` counts for them.
            states_emitted_per_second = emitted;
            // Each wider state folds its narrower windows' rows over the
            // groups they reach together.
            let merged_input_rows = narrower.output_facts.state_input_rows.map(|mut rows| {
                rows.folded_rows_per_state = rows.folded_rows_per_state.map(|per_window| {
                    per_window
                        * (width_ms as f64 / narrower_width_ms as f64)
                        * narrower_groups as f64
                        / group_count as f64
                });
                rows
            });
            built_state_input_rows = merged_input_rows;
            let input_state_bytes = state_bytes_per_row(
                narrower.output_facts.statistics,
                narrower.output_schema,
                data_plane_execution,
            );
            let merged_state_bytes = match (family, merged_input_rows) {
                (StateFamily::Sketch(params), Some(rows)) => sketch_state_bytes(params, rows),
                _ => input_state_bytes,
            };
            let terms = merge_terms_per_state(
                family,
                input_state_bytes,
                merged_state_bytes,
                narrower.output_facts.state_input_rows,
                narrower_groups
                    .saturating_mul(windows_per_window)
                    .div_ceil(group_count),
            )
            .times(merged)
            .plus_terms(
                &node
                    .output_schema
                    .summary_state_type()
                    .map_or_else(NodeCostTerms::default, chain_emit_terms_per_state)
                    .times(emitted),
            );
            let out = EdgeStatistics {
                rows: group_count,
                bytes: group_count
                    .checked_mul(
                        merged_state_bytes
                            + state_row_bytes_beside_state(
                                &node.output_schema,
                                data_plane_execution,
                            ),
                    )
                    .ok_or(AnalyticalCostError::Overflow)?,
            };
            (
                out,
                Ok(charged(terms, out.bytes, 0)),
                format!(
                    "merge tumbling windows of {narrower_width_ms} ms into {width_ms} ms for \
                     {group_count} groups: {merged:.1} states merged, {emitted:.1} states emitted"
                ),
            )
        }
        Payload::ASAP(ASAPOp::SummaryMerge { group_by, .. }) => {
            // Each input state read is merged into its group's (by the
            // states' family, `merge_ops` below); one state per group
            // out: an input's groups are its states of one window (all
            // its states unless it selects a chain's windows). A
            // rollup's groups are those of its keys, at most its input
            // groups.
            // An input's groups per window: a cover's windows are a mean,
            // its rows over that mean, rounded (its rows are the groups
            // times the mean, rounded).
            let groups_per_window = |producer: &ProducerOutput<'_>| {
                let windows = producer.output_facts.tumbling_windows.max(1.0);
                match windows.fract() == 0.0 {
                    true => producer
                        .output_facts
                        .statistics
                        .rows
                        .div_ceil(windows as u64),
                    false => {
                        (producer.output_facts.statistics.rows as f64 / windows).round() as u64
                    }
                }
            };
            // Over several windows, the groups all their rows reach
            // ([`groups_of_windows`]).
            let mut group_count = 0;
            for producer in producers {
                let per_window = groups_per_window(producer);
                let rows = producer.output_facts.statistics.rows;
                let rows_per_state = producer
                    .output_facts
                    .state_input_rows
                    .and_then(|input_rows| input_rows.folded_rows_per_state);
                let windows = producer.output_facts.tumbling_windows;
                group_count = group_count.max(match rows_per_state {
                    Some(rows_per_state) if windows > 1.0 => groups_of_windows(
                        rows_per_state * rows as f64,
                        rows_per_state,
                        per_window,
                        rows,
                        (
                            producer.output_facts.key_group_count_bound,
                            matches!(
                                producer.payload,
                                Payload::NonASAP(NonASAPOp::TimeRangeCover { .. })
                            ),
                        ),
                    ),
                    _ => per_window,
                });
            }
            let states = merged_states(producers)?;
            if let Some(keys) = group_by {
                group_count = group_count.min(groups(&Reduction::by(keys.clone()))?);
            }
            // The merged state: each group's input states folded into one,
            // sized for the rows they fold together when every input says
            // what its states fold (a KLL grows towards its `k`), else as
            // the largest input state. That fallback under-charges a KLL
            // merge, whose state grows past any one input's; it applies
            // when an input passes on no `state_input_rows`, e.g. states
            // read through an operator that does not keep each row's
            // window.
            let input_state_bytes = |producer: &ProducerOutput<'_>| {
                state_bytes_per_row(
                    producer.output_facts.statistics,
                    producer.output_schema,
                    data_plane_execution,
                )
            };
            // Each input's states per group, every one folding its rows.
            // A merge that keeps its input windows' groups (no `group_by`,
            // or all of their keys, as above a key filter over a chain's
            // windows) and whose every window holds every group merges one
            // state per window into each: its input's windows, exact (its
            // rows round them, and a filter rounds the states it keeps).
            // Otherwise (windows that each hold some of the groups) its
            // states over its groups.
            let merged_input_rows = StateInputRows::merged(producers.iter().map(|producer| {
                let rows = producer.output_facts.statistics.rows as f64;
                let windows = producer.output_facts.tumbling_windows;
                let keeps_window_groups = group_by
                    .as_ref()
                    .is_none_or(|keys| keys_are_input_keys(keys, producer.output_schema));
                let one_window_holds_every_group = groups_per_window(producer) >= group_count;
                let states_per_group = match keeps_window_groups && one_window_holds_every_group {
                    true => windows.max(1.0),
                    false => rows / group_count.max(1) as f64,
                };
                producer
                    .output_facts
                    .state_input_rows
                    .map(|input_rows| (input_rows, states_per_group))
            }));
            built_state_input_rows = merged_input_rows;
            // A merge target receives its inputs' states: priced open.
            let merged_state_bytes = match (family, merged_input_rows) {
                (StateFamily::Sketch(params), Some(rows)) => open_sketch_state_bytes(params, rows),
                _ => producers.iter().map(input_state_bytes).max().unwrap_or(0),
            };
            // Each input state's merge, by the states' family and bytes,
            // and each output group's state and row. A merge that keeps
            // its input's groups (no `group_by`, or the input's own keys)
            // and reads one state per group passes each state through
            // unmerged. A rollup merges even when its estimate ties its
            // input's: states by (region, service) rolled up by `service`
            // merge several per service.
            let keeps_input_groups = group_by.as_ref().is_none_or(|keys| {
                producers
                    .iter()
                    .all(|producer| keys_are_input_keys(keys, producer.output_schema))
            });
            let merge_terms = match keeps_input_groups && states <= group_count {
                true => pass_through_merge_terms(group_count),
                false => producers
                    .iter()
                    .fold(NodeCostTerms::default(), |terms, producer| {
                        terms.plus_terms(
                            &merge_terms_per_state(
                                family,
                                input_state_bytes(producer),
                                merged_state_bytes,
                                producer.output_facts.state_input_rows,
                                states.div_ceil(group_count.max(1)),
                            )
                            .times(producer.output_facts.statistics.rows as f64),
                        )
                    })
                    .plus_terms(&merge_output_terms(family, group_count)),
            };
            let out = EdgeStatistics {
                rows: group_count,
                bytes: (merged_state_bytes
                    + state_row_bytes_beside_state(&node.output_schema, data_plane_execution))
                .checked_mul(group_count)
                .ok_or(AnalyticalCostError::Overflow)?,
            };
            (
                out,
                Ok(charged(merge_terms, out.bytes, 0)),
                format!("merge {states} states into {group_count}"),
            )
        }
        // A per-binding readout reads one estimate per binding row (its
        // second input) from the state that row selects (its first).
        Payload::ASAP(ASAPOp::SummaryJoin { .. }) => {
            let bindings = producers
                .get(1)
                .map_or(1, |outer| outer.output_facts.statistics.rows);
            (
                edge(bindings)?,
                Ok(charged(
                    estimate_terms_per_group(
                        family,
                        input_state_bytes(),
                        state_last_written_by(producers),
                    )
                    .times(bindings as f64),
                    0,
                    0,
                )),
                format!("read {bindings} bindings from {} states", input.rows),
            )
        }
        Payload::ASAP(ASAPOp::SummaryEstimate { query, .. }) => {
            let written_by = state_last_written_by(producers);
            let per_group = match query {
                SketchStatistic::TopK { k } => *k as u64,
                SketchStatistic::FrequencyL2
                | SketchStatistic::FrequencyEntropy
                | SketchStatistic::Quantile { .. }
                | SketchStatistic::PointCount { .. }
                | SketchStatistic::Cardinality
                | SketchStatistic::Rank { .. }
                | SketchStatistic::GSum
                | SketchStatistic::Membership { .. }
                | SketchStatistic::PartialKeySum { .. }
                | SketchStatistic::Sample => 1,
            };
            // One state per group: a top-k readout outputs `top_k_rows`.
            let out = edge(top_k_rows(input.rows, per_group)?)?;
            (
                out,
                Ok(charged(
                    estimate_terms_per_group(family, input_state_bytes(), written_by)
                        .times(input.rows as f64),
                    0,
                    0,
                )),
                format!("estimate {} groups x {per_group}", input.rows),
            )
        }
        Payload::ASAP(ASAPOp::FinalizeExactAccumulator { .. }) => (
            edge(input.rows)?,
            // An exact accumulator's read is its output row alone.
            Ok(charged(
                NodeCostTerms::of(CostConstant::OutputRowOperationsPerGroup, input.rows as f64),
                0,
                0,
            )),
            format!("finalize {} accumulators", input.rows),
        ),
        Payload::ASAP(
            ASAPOp::MaintainPopulation { .. }
            | ASAPOp::EvaluatePopulation { .. }
            | ASAPOp::SummarySubtract { .. }
            | ASAPOp::SummaryDelete { .. }
            | ASAPOp::Extension { .. },
        ) => (
            edge(input.rows)?,
            Ok(charged(
                NodeCostTerms::without_constant(input.rows as f64),
                0,
                0,
            )),
            format!("{} rows", input.rows),
        ),
    };
    let (estimate, terms) = estimate?;
    let (multiplier, per_second) = rate;
    // The formula's ms of emitting states at window closes, per execution,
    // scaled by the calibration: charged whether the node is priced from
    // the formulas or from a measured entry (whose `ns_per_state_emitted`
    // adds to it).
    let formula_emit_ms_per_execution =
        formula_emit_ops_per_second * speed.ms_per_cpu_op * formula_scale;
    let formula_windows_read_ms = stored_windows_read
        * CostConstant::TimeRangeOperationsPerWindow.operations_per_unit()
        * speed.ms_per_cpu_op
        * formula_scale;
    let formula_ms = estimate.cpu_ops() * speed.ms_per_cpu_op
        + estimate.scan_bytes() as f64 * speed.ms_per_scanned_byte;
    // What the prices of keeping and of reading raw rows are measured with.
    let reading_kept_rows_is_measured = repeated_read_at_scale(table, series).is_some();
    // What one computation processes, the unit its entry is costed per
    // ([`OperatorKind`]): the samples a scan reads, the states a merge
    // reads, otherwise the rows of its (first) input. (At ingestion time
    // a scan's entry counts the rows it passes on.)
    let units = match &node.payload {
        // The rows it reads: at ingestion time every arriving row, whatever
        // its predicates pass on. Raw rows it keeps there are the arriving
        // ones, once each, where reading them has its price; without it,
        // every kept row each second.
        Payload::NonASAP(NonASAPOp::Scan { .. })
            if raw_rows_materialized_at_ingestion && !reading_kept_rows_is_measured =>
        {
            out.rows
        }
        Payload::NonASAP(NonASAPOp::Scan { .. }) => scan_rows_read.unwrap_or(out.rows),
        Payload::ASAP(ASAPOp::SummaryMerge { .. }) => merged_states(producers)?,
        // The narrower states it merges in one execution (one second at
        // ingestion time).
        Payload::ASAP(ASAPOp::SummaryMergeWindows { .. }) => narrower_states_merged_per_execution,
        Payload::NonASAP(
            NonASAPOp::Values { .. }
            | NonASAPOp::FreeVariableRelation { .. }
            | NonASAPOp::Filter { .. }
            | NonASAPOp::Project { .. }
            | NonASAPOp::Aggregate { .. }
            | NonASAPOp::Join { .. }
            | NonASAPOp::SetOp { .. }
            | NonASAPOp::Concat { .. }
            | NonASAPOp::Dedup { .. }
            | NonASAPOp::Sort { .. }
            | NonASAPOp::Limit { .. }
            | NonASAPOp::BinaryOp { .. }
            | NonASAPOp::SQLWindowFunc { .. }
            | NonASAPOp::TimeRange { .. }
            | NonASAPOp::TimeShift { .. }
            | NonASAPOp::TimeRangeCover { .. }
            | NonASAPOp::PromqlVectorFromScalar(..)
            | NonASAPOp::PromqlRelabel { .. }
            | NonASAPOp::PromqlInfoEnrich { .. }
            | NonASAPOp::PromqlSeriesSample { .. }
            | NonASAPOp::PromqlSubquery { .. },
        )
        | Payload::ASAP(
            ASAPOp::SummaryAgg { .. }
            | ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. }
            | ASAPOp::MaintainPopulation { .. }
            | ASAPOp::EvaluatePopulation { .. }
            | ASAPOp::SummaryTumblingWindowChain { .. }
            | ASAPOp::SummarySubtract { .. }
            | ASAPOp::SummaryDelete { .. }
            | ASAPOp::Extension { .. },
        ) => input.rows,
        // One readout per binding row.
        Payload::ASAP(ASAPOp::SummaryJoin { .. }) => out.rows,
    };
    // A semi-join over the rows its free variable already selected does no work.
    let units = match left_selected_by_its_free_variable {
        true => 0,
        false => units,
    };
    // The series a scan visits in one computation: each series its sources
    // declare, at query time only those its predicates on the series key
    // select (a key column kept to k of its N values keeps k/N of the
    // series), at most one per row read; none for any other node. Under a
    // declared series key the store holds one series per distinct key
    // value, at most the declared series.
    let series_held = |source: &str| {
        let key = settings
            .series_key_columns
            .as_ref()
            .and_then(|keys| keys.get(source));
        match key.and_then(|key| {
            let key: Vec<&str> = key.iter().map(String::as_str).collect();
            data.sources
                .get(source)?
                .declared_distinct_combinations(&key)
        }) {
            Some(key_values) => Some(series.map_or(key_values, |s| s.min(key_values))),
            None => series,
        }
    };
    // The share of the series it holds that a scan's predicates select.
    let share_of_series_selected = || -> f64 {
        selected_by_predicate.as_ref().map_or(1.0, |kept| {
            kept_series_share(&kept.kept_values_per_column, &sources, data)
        })
    };
    let series_visited = match &node.payload {
        Payload::NonASAP(NonASAPOp::Scan { source, .. }) => {
            let series = series_held(source_name(source));
            let selected_share = share_of_series_selected();
            series.filter(|_| !ingestion).map_or(0, |series| {
                scaled_at_least_one(series, selected_share).min(scan_rows_read.unwrap_or(out.rows))
            })
        }
        Payload::NonASAP(_) | Payload::ASAP(_) => 0,
    };
    // A read of raw rows without predicates, where the table prices it as a
    // repeated one: by a query-time scan, or of kept rows by the node that reads
    // them.
    let raw_read_schema = match &node.payload {
        Payload::NonASAP(NonASAPOp::Scan { predicates, .. })
            if !ingestion && predicates.is_empty() =>
        {
            Some(&node.output_schema)
        }
        Payload::NonASAP(_) | Payload::ASAP(_) if reads_kept_rows => {
            producers.first().map(|producer| producer.output_schema)
        }
        Payload::NonASAP(_) | Payload::ASAP(_) => None,
    };
    // The series rows are spread evenly over: those held, or by the declared
    // number of distinct ones in a window.
    let series_used = |source: &str| -> Option<f64> {
        let declared = data.sources.get(source)?.distinct_series_in_window;
        let held = series_held(source).map(|series| series as f64);
        declared
            .zip(rows_per_ms)
            .and_then(|(declared, rows_per_ms)| raw_read::evenly_used_series(declared, rows_per_ms))
            .or(held)
    };
    let filtered_scan = match &node.payload {
        Payload::NonASAP(NonASAPOp::Scan { source, .. })
            if !ingestion && raw_read_schema.is_none() =>
        {
            filtered_read(table).map(|price| {
                let series = series_used(source_name(source));
                // It goes through every row of its window: those it reads are
                // of the series its predicates select.
                let rows_in_window = raw_rows_in_window.unwrap_or(out.rows) as f64;
                let scan = raw_read::FilteredScan {
                    rows: rows_in_window,
                    rows_kept: out.rows as f64,
                    rows_per_ms,
                    series,
                    series_kept: series.map(|series| series * share_of_series_selected()),
                };
                raw_read::ScanReadCost::Filtered {
                    work: scan.work(&price),
                }
            })
        }
        Payload::NonASAP(_) | Payload::ASAP(_) => None,
    };
    let raw_read = raw_read_schema.and_then(|schema| {
        let series = sources.first().and_then(|source| series_held(source));
        let price = repeated_read_at_scale(table, series)?;
        let read = raw_read::RawRead {
            rows: scan_rows_read.unwrap_or(input.rows),
            // Rows kept behind a filter arrive at its share of the rate.
            rows_per_ms: input_raw_rows_per_ms.or(rows_per_ms),
            per_second,
            series: sources.first().and_then(|source| series_used(source)),
            label_columns: raw_read::label_columns(schema),
        };
        read.work(&price)
            .map(|work| raw_read::ScanReadCost::Repeated { cost: price, work })
    });
    let raw_read = raw_read.or(filtered_scan);
    // A scan is the read. Any other node reads kept rows and does its own work.
    let is_scan = matches!(node.payload, Payload::NonASAP(NonASAPOp::Scan { .. }));
    let (scan_read, read_of_kept_rows) = match is_scan {
        true => (raw_read, None),
        false => (None, raw_read),
    };
    // A scan's entry is its read's; it costs nothing else.
    let measured_unit_cost = match scan_read {
        Some(read) => read.unit_cost(),
        None => measured_unit_cost,
    };
    let mut detail = detail;
    // A node with an entry takes its measured time, scanning included;
    // any other node its formulas' CPU operations times the calibration
    // factor, its scanned bytes unscaled (scaling only the CPU keeps it
    // non-negative whatever the factor).
    let estimate = match (scan_read, measured_unit_cost) {
        (Some(read), _) => {
            cost_source = NodeCostSource::Measured;
            let measured_ms = read.work().cpu_ms;
            fit.record(measured_ms * per_second, formula_ms * per_second);
            detail += &format!("; measured read of raw rows, {measured_ms:.3} ms");
            ResourceEstimate::new(
                measured_ms / speed.ms_per_cpu_op,
                estimate.peak_memory_bytes(),
                0,
            )
        }
        (None, Some(unit)) => {
            cost_source = NodeCostSource::Measured;
            // At ingestion time, the states emitted at window closes too:
            // the formula's emit term, plus the measured cost per state.
            // The windows read from a chain's store keep the formula's
            // charge: an entry is measured per state.
            let measured_ms = (units as f64 * unit.ns_per_unit
                + series_visited as f64 * unit.ns_per_series
                + unit.ns_per_invocation
                + states_emitted_per_second * unit.ns_per_state_emitted)
                * 1e-6
                + formula_emit_ms_per_execution
                + formula_windows_read_ms;
            fit.record(measured_ms * per_second, formula_ms * per_second);
            detail += &format!(
                "; measured {units} x {:.3} ns + {:.3} ns",
                unit.ns_per_unit, unit.ns_per_invocation
            );
            if unit.ns_per_series > 0.0 {
                detail += &format!(" + {series_visited} series x {:.3} ns", unit.ns_per_series);
            }
            if stored_windows_read > 0.0 {
                detail += &format!(" + {stored_windows_read:.2} windows read (formula)");
            }
            ResourceEstimate::new(
                measured_ms / speed.ms_per_cpu_op,
                estimate.peak_memory_bytes(),
                0,
            )
        }
        (None, None) if formula_scale != 1.0 => {
            detail += &format!("; formula x {formula_scale:.3} (calibration)");
            ResourceEstimate::new(
                estimate.cpu_ops() * formula_scale,
                estimate.peak_memory_bytes(),
                estimate.scan_bytes(),
            )
        }
        (None, None) => estimate,
    };
    let own_ms = match scan_read {
        Some(_) => 0.0,
        None => {
            estimate.cpu_ops() * speed.ms_per_cpu_op
                + estimate.scan_bytes() as f64 * speed.ms_per_scanned_byte
        }
    };
    let estimate = match read_of_kept_rows.map(|read| read.work()) {
        Some(work) => {
            detail += &format!("; reads kept rows, {:.3} ms", work.cpu_ms);
            ResourceEstimate::new(
                estimate.cpu_ops() + work.cpu_ms / speed.ms_per_cpu_op,
                estimate.peak_memory_bytes(),
                estimate.scan_bytes(),
            )
        }
        None => estimate,
    };
    let node_ms = estimate.cpu_ops() * speed.ms_per_cpu_op
        + estimate.scan_bytes() as f64 * speed.ms_per_scanned_byte;
    let query_time_speedup = match raw_read.map(|read| read.work()) {
        Some(work) if work.wall_ms > 0.0 => {
            node_ms / (own_ms / table.query_time_speedup(operator, family) + work.wall_ms)
        }
        _ => table.query_time_speedup(operator, family),
    };
    // A node reading summary states or a chain's windows works on closed
    // windows: refresh work. One reading raw rows works per arriving row.
    let reads_closed_windows = producers.iter().any(|producer| {
        producer.output_facts.family != StateFamily::None
            || producer
                .output_facts
                .chain_tumbling_window_width_ms
                .is_some()
    });
    let phase_times = phase_times(
        reads_closed_windows || settings.data_plane_execution.ingest_work_at_refresh,
        ingestion,
        window_ms,
        node_ms,
        node_ms * per_second,
        (formula_emit_ms_per_execution
            + measured_unit_cost.map_or(0.0, |unit| {
                states_emitted_per_second * unit.ns_per_state_emitted * 1e-6
            }))
            * per_second,
        states_emitted_per_second * per_second * table.refresh_io_wait.ns_per_state_emitted * 1e-6,
    );

    // What this node keeps: memory averaged over time (byte-seconds per
    // second), its peak memory and its disk bytes, added to the
    // candidate's usage below.
    let mut average_memory_bytes = 0.0;
    let mut peak_memory_bytes = 0u64;
    let mut disk_bytes = 0u64;
    let mut detail = format!("{detail}; x {per_second:.4}/s");
    // State retained between computations: at ingestion time, the output
    // being built and the completed ones its retention covers (a view of N
    // retained outputs keeps N + 1), every second. At query time the
    // output is held only while the node computes (below). The state is
    // what the node holds: its output, or the values an exact aggregate
    // keeps per group when that is more. A computation that keeps nothing holds its
    // working memory while it runs.
    // A chain's or window merge's window holds the groups its rows reach.
    let reached = |bytes: u64| (bytes as f64 * window_group_share).round() as u64;
    let state = reached(out.bytes.max(estimate.peak_memory_bytes()));
    // The output being built, its states still open: what a query-time
    // build holds while it runs, and the newest window an ingestion-time
    // view keeps besides its sealed ones.
    let open_state = open_output_bytes.map_or(state, |open| state.max(reached(open)));
    // A view refreshed once (`IngestionRefresh::Once`): once built it
    // keeps its one output, with none being built, so its average holds
    // no open state but while its one build runs (below). That build
    // holds the open state, so its peak does (`build_peak_extra_bytes`).
    let refreshed_once = refreshed_once && ingestion;
    let building_state = if refreshed_once { 0 } else { open_state };
    let build_peak_extra_bytes = open_state - building_state;
    // One output's bytes in a stored view's files: the states its rows
    // reach at the measured file bytes per state's row, else its decoded
    // bytes (`state`). Only an output of states has them; raw rows kept at
    // ingestion do not.
    let stored_output_bytes = match measured_unit_cost.and_then(|p| p.stored_bytes_per_state) {
        Some(bytes)
            if outputs_states(&node.output_schema) && !raw_rows_materialized_at_ingestion =>
        {
            (out.rows as f64 * window_group_share * bytes).round() as u64
        }
        _ => state,
    };
    // The bytes in files of `decoded` bytes kept on disk, at an output's
    // stored-to-decoded ratio.
    let decoded_to_stored_bytes = |decoded: u64| -> u64 {
        match state {
            0 => decoded,
            _ => (decoded as f64 * stored_output_bytes as f64 / state as f64).round() as u64,
        }
    };
    let (mut materialized_bytes, medium) = match (ingestion, node.lifetime, &node.payload) {
        (_, Lifetime::None, _) => {
            // A summary build holds its states open while it runs.
            let working_memory_bytes = match open_output_bytes {
                Some(open) => estimate.peak_memory_bytes().max(reached(open)),
                None => estimate.peak_memory_bytes(),
            };
            peak_memory_bytes = working_memory_bytes.saturating_mul(multiplier);
            if !ingestion && working_memory_bytes > 0 {
                held_bytes = Some(working_memory_bytes);
            }
            (0, StorageMedium::Memory)
        }
        // A tumbling-window chain materialized across evaluations holds the
        // tumbling windows its retention covers, all but the newest between
        // evaluations and all while one runs. `state` is one window's.
        (
            false,
            Lifetime::AcrossEvaluations(medium),
            Payload::ASAP(ASAPOp::SummaryTumblingWindowChain { .. }),
        ) => {
            let between = state
                .checked_mul(retained_output_count - 1)
                .ok_or(AnalyticalCostError::Overflow)?;
            match medium {
                StorageMedium::Memory => {
                    average_memory_bytes = between as f64;
                    // The newest window is built open while one runs.
                    peak_memory_bytes = between
                        .checked_add(open_state)
                        .ok_or(AnalyticalCostError::Overflow)?;
                }
                StorageMedium::Disk => {
                    disk_bytes = stored_output_bytes
                        .checked_mul(retained_output_count - 1)
                        .ok_or(AnalyticalCostError::Overflow)?
                }
            }
            detail += &format!("; materializes {between} decoded bytes across evaluations");
            (0, medium)
        }
        (_, Lifetime::OneEvaluation(medium), _) => {
            match medium {
                StorageMedium::Memory => {
                    held_bytes = Some(open_state);
                    peak_memory_bytes = open_state;
                }
                StorageMedium::Disk => disk_bytes = stored_output_bytes,
            }
            (0, medium)
        }
        // Raw rows materialized at ingestion time: the rows it retains,
        // charged by their exact rate (`retained_raw_bytes`).
        (_, Lifetime::AcrossEvaluations(medium), _) if raw_rows_materialized_at_ingestion => {
            (edge(raw_retained_rows.unwrap_or(out.rows))?.bytes, medium)
        }
        // Any other view materialized at ingestion time, a chain included:
        // the outputs its `retention_ms` covers and the one being built. A
        // `TimeShift`'s retention includes its offset: it holds each output
        // that much longer before its readers read it.
        (true, Lifetime::AcrossEvaluations(medium), _) => (
            state
                .checked_mul(retained_output_count)
                .and_then(|sealed| sealed.checked_add(building_state))
                .ok_or(AnalyticalCostError::Overflow)?,
            medium,
        ),
        // A whole state materialized across evaluations at query time: it
        // (sealed) and the one being built (open).
        (false, Lifetime::AcrossEvaluations(medium), _) => (
            state
                .checked_add(open_state)
                .ok_or(AnalyticalCostError::Overflow)?,
            medium,
        ),
    };
    if ingestion && node.lifetime == Lifetime::AcrossEvaluations(StorageMedium::Memory) {
        maintained = Some(state);
    }
    // A view's bytes per window: one output of an ingestion-time view kept
    // across evaluations; raw rows kept at ingestion are not windows.
    let (view_bytes_per_window, view_stored_bytes_per_window) = match (ingestion, node.lifetime) {
        (true, Lifetime::AcrossEvaluations(_)) if !raw_rows_materialized_at_ingestion => {
            (state, stored_output_bytes)
        }
        _ => (0, 0),
    };
    // Under a window cache, an in-memory view's retained windows are in its
    // files, and only the one being built in memory here: the caller adds
    // the resident ones.
    let mut cached_windows = None;
    let mut disk_bytes_charged: Option<f64> = None;
    if let (true, Some(cache), Lifetime::AcrossEvaluations(StorageMedium::Memory), false) = (
        ingestion,
        settings.data_plane_execution.view_window_cache,
        node.lifetime,
        raw_rows_materialized_at_ingestion,
    ) {
        if materialized_bytes > 0 {
            // Its files: a file of `file_span_ms` is deleted whole once its
            // newest window is `retention_margin_ms` past retention, so at
            // the peak the files hold the retention, the margin and a whole
            // span of windows, half a span on average.
            let retention_ms = node.retention_ms.unwrap_or(output_interval_ms);
            let kept_ms = retention_ms
                .saturating_add(cache.retention_margin_ms)
                .saturating_add(cache.file_span_ms);
            let windows_on_disk = kept_ms
                .div_ceil(output_interval_ms)
                .max(retained_output_count);
            disk_bytes = stored_output_bytes
                .checked_mul(windows_on_disk)
                .ok_or(AnalyticalCostError::Overflow)?;
            let average_kept_ms = retention_ms as f64
                + cache.retention_margin_ms as f64
                + cache.file_span_ms as f64 / 2.0;
            disk_bytes_charged = Some(
                stored_output_bytes as f64
                    * (average_kept_ms / output_interval_ms as f64)
                        .max(retained_output_count as f64),
            );
            average_memory_bytes = building_state as f64;
            peak_memory_bytes = open_state;
            detail += &format!(
                "; keeps {windows_on_disk} windows of {stored_output_bytes} bytes on disk \
                 ({retained_output_count} retained), {building_state} bytes building in memory"
            );
            cached_windows = Some(CachedViewWindows {
                bytes_per_window: state,
                stored_bytes_per_window: stored_output_bytes,
                width_ms: output_interval_ms,
                retained: retained_output_count,
            });
            materialized_bytes = 0;
        }
    }
    // The raw rows a store retains back its `retention_ms`, in bytes, by
    // their exact rate: what its average memory and its cost charge, so both
    // are linear in the retention; its peak and disk bytes are whole rows.
    let retained_raw_bytes = |rows: Option<u64>| -> Option<f64> {
        rows.and(raw_rows_back_exact(node.retention_ms))
            .map(|rows| rows * width as f64)
    };
    // Raw rows kept in memory: for longer than asked, at the deployment's
    // bytes per row and cached label column (`caches_columns`).
    let raw_bytes_in_memory = |caches_columns: bool| -> Option<f64> {
        let label_columns = match caches_columns {
            true => raw_read::label_columns(&node.output_schema) as f64,
            false => 0.0,
        };
        let bytes_per_row = data_plane_execution
            .raw_data_bytes_per_row
            .unwrap_or(width as f64)
            + data_plane_execution.bytes_per_cached_label_column * label_columns;
        let kept_ms = node
            .retention_ms
            .map(|ms| ms.saturating_add(data_plane_execution.extra_raw_data_retention_ms));
        raw_retained_rows
            .and(raw_rows_back_exact(kept_ms))
            .map(|rows| rows * bytes_per_row)
    };
    // Raw rows kept at ingestion time: in memory as above where reading them
    // has a measured cost, else at their decoded width.
    let kept_raw_bytes = || match reading_kept_rows_is_measured {
        true => raw_bytes_in_memory(true).map(|bytes| bytes * share_kept),
        false => retained_raw_bytes(raw_retained_rows),
    };
    if materialized_bytes > 0 {
        let exact_bytes = match raw_rows_materialized_at_ingestion {
            true => kept_raw_bytes(),
            false => None,
        };
        match medium {
            StorageMedium::Memory => {
                average_memory_bytes = exact_bytes.unwrap_or(materialized_bytes as f64);
                peak_memory_bytes = match exact_bytes {
                    Some(bytes) if reading_kept_rows_is_measured => bytes.ceil() as u64,
                    _ => materialized_bytes.saturating_add(build_peak_extra_bytes),
                };
            }
            // A view refreshed once holds its open state on disk only
            // while its one build runs: in its peak bytes, not in the
            // bytes it is charged for.
            StorageMedium::Disk => {
                disk_bytes = decoded_to_stored_bytes(
                    materialized_bytes.saturating_add(build_peak_extra_bytes),
                );
                disk_bytes_charged = match build_peak_extra_bytes {
                    0 => exact_bytes,
                    _ => Some(decoded_to_stored_bytes(materialized_bytes) as f64),
                };
            }
        }
        detail += &format!(
            "; keeps {materialized_bytes} bytes{}",
            match (medium, disk_bytes) {
                (StorageMedium::Disk, stored) if stored != materialized_bytes => {
                    format!(" decoded, {stored} in files")
                }
                _ => String::new(),
            }
        );
    }
    if let Payload::NonASAP(NonASAPOp::Scan {
        source, predicates, ..
    }) = &node.payload
    {
        if !ingestion {
            // At the deployment's measured bytes per raw row, when given.
            let at_measured_row_bytes =
                |bytes: f64| match data_plane_execution.raw_data_bytes_per_row {
                    Some(bytes_per_row) if width > 0 => bytes / width as f64 * bytes_per_row,
                    Some(_) | None => bytes,
                };
            // Without a retention, the rows its window holds: the store
            // keeps them whatever its predicates select.
            let window_bytes = raw_rows_in_window.map(|rows| rows as f64 * width as f64);
            // In memory, reads without predicates also keep the columns
            // they build.
            let in_memory = data_plane_execution.raw_data_medium == StorageMedium::Memory;
            let retained = match in_memory {
                true => raw_bytes_in_memory(predicates.is_empty())
                    .or(window_bytes.map(at_measured_row_bytes)),
                false => retained_raw_bytes(raw_retained_rows)
                    .or(window_bytes)
                    .map(at_measured_row_bytes),
            };
            let retained = retained.unwrap_or(out.bytes as f64);
            raw_scan = Some((source, retained));
        }
    }
    // Query-time memory is held only while the node computes
    // (`docs/planner/design_docs/concepts/memo-groups-properties-requirements.md`,
    // section 5, "Memory held while computing"): its bytes for its work per
    // execution, at its executions per second. Query latency does not
    // enter it.
    if let Some(bytes) = held_bytes {
        average_memory_bytes += bytes as f64 * node_ms / 1_000.0 * per_second;
        detail += &format!("; holds {bytes} bytes for {node_ms:.3} ms");
    }
    // A view refreshed once holds its open state while its one build
    // runs: its work per second of rows at its executions per second (its
    // window's rows once per plan lifetime), as a query-time node holds
    // its memory while it computes.
    if build_peak_extra_bytes > 0 {
        average_memory_bytes += build_peak_extra_bytes as f64 * node_ms / 1_000.0 * per_second;
        detail += &format!("; holds {build_peak_extra_bytes} bytes while its one build runs");
    }
    // A query-time `OneEvaluation` output the data plane keeps after its
    // evaluation time (`DataPlaneExecution::kept_query_time_results`): one
    // per evaluation time of its readers' grid within the retention
    // (`docs/planner/design_docs/proposals/cost-terms-from-calibration.md`, section
    // 2). A bound on them all is the plan's
    // (`crate::plan::kept_results::held_by_bounded_cache`).
    let mut kept_result_bytes = 0.0;
    if let (Some(results), Some(grid), false, Lifetime::OneEvaluation(StorageMedium::Memory)) = (
        settings.data_plane_execution.kept_query_time_results,
        evaluation_grid,
        ingestion,
        node.lifetime,
    ) {
        kept_result_bytes = out.bytes as f64 * kept_per_grid(results.retention_ms, grid.period_ms);
        average_memory_bytes += kept_result_bytes;
        peak_memory_bytes = peak_memory_bytes.saturating_add(kept_result_bytes as u64);
        detail += &format!(
            "; keeps {kept_result_bytes:.0} bytes of results after its evaluations ({} ms)",
            results.retention_ms
        );
    }
    let building_ms = raw_read.map_or(0.0, |read| read.work().building_ms);
    let own_cpu_ops = estimate.cpu_ops() - building_ms / speed.ms_per_cpu_op;
    // One computation's CPU and scan cost times its rate, then the
    // materialized state's.
    let cost = unit_costs.map(|unit_cost| {
        (own_cpu_ops * unit_cost.cost_per_cpu_op
            + estimate.scan_bytes() as f64 * unit_cost.cost_per_scanned_byte)
            * per_second
            + unit_cost.cost_per_memory_byte_second * average_memory_bytes
            + unit_cost.cost_per_disk_byte_second * disk_bytes_charged.unwrap_or(disk_bytes as f64)
    });
    if cost.is_some_and(|cost| !cost.is_finite()) {
        return Err(AnalyticalCostError::Overflow);
    }
    let chain_tumbling_window_width_ms =
        node.payload.chain_tumbling_window_width_ms().or_else(|| {
            node.payload
                .keeps_input_window()
                .then(|| chain_tumbling_window_width_ms(producers))
                .flatten()
        });
    let chain_windows_stored = match node.payload.chain_tumbling_window_width_ms() {
        Some(_) => node.output_state.timing == ExecutionTiming::IngestionTime,
        None => {
            node.payload.keeps_input_window()
                && producers
                    .first()
                    .is_some_and(|producer| producer.output_facts.chain_windows_stored)
        }
    };
    // A chain's; its first input's for a node passing windows of states
    // on (a cover's levels share their chain's keys; a semi-join's second
    // input selects keys).
    let key_group_count_bound = built_key_group_count_bound.or_else(|| {
        let passes_windows_on = matches!(
            node.payload,
            Payload::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeRangeCover { .. })
                | Payload::ASAP(ASAPOp::SummaryMergeWindows { .. })
        ) || node.payload.keeps_input_window();
        passes_windows_on
            .then(|| producers.first()?.output_facts.key_group_count_bound)
            .flatten()
    });
    // A node that builds or merges states says what they fold; a time
    // range and an operator keeping each row's window pass on their
    // input's.
    let state_input_rows = built_state_input_rows.or_else(|| {
        let passes_states_on =
            matches!(node.payload, Payload::NonASAP(NonASAPOp::TimeRange { .. }))
                || node.payload.keeps_input_window();
        let passed = passes_states_on
            .then(|| {
                producers
                    .first()
                    .and_then(|producer| producer.output_facts.state_input_rows)
            })
            .flatten()?;
        // A range of a chain's windows reaching past the rows the chain
        // read: those windows hold none, so each selected state folds, on
        // average, the rows over the time they span. Example: 15 min of
        // rows in sixty 1 min windows: a quarter of a full window's rows.
        let width_ms = crate::node::usage::chain_tumbling_window_width_ms(producers);
        let data_span_ms = producers
            .first()
            .and_then(|producer| producer.output_facts.state_data_span_ms);
        let filled = match (&node.payload, width_ms, data_span_ms) {
            (Payload::NonASAP(NonASAPOp::TimeRange { .. }), Some(width_ms), Some(span_ms)) => {
                let covered_ms = tumbling_windows * width_ms as f64;
                (span_ms as f64 / covered_ms.max(1.0)).min(1.0)
            }
            _ => 1.0,
        };
        Some(StateInputRows {
            folded_rows_per_state: passed.folded_rows_per_state.map(|rows| rows * filled),
            ..passed
        })
    });
    // A query-time chain says the time its rows span; an operator keeping
    // each row's window passes it on (a time range has accounted for it).
    let state_data_span_ms = built_state_data_span_ms.or_else(|| {
        node.payload
            .keeps_input_window()
            .then(|| {
                producers
                    .first()
                    .and_then(|producer| producer.output_facts.state_data_span_ms)
            })
            .flatten()
    });
    // A scan and a time range over raw rows say what their rows span; an
    // operator keeping each row's window passes on its input's, and so do
    // a sort, a limit and a dedup, which output raw rows as they are (a
    // limit and a dedup drop some, as a filter does). A concat of raw rows
    // spans the longest of its inputs'.
    let passes_raw_rows_on = node.payload.keeps_input_window()
        || matches!(
            node.payload,
            Payload::NonASAP(
                NonASAPOp::Sort { .. } | NonASAPOp::Limit { .. } | NonASAPOp::Dedup { .. }
            )
        );
    let raw_rows_span_ms = read_raw_rows_span_ms.or_else(|| {
        if matches!(node.payload, Payload::NonASAP(NonASAPOp::Concat { .. })) {
            return producers
                .iter()
                .map(|producer| producer.output_facts.raw_rows_span_ms)
                .collect::<Option<Vec<_>>>()?
                .into_iter()
                .max();
        }
        passes_raw_rows_on
            .then_some(input_raw_rows_span_ms)
            .flatten()
    });
    // The restricted columns' values left: the predicate's, else its
    // inputs', for the columns it passes on unchanged.
    let mut kept_values_per_column =
        kept_by_predicate.map_or(input_kept_values, |kept| kept.kept_values_per_column);
    kept_values_per_column.retain(|column, _| unchanged_columns.contains(column));
    // A scan's rows arrive at its sources' rate; a time range and the
    // operators that keep each row's window pass on their input's; a
    // scan's or filter's predicates keep their share of it. The rate holds
    // while its rows are that rate over their span.
    let raw_rows_per_ms = if matches!(node.payload, Payload::NonASAP(NonASAPOp::Scan { .. })) {
        rows_per_ms
    } else if matches!(node.payload, Payload::NonASAP(NonASAPOp::TimeRange { .. }))
        || node.payload.keeps_input_window()
    {
        input_raw_rows_per_ms
    } else {
        None
    }
    .map(|rows_per_ms| rows_per_ms * share_kept)
    .filter(|&rows_per_ms| {
        raw_rows_span_ms.is_some_and(|span_ms| {
            out.rows == ((rows_per_ms * span_ms as f64).round() as u64).max(1)
        })
    });
    // An `Aggregate` says what its rows fold; a time range and an operator
    // keeping each row's window pass on their input's.
    // A projection computing a column (`-x`) keeps the rows' count but not
    // their sign fact: it is passed on only through columns left as they are.
    // A finalized accumulator kept at ingestion time: each row folds what
    // its state folded, the rows of its window.
    if let (Payload::ASAP(ASAPOp::FinalizeExactAccumulator { .. }), Some(_)) =
        (&node.payload, window_kept_at_ingestion_ms)
    {
        built_folded_per_row = built_folded_per_row.or_else(|| {
            producers
                .first()
                .and_then(|producer| producer.output_facts.state_input_rows)
        });
    }
    let folded_per_row = built_folded_per_row.or_else(|| {
        let input = (matches!(node.payload, Payload::NonASAP(NonASAPOp::TimeRange { .. }))
            || node.payload.keeps_input_window())
        .then(|| {
            producers
                .first()
                .and_then(|producer| producer.output_facts.folded_per_row)
        })
        .flatten()?;
        let computes_a_column =
            if let Payload::NonASAP(NonASAPOp::Project { cols, .. }) = &node.payload {
                cols.iter()
                    .any(|item| !matches!(item.expr, ScalarExpr::Column(_)))
            } else {
                false
            };
        Some(StateInputRows {
            non_negative: input.non_negative && !computes_a_column,
            ..input
        })
    });
    // A scan or a time range over raw rows says its shortfall; an operator
    // keeping each row's window passes on its input's.
    let raw_rows_short_of_range = read_raw_rows_short_of_range.unwrap_or_else(|| {
        node.payload
            .keeps_input_window()
            .then_some(input_short_of_range)
            .flatten()
    });
    // A `TimeShift` adds its offset back; the operators that keep each
    // row's window pass it on; any other node starts its own window.
    let raw_rows_shifted_back_ms =
        if let Payload::NonASAP(NonASAPOp::TimeShift { shift, .. }) = &node.payload {
            match shift.at {
                None => input_shifted_back_ms
                    .saturating_add(u64::try_from(shift.offset_ms).unwrap_or(0)),
                Some(_) => 0,
            }
        } else if node.payload.keeps_input_window() {
            input_shifted_back_ms
        } else {
            0
        };
    let states_last_merged = match &node.payload {
        Payload::ASAP(ASAPOp::SummaryMerge { .. }) => true,
        Payload::NonASAP(NonASAPOp::Filter { .. } | NonASAPOp::Project { .. }) => {
            outputs_states(&node.output_schema)
                && producers
                    .first()
                    .is_some_and(|producer| producer.output_facts.states_last_merged)
        }
        Payload::NonASAP(_) | Payload::ASAP(_) => false,
    };
    let column_build = match building_ms > 0.0 {
        true => sources.first().map(|&source| ColumnBuild {
            source,
            cpu_ms_per_second: building_ms * per_second,
        }),
        false => None,
    };
    let usage = NodeResourceUsageAndCost {
        output_facts: OutputFacts {
            statistics: out,
            sources,
            family,
            unchanged_columns,
            tumbling_windows,
            chain_tumbling_window_width_ms,
            chain_windows_stored,
            state_input_rows,
            states_last_merged,
            raw_rows_span_ms,
            raw_rows_per_ms,
            folded_per_row,
            raw_rows_short_of_range,
            state_data_span_ms,
            raw_rows_shifted_back_ms,
            raw_rows_retained_at_ingestion: raw_rows_materialized_at_ingestion,
            kept_values_per_column,
            key_group_count_bound,
            selected_by_free_variable,
        },
        work_ms_per_execution: node_ms,
        cpu_ops_per_second: own_cpu_ops * per_second,
        scanned_bytes_per_second: estimate.scan_bytes() as f64 * per_second,
        maintained,
        cached_windows,
        kept_result_bytes,
        raw_scan,
        column_build,
        fit,
        series,
        cost: NodeCost {
            operator,
            timing: node.output_state.timing,
            cost_per_second: cost,
            cpu_core_seconds_per_second: (node_ms - building_ms) * per_second / 1_000.0,
            multiplier,
            detail,
            cost_source,
            assumed_data_facts,
            phase_times,
            query_time_speedup,
            priced_outside_measured_scale: [
                measured_unit_cost,
                raw_read.and_then(|read| read.unit_cost()),
            ]
            .iter()
            .flatten()
            .any(|unit| unit.outside_measured_scale),
            memory_and_disk: NodeMemoryAndDisk {
                average_memory_bytes,
                peak_memory_bytes,
                bytes_per_window: view_bytes_per_window,
                stored_bytes_per_window: view_stored_bytes_per_window,
                disk_bytes,
                // Each window is written to disk when it closes: a view on
                // disk, or one under the window cache, which keeps every
                // window in its file.
                // A view refreshed once writes its one window once per
                // plan lifetime.
                disk_written_bytes_per_second: match cached_windows.is_some()
                    || node.lifetime == Lifetime::AcrossEvaluations(StorageMedium::Disk)
                {
                    true if refreshed_once => {
                        view_stored_bytes_per_window as f64 / settings.plan_lifetime_seconds
                    }
                    true => {
                        view_stored_bytes_per_window as f64 * 1_000.0 / output_interval_ms as f64
                    }
                    false => 0.0,
                },
                disk_read_bytes_per_second: 0.0,
            },
            one_time_build_cpu_ms: 0.0,
        },
    };
    Ok((usage, terms))
}

/// A node's time by phase ([`PhaseTimes`]): at query time, one
/// computation's `ms_per_execution`; at ingestion time, `ms_per_second` is its CPU
/// per second, of which `emit_ms_per_second` emits states at window
/// closes, waiting `emit_wait_ms_per_second` on I/O. A node reading raw
/// rows (not `reads_closed_windows`) does ingest work but for the states
/// it emits; one reading closed windows does refresh work only. A node
/// without a refresh window (`window_ms` `None`) does only ingest work.
fn phase_times(
    reads_closed_windows: bool,
    ingestion: bool,
    window_ms: Option<u64>,
    ms_per_execution: f64,
    ms_per_second: f64,
    emit_ms_per_second: f64,
    emit_wait_ms_per_second: f64,
) -> PhaseTimes {
    if !ingestion {
        return PhaseTimes {
            query_ms_per_step: ms_per_execution,
            ..PhaseTimes::default()
        };
    }
    let per_arriving_row = !reads_closed_windows;
    let Some(width_ms) = window_ms.filter(|&width| width > 0) else {
        return PhaseTimes {
            ingest_cpu_core_seconds_per_second: ms_per_second / 1_000.0,
            ..PhaseTimes::default()
        };
    };
    let refresh_ms_per_second = match per_arriving_row {
        true => emit_ms_per_second.min(ms_per_second),
        false => ms_per_second,
    };
    let windows_per_second = 1_000.0 / width_ms as f64;
    let refresh_cpu_ms_per_window = refresh_ms_per_second / windows_per_second;
    PhaseTimes {
        ingest_cpu_core_seconds_per_second: (ms_per_second - refresh_ms_per_second) / 1_000.0,
        refresh_cpu_ms_per_window,
        refresh_wall_ms_per_window: refresh_cpu_ms_per_window
            + emit_wait_ms_per_second / windows_per_second,
        refresh_window_width_ms: Some(width_ms),
        query_ms_per_step: 0.0,
    }
}

/// A summary build's per-state results shared by `SummaryAgg` and
/// `SummaryTumblingWindowChain`.
struct SummaryStateBuild {
    input_rows: StateInputRows,
    /// Bytes of one sealed state, as a stored window keeps it.
    state_bytes: u64,
    /// Bytes of one state still receiving values (a chain's current window,
    /// a query-time build before it is sealed).
    open_state_bytes: u64,
    update_terms_per_row: NodeCostTerms,
    magnitude_range_fact: Option<AssumedDataFact>,
}

/// A time range's or cover's `estimate` with the `windows` it reads from a
/// chain's store charged per window
/// ([`TimeRangeOperationsPerWindow`](CostConstant::TimeRangeOperationsPerWindow)):
/// each window is a batch of its own, whatever states it holds.
fn with_windows_read(
    estimate: Result<(ResourceEstimate, NodeCostTerms), AnalyticalCostError>,
    windows: f64,
) -> Result<(ResourceEstimate, NodeCostTerms), AnalyticalCostError> {
    let (estimate, terms) = estimate?;
    let terms = terms.plus(CostConstant::TimeRangeOperationsPerWindow, windows);
    Ok(charged(
        terms,
        estimate.peak_memory_bytes(),
        estimate.scan_bytes(),
    ))
}

/// A formula estimate whose CPU operations are `terms` at the built-in
/// values, holding `peak_memory_bytes` and scanning `scan_bytes`.
fn charged(
    terms: NodeCostTerms,
    peak_memory_bytes: u64,
    scan_bytes: u64,
) -> (ResourceEstimate, NodeCostTerms) {
    (
        ResourceEstimate::new(terms.operations(), peak_memory_bytes, scan_bytes),
        terms,
    )
}

/// [`PlanCost::source`] for nodes costed as `per_node` says.
pub(crate) fn cost_source(per_node: &BTreeMap<PhysicalASAPNodeId, NodeCost>) -> &'static str {
    let measured = |node: &NodeCost| node.cost_source == NodeCostSource::Measured;
    if !per_node.values().any(measured) {
        COST_SOURCE
    } else if per_node.values().all(measured) {
        MEASURED_COST_SOURCE
    } else {
        MIXED_COST_SOURCE
    }
}

/// The tumbling-window width of the chain the first of `producers` reads
/// from, if any ([`OutputFacts::chain_tumbling_window_width_ms`]): a
/// `TimeRange` over it selects windows.
fn chain_tumbling_window_width_ms(producers: &[ProducerOutput<'_>]) -> Option<u64> {
    producers
        .first()?
        .output_facts
        .chain_tumbling_window_width_ms
}

/// The mean windows per evaluation a `TimeRangeCover` of `range` selects
/// from each of its levels, `producers` (widest first), averaged over the
/// evaluation times of `evaluation_grid` (the readers' grid) or, without
/// one on the narrowest level's grid, every step of the narrowest width
/// ([`mean_cover_windows_per_level`]). Example: 1 h over 5 min and 15 s:
/// `[11.05, 19.0]` every 15 s, `[11.2, 16.0]` every 60 s.
fn cover_windows_per_level(
    range: &std::time::Duration,
    producers: &[ProducerOutput<'_>],
    evaluation_grid: Option<EvaluationGrid>,
) -> Vec<f64> {
    let widths: Vec<u64> = producers
        .iter()
        .map(|producer| {
            producer
                .output_facts
                .chain_tumbling_window_width_ms
                .unwrap_or(1)
                .max(1)
        })
        .collect();
    let narrowest = widths.last().copied().unwrap_or(1);
    let grid = evaluation_grid
        .filter(|grid| {
            grid.period_ms > 0
                && grid.period_ms.is_multiple_of(narrowest)
                && grid.phase_ms.is_multiple_of(narrowest)
        })
        .unwrap_or(EvaluationGrid {
            period_ms: narrowest,
            phase_ms: 0,
        });
    mean_cover_windows_per_level(
        u64::try_from(range.as_millis()).unwrap_or(u64::MAX),
        grid,
        &widths,
    )
}

/// The windows a `TimeRange` of `range` selects from the chain
/// `producers` starts with: those inside the range, at least one.
fn selected_tumbling_windows(
    range: &std::time::Duration,
    producers: &[ProducerOutput<'_>],
) -> Result<u64, AnalyticalCostError> {
    let width_ms = chain_tumbling_window_width_ms(producers)
        .unwrap_or(1)
        .max(1);
    Ok(u64::try_from(range.as_millis() / u128::from(width_ms))
        .map_err(|_| AnalyticalCostError::Overflow)?
        .max(1))
}

/// The rows a summary is built over ([`source_rows_in_window`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct SourceRowsInput {
    /// The rows of one execution's input.
    pub(crate) rows: u64,
    /// The time they span ([`OutputFacts::raw_rows_span_ms`]).
    pub(crate) raw_rows_span_ms: Option<u64>,
    /// The exact rate they arrive at ([`OutputFacts::raw_rows_per_ms`]).
    pub(crate) raw_rows_per_ms: Option<f64>,
    /// The source rows behind each ([`OutputFacts::folded_per_row`]),
    /// 1 for source rows themselves.
    pub(crate) source_rows_per_row: f64,
}

impl SourceRowsInput {
    /// The source rows these rows hold, exactly: the exact rate over the
    /// time they span when their rows are that rate over it
    /// ([`source_rows_in_window`] over that span), else the rows, each
    /// counting the source rows behind it. Example: one series every 25 s
    /// read over 60 s: 2.4 rows, not the 2 a time range rounds to, as a
    /// chain's 60 s window holds.
    pub(crate) fn source_rows_read(&self) -> f64 {
        source_rows_in_window(*self, self.raw_rows_span_ms.unwrap_or(0), false, 1)
    }

    /// The share of one second of its sources' rows (arriving at
    /// `rows_per_ms`) these rows are, when they are one second of them; 1
    /// otherwise. Example: 222 rows of 666.67 a second: a third.
    pub(crate) fn share_of_one_second(&self, rows_per_ms: Option<f64>) -> f64 {
        match (rows_per_ms, self.raw_rows_span_ms) {
            (Some(rows_per_ms), Some(ONE_SECOND_MS)) if rows_per_ms > 0.0 => {
                self.rows as f64 / (rows_per_ms * ONE_SECOND_MS as f64).round().max(1.0)
            }
            _ => 1.0,
        }
    }
}

/// The source rows one tumbling window of `width_ms` holds, exactly (not
/// rounded), for a summary built over `input` at ingestion time
/// (`ingestion`) or at query time, so that the same states fold the same
/// rows whichever builds them: every state's rows come from this one
/// function. With the exact arrival rate of its input's rows, when its
/// rows are that rate over their span: that rate over the window, at query
/// time at most over the time the rows span. Without it: its input's rows
/// over the window's share of their span; without a span, one second's
/// rows at ingestion time, the rows over the `retained_windows` at query
/// time. Each row counts the source rows behind it. A range of windows
/// reaching past the rows a query-time chain read holds no rows there
/// ([`OutputFacts::state_data_span_ms`]). Example: 10,000 series
/// every 15 s in 60 s windows: 40,000 rows, at ingestion time (667 rows a
/// second) and at query time over 300 s (200,000 rows) alike; in 10 s
/// windows 6,666.67, and 30 of them merged 200,000.
pub(crate) fn source_rows_in_window(
    input: SourceRowsInput,
    width_ms: u64,
    ingestion: bool,
    retained_windows: u64,
) -> f64 {
    let span_ms = input.raw_rows_span_ms.filter(|span_ms| *span_ms > 0);
    let rows_per_ms = input.raw_rows_per_ms.filter(|&rows_per_ms| {
        span_ms.is_some_and(|span_ms| {
            input.rows == ((rows_per_ms * span_ms as f64).round() as u64).max(1)
        })
    });
    let window_ms = match (ingestion, span_ms) {
        (false, Some(span_ms)) => width_ms.min(span_ms),
        _ => width_ms,
    };
    let rows = match (rows_per_ms, span_ms) {
        (Some(rows_per_ms), _) => rows_per_ms * window_ms as f64,
        (None, Some(span_ms)) => input.rows as f64 * window_ms as f64 / span_ms as f64,
        (None, None) => match ingestion {
            true => input.rows as f64 * width_ms as f64 / ONE_SECOND_MS as f64,
            false => input.rows as f64 / retained_windows.max(1) as f64,
        },
    };
    rows * input.source_rows_per_row
}

/// The share of `group_count` groups that a window of `rows` rows reaches,
/// by how its rows spread over them ([`GroupReach`]). Examples: 6,667 rows
/// of 10,000 series sampled every 15 s (a 10 s window) reach 66.7% of
/// them periodically; 100,000 rows falling uniformly over 100,000 groups
/// reach 63.2%.
fn groups_reached_share(rows: f64, group_count: u64, reach: GroupReach) -> f64 {
    let groups = group_count.max(1) as f64;
    let rows = rows.max(0.0);
    match reach {
        GroupReach::Periodic => (rows / groups).min(1.0),
        GroupReach::Uniform => (expected_distinct_values(rows, groups) / groups).clamp(0.0, 1.0),
        GroupReach::Zipf { values, exponent } => {
            groups_reached_share_under_zipf(rows, group_count, values, exponent)
        }
    }
}

/// The share of `group_count` groups that `rows` rows reach when rows
/// fall on a key's `values` values with Zipf exponent `exponent` (the
/// value of rank i takes i^-s / H_values(s) of the rows) and each value's
/// groups uniformly: a value of share p with g groups is reached by
/// g·(1 − e^(−rows·p/g)) of them. The ranks are summed in buckets that grow
/// by ×1.05 (about 20 + 20·ln(values/20) buckets), each at its geometric
/// middle rank √(low·high): within 0.012% of the exact sum over every rank
/// for 100 to 100,000 values, s from 0.5 to 2 and 10 to 10^6 rows.
/// Example: 1,000 rows over 10,000 hosts at s = 1 reach fewer groups than
/// 1,000 uniform rows do, since the heavy hosts take most of them.
fn groups_reached_share_under_zipf(rows: f64, group_count: u64, values: u64, exponent: f64) -> f64 {
    let values = values.max(1);
    let groups = group_count.max(1) as f64;
    let per_value = (groups / values as f64).max(1.0);
    let norm = kept_share::generalized_harmonic(values, exponent);
    let mut reached = 0.0;
    let mut low = 1_u64;
    while low <= values {
        let high = ((low as f64 * 1.05).ceil() as u64)
            .max(low + 1)
            .min(values + 1);
        let count = (high - low) as f64;
        let rank = (low as f64 * (high - 1) as f64).sqrt();
        let share = rank.powf(-exponent) / norm;
        reached += count * per_value * -(-(rows.max(0.0) * share / per_value)).exp_m1();
        low = high;
    }
    (reached / groups).clamp(0.0, 1.0)
}

/// The times a grouping into `group_count` groups visits a group's state
/// while reading `input_rows` rows: once per group per batch of raw rows
/// (`raw_batch_width_ms` each) its input arrives in, at most once per row.
/// The batches are the time its input's raw rows span
/// (`input_raw_rows_span_ms`) over a batch's: at query time at least one;
/// at ingestion time a share of one per execution, one second over a
/// batch's width. Input that is not raw rows: one batch at query time, a
/// second's share of one at ingestion time. Example: a 5 min window of
/// 1,000 series at 1 Hz (300,000 rows) in 10 s batches spans 30 batches,
/// 30,000 visits; at 10 Hz the same 30,000 visits for 3,000,000 rows, and
/// under a filter keeping a tenth of each series' rows the same 30,000
/// for 30,000 rows.
fn group_raw_batch_visits(
    input_rows: u64,
    group_count: u64,
    input_raw_rows_span_ms: Option<u64>,
    raw_batch_width_ms: u64,
    ingestion: bool,
) -> f64 {
    let batch_width_ms = raw_batch_width_ms.max(1) as f64;
    let batches = match input_raw_rows_span_ms {
        Some(span_ms) => span_ms as f64 / batch_width_ms,
        None => match ingestion {
            true => ONE_SECOND_MS as f64 / batch_width_ms,
            false => 1.0,
        },
    };
    let batches = match ingestion {
        true => batches,
        false => batches.max(1.0),
    };
    (group_count.max(1) as f64 * batches).min(input_rows as f64)
}

/// The grouping keys `reduction` hashes per row: its keys, or the entity
/// (one) when it keeps one row per entity.
fn grouping_key_count(reduction: &Reduction) -> u64 {
    match reduction {
        Reduction::Reduce(keys) => keys.keys().len() as u64,
        Reduction::PerEntity => 1,
    }
}

/// The operations per input row a grouping by `reduction` pays for the
/// label columns it carries per group beside its keys, which each input
/// row copies: the string columns of its `output_schema` that are not
/// keys, at `CARRIED_LABEL_OPERATIONS_PER_ROW_PER_LABEL` each. Example:
/// the per-series sum under `sum by (job) (sum_over_time(latency[5m]))`
/// outputs the series identity (its key) and `job`, so it carries one
/// label: 37 operations per row.
fn carried_label_terms_per_row(output_schema: &Schema, reduction: &Reduction) -> NodeCostTerms {
    let label_columns = output_schema
        .fields
        .iter()
        .filter(|field| field.dtype == FieldDataType::Plain(asap_types::ir::schema::DataType::Utf8))
        .count() as u64;
    let carried = label_columns.saturating_sub(grouping_key_count(reduction));
    NodeCostTerms::of(
        CostConstant::CarriedLabelOperationsPerRowPerLabel,
        carried as f64,
    )
}

/// The input states a `SummaryMerge` over `producers` reads: every row of
/// each.
/// Whether a rollup's `keys` are its input's own keys: every plain
/// column of `input` but its time index, in any order. Example: over
/// states keyed by (window_end, region, service), `[2, 1]` is, `[2]` is
/// not.
fn keys_are_input_keys(keys: &[ColumnId], input: &Schema) -> bool {
    let input_keys: BTreeSet<ColumnId> = input
        .fields
        .iter()
        .enumerate()
        .filter(|(column, field)| field.is_plain() && input.time_index != Some(*column))
        .map(|(column, _)| column)
        .collect();
    keys.iter().copied().collect::<BTreeSet<_>>() == input_keys
}

fn merged_states(producers: &[ProducerOutput<'_>]) -> Result<u64, AnalyticalCostError> {
    producers.iter().try_fold(0_u64, |total, producer| {
        total
            .checked_add(producer.output_facts.statistics.rows)
            .ok_or(AnalyticalCostError::Overflow)
    })
}

/// An operation count for a cost detail: three decimals, trailing zeros
/// dropped, so whole counts print as before ("121"), a fractional one keeps
/// its value ("304.926") and float noise does not show ("69.99993" is
/// "70").
fn operations_text(operations: f64) -> String {
    let text = format!("{operations:.3}");
    text.trim_end_matches('0').trim_end_matches('.').to_string()
}

/// A summary type's name in reports: a sketch by its algorithm, e.g.
/// `HydraCountMinSketch`; an exact accumulator by its kind.
// Any other type prints its Debug form, which names a new variant too, so
// listing them would decide nothing.
#[allow(clippy::wildcard_enum_match_arm)]
pub fn summary_type_name(summary_type: &FieldDataType) -> String {
    match summary_type {
        FieldDataType::Sketch(algorithm) => format!("{algorithm:?}"),
        FieldDataType::ExactAggregate(kind, _) => format!("exact {kind:?} accumulator"),
        other => format!("{other:?}"),
    }
}

/// `input` split as evenly as integers allow into `partitions` parts.
fn split(input: EdgeStatistics, partitions: u64) -> PartitionStatistics {
    let part = |total: u64, i: u64| total / partitions + u64::from(i < total % partitions);
    PartitionStatistics {
        partitions: (0..partitions)
            .map(|i| EdgeStatistics {
                rows: part(input.rows, i),
                bytes: part(input.bytes, i),
            })
            .collect(),
    }
}

mod kept_share;
mod raw_read;
#[cfg(test)]
mod tests;
