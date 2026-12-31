//! Native physical operators. Each module owns its constructors and execution.
mod aligned_binary;
use crate::plan::{Boundedness, Emission, PhysicalOperator, PlanProperties};
use crate::{
    runtime::{Cooperative, Input, OutputStream, Reservation, RunContext},
    values::{field, plain, SchemaRef, Value},
    Batch, Error,
};
use futures::StreamExt;
use planner_types::ir::scalar::ColumnRef;
use planner_types::ir::schema::{
    DataType, Field as SummaryField, FieldDataType as SummaryFamilyType, Schema,
};
use planner_types::summary_type::{SketchParams, SummaryUpdate};
use std::{collections::BTreeMap, sync::Arc};
pub(crate) mod common;
use crate::expressions::ordered;
pub use crate::expressions::Expression;
use common::*;
pub(crate) mod aggregate;
mod bind_scalar_ref;
mod current_series;
mod filter;
pub(crate) mod group_table;
mod joins;
mod limit;
mod projection;
pub(crate) mod range_function;
mod scope_timestamp;
mod series_labels;
mod series_sample;
mod series_window;
mod set_operation;
mod sort;
mod source;
mod sql_window;
mod summary;
mod time_range;
mod unchecked;
pub(crate) mod vector_binary;
pub(crate) mod vector_window;
pub use aggregate::Reduction;
pub use bind_scalar_ref::ScalarRefRead;
pub(crate) use series_labels::RelabelValue;
pub use series_window::SubquerySteps;
pub use sort::SortKey;
pub use sql_window::SqlWindowSpec;
pub use summary::{RowWeight, SummaryEvaluation};
pub(crate) use time_range::TUMBLING_WINDOW_END_COLUMN;
fn is_zero_ms(ms: &i64) -> bool {
    *ms == 0
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
enum Kind {
    #[serde(skip)]
    Source(Vec<Batch>),
    Constant {
        value: Value,
        dtype: DataType,
    },
    EvaluationTime,
    ScopeTimestamp {
        columns: Vec<Option<usize>>,
        /// How much later than the run's time the rows are stamped
        /// ([`Operator::stamped_later_by`]); 0 by default.
        #[serde(default, skip_serializing_if = "is_zero_ms")]
        stamped_later_by_ms: i64,
    },
    CurrentSeries {
        identity: usize,
        coordinate: usize,
        value: usize,
        lookback_ms: i64,
    },
    Union,
    VectorToScalar {
        column: usize,
    },
    /// PromQL `absent(v)`: these labels, value 1, when the input is empty.
    Absent {
        labels: BTreeMap<String, String>,
    },
    VectorBinary {
        operator: crate::expressions::binary::BinaryOperator,
        return_bool: bool,
    },
    AlignedBinary {
        keys: Vec<(usize, usize)>,
        values: (usize, usize),
        operator: crate::expressions::binary::BinaryOperator,
    },
    RangeWindow {
        intent: Box<planner_types::ir::operator::AggIntent>,
    },
    HistogramQuantile,
    SeriesWindow {
        function: Option<Box<planner_types::ir::operator::AggIntent>>,
        coordinate: usize,
        value: usize,
        range_ms: i64,
        offset_ms: i64,
        at_ms: Option<i64>,
        steps: Option<SubquerySteps>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        range_at: Option<planner_types::ir::operator::AtModifier>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        steps_range_at: Option<planner_types::ir::operator::AtModifier>,
    },
    SeriesLabels {
        kind: planner_types::ir::operator::VectorMatchKind,
        labels: Vec<String>,
        unique: bool,
    },
    SeriesBinary {
        operator: crate::expressions::binary::BinaryOperator,
        scalars: [bool; 2],
    },
    SeriesRelabel {
        destination: String,
        value: RelabelValue,
    },
    /// PromQL `limitk` / `limit_ratio` ([`Operator::series_sample`]).
    SeriesSample {
        groups: Vec<usize>,
        kind: planner_types::ir::operator::SampleKind,
    },
    /// SQL `INTERSECT` / `EXCEPT` ([`Operator::set_operation`]).
    SetOperation {
        kind: planner_types::ir::operator::RelationalSetOpKind,
        all: bool,
    },
    /// A SQL analytic window function ([`Operator::sql_window`]).
    SqlWindow(Box<SqlWindowSpec>),
    /// A column bound from another operator's output
    /// ([`Operator::bind_scalar_ref`]).
    BindScalarRef {
        read: ScalarRefRead,
        /// For `IN`: whether the probe and the values compare as floats
        /// (an Int64 against Float64), fixed by the input types.
        in_compares_floats: bool,
    },
    SeriesHistogramQuantile {
        /// `f64` bits: JSON cannot encode the NaN and infinite quantiles.
        quantile: u64,
        le: usize,
    },
    Project(Vec<Expression>),
    Filter(Expression),
    /// A `TimeShift` with an `@` anchor ([`Operator::evaluate_at`]).
    EvaluateAt {
        at: planner_types::ir::operator::AtModifier,
        offset_ms: i64,
    },
    /// A `TimeRange` over a `Scan` or a chain ([`Operator::time_range`]).
    TimeRange {
        time: usize,
        end_offset_ms: i64,
        width_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sample_value: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        latest_per_series: Option<Vec<usize>>,
        /// Set by [`Operator::with_tumbling_window_ends`] or
        /// [`Operator::with_tumbling_window_ends_from_epoch`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tumbling_window_ends: Option<time_range::TumblingWindowEnds>,
        /// Set by [`Operator::with_cover_level`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cover_level: Option<time_range::CoverLevelSelection>,
        /// Set by [`Operator::anchored_at`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchored_at_ms: Option<i64>,
    },
    Limit {
        n: u64,
        offset: u64,
        groups: Vec<usize>,
    },
    Sort {
        keys: Vec<SortKey>,
        groups: Vec<usize>,
        /// Keep only the first `fetch` rows of each group, in sort order
        /// (`topk by (job) (3, m)` gives `Some(3)`); `None` sorts every row.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fetch: Option<u64>,
    },
    Window {
        intent: Box<planner_types::ir::operator::AggIntent>,
        coordinate: usize,
        value: usize,
        groups: Vec<usize>,
        /// Back from the evaluation time (`Operator::window`).
        window: Option<planner_types::plan::TimeWindow>,
        /// Set by [`Operator::anchored_at`]: `window` is back from this time
        /// in a query run.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchored_at_ms: Option<i64>,
    },
    Aggregate {
        groups: Vec<usize>,
        measures: Vec<Reduction>,
        /// Per-measure row filters (SQL `FILTER (WHERE …)`); empty when none.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        filters: Vec<Option<Expression>>,
        /// Whether an empty input still has the global group, as a SQL
        /// `SELECT count(*) FROM t WHERE false` has one row (0); a PromQL
        /// `count(v)` over an empty vector has no sample. Only an aggregate
        /// with no groups; `false` (no output row) by default.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        emit_empty_global: bool,
    },
    SemiJoin {
        keys: Vec<(usize, usize)>,
        require_complete_right: bool,
    },
    Join {
        kind: planner_types::ir::operator::JoinKind,
        predicate: Box<crate::expressions::CompiledExpression>,
    },
    /// One summary state per group, updated from one value column per row
    /// (built by [`Operator::per_group_summary_build`]).
    PerGroupSummaryBuild {
        family: SummaryFamilyType,
        /// θ of the states: the exported build node's `parameters`; `None`
        /// for an exact family.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parameters: Option<SketchParams>,
        value: usize,
        time: Option<usize>,
        groups: Vec<usize>,
        /// Rows for which this is not true update no state; their group is kept.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<Box<Expression>>,
        /// Whether an empty input still has the global group, with an empty
        /// state, as a global SQL aggregate has one row over no input rows.
        /// Only a build with no groups; `false` (no output row) by default.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        emit_empty_global: bool,
        /// Whether a NaN value ranks above every number in a quantile
        /// sketch, as SQL's `percentile_cont` ranks it over a relation's
        /// rows; below every number (PromQL's order) by default.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        nan_ranked_last: bool,
    },
    /// One keyed state per group whose items take a row weight, e.g. a CMS
    /// with heap (built by [`Operator::per_group_keyed_summary_build`]).
    PerGroupKeyedSummaryBuild {
        family: SummaryFamilyType,
        /// θ of the states: the exported build node's `parameters`; `None`
        /// for an exact family.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parameters: Option<SketchParams>,
        items: Vec<usize>,
        /// What each row adds to its item's count.
        row_weight: RowWeight,
        groups: Vec<usize>,
        /// Rows for which this is not true update no state; their group is kept.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<Box<Expression>>,
    },
    /// One state shared by all groups and emitted per group, today a
    /// HydraCms grid (built by [`Operator::all_groups_summary_build`]).
    AllGroupsSummaryBuild {
        family: SummaryFamilyType,
        /// θ of the states: the exported build node's `parameters`; `None`
        /// for an exact family.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parameters: Option<SketchParams>,
        item: usize,
        /// What each row adds to its item's count.
        row_weight: RowWeight,
        groups: Vec<usize>,
        /// Rows for which this is not true update no state; their group is kept.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<Box<Expression>>,
    },
    KeyedEvaluation {
        state: usize,
        k: usize,
    },
    SummaryMerge {
        state: usize,
        groups: Vec<usize>,
        /// Whether a merge of no input state outputs one empty state, as a
        /// global SQL aggregate has one row over no input rows. Only a merge
        /// with no groups; `false` (no output row) by default.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        emit_empty_global: bool,
        /// θ of the merged states, which the empty global state takes: the
        /// `parameters` of the build node that produced them. `None` for an
        /// exact family, and without `emit_empty_global`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parameters: Option<SketchParams>,
        /// Whether the merged states are a stored chain level's windows
        /// (`SummaryMergeWindows`), sealed as a chain seals its windows (a
        /// DDSketch into its view layout); `false` for a query-time merge.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        seal_output: bool,
    },
    Evaluation {
        state: usize,
        query: SummaryEvaluation,
        /// What a sketch readout's value is read as, which types it
        /// (`SketchStatistic::output_type`); `None` for an exact readout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_as: Option<planner_types::summary_type::ReadoutValue>,
    },
    /// A per-binding readout (built by [`Operator::summary_join`]): inputs
    /// the states (`state` their summary column), then the outer rows.
    SummaryJoin {
        state: usize,
        partition_keys: Vec<(usize, usize)>,
        query: planner_types::summary_type::StatisticKind,
        parameter: usize,
    },
}
/// A bound operation has a fully checked input/output contract before execution.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "unchecked::UncheckedOperator")]
pub struct Operator {
    kind: Kind,
    inputs: Vec<SchemaRef>,
    output: SchemaRef,
}
impl Operator {
    pub(crate) fn row_preserving_input(&self) -> Option<usize> {
        match self.kind {
            Kind::Filter(_)
            | Kind::Sort { .. }
            | Kind::Limit { .. }
            | Kind::SemiJoin { .. }
            | Kind::EvaluateAt { .. } => Some(0),
            _ => None,
        }
    }

    pub(crate) fn is_counter_evaluation(&self) -> bool {
        matches!(
            self.kind,
            Kind::Evaluation {
                query: SummaryEvaluation::Exact(crate::summary_kernels::exact::ExactEvaluation {
                    statistic: planner_types::summary_type::ExactKind::Counter,
                    ..
                }),
                ..
            }
        )
    }

    /// Set a counter evaluation's logical window: `lookback` long, ending
    /// `offset` before the evaluation time, or before `anchored_at_ms` under
    /// `@` in a query run.
    pub(crate) fn with_counter_window(
        mut self,
        offset: i64,
        lookback: i64,
        anchored_at_ms: Option<i64>,
    ) -> Result<Self, Error> {
        if lookback <= 0 {
            return Err(invalid("counter lookback must be positive"));
        }
        if let Kind::Evaluation {
            query: SummaryEvaluation::Exact(evaluation),
            ..
        } = &mut self.kind
        {
            evaluation.lookback_ms = Some(lookback);
            evaluation.offset_ms = offset;
            evaluation.anchored_at_ms = anchored_at_ms;
        }
        Ok(self)
    }

    /// Resolve a counter evaluation's logical lookback to this run's evaluation range.
    pub(super) fn evaluation_range(
        &self,
        context: &RunContext,
    ) -> Result<Option<(i64, i64)>, Error> {
        let Kind::Evaluation {
            query:
                SummaryEvaluation::Exact(crate::summary_kernels::exact::ExactEvaluation {
                    lookback_ms: Some(lookback),
                    offset_ms,
                    anchored_at_ms,
                    ..
                }),
            ..
        } = &self.kind
        else {
            return Ok(None);
        };
        let end = match context.scope {
            crate::runtime::Scope::Query {
                evaluation_time_ms, ..
            } => anchored_at_ms.unwrap_or(evaluation_time_ms),
            crate::runtime::Scope::Ingestion { window_end_ms, .. } => window_end_ms,
        }
        .checked_sub(*offset_ms)
        .ok_or_else(|| invalid("counter window overflows Int64"))?;
        let start = end
            .checked_sub(*lookback)
            .ok_or_else(|| invalid("counter window overflows Int64"))?;
        if let crate::runtime::Scope::Ingestion {
            window_start_ms, ..
        } = context.scope
        {
            if window_start_ms != start {
                return Err(invalid(
                    "maintenance window differs from logical counter window",
                ));
            }
        }
        Ok(Some((start, end)))
    }

    pub(crate) fn with_output_schema(mut self, output: SchemaRef) -> Result<Self, Error> {
        if self.output.fields.len() != output.fields.len()
            || self
                .output
                .fields
                .iter()
                .zip(&output.fields)
                .any(|(actual, declared)| {
                    actual.dtype != declared.dtype || (actual.nullable && !declared.nullable)
                })
        {
            return Err(invalid("native output type differs from Planner output"));
        }
        if output.time_index.is_some_and(|i| {
            i >= output.fields.len()
                || output.fields[i].dtype != SummaryFamilyType::Plain(DataType::Timestamp)
        }) {
            return Err(invalid("invalid output time column"));
        }
        self.output = output;
        Ok(self)
    }
    pub fn schema(&self) -> SchemaRef {
        self.output.clone()
    }

    /// An aggregate, per-group build or merge into no groups follows SQL's
    /// rule for an empty input when `emit_empty_global`: its one global
    /// group still has a row, as `SELECT count(*) FROM t WHERE false`
    /// answers 0 and `SELECT sum(x) FROM t WHERE false` NULL. Otherwise (the
    /// default; `false` leaves the operator as it is) an empty input has no
    /// row, as a PromQL `count(v)` over an empty vector has no sample.
    ///
    /// An `Aggregate`'s SUM, AVG, MIN, MAX, percentile, standard deviation
    /// and variance measures become nullable (NULL over no row). A `PerGroupSummaryBuild` outputs an empty
    /// state of its own θ, and a `SummaryMerge` one of `parameters`: the θ
    /// of the states it merges (the exported build node's `parameters`),
    /// `None` for an exact family and for the other two.
    pub fn with_emit_empty_global(
        mut self,
        emit_empty_global: bool,
        parameters: Option<SketchParams>,
    ) -> Result<Self, Error> {
        if !emit_empty_global {
            return Ok(self);
        }
        match &mut self.kind {
            Kind::Aggregate {
                groups,
                measures,
                emit_empty_global,
                ..
            } if groups.is_empty() && parameters.is_none() => {
                let mut output = (*self.output).clone();
                for (field, measure) in output.fields.iter_mut().zip(measures.iter()) {
                    if measure.is_null_without_values() {
                        field.nullable = true;
                    }
                }
                *emit_empty_global = true;
                self.output = Arc::new(output);
            }
            Kind::PerGroupSummaryBuild {
                groups,
                emit_empty_global,
                ..
            } if groups.is_empty() && parameters.is_none() => *emit_empty_global = true,
            Kind::SummaryMerge {
                state,
                groups,
                emit_empty_global,
                parameters: slot,
                ..
            } if groups.is_empty() => {
                // An empty state of this family and θ can be built.
                crate::StateColumnUpdater::new(
                    &self.inputs[0].fields[*state].dtype,
                    parameters.as_ref(),
                )?;
                *emit_empty_global = true;
                *slot = parameters;
            }
            _ => {
                return Err(invalid(
                    "an empty global row needs an aggregate, build or merge into no groups \
                     (only a merge takes the θ of its empty state)",
                ))
            }
        }
        Ok(self)
    }

    /// A `SummaryMerge` whose output states are a stored chain level's
    /// windows (`SummaryMergeWindows`), sealed as a chain seals its windows;
    /// any other operator is returned unchanged.
    pub fn with_sealed_output(mut self) -> Self {
        if let Kind::SummaryMerge { seal_output, .. } = &mut self.kind {
            *seal_output = true;
        }
        self
    }
}
impl PhysicalOperator<Batch, SchemaRef> for Operator {
    fn requires_bounded_input(&self) -> bool {
        matches!(
            self.kind,
            Kind::Sort { .. }
                | Kind::AlignedBinary { .. }
                | Kind::VectorBinary { .. }
                | Kind::RangeWindow { .. }
                | Kind::HistogramQuantile
                | Kind::CurrentSeries { .. }
                | Kind::SeriesWindow { .. }
                | Kind::SeriesLabels { .. }
                | Kind::SeriesBinary { .. }
                | Kind::SeriesHistogramQuantile { .. }
                | Kind::SeriesRelabel { .. }
                | Kind::SeriesSample { .. }
                | Kind::SetOperation { .. }
                | Kind::SqlWindow(_)
                | Kind::BindScalarRef { .. }
                | Kind::Aggregate { .. }
                | Kind::Window { .. }
                | Kind::Join { .. }
                | Kind::SemiJoin { .. }
                | Kind::PerGroupSummaryBuild { .. }
                | Kind::PerGroupKeyedSummaryBuild { .. }
                | Kind::AllGroupsSummaryBuild { .. }
                | Kind::SummaryMerge { .. }
                | Kind::SummaryJoin { .. }
                | Kind::VectorToScalar { .. }
                | Kind::Absent { .. }
                | Kind::TimeRange {
                    latest_per_series: Some(_),
                    ..
                }
        )
    }
    fn properties(&self, inputs: &[PlanProperties]) -> PlanProperties {
        let boundedness = match &self.kind {
            Kind::Source(_) | Kind::Constant { .. } | Kind::EvaluationTime => Boundedness::Bounded,
            Kind::Limit { groups, .. } if groups.is_empty() => Boundedness::Bounded,
            _ => Boundedness::from_inputs(inputs),
        };
        PlanProperties {
            boundedness,
            emission: if matches!(self.kind, Kind::ScopeTimestamp { .. }) {
                inputs
                    .first()
                    .map_or(Emission::Unknown, |input| input.emission)
            } else if self.requires_bounded_input() {
                Emission::AfterInput
            } else {
                Emission::Incremental
            },
        }
    }

    fn name(&self) -> &str {
        match self.kind {
            Kind::Source(_) => "Source",
            Kind::EvaluationTime => "EvaluationTime",
            Kind::Constant { .. } => "Constant",
            Kind::ScopeTimestamp { .. } => "ScopeTimestamp",
            Kind::Union => "Union",
            Kind::CurrentSeries { .. } => "CurrentSeries",
            Kind::VectorToScalar { .. } => "VectorToScalar",
            Kind::Absent { .. } => "Absent",
            Kind::VectorBinary { .. } => "VectorBinary",
            Kind::AlignedBinary { .. } => "AlignedBinary",
            Kind::RangeWindow { .. } => "RangeWindow",
            Kind::HistogramQuantile => "HistogramQuantile",
            Kind::SeriesWindow { .. } => "SeriesWindow",
            Kind::SeriesLabels { .. } => "SeriesLabels",
            Kind::SeriesBinary { .. } => "SeriesBinary",
            Kind::SeriesRelabel { .. } => "SeriesRelabel",
            Kind::SeriesSample { .. } => "SeriesSample",
            Kind::SetOperation { .. } => "SetOperation",
            Kind::SqlWindow(_) => "SqlWindow",
            Kind::BindScalarRef { .. } => "BindScalarRef",
            Kind::SeriesHistogramQuantile { .. } => "SeriesHistogramQuantile",
            Kind::Project(_) => "Project",
            Kind::Filter(_) => "Filter",
            Kind::TimeRange { .. } => "TimeRange",
            Kind::EvaluateAt { .. } => "TimeShift",
            Kind::Limit { .. } => "Limit",
            Kind::Sort { .. } => "Sort",
            Kind::Aggregate { .. } => "Aggregate",
            Kind::Window { .. } => "WindowAggregate",
            Kind::SemiJoin { .. } => "SemiJoin",
            Kind::Join { .. } => "RelationalJoin",
            Kind::PerGroupSummaryBuild { .. }
            | Kind::PerGroupKeyedSummaryBuild { .. }
            | Kind::AllGroupsSummaryBuild { .. } => "SummaryAgg",
            Kind::KeyedEvaluation { .. } => "SummaryEstimate",
            Kind::SummaryMerge { .. } => "SummaryMerge",
            Kind::Evaluation { .. } => "SummaryEvaluation",
            Kind::SummaryJoin { .. } => "SummaryJoin",
        }
    }
    fn validate_context(&self, context: &RunContext) -> Result<(), Error> {
        current_series::validate_context(self, context)?;
        series_window::validate_context(self, context)?;
        self.evaluation_range(context).map(|_| ())
    }
    fn input_context(&self, context: &RunContext) -> Result<RunContext, Error> {
        match self.kind {
            Kind::EvaluateAt { at, offset_ms } => {
                time_range::anchored_context(at, offset_ms, context)
            }
            _ => Ok(context.clone()),
        }
    }
    fn input_schemas(&self) -> Vec<SchemaRef> {
        self.inputs.clone()
    }
    fn output_schema(&self) -> SchemaRef {
        self.output.clone()
    }
    fn output_bytes(&self, value: &Batch) -> usize {
        value.memory_bytes()
    }
    fn start<'a>(
        &'a self,
        inputs: Vec<Input<'a, Batch>>,
        context: RunContext,
    ) -> Result<OutputStream<'a, Batch>, Error> {
        match self.kind {
            Kind::Source(_)
            | Kind::Constant { .. }
            | Kind::EvaluationTime
            | Kind::Union
            | Kind::VectorToScalar { .. }
            | Kind::Absent { .. } => source::execute(self, inputs, context),
            Kind::VectorBinary { .. } => vector_binary::execute(self, inputs, context),
            Kind::AlignedBinary { .. } => aligned_binary::execute(self, inputs, context),
            Kind::RangeWindow { .. } | Kind::HistogramQuantile => {
                vector_window::execute(self, inputs, context)
            }
            Kind::Project(_) => projection::execute(self, inputs, context),
            Kind::CurrentSeries { .. } => current_series::execute(self, inputs, context),
            Kind::ScopeTimestamp { .. } => scope_timestamp::execute(self, inputs, context),
            Kind::SeriesWindow { .. } => series_window::execute(self, inputs, context),
            Kind::SeriesLabels { .. }
            | Kind::SeriesBinary { .. }
            | Kind::SeriesHistogramQuantile { .. }
            | Kind::SeriesRelabel { .. } => series_labels::execute(self, inputs, context),
            Kind::SeriesSample { .. } => series_sample::execute(self, inputs, context),
            Kind::SetOperation { .. } => set_operation::execute(self, inputs, context),
            Kind::SqlWindow(_) => sql_window::execute(self, inputs, context),
            Kind::BindScalarRef { .. } => bind_scalar_ref::execute(self, inputs, context),
            Kind::Filter(_) => filter::execute(self, inputs, context),
            Kind::TimeRange { .. } => time_range::execute(self, inputs, context),
            Kind::EvaluateAt { .. } => time_range::execute_evaluate_at(inputs, context),
            Kind::Limit { .. } => limit::execute(self, inputs, context),
            Kind::Sort { .. } => sort::execute(self, inputs, context),
            Kind::Window { .. } | Kind::Aggregate { .. } => {
                aggregate::execute(self, inputs, context)
            }
            Kind::Join { .. } | Kind::SemiJoin { .. } => joins::execute(self, inputs, context),
            Kind::SummaryMerge { .. } => summary::execute_merge(self, inputs, context),
            Kind::SummaryJoin { .. } => summary::execute_join(self, inputs, context),
            Kind::PerGroupSummaryBuild { .. }
            | Kind::Evaluation { .. }
            | Kind::PerGroupKeyedSummaryBuild { .. }
            | Kind::AllGroupsSummaryBuild { .. }
            | Kind::KeyedEvaluation { .. } => summary::execute(self, inputs, context),
        }
    }
}
