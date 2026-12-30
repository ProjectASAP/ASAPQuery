use super::group_table::GroupTable;
use super::*;
use crate::arrow_columns::ColumnDepth;
use crate::arrow_columns::{float64_array, timestamp_array};
use crate::StateColumn;
use crate::StateColumnUpdater;
use arrow::array::{Array, BooleanArray, UInt32Array};
use planner_types::summary_type::{MergeInputRule, SummaryTypeCapability};
use std::num::NonZeroU32;

mod by_group;
mod join;
use by_group::{fold_by_group, OpenGroups};
pub(super) use join::execute as execute_join;

/// What each input row adds to its item's count in a keyed summary build
/// ([`Operator::per_group_keyed_summary_build`] or
/// [`Operator::all_groups_summary_build`]). Produced by the physical planner
/// from a validated `SummaryUpdate.weight` and read once per row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RowWeight {
    /// The value of this input column (Float64 or Int64); a row whose value
    /// is NULL adds nothing.
    Column(usize),
    /// This positive integer per row: 1 for a row count. The all-groups
    /// (HydraCms) build refuses one above `i32::MAX`, since
    /// asap_sketchlib's Hydra adds `i32` weights.
    Constant(NonZeroU32),
}
/// A summary evaluation: a sketch query, or an exact evaluation with typed parameters.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SummaryEvaluation {
    Sketch(planner_types::summary_type::SketchStatistic),
    Exact(crate::summary_kernels::exact::ExactEvaluation),
}

impl Operator {
    /// One keyed summary state per group (a CMS or Count Sketch with heap,
    /// or a plain CMS) of θ `parameters`: each row adds its `row_weight` to
    /// the tuple of its `items` values, in its group's state. A weight column must be Float64
    /// or Int64, the types the kernel's `f64` weights hold; a NULL weight
    /// adds nothing.
    pub fn per_group_keyed_summary_build(
        input: SchemaRef,
        family: SummaryFamilyType,
        parameters: Option<SketchParams>,
        items: Vec<usize>,
        row_weight: RowWeight,
        groups: Vec<usize>,
    ) -> Result<Self, Error> {
        use crate::summary_kernels::weighted_frequency::WeightedFrequency;
        use planner_types::summary_type::SketchAlgorithm as A;
        crate::capability::validate_native_family(&family)?;
        let SummaryFamilyType::Sketch(
            algorithm @ (A::CountMinSketchWithHeap | A::CountSketchWithHeap | A::CountMinSketch),
        ) = &family
        else {
            return Err(invalid("keyed sketch required"));
        };
        let Some(theta) = &parameters else {
            return Err(invalid("a keyed sketch needs its parameters θ"));
        };
        // A plain Count-Min counts its items by their text, through its own
        // kernel; the heap families through the weighted-frequency kernel.
        match algorithm {
            A::CountMinSketch => {
                crate::factory::create_planner_accumulator(
                    &family,
                    Some(theta),
                    &crate::summaries::state_column_updater::sketch_update(&family),
                )
                .map_err(Error::Invalid)?;
            }
            _ => {
                WeightedFrequency::configuration(algorithm, theta)?;
            }
        }
        validate_groups(&input, &groups)?;
        if items.is_empty() {
            return Err(invalid("keyed summary requires item columns"));
        }
        if let RowWeight::Column(weight) = row_weight {
            if !matches!(
                plain(&input, weight)?.0,
                DataType::Float64 | DataType::Int64
            ) {
                return Err(invalid("keyed summary weights must be Float64 or Int64"));
            }
        }
        for &item in &items {
            if !matches!(
                plain(&input, item)?.0,
                DataType::Utf8
                    | DataType::Timestamp
                    | DataType::Int64
                    | DataType::Float64
                    | DataType::Bool
                    | DataType::Null
            ) {
                return Err(invalid("unsupported keyed summary identity type"));
            }
        }
        let mut fields = groups
            .iter()
            .map(|&i| input.fields[i].clone())
            .collect::<Vec<_>>();
        fields.push(SummaryField {
            name: "state".into(),
            dtype: family.clone(),
            nullable: false,
        });
        Ok(Self {
            kind: Kind::PerGroupKeyedSummaryBuild {
                family,
                parameters,
                items,
                row_weight,
                groups,
                filter: None,
            },
            inputs: vec![input],
            output: schema(fields),
        })
    }
    /// One summary state shared by all groups (a HydraCms grid sized by θ
    /// `parameters`, `SketchParams::Hydra(HydraParams::HydraCms { .. })`),
    /// emitted as one row per group that reads its own part of it. Each row adds its
    /// `row_weight` to its `item` value in its group; a NULL weight adds
    /// nothing. A constant weight is at most `i32::MAX` (asap_sketchlib's
    /// Hydra adds `i32` weights).
    pub fn all_groups_summary_build(
        input: SchemaRef,
        family: SummaryFamilyType,
        parameters: Option<SketchParams>,
        item: usize,
        row_weight: RowWeight,
        groups: Vec<usize>,
    ) -> Result<Self, Error> {
        crate::capability::validate_native_family(&family)?;
        // The grid's shape only: the grid itself is allocated when it runs.
        crate::capability::hydra_cms_shape(&family, parameters.as_ref()).map_err(Error::Invalid)?;
        validate_groups(&input, &groups)?;
        if !matches!(
            plain(&input, item)?,
            (DataType::Utf8 | DataType::Int64 | DataType::Bool, false)
        ) {
            return Err(invalid(
                "HydraCms items must be non-null Utf8, Int64 or Bool",
            ));
        }
        match row_weight {
            RowWeight::Column(weight) => {
                if !matches!(
                    plain(&input, weight)?.0,
                    DataType::Float64 | DataType::Int64
                ) {
                    return Err(invalid("HydraCms weights must be Float64 or Int64"));
                }
            }
            RowWeight::Constant(weight) => {
                if i32::try_from(weight.get()).is_err() {
                    return Err(Error::Invalid(format!(
                        "HydraCms constant weight must be at most i32::MAX (asap_sketchlib's \
                         Hydra adds i32 weights), got {weight}"
                    )));
                }
            }
        }
        let mut fields = groups
            .iter()
            .map(|&i| input.fields[i].clone())
            .collect::<Vec<_>>();
        fields.push(SummaryField {
            name: "state".into(),
            dtype: family.clone(),
            nullable: false,
        });
        Ok(Self {
            kind: Kind::AllGroupsSummaryBuild {
                family,
                parameters,
                item,
                row_weight,
                groups,
                filter: None,
            },
            inputs: vec![input],
            output: schema(fields),
        })
    }
    /// Update the summary only from rows where `filter` is true (a filtered
    /// `SummaryAgg`). Every group still gets a state, so a group with no
    /// matching row reads as an empty summary.
    pub fn with_row_filter(mut self, filter: Expression) -> Result<Self, Error> {
        if filter.dtype(&self.inputs[0])?.0 != DataType::Bool {
            return Err(invalid("summary filter must be boolean"));
        }
        match &mut self.kind {
            Kind::PerGroupSummaryBuild { filter: slot, .. }
            | Kind::PerGroupKeyedSummaryBuild { filter: slot, .. }
            | Kind::AllGroupsSummaryBuild { filter: slot, .. } => *slot = Some(Box::new(filter)),
            _ => return Err(invalid("a row filter needs a summary build")),
        }
        Ok(self)
    }
    /// The `k` heaviest items of each input row's keyed state (a CMS or
    /// Count Sketch with heap), one output row per item. The state's heap
    /// capacity is its θ, which the state carries: a state whose heap holds
    /// fewer than `k` items is refused when it is read.
    pub fn keyed_evaluation(
        input: SchemaRef,
        state: usize,
        k: usize,
        output: SchemaRef,
    ) -> Result<Self, Error> {
        use planner_types::summary_type::SketchAlgorithm as A;
        let family = &field(&input, state)?.dtype;
        crate::capability::validate_native_family(family)?;
        if !matches!(
            family,
            SummaryFamilyType::Sketch(A::CountMinSketchWithHeap | A::CountSketchWithHeap)
        ) {
            return Err(invalid("keyed evaluation requires a keyed summary state"));
        }
        if output.fields.len() <= input.fields.len() {
            return Err(invalid("invalid keyed evaluation shape"));
        }
        if state + 1 != input.fields.len()
            || output.fields[..state] != input.fields[..state]
            || output.fields.last().unwrap().dtype != SummaryFamilyType::Plain(DataType::Float64)
        {
            return Err(invalid(
                "keyed evaluation must preserve partitions and return a Float64 score",
            ));
        }
        crate::summaries::capability::validate_schema(&output)?;
        Ok(Self {
            kind: Kind::KeyedEvaluation { state, k },
            inputs: vec![input],
            output,
        })
    }
    /// One summary state per group, updated from the value of one input
    /// column per row (`time` orders counter samples): an exact aggregate,
    /// a quantile/distinct sketch, or an unkeyed frequency sketch (UnivMon)
    /// over that column's values. `parameters` is the sketch's θ (`None`
    /// for an exact aggregate).
    pub fn per_group_summary_build(
        input: SchemaRef,
        family: SummaryFamilyType,
        parameters: Option<SketchParams>,
        value: usize,
        time: Option<usize>,
        groups: Vec<usize>,
    ) -> Result<Self, Error> {
        crate::capability::validate_native_family(&family)?;
        validate_groups(&input, &groups)?;
        if !accepts_update_type(&family, plain(&input, value)?.0) {
            return Err(invalid("summary update type is unsupported by its family"));
        }
        if let Some(time) = time {
            if plain(&input, time)? != (&DataType::Timestamp, false) {
                return Err(invalid("summary time column must be a timestamp"));
            }
        }
        if time.is_none()
            && matches!(
                family,
                SummaryFamilyType::ExactAggregate(kind, _) if kind.tracks_counter_increase()
            )
        {
            return Err(invalid("counter summary requires a timestamp column"));
        }
        crate::capability::validate_summary_kernel(
            &family,
            parameters.as_ref(),
            &SummaryUpdate::column(ColumnRef::SampleValue),
        )
        .map_err(Error::Invalid)?;
        let mut fields = groups
            .iter()
            .map(|&i| input.fields[i].clone())
            .collect::<Vec<_>>();
        fields.push(SummaryField {
            name: "state".into(),
            dtype: family.clone(),
            nullable: false,
        });
        Ok(Self {
            kind: Kind::PerGroupSummaryBuild {
                family,
                parameters,
                value,
                time,
                groups,
                filter: None,
                emit_empty_global: false,
                nan_ranked_last: false,
            },
            inputs: vec![input],
            output: schema(fields),
        })
    }
    /// With `nan_ranked_last`, a per-group build ranks a NaN value above
    /// every number in a quantile sketch, as SQL's `percentile_cont` ranks
    /// it over a relation's rows; otherwise below every number, as PromQL
    /// does. Any other operator is returned as it is.
    pub fn with_nan_ranked_last(mut self, nan_ranked_last: bool) -> Self {
        if let Kind::PerGroupSummaryBuild {
            nan_ranked_last: slot,
            ..
        } = &mut self.kind
        {
            *slot = nan_ranked_last;
        }
        self
    }
    pub fn summary_merge(
        input: SchemaRef,
        state: usize,
        groups: Vec<usize>,
    ) -> Result<Self, Error> {
        validate_groups(&input, &groups)?;
        crate::capability::validate_native_family(&field(&input, state)?.dtype)?;
        if matches!(field(&input, state)?.dtype, SummaryFamilyType::Plain(_)) {
            return Err(invalid("summary state required"));
        }
        let mut fields = groups
            .iter()
            .map(|&i| input.fields[i].clone())
            .collect::<Vec<_>>();
        fields.push(input.fields[state].clone());
        Ok(Self {
            kind: Kind::SummaryMerge {
                state,
                groups,
                emit_empty_global: false,
                parameters: None,
                seal_output: false,
            },
            inputs: vec![input],
            output: schema(fields),
        })
    }
    /// Read `statistic` from each state in column `state` of `input`, read
    /// as `read_as`: the value replaces the state column, typed by the
    /// statistic's one definition
    /// ([`SketchStatistic::output_type`](planner_types::summary_type::SketchStatistic::output_type)).
    /// A count read into a column (Int64) is the estimate made whole
    /// ([`whole_estimate`]).
    pub fn sketch_evaluation(
        input: SchemaRef,
        state: usize,
        statistic: planner_types::summary_type::SketchStatistic,
        read_as: planner_types::summary_type::ReadoutValue,
    ) -> Result<Self, Error> {
        let family = &field(&input, state)?.dtype;
        crate::capability::validate_native_family(family)?;
        crate::capability::validate_sketch_evaluation(family, &statistic)?;
        let result_type = statistic.output_type(read_as);
        if !matches!(result_type, DataType::Float64 | DataType::Int64) {
            return Err(invalid("a sketch evaluation reads a number"));
        }
        let mut fields = input.fields.clone();
        fields[state] = result_field("value", result_type, false);
        Ok(Self {
            kind: Kind::Evaluation {
                state,
                query: SummaryEvaluation::Sketch(statistic),
                read_as: Some(read_as),
            },
            inputs: vec![input],
            output: schema(fields),
        })
    }

    /// Read `evaluation` from each exact state in column `state` of
    /// `input`: a count is Int64, any other value Float64
    /// ([`Self::with_whole_exact_value`] types a sum, min or max Int64).
    pub fn exact_evaluation(
        input: SchemaRef,
        state: usize,
        evaluation: crate::summary_kernels::exact::ExactEvaluation,
    ) -> Result<Self, Error> {
        use planner_types::summary_type::ExactKind;
        let family = &field(&input, state)?.dtype;
        crate::capability::validate_native_family(family)?;
        crate::capability::validate_exact_evaluation(family, &evaluation)?;
        let mut fields = input.fields.clone();
        let result_type = match fields[state].dtype {
            SummaryFamilyType::ExactAggregate(ExactKind::Count, _) => DataType::Int64,
            _ => DataType::Float64,
        };
        // A state-only row represents the global population. Its extrema may
        // be empty, just like an ordinary ungrouped MIN/MAX aggregate.
        let nullable = fields.len() == 1
            && matches!(
                fields[state].dtype,
                SummaryFamilyType::ExactAggregate(ExactKind::Min | ExactKind::Max, _)
            );
        fields[state] = result_field("value", result_type, nullable);
        Ok(Self {
            kind: Kind::Evaluation {
                state,
                query: SummaryEvaluation::Exact(evaluation),
                read_as: None,
            },
            inputs: vec![input],
            output: schema(fields),
        })
    }
}
/// Whether a per-group build of `family` takes values of `dtype`: every
/// family takes Float64; an exact count any type (it counts values); an
/// exact sum, min or max also Int64 (SQL integer columns; each value as its
/// exact Float64, refused beyond ±2^53); a sketch also takes Int64 (a numeric sketch as its exact Float64, a
/// distinct count as an integer item); a distinct count (KMV, HLL) also
/// takes Utf8, and UnivMon Utf8 and Bool.
fn accepts_update_type(family: &SummaryFamilyType, dtype: &DataType) -> bool {
    use planner_types::summary_type::{ExactKind, SketchAlgorithm as A};
    let SummaryFamilyType::Sketch(kind) = family else {
        return match family {
            SummaryFamilyType::ExactAggregate(ExactKind::Count, _) => true,
            SummaryFamilyType::ExactAggregate(
                ExactKind::Sum | ExactKind::Min | ExactKind::Max,
                _,
            ) => matches!(dtype, DataType::Float64 | DataType::Int64),
            _ => *dtype == DataType::Float64,
        };
    };
    match dtype {
        DataType::Float64 | DataType::Int64 => true,
        DataType::Utf8 => matches!(kind, A::KMV | A::HLL | A::UnivMon),
        DataType::Bool => kind == &A::UnivMon,
        _ => false,
    }
}

impl Operator {
    /// This exact SUM, MIN or MAX evaluation ([`Self::exact_evaluation`] of an
    /// exact family) with an Int64 value, as SQL types the aggregate of an
    /// Int64 column. Execution refuses a sum outside Int64, and a min or max
    /// that is not a whole number within ±2^53 (beyond it the state's
    /// Float64 is not exact).
    pub fn with_whole_exact_value(mut self) -> Result<Self, Error> {
        use planner_types::summary_type::ExactKind;
        let Kind::Evaluation {
            state,
            query: SummaryEvaluation::Exact(evaluation),
            ..
        } = &self.kind
        else {
            return Err(invalid("a whole exact value requires an exact evaluation"));
        };
        if !matches!(
            evaluation.statistic,
            ExactKind::Sum | ExactKind::Min | ExactKind::Max
        ) {
            return Err(invalid("a whole exact value requires a sum, min or max"));
        }
        let mut fields = self.output.fields.clone();
        let nullable = fields[*state].nullable;
        fields[*state] = result_field("value", DataType::Int64, nullable);
        self.output = schema(fields);
        Ok(self)
    }
}

/// A count estimate of `kind` from a state of `family`, read into an Int64
/// column, made whole.
///
/// - A `Total` or an item's frequency (`ItemFrequency`) from a Count-Min or
///   a HydraCms is floored. These never underestimate a count of integer
///   weights: a Count-Min's point or total is a minimum over its rows'
///   counters, each at least the true count, and HydraCms's point is the
///   median of its rows' Count-Min estimates (with an even number of rows
///   the mean of the two middle ones, whose floor is at least the lower
///   one). With integer weights the floor stays at or above the true count
///   and within the bound. With fractional weights the true count need not
///   be whole, and the floor can fall below it (a true 2.5 reads 2).
/// - Every other estimate is rounded to the nearest whole number: a signed
///   sketch's frequency (a Count Sketch, a UnivMon), which can be off either
///   way, a distinct count, the values above a threshold. Its error grows
///   from `b` to at most `b + 0.5`. An exact count (a UnivMon's `Total`) is
///   already whole, and rounding leaves it unchanged.
///
/// A value that is not a finite number in 0..2^53 once made whole is refused.
pub(super) fn whole_estimate(
    value: f64,
    kind: planner_types::summary_type::StatisticKind,
    family: &SummaryFamilyType,
) -> Result<i64, Error> {
    use planner_types::summary_type::{SketchAlgorithm, StatisticKind};
    let never_underestimates =
        matches!(
            family,
            SummaryFamilyType::Sketch(
                SketchAlgorithm::CountMinSketch | SketchAlgorithm::HydraCountMinSketch
            )
        ) && matches!(kind, StatisticKind::Total | StatisticKind::ItemFrequency);
    let whole = match never_underestimates {
        true => value.floor(),
        false => value.round(),
    };
    if !(0.0..9.007_199_254_740_992e15).contains(&whole) {
        return Err(Error::Operator(format!(
            "{family:?} {kind:?} estimate {value} is not a count in 0..2^53: it is negative, \
             too large or not a number"
        )));
    }
    Ok(whole as i64)
}

pub(super) fn execute<'a>(
    operator: &'a Operator,
    mut inputs: Vec<Input<'a, Batch>>,
    context: RunContext,
) -> Result<OutputStream<'a, Batch>, Error> {
    let range_ms = operator.evaluation_range(&context)?;
    let output = operator.output.clone();
    let input_schema = operator.inputs[0].clone();
    let input = inputs.pop().ok_or_else(|| invalid("input missing"))?;
    match &operator.kind {
        Kind::PerGroupSummaryBuild {
            family,
            parameters,
            value,
            time,
            groups,
            filter,
            emit_empty_global,
            nan_ranked_last,
        } => Ok(futures::stream::once(async move {
            build_per_group_summary(
                input,
                PerGroupBuild {
                    family,
                    parameters: parameters.as_ref(),
                    value: *value,
                    time: *time,
                    groups,
                    filter: filter.as_deref(),
                    emit_empty_global: *emit_empty_global,
                    nan_ranked_last: *nan_ranked_last,
                },
                &input_schema,
                &output,
                &context,
            )
            .await
        })
        .boxed_local()),
        Kind::PerGroupKeyedSummaryBuild {
            family,
            parameters,
            items,
            row_weight,
            groups,
            filter,
        } => Ok(futures::stream::once(async move {
            build_per_group_keyed_summary(
                input,
                KeyedBuild {
                    family,
                    parameters: parameters.as_ref(),
                    items,
                    row_weight: *row_weight,
                    groups,
                    filter: filter.as_deref(),
                },
                &input_schema,
                &output,
                &context,
            )
            .await
        })
        .boxed_local()),
        Kind::AllGroupsSummaryBuild {
            family,
            parameters,
            item,
            row_weight,
            groups,
            filter,
        } => Ok(futures::stream::once(async move {
            build_all_groups_summary(
                input,
                AllGroupsBuild {
                    family,
                    parameters: parameters.as_ref(),
                    item: *item,
                    row_weight: *row_weight,
                    groups,
                    filter: filter.as_deref(),
                },
                &input_schema,
                &output,
                &context,
            )
            .await
        })
        .boxed_local()),
        Kind::KeyedEvaluation { state, k } => Ok(input
            .map(move |batch| keyed_evaluation(&*batch?, *state, *k, &output))
            .boxed_local()),
        Kind::Evaluation { state, query, .. } => Ok(input
            .map(move |batch| evaluate_states(&*batch?, *state, query, range_ms, &output))
            .boxed_local()),
        _ => unreachable!(),
    }
}
pub(super) fn execute_merge<'a>(
    operator: &'a Operator,
    mut inputs: Vec<Input<'a, Batch>>,
    context: RunContext,
) -> Result<OutputStream<'a, Batch>, Error> {
    let output = operator.output.clone();
    let input_schema = operator.inputs[0].clone();
    let input = inputs.pop().ok_or_else(|| invalid("input missing"))?;
    Ok(futures::stream::once(async move {
        let Kind::SummaryMerge {
            state,
            groups,
            emit_empty_global,
            parameters,
            seal_output,
        } = &operator.kind
        else {
            unreachable!()
        };
        merge_summary(
            input,
            *state,
            groups,
            MergeOutput {
                empty_global: emit_empty_global.then_some(parameters.as_ref()),
                seal: *seal_output,
            },
            &input_schema,
            &output,
            &context,
        )
        .await
    })
    .boxed_local())
}

/// The rows a summary build's filter keeps: only a true predicate does, as
/// with SQL `FILTER (WHERE …)`. `None` keeps every row.
fn filter_mask(filter: Option<&Expression>, batch: &Batch) -> Result<Option<BooleanArray>, Error> {
    filter
        .map(|filter| {
            let mask = filter.evaluate_batch(batch, &DataType::Bool)?;
            mask.as_any()
                .downcast_ref::<BooleanArray>()
                .cloned()
                .ok_or_else(|| invalid("summary filter must be boolean"))
        })
        .transpose()
}

fn kept(mask: &Option<BooleanArray>, row: usize) -> bool {
    mask.as_ref()
        .is_none_or(|mask| mask.is_valid(row) && mask.value(row))
}

/// The output batch of a build or merge: the groups' labels in key order,
/// then their states.
fn grouped_states(
    table: &GroupTable,
    states: StateColumn,
    input: &SchemaRef,
    output: &SchemaRef,
) -> Result<Batch, Error> {
    let order = table.groups_in_key_order();
    let mut arrays = table.label_arrays(input, &order)?;
    let mut columns = vec![None; arrays.len()];
    arrays.push(Arc::new(UInt32Array::from(order.clone())));
    columns.push(Some(Arc::new(states)));
    Batch::from_parts(output.clone(), arrays, columns, order.len())
}

/// A `PerGroupSummaryBuild`'s parameters.
struct PerGroupBuild<'a> {
    family: &'a SummaryFamilyType,
    /// θ (`None` for an exact family).
    parameters: Option<&'a SketchParams>,
    value: usize,
    time: Option<usize>,
    groups: &'a [usize],
    filter: Option<&'a Expression>,
    /// Whether an empty input still has the global group (SQL; not PromQL):
    /// the kind's `emit_empty_global`.
    emit_empty_global: bool,
    /// The kind's `nan_ranked_last`.
    nan_ranked_last: bool,
}

/// The groups of a per-group build and their states, updated row by row
/// through the family's [`StateColumnUpdater`]; a run-local [`GroupTable`]
/// numbers the groups.
struct BuiltGroups<'a> {
    build: &'a PerGroupBuild<'a>,
    /// The build's filter at the run's evaluation time.
    filter: Option<&'a Expression>,
    input_schema: &'a SchemaRef,
    table: GroupTable,
    updater: StateColumnUpdater,
    workspace: Workspace,
}

impl BuiltGroups<'_> {
    fn charge(&mut self) -> Result<(), Error> {
        self.workspace
            .set_bytes(self.updater.memory_bytes() + self.table.memory_bytes())
    }
}

impl OpenGroups for BuiltGroups<'_> {
    // Memory is checked after each chunk's new groups, so one large batch
    // cannot overshoot the limit by more than a chunk's states.
    const ROWS_AT_ONCE: usize = ROWS_PER_CHUNK;

    fn fold(&mut self, batch: &Batch) -> Result<(), Error> {
        let build = self.build;
        let groups = self.table.group_ids(batch)?;
        self.updater.ensure_groups(self.table.len())?;
        self.charge()?;
        let updater = &mut self.updater;
        let mask = filter_mask(self.filter, batch)?;
        let times = build.time.map(|time| {
            timestamp_array(batch.column(time))
                .expect("summary time columns are timestamps")
                .clone()
        });
        let time_at = |row: usize| times.as_ref().map_or(0, |times| times.value(row));
        let values = batch.column(build.value);
        if let Some(values) = float64_array(values) {
            for (row, &group) in groups.iter().enumerate() {
                // SQL aggregates ignore NULL samples while retaining the group.
                if !kept(&mask, row) || values.is_null(row) {
                    continue;
                }
                updater.update(group, values.value(row), time_at(row))?;
            }
        } else if let Some(values) = values.as_any().downcast_ref::<arrow::array::Int64Array>() {
            // Int64 ids or numbers, without decoding the column.
            for (row, &group) in groups.iter().enumerate() {
                if !kept(&mask, row) || values.is_null(row) {
                    continue;
                }
                updater.update_value(group, &Value::Int64(values.value(row)), time_at(row))?;
            }
        } else {
            // Typed values: Utf8 items of a distinct count (KMV, HLL)
            // or of UnivMon, and Bool items of UnivMon.
            let SummaryFamilyType::Plain(dtype) = &self.input_schema.fields[build.value].dtype
            else {
                return Err(invalid("summary values are plain"));
            };
            let values =
                crate::arrow_columns::decode(values.as_ref(), dtype, ColumnDepth::BatchColumn);
            for (row, &group) in groups.iter().enumerate() {
                if !kept(&mask, row) || matches!(values[row], Value::Null) {
                    continue;
                }
                updater.update_value(group, &values[row], time_at(row))?;
            }
        }
        self.charge()
    }

    fn append(&mut self, other: Self) -> Result<(), Error> {
        self.table.append(other.table)?;
        self.updater.append(other.updater);
        drop(other.workspace);
        self.charge()
    }
}

/// One state per group ([`BuiltGroups`]).
async fn build_per_group_summary(
    input: Input<'_, Batch>,
    build: PerGroupBuild<'_>,
    input_schema: &SchemaRef,
    output: &SchemaRef,
    context: &RunContext,
) -> Result<Batch, Error> {
    // `now()` in the filter is this run's evaluation time.
    let filter = build
        .filter
        .map(|filter| filter.at_evaluation_time(context));
    let new_updater = || {
        let updater = StateColumnUpdater::new(build.family, build.parameters)?
            .with_nan_ranked_last(build.nan_ranked_last);
        Ok(match context.max_out_of_order_ms() {
            Some(max_out_of_order_ms) => updater.with_max_out_of_order_ms(max_out_of_order_ms),
            None => updater,
        })
    };
    let new = |parts| {
        let mut groups = BuiltGroups {
            build: &build,
            filter: filter.as_deref(),
            input_schema,
            table: GroupTable::new(build.groups.to_vec()).split_over(parts),
            updater: new_updater()?,
            workspace: Workspace::new(context)?,
        };
        // A global SQL aggregate has one row over no input rows; a PromQL
        // aggregation of an empty vector produces no sample.
        if build.groups.is_empty() && build.emit_empty_global {
            groups.table.add_empty_group()?;
            groups.updater.add_group()?;
            groups.charge()?;
        }
        Ok(groups)
    };
    let splittable = new_updater()?.groups_are_independent();
    let groups = fold_by_group(input, build.groups, splittable, context, new).await?;
    grouped_states(&groups.table, groups.updater.seal(), input_schema, output)
}

/// A `PerGroupKeyedSummaryBuild`'s parameters.
struct KeyedBuild<'a> {
    family: &'a SummaryFamilyType,
    /// θ.
    parameters: Option<&'a SketchParams>,
    items: &'a [usize],
    row_weight: RowWeight,
    groups: &'a [usize],
    filter: Option<&'a Expression>,
}

/// The weight each row adds in a keyed build.
enum RowWeights {
    /// The same weight for every row.
    Constant(NonZeroU32),
    /// Each row's weight column value; NULL adds nothing.
    Column(Vec<Value>),
}

impl RowWeights {
    fn of(batch: &Batch, row_weight: RowWeight) -> Self {
        match row_weight {
            RowWeight::Constant(weight) => Self::Constant(weight),
            RowWeight::Column(column) => {
                let SummaryFamilyType::Plain(dtype) = &batch.schema().fields[column].dtype else {
                    unreachable!("validated weight column")
                };
                Self::Column(crate::arrow_columns::decode(
                    batch.column(column).as_ref(),
                    dtype,
                    ColumnDepth::BatchColumn,
                ))
            }
        }
    }
}

/// The decoded values of `columns` of `batch`, column by column.
fn decoded_columns(batch: &Batch, columns: &[usize]) -> Vec<Vec<Value>> {
    columns
        .iter()
        .map(|&column| {
            let SummaryFamilyType::Plain(dtype) = &batch.schema().fields[column].dtype else {
                unreachable!("validated item column")
            };
            crate::arrow_columns::decode(
                batch.column(column).as_ref(),
                dtype,
                ColumnDepth::BatchColumn,
            )
        })
        .collect()
}

/// One keyed state per group: each kept row adds its weight to the tuple of
/// its item values in its group's state.
async fn build_per_group_keyed_summary(
    mut input: Input<'_, Batch>,
    build: KeyedBuild<'_>,
    input_schema: &SchemaRef,
    output: &SchemaRef,
    context: &RunContext,
) -> Result<Batch, Error> {
    // `now()` in the filter is this run's evaluation time.
    let filter = build
        .filter
        .map(|filter| filter.at_evaluation_time(context));
    let mut table = GroupTable::new(build.groups.to_vec());
    let mut updater = StateColumnUpdater::new(build.family, build.parameters)?;
    let mut work = Cooperative::new(context);
    let mut workspace = Workspace::new(context)?;
    let mut items = Vec::with_capacity(build.items.len());
    while let Some(whole) = input.next().await {
        let whole = whole?;
        for batch in row_chunks(&whole) {
            let groups = table.group_ids(&batch)?;
            updater.ensure_groups(table.len())?;
            workspace.set_bytes(updater.memory_bytes() + table.memory_bytes())?;
            let mask = filter_mask(filter.as_deref(), &batch)?;
            let weights = RowWeights::of(&batch, build.row_weight);
            let columns = decoded_columns(&batch, build.items);
            for (row, &group) in groups.iter().enumerate() {
                if !kept(&mask, row) {
                    continue;
                }
                let weight = match &weights {
                    RowWeights::Constant(weight) => f64::from(weight.get()),
                    RowWeights::Column(values) => match &values[row] {
                        Value::Null => continue,
                        weight => keyed_weight(weight)?,
                    },
                };
                items.clear();
                // The kernel keys epoch-millisecond timestamps as Int64.
                items.extend(columns.iter().map(|column| match &column[row] {
                    Value::Timestamp(time) => Value::Int64(*time),
                    value => value.clone(),
                }));
                updater.update_item(group, &items, weight)?;
            }
            work.checkpoint_rows(batch.num_rows()).await?;
            workspace.set_bytes(updater.memory_bytes() + table.memory_bytes())?;
        }
    }
    grouped_states(&table, updater.seal(), input_schema, output)
}

/// An `AllGroupsSummaryBuild`'s parameters.
struct AllGroupsBuild<'a> {
    family: &'a SummaryFamilyType,
    /// θ: the Hydra grid's sizes.
    parameters: Option<&'a SketchParams>,
    item: usize,
    row_weight: RowWeight,
    groups: &'a [usize],
    filter: Option<&'a Expression>,
}

/// One HydraCms grid shared by all groups; each group's state reads its own
/// part of it, named by an injective encoding of its typed key.
async fn build_all_groups_summary(
    mut input: Input<'_, Batch>,
    build: AllGroupsBuild<'_>,
    input_schema: &SchemaRef,
    output: &SchemaRef,
    context: &RunContext,
) -> Result<Batch, Error> {
    // `now()` in the filter is this run's evaluation time.
    let filter = build
        .filter
        .map(|filter| filter.at_evaluation_time(context));
    use crate::summary_kernels::HydraCmsGroup;
    use crate::AggregateCore;
    let mut grid =
        crate::factory::create_hydra_cms(build.family, build.parameters).map_err(Error::Invalid)?;
    let grid_bytes = grid.approx_memory_bytes();
    let mut workspace = Workspace::new(context)?;
    workspace.set_bytes(grid_bytes)?;
    let mut work = Cooperative::new(context);
    let mut table = GroupTable::new(build.groups.to_vec());
    // Each group's Hydra subpopulation name.
    let mut names: Vec<String> = Vec::new();
    let mut name_bytes = 0;
    while let Some(whole) = input.next().await {
        let whole = whole?;
        for batch in row_chunks(&whole) {
            let groups = table.group_ids(&batch)?;
            for group in names.len()..table.len() {
                let key = (0..build.groups.len())
                    .map(|index| table.label(group as u32, index).clone())
                    .collect::<Vec<_>>();
                let name = crate::summary_kernels::hydra_cms::hydra_group_name(&key)?;
                name_bytes += name.len();
                names.push(name);
            }
            workspace.set_bytes(grid_bytes + table.memory_bytes() + name_bytes)?;
            let mask = filter_mask(filter.as_deref(), &batch)?;
            let weights = RowWeights::of(&batch, build.row_weight);
            let items = decoded_columns(&batch, &[build.item]).remove(0);
            for (row, &group) in groups.iter().enumerate() {
                if !kept(&mask, row) {
                    continue;
                }
                let weight = match &weights {
                    RowWeights::Constant(weight) => {
                        i32::try_from(weight.get()).expect("validated HydraCms constant weight")
                    }
                    RowWeights::Column(values) => match &values[row] {
                        Value::Null => continue,
                        weight => crate::summary_kernels::hydra_cms::hydra_weight(weight)?,
                    },
                };
                let item = crate::summary_kernels::hydra_cms::hydra_item(&items[row])?;
                grid.count(&names[group as usize], &item, weight)
                    .map_err(|e| Error::Operator(e.to_string()))?;
            }
            work.checkpoint_rows(batch.num_rows()).await?;
        }
    }
    let grid = Arc::new(grid);
    let states = names
        .into_iter()
        .map(|group| {
            Arc::new(HydraCmsGroup {
                grid: grid.clone(),
                group,
            }) as Arc<dyn AggregateCore>
        })
        .collect();
    grouped_states(
        &table,
        StateColumn::from_objects(build.family.clone(), states),
        input_schema,
        output,
    )
}

/// The state indices of a summary column: row `i`'s state is `indices[i]`.
fn state_indices(batch: &Batch, state: usize) -> Result<(&StateColumn, &UInt32Array), Error> {
    let states = batch
        .state_column(state)
        .ok_or_else(|| invalid("summary value required"))?;
    let indices = batch
        .column(state)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .expect("summary columns hold state indices");
    Ok((states, indices))
}

/// What a `SummaryMerge` outputs beyond the merged states.
#[derive(Clone, Copy)]
struct MergeOutput<'a> {
    /// `Some` of the states' θ: one empty state when there is no input
    /// state, as a global SQL aggregate has one row over no input rows.
    empty_global: Option<Option<&'a SketchParams>>,
    /// Whether the merged states are a stored level's windows, sealed as a
    /// chain seals its own.
    seal: bool,
}

/// Merge the states of each group across all input rows, as `shape` says.
async fn merge_summary(
    mut input: Input<'_, Batch>,
    state_column: usize,
    groups: &[usize],
    shape: MergeOutput<'_>,
    input_schema: &SchemaRef,
    output: &SchemaRef,
    context: &RunContext,
) -> Result<Batch, Error> {
    use crate::summaries::state_column::StateStorage;
    use crate::summary_kernels::exact::ScalarState;
    let family = &input_schema.fields[state_column].dtype;
    // Every family but the counter merges in any order: fold the input
    // batch by batch, holding one batch at a time. Counter states join
    // consecutive windows pairwise, in time order, so they are collected
    // and ordered first (stored counter records are mapped, not copied).
    if SummaryTypeCapability::of(family).merge_inputs != Some(MergeInputRule::DisjointInTime) {
        return merge_summary_streaming(
            input,
            state_column,
            groups,
            shape,
            input_schema,
            output,
            context,
        )
        .await;
    }
    let mut batches = Vec::new();
    let mut reservations = Vec::new();
    while let Some(batch) = input.next().await {
        let batch = batch?;
        reservations.push(context.reserve(batch.memory_bytes())?);
        batches.push((*batch).clone());
    }
    let mut table = GroupTable::new(groups.to_vec());
    let mut work = Cooperative::new(context);
    // Every input row: its batch, its row, its group.
    let mut entries = Vec::new();
    for (index, batch) in batches.iter().enumerate() {
        let ids = table.group_ids(batch)?;
        entries.extend(
            ids.into_iter()
                .enumerate()
                .map(|(row, group)| (index, row, group)),
        );
    }
    if let (true, Some(parameters)) = (entries.is_empty(), shape.empty_global) {
        return empty_global_state(&mut table, family, parameters, input_schema, output);
    }
    let columns = batches
        .iter()
        .map(|batch| state_indices(batch, state_column))
        .collect::<Result<Vec<_>, _>>()?;
    let state_of = |(batch, row, _): (usize, usize, u32)| {
        let (states, indices) = columns[batch];
        (states, indices.value(row) as usize)
    };
    // Counter states (the only family this path merges) join consecutive
    // windows pairwise, which is exact only in time order: order the inputs
    // by their window start.
    entries.sort_by_cached_key(|&entry| {
        let (states, index) = state_of(entry);
        match states.storage() {
            StateStorage::Exact(records) => records.get(index).earliest_sample_ms(),
            _ => states
                .state(index)
                .as_any()
                .downcast_ref::<crate::summary_kernels::exact::ExactAccumulator>()
                .and_then(|state| state.earliest_sample_ms()),
        }
    });
    let all_exact = columns
        .iter()
        .all(|(states, _)| matches!(states.storage(), StateStorage::Exact(_)));
    if all_exact {
        // Exact records merge in place, one fixed-size record per group.
        let mut merged: Vec<Option<ScalarState>> = vec![None; table.len()];
        let mut workspace = Workspace::new(context)?;
        workspace.set_bytes(
            merged.len() * std::mem::size_of::<Option<ScalarState>>() + table.memory_bytes(),
        )?;
        for chunk in entries.chunks(ROWS_PER_CHUNK) {
            for &entry in chunk {
                let (states, index) = state_of(entry);
                let StateStorage::Exact(records) = states.storage() else {
                    unreachable!("all exact")
                };
                fold_record(&mut merged[entry.2 as usize], records.get(index))?;
            }
            work.checkpoint_rows(chunk.len()).await?;
        }
        let records = merged
            .into_iter()
            .map(|record| record.expect("every group has a row"))
            .collect();
        return grouped_states(
            &table,
            StateColumn::from_exact(family.clone(), records),
            input_schema,
            output,
        );
    }
    // Kernel-object states merged per group, in `entries` order. A state
    // passed through unchanged keeps its input's held-outside-the-run bit
    // (a stored state is shared by pointer, not charged again); a merged
    // state is new.
    let mut merger = ObjectMerger::new(table.memory_bytes(), context)?;
    for &entry in &entries {
        work.checkpoint().await?;
        let (states, index) = state_of(entry);
        // Counter states are records or objects, never mapped sketches: no
        // KLL accumulator is seeded here.
        merger.add(states, index, entry.2 as usize, table.len(), &|| Ok(0))?;
    }
    grouped_states(
        &table,
        StateColumn::from_objects_of(family.clone(), merger.finish()),
        input_schema,
        output,
    )
}

/// Folds exact `record` into a group's merged record `slot`.
fn fold_record(
    slot: &mut Option<crate::summary_kernels::exact::ScalarState>,
    record: crate::summary_kernels::exact::ScalarState,
) -> Result<(), Error> {
    *slot = Some(match slot.take() {
        None => record,
        Some(existing) => existing
            .merge(&record)
            .map_err(|e| Error::Operator(e.to_string()))?,
    });
    Ok(())
}

/// A global SQL aggregate's one row over no input rows: one empty state of
/// `family` with θ `parameters`, the only group of `table`.
fn empty_global_state(
    table: &mut GroupTable,
    family: &SummaryFamilyType,
    parameters: Option<&SketchParams>,
    input_schema: &SchemaRef,
    output: &SchemaRef,
) -> Result<Batch, Error> {
    table.add_empty_group()?;
    let mut updater = StateColumnUpdater::new(family, parameters)?;
    updater.add_group()?;
    grouped_states(table, updater.seal(), input_schema, output)
}

/// The input pair of a merged Hydra grid, kept so their addresses stay
/// unique while they key the memo, and the merged grid.
type GridPair = (
    Arc<crate::summary_kernels::HydraCms>,
    Arc<crate::summary_kernels::HydraCms>,
    Arc<crate::summary_kernels::HydraCms>,
);

/// The memory of an [`ObjectMerger`].
struct MergerMemory {
    reservation: crate::runtime::Reservation,
    /// Bytes the merger holds between merges.
    retained: usize,
    /// The most bytes one merge needed while it ran.
    room: usize,
}

impl MergerMemory {
    /// Reserves the bytes retained and room for a merge that needs `room`
    /// more. The most room a merge needed stays reserved: merges into
    /// states that no longer grow then leave the run's count alone, which
    /// the threads of a split merge would otherwise contend for.
    fn charge(&mut self, room: usize) -> Result<(), Error> {
        self.room = self.room.max(room);
        let bytes = self.retained.checked_add(self.room);
        self.reservation.resize(bytes.ok_or(Error::MemoryLimit)?)
    }
}

/// Kernel-object states merged per group, one input state at a time.
struct ObjectMerger {
    merged: Vec<Option<(Arc<dyn crate::AggregateCore>, bool)>>,
    memory: MergerMemory,
    /// States shared by several groups (Hydra grids) are reserved once each.
    shared: BTreeMap<usize, usize>,
    grids: BTreeMap<(usize, usize), GridPair>,
}

impl ObjectMerger {
    /// A merger holding a group table of `table_memory_bytes`.
    fn new(table_memory_bytes: usize, context: &RunContext) -> Result<Self, Error> {
        Ok(Self {
            merged: Vec::new(),
            memory: MergerMemory {
                reservation: context.reserve(table_memory_bytes)?,
                retained: table_memory_bytes,
                room: 0,
            },
            shared: BTreeMap::new(),
            grids: BTreeMap::new(),
        })
    }

    /// The group table grew to `table_memory_bytes`.
    fn table_grew(&mut self, old_bytes: usize, table_memory_bytes: usize) -> Result<(), Error> {
        self.memory.retained = self
            .memory
            .retained
            .saturating_sub(old_bytes)
            .checked_add(table_memory_bytes)
            .ok_or(Error::MemoryLimit)?;
        self.memory.charge(0)
    }

    /// Adds the merged states of `other`, whose group `g` is this merger's
    /// group `ours + g`; the two have `ours` and `theirs` groups.
    fn append(&mut self, other: Self, ours: usize, theirs: usize) -> Result<(), Error> {
        let mut merged = other.merged;
        // Shorter when the last groups hold exact records only.
        self.merged.resize(ours, None);
        merged.resize(theirs, None);
        self.merged.extend(merged);
        self.memory.retained = self
            .memory
            .retained
            .checked_add(other.memory.retained)
            .ok_or(Error::MemoryLimit)?;
        drop(other.memory);
        self.memory.charge(0)
    }

    /// Merges state `index` of `states` into group `group` (of `group_count`
    /// so far). `seed` is the group's seed for a KLL accumulator built from
    /// a mapped state, so the merge is the same on every run.
    fn add(
        &mut self,
        states: &StateColumn,
        index: usize,
        group: usize,
        group_count: usize,
        seed: &dyn Fn() -> Result<u64, Error>,
    ) -> Result<(), Error> {
        use crate::summaries::state_column::StateStorage;
        use crate::summary_kernels::HydraCmsGroup;
        if self.merged.len() < group_count {
            self.merged.resize(group_count, None);
        }
        // A mapped state is folded into the group's accumulator where it is
        // stored: the accumulator is the only allocation.
        if let StateStorage::Mapped(mapped) = states.storage() {
            let slot = &mut self.merged[group];
            let Some((existing, existing_held_outside_run)) = slot else {
                let accumulator = mapped.accumulator(index, seed()?);
                self.memory.retained = self
                    .memory
                    .retained
                    .checked_add(accumulator.approx_memory_bytes() + 64)
                    .ok_or(Error::MemoryLimit)?;
                self.memory.charge(0)?;
                *slot = Some((accumulator, false));
                return Ok(());
            };
            // An accumulator shared with an input (passed through from an
            // owned column) is copied once, then merged into in place.
            if *existing_held_outside_run || Arc::strong_count(existing) != 1 {
                let owned: Arc<dyn crate::AggregateCore> = Arc::from(existing.clone_boxed_core());
                if !*existing_held_outside_run {
                    self.memory.retained = self
                        .memory
                        .retained
                        .saturating_sub(existing.approx_memory_bytes());
                }
                *existing = owned;
                *existing_held_outside_run = false;
                self.memory.retained = self
                    .memory
                    .retained
                    .checked_add(existing.approx_memory_bytes())
                    .ok_or(Error::MemoryLimit)?;
            }
            let old_bytes = existing.approx_memory_bytes();
            // Reserved before merging: a merge grows the accumulator by at
            // most the merged state's size.
            self.memory.charge(mapped.state_len(index))?;
            let accumulator = Arc::get_mut(existing).expect("the accumulator is the merger's own");
            mapped.merge_into(index, accumulator)?;
            self.memory.retained = self
                .memory
                .retained
                .saturating_sub(old_bytes)
                .checked_add(existing.approx_memory_bytes())
                .ok_or(Error::MemoryLimit)?;
            return self.memory.charge(0);
        }
        let state = states.state(index);
        let held_outside_run = states.state_held_outside_run(index);
        // A stored state, and the grid it shares, are held outside the run.
        if let Some((id, bytes)) = state.shared_state().filter(|_| !held_outside_run) {
            if self.shared.insert(id, bytes).is_none() {
                self.memory.retained = self
                    .memory
                    .retained
                    .checked_add(bytes)
                    .ok_or(Error::MemoryLimit)?;
                self.memory.charge(0)?;
            }
        }
        let slot = &mut self.merged[group];
        let Some((existing, existing_held_outside_run)) = slot else {
            // Passed through: its slot, and the state unless stored.
            let own_bytes = if held_outside_run {
                0
            } else {
                state.approx_memory_bytes()
            };
            self.memory.retained = self
                .memory
                .retained
                .checked_add(own_bytes + 64)
                .ok_or(Error::MemoryLimit)?;
            self.memory.charge(0)?;
            *slot = Some((state, held_outside_run));
            return Ok(());
        };
        // Whatever follows replaces the slot's state with a new one.
        let was_held_outside_run = std::mem::replace(existing_held_outside_run, false);
        if let (Some(left), Some(right)) = (
            existing.as_any().downcast_ref::<HydraCmsGroup>(),
            state.as_any().downcast_ref::<HydraCmsGroup>(),
        ) {
            if left.group != right.group {
                return Err(invalid("HydraCms merge requires the same group"));
            }
            let pair = (
                Arc::as_ptr(&left.grid) as usize,
                Arc::as_ptr(&right.grid) as usize,
            );
            let grid = match self.grids.entry(pair) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.get().2.clone(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let grid = Arc::new(
                        left.grid
                            .merge(&right.grid)
                            .map_err(|e| Error::Operator(e.to_string()))?,
                    );
                    let bytes = grid.approx_memory_bytes();
                    self.shared.insert(Arc::as_ptr(&grid) as usize, bytes);
                    self.memory.retained = self
                        .memory
                        .retained
                        .checked_add(bytes)
                        .ok_or(Error::MemoryLimit)?;
                    self.memory.charge(0)?;
                    entry
                        .insert((left.grid.clone(), right.grid.clone(), grid))
                        .2
                        .clone()
                }
            };
            *existing = Arc::new(HydraCmsGroup {
                grid,
                group: left.group.clone(),
            });
            return Ok(());
        }
        // A stored state was charged only its slot.
        let old_bytes = if was_held_outside_run {
            0
        } else {
            existing.approx_memory_bytes()
        };
        // Reserve an estimate for the replacement while both input states remain live.
        self.memory
            .charge(old_bytes.saturating_add(state.approx_memory_bytes()))?;
        *existing = Arc::from(
            existing
                .merge_with(state.as_ref())
                .map_err(|e| Error::Operator(e.to_string()))?,
        );
        self.memory.retained = self
            .memory
            .retained
            .checked_sub(old_bytes)
            .and_then(|n| n.checked_add(existing.approx_memory_bytes()))
            .ok_or(Error::MemoryLimit)?;
        self.memory.charge(0)
    }

    /// Each group's merged state so far, `None` for a group it merged none.
    fn finish_partial(mut self) -> Vec<Option<(Arc<dyn crate::AggregateCore>, bool)>> {
        std::mem::take(&mut self.merged)
    }

    /// Each group's merged state, with whether something outside the run
    /// holds it. A state the merge built (held by it alone) is shrunk: no
    /// further state merges into it, so it drops the room merges grew
    /// (a KLL's doubled item buffer and level slots).
    fn finish(self) -> Vec<(Arc<dyn crate::AggregateCore>, bool)> {
        self.merged
            .into_iter()
            .map(|state| {
                let (mut state, held_outside_run) = state.expect("every group has a row");
                if let Some(owned) = Arc::get_mut(&mut state) {
                    owned.shrink_to_fit();
                }
                (state, held_outside_run)
            })
            .collect()
    }
}

/// The groups of a merge whose states merge in any order: each input batch
/// is folded into the groups' states as it arrives and then dropped, so the
/// merge holds one input batch at a time plus its accumulators.
struct MergedGroups {
    state_column: usize,
    /// How many group columns the input has.
    key_columns: usize,
    family: SummaryFamilyType,
    table: GroupTable,
    /// Memory of `table` charged to `objects`.
    table_bytes: usize,
    /// Exact records merge in place, one record per group; a group with a
    /// keyed exact state (an object, not a record) merges as objects.
    exact: Vec<Option<crate::summary_kernels::exact::ScalarState>>,
    as_objects: Vec<bool>,
    /// The memory of `exact`.
    workspace: Workspace,
    objects: ObjectMerger,
}

impl MergedGroups {
    fn exact_family(&self) -> bool {
        matches!(self.family, SummaryFamilyType::ExactAggregate(..))
    }

    /// Charges the group table and the exact records.
    fn charge(&mut self) -> Result<(), Error> {
        let table_bytes = self.table.memory_bytes();
        self.objects.table_grew(self.table_bytes, table_bytes)?;
        self.table_bytes = table_bytes;
        if self.exact_family() {
            self.workspace.set_bytes(
                self.exact.len()
                    * std::mem::size_of::<Option<crate::summary_kernels::exact::ScalarState>>(),
            )?;
        }
        Ok(())
    }
}

impl OpenGroups for MergedGroups {
    const ROWS_AT_ONCE: usize = usize::MAX;

    fn fold(&mut self, batch: &Batch) -> Result<(), Error> {
        use crate::summaries::state_column::StateStorage;
        use crate::summary_kernels::exact::ExactAccumulator;
        let ids = self.table.group_ids(batch)?;
        let (states, indices) = state_indices(batch, self.state_column)?;
        self.exact.resize(self.table.len(), None);
        self.as_objects.resize(self.table.len(), false);
        self.charge()?;
        let exact_family = self.exact_family();
        let Self {
            table,
            exact,
            as_objects,
            objects,
            ..
        } = self;
        for (row, &group) in ids.iter().enumerate() {
            let (index, group) = (indices.value(row) as usize, group as usize);
            let seed = || group_seed(table, group as u32, self.key_columns);
            if !exact_family {
                objects.add(states, index, group, table.len(), &seed)?;
                continue;
            }
            let record = match states.storage() {
                StateStorage::Exact(records) => Some(records.get(index)),
                _ => states
                    .state(index)
                    .as_any()
                    .downcast_ref::<ExactAccumulator>()
                    .and_then(ExactAccumulator::scalar)
                    .cloned(),
            };
            match (record, as_objects[group]) {
                (Some(record), false) => fold_record(&mut exact[group], record)?,
                _ => {
                    // A keyed state: this group merges as objects from now
                    // on, starting from the records merged so far.
                    if !as_objects[group] {
                        as_objects[group] = true;
                        if let Some(record) = exact[group].take() {
                            let column = StateColumn::from_exact(self.family.clone(), vec![record]);
                            objects.add(&column, 0, group, table.len(), &seed)?;
                        }
                    }
                    objects.add(states, index, group, table.len(), &seed)?;
                }
            }
        }
        Ok(())
    }

    fn append(&mut self, other: Self) -> Result<(), Error> {
        let (ours, theirs) = (self.table.len(), other.table.len());
        self.objects.append(other.objects, ours, theirs)?;
        // `objects` now holds both tables' charges.
        self.table_bytes += other.table_bytes;
        self.table.append(other.table)?;
        self.exact.extend(other.exact);
        self.as_objects.extend(other.as_objects);
        drop(other.workspace);
        self.charge()
    }
}

/// [`merge_summary`] for a family that merges in any order
/// ([`MergedGroups`]).
async fn merge_summary_streaming(
    input: Input<'_, Batch>,
    state_column: usize,
    groups: &[usize],
    shape: MergeOutput<'_>,
    input_schema: &SchemaRef,
    output: &SchemaRef,
    context: &RunContext,
) -> Result<Batch, Error> {
    use crate::summary_kernels::exact::ExactAccumulator;
    let family = &input_schema.fields[state_column].dtype;
    let new = |parts| {
        Ok(MergedGroups {
            state_column,
            key_columns: groups.len(),
            family: family.clone(),
            table: GroupTable::new(groups.to_vec()).split_over(parts),
            table_bytes: 0,
            exact: Vec::new(),
            as_objects: Vec::new(),
            workspace: Workspace::new(context)?,
            objects: ObjectMerger::new(0, context)?,
        })
    };
    let splittable = !SummaryTypeCapability::shares_one_state_across_groups(family);
    let merged = fold_by_group(input, groups, splittable, context, new).await?;
    let exact_family = merged.exact_family();
    let MergedGroups {
        mut table,
        exact,
        as_objects,
        objects,
        ..
    } = merged;
    if table.len() == 0 {
        if let Some(parameters) = shape.empty_global {
            return empty_global_state(&mut table, family, parameters, input_schema, output);
        }
    }
    let states = if exact_family && !as_objects.contains(&true) {
        StateColumn::from_exact(
            family.clone(),
            exact
                .into_iter()
                .map(|record| record.expect("every group has a row"))
                .collect(),
        )
    } else if exact_family {
        // Some groups merged as objects: every group as an object.
        let mut merged = objects.finish_partial();
        merged.resize(exact.len(), None);
        for (group, record) in exact.into_iter().enumerate() {
            if let Some(record) = record {
                merged[group] = Some((
                    Arc::new(ExactAccumulator::from_scalar(family.clone(), record))
                        as Arc<dyn crate::AggregateCore>,
                    false,
                ));
            }
        }
        StateColumn::from_objects_of(
            family.clone(),
            merged
                .into_iter()
                .map(|state| state.expect("every group has a row"))
                .collect(),
        )
    } else if shape.seal {
        // A stored level's windows, sealed as a chain seals its own (which
        // shrinks only states it keeps as objects).
        let merged: Vec<_> = objects
            .finish_partial()
            .into_iter()
            .map(|state| state.expect("every group has a row").0)
            .collect();
        StateColumn::sealed(family.clone(), merged)
    } else {
        StateColumn::from_objects_of(family.clone(), objects.finish())
    };
    grouped_states(&table, states, input_schema, output)
}

/// The seed of group `group`'s KLL accumulator: FNV-1a over each key
/// column's [`Value::key`] bytes, each after its length (so bytes moving
/// between columns change it), so the same group merges the same way on
/// every run and machine, whichever of its rows came first.
fn group_seed(table: &GroupTable, group: u32, key_columns: usize) -> Result<u64, Error> {
    let fnv = |hash: u64, bytes: &[u8]| {
        bytes.iter().fold(hash, |hash, &byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
    };
    (0..key_columns).try_fold(0xcbf2_9ce4_8422_2325u64, |hash, column| {
        let key = table.label(group, column).key()?;
        Ok(fnv(fnv(hash, &(key.len() as u64).to_le_bytes()), &key))
    })
}

/// `SummaryEstimate` / `FinalizeExactAccumulator`: each row's state read
/// as one number, in place of the state column. A counter with fewer than
/// two samples, and a latest sample that is a stale marker, drop their row
/// (PromQL omits the series).
fn evaluate_states(
    batch: &Batch,
    state: usize,
    query: &SummaryEvaluation,
    range_ms: Option<(i64, i64)>,
    output: &SchemaRef,
) -> Result<Batch, Error> {
    use crate::summaries::state_column::StateStorage;
    use crate::summary_kernels::exact::{statistic_of, ExactAccumulator, ScalarState};
    let (states, indices) = state_indices(batch, state)?;
    let field = &output.fields[state];
    let integral = field.dtype == SummaryFamilyType::Plain(DataType::Int64);
    let nullable = field.nullable;
    // An exact state's value, from its record.
    let exact_value = |record: &ScalarState,
                       evaluation: &crate::summary_kernels::exact::ExactEvaluation|
     -> Result<Option<Value>, Error> {
        if nullable && record.is_empty_sum() {
            return Ok(None);
        }
        if integral
            && matches!(
                states.family(),
                SummaryFamilyType::ExactAggregate(planner_types::summary_type::ExactKind::Count, _)
            )
        {
            let count = record.count().ok_or_else(|| {
                Error::Operator("exact count state lacks an integer count".into())
            })?;
            return Ok(Some(Value::Int64(i64::try_from(count).map_err(|_| {
                Error::Operator("exact count exceeds Int64".into())
            })?)));
        }
        if evaluation.statistic != statistic_of(states.family()) {
            return Err(Error::Operator(
                "evaluation differs from Planner exact family".into(),
            ));
        }
        // An Int64 sum (`with_whole_exact_value`): its exact integer sum.
        if let Some(sum) = record.whole_sum().filter(|_| integral) {
            return sum
                .map(|sum| Some(Value::Int64(sum)))
                .map_err(Error::Operator);
        }
        match record
            .evaluation(evaluation.counter_readout, range_ms)
            .map_err(|e| Error::Operator(e.to_string()))?
        {
            // An Int64 min or max (`with_whole_exact_value`): its Float64
            // is exact only as a whole number within ±2^53.
            Some(value) if integral => {
                if value.fract() != 0.0 || value.abs() > 9.007_199_254_740_992e15 {
                    return Err(Error::Operator(format!(
                        "exact value {value} is not an Int64 within ±2^53"
                    )));
                }
                Ok(Some(Value::Int64(value as i64)))
            }
            Some(value) => Ok(Some(Value::Float64(value))),
            None if nullable => Ok(None),
            None => Err(Error::Operator("empty exact population".into())),
        }
    };
    // A counter with too few samples, or a latest sample that is a stale
    // marker, drops its row.
    let insufficient = |index: usize| -> bool {
        let SummaryEvaluation::Exact(evaluation) = query else {
            return false;
        };
        let ended = match states.storage() {
            StateStorage::Exact(records) => records.get(index).ended_by_stale_marker(),
            StateStorage::Objects(objects) => objects[index]
                .as_any()
                .downcast_ref::<ExactAccumulator>()
                .and_then(ExactAccumulator::scalar)
                .is_some_and(ScalarState::ended_by_stale_marker),
            StateStorage::Mapped(_) => false,
        };
        if ended {
            return true;
        }
        if !evaluation.statistic.tracks_counter_increase() {
            return false;
        }
        match states.storage() {
            StateStorage::Exact(records) => {
                evaluation.statistic == statistic_of(states.family())
                    && records.get(index).insufficient_counter_raw_data_samples()
            }
            StateStorage::Objects(objects) => {
                crate::evaluation::insufficient_counter_raw_data_samples(
                    objects[index].as_ref(),
                    evaluation.statistic,
                )
            }
            StateStorage::Mapped(_) => false,
        }
    };
    let mut keep = Vec::with_capacity(batch.num_rows());
    let mut values: Vec<Option<Value>> = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let index = indices.value(row) as usize;
        if insufficient(index) {
            keep.push(false);
            continue;
        }
        keep.push(true);
        values.push(match (query, states.storage()) {
            (SummaryEvaluation::Exact(evaluation), StateStorage::Exact(records)) => {
                exact_value(&records.get(index), evaluation)?
            }
            (SummaryEvaluation::Exact(evaluation), _) => {
                let state = states.state(index);
                let exact = state
                    .as_any()
                    .downcast_ref::<ExactAccumulator>()
                    .ok_or_else(|| invalid("exact evaluation requires exact state"))?;
                let record = exact
                    .scalar()
                    .ok_or_else(|| invalid("exact evaluation requires an unkeyed state"))?;
                exact_value(record, evaluation)?
            }
            (SummaryEvaluation::Sketch(query), storage) => {
                // A state in its view layout is read on its view: no owned
                // sketch is built. `None`: an empty state's quantile.
                let value = match storage {
                    StateStorage::Mapped(mapped) => {
                        mapped.estimate(index, query).map_err(Error::Operator)?
                    }
                    _ => {
                        let summary = states.state(index);
                        match nullable && summary.is_empty() {
                            true => None,
                            false => Some(
                                summary
                                    .estimate(query)
                                    .map_err(|e| Error::Operator(e.to_string()))?,
                            ),
                        }
                    }
                };
                // A filtered or NULL-only group's quantile is SQL NULL.
                if let Some(value) = value {
                    if integral {
                        Some(Value::Int64(whole_estimate(
                            value,
                            query.kind(),
                            states.family(),
                        )?))
                    } else {
                        Some(Value::Float64(value))
                    }
                } else if nullable {
                    None
                } else {
                    let family = match states.family() {
                        SummaryFamilyType::Sketch(algorithm) => format!("{algorithm:?}"),
                        other => format!("{other:?}"),
                    };
                    return Err(Error::Operator(format!(
                        "{family} quantile of an empty population"
                    )));
                }
            }
        });
    }
    let kept = if keep.iter().all(|&k| k) {
        batch.clone()
    } else {
        batch.filter(&BooleanArray::from(keep))?
    };
    let mut arrays = kept.record_batch().columns().to_vec();
    let mut columns = (0..arrays.len())
        .map(|column| kept.state_column(column).cloned())
        .collect::<Vec<_>>();
    let SummaryFamilyType::Plain(dtype) = &field.dtype else {
        unreachable!("an evaluation outputs a plain value")
    };
    let cells = values
        .iter()
        .map(|value| value.as_ref().unwrap_or(&Value::Null))
        .collect::<Vec<_>>();
    arrays[state] = crate::arrow_columns::encode(dtype, ColumnDepth::BatchColumn, &cells)?;
    columns[state] = None;
    Batch::from_parts(output.clone(), arrays, columns, kept.num_rows())
}

/// `SummaryEstimate` of a top-k: each input row's `k` heaviest items, one
/// output row per item, after the row's own columns.
fn keyed_evaluation(
    batch: &Batch,
    state: usize,
    k: usize,
    output: &SchemaRef,
) -> Result<Batch, Error> {
    let (states, indices) = state_indices(batch, state)?;
    let mut source_rows = Vec::new();
    let mut item_columns: Vec<Vec<Value>> = vec![Vec::new(); output.fields.len() - state];
    for row in 0..batch.num_rows() {
        let summary = states.state(indices.value(row) as usize);
        let summary = summary
            .as_any()
            .downcast_ref::<crate::summary_kernels::weighted_frequency::WeightedFrequency>()
            .ok_or_else(|| invalid("weighted frequency typed state required"))?;
        // The heap capacity is the state's θ.
        let (_, _, capacity) = summary.shape();
        if k > capacity {
            return Err(Error::Invalid(format!(
                "top-{k} exceeds the state's heap capacity {capacity}"
            )));
        }
        for items in summary.rows(k) {
            source_rows.push(row as u32);
            for ((column, value), field) in item_columns
                .iter_mut()
                .zip(items)
                .zip(&output.fields[state..])
            {
                // The typed output schema restores epoch-millisecond
                // timestamp keys from the kernel's Int64 representation.
                column.push(match value {
                    Value::Int64(time)
                        if field.dtype == SummaryFamilyType::Plain(DataType::Timestamp) =>
                    {
                        Value::Timestamp(time)
                    }
                    value => value,
                });
            }
        }
    }
    let take = UInt32Array::from(source_rows);
    let mut arrays = Vec::with_capacity(output.fields.len());
    let mut columns = Vec::with_capacity(output.fields.len());
    for column in 0..state {
        arrays.push(
            arrow::compute::take(batch.column(column).as_ref(), &take, None)
                .map_err(|e| Error::Operator(e.to_string()))?,
        );
        columns.push(batch.state_column(column).cloned());
    }
    for (values, field) in item_columns.iter().zip(&output.fields[state..]) {
        let SummaryFamilyType::Plain(dtype) = &field.dtype else {
            return Err(invalid("top-k items are plain"));
        };
        arrays.push(crate::arrow_columns::encode(
            dtype,
            ColumnDepth::BatchColumn,
            &values.iter().collect::<Vec<_>>(),
        )?);
        columns.push(None);
    }
    Batch::from_parts(output.clone(), arrays, columns, take.len())
}

/// One row's weight-column value as the keyed kernel's `f64` weight. An
/// Int64 weight beyond 2^53 has no exact `f64` and is refused, not rounded.
fn keyed_weight(value: &Value) -> Result<f64, Error> {
    match value {
        Value::Float64(v) => Ok(*v),
        Value::Int64(v) if v.unsigned_abs() <= 1 << 53 => Ok(*v as f64),
        Value::Int64(v) => Err(Error::Operator(format!(
            "keyed summary weight {v} has no exact Float64"
        ))),
        _ => Err(Error::Operator("keyed summary weight type".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use planner_types::ir::schema::{Field, FieldDataType, Schema};

    // A Count-Min's or HydraCms's `Total` or item frequency is floored;
    // every other estimate (a signed sketch's frequency, a distinct count)
    // is rounded; a value outside 0..2^53 once made whole, or not a number,
    // is refused.
    #[test]
    fn whole_estimate_floors_frequencies_rounds_other_counts_and_refuses_the_rest() {
        use planner_types::summary_type::{SketchAlgorithm, StatisticKind};
        let family = SummaryFamilyType::Sketch(SketchAlgorithm::HydraCountMinSketch);
        let whole = |value: f64, kind| whole_estimate(value, kind, &family);
        // A signed sketch's frequency can be off either way: rounded, so
        // -0.4 reads 0 and 22.5 reads 23.
        for signed in [
            SketchAlgorithm::CountSketch,
            SketchAlgorithm::HydraCountSketch,
            SketchAlgorithm::UnivMon,
        ] {
            let family = SummaryFamilyType::Sketch(signed);
            for kind in [StatisticKind::ItemFrequency, StatisticKind::Total] {
                assert_eq!(whole_estimate(22.5, kind, &family).unwrap(), 23);
                assert_eq!(whole_estimate(-0.4, kind, &family).unwrap(), 0);
            }
        }
        let count_min = SummaryFamilyType::Sketch(SketchAlgorithm::CountMinSketch);
        assert_eq!(
            whole_estimate(2.5, StatisticKind::ItemFrequency, &count_min).unwrap(),
            2
        );
        const TWO_TO_53: f64 = 9_007_199_254_740_992.0;
        for kind in [StatisticKind::Total, StatisticKind::ItemFrequency] {
            assert_eq!(whole(22.5, kind).unwrap(), 22);
            assert_eq!(whole(22.0, kind).unwrap(), 22);
            assert_eq!(whole(0.4, kind).unwrap(), 0);
            assert!(whole(-0.4, kind).is_err());
        }
        assert_eq!(whole(22.5, StatisticKind::Distinct).unwrap(), 23);
        assert_eq!(whole(22.4, StatisticKind::Rank).unwrap(), 22);
        assert_eq!(whole(-0.4, StatisticKind::Distinct).unwrap(), 0);
        for kind in [StatisticKind::Total, StatisticKind::Distinct] {
            assert_eq!(whole(-0.0, kind).unwrap(), 0);
            assert_eq!(whole(TWO_TO_53 - 1.0, kind).unwrap(), (1 << 53) - 1);
            for refused in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, TWO_TO_53] {
                let error = whole(refused, kind).unwrap_err().to_string();
                assert!(
                    error.contains("not a count in 0..2^53"),
                    "{refused}: {error}"
                );
            }
        }
    }

    fn table_of(rows: Vec<Vec<Value>>, dtypes: &[DataType]) -> GroupTable {
        let schema = Arc::new(Schema {
            fields: dtypes
                .iter()
                .enumerate()
                .map(|(index, dtype)| Field {
                    name: format!("c{index}"),
                    dtype: FieldDataType::Plain(dtype.clone()),
                    nullable: true,
                })
                .collect(),
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        let mut table = GroupTable::new((0..dtypes.len()).collect());
        table
            .group_ids(&Batch::try_new(schema, rows).unwrap())
            .unwrap();
        table
    }

    // The seed is the same on every machine and run: FNV-1a over each key
    // column's length and `Value::key` bytes (a series identity's text as
    // it is, not its `Debug` rendering), pinned here.
    #[test]
    fn group_seed_is_pinned_fnv1a_of_the_key_bytes() {
        let identity = r#"{"instance":"host-1","job":"node"}"#;
        let table = table_of(
            vec![vec![Value::Utf8(identity.into()), Value::Int64(7)]],
            &[DataType::Utf8, DataType::Int64],
        );
        let mut expected = 0xcbf2_9ce4_8422_2325u64;
        for key in [
            Value::Utf8(identity.into()).key().unwrap(),
            Value::Int64(7).key().unwrap(),
        ] {
            for byte in (key.len() as u64).to_le_bytes().into_iter().chain(key) {
                expected = (expected ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
            }
        }
        assert_eq!(group_seed(&table, 0, 2).unwrap(), expected);
        assert_eq!(expected, 0xb45a_db8f_fc85_ac3e);
    }
}
