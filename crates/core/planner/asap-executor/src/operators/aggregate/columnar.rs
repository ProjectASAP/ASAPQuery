//! The exact `Aggregate` over column batches: a run-local group table
//! numbers each row's group, and each measure keeps one running state per
//! group, updated in row order. The result equals reducing each group's
//! rows in input order (the row-at-a-time operator).
use super::sum_and_extremum::{extremum_replaces, float_extremum_replaces, integer_sum_value};
use super::{percentile_cont, Reduction};
use crate::arrow_columns::float64_array;
use crate::arrow_columns::{self, ColumnDepth};
use crate::operators::common::{row_chunks, Workspace};
use crate::operators::group_table::GroupTable;
use crate::operators::{Kind, Operator};
use crate::runtime::{Cooperative, Input, RunContext};
use crate::summaries::float_reductions::{compensated_sum_value, kahan_inc, quantile, RunningAvg};
use crate::values::{SchemaRef, Value};
use crate::Batch;
use crate::Error;
use ahash::{AHashMap as HashMap, AHashSet as HashSet};
use arrow::array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array};
use futures::StreamExt;
use planner_types::ir::schema::{DataType, FieldDataType};

fn invalid(message: &str) -> Error {
    Error::Invalid(message.into())
}

/// Welford's running count, mean and sum of squared deviations from the
/// mean (its M2), as Prometheus `stddev`/`stdvar` and DataFusion's variance
/// update them: the same operations, so the same rounding. The values 1, 2
/// and 4 give count 3, mean 7/3 and a sum of squared deviations of 14/3.
#[derive(Clone, Copy, Default)]
struct Moments {
    count: u64,
    mean: f64,
    sum_squared_deviations: f64,
}

impl Moments {
    fn add(&mut self, value: f64) {
        self.count += 1;
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        self.sum_squared_deviations += delta * (value - self.mean);
    }

    /// The variance over n (`population`) or n - 1; `None` with no value,
    /// or one value of a sample. 1, 2 and 4: 14/9, or 7/3 for a sample.
    fn variance(&self, population: bool) -> Option<f64> {
        let divisor = if population {
            self.count
        } else {
            self.count.saturating_sub(1)
        };
        (divisor > 0).then_some(self.sum_squared_deviations / divisor as f64)
    }
}

/// DataFusion's `corr` state, Welford's update over pairs: the count, both
/// inputs' running means and sums of squared deviations, and the
/// co-moment (the sum of products of both deviations). The pairs (1, 3),
/// (2, 5) and (3, 7) give count 3, means 2 and 5, sums of squared
/// deviations 2 and 8, and co-moment 4: a correlation of 4 / √(2 × 8) = 1.
#[derive(Clone, Copy, Default)]
struct CoMoments {
    count: u64,
    mean_left: f64,
    mean_right: f64,
    sum_squared_deviations_left: f64,
    sum_squared_deviations_right: f64,
    co_moment: f64,
}

impl CoMoments {
    fn add(&mut self, left: f64, right: f64) {
        self.count += 1;
        let count = self.count as f64;
        let delta_left = left - self.mean_left;
        let delta_right = right - self.mean_right;
        self.mean_left += delta_left / count;
        self.mean_right += delta_right / count;
        self.co_moment += delta_left * (right - self.mean_right);
        self.sum_squared_deviations_left += delta_left * (left - self.mean_left);
        self.sum_squared_deviations_right += delta_right * (right - self.mean_right);
    }

    /// The population covariance over both population standard
    /// deviations, as DataFusion divides them.
    fn correlation(&self) -> Option<f64> {
        if self.mean_left.is_nan() && self.mean_right.is_nan() {
            return Some(f64::NAN);
        }
        if self.mean_left.is_nan() || self.mean_right.is_nan() || self.count < 2 {
            return None;
        }
        let count = self.count as f64;
        let covariance = self.co_moment / count;
        let left = (self.sum_squared_deviations_left / count).sqrt();
        let right = (self.sum_squared_deviations_right / count).sqrt();
        (left != 0. && right != 0.).then_some(covariance / left / right)
    }
}

/// One measure's running state per group.
enum MeasureStates {
    /// Rows selected per group.
    Count(Vec<i64>),
    /// Prometheus `sum`: a compensated sum and whether a value was seen.
    FloatSum(Vec<(f64, f64, bool)>),
    /// Prometheus `avg`.
    FloatAvg(Vec<RunningAvg>),
    /// An Int64 sum (or average): the exact sum and the value count.
    IntSum(Vec<(i128, u64)>),
    /// A Float64 MIN/MAX, NaN ignored when a number exists.
    FloatExtremum(Vec<Option<f64>>),
    /// MIN/MAX of another ordered type.
    ValueExtremum(Vec<Option<Value>>),
    /// The distinct non-NULL tuples: each (group, tuple) seen once, the
    /// tuples numbered by `tuples`, and each group's distinct count.
    Cardinality {
        tuples: GroupTable,
        seen: HashSet<(u32, u32)>,
        distinct: Vec<i64>,
    },
    /// Occurrences of each non-NULL identity per group, by (group,
    /// identity), the identities numbered by `identities`; and each group's
    /// total.
    Frequency {
        identities: GroupTable,
        counts: HashMap<(u32, u32), u64>,
        totals: Vec<u64>,
    },
    /// The non-NULL values per group (a quantile or percentile).
    CollectedValues(Vec<Vec<f64>>),
    /// A standard deviation's or variance's moments.
    Moments(Vec<Moments>),
    /// A correlation's moments.
    CoMoments(Vec<CoMoments>),
    /// No state: every group's value is the same (`group`).
    Constant,
}

impl MeasureStates {
    fn new(measure: &Reduction, input: &SchemaRef) -> Result<Self, Error> {
        let dtype = |column: usize| match &input.fields[column].dtype {
            FieldDataType::Plain(dtype) => Ok(dtype.clone()),
            _ => Err(invalid("plain value required")),
        };
        Ok(match measure {
            Reduction::Count => Self::Count(Vec::new()),
            Reduction::Sum(column) | Reduction::Avg(column)
                if dtype(*column)? == DataType::Int64 =>
            {
                Self::IntSum(Vec::new())
            }
            Reduction::Sum(_) => Self::FloatSum(Vec::new()),
            Reduction::Avg(_) => Self::FloatAvg(Vec::new()),
            Reduction::Min(column) | Reduction::Max(column) => {
                if dtype(*column)? == DataType::Float64 {
                    Self::FloatExtremum(Vec::new())
                } else {
                    Self::ValueExtremum(Vec::new())
                }
            }
            Reduction::Cardinality(columns) => Self::Cardinality {
                tuples: GroupTable::new(columns.clone()),
                seen: HashSet::new(),
                distinct: Vec::new(),
            },
            Reduction::FrequencyL2(column) | Reduction::FrequencyEntropy(column) => {
                Self::Frequency {
                    identities: GroupTable::new(vec![*column]),
                    counts: HashMap::new(),
                    totals: Vec::new(),
                }
            }
            Reduction::Quantile { .. } | Reduction::Percentile { .. } => {
                Self::CollectedValues(Vec::new())
            }
            Reduction::StdDev { .. } | Reduction::Variance { .. } => Self::Moments(Vec::new()),
            Reduction::PearsonCorr { .. } => Self::CoMoments(Vec::new()),
            Reduction::Group => Self::Constant,
        })
    }

    /// Room for `groups` groups; returns the bytes the new groups' states
    /// hold.
    fn ensure_groups(&mut self, groups: usize) -> usize {
        fn grow<T: Clone>(states: &mut Vec<T>, groups: usize, empty: T) -> usize {
            let added = groups.saturating_sub(states.len());
            states.resize(groups, empty);
            added * std::mem::size_of::<T>()
        }
        match self {
            Self::Count(v) => grow(v, groups, 0),
            Self::FloatSum(v) => grow(v, groups, (0., 0., false)),
            Self::FloatAvg(v) => grow(v, groups, RunningAvg::default()),
            Self::IntSum(v) => grow(v, groups, (0, 0)),
            Self::FloatExtremum(v) => grow(v, groups, None),
            Self::ValueExtremum(v) => grow(v, groups, None),
            Self::Cardinality { distinct, .. } => grow(distinct, groups, 0),
            Self::Frequency { totals, .. } => grow(totals, groups, 0),
            Self::CollectedValues(v) => grow(v, groups, Vec::new()),
            Self::Moments(v) => grow(v, groups, Moments::default()),
            Self::CoMoments(v) => grow(v, groups, CoMoments::default()),
            Self::Constant => 0,
        }
    }
}

/// Approximate bytes of one hash-set or hash-map entry, with its share of
/// the table's spare capacity.
const ENTRY_BYTES: usize = 32;

/// Whether row `row` of `array` is NULL, including a NULL-typed column's
/// rows (whose array has no null buffer).
fn logically_null(nulls: &Option<arrow::buffer::NullBuffer>, row: usize) -> bool {
    nulls.as_ref().is_some_and(|nulls| nulls.is_null(row))
}

/// Update `states` with the rows of `batch` whose group is `groups[row]`
/// and that `selected` keeps, keeping `workspace_bytes` (the bytes the
/// states hold) up to date: what they add, less what a replaced value
/// releases.
fn update_measure(
    states: &mut MeasureStates,
    measure: &Reduction,
    batch: &Batch,
    groups: &[u32],
    selected: impl Fn(usize) -> bool,
    workspace_bytes: &mut usize,
) -> Result<(), Error> {
    let floats = |column: usize| -> Result<Float64Array, Error> {
        float64_array(batch.column(column))
            .cloned()
            .ok_or_else(|| invalid("floating aggregate value required"))
    };
    // A numeric column's values as Float64, Int64 converted: the
    // quantile, variance and correlation kernels read both.
    let float64_values = |column: usize| -> Result<Float64Array, Error> {
        floats(column).or_else(|_| {
            let integers = batch
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| invalid("numeric aggregate value required"))?;
            Ok(arrow::compute::kernels::arity::unary(integers, |v| {
                v as f64
            }))
        })
    };
    match (states, measure) {
        (MeasureStates::Count(counts), _) => {
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) {
                    counts[group as usize] += 1;
                }
            }
        }
        (MeasureStates::FloatSum(sums), Reduction::Sum(column)) => {
            let values = floats(*column)?;
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) && values.is_valid(row) {
                    let (sum, c, seen) = &mut sums[group as usize];
                    (*sum, *c) = kahan_inc(values.value(row), *sum, *c);
                    *seen = true;
                }
            }
        }
        (MeasureStates::FloatAvg(averages), Reduction::Avg(column)) => {
            let values = floats(*column)?;
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) && values.is_valid(row) {
                    averages[group as usize].add(values.value(row));
                }
            }
        }
        (MeasureStates::IntSum(sums), Reduction::Sum(column) | Reduction::Avg(column)) => {
            let values = batch
                .column(*column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| invalid("integer aggregate value required"))?;
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) && values.is_valid(row) {
                    let (sum, count) = &mut sums[group as usize];
                    *sum = sum
                        .checked_add(i128::from(values.value(row)))
                        .ok_or_else(|| invalid("integer aggregate overflow"))?;
                    *count += 1;
                }
            }
        }
        (MeasureStates::FloatExtremum(best), Reduction::Min(column) | Reduction::Max(column)) => {
            let values = floats(*column)?;
            let min = matches!(measure, Reduction::Min(_));
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) && values.is_valid(row) {
                    let value = values.value(row);
                    let slot = &mut best[group as usize];
                    if slot.is_none_or(|old| float_extremum_replaces(value, old, min)) {
                        *slot = Some(value);
                    }
                }
            }
        }
        (MeasureStates::ValueExtremum(best), Reduction::Min(column) | Reduction::Max(column)) => {
            let FieldDataType::Plain(dtype) = &batch.schema().fields[*column].dtype else {
                return Err(invalid("plain value required"));
            };
            let values = arrow_columns::decode(
                batch.column(*column).as_ref(),
                dtype,
                ColumnDepth::BatchColumn,
            );
            let min = matches!(measure, Reduction::Min(_));
            for (row, &group) in groups.iter().enumerate() {
                let value = &values[row];
                if !selected(row) || matches!(value, Value::Null) {
                    continue;
                }
                let slot = &mut best[group as usize];
                let better = match slot {
                    None => true,
                    Some(old) => extremum_replaces(value, old, min)?,
                };
                if better {
                    // The replaced value's bytes are released.
                    let released = slot.as_ref().map_or(0, Value::bytes);
                    *workspace_bytes = *workspace_bytes - released + value.bytes();
                    *slot = Some(value.clone());
                }
            }
        }
        (
            MeasureStates::Cardinality {
                tuples,
                seen,
                distinct,
            },
            Reduction::Cardinality(columns),
        ) => {
            let before = tuples.memory_bytes();
            let ids = tuples.group_ids(batch)?;
            *workspace_bytes += tuples.memory_bytes() - before;
            let nulls = columns
                .iter()
                .map(|&c| batch.column(c).logical_nulls())
                .collect::<Vec<_>>();
            for (row, &group) in groups.iter().enumerate() {
                if !selected(row) || nulls.iter().any(|nulls| logically_null(nulls, row)) {
                    continue;
                }
                if seen.insert((group, ids[row])) {
                    distinct[group as usize] += 1;
                    *workspace_bytes += ENTRY_BYTES;
                }
            }
        }
        (
            MeasureStates::Frequency {
                identities,
                counts,
                totals,
            },
            Reduction::FrequencyL2(column) | Reduction::FrequencyEntropy(column),
        ) => {
            let before = identities.memory_bytes();
            let ids = identities.group_ids(batch)?;
            *workspace_bytes += identities.memory_bytes() - before;
            let array = batch.column(*column);
            let nulls = array.logical_nulls();
            let floats = float64_array(array);
            for (row, &group) in groups.iter().enumerate() {
                if !selected(row) || logically_null(&nulls, row) {
                    continue;
                }
                if floats.is_some_and(|floats| !floats.value(row).is_finite()) {
                    return Err(invalid(
                        "frequency aggregate requires a finite floating identity",
                    ));
                }
                let count = counts.entry((group, ids[row])).or_insert_with(|| {
                    *workspace_bytes += ENTRY_BYTES;
                    0
                });
                *count += 1;
                totals[group as usize] += 1;
            }
        }
        (
            MeasureStates::CollectedValues(values),
            Reduction::Quantile { column, .. } | Reduction::Percentile { column, .. },
        ) => {
            let floats = float64_values(*column)?;
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) && floats.is_valid(row) {
                    values[group as usize].push(floats.value(row));
                    *workspace_bytes += std::mem::size_of::<f64>();
                }
            }
        }
        (
            MeasureStates::Moments(moments),
            Reduction::StdDev { column, .. } | Reduction::Variance { column, .. },
        ) => {
            let values = float64_values(*column)?;
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) && values.is_valid(row) {
                    moments[group as usize].add(values.value(row));
                }
            }
        }
        (MeasureStates::CoMoments(moments), Reduction::PearsonCorr { left, right }) => {
            let (lefts, rights) = (float64_values(*left)?, float64_values(*right)?);
            for (row, &group) in groups.iter().enumerate() {
                if selected(row) && lefts.is_valid(row) && rights.is_valid(row) {
                    moments[group as usize].add(lefts.value(row), rights.value(row));
                }
            }
        }
        (MeasureStates::Constant, _) => {}
        _ => unreachable!("a measure's states match its reduction"),
    }
    Ok(())
}

/// Each group's value of one measure, in `order`.
fn finish_measure(
    states: MeasureStates,
    measure: &Reduction,
    dtype: &DataType,
    order: &[u32],
) -> Result<ArrayRef, Error> {
    let values: Vec<Value> = match states {
        MeasureStates::Count(counts) => order
            .iter()
            .map(|&g| Value::Int64(counts[g as usize]))
            .collect(),
        MeasureStates::FloatSum(sums) => order
            .iter()
            .map(|&g| {
                let (sum, c, seen) = sums[g as usize];
                if !seen {
                    Value::Null
                } else {
                    Value::Float64(compensated_sum_value(sum, c))
                }
            })
            .collect(),
        MeasureStates::FloatAvg(averages) => order
            .iter()
            .map(|&g| {
                let average = averages[g as usize];
                if average.count == 0 {
                    Value::Null
                } else {
                    Value::Float64(average.value())
                }
            })
            .collect(),
        MeasureStates::IntSum(sums) => order
            .iter()
            .map(|&g| {
                let (sum, count) = sums[g as usize];
                if count == 0 {
                    Ok(Value::Null)
                } else if matches!(measure, Reduction::Avg(_)) {
                    Ok(Value::Float64(sum as f64 / count as f64))
                } else {
                    integer_sum_value(sum)
                }
            })
            .collect::<Result<_, _>>()?,
        MeasureStates::FloatExtremum(best) => order
            .iter()
            .map(|&g| best[g as usize].map_or(Value::Null, Value::Float64))
            .collect(),
        MeasureStates::ValueExtremum(mut best) => order
            .iter()
            .map(|&g| best[g as usize].take().unwrap_or(Value::Null))
            .collect(),
        MeasureStates::Cardinality { distinct, .. } => order
            .iter()
            .map(|&g| Value::Int64(distinct[g as usize]))
            .collect(),
        MeasureStates::Frequency {
            identities,
            counts,
            totals,
        } => {
            // Fold each group's counts in identity key order, as the row
            // operator's BTreeMap did.
            let mut rank = vec![0u32; identities.len()];
            for (position, identity) in identities.groups_in_key_order().into_iter().enumerate() {
                rank[identity as usize] = position as u32;
            }
            let mut counts_of_group: Vec<Vec<(u32, u64)>> = vec![Vec::new(); totals.len()];
            for ((group, identity), count) in counts {
                counts_of_group[group as usize].push((identity, count));
            }
            order
                .iter()
                .map(|&g| {
                    let group_counts = &mut counts_of_group[g as usize];
                    group_counts.sort_unstable_by_key(|(identity, _)| rank[*identity as usize]);
                    let total = totals[g as usize] as f64;
                    let mut result = 0.0_f64;
                    for &(_, count) in group_counts.iter() {
                        let count = count as f64;
                        if matches!(measure, Reduction::FrequencyL2(_)) {
                            result = result.hypot(count);
                        } else {
                            let probability = count / total;
                            result -= probability * probability.log2();
                        }
                    }
                    Value::Float64(result)
                })
                .collect()
        }
        MeasureStates::CollectedValues(mut values) => match measure {
            Reduction::Quantile { q, .. } => order
                .iter()
                .map(|&g| Value::Float64(quantile(*q, std::mem::take(&mut values[g as usize]))))
                .collect(),
            Reduction::Percentile { q, .. } => order
                .iter()
                .map(|&g| {
                    percentile_cont(*q, std::mem::take(&mut values[g as usize]))
                        .map_or(Value::Null, Value::Float64)
                })
                .collect(),
            _ => unreachable!("quantile states answer a quantile or percentile"),
        },
        MeasureStates::Moments(moments) => {
            let (Reduction::StdDev { population, .. } | Reduction::Variance { population, .. }) =
                measure
            else {
                unreachable!("moments answer a standard deviation or variance")
            };
            order
                .iter()
                .map(|&g| {
                    let variance = moments[g as usize].variance(*population);
                    let value = if matches!(measure, Reduction::StdDev { .. }) {
                        variance.map(f64::sqrt)
                    } else {
                        variance
                    };
                    match value {
                        Some(value) => Value::Float64(value),
                        None => Value::Null,
                    }
                })
                .collect()
        }
        MeasureStates::CoMoments(moments) => order
            .iter()
            .map(|&g| {
                moments[g as usize]
                    .correlation()
                    .map_or(Value::Null, Value::Float64)
            })
            .collect(),
        MeasureStates::Constant => order.iter().map(|_| Value::Float64(1.)).collect(),
    };
    arrow_columns::encode(
        dtype,
        ColumnDepth::BatchColumn,
        &values.iter().collect::<Vec<_>>(),
    )
}

/// The exact `Aggregate` `operator`: the groups of its `groups` in key
/// order, each with its `measures` (each over the rows its filter keeps).
/// With `emit_empty_global` and no groups, an empty input still has the
/// global group (SQL).
pub(super) async fn aggregate(
    mut input: Input<'_, Batch>,
    operator: &Operator,
    context: &RunContext,
) -> Result<Batch, Error> {
    let Kind::Aggregate {
        groups,
        measures,
        filters,
        emit_empty_global,
    } = &operator.kind
    else {
        unreachable!("an aggregate's run")
    };
    let (input_schema, output) = (&operator.inputs[0], &operator.output);
    // `now()` in a filter is this run's evaluation time.
    let filters: Vec<Option<_>> = filters
        .iter()
        .map(|filter| {
            filter
                .as_ref()
                .map(|filter| filter.at_evaluation_time(context))
        })
        .collect();
    let mut work = Cooperative::new(context);
    let mut workspace = Workspace::new(context)?;
    let mut workspace_bytes = 0usize;
    let mut table = GroupTable::new(groups.to_vec());
    let mut states = measures
        .iter()
        .map(|measure| MeasureStates::new(measure, input_schema))
        .collect::<Result<Vec<_>, _>>()?;
    // Each input batch stays under its producer's reservation while it is
    // reduced (it is not copied) and is dropped after it.
    while let Some(whole) = input.next().await {
        let whole = whole?;
        // A bounded number of rows at a time: the new groups' states are
        // charged before the next chunk adds more.
        for batch in row_chunks(&whole) {
            let ids = table.group_ids(&batch)?;
            work.checkpoint_rows(batch.num_rows()).await?;
            for state in &mut states {
                workspace_bytes += state.ensure_groups(table.len());
            }
            workspace.set_bytes(workspace_bytes + table.memory_bytes())?;
            for ((state, measure), filter) in states
                .iter_mut()
                .zip(measures)
                .zip(filters.iter().map(Some).chain(std::iter::repeat(None)))
            {
                // SQL FILTER keeps a row only when the predicate is true, not NULL.
                let mask = match filter.and_then(Option::as_ref) {
                    Some(filter) => {
                        let mask = filter.evaluate_batch(&batch, &DataType::Bool)?;
                        Some(
                            mask.as_any()
                                .downcast_ref::<BooleanArray>()
                                .cloned()
                                .ok_or_else(|| invalid("measure filter must be boolean"))?,
                        )
                    }
                    None => None,
                };
                update_measure(
                    state,
                    measure,
                    &batch,
                    &ids,
                    |row| {
                        mask.as_ref()
                            .is_none_or(|mask| mask.is_valid(row) && mask.value(row))
                    },
                    &mut workspace_bytes,
                )?;
                work.checkpoint_rows(batch.num_rows()).await?;
            }
            workspace.set_bytes(workspace_bytes + table.memory_bytes())?;
        }
    }
    // A global SQL aggregate has one row over no input rows; a PromQL
    // aggregate over an empty vector emits no sample.
    if table.len() == 0 && groups.is_empty() && *emit_empty_global {
        table.add_empty_group()?;
        for state in &mut states {
            state.ensure_groups(1);
        }
    }
    let order = table.groups_in_key_order();
    let mut arrays = table.label_arrays(input_schema, &order)?;
    for ((state, measure), field) in states
        .into_iter()
        .zip(measures)
        .zip(&output.fields[groups.len()..])
    {
        let FieldDataType::Plain(dtype) = &field.dtype else {
            return Err(invalid("aggregate measures are plain"));
        };
        arrays.push(finish_measure(state, measure, dtype, &order)?);
    }
    Batch::from_parts(
        output.clone(),
        arrays,
        vec![None; output.fields.len()],
        order.len(),
    )
}

#[cfg(test)]
mod tests {
    use super::{CoMoments, Moments};

    /// The correlation state as two [`Moments`] beside its own count and
    /// means, the layout [`CoMoments`] replaced: the reference its result
    /// must equal bit for bit. A one-time proof that flattening the state
    /// changed no result; the lasting checks are the documented examples
    /// in `physical_semantics::correlation_follows_datafusion`.
    #[derive(Default)]
    struct TwoMoments {
        count: u64,
        mean_left: f64,
        mean_right: f64,
        co_moment: f64,
        left: Moments,
        right: Moments,
    }

    impl TwoMoments {
        fn add(&mut self, left: f64, right: f64) {
            self.count += 1;
            let count = self.count as f64;
            let delta_left = left - self.mean_left;
            self.mean_left += delta_left / count;
            self.mean_right += (right - self.mean_right) / count;
            self.co_moment += delta_left * (right - self.mean_right);
            self.left.add(left);
            self.right.add(right);
        }

        fn correlation(&self) -> Option<f64> {
            if self.mean_left.is_nan() && self.mean_right.is_nan() {
                return Some(f64::NAN);
            }
            if self.mean_left.is_nan() || self.mean_right.is_nan() || self.count < 2 {
                return None;
            }
            let covariance = self.co_moment / self.count as f64;
            let left = self.left.variance(true)?.sqrt();
            let right = self.right.variance(true)?.sqrt();
            (left != 0. && right != 0.).then_some(covariance / left / right)
        }
    }

    /// Over pairs of every magnitude, after every pair, the flat state's
    /// correlation has the same bits as the two-`Moments` layout's.
    #[test]
    fn co_moments_equal_two_moments_bit_for_bit() {
        let mut flat = CoMoments::default();
        let mut reference = TwoMoments::default();
        let mut state = 0x2545_f491_4f6c_dd1du64;
        for i in 0..10_000u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let unit = (state >> 11) as f64 / (1u64 << 53) as f64;
            let scale = [1e-300, 1e-3, 1.0, 1e15, 1e300][i as usize % 5];
            let (left, right) = (1e15 + unit * scale, unit * 3.0 - 0.3 * i as f64);
            flat.add(left, right);
            reference.add(left, right);
            assert_eq!(
                flat.correlation().map(f64::to_bits),
                reference.correlation().map(f64::to_bits),
                "after pair {i}"
            );
        }
        for (left, right) in [(f64::NAN, 1.0), (1.0, f64::INFINITY)] {
            let (mut flat, mut reference) = (CoMoments::default(), TwoMoments::default());
            for _ in 0..3 {
                flat.add(left, right);
                reference.add(left, right);
            }
            assert_eq!(
                flat.correlation().map(f64::to_bits),
                reference.correlation().map(f64::to_bits)
            );
        }
    }
}
