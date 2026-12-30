//! Exact summary state identified by Planner family, independent of keyed layout.
use super::increase::IncreaseAccumulator;
use crate::summaries::float_reductions::{Moments, RunningAvg};
use crate::summaries::summary_kernels::traits::{aggregate_core_object_methods, downcast_peer};
use crate::values::AggregateCore;
use planner_types::ir::schema::FieldDataType as SummaryFamilyType;
use planner_types::summary_type::{CounterReadout, ExactKind, ExactParams, VarianceReadout};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// One population's exact state: a fixed-size numeric record with no heap
/// allocation, so a column of them is one contiguous buffer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum ScalarState {
    /// SQL `SUM` and PromQL `sum`: a compensated sum of the Float64 values
    /// and an exact sum of the Int64 values (an Int64 column's sum), and
    /// whether any value was added. One state takes values of one column,
    /// so one of the two sums stays zero.
    Sum {
        sum: f64,
        compensation: f64,
        integer_sum: i128,
        seen: bool,
    },
    Count(u64),
    Min(Option<f64>),
    Max(Option<f64>),
    Counter(Option<IncreaseAccumulator>),
    /// PromQL `irate`: the last two samples, `(time, value)`, the newer
    /// second. Samples arrive in increasing time.
    LastTwoSamples([Option<(i64, f64)>; 2]),
    /// PromQL `last_over_time`: the latest sample, `(time, value)`; of
    /// samples at one time, the first updated or merged, as Prometheus
    /// keeps a series' first sample at a time and drops the others. For
    /// an instant selector (`ExactKind::LastOrStaleMarker`) it may be a
    /// stale marker, which ends the series: the population is then absent.
    LastSample(Option<(i64, f64)>),
    /// PromQL `avg` and `avg_over_time`: Prometheus' running mean, a
    /// compensated sum and count that switches to an incremental mean
    /// once the sum would overflow.
    Avg(RunningAvg),
    /// A standard deviation's or variance's count, mean and sum of squared
    /// deviations.
    SumOfSquaredDeviations(Moments),
}

/// Both the family and population layout survive persistence. One counter
/// state answers both a `rate` and an `increase` evaluation (its
/// [`CounterReadout`]): both extrapolate the same sampled increase to the
/// evaluation range, as Prometheus' `extrapolatedRate` does.
///
/// Deserialization validates the payload against its declared family, so
/// deployments can persist this state with any serde format without mirroring
/// its shape.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "ExactPayload")]
pub struct ExactAccumulator {
    family: SummaryFamilyType,
    scalar: ScalarState,
    keyed: Option<HashMap<Vec<String>, ScalarState>>,
}

#[derive(Deserialize)]
struct ExactPayload {
    family: SummaryFamilyType,
    scalar: ScalarState,
    keyed: Option<HashMap<Vec<String>, ScalarState>>,
}

impl TryFrom<ExactPayload> for ExactAccumulator {
    type Error = String;

    fn try_from(payload: ExactPayload) -> Result<Self, String> {
        let empty = Self::new(payload.family, payload.keyed.is_some())?;
        let same_kind = |state: &ScalarState| {
            std::mem::discriminant(state) == std::mem::discriminant(&empty.scalar)
        };
        if !same_kind(&payload.scalar)
            || payload
                .keyed
                .iter()
                .flat_map(HashMap::values)
                .any(|s| !same_kind(s))
        {
            return Err("exact payload differs from its declared Planner family".into());
        }
        Ok(Self {
            scalar: payload.scalar,
            keyed: payload.keyed,
            ..empty
        })
    }
}

/// Planned evaluation of an exact summary. `lookback_ms` is the logical PromQL
/// counter window, ending `offset_ms` before the evaluation time (PromQL
/// `offset`), or before `anchored_at_ms` under `@`; the evaluation range is
/// resolved from them at run time.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ExactEvaluation {
    pub statistic: ExactKind,
    /// For a `Counter` state, whether it reads `rate` or `increase`;
    /// `None` for every other state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub counter_readout: Option<CounterReadout>,
    /// For a `SumOfSquaredDeviations` state, which variance or standard
    /// deviation it reads; `None` for every other state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variance_readout: Option<VarianceReadout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lookback_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub offset_ms: i64,
    /// The `@ <t>` the counter's range is read under, in ms; `None` reads it
    /// back from the evaluation time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchored_at_ms: Option<i64>,
}

fn is_zero(ms: &i64) -> bool {
    *ms == 0
}

impl ExactAccumulator {
    /// Read one population. An empty MIN/MAX population reads as `None`.
    /// `range_ms` extrapolates a counter to that evaluation range, read as
    /// `counter_readout`; a sum of squared deviations is read as
    /// `variance_readout`.
    pub fn evaluation(
        &self,
        statistic: ExactKind,
        counter_readout: Option<CounterReadout>,
        variance_readout: Option<VarianceReadout>,
        range_ms: Option<(i64, i64)>,
        key: Option<&[String]>,
    ) -> Result<Option<f64>, Error> {
        if statistic != self.statistic() {
            return Err("evaluation differs from Planner exact family".into());
        }
        let state = match (&self.keyed, key) {
            (Some(states), Some(key)) => states.get(key).ok_or("unknown exact population")?,
            (None, None) => &self.scalar,
            _ => return Err("evaluation population differs from installed layout".into()),
        };
        state.evaluation(counter_readout, variance_readout, range_ms)
    }

    /// The earliest sample time of a counter state, over
    /// all its populations; `None` for an empty or non-counter state.
    /// Counter states merge pairwise in time order, so a merge of tumbling windows
    /// orders them by this first.
    pub fn earliest_sample_ms(&self) -> Option<i64> {
        std::iter::once(&self.scalar)
            .chain(self.keyed.iter().flat_map(HashMap::values))
            .filter_map(ScalarState::earliest_sample_ms)
            .min()
    }

    /// Exact integer count of an unkeyed Count state.
    pub fn count(&self) -> Option<u64> {
        match (&self.keyed, &self.scalar) {
            (None, ScalarState::Count(count)) => Some(*count),
            _ => None,
        }
    }

    /// Accumulate into run-local scratch state. Persistent input states remain
    /// immutable; a failed merge discards this scratch state. Of two latest
    /// samples (`Last`) at one time, this state's wins: merge in the order
    /// the samples arrived.
    pub(crate) fn merge_from(&mut self, other: &Self) -> Result<(), Error> {
        if self.family != other.family || self.is_keyed() != other.is_keyed() {
            return Err("cannot merge different Planner families or layouts".into());
        }
        if let (Some(target), Some(source)) = (&mut self.keyed, &other.keyed) {
            for (key, state) in source {
                let combined = match target.get(key) {
                    Some(old) => merge_scalar(old, state)?,
                    None => state.clone(),
                };
                target.insert(key.clone(), combined);
            }
        } else {
            self.scalar = merge_scalar(&self.scalar, &other.scalar)?;
        }
        Ok(())
    }

    pub fn new(family: SummaryFamilyType, keyed: bool) -> Result<Self, String> {
        use ExactKind as K;
        use ExactParams as P;
        let scalar = match &family {
            SummaryFamilyType::ExactAggregate(K::Sum, P::Sum) => ScalarState::Sum {
                sum: 0.0,
                compensation: 0.0,
                integer_sum: 0,
                seen: false,
            },
            SummaryFamilyType::ExactAggregate(K::Count, P::Count) => ScalarState::Count(0),
            SummaryFamilyType::ExactAggregate(K::Min, P::Min) => ScalarState::Min(None),
            SummaryFamilyType::ExactAggregate(K::Max, P::Max) => ScalarState::Max(None),
            SummaryFamilyType::ExactAggregate(K::Counter, P::Counter) => ScalarState::Counter(None),
            SummaryFamilyType::ExactAggregate(K::IRate, P::IRate) => {
                ScalarState::LastTwoSamples([None; 2])
            }
            SummaryFamilyType::ExactAggregate(K::Last, P::Last)
            | SummaryFamilyType::ExactAggregate(K::LastOrStaleMarker, P::LastOrStaleMarker) => {
                ScalarState::LastSample(None)
            }
            SummaryFamilyType::ExactAggregate(K::Avg, P::Avg) => {
                ScalarState::Avg(RunningAvg::default())
            }
            SummaryFamilyType::ExactAggregate(
                K::SumOfSquaredDeviations,
                P::SumOfSquaredDeviations,
            ) => ScalarState::SumOfSquaredDeviations(Moments::default()),
            _ => return Err(format!("unsupported exact Planner family: {family:?}")),
        };
        Ok(Self {
            family,
            scalar,
            keyed: keyed.then(HashMap::new),
        })
    }

    pub fn family(&self) -> &SummaryFamilyType {
        &self.family
    }
    pub(crate) fn insufficient_counter_raw_data_samples(
        &self,
        statistic: ExactKind,
        key: Option<&[String]>,
    ) -> bool {
        if statistic != self.statistic() {
            return false;
        }
        let state = match (&self.keyed, key) {
            (Some(states), Some(key)) => states.get(key),
            (None, None) => Some(&self.scalar),
            _ => None,
        };
        state.is_some_and(ScalarState::insufficient_counter_raw_data_samples)
    }
    pub fn is_keyed(&self) -> bool {
        self.keyed.is_some()
    }

    pub fn update(&mut self, key: Option<&[String]>, value: f64, timestamp: i64) {
        let state = match (&mut self.keyed, key) {
            (Some(states), Some(key)) => states
                .entry(key.to_vec())
                .or_insert_with(|| self.scalar.clone()),
            (None, None) => &mut self.scalar,
            _ => panic!("exact update population layout differs from installed DAG"),
        };
        state.update(value, timestamp);
    }

    /// The unkeyed state of `family` holding `scalar`, read back from a state
    /// column.
    pub(crate) fn from_scalar(family: SummaryFamilyType, scalar: ScalarState) -> Self {
        Self {
            family,
            scalar,
            keyed: None,
        }
    }

    /// The unkeyed population's state; `None` for a keyed state.
    pub(crate) fn scalar(&self) -> Option<&ScalarState> {
        self.keyed.is_none().then_some(&self.scalar)
    }

    fn statistic(&self) -> ExactKind {
        statistic_of(&self.family)
    }
}

/// The statistic an exact `family` answers: its [`ExactKind`].
pub(crate) fn statistic_of(family: &SummaryFamilyType) -> ExactKind {
    match family {
        SummaryFamilyType::ExactAggregate(kind, _) => *kind,
        _ => unreachable!("validated exact family"),
    }
}

impl ScalarState {
    /// The empty state of an exact `family`.
    pub(crate) fn empty(family: &SummaryFamilyType) -> Result<Self, String> {
        Ok(ExactAccumulator::new(family.clone(), false)?.scalar)
    }

    /// Add one sample: `value` observed at `timestamp_ms`.
    pub(crate) fn update(&mut self, value: f64, timestamp_ms: i64) {
        match self {
            ScalarState::Sum {
                sum,
                compensation,
                seen,
                ..
            } => {
                compensated_add(sum, compensation, value);
                *seen = true;
            }
            ScalarState::Count(count) => {
                *count = count.checked_add(1).expect("exact count overflow")
            }
            ScalarState::Min(current) => {
                *current = Some(current.map_or(value, |old| old.min(value)))
            }
            ScalarState::Max(current) => {
                *current = Some(current.map_or(value, |old| old.max(value)))
            }
            ScalarState::Counter(current) => match current {
                Some(counter) => counter.update(value, timestamp_ms),
                None => {
                    *current = Some(IncreaseAccumulator::new(
                        value,
                        timestamp_ms,
                        value,
                        timestamp_ms,
                    ))
                }
            },
            ScalarState::LastTwoSamples([older, newer]) => {
                if newer.is_none_or(|(newest, _)| timestamp_ms > newest) {
                    *older = newer.replace((timestamp_ms, value));
                }
            }
            ScalarState::LastSample(last) => {
                if last.is_none_or(|(latest, _)| timestamp_ms > latest) {
                    *last = Some((timestamp_ms, value));
                }
            }
            ScalarState::Avg(average) => average.add(value),
            ScalarState::SumOfSquaredDeviations(moments) => moments.add(value),
        }
    }

    /// Add one Int64 sample to a SUM's exact integer sum. An error when the
    /// state is not a SUM, or when the sum leaves `i128` (after more than
    /// 2^64 values).
    pub(crate) fn update_integer(&mut self, value: i64) -> Result<(), Error> {
        let ScalarState::Sum {
            integer_sum, seen, ..
        } = self
        else {
            return Err("an exact Int64 sum update requires a SUM state".into());
        };
        *integer_sum = integer_sum
            .checked_add(i128::from(value))
            .ok_or("integer aggregate overflow")?;
        *seen = true;
        Ok(())
    }

    /// A SUM as three words, as a state column and a view record keep it:
    /// the compensated Float64 sum and its compensation, or the exact
    /// integer sum (low word first) when only Int64 values were added; then
    /// a flags word, [`SUM_SEEN`] and [`SUM_INTEGER`]. A state holding
    /// both nonzero sums, which one column's values never build, keeps the
    /// integer sum added to the compensated sum. `None` for any other state.
    pub(crate) fn sum_to_words(&self) -> Option<[u64; 3]> {
        let ScalarState::Sum {
            sum,
            compensation,
            integer_sum,
            seen,
        } = *self
        else {
            return None;
        };
        let seen = u64::from(seen) * SUM_SEEN;
        Some(if integer_sum != 0 && sum == 0.0 && compensation == 0.0 {
            let bits = integer_sum as u128;
            [bits as u64, (bits >> 64) as u64, seen | SUM_INTEGER]
        } else {
            let (mut sum, mut compensation) = (sum, compensation);
            if integer_sum != 0 {
                compensated_add(&mut sum, &mut compensation, integer_sum as f64);
            }
            [sum.to_bits(), compensation.to_bits(), seen]
        })
    }

    /// The SUM [`Self::sum_to_words`] wrote.
    pub(crate) fn sum_from_words([low, high, flags]: [u64; 3]) -> Self {
        let seen = flags & SUM_SEEN != 0;
        if flags & SUM_INTEGER != 0 {
            ScalarState::Sum {
                sum: 0.0,
                compensation: 0.0,
                integer_sum: (u128::from(high) << 64 | u128::from(low)) as i128,
                seen,
            }
        } else {
            ScalarState::Sum {
                sum: f64::from_bits(low),
                compensation: f64::from_bits(high),
                integer_sum: 0,
                seen,
            }
        }
    }

    /// A SUM's value as an Int64, as SQL types the sum of an Int64 column:
    /// its exact integer sum, refused when it leaves Int64 or when the
    /// state also holds Float64 values. `None` for any other state.
    pub(crate) fn whole_sum(&self) -> Option<Result<i64, String>> {
        let ScalarState::Sum {
            sum,
            compensation,
            integer_sum,
            ..
        } = self
        else {
            return None;
        };
        Some(if *sum != 0.0 || *compensation != 0.0 {
            Err("an Int64 sum holds Float64 values".into())
        } else {
            i64::try_from(*integer_sum).map_err(|_| "integer sum overflow".into())
        })
    }

    /// The population's value; `range_ms` extrapolates a counter, read as
    /// `counter_readout` (a counter needs one), and a sum of squared
    /// deviations is read as `variance_readout` (it needs one). An empty
    /// MIN/MAX reads as `None`, as does a variance with no value or a
    /// sample variance with one (SQL's NULL).
    pub(crate) fn evaluation(
        &self,
        counter_readout: Option<CounterReadout>,
        variance_readout: Option<VarianceReadout>,
        range_ms: Option<(i64, i64)>,
    ) -> Result<Option<f64>, Error> {
        match self {
            ScalarState::Sum {
                sum,
                compensation,
                integer_sum,
                ..
            } => Ok(Some(match *integer_sum {
                // Not `+ 0.0`, which turns a sum of -0.0 into 0.0.
                0 => sum + compensation,
                integer_sum => sum + compensation + integer_sum as f64,
            })),
            ScalarState::Count(count) => Ok(Some(*count as f64)),
            ScalarState::Min(value) | ScalarState::Max(value) => Ok(*value),
            ScalarState::Counter(Some(counter)) => {
                let readout =
                    counter_readout.ok_or("a counter evaluation needs a counter readout")?;
                counter
                    .extrapolated_value(range_ms, readout == CounterReadout::Rate)
                    .map(Some)
            }
            ScalarState::Counter(None) => Err("empty counter population".into()),
            ScalarState::LastTwoSamples([Some(previous), Some(last)]) => {
                Ok(super::increase::instant_rate(*previous, *last))
            }
            ScalarState::LastTwoSamples(_) => Err("irate population lacks two samples".into()),
            ScalarState::LastSample(last) => Ok(last
                .map(|(_, value)| value)
                .filter(|&value| !crate::values::is_stale_marker(value))),
            ScalarState::Avg(average) => Ok((average.count > 0).then(|| average.value())),
            ScalarState::SumOfSquaredDeviations(moments) => {
                let readout =
                    variance_readout.ok_or("a variance evaluation needs a variance readout")?;
                let variance = moments.variance(readout.population());
                Ok(if readout.standard_deviation() {
                    variance.map(f64::sqrt)
                } else {
                    variance
                })
            }
        }
    }

    /// Whether a counter has fewer than two ordered samples (PromQL omits it).
    pub(crate) fn insufficient_counter_raw_data_samples(&self) -> bool {
        match self {
            ScalarState::Counter(None) => true,
            ScalarState::LastTwoSamples([older, _]) => older.is_none(),
            ScalarState::Counter(Some(counter)) => {
                counter.sample_count < 2
                    || counter.last_seen_timestamp == counter.starting_timestamp
            }
            _ => false,
        }
    }

    /// Whether this is a latest sample that is a stale marker
    /// (`ExactKind::LastOrStaleMarker`): its series has ended, so PromQL
    /// omits it.
    pub(crate) fn ended_by_stale_marker(&self) -> bool {
        matches!(self, ScalarState::LastSample(Some((_, value))) if crate::values::is_stale_marker(*value))
    }

    /// The earliest sample time of a counter; `None` otherwise.
    pub(crate) fn earliest_sample_ms(&self) -> Option<i64> {
        match self {
            ScalarState::Counter(Some(counter)) => Some(counter.starting_timestamp),
            _ => None,
        }
    }

    /// Whether two counter states' sample intervals overlap (share any time
    /// from first to last sample, ends included); false for other states
    /// and for an empty counter.
    pub(crate) fn overlaps_in_time(&self, other: &Self) -> bool {
        match (self, other) {
            (ScalarState::Counter(Some(a)), ScalarState::Counter(Some(b))) => {
                a.starting_timestamp <= b.last_seen_timestamp
                    && b.starting_timestamp <= a.last_seen_timestamp
            }
            _ => false,
        }
    }

    /// Whether a SUM saw no value (SQL reads it as NULL).
    pub(crate) fn is_empty_sum(&self) -> bool {
        matches!(self, ScalarState::Sum { seen: false, .. })
    }

    /// The exact count of a COUNT state.
    pub(crate) fn count(&self) -> Option<u64> {
        match self {
            ScalarState::Count(count) => Some(*count),
            _ => None,
        }
    }

    /// The merge of two states of one family.
    pub(crate) fn merge(&self, other: &Self) -> Result<Self, Error> {
        merge_scalar(self, other)
    }
}

/// A SUM's flags word ([`ScalarState::sum_to_words`]): a value was added.
pub(crate) const SUM_SEEN: u64 = 1;
/// A SUM's flags word: its first two words are its exact integer sum.
pub(crate) const SUM_INTEGER: u64 = 2;

// Kahan-Neumaier addition, clearing the correction when the running sum is infinite.
fn compensated_add(sum: &mut f64, compensation: &mut f64, value: f64) {
    let next = *sum + value;
    *compensation = if next.is_infinite() {
        0.0
    } else if sum.abs() >= value.abs() {
        *compensation + ((*sum - next) + value)
    } else {
        *compensation + ((value - next) + *sum)
    };
    *sum = next;
}

fn merge_scalar(left: &ScalarState, right: &ScalarState) -> Result<ScalarState, Error> {
    Ok(match (left, right) {
        (
            ScalarState::Sum {
                sum: a,
                compensation: ac,
                integer_sum: a_integer,
                seen: a_seen,
            },
            ScalarState::Sum {
                sum: b,
                compensation: bc,
                integer_sum: b_integer,
                seen: b_seen,
            },
        ) => {
            let (mut sum, mut compensation) = (*a, *ac);
            compensated_add(&mut sum, &mut compensation, *b);
            compensated_add(&mut sum, &mut compensation, *bc);
            ScalarState::Sum {
                sum,
                compensation,
                integer_sum: a_integer
                    .checked_add(*b_integer)
                    .ok_or("integer aggregate overflow")?,
                seen: *a_seen || *b_seen,
            }
        }
        (ScalarState::Count(a), ScalarState::Count(b)) => {
            ScalarState::Count(a.checked_add(*b).ok_or("exact count overflow")?)
        }
        (ScalarState::Min(a), ScalarState::Min(b)) => {
            ScalarState::Min(a.iter().chain(b).copied().reduce(f64::min))
        }
        (ScalarState::Max(a), ScalarState::Max(b)) => {
            ScalarState::Max(a.iter().chain(b).copied().reduce(f64::max))
        }
        (ScalarState::Counter(a), ScalarState::Counter(b)) => ScalarState::Counter(match (a, b) {
            (Some(a), Some(b)) => Some(IncreaseAccumulator::merge_pair(a, b)),
            (a, b) => a.clone().or_else(|| b.clone()),
        }),
        // The family has no sound merge (`FamilyCapability`): a tumbling
        // window does not keep the last two samples across its boundary.
        (ScalarState::LastTwoSamples(_), ScalarState::LastTwoSamples(_)) => {
            return Err("irate states do not merge".into())
        }
        (ScalarState::Avg(a), ScalarState::Avg(b)) => ScalarState::Avg(a.merge(b)),
        (ScalarState::LastSample(a), ScalarState::LastSample(b)) => {
            ScalarState::LastSample(match (a, b) {
                (Some((a_time, _)), Some((b_time, _))) if b_time > a_time => *b,
                _ => a.or(*b),
            })
        }
        (ScalarState::SumOfSquaredDeviations(a), ScalarState::SumOfSquaredDeviations(b)) => {
            ScalarState::SumOfSquaredDeviations(a.merge(b).ok_or("exact count overflow")?)
        }
        _ => return Err("exact scalar state families differ".into()),
    })
}

impl AggregateCore for ExactAccumulator {
    aggregate_core_object_methods!();
    fn merge_with(&self, other: &dyn AggregateCore) -> Result<Box<dyn AggregateCore>, Error> {
        let other = downcast_peer::<Self>(other, "merge requires Planner exact state")?;
        let mut merged = self.clone();
        merged.merge_from(other)?;
        Ok(Box::new(merged))
    }
    fn approx_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.keyed.as_ref().map_or(0, |m| {
                m.keys()
                    .map(|k| {
                        std::mem::size_of::<ScalarState>()
                            + k.iter().map(String::len).sum::<usize>()
                    })
                    .sum::<usize>()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;

    #[derive(Serialize)]
    struct Payload {
        family: SummaryFamilyType,
        scalar: ScalarState,
        keyed: Option<HashMap<Vec<String>, ScalarState>>,
    }

    fn decode(payload: &Payload) -> Result<ExactAccumulator, rmp_serde::decode::Error> {
        rmp_serde::from_slice(&rmp_serde::to_vec_named(payload).unwrap())
    }

    fn sum() -> SummaryFamilyType {
        SummaryFamilyType::ExactAggregate(ExactKind::Sum, ExactParams::Sum)
    }

    // Stored Sum preserves low-order increments across updates, persistence and tumbling-window merge.
    #[test]
    fn stored_sum_is_compensated() {
        let mut state = ExactAccumulator::new(sum(), false).unwrap();
        for value in [1e16, 1.0] {
            state.update(None, value, 0);
        }
        let bytes = rmp_serde::to_vec_named(&state).unwrap();
        let mut restored: ExactAccumulator = rmp_serde::from_slice(&bytes).unwrap();
        let mut negative = ExactAccumulator::new(sum(), false).unwrap();
        negative.update(None, -1e16, 1);
        restored.merge_from(&negative).unwrap();
        assert_eq!(
            restored
                .evaluation(ExactKind::Sum, None, None, None, None)
                .unwrap(),
            Some(1.0)
        );
    }

    // Infinite running sums retain IEEE behavior without a spurious NaN correction.
    #[test]
    fn compensated_sum_retains_infinity_rules() {
        let mut state = ExactAccumulator::new(sum(), false).unwrap();
        state.update(None, f64::INFINITY, 0);
        state.update(None, 1.0, 0);
        assert_eq!(
            state
                .evaluation(ExactKind::Sum, None, None, None, None)
                .unwrap(),
            Some(f64::INFINITY)
        );
        state.update(None, f64::NEG_INFINITY, 0);
        assert!(state
            .evaluation(ExactKind::Sum, None, None, None, None)
            .unwrap()
            .unwrap()
            .is_nan());
    }

    // An `Avg` state answers Prometheus' `avg_over_time` of its samples
    // (`promql_avg`: a compensated sum, then an incremental mean once the
    // sum would overflow; an infinite sample gives an infinite mean, +Inf
    // and -Inf NaN). One window answers it bit for bit. Windows merged in
    // either order give the same infinities and NaN, and a finite mean
    // within a few roundings of the largest magnitude averaged (not of the
    // mean): once the sum overflows, the mean switches at a merge, not at
    // a sample, and `[1e308, 1e308]` with `[-1e308, -1e308, 1]` gives
    // about 5e291 where the samples in order give 0.2.
    #[test]
    fn avg_state_answers_prometheus_avg_over_time() {
        use crate::summaries::float_reductions::promql_avg;
        let window = |samples: &[f64]| {
            let mut state =
                ExactAccumulator::new(SummaryFamilyType::exact(ExactKind::Avg), false).unwrap();
            for &value in samples {
                state.update(None, value, 0);
            }
            state
        };
        let read = |windows: &[&[f64]]| {
            let mut merged = window(windows[0]);
            for samples in &windows[1..] {
                merged.merge_from(&window(samples)).unwrap();
            }
            merged
                .evaluation(ExactKind::Avg, None, None, None, None)
                .unwrap()
                .unwrap()
        };
        let cases: [&[&[f64]]; 10] = [
            &[&[1.0, 2.0, 4.0]],
            &[&[0.1, 0.2], &[0.3]],
            &[&[1e16, 1.0, -1e16]],
            &[&[1.0, f64::NAN], &[2.0]],
            &[&[f64::INFINITY, f64::NEG_INFINITY]],
            &[&[1.0], &[f64::INFINITY, 2.0]],
            &[&[1e308, 1e308, 1e308], &[1e308]],
            &[&[1e308], &[1e308, 0.0]],
            &[&[-1e308, -1e308], &[f64::INFINITY]],
            &[&[1e308, 1e308], &[-1e308, -1e308, 1.0]],
        ];
        for windows in cases {
            let samples: Vec<f64> = windows.concat();
            let expected = promql_avg(&samples);
            let answered = read(windows);
            for order in [windows.to_vec(), windows.iter().rev().copied().collect()] {
                let answered_in_order = read(&order);
                if expected.is_finite() {
                    let largest = samples.iter().fold(0f64, |m, x| m.max(x.abs()));
                    assert!(
                        (answered_in_order - expected).abs() <= 16.0 * f64::EPSILON * largest,
                        "{windows:?}: {answered_in_order} vs {expected}"
                    );
                } else {
                    assert_eq!(
                        format!("{answered_in_order}"),
                        format!("{expected}"),
                        "{windows:?}"
                    );
                }
            }
            if windows.len() == 1 {
                assert_eq!(answered.to_bits(), expected.to_bits(), "{windows:?}");
            }
        }
        let empty = window(&[]);
        assert_eq!(
            empty
                .evaluation(ExactKind::Avg, None, None, None, None)
                .unwrap(),
            None
        );
    }

    // A `Last` state answers the latest sample it saw; merged windows answer
    // the later window's latest whichever merges first, and an empty window
    // changes nothing.
    #[test]
    fn last_state_answers_the_latest_sample_in_any_merge_order() {
        let last = |state: &ExactAccumulator| {
            state
                .evaluation(ExactKind::Last, None, None, None, None)
                .unwrap()
        };
        assert_eq!(last(&last_window(&[])), None);
        assert_eq!(last(&last_window(&[(1_000, 1.0), (2_000, 2.0)])), Some(2.0));
        let (older, newer) = (last_window(&[(1_000, 5.0)]), last_window(&[(3_000, 7.0)]));
        for (first, second) in [(&older, &newer), (&newer, &older)] {
            let mut merged = first.clone();
            merged.merge_from(second).unwrap();
            merged.merge_from(&last_window(&[])).unwrap();
            assert_eq!(last(&merged), Some(7.0));
        }
    }

    // Of samples at one time, a `Last` state keeps the first updated or
    // merged, which Prometheus keeps: a sample sent again (a sender's
    // retry, updated or merged late) leaves it.
    #[test]
    fn last_state_keeps_the_first_sample_at_one_time() {
        let last = |state: &ExactAccumulator| {
            state
                .evaluation(ExactKind::Last, None, None, None, None)
                .unwrap()
        };
        assert_eq!(last(&last_window(&[(2_000, 1.0), (2_000, 3.0)])), Some(1.0));
        let mut merged = last_window(&[(3_000, 7.0)]);
        merged.merge_from(&last_window(&[(3_000, 8.0)])).unwrap();
        assert_eq!(last(&merged), Some(7.0));
    }

    // A `LastOrStaleMarker` state whose latest sample is a stale marker
    // answers no value: after the value (5 then a stale marker), merged
    // with an older window, and first at one time (a stale marker then 7).
    // A value first at one time (7 then a stale marker) answers.
    #[test]
    fn a_stale_marker_as_the_latest_sample_ends_the_series() {
        let stale = f64::from_bits(crate::values::STALE_MARKER);
        let family = SummaryFamilyType::ExactAggregate(
            ExactKind::LastOrStaleMarker,
            ExactParams::LastOrStaleMarker,
        );
        let window = |samples: &[(i64, f64)]| {
            let mut state = ExactAccumulator::new(family.clone(), false).unwrap();
            for &(time, value) in samples {
                state.update(None, value, time);
            }
            state
        };
        let read = |state: &ExactAccumulator| {
            state
                .evaluation(ExactKind::LastOrStaleMarker, None, None, None, None)
                .unwrap()
        };
        let ended = window(&[(1_000, 5.0), (2_000, stale)]);
        assert_eq!(read(&ended), None);
        let mut merged = window(&[(500, 4.0)]);
        merged.merge_from(&ended).unwrap();
        assert_eq!(read(&merged), None);
        assert_eq!(read(&window(&[(1_000, stale), (1_000, 7.0)])), None);
        assert_eq!(read(&window(&[(1_000, 7.0), (1_000, stale)])), Some(7.0));
    }

    /// A `Last` state updated with `samples` in order.
    fn last_window(samples: &[(i64, f64)]) -> ExactAccumulator {
        let family = SummaryFamilyType::ExactAggregate(ExactKind::Last, ExactParams::Last);
        let mut state = ExactAccumulator::new(family, false).unwrap();
        for &(time, value) in samples {
            state.update(None, value, time);
        }
        state
    }

    // A persisted exact state decodes back to the same family, layout and evaluation.
    #[test]
    fn serialized_state_round_trips() {
        let mut state = ExactAccumulator::new(sum(), true).unwrap();
        let key = ["a".to_string()];
        state.update(Some(&key), 2.5, 0);
        let bytes = rmp_serde::to_vec_named(&state).unwrap();
        let restored: ExactAccumulator = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(restored.family(), &sum());
        assert_eq!(
            restored
                .evaluation(ExactKind::Sum, None, None, None, Some(&key))
                .unwrap(),
            Some(2.5)
        );
    }

    // One counter state answers `rate` and `increase`: the increase
    // extrapolated to the range, and that per second; a counter evaluation
    // without a readout is an error. A state persisted under the family
    // names `Rate` or `Increase` (before they shared a state) is refused.
    #[test]
    fn one_counter_state_answers_rate_and_increase() {
        let counter = SummaryFamilyType::exact(ExactKind::Counter);
        let mut state = ExactAccumulator::new(counter.clone(), false).unwrap();
        for (time, value) in [(10_000, 5.), (20_000, 8.), (30_000, 2.), (40_000, 6.)] {
            state.update(None, value, time);
        }
        let read = |state: &ExactAccumulator, readout| {
            state
                .evaluation(
                    ExactKind::Counter,
                    Some(readout),
                    None,
                    Some((0, 60_000)),
                    None,
                )
                .unwrap()
                .unwrap()
        };
        let increase = read(&state, CounterReadout::Increase);
        let rate = read(&state, CounterReadout::Rate);
        // 3 + 2 (after the reset) + 4 over 30 s, extrapolated 10 s back to
        // the range start (within 1.1 sample intervals) and half an
        // interval (5 s) forward: 9 × 45 / 30 = 13.5, 0.225 per second of
        // the 60 s range.
        assert!((increase - 13.5).abs() < 1e-12, "{increase}");
        assert!((rate - 0.225).abs() < 1e-12, "{rate}");
        assert!(state
            .evaluation(ExactKind::Counter, None, None, Some((0, 60_000)), None)
            .is_err());
        let json = serde_json::to_string(&state).unwrap();
        for old_name in ["Rate", "Increase"] {
            let old = json.replace(
                r#"["Counter","Counter"]"#,
                &format!(r#"["{old_name}","{old_name}"]"#),
            );
            assert_ne!(old, json);
            assert!(serde_json::from_str::<ExactAccumulator>(&old).is_err());
        }
        // A counter state holding its increase (`total_increase`) rather
        // than its reset correction is refused, not read with a correction
        // of 0.
        let increase_state = json.replace(r#""reset_correction""#, r#""total_increase""#);
        assert_ne!(increase_state, json);
        assert!(serde_json::from_str::<ExactAccumulator>(&increase_state).is_err());
    }

    // A stored Int64 sum keeps its exact integer sum beyond 2^64 through
    // JSON and MessagePack, as a state object is persisted.
    #[test]
    fn stored_integer_sum_round_trips() {
        let mut state = ExactAccumulator::new(sum(), false).unwrap();
        for _ in 0..3 {
            state.scalar.update_integer(i64::MAX).unwrap();
        }
        let json: ExactAccumulator =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        let msgpack: ExactAccumulator =
            rmp_serde::from_slice(&rmp_serde::to_vec_named(&state).unwrap()).unwrap();
        for restored in [json, msgpack] {
            assert!(matches!(
                restored.scalar,
                ScalarState::Sum { integer_sum, seen: true, .. }
                    if integer_sum == 3 * i128::from(i64::MAX)
            ));
        }
    }

    // Decoding rejects population states that differ from the declared family.
    #[test]
    fn decode_rejects_state_of_another_family() {
        let scalar = Payload {
            family: sum(),
            scalar: ScalarState::Count(3),
            keyed: None,
        };
        assert!(decode(&scalar).is_err());
        let key = vec!["a".to_string()];
        let keyed = Payload {
            family: sum(),
            scalar: ScalarState::Sum {
                sum: 0.0,
                compensation: 0.0,
                integer_sum: 0,
                seen: false,
            },
            keyed: Some(HashMap::from([(key, ScalarState::Max(Some(1.0)))])),
        };
        assert!(decode(&keyed).is_err());
    }

    // Decoding rejects families that have no exact Planner state.
    #[test]
    fn decode_rejects_unsupported_family() {
        let payload = Payload {
            family: SummaryFamilyType::ExactAggregate(ExactKind::Sum, ExactParams::Count),
            scalar: ScalarState::Sum {
                sum: 0.0,
                compensation: 0.0,
                integer_sum: 0,
                seen: false,
            },
            keyed: None,
        };
        assert!(decode(&payload).is_err());
    }

    fn moments() -> SummaryFamilyType {
        SummaryFamilyType::exact(ExactKind::SumOfSquaredDeviations)
    }

    const READOUTS: [VarianceReadout; 4] = [
        VarianceReadout::SampleVariance,
        VarianceReadout::PopulationVariance,
        VarianceReadout::SampleStdDev,
        VarianceReadout::PopulationStdDev,
    ];

    /// One sum-of-squared-deviations state over `values`.
    fn moments_of(values: impl IntoIterator<Item = f64>) -> ExactAccumulator {
        let mut state = ExactAccumulator::new(moments(), false).unwrap();
        for value in values {
            state.update(None, value, 0);
        }
        state
    }

    fn read(state: &ExactAccumulator, readout: VarianceReadout) -> Option<f64> {
        state
            .evaluation(
                ExactKind::SumOfSquaredDeviations,
                None,
                Some(readout),
                None,
                None,
            )
            .unwrap()
    }

    fn merged(a: &ExactAccumulator, b: &ExactAccumulator) -> ExactAccumulator {
        let mut merged = a.clone();
        merged.merge_from(b).unwrap();
        merged
    }

    /// `n` values `1e9 + k / 1024` with `k` a pseudo-random integer in
    /// [-1024, 1024]: a mean of about 1e9 and a variance of about 1/3, each
    /// value exact in an f64. Also the `k`s, for the exact variance.
    fn large_mean_small_variance(n: usize) -> (Vec<f64>, Vec<i64>) {
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let ks: Vec<i64> = (0..n)
            .map(|_| {
                seed = seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                ((seed >> 33) % 2_049) as i64 - 1_024
            })
            .collect();
        let values = ks.iter().map(|&k| 1e9 + k as f64 / 1_024.0).collect();
        (values, ks)
    }

    /// The exact variance of `1e9 + k / 1024` over `ks`, by integer
    /// arithmetic (the shift by 1e9 does not change it): `(n Σk² − (Σk)²) /
    /// (n · divisor) / 1024²`, rounded once to f64.
    fn exact_variance(ks: &[i64], population: bool) -> f64 {
        let n = ks.len() as i128;
        let sum: i128 = ks.iter().map(|&k| k as i128).sum();
        let sum_of_squares: i128 = ks.iter().map(|&k| (k as i128) * (k as i128)).sum();
        let divisor = if population { n } else { n - 1 };
        let numerator = n * sum_of_squares - sum * sum;
        numerator as f64 / (n * divisor) as f64 / (1_024.0 * 1_024.0)
    }

    fn assert_close(actual: f64, expected: f64, relative: f64, what: &str) {
        assert!(
            (actual - expected).abs() <= relative * expected.abs(),
            "{what}: {actual} vs {expected}"
        );
    }

    // Adversarial data, a mean of 1e9 and a variance of 1/3, built in four
    // tumbling windows and merged: every readout matches the exact variance
    // (integer arithmetic) to 1e-6. Welford's relative error grows as
    // ε · mean / σ (here 2.2e-16 · 1.7e9 ≈ 4e-7: each deviation is taken
    // from a mean rounded to its ulp, 1.2e-7), the same as the raw
    // `Aggregate`'s, which updates alike. The naive formula over the same values,
    // (Σx² − (Σx)²/n) / (n − 1), even with compensated sums, is off by more
    // than 1%: Σx² is about 1e22, so its rounding alone swamps n · 1/3.
    #[test]
    fn merged_variance_matches_exact_two_pass_on_a_large_mean_and_small_variance() {
        let (values, ks) = large_mean_small_variance(10_000);
        let windows: Vec<ExactAccumulator> = values
            .chunks(2_500)
            .map(|window| moments_of(window.iter().copied()))
            .collect();
        let mut state = windows[0].clone();
        for window in &windows[1..] {
            state.merge_from(window).unwrap();
        }
        for population in [false, true] {
            let exact = exact_variance(&ks, population);
            let (variance, stddev) = if population {
                (
                    VarianceReadout::PopulationVariance,
                    VarianceReadout::PopulationStdDev,
                )
            } else {
                (
                    VarianceReadout::SampleVariance,
                    VarianceReadout::SampleStdDev,
                )
            };
            assert_close(read(&state, variance).unwrap(), exact, 1e-6, "variance");
            assert_close(read(&state, stddev).unwrap(), exact.sqrt(), 1e-6, "stddev");
        }
        let (mut sum, mut sum_compensation) = (0.0, 0.0);
        let (mut squares, mut squares_compensation) = (0.0, 0.0);
        for &value in &values {
            compensated_add(&mut sum, &mut sum_compensation, value);
            compensated_add(&mut squares, &mut squares_compensation, value * value);
        }
        let n = values.len() as f64;
        let (sum, squares) = (sum + sum_compensation, squares + squares_compensation);
        let naive = (squares - sum * sum / n) / (n - 1.0);
        let exact = exact_variance(&ks, false);
        assert!(
            (naive - exact).abs() > 0.01 * exact,
            "naive {naive} vs exact {exact}"
        );
    }

    // Chan's merge is associative and has the empty state as identity, to
    // rounding: three states of different sizes and means merged either way
    // round, and the state of all values built in one pass, read alike to
    // 1e-12 for every readout; merging an empty state changes nothing.
    #[test]
    fn merge_is_associative_and_matches_one_pass() {
        let a: Vec<f64> = (0..37).map(|i| 1e6 + f64::from(i) * 0.25).collect();
        let b: Vec<f64> = (0..5).map(|i| -3.0 + f64::from(i * i)).collect();
        let c: Vec<f64> = (0..101).map(|i| 1e-3 * f64::from(i % 7)).collect();
        let [sa, sb, sc] = [&a, &b, &c].map(|values| moments_of(values.iter().copied()));
        let left = merged(&merged(&sa, &sb), &sc);
        let right = merged(&sa, &merged(&sb, &sc));
        let one_pass = moments_of(a.iter().chain(&b).chain(&c).copied());
        let empty = moments_of([]);
        for readout in READOUTS {
            let expected = read(&one_pass, readout).unwrap();
            assert_close(read(&left, readout).unwrap(), expected, 1e-12, "left");
            assert_close(read(&right, readout).unwrap(), expected, 1e-12, "right");
            assert_eq!(read(&merged(&sa, &empty), readout), read(&sa, readout));
            assert_eq!(read(&merged(&empty, &sa), readout), read(&sa, readout));
        }
    }

    // SQL semantics: no value reads NULL (`None`) for every readout; one
    // value has population variance and stddev 0 and no sample variance
    // or stddev (NULL); 1, 2 and 4 have population variance 14/9 and
    // sample variance 7/3, and their square roots.
    #[test]
    fn sample_and_population_readouts_follow_sql() {
        let empty = moments_of([]);
        for readout in READOUTS {
            assert_eq!(read(&empty, readout), None, "{readout:?}");
        }
        let one = moments_of([5.0]);
        assert_eq!(read(&one, VarianceReadout::PopulationVariance), Some(0.0));
        assert_eq!(read(&one, VarianceReadout::PopulationStdDev), Some(0.0));
        assert_eq!(read(&one, VarianceReadout::SampleVariance), None);
        assert_eq!(read(&one, VarianceReadout::SampleStdDev), None);
        let three = moments_of([1.0, 2.0, 4.0]);
        for (readout, expected) in [
            (VarianceReadout::PopulationVariance, 14.0 / 9.0),
            (VarianceReadout::SampleVariance, 7.0 / 3.0),
            (VarianceReadout::PopulationStdDev, (14.0f64 / 9.0).sqrt()),
            (VarianceReadout::SampleStdDev, (7.0f64 / 3.0).sqrt()),
        ] {
            assert_close(read(&three, readout).unwrap(), expected, 1e-15, "1, 2, 4");
        }
    }

    // A NaN or infinite value makes every readout NaN, as Prometheus'
    // `stdvar_over_time` gives, and stays through a merge either way.
    #[test]
    fn a_nan_or_infinite_value_reads_nan() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let state = moments_of([1.0, bad, 3.0]);
            for readout in READOUTS {
                assert!(read(&state, readout).unwrap().is_nan(), "{bad} {readout:?}");
                let finite = moments_of([2.0, 4.0]);
                for merged in [merged(&state, &finite), merged(&finite, &state)] {
                    assert!(read(&merged, readout).unwrap().is_nan());
                }
            }
        }
    }

    // The state is read only with a variance readout; it survives
    // persistence.
    #[test]
    fn a_variance_needs_a_readout_and_survives_persistence() {
        let state = moments_of([1.0, 2.0, 4.0]);
        let kind = ExactKind::SumOfSquaredDeviations;
        assert!(state.evaluation(kind, None, None, None, None).is_err());
        let bytes = rmp_serde::to_vec_named(&state).unwrap();
        let restored: ExactAccumulator = rmp_serde::from_slice(&bytes).unwrap();
        for readout in READOUTS {
            assert_eq!(read(&restored, readout), read(&state, readout));
        }
    }
}
