use crate::summaries::summary_kernels::traits::{aggregate_core_object_methods, downcast_peer};
use crate::values::AggregateCore;
use serde::{Deserialize, Serialize};

/// Accumulator for tracking increases in counter metrics
/// Stores the starting and last seen values with timestamps
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncreaseAccumulator {
    pub starting_value: f64,
    pub starting_timestamp: i64,
    pub last_seen_value: f64,
    pub last_seen_timestamp: i64,
    /// The sum of the value before each counter reset (a sample below the
    /// one before it), which Prometheus adds to `last - first`. A NaN
    /// sample compares false, so it is never a reset: as in Prometheus, a
    /// NaN between the first and last samples leaves the increase finite.
    /// Required when decoding: a state that holds an increase in its place
    /// instead (field `total_increase`, state format 1) is refused, not
    /// read as a correction of 0. Changing a field's meaning bumps
    /// `STATE_FORMAT_VERSION`.
    pub reset_correction: f64,
    #[serde(default)]
    pub sample_count: u64,
}

impl IncreaseAccumulator {
    /// Merge two counter intervals without a temporary collection. Ties retain
    /// the left input, matching the stable ordering of multi-tumbling-window merges.
    pub(crate) fn merge_pair(left: &Self, right: &Self) -> Self {
        let (first, second) = if left.starting_timestamp <= right.starting_timestamp {
            (left, right)
        } else {
            (right, left)
        };
        let mut merged = first.clone();
        if second.starting_timestamp > merged.last_seen_timestamp
            && second.starting_value < merged.last_seen_value
        {
            merged.reset_correction += merged.last_seen_value;
        }
        merged.reset_correction += second.reset_correction;
        merged.sample_count = merged.sample_count.saturating_add(second.sample_count);
        if second.last_seen_timestamp > merged.last_seen_timestamp {
            merged.last_seen_value = second.last_seen_value;
            merged.last_seen_timestamp = second.last_seen_timestamp;
        }

        merged
    }

    pub fn new(
        starting_value: f64,
        starting_timestamp: i64,
        last_seen_value: f64,
        last_seen_timestamp: i64,
    ) -> Self {
        let reset_correction =
            if last_seen_timestamp > starting_timestamp && last_seen_value < starting_value {
                starting_value
            } else {
                0.0
            };
        let sample_count = if last_seen_timestamp > starting_timestamp {
            2
        } else {
            1
        };
        Self {
            starting_value,
            starting_timestamp,
            last_seen_value,
            last_seen_timestamp,
            reset_correction,
            sample_count,
        }
    }

    pub fn update(&mut self, value: f64, timestamp: i64) {
        if timestamp < self.last_seen_timestamp {
            return;
        }
        if timestamp == self.last_seen_timestamp {
            return;
        }
        if value < self.last_seen_value {
            self.reset_correction += self.last_seen_value;
        }
        self.last_seen_value = value;
        self.last_seen_timestamp = timestamp;
        self.sample_count = self.sample_count.saturating_add(1);
    }
}

impl AggregateCore for IncreaseAccumulator {
    aggregate_core_object_methods!();

    fn merge_with(
        &self,
        other: &dyn AggregateCore,
    ) -> Result<Box<dyn AggregateCore>, Box<dyn std::error::Error + Send + Sync>> {
        // Downcast to IncreaseAccumulator
        let other_increase = downcast_peer::<IncreaseAccumulator>(
            other,
            "Failed to downcast to IncreaseAccumulator",
        )?;

        let merged = Self::merge_pair(self, other_increase);
        Ok(Box::new(merged))
    }

    fn approx_memory_bytes(&self) -> usize {
        // Two f64 values, two i64 timestamps and the running totals.
        std::mem::size_of::<Self>()
    }
}

impl IncreaseAccumulator {
    /// The counter's increase from the first to the last sample, as
    /// Prometheus `extrapolatedRate` reads it: `last - first` plus the
    /// value before each reset. Example: 70, 80, NaN, 5 reads 5 - 70 = -65
    /// (the NaN hides the reset), and 70, 80, 5 reads 5 - 70 + 80 = 15.
    fn delta(&self) -> f64 {
        self.last_seen_value - self.starting_value + self.reset_correction
    }

    /// PromQL-style increase or rate, extrapolated to `range_ms` when given.
    pub(crate) fn extrapolated_value(
        &self,
        range_ms: Option<(i64, i64)>,
        is_rate: bool,
    ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
        if self.sample_count < 2 || self.last_seen_timestamp <= self.starting_timestamp {
            return Err("at least two ordered counter samples are required".into());
        }
        let Some(range_ms) = range_ms else {
            let sampled_interval_seconds =
                (self.last_seen_timestamp - self.starting_timestamp) as f64 / 1000.0;
            return Ok(if is_rate {
                self.delta() / sampled_interval_seconds
            } else {
                self.delta()
            });
        };
        if range_ms.1 <= range_ms.0 {
            return Err("invalid counter evaluation range".into());
        }
        extrapolated_rate(
            SampledDelta {
                first_sample: (self.starting_timestamp, self.starting_value),
                last_sample_ms: self.last_seen_timestamp,
                sample_count: self.sample_count,
                delta: self.delta(),
            },
            range_ms,
            true,
            is_rate,
        )
        .ok_or_else(|| "at least two ordered counter samples are required".into())
    }
}

/// What PromQL's `rate`, `increase` and `delta` read of one series' samples
/// in a range: the first sample `(time_ms, value)`, the last sample's time,
/// the number of samples, and the change from first to last (for a counter,
/// with each reset adding the value before it). Example: samples 1, 2, …,
/// 17 every 15 s from 60 s are `first_sample: (60_000, 1.)`,
/// `last_sample_ms: 300_000`, `sample_count: 17`, `delta: 16.`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct SampledDelta {
    pub(crate) first_sample: (i64, f64),
    pub(crate) last_sample_ms: i64,
    pub(crate) sample_count: u64,
    pub(crate) delta: f64,
}

/// Prometheus `extrapolatedRate` (promql/functions.go, v3.16.0) over float
/// samples: `sampled`'s delta extrapolated to the range `(start_ms,
/// end_ms]`, per second of the range when `is_rate`. A side whose nearest
/// sample lies more than 1.1 average sample intervals from the range bound
/// extrapolates half an interval only; then, for a `counter`, the start
/// extrapolates no further back than where the counter would reach zero.
/// `None` under two samples or with no time between them, as Prometheus
/// emits no sample.
///
/// Example: samples 1, 2, …, 17 every 15 s from 60 s, `increase(x[5m])` at
/// 300 s: 60 s before the first sample exceeds 16.5 s, so the start
/// extrapolates 7.5 s; the zero point lies 15 s back, farther. The result
/// is 16 × (240 + 7.5) / 240 = 16.5.
pub(crate) fn extrapolated_rate(
    sampled: SampledDelta,
    (start_ms, end_ms): (i64, i64),
    counter: bool,
    is_rate: bool,
) -> Option<f64> {
    let SampledDelta {
        first_sample: (first_ms, first_value),
        last_sample_ms,
        sample_count,
        delta,
    } = sampled;
    let sampled_interval_seconds = (last_sample_ms as f64 - first_ms as f64) / 1000.;
    if sample_count < 2 || sampled_interval_seconds <= 0. {
        return None;
    }
    let average_interval_seconds = sampled_interval_seconds / (sample_count - 1) as f64;
    let extrapolation_threshold_seconds = average_interval_seconds * 1.1;
    let mut to_start_seconds = (first_ms as f64 - start_ms as f64) / 1000.;
    let mut to_end_seconds = (end_ms as f64 - last_sample_ms as f64) / 1000.;
    if to_start_seconds >= extrapolation_threshold_seconds {
        to_start_seconds = average_interval_seconds / 2.;
    }
    // After the half-interval cap, as Prometheus 3.x orders it.
    if counter && delta > 0. && first_value >= 0. {
        to_start_seconds = to_start_seconds.min(sampled_interval_seconds * first_value / delta);
    }
    if to_end_seconds >= extrapolation_threshold_seconds {
        to_end_seconds = average_interval_seconds / 2.;
    }
    let mut factor =
        (sampled_interval_seconds + to_start_seconds + to_end_seconds) / sampled_interval_seconds;
    if is_rate {
        factor /= (end_ms as f64 - start_ms as f64) / 1000.;
    }
    Some(delta * factor)
}

/// PromQL `irate` over a series' last two samples `(time_ms, value)`,
/// `previous` older than `last`: the increase per second, the newer value
/// being the increase after a counter reset. `None` when both share a time,
/// as Prometheus `instantValue` emits no sample then. Example: 8 then 3
/// 10 s later is a reset, 3 / 10 = 0.3.
pub(crate) fn instant_rate(previous: (i64, f64), last: (i64, f64)) -> Option<f64> {
    let interval_ms = last.0 - previous.0;
    if interval_ms == 0 {
        return None;
    }
    let increase = if last.1 < previous.1 {
        last.1
    } else {
        last.1 - previous.1
    };
    Some(increase / (interval_ms as f64 / 1000.))
}

#[cfg(test)]
mod tests {
    use super::*;

    // PromQL `irate` of the last two samples: their increase per second, the
    // newer value after a counter reset, and no value when both share a time
    // (Prometheus `instantValue` avoids dividing by zero).
    #[test]
    fn instant_rate_is_promql_irate() {
        assert_eq!(instant_rate((10_000, 5.), (20_000, 8.)), Some(0.3));
        assert_eq!(instant_rate((10_000, 8.), (20_000, 3.)), Some(0.3));
        assert_eq!(instant_rate((20_000, 5.), (20_000, 8.)), None);
    }

    /// The counter state of `samples`, `(time_ms, value)` in time order.
    fn counter(samples: &[(i64, f64)]) -> IncreaseAccumulator {
        let (first_ms, first) = samples[0];
        let mut state = IncreaseAccumulator::new(first, first_ms, first, first_ms);
        for &(time_ms, value) in &samples[1..] {
            state.update(value, time_ms);
        }
        state
    }

    // Prometheus `extrapolatedRate` reads `last - first` plus the value
    // before each reset (`currPoint.F < prevValue`), so a NaN sample is a
    // sample: a NaN first or last sample makes the increase NaN, while a
    // NaN between them compares false and is never a reset, leaving the
    // increase finite and hiding a reset right after it. Prometheus 3.5
    // answers `increase` over the window `(0 s, 60 s]` of samples every
    // 10 s alike: 70, 80, NaN, 100, 110, 120 is 60; 70, 80, NaN, 5, 15, 25
    // is -54; one ending in NaN is NaN. One state built over all samples
    // and one merged from two windows read the same.
    #[test]
    fn a_nan_sample_reads_as_prometheus_extrapolated_rate() {
        let nan = f64::NAN;
        let same = |a: f64, b: f64| a == b || (a.is_nan() && b.is_nan());
        for (values, expected) in [
            ([70., 80., nan, 100., 110., 120.], 60.),
            ([70., 80., nan, 5., 15., 25.], -54.),
            ([70., 80., 90., 100., 110., nan], nan),
            ([nan, 80., 90., 100., 110., 120.], nan),
            ([nan; 6], nan),
            ([70., 80., 90., 5., 15., 25.], 54.),
            // +Inf then 100 is a reset adding +Inf; Prometheus answers +Inf.
            ([70., 80., f64::INFINITY, 100., 110., 120.], f64::INFINITY),
        ] {
            let samples: Vec<(i64, f64)> = (1..=6).map(|i| 10_000 * i).zip(values).collect();
            let whole = counter(&samples);
            let increase = |state: &IncreaseAccumulator| {
                state.extrapolated_value(Some((0, 60_000)), false).unwrap()
            };
            for split in 1..samples.len() {
                let merged = IncreaseAccumulator::merge_pair(
                    &counter(&samples[split..]),
                    &counter(&samples[..split]),
                );
                assert!(
                    same(increase(&merged), increase(&whole)),
                    "{values:?} split at {split}"
                );
            }
            let answer = increase(&whole);
            assert!(
                same(answer, expected),
                "{values:?}: {answer}, expected {expected}"
            );
        }
    }

    #[test]
    fn test_increase_accumulator_creation() {
        let starting_value = 10.0;
        let last_seen_value = 25.0;
        let acc = IncreaseAccumulator::new(starting_value, 1000, last_seen_value, 2000);

        assert_eq!(acc.starting_value, 10.0);
        assert_eq!(acc.starting_timestamp, 1000);
        assert_eq!(acc.last_seen_value, 25.0);
        assert_eq!(acc.last_seen_timestamp, 2000);
    }

    #[test]
    fn test_increase_accumulator_update() {
        let starting_value = 10.0;
        let mut acc = IncreaseAccumulator::new(starting_value, 1000, starting_value, 1000);

        let new_measurement = 25.0;
        acc.update(new_measurement, 2000);

        assert_eq!(acc.last_seen_value, 25.0);
        assert_eq!(acc.last_seen_timestamp, 2000);
        assert_eq!(acc.starting_value, 10.0); // Should remain unchanged
    }
}
