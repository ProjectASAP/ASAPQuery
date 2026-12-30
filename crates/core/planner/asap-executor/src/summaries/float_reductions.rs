//! Prometheus' floating-point rules for sum, avg and quantile, shared by
//! the operators and the exact summary states: the exact `Avg` state
//! ([`RunningAvg`]) keeps the running form of [`promql_avg`], so both give
//! one answer over the same values.

// Matches Prometheus `quantile`: NaN for no values or a NaN q, ±Inf outside
// [0, 1], and NaN samples ordered first.
pub(crate) fn quantile(q: f64, mut values: Vec<f64>) -> f64 {
    if values.is_empty() || q.is_nan() {
        return f64::NAN;
    }
    if q < 0. {
        return f64::NEG_INFINITY;
    }
    if q > 1. {
        return f64::INFINITY;
    }
    values.sort_by(|a, b| match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        _ => a.total_cmp(b),
    });
    interpolated(q, &values)
}

/// Linear interpolation between the closest ranks of nonempty, sorted
/// `values` at rank `q * (n - 1)`, as Prometheus `quantile` and SQL
/// `percentile_cont` both define it.
pub(crate) fn interpolated(q: f64, values: &[f64]) -> f64 {
    let rank = q * (values.len() - 1) as f64;
    let low = rank.floor() as usize;
    let high = (low + 1).min(values.len() - 1);
    let weight = rank - low as f64;
    // A rank on a value reads it alone, as Prometheus does: weighing the
    // next value by 0 would make an infinite neighbor NaN (1, 2, +Inf at
    // q = 0.5 is 2).
    if weight == 0. {
        return values[low];
    }
    values[low] * (1. - weight) + values[high] * weight
}

/// Prometheus `kahansum.Inc`: Kahan-Neumaier compensated addition, with the
/// compensation cleared once the sum is infinite.
pub(crate) fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    let c = if t.is_infinite() {
        0.
    } else if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, c)
}

/// Prometheus `sum` and `sum_over_time` from `start`.
pub(crate) fn promql_sum(start: f64, values: &[f64]) -> f64 {
    let (sum, c) = values
        .iter()
        .fold((start, 0.), |(sum, c), &v| kahan_inc(v, sum, c));
    compensated_sum_value(sum, c)
}

/// Prometheus `avg` and `avg_over_time`: a compensated sum divided by the
/// count until the running sum would overflow, then an incremental mean.
/// NaN for no values.
pub(crate) fn promql_avg(values: &[f64]) -> f64 {
    let Some((&first, rest)) = values.split_first() else {
        return f64::NAN;
    };
    let (mut sum, mut c, mut mean, mut incremental) = (first, 0., 0., false);
    for (i, &v) in rest.iter().enumerate() {
        let count = (i + 2) as f64;
        if !incremental {
            let (next, next_c) = kahan_inc(v, sum, c);
            if !next.is_infinite() {
                (sum, c) = (next, next_c);
                continue;
            }
            incremental = true;
            mean = sum / (count - 1.);
            c /= count - 1.;
        }
        let q = (count - 1.) / count;
        (mean, c) = kahan_inc(v / count, q * mean, q * c);
    }
    let count = values.len() as f64;
    if incremental {
        mean + c
    } else {
        sum / count + c / count
    }
}

/// Prometheus `avg` as a running state: a compensated sum until it would
/// overflow, then an incremental mean (see [`promql_avg`]). It is
/// also the exact `Avg` summary state, which merges ([`Self::merge`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RunningAvg {
    pub(crate) sum: f64,
    pub(crate) compensation: f64,
    pub(crate) mean: f64,
    pub(crate) incremental: bool,
    pub(crate) count: u64,
}

impl RunningAvg {
    pub(crate) fn add(&mut self, value: f64) {
        if self.count == 0 {
            *self = Self {
                sum: value,
                count: 1,
                ..Self::default()
            };
            return;
        }
        self.count += 1;
        let count = self.count as f64;
        if !self.incremental {
            let (next, next_c) = kahan_inc(value, self.sum, self.compensation);
            if !next.is_infinite() {
                (self.sum, self.compensation) = (next, next_c);
                return;
            }
            // An incremental state keeps no sum ([`Self::to_words`]).
            self.incremental = true;
            self.mean = self.sum / (count - 1.);
            self.sum = 0.;
            self.compensation /= count - 1.;
        }
        let q = (count - 1.) / count;
        (self.mean, self.compensation) =
            kahan_inc(value / count, q * self.mean, q * self.compensation);
    }

    /// The state of the values of `self` and `other` together: their
    /// compensated sums added while both are sums and the total stays
    /// finite; otherwise (an overflow, or an infinite value, which turns a
    /// sum into a mean as [`Self::add`] does) the mean of the two means
    /// weighted by their counts, an incremental mean.
    pub(crate) fn merge(&self, other: &Self) -> Self {
        if other.count == 0 {
            return *self;
        }
        if self.count == 0 {
            return *other;
        }
        let count = self.count + other.count;
        if !self.incremental && !other.incremental {
            let (sum, compensation) = kahan_inc(other.sum, self.sum, self.compensation);
            let (sum, compensation) = kahan_inc(other.compensation, sum, compensation);
            if !sum.is_infinite() {
                return Self {
                    sum,
                    compensation,
                    count,
                    ..Self::default()
                };
            }
        }
        let share = |part: &Self| part.count as f64 / count as f64;
        let (mean, compensation) =
            kahan_inc(other.value() * share(other), self.value() * share(self), 0.);
        Self {
            mean,
            compensation,
            incremental: true,
            count,
            ..Self::default()
        }
    }

    /// The state as three words, as a state column and a view record keep
    /// it: the sum (or, once incremental, the mean), its compensation, and
    /// the count with the top bit set once incremental. A sum and a mean
    /// are never both in use.
    pub(crate) fn to_words(self) -> (f64, f64, u64) {
        let value = if self.incremental {
            self.mean
        } else {
            self.sum
        };
        (
            value,
            self.compensation,
            self.count | u64::from(self.incremental) << 63,
        )
    }

    /// The state [`Self::to_words`] wrote.
    pub(crate) fn from_words((value, compensation, count): (f64, f64, u64)) -> Self {
        let incremental = count >> 63 == 1;
        Self {
            sum: if incremental { 0. } else { value },
            mean: if incremental { value } else { 0. },
            compensation,
            incremental,
            count: count & !(1 << 63),
        }
    }

    pub(crate) fn value(&self) -> f64 {
        if self.count == 0 {
            return f64::NAN;
        }
        if self.incremental {
            self.mean + self.compensation
        } else {
            let count = self.count as f64;
            self.sum / count + self.compensation / count
        }
    }
}

/// A compensated Float64 sum's value: the sum plus its compensation, or
/// the sum alone once infinite.
pub(crate) fn compensated_sum_value(sum: f64, compensation: f64) -> f64 {
    if sum.is_infinite() {
        sum
    } else {
        sum + compensation
    }
}

/// Welford's running count, mean and sum of squared deviations from the
/// mean (its M2), as Prometheus `stddev`/`stdvar` and DataFusion's variance
/// update them: the same operations, so the same rounding. The values 1, 2
/// and 4 give count 3, mean 7/3 and a sum of squared deviations of 14/3.
/// Deviations are taken from the running mean, so they stay of the
/// variance's size however large the mean: summing squares instead
/// (`Σx² − (Σx)²/n`) cancels catastrophically.
#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Moments {
    pub(crate) count: u64,
    pub(crate) mean: f64,
    pub(crate) sum_squared_deviations: f64,
}

impl Moments {
    pub(crate) fn add(&mut self, value: f64) {
        self.count += 1;
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        self.sum_squared_deviations += delta * (value - self.mean);
    }

    /// The moments of both inputs' values, by Chan et al.'s pairwise
    /// update: with `d` the difference of the means and `n = a + b` values,
    /// the mean moves by `d · b / n` and the sum of squared deviations is
    /// both sums plus `d² · a · b / n`. Exact in real arithmetic, so
    /// states merge in any order, to rounding; an empty input leaves the
    /// other unchanged, and a NaN stays. `None` when the count overflows.
    pub(crate) fn merge(&self, other: &Self) -> Option<Self> {
        if other.count == 0 {
            return Some(*self);
        }
        if self.count == 0 {
            return Some(*other);
        }
        let count = self.count.checked_add(other.count)?;
        let (a, b, n) = (self.count as f64, other.count as f64, count as f64);
        let delta = other.mean - self.mean;
        Some(Self {
            count,
            mean: self.mean + delta * (b / n),
            sum_squared_deviations: self.sum_squared_deviations
                + other.sum_squared_deviations
                // Not `delta * delta`, which overflows before this does.
                + delta * (a * b / n) * delta,
        })
    }

    /// The variance over n (`population`) or n - 1; `None` with no value,
    /// or one value of a sample. 1, 2 and 4: 14/9, or 7/3 for a sample.
    pub(crate) fn variance(&self, population: bool) -> Option<f64> {
        let divisor = if population {
            self.count
        } else {
            self.count.saturating_sub(1)
        };
        (divisor > 0).then_some(self.sum_squared_deviations / divisor as f64)
    }
}

#[cfg(test)]
mod tests {
    // Quantile follows Prometheus: interpolate ranks, NaN when empty, ±Inf outside [0, 1].
    #[test]
    fn quantile_matches_prometheus_edge_cases() {
        assert!(super::quantile(0.5, vec![]).is_nan());
        assert_eq!(super::quantile(0.5, vec![3.]), 3.);
        assert_eq!(super::quantile(0.75, vec![4., 1., 2., 3.]), 3.25);
        assert_eq!(super::quantile(-0.1, vec![1.]), f64::NEG_INFINITY);
        assert_eq!(super::quantile(1.1, vec![1.]), f64::INFINITY);
        assert_eq!(super::quantile(1., vec![2., f64::NAN, 1.]), 2.);
        assert!(super::quantile(f64::NAN, vec![1., 2.]).is_nan());
        // A rank on a value next to an infinity reads that value, not
        // Inf * 0 = NaN; a single +Inf is +Inf at any q.
        assert_eq!(super::quantile(0.5, vec![1., 2., f64::INFINITY]), 2.);
        assert_eq!(super::quantile(0.9, vec![f64::INFINITY]), f64::INFINITY);
    }
}
