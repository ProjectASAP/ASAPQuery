//! The sign of each metric's values that the data workload declares, checked
//! at ingest. The Planner's accuracy guarantees rest on it (a DDSketch's
//! relative error on a quantile, a relative error on a sum), and the
//! deployment must ensure it; a sample of the other sign is refused, so it
//! cannot void the guarantee of every answer that reads its metric.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};

use asap_executor::planner::plan::installable_plan::InstallablePlan;
use asap_executor::planner::stages::ValueSign;
use asap_executor::planner::workload::bounds::declared_sign;
use asap_executor::planner::workload::{DataWorkload, PlanningWorkload, PrometheusMetricType};
use asap_storage_engine::RawSample;

/// The data workload of `workload`, the workload `plan` was planned from:
/// `Err` when the plan's queries are not the workload's (the plan keeps
/// them in workload order), as its declared signs would be of another
/// plan. A workload without a data workload declares no sign (warned).
pub fn data_workload_of_plan(
    plan: &InstallablePlan,
    workload: PlanningWorkload,
) -> anyhow::Result<DataWorkload> {
    let workload_queries: Vec<String> = workload
        .query_workload
        .entries()
        .map(|entry| entry.query.0)
        .collect();
    if workload_queries != plan.query_texts {
        anyhow::bail!(
            "the workload is not the one the plan was planned from: its queries {:?} are not \
             the plan's {:?}",
            workload_queries,
            plan.query_texts
        );
    }
    Ok(workload.data_workload.unwrap_or_else(|| {
        tracing::warn!("the workload has no data_workload: no sign is checked at ingest");
        DataWorkload::default()
    }))
}

/// What a sample of the other sign than its metric's does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OtherSign {
    /// The sign is the source's own: declared in `column_signs` (its own
    /// or its histogram or summary family's), or the source is a counter.
    Refused,
    /// The sign is the Planner's default for a family's series (a
    /// histogram or summary's `_sum` or `_count` as a counter), which the
    /// data may break (a `_sum` of negative observations): the sample is
    /// counted and ingested.
    Counted,
}

/// The metrics a plan reads whose values have one sign, as the Planner reads
/// it ([`declared_sign`] of a `Scan` source's `value`), and what a sample of
/// the other sign does ([`OtherSign`]). A counter reset drops to a smaller
/// value, not below zero, so raw counter samples keep the sign. A SQL table
/// is its metric's samples, its `value` column the samples' values. Signs
/// are of the sign bit, as the Planner's `ValueSign`: a zero of the other
/// sign is stored as the zero of the declared one.
#[derive(Debug, Default)]
pub(crate) struct DeclaredSigns {
    non_negative: HashMap<String, OtherSign>,
    non_positive: HashMap<String, OtherSign>,
    /// Whether a counted (not refused) sample was logged.
    counted_logged: AtomicBool,
}

impl DeclaredSigns {
    pub(crate) fn new(plan: &InstallablePlan, data: &DataWorkload) -> Self {
        let mut signs = Self::default();
        for metric in asap_storage_engine::scanned_metrics(&plan.dag.nodes) {
            let Some((facts, _)) = data.series_facts(&metric) else {
                tracing::warn!(%metric, "the plan reads a metric the data workload has no facts for: its sign is not checked");
                continue;
            };
            let own_counter = data.sources.get(&metric).and_then(|own| own.metric_type)
                == Some(PrometheusMetricType::Counter);
            let other_sign = match facts.column_signs.contains_key("value") || own_counter {
                true => OtherSign::Refused,
                false => OtherSign::Counted,
            };
            match declared_sign(data, &metric, "value") {
                ValueSign::NonNegative => signs.non_negative.insert(metric, other_sign),
                ValueSign::NonPositive => signs.non_positive.insert(metric, other_sign),
                ValueSign::Unknown => None,
            };
        }
        tracing::info!(
            non_negative = signs.non_negative.len(),
            non_positive = signs.non_positive.len(),
            "metrics whose sign is checked at ingest"
        );
        signs
    }

    /// Checks `samples` against their metrics' signs: removes each refused
    /// sample, counts each counted one, and stores a zero of the other sign
    /// as the declared sign's zero; the others are kept, in order. A metric
    /// is looked up only for a value of the rarer sign bit, so a sample of
    /// the declared sign costs a comparison or two, and none is checked
    /// when no metric has a sign. NaN (a staleness marker) has no sign.
    pub(crate) fn check(&self, samples: &mut Vec<RawSample>) -> SignCheck {
        let mut check = SignCheck::default();
        if self.non_negative.is_empty() && self.non_positive.is_empty() {
            return check;
        }
        let mut refused: Option<SignViolations> = None;
        samples.retain_mut(|sample| {
            let negative = sample.value.is_sign_negative();
            let (signs, declared) = match negative {
                true => (&self.non_negative, ValueSign::NonNegative),
                false => (&self.non_positive, ValueSign::NonPositive),
            };
            if sample.value.is_nan() || signs.is_empty() {
                return true;
            }
            let Some(&other_sign) = signs.get(&*sample.labels.metric) else {
                return true;
            };
            if sample.value == 0.0 {
                sample.value = if negative { 0.0 } else { -0.0 };
                return true;
            }
            let violations = match other_sign {
                OtherSign::Refused => &mut refused,
                OtherSign::Counted => &mut check.counted,
            };
            violations
                .get_or_insert_with(|| SignViolations {
                    sample_count: 0,
                    first: describe(sample, declared),
                })
                .sample_count += 1;
            other_sign == OtherSign::Counted
        });
        check.refused = refused;
        check
    }

    /// Whether `check`'s counted samples are the first to be logged.
    pub(crate) fn first_counted(&self, check: &SignCheck) -> bool {
        check.counted.is_some() && !self.counted_logged.swap(true, Ordering::Relaxed)
    }
}

fn describe(sample: &RawSample, declared: ValueSign) -> String {
    let declared = match declared {
        ValueSign::NonNegative => "non_negative",
        _ => "non_positive",
    };
    format!(
        "{} = {} at {} ms, declared {declared}",
        sample.labels.identity, sample.value, sample.timestamp_ms
    )
}

/// What [`DeclaredSigns::check`] found in a batch of samples.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct SignCheck {
    /// The samples removed for breaking their metric's own sign.
    pub refused: Option<SignViolations>,
    /// The samples kept though they break a default sign.
    pub counted: Option<SignViolations>,
}

/// Samples of the other sign than their metric's: how many, and the first.
#[derive(Debug, Clone, PartialEq)]
pub struct SignViolations {
    pub sample_count: u64,
    pub first: String,
}

impl fmt::Display for SignViolations {
    /// The reply to a sender whose samples were refused.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} samples were not ingested: their values break the sign the data \
             workload declares for their metric, which the plan's accuracy \
             guarantees rely on (first: {}); the other samples were ingested",
            self.sample_count, self.first
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(metric: &str, value: f64) -> RawSample {
        RawSample {
            labels: asap_storage_engine::intern_pairs(&[("__name__", metric)]),
            timestamp_ms: 1_000,
            value,
            fields: None,
        }
    }

    /// A value of the other sign than its metric's is removed when the sign
    /// is the metric's own and kept and counted when it is a default; a
    /// zero of the other sign becomes the declared sign's zero; NaN and a
    /// metric with no sign are not checked.
    #[test]
    fn removes_own_sign_violations_and_counts_default_ones() {
        let signs = DeclaredSigns {
            non_negative: HashMap::from([
                ("up".to_string(), OtherSign::Refused),
                ("h_sum".to_string(), OtherSign::Counted),
            ]),
            non_positive: HashMap::from([("down".to_string(), OtherSign::Refused)]),
            ..DeclaredSigns::default()
        };
        let mut samples = vec![
            sample("up", 1.0),
            sample("up", -0.0),
            sample("up", f64::NAN),
            sample("up", -2.0),
            sample("h_sum", -3.0),
            sample("down", 0.0),
            sample("down", 3.0),
            sample("other", -4.0),
        ];
        let check = signs.check(&mut samples);
        let refused = check.refused.as_ref().unwrap();
        assert_eq!(refused.sample_count, 2);
        assert!(
            refused
                .first
                .ends_with("= -2 at 1000 ms, declared non_negative"),
            "{}",
            refused.first
        );
        assert_eq!(check.counted.as_ref().unwrap().sample_count, 1);
        let kept: Vec<(&str, f64)> = samples
            .iter()
            .map(|s| (&*s.labels.metric, s.value))
            .collect();
        assert_eq!(kept.len(), 6);
        assert!(kept[1].1.is_sign_positive() && kept[1].1 == 0.0);
        assert_eq!(kept[3], ("h_sum", -3.0));
        assert!(kept[4].1.is_sign_negative() && kept[4].1 == 0.0);
        assert_eq!(kept[5], ("other", -4.0));
        assert!(signs.first_counted(&check));
        assert!(!signs.first_counted(&check));
    }
}
