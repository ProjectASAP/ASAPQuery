//! Evaluations over merged exact summary states.
use crate::summaries::summary_kernels::exact::ExactAccumulator;
use crate::values::AggregateCore;
use planner_types::summary_type::{CounterReadout, ExactKind, VarianceReadout};
use std::sync::Arc;

fn merge_exact_states(
    states: impl IntoIterator<Item = Arc<dyn AggregateCore>>,
) -> Result<ExactAccumulator, String> {
    let mut states = states.into_iter();
    let exact = |state: &Arc<dyn AggregateCore>| {
        state
            .as_any()
            .downcast_ref::<ExactAccumulator>()
            .cloned()
            .ok_or_else(|| "evaluation requires Planner exact state".to_string())
    };
    let mut merged = exact(&states.next().ok_or("empty exact state input")?)?;
    for state in states {
        merged
            .merge_from(&exact(&state)?)
            .map_err(|error| error.to_string())?;
    }
    Ok(merged)
}

/// PromQL counter evaluations omit a series with fewer than two samples. Other
/// state/type/range failures remain errors rather than empty results.
pub fn insufficient_counter_raw_data_samples(
    state: &dyn AggregateCore,
    statistic: ExactKind,
) -> bool {
    statistic.tracks_counter_increase()
        && state
            .as_any()
            .downcast_ref::<ExactAccumulator>()
            .is_some_and(|state| state.insufficient_counter_raw_data_samples(statistic, None))
}

/// Merge already selected exact tumbling windows and read one population, a
/// counter as `counter_readout`, a sum of squared deviations as
/// `variance_readout`. `None` means the population is absent from the
/// result: a counter with too few samples, an empty MIN/MAX, or a variance
/// with too few values (SQL's NULL).
pub fn exact_evaluation(
    states: impl IntoIterator<Item = Arc<dyn AggregateCore>>,
    statistic: ExactKind,
    counter_readout: Option<CounterReadout>,
    variance_readout: Option<VarianceReadout>,
    range_ms: Option<(i64, i64)>,
    key: Option<&[String]>,
) -> Result<Option<f64>, String> {
    let merged = merge_exact_states(states)?;
    if merged.insufficient_counter_raw_data_samples(statistic, key) {
        return Ok(None);
    }
    merged
        .evaluation(statistic, counter_readout, variance_readout, range_ms, key)
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod counter_tests {
    use super::*;
    use planner_types::ir::schema::FieldDataType as SummaryFamilyType;
    use planner_types::summary_type::ExactParams;

    fn counter(kind: ExactKind, params: ExactParams, keyed: bool) -> ExactAccumulator {
        ExactAccumulator::new(SummaryFamilyType::ExactAggregate(kind, params), keyed).unwrap()
    }

    // A counter population with a single sample is absent, keyed or not.
    #[test]
    fn planner_counter_population_omits_insufficient_samples() {
        for (kind, params) in [
            (ExactKind::Counter, ExactParams::Counter),
            (ExactKind::IRate, ExactParams::IRate),
        ] {
            for keyed in [false, true] {
                let mut state = counter(kind, params.clone(), keyed);
                let key = keyed.then(|| vec!["checkout".to_string()]);
                state.update(key.as_deref(), 10., 10_000);
                assert_eq!(
                    exact_evaluation(
                        [Arc::new(state) as Arc<dyn AggregateCore>],
                        kind,
                        (kind == ExactKind::Counter).then_some(CounterReadout::Rate),
                        None,
                        None,
                        key.as_deref()
                    )
                    .unwrap(),
                    None
                );
            }
        }
    }

    // Two ordered samples read a rate; an inverted range and empty input fail.
    #[test]
    fn sparse_counter_is_absent_but_invalid_ranges_still_fail() {
        let mut state = counter(ExactKind::Counter, ExactParams::Counter, false);
        state.update(None, 10., 10_000);
        let rate = ExactKind::Counter;
        let read = Some(CounterReadout::Rate);
        let one = [Arc::new(state.clone()) as Arc<dyn AggregateCore>];
        assert_eq!(
            exact_evaluation(one, rate, read, None, Some((0, 60_000)), None).unwrap(),
            None
        );
        state.update(None, 20., 20_000);
        let two = || [Arc::new(state.clone()) as Arc<dyn AggregateCore>];
        assert!(
            exact_evaluation(two(), rate, read, None, Some((0, 60_000)), None)
                .unwrap()
                .is_some()
        );
        assert!(exact_evaluation(two(), rate, read, None, Some((60_000, 0)), None).is_err());
        assert!(exact_evaluation([], rate, read, None, Some((0, 60_000)), None).is_err());
    }

    // An irate state reads PromQL `irate` from its last two samples: a
    // repeated time is ignored, a reset makes the newer value the increase,
    // and two states do not merge (the family has no sound merge).
    #[test]
    fn irate_reads_the_last_two_samples() {
        let irate = |samples: &[(i64, f64)]| {
            let mut state = counter(ExactKind::IRate, ExactParams::IRate, false);
            for &(time, value) in samples {
                state.update(None, value, time);
            }
            exact_evaluation(
                [Arc::new(state) as Arc<dyn AggregateCore>],
                ExactKind::IRate,
                None,
                None,
                None,
                None,
            )
        };
        // (8 - 5) over the last 10 s.
        assert_eq!(irate(&[(0, 1.), (10_000, 5.), (20_000, 8.)]), Ok(Some(0.3)));
        assert_eq!(
            irate(&[(10_000, 5.), (20_000, 8.), (20_000, 100.)]),
            Ok(Some(0.3))
        );
        assert_eq!(irate(&[(10_000, 8.), (20_000, 3.)]), Ok(Some(0.3)));
        let state = || {
            let mut state = counter(ExactKind::IRate, ExactParams::IRate, false);
            state.update(None, 1., 0);
            Arc::new(state) as Arc<dyn AggregateCore>
        };
        assert!(
            exact_evaluation([state(), state()], ExactKind::IRate, None, None, None, None).is_err()
        );
    }
}
