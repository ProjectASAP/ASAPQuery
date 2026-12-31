//! HLL's measured accuracy table (`measured/hll_distinct.json`): the
//! per-value relative error of the executor's HLL state at each precision
//! 12..=18, the worst over distinct counts 1..=1,000,000. HLL's theoretical guarantee states no failure
//! probability without a small distinct bound, so the table is what lets
//! Pass 2 keep an HLL under an accuracy target.

use asap_accuracy::{
    theoretical_guarantee, AccuracyEvidence, MeasuredSketchAccuracy, NoMeasuredGuarantees,
};
use asap_types::accuracy::{AccuracyGuarantee, AccuracyMetric};
use asap_types::ir::schema::FieldDataType;
use asap_types::plan::ValueSign;
use asap_types::summary_type::{SketchAlgorithm, SketchParams, SketchStatistic};

const TABLE: &str = include_str!("../measured/hll_distinct.json");

fn table() -> MeasuredSketchAccuracy {
    MeasuredSketchAccuracy::from_json(TABLE).expect("the committed table loads")
}

fn hll() -> FieldDataType {
    FieldDataType::Sketch(SketchAlgorithm::HLL)
}

fn measured(
    evidence: &dyn AccuracyEvidence,
    precision: u8,
    failure_probability: f64,
) -> Option<AccuracyGuarantee> {
    evidence.measured_guarantee(
        &hll(),
        &SketchParams::Hll { precision },
        &SketchStatistic::Cardinality,
        failure_probability,
        Some(100_000),
    )
}

fn error_and_delta(guarantee: &AccuracyGuarantee) -> (f64, f64) {
    (
        guarantee.spec.error.evaluate().unwrap(),
        guarantee.spec.failure_probability.evaluate().unwrap(),
    )
}

/// The committed table parses and validates, and holds one entry per
/// precision 12..=18, read for the distinct count in relative error, each
/// recording δ 0.05 from at least 3 / 0.05 = 60 trials.
#[test]
fn table_loads() {
    let table = table();
    let precisions: Vec<u8> = table
        .entries
        .iter()
        .map(|entry| {
            assert_eq!(entry.statistic, SketchStatistic::Cardinality);
            assert_eq!(entry.accuracy_metric, AccuracyMetric::Relative);
            assert!(entry.trials >= 60, "{entry:?}");
            assert!(
                entry
                    .error_at
                    .iter()
                    .any(|point| point.failure_probability == 0.05),
                "{entry:?}"
            );
            match entry.sketch {
                SketchParams::Hll { precision } => precision,
                ref other => panic!("{other:?}"),
            }
        })
        .collect();
    assert_eq!(precisions, [12, 13, 14, 15, 16, 17, 18]);
}

/// Precision 14 meets relative error 0.05 at failure probability 0.05 per
/// value: its measured guarantee at δ 0.05 is in relative error, at most
/// 0.05, at a recorded failure probability at most 0.05.
#[test]
fn p14_meets_relative_five_percent_at_delta_five_percent_per_value() {
    let guarantee = measured(&table(), 14, 0.05).expect("p 14 is measured at δ 0.05");
    assert_eq!(guarantee.spec.accuracy_metric, AccuracyMetric::Relative);
    let (error, delta) = error_and_delta(&guarantee);
    assert!(error <= 0.05, "{error}");
    assert!(delta <= 0.05, "{delta}");
}

/// The measured error does not grow with the precision, at every recorded
/// failure probability: the least listed precision meeting a target is a
/// threshold, as Pass 2 assumes when it keeps the least one.
#[test]
fn measured_error_does_not_grow_with_precision() {
    let table = table();
    for delta in [0.005, 0.01, 0.02, 0.05, 0.1] {
        let errors: Vec<f64> = (12..=18)
            .filter_map(|precision| measured(&table, precision, delta))
            .map(|guarantee| error_and_delta(&guarantee).0)
            .collect();
        assert_eq!(errors.len(), 7, "δ {delta}");
        assert!(
            errors.windows(2).all(|pair| pair[1] <= pair[0] * 1.05),
            "δ {delta}: {errors:?}"
        );
    }
}

/// Without a table HLL has no guarantee at δ 0.05 and no distinct bound
/// (the relative standard error states no failure probability), so Pass 2
/// prunes it under a target; with the table, the same request is answered.
#[test]
fn hll_has_no_guarantee_without_a_table() {
    for precision in 12..=18 {
        assert_eq!(measured(&NoMeasuredGuarantees, precision, 0.05), None);
        assert_eq!(
            theoretical_guarantee(
                &hll(),
                &SketchParams::Hll { precision },
                &SketchStatistic::Cardinality,
                0.05,
                Some(ValueSign::NonNegative),
                None,
            ),
            None,
            "p {precision}"
        );
        assert!(
            measured(&table(), precision, 0.05).is_some(),
            "p {precision}"
        );
    }
}

/// A request below the smallest recorded failure probability (the table
/// records nothing under 3 / trials) gets no measured guarantee: the
/// measurement is never extrapolated to the δ a whole-result target splits
/// over many groups (0.05 / 10,000 hosts).
#[test]
fn no_measured_guarantee_below_the_recorded_failure_probabilities() {
    assert_eq!(measured(&table(), 18, 5e-6), None);
}

/// UnivMon's committed table (`measured/univmon.json`) loads, and the
/// shape (13,500 heap, 5 x 14,349, 19 layers) reads the entropy within 0.1
/// bits at δ 0.05 per value, while the entropy has no theoretical
/// guarantee at all.
#[test]
fn univmon_table_loads_and_gives_entropy_a_guarantee() {
    let table = MeasuredSketchAccuracy::from_json(include_str!("../measured/univmon.json"))
        .expect("the committed UnivMon table loads");
    let univmon = FieldDataType::Sketch(SketchAlgorithm::UnivMon);
    let shape = SketchParams::UnivMon {
        heap_size: 13_500,
        sketch_rows: 5,
        sketch_cols: 14_349,
        layers: 19,
    };
    let entropy = SketchStatistic::FrequencyEntropy;
    assert_eq!(
        theoretical_guarantee(&univmon, &shape, &entropy, 0.05, None, None),
        None
    );
    let guarantee = table
        .measured_guarantee(&univmon, &shape, &entropy, 0.05, Some(100_000))
        .expect("measured at δ 0.05");
    assert_eq!(guarantee.spec.accuracy_metric, AccuracyMetric::ABSOLUTE);
    let (error, delta) = error_and_delta(&guarantee);
    assert!(error <= 0.1 && delta <= 0.05, "{error} at {delta}");
}

/// The table covers the switch from linear counting to the harmonic mean
/// (near 2.4 · 2^p), where the error spikes: p12's worst at δ 0.05 is above
/// 0.05 there (0.0507 at n = 9,789), so p13 is the least precision meeting
/// relative 0.05 at δ 0.05 per value. A table measured only on a
/// 10-per-decade count grid missed the spike (0.0477) and passed p12.
#[test]
fn the_switch_band_makes_p13_the_least_precision_for_five_percent() {
    let table = table();
    let meets = |precision| {
        measured(&table, precision, 0.05)
            .is_some_and(|guarantee| error_and_delta(&guarantee).0 <= 0.05)
    };
    assert!(!meets(12));
    assert!((13..=18).all(meets));
}
