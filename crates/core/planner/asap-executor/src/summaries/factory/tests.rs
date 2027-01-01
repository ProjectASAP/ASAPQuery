use super::*;

// A sketch kernel needs θ of its own algorithm; an exact one takes none.
#[test]
fn sketch_kernels_need_their_own_parameters() {
    use planner_types::summary_type::{ExactKind, ExactParams, SummaryUpdate};
    let update = SummaryUpdate::column(planner_types::ir::scalar::ColumnRef::SampleValue);
    let kll = SummaryFamilyType::Sketch(SketchAlgorithm::KLL);
    let k200 = SketchParams::Kll { k: 200 };
    assert!(create_planner_accumulator(&kll, Some(&k200), &update).is_ok());
    assert!(create_planner_accumulator(&kll, None, &update).is_err());
    let dd = SketchParams::DDSketch { alpha: 0.01 };
    assert!(create_planner_accumulator(&kll, Some(&dd), &update).is_err());
    let sum = SummaryFamilyType::ExactAggregate(ExactKind::Sum, ExactParams::Sum);
    assert!(create_planner_accumulator(&sum, None, &update).is_ok());
    assert!(create_planner_accumulator(&sum, Some(&k200), &update).is_err());
}

// HydraCms builds one shared grid shaped by its Hydra θ, never a
// per-group updater.
#[test]
fn hydra_cms_builds_one_shared_grid() {
    use planner_types::summary_type::{HydraParams, SummaryInputExpr, SummaryUpdate};
    let family = SummaryFamilyType::Sketch(SketchAlgorithm::HydraCountMinSketch);
    let hydra = SketchParams::Hydra(HydraParams::HydraCms {
        width: 128,
        depth: 3,
        shared_rows: 5,
        shared_columns: 32,
    });
    assert_eq!(
        create_hydra_cms(&family, Some(&hydra)).unwrap().shape(),
        (5, 32, 128, 3)
    );
    // θ of the per-group Count-Min, not the Hydra grid's.
    let cms = SketchParams::Cms {
        width: 128,
        depth: 3,
    };
    assert!(create_hydra_cms(&family, Some(&cms)).is_err());
    assert!(create_hydra_cms(&family, None).is_err());
    let update = SummaryUpdate {
        item: Some(SummaryInputExpr::Column(
            planner_types::ir::scalar::ColumnRef::Named("host".into()),
        )),
        weight: SummaryInputExpr::Constant(1.0),
    };
    assert!(
        crate::summaries::capability::validate_summary_kernel(&family, Some(&hydra), &update)
            .is_ok()
    );
    assert!(create_planner_accumulator(&family, Some(&hydra), &update).is_err());
}

/// A DDSketch updater reports sketchlib's count of the bins its stores
/// allocate: none before a sample, one 128-bin chunk of the positive
/// store after a few positive samples.
#[test]
fn ddsketch_memory_is_its_allocated_bins() {
    let mut updater = DDSketchAccumulatorUpdater::new(0.05);
    let empty = std::mem::size_of::<DDSketchAccumulator>();
    assert_eq!(updater.memory_usage_bytes(), empty);
    for value in [1.0, 1.5, 2.0, 4.0] {
        updater.update_single(value, 0).unwrap();
    }
    assert_eq!(updater.memory_usage_bytes(), empty + 128 * 8);
    assert_eq!(
        updater.memory_usage_bytes(),
        updater.acc.inner.memory_bytes()
    );
}

/// A numeric sketch takes an Int64 as its exact Float64, and refuses
/// one beyond 2^53, which no Float64 holds exactly.
#[test]
fn a_numeric_sketch_takes_exact_int64_values() {
    use crate::values::Value;
    let mut updater = KllAccumulatorUpdater::new(200);
    for value in 1..=5i64 {
        updater.update_value(&Value::Int64(value), 0).unwrap();
    }
    assert!(updater
        .update_value(&Value::Int64((1 << 53) + 1), 0)
        .is_err());
    assert!(updater.update_value(&Value::Utf8("x".into()), 0).is_err());
    let median = updater
        .take_accumulator()
        .estimate(&planner_types::summary_type::SketchStatistic::Quantile { q: 0.5 })
        .unwrap();
    assert_eq!(median, 3.0);
}

// An HLL build takes Int64 ids and Utf8 names as items.
#[test]
fn an_hll_takes_int64_and_utf8_items() {
    use crate::values::Value;
    let mut updater = HllUpdater {
        acc: HllSketchAccumulator::new(12).unwrap(),
    };
    for id in 0..100i64 {
        updater.update_value(&Value::Int64(id % 50), 0).unwrap();
        updater
            .update_value(&Value::Utf8(format!("n{}", id % 10).into()), 0)
            .unwrap();
    }
    let estimate = updater
        .take_accumulator()
        .estimate(&planner_types::summary_type::SketchStatistic::Cardinality)
        .unwrap();
    assert_eq!(estimate, 60.0);
}

/// An exact sum, count, min or max takes a non-finite value with PromQL's
/// semantics, as a division by zero upstream gives (`q / 0` is +Inf,
/// `0 / 0` NaN): a sum that sees +Inf is +Inf, then NaN once it also sees
/// -Inf or NaN; a count counts it; min and max skip NaN unless every
/// value is NaN; a variance is NaN once it sees NaN or an infinity. A counter's rate or increase still needs finite samples.
/// A stale marker is not a value: one that reaches the accumulator (its
/// `TimeRange` did not drop it) is an error, not a NaN summed or counted.
#[test]
fn exact_accumulators_take_non_finite_values_as_promql_does() {
    use crate::values::Value;
    use planner_types::summary_type::{ExactKind, SummaryUpdate, VarianceReadout};
    let update = SummaryUpdate::column(planner_types::ir::scalar::ColumnRef::SampleValue);
    let finalized = |kind: ExactKind, values: &[f64]| -> Result<Option<f64>, String> {
        let family = SummaryFamilyType::exact(kind);
        let mut updater = create_planner_accumulator(&family, None, &update)?;
        for value in values {
            updater.update_value(&Value::Float64(*value), 0)?;
        }
        let state = updater.take_accumulator();
        let exact = state
            .as_any()
            .downcast_ref::<crate::summaries::summary_kernels::exact::ExactAccumulator>()
            .expect("an exact state");
        exact
            .evaluation(
                kind,
                None,
                (kind == ExactKind::SumOfSquaredDeviations)
                    .then_some(VarianceReadout::PopulationVariance),
                None,
                None,
            )
            .map_err(|error| error.to_string())
    };
    let (inf, nan) = (f64::INFINITY, f64::NAN);
    assert_eq!(finalized(ExactKind::Sum, &[1.0, inf]), Ok(Some(inf)));
    for values in [[1.0, nan], [inf, -inf]] {
        assert!(finalized(ExactKind::Sum, &values)
            .unwrap()
            .unwrap()
            .is_nan());
    }
    assert_eq!(finalized(ExactKind::Count, &[1.0, nan, inf]), Ok(Some(3.0)));
    assert_eq!(finalized(ExactKind::Min, &[nan, 2.0, -inf]), Ok(Some(-inf)));
    assert_eq!(finalized(ExactKind::Max, &[2.0, nan]), Ok(Some(2.0)));
    assert!(finalized(ExactKind::Max, &[nan]).unwrap().unwrap().is_nan());
    for bad in [nan, inf] {
        let variance = finalized(ExactKind::SumOfSquaredDeviations, &[1.0, bad]);
        assert!(variance.unwrap().unwrap().is_nan());
    }
    assert!(finalized(ExactKind::Counter, &[1.0, nan]).is_err());
    let stale = f64::from_bits(crate::values::STALE_MARKER);
    for kind in [
        ExactKind::Sum,
        ExactKind::Count,
        ExactKind::Min,
        ExactKind::Max,
        ExactKind::SumOfSquaredDeviations,
    ] {
        assert!(finalized(kind, &[1.0, stale]).is_err(), "{kind:?}");
    }
}

/// A KLL takes a NaN sample and ranks it by the sign the build gives it
/// ([`crate::summaries::summary_kernels::datasketches_kll::ranked_nan`]): over `70, 80,
/// NaN, 100, 110, 120`, PromQL's order (NaN first) answers NaN at rank 0,
/// the median as the order statistic 80 (Prometheus interpolates 90) and
/// 120 at rank 1; SQL's (NaN last) 70, 100 and NaN. The same whether built
/// at once or merged from two windows split at any sample, owned or read
/// from its view bytes, and a NaN reads back as `f64::NAN`. A stale marker
/// is still refused, and DDSketch still refuses NaN.
#[test]
fn a_kll_ranks_a_nan_sample_where_its_language_does() {
    use crate::summaries::summary_kernels::datasketches_kll::ranked_nan;
    use crate::values::Value;
    use asap_sketchlib::KllView;
    use planner_types::summary_type::SketchStatistic;
    let build = |values: &[f64]| {
        let mut updater = KllAccumulatorUpdater::new(200);
        for value in values {
            updater.update_value(&Value::Float64(*value), 0).unwrap();
        }
        updater.take_accumulator()
    };
    let quantile =
        |state: &dyn AggregateCore, q| state.estimate(&SketchStatistic::Quantile { q }).unwrap();
    // `None` for NaN, which no `==` matches.
    let read = |value: f64| (!value.is_nan()).then_some(value);
    for (ranked_last, expected) in [
        (false, [None, Some(80.0), Some(120.0)]),
        (true, [Some(70.0), Some(100.0), None]),
    ] {
        let samples = [70.0, 80.0, ranked_nan(ranked_last), 100.0, 110.0, 120.0];
        for split in 0..=samples.len() {
            let state = build(&samples[..split])
                .merge_with(build(&samples[split..]).as_ref())
                .unwrap();
            let owned = [0.0, 0.5, 1.0].map(|q| quantile(state.as_ref(), q));
            assert_eq!(owned.map(read), expected, "{ranked_last} split {split}");
            assert!(owned.iter().all(|v| v.is_sign_positive() || !v.is_nan()));
            let kll = state
                .as_any()
                .downcast_ref::<crate::summaries::summary_kernels::DatasketchesKLLAccumulator>()
                .unwrap();
            let view_bytes = kll.sketch().to_view_bytes();
            let view = KllView::from_bytes(&view_bytes).unwrap();
            let viewed = [0.0, 0.5, 1.0].map(|q| view.quantile(q));
            assert_eq!(viewed.map(read), expected, "{ranked_last} split {split}");
        }
    }
    let stale = f64::from_bits(crate::values::STALE_MARKER);
    assert!(KllAccumulatorUpdater::new(200)
        .validate_single_input(stale)
        .is_err());
    assert!(DDSketchAccumulatorUpdater::new(0.01)
        .validate_single_input(f64::NAN)
        .is_err());
}
