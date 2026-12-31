use super::*;
use asap_types::summary_type::{ExactKind, SketchAlgorithm};

/// A readout's metric is its algorithm's: KLL quantiles read a rank
/// error, DDSketch quantiles and HLL distinct counts a relative one
/// (HLL's although its failure probability is unknown); an exact state
/// reads exactly.
#[test]
fn a_readouts_metric_is_its_algorithms() {
    let quantile = SketchStatistic::Quantile { q: 0.9 };
    let sketch = |algorithm| FieldDataType::Sketch(algorithm);
    assert_eq!(
        readout_error_metric(&sketch(SketchAlgorithm::KLL), quantile.kind()),
        Some(AccuracyMetric::Rank)
    );
    assert_eq!(
        readout_error_metric(&sketch(SketchAlgorithm::DDSketch), quantile.kind()),
        Some(AccuracyMetric::Relative)
    );
    assert_eq!(
        readout_error_metric(
            &sketch(SketchAlgorithm::HLL),
            SketchStatistic::Cardinality.kind()
        ),
        Some(AccuracyMetric::Relative)
    );
    assert_eq!(
        readout_error_metric(&FieldDataType::exact(ExactKind::Sum), quantile.kind()),
        None
    );
}

/// UnivMon's distinct count and entropy have no theoretical guarantee but
/// read in their statistic's metric (relative, absolute bits), which a
/// measured entry is matched in.
#[test]
fn univmon_readouts_without_a_guarantee_read_their_statistics_metric() {
    let univmon = FieldDataType::Sketch(SketchAlgorithm::UnivMon);
    assert_eq!(
        readout_error_metric(&univmon, StatisticKind::Distinct),
        Some(AccuracyMetric::Relative)
    );
    assert_eq!(
        readout_error_metric(&univmon, StatisticKind::FrequencyEntropy),
        Some(AccuracyMetric::ABSOLUTE)
    );
}
