use super::*;

#[test]
fn heap_evaluation_retains_frequency_metric() {
    let cms_heap = SketchParams::CmsWithHeap {
        width: 272,
        depth: 5,
        heap_size: 10,
    };
    let topk_frequency = guarantee_of_parameters(&cms_heap, StatisticKind::TopK, 1.0, None, None)
        .expect("heap sketch still provides per-key frequency intervals");
    assert_eq!(
        topk_frequency.spec.accuracy_metric,
        AccuracyMetric::ABSOLUTE_STREAM_L1
    );
}
