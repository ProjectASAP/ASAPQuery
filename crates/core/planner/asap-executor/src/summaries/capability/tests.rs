use super::*;
use crate::summaries::summary_kernels::weighted_frequency::WeightedFrequency;

// θ is checked with the kernel, not with the family: a Count Sketch with
// heap of even depth is refused (its estimate is a median of rows),
// while its family stays native.
#[test]
fn weighted_frequency_parameters_are_checked_with_the_kernel() {
    let family = SummaryFamilyType::Sketch(SketchAlgorithm::CountSketchWithHeap);
    let mut update = SummaryUpdate::column(planner_types::ir::scalar::ColumnRef::SampleValue);
    update.item = Some(planner_types::summary_type::SummaryInputExpr::Column(
        planner_types::ir::scalar::ColumnRef::Named("host".into()),
    ));
    let theta = |depth, heap_size| SketchParams::CountSketchWithHeap {
        width: 32,
        depth,
        heap_size,
    };
    assert!(validate_native_family(&family).is_ok());
    assert!(validate_summary_kernel(&family, Some(&theta(5, 8)), &update).is_ok());
    assert!(validate_summary_kernel(&family, Some(&theta(4, 8)), &update).is_err());
    assert!(validate_summary_kernel(&family, Some(&theta(5, 0)), &update).is_err());
    assert!(validate_summary_kernel(&family, None, &update).is_err());
}

// A state cannot acquire a different family merely by relabeling its
// batch; states of different shapes (θ) do not merge.
#[test]
fn weighted_state_family_must_match_and_shapes_must_merge() {
    let cms = SummaryFamilyType::Sketch(SketchAlgorithm::CountMinSketchWithHeap);
    let cs = SummaryFamilyType::Sketch(SketchAlgorithm::CountSketchWithHeap);
    let state = WeightedFrequency::new(FrequencyAlgorithm::CountSketch, 32, 5, 8).unwrap();
    assert!(validate_state(&cs, &state).is_ok());
    assert!(validate_state(&cms, &state).is_err());
    // A Count Sketch without a heap is not a heap family's state.
    let no_heap = WeightedFrequency::new(FrequencyAlgorithm::CountSketch, 32, 5, 0).unwrap();
    assert!(validate_state(&cs, &no_heap).is_err());
    let wrong_shape = WeightedFrequency::new(FrequencyAlgorithm::CountSketch, 64, 5, 8).unwrap();
    assert!(validate_state(&cs, &wrong_shape).is_ok());
    assert!(state.merge(&wrong_shape).is_err());
}
