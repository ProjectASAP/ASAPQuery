use super::*;

/// Each predefined list holds one parameter type, without repeats, and
/// is empty exactly for the algorithms without an error model. Count-Min
/// lists each width with depths 5, 7, 10 and 12, Count Sketch with 47,
/// 81, 117 and 155, and a
/// heap variant each of those with every heap size; UnivMon's list has 180
/// entries.
#[test]
fn parameter_list_holds_its_algorithm_without_repeats() {
    let listed = [
        SketchAlgorithm::KLL,
        SketchAlgorithm::DDSketch,
        SketchAlgorithm::HLL,
        SketchAlgorithm::KMV,
        SketchAlgorithm::CountMinSketch,
        SketchAlgorithm::CountSketch,
        SketchAlgorithm::CountMinSketchWithHeap,
        SketchAlgorithm::CountSketchWithHeap,
        SketchAlgorithm::UnivMon,
    ];
    for algorithm in listed.iter().copied().chain([
        SketchAlgorithm::HydraCountMinSketch,
        SketchAlgorithm::HydraCountSketch,
        SketchAlgorithm::HydraKLL,
        SketchAlgorithm::HLLHip,
    ]) {
        let list = parameter_list(algorithm);
        assert_eq!(
            list.is_empty(),
            !listed.contains(&algorithm),
            "{algorithm:?}"
        );
        for (i, parameters) in list.iter().enumerate() {
            assert_eq!(
                std::mem::discriminant(parameters),
                std::mem::discriminant(&list[0])
            );
            assert!(!list[..i].contains(parameters), "{parameters:?} repeats");
        }
    }
    let depths = |algorithm| -> Vec<u32> {
        parameter_list(algorithm)
            .iter()
            .take(4)
            .map(|parameters| match parameters {
                SketchParams::Cms { depth, .. }
                | SketchParams::CountSketch { depth, .. }
                | SketchParams::CmsWithHeap { depth, .. }
                | SketchParams::CountSketchWithHeap { depth, .. } => *depth,
                other => panic!("{other:?}"),
            })
            .collect()
    };
    assert_eq!(depths(SketchAlgorithm::CountMinSketch), [5, 7, 10, 12]);
    assert_eq!(depths(SketchAlgorithm::CountSketch), [47, 81, 117, 155]);
    assert_eq!(
        depths(SketchAlgorithm::CountMinSketchWithHeap),
        [5, 5, 5, 5]
    );
    assert_eq!(parameter_list(SketchAlgorithm::CountMinSketch).len(), 28);
    assert_eq!(
        parameter_list(SketchAlgorithm::CountMinSketchWithHeap).len(),
        280
    );
    assert_eq!(parameter_list(SketchAlgorithm::UnivMon).len(), 180);
}

/// UnivMon lists every L2 shape (alone and with each distinct-count heap)
/// at 5, 9, 13, 17 and 21 rows, so its L2 reaches δ 8.6e-3 down to 1.4e-6:
/// rows are no longer capped by one 128-bit key hash.
#[test]
fn univmon_lists_each_l2_shape_at_every_row_count() {
    let rows_of = |want_layers: u8, want_cols: u32| -> Vec<u32> {
        parameter_list(SketchAlgorithm::UnivMon)
            .iter()
            .filter_map(|parameters| match *parameters {
                SketchParams::UnivMon {
                    sketch_rows,
                    sketch_cols,
                    layers,
                    heap_size,
                } if layers == want_layers
                    && sketch_cols == want_cols
                    && (layers == 1 || heap_size == 13_500) =>
                {
                    Some(sketch_rows)
                }
                _ => None,
            })
            .collect()
    };
    for cols in [624, 2_367, 5_630_630] {
        assert_eq!(rows_of(1, cols), [5, 9, 13, 17, 21], "{cols}");
        assert_eq!(rows_of(19, cols), [5, 9, 13, 17, 21], "{cols}");
    }
}

/// HLL lists every precision 12..=18, so Pass 2 keeps the least one
/// meeting the reader's target (no gap between listed precisions).
#[test]
fn hll_list_is_every_precision_12_to_18() {
    let precisions: Vec<u8> = parameter_list(SketchAlgorithm::HLL)
        .iter()
        .map(|parameters| match parameters {
            SketchParams::Hll { precision } => *precision,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(precisions, [12, 13, 14, 15, 16, 17, 18]);
}
