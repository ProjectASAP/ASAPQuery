//! Each summary algorithm's predefined parameter list $\boldsymbol\theta$,
//! beside [`SketchParams`].

use super::{SketchAlgorithm, SketchParams};

/// The algorithm's predefined $\boldsymbol\theta$ list: structures only; the
/// error of each, for a statistic at a failure probability, is its guarantee
/// (`asap_accuracy::theoretical_guarantee`).
///
/// The widths, `k`s, precisions, `alpha`s and heap sizes span the errors
/// 0.1 down to 0.001, smallest structure first, without repeats; an
/// `asap_accuracy` test checks every entry has a guarantee at δ = 0.01.
/// Distinct counts (KMV,
/// and UnivMon's distinct-count shapes) stop at ε = 0.01. Where δ is set by
/// a structural parameter, the list covers the δ levels with it: Count-Min
/// lists each width with each depth of [`CMS_DEPTHS`], Count Sketch with
/// each of [`COUNT_SKETCH_DEPTHS`]. A
/// UnivMon's list is its L2-norm shapes, its distinct-count shapes, each L2
/// shape combined with each distinct-count shape, then its shape for every
/// other statistic; its L2 shapes cover the δ levels with their rows
/// ([`UNIVMON_ROWS`]). A heap variant combines each width × depth with each
/// heap size of [`HEAP_SIZES`]: a top-k needs heap_size ≥ k, and the next
/// listed step up is at most 2.5× too large. Empty for an algorithm without
/// an error model (the Hydra algorithms included), so no build of it is a
/// valid candidate.
pub fn parameter_list(algorithm: SketchAlgorithm) -> &'static [SketchParams] {
    match algorithm {
        SketchAlgorithm::KLL => &KLL_PARAMETERS,
        SketchAlgorithm::DDSketch => &DDSKETCH_PARAMETERS,
        SketchAlgorithm::HLL => &HLL_PARAMETERS,
        SketchAlgorithm::KMV => &KMV_PARAMETERS,
        SketchAlgorithm::CountMinSketch => &CMS_PARAMETERS,
        SketchAlgorithm::CountSketch => &COUNT_SKETCH_PARAMETERS,
        SketchAlgorithm::CountMinSketchWithHeap => &CMS_WITH_HEAP_PARAMETERS,
        SketchAlgorithm::CountSketchWithHeap => &COUNT_SKETCH_WITH_HEAP_PARAMETERS,
        SketchAlgorithm::UnivMon => &UNIVMON_PARAMETERS,
        // Listed, not `_`: an algorithm `asap_sketchlib` adds fails to
        // compile here until it gets a list or is listed without one.
        SketchAlgorithm::CountSketchWithL2Norm
        | SketchAlgorithm::CountMinSketchWithSpaceSaving
        | SketchAlgorithm::CountSketchWithSpaceSaving
        | SketchAlgorithm::CountMinSketchFold
        | SketchAlgorithm::CountSketchFold
        | SketchAlgorithm::HLLHip
        | SketchAlgorithm::KLLDynamic
        | SketchAlgorithm::SpaceSaving
        | SketchAlgorithm::ElasticSketch
        | SketchAlgorithm::CocoSketch
        | SketchAlgorithm::Bloom
        | SketchAlgorithm::SetAggregator
        | SketchAlgorithm::UnivMonTwoTier
        | SketchAlgorithm::UnivMonQ
        | SketchAlgorithm::HydraCountMinSketch
        | SketchAlgorithm::HydraCountSketch
        | SketchAlgorithm::HydraKLL
        | SketchAlgorithm::HydraHLL
        | SketchAlgorithm::HydraUnivMon => &[],
    }
}

const KLL_PARAMETERS: [SketchParams; 7] = [
    SketchParams::Kll { k: 26 },
    SketchParams::Kll { k: 52 },
    SketchParams::Kll { k: 132 },
    SketchParams::Kll { k: 269 },
    SketchParams::Kll { k: 547 },
    SketchParams::Kll { k: 1_404 },
    SketchParams::Kll { k: 2_863 },
];

const DDSKETCH_PARAMETERS: [SketchParams; 7] = [
    SketchParams::DDSketch { alpha: 0.1 },
    SketchParams::DDSketch { alpha: 0.05 },
    SketchParams::DDSketch { alpha: 0.02 },
    SketchParams::DDSketch { alpha: 0.01 },
    SketchParams::DDSketch { alpha: 0.005 },
    SketchParams::DDSketch { alpha: 0.002 },
    SketchParams::DDSketch { alpha: 0.001 },
];

/// Every precision 12..=18, so Pass 2 keeps the least one meeting the
/// reader's target with no gap between listed precisions; 18 is the
/// executor's largest.
const HLL_PARAMETERS: [SketchParams; 7] = [
    SketchParams::Hll { precision: 12 },
    SketchParams::Hll { precision: 13 },
    SketchParams::Hll { precision: 14 },
    SketchParams::Hll { precision: 15 },
    SketchParams::Hll { precision: 16 },
    SketchParams::Hll { precision: 17 },
    SketchParams::Hll { precision: 18 },
];

const KMV_PARAMETERS: [SketchParams; 4] = [
    SketchParams::Kmv { k: 1_118 },
    SketchParams::Kmv { k: 4_323 },
    SketchParams::Kmv { k: 26_656 },
    SketchParams::Kmv { k: 106_263 },
];

/// The depths each Count-Min width is listed with: δ = e^−d ≤ 1e-2, 1e-3,
/// 1e-4 and 1e-5.
const CMS_DEPTHS: [u32; 4] = [5, 7, 10, 12];
/// The depths each Count Sketch width is listed with, for the same δ
/// levels: Count Sketch reads the median of its rows, each wrong with
/// probability about 1/3, so δ = P(Binomial(d, 1/3) ≥ (d+1)/2), the
/// smallest odd d at or below each level.
const COUNT_SKETCH_DEPTHS: [u32; 4] = [47, 81, 117, 155];

const CMS_WIDTHS: [u32; 7] = [28, 55, 136, 272, 544, 1_360, 2_719];
const COUNT_SKETCH_WIDTHS: [u32; 7] = [300, 1_200, 7_500, 30_000, 120_000, 750_000, 3_000_000];

const CMS_PARAMETERS: [SketchParams; 28] = with_depths(
    &CMS_WIDTHS,
    &CMS_DEPTHS,
    SketchParams::Cms { width: 0, depth: 0 },
);
const COUNT_SKETCH_PARAMETERS: [SketchParams; 28] = with_depths(
    &COUNT_SKETCH_WIDTHS,
    &COUNT_SKETCH_DEPTHS,
    SketchParams::CountSketch { width: 0, depth: 0 },
);

/// Each of `widths` with each of `depths`, by width, then depth, as
/// `shape`'s variant (`Cms` or `CountSketch`).
const fn with_depths(
    widths: &[u32; 7],
    depths: &[u32; 4],
    shape: SketchParams,
) -> [SketchParams; 28] {
    const UNSET: SketchParams = SketchParams::Cms { width: 0, depth: 0 };
    let mut list = [UNSET; 28];
    let mut width = 0;
    while width < widths.len() {
        let mut depth = 0;
        while depth < depths.len() {
            let (width_value, depth_value) = (widths[width], depths[depth]);
            list[width * depths.len() + depth] = match shape {
                SketchParams::Cms { .. } => SketchParams::Cms {
                    width: width_value,
                    depth: depth_value,
                },
                SketchParams::CountSketch { .. } => SketchParams::CountSketch {
                    width: width_value,
                    depth: depth_value,
                },
                _ => panic!("a Count-Min or Count Sketch shape"),
            };
            depth += 1;
        }
        width += 1;
    }
    list
}

/// The heap sizes of a heap variant's list: the 1-2-5 series from 10 to
/// 10 000, so a top-k with k ≤ 10 000 has a listed heap.
const HEAP_SIZES: [u32; 10] = [10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000];

const CMS_WITH_HEAP_PARAMETERS: [SketchParams; 280] = with_heap_sizes(&CMS_PARAMETERS);
const COUNT_SKETCH_WITH_HEAP_PARAMETERS: [SketchParams; 280] =
    with_heap_sizes(&COUNT_SKETCH_PARAMETERS);

/// Each `Cms` (or `CountSketch`) shape of `shapes` with each heap size of
/// [`HEAP_SIZES`], as `CmsWithHeap` (or `CountSketchWithHeap`).
const fn with_heap_sizes(shapes: &[SketchParams; 28]) -> [SketchParams; 280] {
    const UNSET: SketchParams = SketchParams::Cms { width: 0, depth: 0 };
    let mut list = [UNSET; 280];
    let mut shape = 0;
    while shape < shapes.len() {
        let mut heap = 0;
        while heap < HEAP_SIZES.len() {
            let heap_size = HEAP_SIZES[heap];
            list[shape * HEAP_SIZES.len() + heap] = match shapes[shape] {
                SketchParams::Cms { width, depth } => SketchParams::CmsWithHeap {
                    width,
                    depth,
                    heap_size,
                },
                SketchParams::CountSketch { width, depth } => SketchParams::CountSketchWithHeap {
                    width,
                    depth,
                    heap_size,
                },
                _ => panic!("a heap variant extends a Cms or CountSketch shape"),
            };
            heap += 1;
        }
        shape += 1;
    }
    list
}

/// UnivMon's L2-norm column counts and distinct-count heap sizes.
const UNIVMON_L2_COLUMNS: [u32; 7] = [624, 2_367, 14_349, 56_817, 226_130, 1_409_067, 5_630_630];
const UNIVMON_DISTINCT_HEAP_SIZES: [u32; 4] = [13_500, 54_000, 337_500, 1_350_000];
/// UnivMon's row counts: the L2 failure probability of each,
/// `P(Binomial(rows, 0.1) ≥ ⌈rows/2⌉)`, is 8.6e-3, 8.9e-4, 9.9e-5, 1.1e-5
/// and 1.4e-6, so 21 rows meet a whole-result δ = 0.01 split over 1,000
/// groups. Rows past one 128-bit key hash hash again under their own seed.
const UNIVMON_ROWS: [u32; 5] = [5, 9, 13, 17, 21];

const UNIVMON_PARAMETERS: [SketchParams; 180] = univmon_parameters();

/// The L2-norm shapes (each column count at each row count), the
/// distinct-count shapes, then each L2 column count × distinct heap size ×
/// row count (by column count, then heap size, then rows), last the shape
/// for every other statistic.
const fn univmon_parameters() -> [SketchParams; 180] {
    const fn univmon(
        heap_size: u32,
        sketch_rows: u32,
        sketch_cols: u32,
        layers: u8,
    ) -> SketchParams {
        SketchParams::UnivMon {
            heap_size,
            sketch_rows,
            sketch_cols,
            layers,
        }
    }
    const BASELINE: SketchParams = univmon(256, 5, 1_024, 16);
    let mut list = [BASELINE; 180];
    let mut next = 0;
    let mut columns = 0;
    while columns < UNIVMON_L2_COLUMNS.len() {
        let mut rows = 0;
        while rows < UNIVMON_ROWS.len() {
            list[next] = univmon(1, UNIVMON_ROWS[rows], UNIVMON_L2_COLUMNS[columns], 1);
            next += 1;
            rows += 1;
        }
        columns += 1;
    }
    let mut heap = 0;
    while heap < UNIVMON_DISTINCT_HEAP_SIZES.len() {
        list[next] = univmon(UNIVMON_DISTINCT_HEAP_SIZES[heap], 1, 1, 19);
        next += 1;
        heap += 1;
    }
    columns = 0;
    while columns < UNIVMON_L2_COLUMNS.len() {
        heap = 0;
        while heap < UNIVMON_DISTINCT_HEAP_SIZES.len() {
            let mut rows = 0;
            while rows < UNIVMON_ROWS.len() {
                list[next] = univmon(
                    UNIVMON_DISTINCT_HEAP_SIZES[heap],
                    UNIVMON_ROWS[rows],
                    UNIVMON_L2_COLUMNS[columns],
                    19,
                );
                next += 1;
                rows += 1;
            }
            heap += 1;
        }
        columns += 1;
    }
    list
}

#[cfg(test)]
mod tests;
