//! HyperLogLog distinct-count summary over `asap_sketchlib`'s
//! `HyperLogLogSparse`, at a precision chosen at run time: the exact set of
//! distinct item hashes while it holds at most `2^p / 8` of them (exact
//! counts, 8 bytes per hash), then the classic `2^p` registers and estimate.
//! Merging window states equals building one state from the union of their
//! rows, so a chain of windows answers what a build over the whole range
//! would.
use crate::summaries::summary_kernels::traits::{aggregate_core_object_methods, downcast_peer};
use crate::values::{AggregateCore, KernelError};
use asap_sketchlib::DataInput;
pub use hll_registers::HllRegisters;
use planner_types::summary_type::SketchStatistic;

/// The precisions a state can be built at.
pub const HLL_PRECISIONS: std::ops::RangeInclusive<u8> = 4..=18;

/// `asap_sketchlib` fixes an HLL's precision in its register type: one type
/// per precision in [`HLL_PRECISIONS`], and [`HllRegisters`] holds a
/// `HyperLogLogSparse` state at any of them.
/// Public so a deployment can name each precision's sketch type, for
/// example to decode one with `asap_sketchlib`'s codec.
pub mod hll_registers {
    use asap_sketchlib::sketches::hll::HyperLogLogSparse;
    use asap_sketchlib::DataInput;

    macro_rules! precisions {
        ($($variant:ident($storage:ident, $precision:literal)),* $(,)?) => {
            $(asap_sketchlib::impl_hll_registers!($storage, $precision, 1_usize << $precision);)*

            #[derive(Debug, Clone)]
            pub enum HllRegisters {
                $($variant(HyperLogLogSparse<$storage>),)*
            }

            impl HllRegisters {
                pub fn new(precision: u8) -> Option<Self> {
                    match precision {
                        $($precision => Some(Self::$variant(HyperLogLogSparse::<$storage>::new())),)*
                        _ => None,
                    }
                }

                pub fn precision(&self) -> u8 {
                    match self {
                        $(Self::$variant(_) => $precision,)*
                    }
                }

                pub fn update(&mut self, item: &DataInput) {
                    match self {
                        $(Self::$variant(hll) => hll.update(item),)*
                    }
                }

                /// False, and `self` unchanged, when the precisions differ.
                pub fn merge(&mut self, other: &Self) -> bool {
                    match (self, other) {
                        $((Self::$variant(hll), Self::$variant(theirs)) => {
                            hll.merge(theirs);
                            true
                        })*
                        _ => false,
                    }
                }

                /// The distinct count, rounded down: exact while sparse,
                /// the classic HLL estimate once dense.
                pub fn estimate(&self) -> usize {
                    match self {
                        $(Self::$variant(hll) => hll.estimate() as usize,)*
                    }
                }

                /// One rank per register once dense; `None` while sparse.
                pub fn dense_registers(&self) -> Option<&[u8]> {
                    match self {
                        $(Self::$variant(hll) => hll.dense_registers(),)*
                    }
                }

                /// Whether the state still holds the exact set of item
                /// hashes (the sparse phase).
                pub fn is_sparse(&self) -> bool {
                    match self {
                        $(Self::$variant(hll) => hll.is_sparse(),)*
                    }
                }

                /// The library's `memory_bytes`: the state's struct plus 8
                /// bytes per hash while sparse, or plus one per register once
                /// dense.
                pub fn memory_bytes(&self) -> usize {
                    match self {
                        $(Self::$variant(hll) => hll.memory_bytes(),)*
                    }
                }

                /// The state in `asap_sketchlib`'s ASAPv1 encoding, either
                /// phase.
                pub fn to_asapv1(&self) -> Result<Vec<u8>, String> {
                    match self {
                        $(Self::$variant(hll) => hll.to_asapv1().map_err(|e| e.to_string()),)*
                    }
                }

                /// The state at `precision` decoded from [`Self::to_asapv1`]'s
                /// bytes.
                pub fn from_asapv1(precision: u8, bytes: &[u8]) -> Result<Self, String> {
                    match precision {
                        $($precision => HyperLogLogSparse::<$storage>::from_asapv1(bytes)
                            .map(Self::$variant)
                            .map_err(|e| e.to_string()),)*
                        _ => Err(format!("HLL precision {precision} is outside 4..=18")),
                    }
                }
            }
        };
    }

    precisions!(
        P4(HllRegistersP4, 4),
        P5(HllRegistersP5, 5),
        P6(HllRegistersP6, 6),
        P7(HllRegistersP7, 7),
        P8(HllRegistersP8, 8),
        P9(HllRegistersP9, 9),
        P10(HllRegistersP10, 10),
        P11(HllRegistersP11, 11),
        P12(HllRegistersP12, 12),
        P13(HllRegistersP13, 13),
        P14(HllRegistersP14, 14),
        P15(HllRegistersP15, 15),
        P16(HllRegistersP16, 16),
        P17(HllRegistersP17, 17),
        P18(HllRegistersP18, 18),
    );
}

#[derive(Debug, Clone)]
pub struct HllSketchAccumulator {
    inner: HllRegisters,
}

impl HllSketchAccumulator {
    /// Fails for a precision outside [`HLL_PRECISIONS`].
    pub fn new(precision: u8) -> Result<Self, KernelError> {
        HllRegisters::new(precision)
            .map(|inner| Self { inner })
            .ok_or_else(|| format!("HLL precision {precision} is outside 4..=18").into())
    }

    /// The state at its precision, each variant an `asap_sketchlib`
    /// `HyperLogLogSparse`, so a deployment can persist it with the
    /// library's codec ([`HllRegisters::to_asapv1`]).
    pub fn sketch(&self) -> &HllRegisters {
        &self.inner
    }

    /// The accumulator restored from a state that was read from an
    /// accumulator with [`Self::sketch`] and persisted (for example a
    /// materialized view written to disk).
    pub fn restore_from_disk(sketch: HllRegisters) -> Result<Self, KernelError> {
        Ok(Self { inner: sketch })
    }

    pub fn precision(&self) -> u8 {
        self.inner.precision()
    }

    /// Observe one item, hashed by its bytes.
    pub fn update(&mut self, item: &[u8]) {
        self.inner.update(&DataInput::Bytes(item));
    }

    /// Observe one typed item, hashed as `asap_sketchlib` hashes it.
    pub fn update_item(&mut self, item: &DataInput) {
        self.inner.update(item);
    }

    /// Empty the state in place, keeping its precision.
    pub fn clear(&mut self) {
        self.inner = HllRegisters::new(self.precision()).expect("a built precision");
    }
}

impl AggregateCore for HllSketchAccumulator {
    aggregate_core_object_methods!();

    fn merge_with(&self, other: &dyn AggregateCore) -> Result<Box<dyn AggregateCore>, KernelError> {
        let other = downcast_peer::<Self>(other, "HLL merges only with HLL")?;
        let mut merged = self.clone();
        if !merged.inner.merge(&other.inner) {
            return Err(format!(
                "HLL merges only with the same precision ({} vs {})",
                self.precision(),
                other.precision()
            )
            .into());
        }
        Ok(Box::new(merged))
    }

    /// Distinct count, rounded down to an integer (exact while sparse).
    fn estimate(&self, query: &SketchStatistic) -> Result<f64, KernelError> {
        match query {
            SketchStatistic::Cardinality => Ok(self.inner.estimate() as f64),
            other => Err(format!("HLL does not answer {other:?}").into()),
        }
    }

    /// The library state's bytes ([`HllRegisters::memory_bytes`]).
    fn approx_memory_bytes(&self) -> usize {
        self.inner.memory_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Distinct count after merge counts overlapping items once.
    #[test]
    fn merged_cardinality_deduplicates_overlap() {
        let (mut a, mut b) = (
            HllSketchAccumulator::new(12).unwrap(),
            HllSketchAccumulator::new(12).unwrap(),
        );
        for v in 0..1000u32 {
            a.update(&v.to_le_bytes());
            b.update(&(v + 500).to_le_bytes());
        }
        let merged = a.merge_with(&b).unwrap();
        let estimate = merged.estimate(&SketchStatistic::Cardinality).unwrap();
        assert!((estimate - 1500.0).abs() / 1500.0 < 0.05, "{estimate}");
    }

    // HLL does not answer quantiles.
    #[test]
    fn rejects_quantile() {
        let hll = HllSketchAccumulator::new(12).unwrap();
        assert!(hll.estimate(&SketchStatistic::Quantile { q: 0.5 }).is_err());
    }

    // Every precision in 4..=18 builds a state that starts sparse and
    // densifies into 2^p registers past 2^p / 8 distinct items, others
    // fail, and states of different precisions do not merge.
    #[test]
    fn precision_range_and_mismatched_merge() {
        for precision in HLL_PRECISIONS {
            let mut hll = HllSketchAccumulator::new(precision).unwrap();
            assert_eq!(hll.precision(), precision);
            assert!(hll.sketch().is_sparse());
            for v in 0..=(1u32 << precision) / 8 {
                hll.update(&v.to_le_bytes());
            }
            let registers = hll.sketch().dense_registers().expect("dense past m/8");
            assert_eq!(registers.len(), 1 << precision);
        }
        assert!(HllSketchAccumulator::new(3).is_err());
        assert!(HllSketchAccumulator::new(19).is_err());
        let (p12, p14) = (
            HllSketchAccumulator::new(12).unwrap(),
            HllSketchAccumulator::new(14).unwrap(),
        );
        assert!(p12.merge_with(&p14).is_err());
    }

    // The cardinality is an integer: 998 for 1,000 distinct items at p = 12.
    #[test]
    fn cardinality_is_an_integer() {
        let mut hll = HllSketchAccumulator::new(12).unwrap();
        for v in 0..1000u32 {
            hll.update(&v.to_le_bytes());
        }
        let estimate = hll.estimate(&SketchStatistic::Cardinality).unwrap();
        assert_eq!(estimate.fract(), 0.0);
        assert_eq!(estimate, 998.0);
    }
}
