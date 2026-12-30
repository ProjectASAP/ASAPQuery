//! One frequency state shared by count, distinct, L2 and entropy evaluations.

use crate::summaries::summary_kernels::traits::{aggregate_core_object_methods, downcast_peer};
use crate::values::AggregateCore;
use asap_sketchlib::sketch_framework::univmon::UNIVMON_MAX_ROWS;
use asap_sketchlib::{DataInput, OwnedDataInput, UnivMon};
use planner_types::ir::scalar::ColumnRef;
use planner_types::summary_type::SketchStatistic;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// The shapes the executor builds: sketchlib's ([`UnivMon::check_shape`]),
/// with at most `UNIVMON_MAX_ROWS` rows, the rows its ASAPv1 encoding takes,
/// so a deployment can store every state the executor builds. Rows past one
/// 128-bit key hash are fine: sketchlib draws one hash per block of rows.
pub fn check_shape(heap_size: usize, rows: usize, cols: usize, layers: usize) -> Result<(), Error> {
    if rows > UNIVMON_MAX_ROWS {
        return Err(
            format!("UnivMon rows {rows} exceeds UNIVMON_MAX_ROWS {UNIVMON_MAX_ROWS}").into(),
        );
    }
    Ok(UnivMon::check_shape(heap_size, rows, cols, layers)?)
}

#[derive(Debug, Clone)]
pub struct UnivMonAccumulator {
    inner: UnivMon,
    /// The longest variable-length key the heaps may retain, in bytes: the
    /// memory charge bounds the retained keys by every heap slot holding
    /// one this long, so it never walks the heaps (a build charges memory
    /// after every row).
    max_key_bytes: usize,
    /// The bytes of every variable-length key inserted (or merged in),
    /// counted once per insertion: each layer's heap keeps at most one copy
    /// of a key, so the heaps retain at most `layers` times this.
    inserted_key_bytes: usize,
}

impl UnivMonAccumulator {
    /// Empty the sketch in place, keeping its shape.
    pub(crate) fn clear(&mut self) {
        self.inner.clear();
        self.max_key_bytes = 0;
        self.inserted_key_bytes = 0;
    }

    pub fn new(heap_size: usize, rows: usize, cols: usize, layers: usize) -> Result<Self, Error> {
        check_shape(heap_size, rows, cols, layers)?;
        Ok(Self {
            inner: UnivMon::new(heap_size, rows, cols, layers),
            max_key_bytes: 0,
            inserted_key_bytes: 0,
        })
    }

    /// The `asap_sketchlib` sketch, so a deployment can persist it with the
    /// library's codec.
    pub fn sketch(&self) -> &UnivMon {
        &self.inner
    }

    /// The longest variable-length key inserted, in bytes (memory bookkeeping).
    pub fn max_key_bytes(&self) -> usize {
        self.max_key_bytes
    }

    /// The bytes of every variable-length key inserted (memory bookkeeping).
    pub fn inserted_key_bytes(&self) -> usize {
        self.inserted_key_bytes
    }

    /// The accumulator restored from a sketch and bookkeeping that were read
    /// from an accumulator with [`Self::sketch`], [`Self::max_key_bytes`] and
    /// [`Self::inserted_key_bytes`] and persisted (for example a materialized
    /// view written to disk). Fails for a
    /// shape [`check_shape`] refuses, a sketch updated in sketchlib's
    /// terminal mode (the kernel's next insert or merge would panic), a heap
    /// key the kernel never inserts (not a sample's `u64` or key bytes), and
    /// bookkeeping the retained keys contradict: a key longer than
    /// `max_key_bytes`, one layer's keys longer than `inserted_key_bytes`
    /// together, `max_key_bytes` greater than `inserted_key_bytes`, or
    /// exactly one of `max_key_bytes` and `inserted_key_bytes` 0.
    pub fn restore_from_disk(
        sketch: UnivMon,
        max_key_bytes: usize,
        inserted_key_bytes: usize,
    ) -> Result<Self, Error> {
        check_shape(sketch.heap_size, sketch.rows, sketch.cols, sketch.layers)?;
        if !sketch.accepts_standard_updates() {
            return Err("UnivMon sketch was updated in terminal mode".into());
        }
        if max_key_bytes > inserted_key_bytes || (max_key_bytes == 0) != (inserted_key_bytes == 0) {
            return Err(format!(
                "inconsistent UnivMon key bytes: longest {max_key_bytes}, inserted {inserted_key_bytes}"
            )
            .into());
        }
        for heap in sketch.layer_heaps.as_slice() {
            let mut layer_key_bytes = 0usize;
            for item in heap.heap() {
                match &item.key {
                    OwnedDataInput::U64(_) => {}
                    OwnedDataInput::Bytes(key) if key.len() <= max_key_bytes => {
                        layer_key_bytes = layer_key_bytes.saturating_add(key.len());
                    }
                    OwnedDataInput::Bytes(key) => {
                        return Err(format!(
                        "UnivMon retains a {}-byte key, longer than max_key_bytes {max_key_bytes}",
                        key.len()
                    )
                        .into())
                    }
                    _ => return Err("UnivMon heap key is not a sample or key bytes".into()),
                }
            }
            if layer_key_bytes > inserted_key_bytes {
                return Err(format!(
                    "UnivMon layer retains {layer_key_bytes} key bytes, more than inserted_key_bytes {inserted_key_bytes}"
                )
                .into());
            }
        }
        Ok(Self {
            inner: sketch,
            max_key_bytes,
            inserted_key_bytes,
        })
    }

    /// Each non-NaN sample is one occurrence. Signed zero has one identity.
    pub fn insert_sample(&mut self, value: f64) -> Result<(), Error> {
        if value.is_nan() {
            return Ok(());
        }
        self.inner
            .total_weight
            .checked_add(1)
            .ok_or("UnivMon count overflow")?;
        let bits = if value == 0.0 { 0 } else { value.to_bits() };
        self.inner.update_weighted(&DataInput::U64(bits), 1);
        Ok(())
    }

    /// One occurrence of a typed identity. A finite Float64 is a sample
    /// ([`Self::insert_sample`]); Bool, Int64 and Utf8 keep their type as
    /// type-tagged key bytes, since converting Int64 to Float64 would collapse
    /// neighbouring keys above 2^53. NULL is skipped.
    pub fn insert_value(&mut self, value: &crate::values::Value) -> Result<(), Error> {
        use crate::values::Value;
        match value {
            Value::Null => return Ok(()),
            Value::Float64(number) if number.is_finite() => return self.insert_sample(*number),
            Value::Bool(_) | Value::Int64(_) | Value::Utf8(_) => {}
            _ => return Err("unsupported UnivMon identity type or non-finite sample".into()),
        }
        let key = value.key()?;
        self.inner
            .total_weight
            .checked_add(1)
            .ok_or("UnivMon count overflow")?;
        self.inner.update_weighted(&DataInput::Bytes(&key), 1);
        self.max_key_bytes = self.max_key_bytes.max(key.len());
        self.inserted_key_bytes = self.inserted_key_bytes.saturating_add(key.len());
        Ok(())
    }

    fn compatible(&self, other: &Self) -> bool {
        (
            self.inner.heap_size,
            self.inner.rows,
            self.inner.cols,
            self.inner.layers,
        ) == (
            other.inner.heap_size,
            other.inner.rows,
            other.inner.cols,
            other.inner.layers,
        )
    }

    pub fn dimensions(&self) -> (usize, usize, usize, usize) {
        (
            self.inner.heap_size,
            self.inner.rows,
            self.inner.cols,
            self.inner.layers,
        )
    }

    pub fn merge_in_place(&mut self, other: &Self) -> Result<(), Error> {
        if !self.compatible(other) {
            return Err("incompatible UnivMon dimensions".into());
        }
        self.inner
            .total_weight
            .checked_add(other.inner.total_weight)
            .ok_or("UnivMon count overflow")?;
        self.inner.merge(&other.inner);
        self.max_key_bytes = self.max_key_bytes.max(other.max_key_bytes);
        self.inserted_key_bytes = self
            .inserted_key_bytes
            .saturating_add(other.inserted_key_bytes);
        Ok(())
    }
}

impl AggregateCore for UnivMonAccumulator {
    /// This accumulator's own fields, sketchlib's bytes for the sketch's
    /// shape with keys that own no bytes ([`UnivMon::theoretical_memory_bytes`]:
    /// at least what it holds), and an upper bound on the variable-length
    /// keys the heaps retain: the smaller of every slot holding the longest
    /// key seen and every layer holding a copy of every key inserted.
    /// Constant time, since a build charges memory after every row and
    /// [`UnivMon::memory_bytes`] walks the heaps; the library exposes no
    /// eviction hook for an exact running total, so a stream of long keys is
    /// still overcounted.
    fn approx_memory_bytes(&self) -> usize {
        let (heap_size, rows, cols, layers) = self.dimensions();
        let key_bytes = layers
            .saturating_mul(heap_size)
            .saturating_mul(self.max_key_bytes)
            .min(layers.saturating_mul(self.inserted_key_bytes));
        (std::mem::size_of::<Self>() - std::mem::size_of::<UnivMon>())
            .saturating_add(UnivMon::theoretical_memory_bytes(
                heap_size,
                rows,
                cols,
                layers,
                &DataInput::U64(0),
            ))
            .saturating_add(key_bytes)
    }
    aggregate_core_object_methods!();

    fn merge_with(&self, other: &dyn AggregateCore) -> Result<Box<dyn AggregateCore>, Error> {
        let other = downcast_peer::<Self>(other, "expected UnivMon state")?;
        let mut merged = self.clone();
        merged.merge_in_place(other)?;
        Ok(Box::new(merged))
    }

    /// Sample count (a bare `PointCount`), distinct count, L2 norm and entropy
    /// of the sample-value frequencies.
    fn estimate(&self, query: &SketchStatistic) -> Result<f64, Error> {
        Ok(match query {
            SketchStatistic::PointCount {
                key: ColumnRef::SampleValue,
                value: None,
            } => self.inner.estimate_l1(),
            SketchStatistic::Cardinality => self.inner.estimate_cardinality(),
            SketchStatistic::FrequencyL2 => self.inner.estimate_l2(),
            SketchStatistic::FrequencyEntropy => self.inner.estimate_entropy(),
            other => return Err(format!("UnivMon does not answer {other:?}").into()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count() -> SketchStatistic {
        SketchStatistic::PointCount {
            key: ColumnRef::SampleValue,
            value: None,
        }
    }

    // Count, distinct, L2 and entropy evaluations count each non-NaN sample once;
    // signed zero is one identity.
    #[test]
    fn frequency_evaluations() {
        let mut state = UnivMonAccumulator::new(32, 5, 1024, 4).unwrap();
        for value in [0.0, -0.0, 2.0, 2.0, f64::NAN] {
            state.insert_sample(value).unwrap();
        }
        let read = |query| state.estimate(&query).unwrap();
        assert_eq!(read(count()), 4.0);
        assert!((read(SketchStatistic::Cardinality) - 2.0).abs() < 0.01);
        assert!((read(SketchStatistic::FrequencyL2) - 8.0f64.sqrt()).abs() < 0.01);
        assert!((read(SketchStatistic::FrequencyEntropy) - 1.0).abs() < 0.01);
        assert!(state
            .estimate(&SketchStatistic::Quantile { q: 0.5 })
            .is_err());
    }

    // Past UNIVMON_MAX_ROWS rows sketchlib still builds a UnivMon but its
    // ASAPv1 encoding refuses it, so a deployment could not store it: the
    // executor refuses to build it.
    #[test]
    fn rejects_rows_past_what_the_state_encodes() {
        let rows = UNIVMON_MAX_ROWS;
        assert!(UnivMon::new(4, rows + 1, 32, 1).to_asapv1().is_err());
        assert!(UnivMon::new(4, rows, 32, 1).to_asapv1().is_ok());
        assert!(UnivMonAccumulator::new(4, rows + 1, 32, 1).is_err());
        assert!(UnivMonAccumulator::new(4, rows, 32, 1).is_ok());
    }

    // 21 rows of 2,367 columns need 21 · (12 + 1) = 273 hash bits, past one
    // 128-bit key hash: sketchlib hashes each block of 9 rows separately.
    // The executor builds it, reads its L2, and its state round-trips.
    #[test]
    fn builds_rows_past_one_key_hash() {
        let mut state = UnivMonAccumulator::new(1, 21, 2_367, 1).unwrap();
        for (key, weight) in [(1u64, 3i64), (2, 4)] {
            state.inner.update_weighted(&DataInput::U64(key), weight);
        }
        let l2 = state.estimate(&SketchStatistic::FrequencyL2).unwrap();
        assert!((l2 - 5.0).abs() < 1e-9, "{l2}");
        let bytes = state.sketch().to_asapv1().unwrap();
        let decoded = UnivMon::from_asapv1(&bytes).unwrap();
        assert_eq!(decoded.estimate_l2(), state.sketch().estimate_l2());
    }

    // Shapes whose hashes are not independent are errors, not library
    // panics: more than 19 layers. Rows past one 128-bit key hash are not:
    // sketchlib hashes each block of rows under its own seed.
    #[test]
    fn rejects_shapes_past_the_hash_budget() {
        assert!(UnivMonAccumulator::new(4, 1, 16, 19).is_ok());
        assert!(UnivMonAccumulator::new(4, 1, 16, 20).is_err());
        // 8 · (⌈log2 65536⌉ + 1) = 136 bits: two key hashes, built.
        assert!(UnivMonAccumulator::new(4, 8, 1 << 16, 1).is_ok());
        assert!(UnivMonAccumulator::new(4, 11, 2047, 1).is_ok());
    }

    // Typed keys stay distinct, and merge, when entered as type-tagged bytes:
    // Int64 identities above 2^53 do not collapse.
    #[test]
    fn typed_keys_merge_and_stay_distinct() {
        use crate::values::Value;
        for keys in [
            [
                Value::Utf8("192.0.2.1".into()),
                Value::Utf8("192.0.2.2".into()),
            ],
            [
                Value::Int64(9_007_199_254_740_992),
                Value::Int64(9_007_199_254_740_993),
            ],
            [Value::Bool(false), Value::Bool(true)],
        ] {
            let mut left = UnivMonAccumulator::new(32, 5, 1024, 4).unwrap();
            let mut right = UnivMonAccumulator::new(32, 5, 1024, 4).unwrap();
            for _ in 0..2 {
                left.insert_value(&keys[0]).unwrap();
                right.insert_value(&keys[1]).unwrap();
            }
            left.insert_value(&Value::Null).unwrap();
            left.merge_in_place(&right).unwrap();
            for (statistic, expected) in [
                (count(), 4.0),
                (SketchStatistic::Cardinality, 2.0),
                (SketchStatistic::FrequencyL2, 8.0_f64.sqrt()),
                (SketchStatistic::FrequencyEntropy, 1.0),
            ] {
                let estimate = left.estimate(&statistic).unwrap();
                assert!(
                    (estimate - expected).abs() < 0.01,
                    "{keys:?} {statistic:?}: {estimate}"
                );
            }
        }
    }

    // A non-finite sample or an unsupported identity type is an error.
    #[test]
    fn rejects_non_finite_and_untyped_identities() {
        use crate::values::Value;
        let mut state = UnivMonAccumulator::new(32, 5, 1024, 4).unwrap();
        assert!(state.insert_value(&Value::Float64(f64::INFINITY)).is_err());
        assert!(state.insert_value(&Value::Timestamp(1)).is_err());
    }

    // Retained variable-length identities count toward the state's memory.
    #[test]
    fn memory_accounts_for_string_identities() {
        let mut state = UnivMonAccumulator::new(32, 5, 1024, 4).unwrap();
        let empty = state.approx_memory_bytes();
        state
            .insert_value(&crate::values::Value::Utf8("x".repeat(4096).into()))
            .unwrap();
        assert!(state.approx_memory_bytes() >= empty + 4096);
        state.clear();
        assert_eq!(state.approx_memory_bytes(), empty);
    }

    // A build charges memory after every row, so the charge must not walk
    // the heaps: once the keys inserted outnumber the heap slots, keys of
    // one length are charged the same however many keys the heaps hold.
    #[test]
    fn memory_charge_does_not_grow_with_heap_occupancy() {
        let mut state = UnivMonAccumulator::new(512, 3, 64, 4).unwrap();
        let key = |i: i64| crate::values::Value::Utf8(format!("{i:08}").into());
        for i in 0..1000 {
            state.insert_value(&key(i)).unwrap();
        }
        let full = state.approx_memory_bytes();
        for i in 1000..4000 {
            state.insert_value(&key(i)).unwrap();
        }
        assert_eq!(state.approx_memory_bytes(), full);
    }

    // One long key in a large sketch is charged at most once per layer (a
    // key's heap copies), not once per heap slot (19 layers of 20,000
    // slots of 1 KB would be 380 MB).
    #[test]
    fn one_long_key_is_charged_about_once() {
        let mut state = UnivMonAccumulator::new(20_000, 3, 64, 19).unwrap();
        let empty = state.approx_memory_bytes();
        state
            .insert_value(&crate::values::Value::Utf8("x".repeat(1024).into()))
            .unwrap();
        let charged = state.approx_memory_bytes() - empty;
        assert!((1024..=19 * 1100).contains(&charged), "{charged}");
    }

    // Charging memory after every row of a large build stays linear in the
    // rows (it was quadratic: 3 s for this build). Timing-based, so ignored
    // by default; run with `--ignored --release`.
    #[test]
    #[ignore = "timing; run in release"]
    fn per_row_memory_charge_of_a_large_build_is_fast() {
        let mut state = UnivMonAccumulator::new(20_000, 3, 1024, 19).unwrap();
        let start = std::time::Instant::now();
        let mut charged = 0usize;
        for i in 0..40_000i64 {
            state.insert_value(&crate::values::Value::Int64(i)).unwrap();
            charged = charged.max(state.approx_memory_bytes());
        }
        assert!(charged > 0);
        assert!(
            start.elapsed() < std::time::Duration::from_millis(500),
            "{:?}",
            start.elapsed()
        );
    }
}
