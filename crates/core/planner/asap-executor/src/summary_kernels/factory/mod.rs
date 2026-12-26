use crate::summary_kernels::hll_sketch::HllSketchAccumulator;
use crate::summary_kernels::univmon::UnivMonAccumulator;
use crate::summary_kernels::weighted_frequency::{FrequencyAlgorithm, WeightedFrequency};
use crate::summary_kernels::{
    CountMinSketchAccumulator, DDSketchAccumulator, DatasketchesKLLAccumulator, HydraCms,
    HydraKllSketchAccumulator,
};
use crate::values::is_stale_marker;
use crate::AggregateCore;
use planner_types::ir::schema::FieldDataType as SummaryFamilyType;
use planner_types::summary_type::{ExactKind, SketchAlgorithm, SketchParams};

/// `update_single` for a keyed updater, which takes only `update_keyed`.
macro_rules! keyed_updater_refuses_update_single {
    () => {
        fn update_single(&mut self, _value: f64, _timestamp_ms: i64) -> Result<(), String> {
            Err("update_single called on a keyed updater; use update_keyed".into())
        }
    };
}

/// Generate the clone-based `AccumulatorUpdater` methods for updaters whose
/// inner `acc` field implements `Clone + AggregateCore`.
macro_rules! impl_clone_accumulator_methods {
    ($acc_field:ident) => {
        fn take_accumulator(&mut self) -> Box<dyn AggregateCore> {
            let result = Box::new(self.$acc_field.clone());
            self.reset();
            result
        }

        fn snapshot_accumulator(&self) -> Box<dyn AggregateCore> {
            Box::new(self.$acc_field.clone())
        }

        fn into_accumulator(self: Box<Self>) -> Box<dyn AggregateCore> {
            // Consume the updater and MOVE the accumulator out — no clone.
            // Avoids a clone when a tumbling window is evicted at window close.
            let this = *self;
            Box::new(this.$acc_field)
        }

        fn merge_accumulator(&mut self, other: &dyn AggregateCore) -> Result<(), String> {
            let mut merged = self
                .$acc_field
                .merge_with(other)
                .map_err(|error| error.to_string())?;
            // Move the merged state in; the box drops the old one.
            std::mem::swap(
                &mut self.$acc_field,
                merged
                    .as_any_mut()
                    .downcast_mut()
                    .ok_or("a merge changed the state's type")?,
            );
            Ok(())
        }
    };
}

/// One row value as a distinct-count item (KMV, HLL), hashed as
/// `asap_sketchlib` hashes its input: a finite Float64 is a sample (hashed
/// by its bits, `-0.0` as `0.0`), an Int64 an integer item, a Utf8 a string
/// item. NULL is skipped; a non-finite Float64 is refused.
pub(crate) enum DistinctItem<'a> {
    Sample(f64),
    Item(asap_sketchlib::DataInput<'a>),
    Skipped,
}

pub(crate) fn distinct_item(value: &crate::values::Value) -> Result<DistinctItem<'_>, String> {
    use crate::values::Value;
    Ok(match value {
        Value::Null => DistinctItem::Skipped,
        // A sample must be finite: NaN and ±Inf have no item hash.
        Value::Float64(value) => {
            finite_input(*value)?;
            DistinctItem::Sample(*value)
        }
        Value::Int64(value) => DistinctItem::Item(asap_sketchlib::DataInput::I64(*value)),
        Value::Utf8(value) => DistinctItem::Item(asap_sketchlib::DataInput::Str(value)),
        _ => return Err("a distinct count takes Float64, Int64 or Utf8 values".into()),
    })
}

/// The default input rule of a sketch kernel: the value must be finite.
/// Unlike an exact state, a sketch has no answer over a NaN sample within
/// its error bound: PromQL ranks NaN below every number
/// (`quantile_over_time(0.5, …)` of NaN, 1, 3 is 1) and SQL above every
/// number, which a DDSketch holds no rank for, and skipping it would shift
/// every rank by up to the NaN count. So the update fails rather than
/// answer outside the accuracy target. A KLL ranks NaN and takes it
/// ([`KllAccumulatorUpdater`]); a Hydra-KLL, whose cells colliding keys
/// share, still refuses it.
pub(crate) fn finite_input(value: f64) -> Result<(), String> {
    if value.is_finite() {
        Ok(())
    } else {
        Err("accumulator input must be finite".into())
    }
}

/// The input rule of an exact accumulator of `family`: any value but a
/// stale marker ([`not_a_stale_marker`]), which only a latest sample that
/// a stale marker ends (`ExactKind::LastOrStaleMarker`) takes, with PromQL's semantics, since a sample may be
/// NaN or infinite (a summary quantile with no observations exports NaN;
/// `q / 0` upstream is +Inf): a sum that sees NaN, or +Inf and -Inf, is
/// NaN; a count counts the value; min and max skip NaN unless every value
/// is NaN; a counter's rate or increase is NaN when its first or last
/// sample is, and a NaN between them is never a reset (`IncreaseAccumulator`);
/// an `irate` over a NaN is NaN.
pub(crate) fn exact_accumulator_input(
    family: &SummaryFamilyType,
    value: f64,
) -> Result<(), String> {
    match family {
        SummaryFamilyType::ExactAggregate(ExactKind::LastOrStaleMarker, _) => Ok(()),
        _ => not_a_stale_marker(value),
    }
}

/// An error when `value` is a Prometheus stale marker. A stale marker ends
/// a series and is not a sample: the `TimeRange` a chain builds over its
/// time series' `Scan` drops it before any accumulator sees it. One that
/// reaches an exact sum, count, min or max, or a KLL, means the chain read the series
/// through another operator (a `Filter` or a `Project` that copies the
/// value), and it would turn `sum_over_time` into NaN or add one to
/// `count_over_time` silently.
fn not_a_stale_marker(value: f64) -> Result<(), String> {
    if is_stale_marker(value) {
        Err(
            "a stale marker reached a summary accumulator: its chain must read the time \
             series' Scan, whose TimeRange drops stale markers"
                .to_string(),
        )
    } else {
        Ok(())
    }
}

/// Shared update interface for query-time and precompute-time accumulation.
///
/// This provides a uniform interface over all accumulator types so that the
/// operators don't need to know which concrete type they're dealing with.
pub trait AccumulatorUpdater: Send {
    /// Validate an immutable precompute input before an updater can silently
    /// discard a value outside its representable domain.
    fn validate_single_input(&self, value: f64) -> Result<(), String> {
        finite_input(value)
    }

    /// Update from one typed row value. Numeric kernels take a Float64, or
    /// an Int64 within ±2^53 as its exact Float64; a distinct-count or
    /// frequency kernel may also take non-numeric identities.
    fn update_value(
        &mut self,
        value: &crate::values::Value,
        timestamp_ms: i64,
    ) -> Result<(), String> {
        let value = match value {
            crate::values::Value::Float64(value) => *value,
            crate::values::Value::Int64(value) if value.unsigned_abs() <= 1 << 53 => *value as f64,
            crate::values::Value::Int64(_) => {
                return Err("an Int64 summary update beyond 2^53 has no exact Float64".into())
            }
            _ => return Err("summary update requires Float64 or Int64".into()),
        };
        self.validate_single_input(value)?;
        self.update_single(value, timestamp_ms)
    }

    /// Feed a single (value, timestamp_ms) pair — for SingleSubpopulation
    /// types. An error when the state cannot take the value (a counter or a
    /// sum past its range) or when the updater is keyed; the state is then
    /// unchanged.
    fn update_single(&mut self, value: f64, timestamp_ms: i64) -> Result<(), String>;

    /// Feed a keyed (key, value, timestamp_ms) triple, e.g. a frequency item
    /// or an exact keyed state. An error when the state cannot take the
    /// value (a sum past `f64::MAX`); the state is then unchanged.
    fn update_keyed(&mut self, key: &[String], value: f64, timestamp_ms: i64)
        -> Result<(), String>;

    /// Extract the final accumulator as a boxed `AggregateCore`.
    fn take_accumulator(&mut self) -> Box<dyn AggregateCore>;

    /// Non-destructive read of the current accumulator state (clone without reset).
    /// Used by tumbling-window-based sliding windows to read shared tumbling windows.
    fn snapshot_accumulator(&self) -> Box<dyn AggregateCore>;

    /// Consume the updater and return its accumulator by move, avoiding the
    /// clone that `take_accumulator`/`snapshot_accumulator` pay. Default falls
    /// back to a clone for updaters that can't move their inner state out.
    fn into_accumulator(self: Box<Self>) -> Box<dyn AggregateCore> {
        self.snapshot_accumulator()
    }

    /// Merge `other`, a state of the same family and shape, into this
    /// updater's state; updates may continue afterwards. An error when the
    /// state types or shapes differ, and the state is then unchanged.
    fn merge_accumulator(&mut self, other: &dyn AggregateCore) -> Result<(), String>;

    /// Reset internal state for reuse (avoids re-allocation).
    fn reset(&mut self);

    /// Whether this updater consumes keyed updates.
    fn is_keyed(&self) -> bool;

    /// Estimated memory usage in bytes.
    fn memory_usage_bytes(&self) -> usize;
}

// ---------------------------------------------------------------------------
// KllAccumulatorUpdater
// ---------------------------------------------------------------------------

pub struct KllAccumulatorUpdater {
    acc: DatasketchesKLLAccumulator,
    k: u16,
}

impl KllAccumulatorUpdater {
    pub fn new(k: u16) -> Self {
        Self {
            acc: DatasketchesKLLAccumulator::new(k),
            k,
        }
    }
}

impl AccumulatorUpdater for KllAccumulatorUpdater {
    /// Any value but a stale marker: a KLL ranks ±Inf at the ends and a
    /// NaN by its sign, which the build sets to the language's order
    /// (below every number for PromQL, above for SQL:
    /// [`DatasketchesKLLAccumulator::update`]), so a NaN sample answers as
    /// the exact plan does instead of failing the run.
    fn validate_single_input(&self, value: f64) -> Result<(), String> {
        not_a_stale_marker(value)
    }

    fn update_single(&mut self, value: f64, _timestamp_ms: i64) -> Result<(), String> {
        self.acc.update(value);
        Ok(())
    }

    fn update_keyed(
        &mut self,
        _key: &[String],
        value: f64,
        timestamp_ms: i64,
    ) -> Result<(), String> {
        self.update_single(value, timestamp_ms)
    }

    impl_clone_accumulator_methods!(acc);

    fn reset(&mut self) {
        self.acc = DatasketchesKLLAccumulator::new(self.k);
    }

    fn is_keyed(&self) -> bool {
        false
    }

    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
}

// ---------------------------------------------------------------------------
// DDSketchAccumulatorUpdater
// ---------------------------------------------------------------------------
// Calls of `ddsketch_indexable_bounds` on this thread, for the test that a
// row's validation does not recompute them.
#[cfg(test)]
std::thread_local! {
    static INDEXABLE_BOUNDS_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The smallest and largest magnitudes a DDSketch of `alpha` indexes.
fn ddsketch_indexable_bounds(alpha: f64) -> (f64, f64) {
    #[cfg(test)]
    INDEXABLE_BOUNDS_CALLS.with(|calls| calls.set(calls.get() + 1));
    asap_sketchlib::sketches::ddsketch::ddsketch_indexable_bounds(alpha)
}

pub struct DDSketchAccumulatorUpdater {
    acc: DDSketchAccumulator,
    alpha: f64,
    /// The smallest and largest magnitudes a DDSketch of `alpha` indexes,
    /// computed once here rather than for each row validated.
    indexable_magnitudes: (f64, f64),
}

impl DDSketchAccumulatorUpdater {
    pub fn new(alpha: f64) -> Self {
        Self {
            acc: DDSketchAccumulator::new(alpha),
            alpha,
            indexable_magnitudes: ddsketch_indexable_bounds(alpha),
        }
    }
}

impl AccumulatorUpdater for DDSketchAccumulatorUpdater {
    /// Zero (the sketch's zero bucket) and any finite sample whose
    /// magnitude is within the indexable range, positive or negative (its
    /// negative store). Refused: NaN, ±Inf, a magnitude above the range,
    /// and a nonzero magnitude below it, which the zero bucket would take
    /// without the relative error.
    fn validate_single_input(&self, value: f64) -> Result<(), String> {
        let (minimum, maximum) = self.indexable_magnitudes;
        let magnitude = value.abs();
        if value == 0.0 || (magnitude >= minimum && magnitude <= maximum) {
            Ok(())
        } else {
            Err(format!(
                "DDSketch input {value} is outside its domain: zero, or a finite magnitude in [{minimum:e}, {maximum:e}]"
            ))
        }
    }

    fn update_single(&mut self, value: f64, _timestamp_ms: i64) -> Result<(), String> {
        self.acc.inner.try_add(&value).map_err(str::to_string)
    }

    fn update_keyed(
        &mut self,
        _key: &[String],
        value: f64,
        timestamp_ms: i64,
    ) -> Result<(), String> {
        self.update_single(value, timestamp_ms)
    }

    impl_clone_accumulator_methods!(acc);

    fn reset(&mut self) {
        self.acc = DDSketchAccumulator::new(self.alpha);
    }

    fn is_keyed(&self) -> bool {
        false
    }

    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
}

// ---------------------------------------------------------------------------
// CmsAccumulatorUpdater (CountMinSketch)
// ---------------------------------------------------------------------------

/// Keyed weighted-frequency updater.
///
/// A raw Prometheus sample represents the observed metric value, so a bare CMS
/// adds `value` for its key. Counting each received sample as one is a distinct
/// event-count operation and requires an explicit typed plan contract; it must
/// not be inferred from the sketch algorithm alone.
pub struct CmsAccumulatorUpdater {
    acc: CountMinSketchAccumulator,
}

impl CmsAccumulatorUpdater {
    pub fn new(rows: usize, cols: usize) -> Result<Self, String> {
        Ok(Self {
            acc: CountMinSketchAccumulator::new(rows, cols).map_err(|e| e.to_string())?,
        })
    }
}

impl AccumulatorUpdater for CmsAccumulatorUpdater {
    keyed_updater_refuses_update_single!();

    fn update_keyed(
        &mut self,
        key: &[String],
        value: f64,
        _timestamp_ms: i64,
    ) -> Result<(), String> {
        self.acc.update(&key.join(";"), value);
        Ok(())
    }

    impl_clone_accumulator_methods!(acc);

    fn reset(&mut self) {
        self.acc.inner.clear();
    }

    fn is_keyed(&self) -> bool {
        true
    }

    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
}

// ---------------------------------------------------------------------------
// WeightedFrequencyUpdater (CountSketch, Count-Min with heap, CountSketch with heap)
// ---------------------------------------------------------------------------

/// Keyed frequency updater backed by sketchlib's per-row-seeded weighted
/// frequency kernel: plain CountSketch (no candidate heap), Count-Min with a
/// top-k heap, or CountSketch with a top-k heap. For the two heap families
/// this is the state the DAG's keyed summary build produces; plain
/// CountSketch uses the same kernel without a heap. Each row hashes with
/// its own seed, so rows stay independent at any depth. Each label value of
/// the key is one `Utf8` identity, as in the DAG's keyed build.
///
/// Each raw Prometheus sample contributes its `value` as a Float64 weight,
/// kept exactly (no rounding). CountSketch accepts signed weights; Count-Min
/// accepts nonnegative ones and rejects a negative input at validation.
pub struct WeightedFrequencyUpdater {
    acc: WeightedFrequency,
}

impl WeightedFrequencyUpdater {
    /// Fails for a shape `asap_sketchlib` refuses: a zero dimension, or an
    /// even CountSketch `depth` (the median needs an odd row count).
    pub fn new(
        algorithm: FrequencyAlgorithm,
        width: usize,
        depth: usize,
        capacity: usize,
    ) -> Result<Self, crate::Error> {
        Ok(Self {
            acc: WeightedFrequency::new(algorithm, width, depth, capacity)?,
        })
    }
}

impl AccumulatorUpdater for WeightedFrequencyUpdater {
    /// The kernel's own weight rule: finite, and nonnegative for Count-Min.
    fn validate_single_input(&self, value: f64) -> Result<(), String> {
        self.acc
            .check_weight(value)
            .map_err(|error| error.to_string())
    }

    keyed_updater_refuses_update_single!();

    fn update_keyed(
        &mut self,
        key: &[String],
        value: f64,
        _timestamp_ms: i64,
    ) -> Result<(), String> {
        // Inputs pass `validate_single_input` first; only a sum past
        // `f64::MAX` can fail here.
        self.acc
            .update_labels(key, value)
            .map_err(|error| error.to_string())
    }

    impl_clone_accumulator_methods!(acc);

    fn reset(&mut self) {
        self.acc.clear();
    }

    fn is_keyed(&self) -> bool {
        true
    }

    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
}

// ---------------------------------------------------------------------------
// HydraKllAccumulatorUpdater
// ---------------------------------------------------------------------------

pub struct HydraKllAccumulatorUpdater {
    acc: HydraKllSketchAccumulator,
    rows: usize,
    cols: usize,
    k: u16,
}

impl HydraKllAccumulatorUpdater {
    pub fn new(rows: usize, cols: usize, k: u16) -> Self {
        Self {
            acc: HydraKllSketchAccumulator::new(rows, cols, k),
            rows,
            cols,
            k,
        }
    }
}

impl AccumulatorUpdater for HydraKllAccumulatorUpdater {
    keyed_updater_refuses_update_single!();

    fn update_keyed(
        &mut self,
        key: &[String],
        value: f64,
        _timestamp_ms: i64,
    ) -> Result<(), String> {
        self.acc.update(key, value);
        Ok(())
    }

    impl_clone_accumulator_methods!(acc);

    fn reset(&mut self) {
        self.acc = HydraKllSketchAccumulator::new(self.rows, self.cols, self.k);
    }

    fn is_keyed(&self) -> bool {
        true
    }

    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
}

// ---------------------------------------------------------------------------
// Config helpers
// ---------------------------------------------------------------------------

fn cms_dims(params: &SketchParams) -> (usize, usize) {
    match params {
        SketchParams::Cms { width, depth } | SketchParams::CountSketch { width, depth } => {
            (*depth as usize, *width as usize)
        }
        other => unreachable!(
            "accumulator_spec() paired SketchAlgorithm::CountMinSketch/CountSketch with unexpected params: {other:?}"
        ),
    }
}

/// Construct the kernel declared by a Planner SummaryAgg. No deployment config
/// tags participate in this dispatch and unsupported payloads are errors.
///
/// `parameters` is θ, which the exported node carries
/// (`PhysicalASAPDAGNode::parameters`); `None` for an exact accumulator.
pub fn create_planner_accumulator(
    family: &SummaryFamilyType,
    parameters: Option<&SketchParams>,
    input: &planner_types::summary_type::SummaryUpdate,
) -> Result<Box<dyn AccumulatorUpdater>, String> {
    crate::capability::validate_summary_kernel(family, parameters, input)?;
    if matches!(
        family,
        SummaryFamilyType::Sketch(SketchAlgorithm::HydraCountMinSketch)
    ) {
        return Err(
            "HydraCms has one state for all groups; build it with `create_hydra_cms`".into(),
        );
    }
    if matches!(family, SummaryFamilyType::ExactAggregate(..)) {
        return Ok(Box::new(PlannerExactUpdater {
            acc: crate::summary_kernels::exact::ExactAccumulator::new(
                family.clone(),
                input.item.is_some(),
            )?,
        }));
    }
    let SummaryFamilyType::Sketch(kind) = family else {
        return Err(format!("unsupported Planner summary family {family:?}"));
    };
    let Some(params) = parameters else {
        return Err("a sketch summary needs its parameters θ".into());
    };
    let updater: Box<dyn AccumulatorUpdater> = match (kind, params) {
        (SketchAlgorithm::KLL, SketchParams::Kll { k, .. }) => {
            if *k > planner_types::summary_type::KLL_MAX_K {
                return Err("KLL k exceeds runtime bound".into());
            }
            Box::new(KllAccumulatorUpdater::new(
                u16::try_from(*k).map_err(|_| "KLL k exceeds runtime bound")?,
            ))
        }
        (SketchAlgorithm::DDSketch, SketchParams::DDSketch { alpha }) => {
            Box::new(DDSketchAccumulatorUpdater::new(*alpha))
        }
        (SketchAlgorithm::CountMinSketch, params @ SketchParams::Cms { .. }) => {
            let (r, c) = cms_dims(params);
            Box::new(CmsAccumulatorUpdater::new(r, c)?)
        }
        (SketchAlgorithm::CountSketch, params @ SketchParams::CountSketch { .. }) => {
            let (r, c) = cms_dims(params);
            Box::new(
                WeightedFrequencyUpdater::new(FrequencyAlgorithm::CountSketch, c, r, 0)
                    .map_err(|e| e.to_string())?,
            )
        }
        (SketchAlgorithm::CountMinSketchWithHeap | SketchAlgorithm::CountSketchWithHeap, _) => {
            let (algorithm, width, depth, capacity) =
                WeightedFrequency::configuration(kind, params).map_err(|e| e.to_string())?;
            Box::new(
                WeightedFrequencyUpdater::new(algorithm, width, depth, capacity)
                    .map_err(|e| e.to_string())?,
            )
        }
        (SketchAlgorithm::HLL, SketchParams::Hll { precision, .. }) => Box::new(HllUpdater {
            acc: HllSketchAccumulator::new(*precision).map_err(|e| e.to_string())?,
        }),
        (SketchAlgorithm::KMV, SketchParams::Kmv { k, .. }) => {
            Box::new(crate::summary_kernels::kmv::KmvAccumulator::new(*k))
        }
        (
            SketchAlgorithm::UnivMon,
            SketchParams::UnivMon {
                heap_size,
                sketch_rows,
                sketch_cols,
                layers,
                ..
            },
        ) => Box::new(UnivMonUpdater {
            acc: UnivMonAccumulator::new(
                *heap_size as usize,
                *sketch_rows as usize,
                *sketch_cols as usize,
                *layers as usize,
            )
            .map_err(|e| e.to_string())?,
        }),
        _ => {
            return Err(format!(
                "unsupported Planner algorithm/parameters: {kind:?} {params:?}"
            ))
        }
    };
    if updater.is_keyed() != input.item.is_some()
        && crate::capability::unit_frequency_column(input).is_none()
    {
        return Err("Planner item expression does not match the selected kernel layout".into());
    }
    Ok(updater)
}

/// Construct the one state a HydraCountMinSketch family shares across its groups,
/// sized by its θ `parameters` (`SketchParams::Hydra(HydraParams::HydraCms
/// { .. })`). The update contract is checked with the plan by
/// `validate_summary_kernel`.
pub fn create_hydra_cms(
    family: &SummaryFamilyType,
    parameters: Option<&SketchParams>,
) -> Result<HydraCms, String> {
    let (shared_rows, shared_columns, width, depth) =
        crate::capability::hydra_cms_shape(family, parameters)?;
    HydraCms::new(shared_rows, shared_columns, width, depth).map_err(|e| e.to_string())
}

struct PlannerExactUpdater {
    acc: crate::summary_kernels::exact::ExactAccumulator,
}
impl AccumulatorUpdater for PlannerExactUpdater {
    fn validate_single_input(&self, value: f64) -> Result<(), String> {
        exact_accumulator_input(self.acc.family(), value)
    }
    fn update_single(&mut self, value: f64, timestamp: i64) -> Result<(), String> {
        self.acc.update(None, value, timestamp);
        Ok(())
    }
    fn update_keyed(&mut self, key: &[String], value: f64, timestamp: i64) -> Result<(), String> {
        self.acc.update(Some(key), value, timestamp);
        Ok(())
    }
    impl_clone_accumulator_methods!(acc);
    fn reset(&mut self) {
        self.acc = crate::summary_kernels::exact::ExactAccumulator::new(
            self.acc.family().clone(),
            self.acc.is_keyed(),
        )
        .expect("installed exact family");
    }
    fn is_keyed(&self) -> bool {
        self.acc.is_keyed()
    }
    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
}

struct UnivMonUpdater {
    acc: UnivMonAccumulator,
}

struct HllUpdater {
    acc: HllSketchAccumulator,
}

impl AccumulatorUpdater for HllUpdater {
    fn update_value(&mut self, value: &crate::values::Value, _: i64) -> Result<(), String> {
        match distinct_item(value)? {
            DistinctItem::Sample(value) => self.update_single(value, 0),
            DistinctItem::Item(item) => {
                self.acc.update_item(&item);
                Ok(())
            }
            DistinctItem::Skipped => Ok(()),
        }
    }
    fn is_keyed(&self) -> bool {
        false
    }
    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
    fn update_single(&mut self, value: f64, _: i64) -> Result<(), String> {
        if !value.is_nan() {
            let bits = if value == 0.0 { 0 } else { value.to_bits() };
            self.acc.update(&bits.to_le_bytes());
        }
        Ok(())
    }
    fn update_keyed(&mut self, _: &[String], value: f64, timestamp_ms: i64) -> Result<(), String> {
        self.update_single(value, timestamp_ms)
    }
    impl_clone_accumulator_methods!(acc);
    fn reset(&mut self) {
        self.acc.clear();
    }
}

impl AccumulatorUpdater for UnivMonUpdater {
    fn update_value(&mut self, value: &crate::values::Value, _: i64) -> Result<(), String> {
        self.acc
            .insert_value(value)
            .map_err(|error| error.to_string())
    }
    fn is_keyed(&self) -> bool {
        false
    }
    fn memory_usage_bytes(&self) -> usize {
        self.acc.approx_memory_bytes()
    }
    fn update_single(&mut self, value: f64, _: i64) -> Result<(), String> {
        self.acc
            .insert_sample(value)
            .map_err(|error| error.to_string())
    }
    fn update_keyed(&mut self, _: &[String], value: f64, timestamp_ms: i64) -> Result<(), String> {
        self.update_single(value, timestamp_ms)
    }
    impl_clone_accumulator_methods!(acc);
    fn reset(&mut self) {
        self.acc.clear();
    }
}

#[cfg(test)]
mod ddsketch_domain;

#[cfg(test)]
mod tests;
