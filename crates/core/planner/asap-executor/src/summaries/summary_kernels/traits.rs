//! The interfaces every summary kernel implements: [`AggregateCore`], the
//! state a value holds (defined with the values), and
//! [`AccumulatorUpdater`], how a state takes in samples. The factory, which
//! builds a kernel for a summary type, sits above the kernels.
pub use crate::values::aggregate_core::{AggregateCore, KernelError};

use crate::values::Value;

/// The three [`AggregateCore`] methods every kernel writes the same way, for
/// an `impl AggregateCore` block of a `Clone` state: a boxed copy and the
/// two `Any` views of the state itself.
macro_rules! aggregate_core_object_methods {
    () => {
        fn clone_boxed_core(&self) -> Box<dyn $crate::values::AggregateCore> {
            Box::new(self.clone())
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    };
}
pub(crate) use aggregate_core_object_methods;

/// `other` as the state type `T` that a `T` state's
/// [`AggregateCore::merge_with`] requires, or the error `mismatch`.
pub(crate) fn downcast_peer<'a, T: 'static>(
    other: &'a dyn AggregateCore,
    mismatch: &'static str,
) -> Result<&'a T, KernelError> {
    other
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| mismatch.into())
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

pub(crate) fn distinct_item(value: &Value) -> Result<DistinctItem<'_>, String> {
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
/// (the factory's `KllAccumulatorUpdater`); a Hydra-KLL, whose cells colliding keys
/// share, still refuses it.
pub(crate) fn finite_input(value: f64) -> Result<(), String> {
    if value.is_finite() {
        Ok(())
    } else {
        Err("accumulator input must be finite".into())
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
    fn update_value(&mut self, value: &Value, timestamp_ms: i64) -> Result<(), String> {
        let value = match value {
            Value::Float64(value) => *value,
            Value::Int64(value) if value.unsigned_abs() <= 1 << 53 => *value as f64,
            Value::Int64(_) => {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::summaries::summary_kernels::DDSketchAccumulator;
    use planner_types::summary_type::SketchStatistic;

    // A state behind a trait object can be updated in place through the mutable downcast.
    #[test]
    fn mutable_downcast_updates_in_place() {
        let mut state: Box<dyn AggregateCore> = Box::new(DDSketchAccumulator::new(0.01));
        let dd = state
            .as_any_mut()
            .downcast_mut::<DDSketchAccumulator>()
            .unwrap();
        dd.inner.add(&3.0);
        let median = state
            .estimate(&SketchStatistic::Quantile { q: 0.5 })
            .unwrap();
        assert!((median - 3.0).abs() <= 0.03, "{median}");
    }
}
