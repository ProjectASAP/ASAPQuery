//! The interface of one summary state, as a value holds it.
use planner_types::summary_type::SketchStatistic;

pub type KernelError = Box<dyn std::error::Error + Send + Sync>;

/// In-memory state of one population's summary.
///
/// Kernels (the summary layer) adapt `asap_sketchlib` structures (or exact
/// Planner state) to the operations physical operators need: merge, typed
/// evaluation and memory accounting. Grouping belongs to operators; byte
/// encodings belong to `asap_sketchlib` and deployments. The interface is
/// defined with the values because a [`Value`](super::Value) holds a state
/// behind it.
pub trait AggregateCore: Send + Sync {
    fn clone_boxed_core(&self) -> Box<dyn AggregateCore>;

    fn as_any(&self) -> &dyn std::any::Any;

    /// Mutable downcast, so a deployment can apply ingest deltas and merges to
    /// a cached state in place instead of copying it for every frame.
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any;

    /// Merge with a state of the same family and shape, leaving both inputs unchanged.
    fn merge_with(&self, other: &dyn AggregateCore) -> Result<Box<dyn AggregateCore>, KernelError>;

    /// Answer a sketch evaluation. Exact states are read through their
    /// kernel's own evaluation (`ExactAccumulator::evaluation`).
    fn estimate(&self, query: &SketchStatistic) -> Result<f64, KernelError> {
        Err(format!("{query:?} is not supported by this summary").into())
    }

    /// True when no sample reached this state, so a value readout (a
    /// quantile) has no answer, which SQL reads as NULL. Kernels that do not
    /// track it report false.
    fn is_empty(&self) -> bool {
        false
    }

    /// Approximate in-memory footprint, used for execution memory reservations.
    /// A state shared with other rows (see [`Self::shared_state`]) is not
    /// included. No default: each kernel says what it holds, e.g. a KLL
    /// state its sketch's `memory_bytes()`.
    fn approx_memory_bytes(&self) -> usize;

    /// Free what the state holds only for later updates and merges, once
    /// no more come (a sealed window kept as an object, a finished merge).
    /// Answers and merges are unchanged; an encoding may be shorter but
    /// decodes to the same answers. A state that holds no such room keeps
    /// the default, which does nothing.
    fn shrink_to_fit(&mut self) {}

    /// The identity and footprint of a state this row shares with other
    /// rows (one Hydra grid read by every group of a build). Reservations
    /// count it once per identity, not once per row.
    fn shared_state(&self) -> Option<(usize, usize)> {
        None
    }
}

impl Clone for Box<dyn AggregateCore> {
    fn clone(&self) -> Self {
        self.clone_boxed_core()
    }
}
