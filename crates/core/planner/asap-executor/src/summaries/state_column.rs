//! The summary states of one batch column.
use super::float_reductions::{Moments, RunningAvg};
use super::mapped_states::{
    exact_record_bytes, state_view_bytes, MappedRecords, MappedSketchKernel, MappedSketches,
    ViewLayout,
};
use super::summary_kernels::exact::{ExactAccumulator, ScalarState};
use super::summary_kernels::increase::IncreaseAccumulator;
use crate::values::{AggregateCore, Error};
use arrow::buffer::BooleanBuffer;
use planner_types::ir::schema::FieldDataType;
use planner_types::summary_type::ExactKind;
use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// The summary states of one batch column: one family and parameter set
/// (from the plan) for every state, so operators dispatch once per column,
/// not once per row. The batch column itself holds, per row, the index of
/// that row's state here, so filtering, sorting and limiting rows never
/// copy a sketch.
pub struct StateColumn {
    /// The family and parameters every state of the column has.
    family: FieldDataType,
    /// The states, addressed by the indices in the batch column.
    storage: StateStorage,
    /// Memory the states hold: each state's own footprint, plus each state
    /// shared by several states (one Hydra grid) once.
    state_memory_bytes: usize,
    /// Whether something outside the run holds these states (a stored tumbling window
    /// handed to a plan as a source): immutable and shared, so a run that
    /// reads them is not charged for them. Set once, never cleared.
    held_outside_run: AtomicBool,
    /// For an object column derived from other columns (compaction,
    /// concat): per object, whether something outside the run holds it.
    /// `None` when no object is.
    objects_held_outside_run: Option<Box<[bool]>>,
}

/// How a state column stores its states.
pub(crate) enum StateStorage {
    /// One kernel object per state: sketches, and states read from rows.
    Objects(Vec<Arc<dyn AggregateCore>>),
    /// One fixed-size numeric record per state, for an exact accumulator
    /// (sum, count, min, max, rate, increase, sum of squared deviations) of
    /// one population: one contiguous buffer, no allocation per state.
    Exact(ExactRecords),
    /// Sketch states in their view layout, read through read-only views
    /// ([`super::mapped_states`]): sealed DDSketch, KLL and Count-Min
    /// windows the run holds in that layout ([`StateColumn::sealed`]), or
    /// stored ones something outside the run holds
    /// ([`StateColumn::from_views`], charged nothing).
    Mapped(MappedSketches),
}

/// The exact records of one column, each stored in the size its family
/// needs (a MAX in 8 bytes and a validity bit, not in the size of the
/// largest [`ScalarState`]), in buffers of exactly the column's length.
/// [`Self::get`] gives record `index` back as a [`ScalarState`].
pub(crate) enum ExactRecords {
    /// SUM: its three words ([`ScalarState::sum_to_words`]).
    Sum(Box<[[u64; 3]]>),
    /// COUNT.
    Count(Box<[u64]>),
    /// MIN; absent while empty.
    Min(Optional<f64>),
    /// MAX; absent while empty.
    Max(Optional<f64>),
    /// Rate and increase; absent while empty.
    Counter(Optional<IncreaseAccumulator>),
    /// irate: the last two samples.
    LastTwoSamples(Box<[LastTwoSamples]>),
    /// last_over_time: the latest sample, `(time, value)`; absent while
    /// empty.
    LastSample(Optional<(i64, f64)>),
    /// avg: Prometheus' running mean.
    Avg(Box<[(f64, f64, u64)]>),
    /// stddev and variance: count, mean and sum of squared deviations.
    SumOfSquaredDeviations(Box<[Moments]>),
    /// Records of any exact kind in their view layout, in bytes something
    /// outside the run holds ([`StateColumn::from_views`]).
    Mapped(MappedRecords),
}

/// An irate record: the last two samples, `(time, value)`, the newer second.
type LastTwoSamples = [Option<(i64, f64)>; 2];

/// Values that may be absent: the values, a filler where one is absent,
/// and one validity bit each.
pub(crate) struct Optional<T> {
    values: Box<[T]>,
    present: BooleanBuffer,
}

impl<T: Clone> Optional<T> {
    fn of(values: impl Iterator<Item = Option<T>>, filler: T) -> Self {
        let mut present = Vec::new();
        let values = values
            .map(|value| {
                present.push(value.is_some());
                value.unwrap_or_else(|| filler.clone())
            })
            .collect();
        Self {
            values,
            present: BooleanBuffer::from(present),
        }
    }

    fn get(&self, index: usize) -> Option<T> {
        self.present
            .value(index)
            .then(|| self.values[index].clone())
    }

    fn memory_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.values) + self.present.inner().capacity()
    }
}

impl ExactRecords {
    /// `states`, all records of the exact `family`, in their family's
    /// layout.
    fn of(family: &FieldDataType, states: Vec<ScalarState>) -> Self {
        let FieldDataType::ExactAggregate(kind, _) = family else {
            unreachable!("exact records are of an exact family")
        };
        fn wrong<T>() -> T {
            unreachable!("one exact family has one kind of record")
        }
        match kind {
            ExactKind::Sum => Self::Sum(
                states
                    .into_iter()
                    .map(|state| state.sum_to_words().unwrap_or_else(wrong))
                    .collect(),
            ),
            ExactKind::Count => Self::Count(
                states
                    .into_iter()
                    .map(|state| match state {
                        ScalarState::Count(count) => count,
                        _ => wrong(),
                    })
                    .collect(),
            ),
            ExactKind::Min => Self::Min(Optional::of(
                states.into_iter().map(|state| match state {
                    ScalarState::Min(value) => value,
                    _ => wrong(),
                }),
                0.0,
            )),
            ExactKind::Max => Self::Max(Optional::of(
                states.into_iter().map(|state| match state {
                    ScalarState::Max(value) => value,
                    _ => wrong(),
                }),
                0.0,
            )),
            ExactKind::Counter => Self::Counter(Optional::of(
                states.into_iter().map(|state| match state {
                    ScalarState::Counter(counter) => counter,
                    _ => wrong(),
                }),
                IncreaseAccumulator::new(0.0, 0, 0.0, 0),
            )),
            ExactKind::IRate => Self::LastTwoSamples(
                states
                    .into_iter()
                    .map(|state| match state {
                        ScalarState::LastTwoSamples(samples) => samples,
                        _ => wrong(),
                    })
                    .collect(),
            ),
            ExactKind::Last | ExactKind::LastOrStaleMarker => Self::LastSample(Optional::of(
                states.into_iter().map(|state| match state {
                    ScalarState::LastSample(sample) => sample,
                    _ => wrong(),
                }),
                (0, 0.0),
            )),
            ExactKind::Avg => Self::Avg(
                states
                    .into_iter()
                    .map(|state| match state {
                        ScalarState::Avg(average) => average.to_words(),
                        _ => wrong(),
                    })
                    .collect(),
            ),
            ExactKind::SumOfSquaredDeviations => Self::SumOfSquaredDeviations(
                states
                    .into_iter()
                    .map(|state| match state {
                        ScalarState::SumOfSquaredDeviations(moments) => moments,
                        _ => wrong(),
                    })
                    .collect(),
            ),
        }
    }

    /// Record `index`.
    pub(crate) fn get(&self, index: usize) -> ScalarState {
        match self {
            Self::Sum(records) => ScalarState::sum_from_words(records[index]),
            Self::Count(records) => ScalarState::Count(records[index]),
            Self::Min(records) => ScalarState::Min(records.get(index)),
            Self::Max(records) => ScalarState::Max(records.get(index)),
            Self::Counter(records) => ScalarState::Counter(records.get(index)),
            Self::LastTwoSamples(records) => ScalarState::LastTwoSamples(records[index]),
            Self::LastSample(records) => ScalarState::LastSample(records.get(index)),
            Self::Avg(records) => ScalarState::Avg(RunningAvg::from_words(records[index])),
            Self::SumOfSquaredDeviations(records) => {
                ScalarState::SumOfSquaredDeviations(records[index])
            }
            Self::Mapped(records) => records.get(index),
        }
    }

    /// The number of records.
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Sum(records) => records.len(),
            Self::Count(records) => records.len(),
            Self::Min(records) | Self::Max(records) => records.values.len(),
            Self::Counter(records) => records.values.len(),
            Self::LastTwoSamples(records) => records.len(),
            Self::LastSample(records) => records.values.len(),
            Self::Avg(records) => records.len(),
            Self::SumOfSquaredDeviations(records) => records.len(),
            Self::Mapped(records) => records.len(),
        }
    }

    /// The bytes the records hold.
    fn memory_bytes(&self) -> usize {
        match self {
            Self::Sum(records) => std::mem::size_of_val(&**records),
            Self::Count(records) => std::mem::size_of_val(&**records),
            Self::Min(records) | Self::Max(records) => records.memory_bytes(),
            Self::Counter(records) => records.memory_bytes(),
            Self::LastTwoSamples(records) => std::mem::size_of_val(&**records),
            Self::LastSample(records) => records.memory_bytes(),
            Self::Avg(records) => std::mem::size_of_val(&**records),
            Self::SumOfSquaredDeviations(records) => std::mem::size_of_val(&**records),
            // Held outside the run; `StateColumn::from_views` sizes them.
            Self::Mapped(_) => 0,
        }
    }
}

impl StateColumn {
    /// The column of kernel objects `states`, all of `family`. Not checked
    /// here: callers pass states their own kernel built for `family`, or
    /// states a batch validated (`Batch::try_new`).
    pub(crate) fn from_objects(family: FieldDataType, states: Vec<Arc<dyn AggregateCore>>) -> Self {
        let state_memory_bytes = objects_memory_bytes(states.iter());
        Self {
            family,
            storage: StateStorage::Objects(states),
            state_memory_bytes,
            held_outside_run: AtomicBool::new(false),
            objects_held_outside_run: None,
        }
    }

    /// The column of kernel objects `states` taken from other columns, each
    /// with whether something outside the run holds it, a bit the column
    /// keeps per object so later derivations read it too. Charged its
    /// pointer slots and bits, plus the states the run holds (built or
    /// copied by it); states held outside the run are shared by pointer,
    /// not charged again.
    pub(crate) fn from_objects_of(
        family: FieldDataType,
        states: Vec<(Arc<dyn AggregateCore>, bool)>,
    ) -> Self {
        let held = states
            .iter()
            .map(|(_, held_outside_run)| *held_outside_run)
            .collect::<Box<[bool]>>();
        let objects_held_outside_run = held.contains(&true).then_some(held);
        let state_memory_bytes = states.len() * std::mem::size_of::<Arc<dyn AggregateCore>>()
            + objects_held_outside_run
                .as_ref()
                .map_or(0, |held| held.len())
            + objects_memory_bytes(
                states
                    .iter()
                    .filter(|(_, held_outside_run)| !held_outside_run)
                    .map(|(state, _)| state),
            );
        Self {
            family,
            storage: StateStorage::Objects(states.into_iter().map(|(state, _)| state).collect()),
            state_memory_bytes,
            held_outside_run: AtomicBool::new(false),
            objects_held_outside_run,
        }
    }

    /// The column of exact records `states`, all of the exact `family`.
    pub(crate) fn from_exact(family: FieldDataType, states: Vec<ScalarState>) -> Self {
        let records = ExactRecords::of(&family, states);
        let state_memory_bytes = records.memory_bytes();
        Self {
            family,
            storage: StateStorage::Exact(records),
            state_memory_bytes,
            held_outside_run: AtomicBool::new(false),
            objects_held_outside_run: None,
        }
    }

    /// The sealed sketch `states` of `family`, as a stored window holds
    /// them: a family with a view layout (DDSketch, KLL, Count-Min) in that
    /// layout ([`Self::from_sealed_views`]), the layout the cost model
    /// prices a sealed state at; any other family as owned sketches, the
    /// form it is priced at, shrunk (no update or merge follows, so each
    /// state held only here drops the room it grew). A view holds only
    /// what a state retains, so a state copied into one is not shrunk. A
    /// chain's own windows, a query-time build and a level merged from
    /// narrower windows all seal here.
    pub(crate) fn sealed(family: FieldDataType, mut states: Vec<Arc<dyn AggregateCore>>) -> Self {
        Self::from_sealed_views(family.clone(), states.iter().cloned()).unwrap_or_else(|| {
            for state in &mut states {
                if let Some(owned) = Arc::get_mut(state) {
                    owned.shrink_to_fit();
                }
            }
            Self::from_objects(family, states)
        })
    }

    /// The sealed sketch `states` of `family`, stored in their view layout
    /// (the layout a stored window is priced at) in one buffer the run
    /// holds: charged the views, each padded to 8 bytes, and the column's
    /// 4-byte offsets. `None` for a family with no view layout, or a
    /// column over 4 GiB.
    pub(crate) fn from_sealed_views(
        family: FieldDataType,
        states: impl ExactSizeIterator<Item = Arc<dyn AggregateCore>>,
    ) -> Option<Self> {
        let kernel = MappedSketchKernel::of(&family)?;
        let views = states
            .map(|state| super::mapped_states::state_view_bytes(kernel, state.as_ref()))
            .collect::<Option<Vec<Vec<u8>>>>()?;
        let (sketches, state_memory_bytes) =
            MappedSketches::packed(kernel, views.iter().map(Vec::as_slice)).ok()?;
        Some(Self::stored_views(
            family,
            StateStorage::Mapped(sketches),
            state_memory_bytes,
        ))
    }

    /// The column of `family` states a runtime stored as view bytes
    /// ([`Self::view_bytes`]) and hands back over bytes it holds: state `i`
    /// at `bytes[offsets[i]..offsets[i + 1]]`, read where it lies (a buffer
    /// over a mapped file stays mapped). A sketch view must start 8-byte
    /// aligned and may end in zero padding; exact records lie back to back
    /// from the start of `bytes` (`offsets[i]` is `i` times the record's
    /// size). Each state is checked here, once. The run is not charged for
    /// the states (they are held outside it); their stored size is the
    /// bytes the offsets span plus the offsets. Fails with
    /// [`Error::Invalid`] for a family with no view layout
    /// ([`super::family_has_view_layout`]), offsets out of order or past
    /// `bytes`, or a state that is not a view of `family`.
    pub fn from_views(
        family: FieldDataType,
        bytes: arrow::buffer::Buffer,
        offsets: arrow::buffer::ScalarBuffer<u32>,
    ) -> Result<Self, Error> {
        let stored_bytes = match (offsets.first(), offsets.last()) {
            (Some(&first), Some(&last)) => last.saturating_sub(first) as usize,
            _ => 0,
        } + std::mem::size_of_val(&*offsets);
        let storage = match ViewLayout::of(&family) {
            Some(ViewLayout::Sketch(kernel)) => {
                StateStorage::Mapped(MappedSketches::over(kernel, bytes, offsets)?)
            }
            Some(ViewLayout::Record(kind)) => {
                // The family's parameters must be those of its kind.
                ExactAccumulator::new(family.clone(), false).map_err(Error::Invalid)?;
                StateStorage::Exact(ExactRecords::Mapped(MappedRecords::over(
                    kind, bytes, offsets,
                )?))
            }
            None => return Err(Error::Invalid(format!("{family:?} has no view layout"))),
        };
        Ok(Self::mapped_column(family, storage, stored_bytes))
    }

    /// The column of view-layout `storage` the run holds, charged
    /// `state_memory_bytes`.
    pub(crate) fn stored_views(
        family: FieldDataType,
        storage: StateStorage,
        state_memory_bytes: usize,
    ) -> Self {
        Self {
            family,
            storage,
            state_memory_bytes,
            held_outside_run: AtomicBool::new(false),
            objects_held_outside_run: None,
        }
    }

    /// The column of mapped `storage`: held outside any run, so charged
    /// nothing, with `state_memory_bytes` its stored size.
    pub(crate) fn mapped_column(
        family: FieldDataType,
        storage: StateStorage,
        state_memory_bytes: usize,
    ) -> Self {
        Self {
            family,
            storage,
            state_memory_bytes,
            held_outside_run: AtomicBool::new(true),
            objects_held_outside_run: None,
        }
    }

    /// The family and parameters of every state.
    pub(crate) fn family(&self) -> &FieldDataType {
        &self.family
    }

    /// How the states are stored.
    pub(crate) fn storage(&self) -> &StateStorage {
        &self.storage
    }

    /// The number of states.
    pub fn len(&self) -> usize {
        match &self.storage {
            StateStorage::Objects(states) => states.len(),
            StateStorage::Exact(states) => states.len(),
            StateStorage::Mapped(states) => states.len(),
        }
    }

    /// State `index` in its view layout, the bytes [`Self::from_views`]
    /// reads back: a sketch's `asap_sketchlib` view (read back, it must
    /// start at an 8-byte-aligned address), or an exact state's fixed
    /// record. Borrowed where the column already holds it in that layout,
    /// else written. `None` for a family with no view layout
    /// ([`super::family_has_view_layout`]) or a keyed exact state.
    pub fn view_bytes(&self, index: usize) -> Option<Cow<'_, [u8]>> {
        match &self.storage {
            StateStorage::Mapped(sketches) => Some(Cow::Borrowed(sketches.state_bytes(index))),
            StateStorage::Exact(ExactRecords::Mapped(records)) => {
                Some(Cow::Borrowed(records.record_bytes(index)))
            }
            StateStorage::Exact(records) => {
                Some(Cow::Owned(exact_record_bytes(&records.get(index))))
            }
            StateStorage::Objects(states) => {
                let state = states[index].as_ref();
                match ViewLayout::of(&self.family)? {
                    ViewLayout::Sketch(kernel) => state_view_bytes(kernel, state),
                    ViewLayout::Record(_) => state
                        .as_any()
                        .downcast_ref::<ExactAccumulator>()?
                        .scalar()
                        .map(exact_record_bytes),
                }
                .map(Cow::Owned)
            }
        }
    }

    /// Whether the column holds no state.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// State `index` as a kernel object. Shared for an object column; built
    /// from its record for an exact column.
    pub fn state(&self, index: usize) -> Arc<dyn AggregateCore> {
        match &self.storage {
            StateStorage::Objects(states) => states[index].clone(),
            StateStorage::Exact(states) => Arc::new(ExactAccumulator::from_scalar(
                self.family.clone(),
                states.get(index),
            )),
            StateStorage::Mapped(states) => states.accumulator(index, 0),
        }
    }

    /// Whether something outside any run holds these states.
    pub(crate) fn is_held_outside_run(&self) -> bool {
        self.held_outside_run.load(Ordering::Relaxed)
    }

    /// Whether something outside any run holds state `index`: every state
    /// of a column marked so (`true` for any index, the whole column being
    /// held outside), or that object of a derived column. For a derived
    /// column, an index past the column reads `false`, so its state is
    /// charged in full: a wrong index can overcharge, never undercharge.
    pub(crate) fn state_held_outside_run(&self, index: usize) -> bool {
        self.is_held_outside_run()
            || self
                .objects_held_outside_run
                .as_ref()
                .is_some_and(|held| held.get(index).copied().unwrap_or(false))
    }

    /// Records that something outside any run holds these states.
    pub(crate) fn mark_held_outside_run(&self) {
        self.held_outside_run.store(true, Ordering::Relaxed);
    }

    /// Memory a run that holds this column is charged for its states: none
    /// when something outside the run holds them, else
    /// [`Self::state_memory_bytes`].
    pub(crate) fn charged_state_bytes(&self) -> usize {
        if self.is_held_outside_run() {
            0
        } else {
            self.state_memory_bytes
        }
    }

    /// Memory the states hold, whoever holds them.
    pub fn state_memory_bytes(&self) -> usize {
        self.state_memory_bytes
    }
}

/// The memory kernel objects `states` hold: each one's own footprint, plus
/// each state shared by several of them (one Hydra grid) once.
fn objects_memory_bytes<'a>(states: impl Iterator<Item = &'a Arc<dyn AggregateCore>>) -> usize {
    let mut shared = std::collections::BTreeMap::new();
    let own = states
        .map(|state| {
            if let Some((id, bytes)) = state.shared_state() {
                shared.insert(id, bytes);
            }
            state.approx_memory_bytes()
        })
        .sum::<usize>();
    own + shared.values().sum::<usize>()
}

impl std::fmt::Debug for StateColumn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateColumn")
            .field("family", &self.family)
            .field("state_count", &self.len())
            .finish()
    }
}
