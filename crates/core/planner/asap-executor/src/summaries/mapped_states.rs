//! Summary states held in their view layout, read in place instead of
//! being rebuilt as objects: a sealed sketch column
//! ([`super::StateColumn::from_sealed_views`]), the columns joined from such
//! columns, and states a runtime stored and hands back over its own bytes
//! ([`super::StateColumn::from_views`]). A merge folds each sketch into the
//! run's accumulator through `asap_sketchlib`'s read-only views.
//!
//! The bytes of state `i` are `bytes[offsets[i]..offsets[i + 1]]`, in a
//! state's view layout ([`super::StateColumn::view_bytes`]):
//! `asap_sketchlib`'s for DDSketch, KLL and Count-Min, each view starting
//! 8-byte aligned ([`MappedSketches`]), and a fixed little-endian record for
//! each exact family ([`MappedRecords`]). Other families have no view
//! layout; their states stay objects.
//!
//! These layouts, and the JSON of the state objects, are stored state
//! format [`STATE_FORMAT_VERSION`]: bump it whenever a state's bytes or JSON
//! change meaning (a word or field added, removed, reordered or read
//! differently, even at the same size), so stores holding states of the
//! older format refuse them instead of misreading them.

use crate::summaries::float_reductions::{Moments, RunningAvg};
use crate::summaries::summary_kernels::exact::{ScalarState, SUM_INTEGER, SUM_SEEN};
use crate::summaries::summary_kernels::increase::IncreaseAccumulator;
use crate::summaries::summary_kernels::{
    CountMinSketchAccumulator, DDSketchAccumulator, DatasketchesKLLAccumulator,
};
use crate::values::{AggregateCore, Error};
use arrow::buffer::{Buffer, ScalarBuffer};
use asap_sketchlib::{CountMinF64View, DdSketchView, KllView};
use planner_types::ir::schema::FieldDataType;
#[cfg(doc)]
use planner_types::plan::materialized_view::STATE_FORMAT_VERSION;
use planner_types::summary_type::{ExactKind, SketchAlgorithm, SketchStatistic};
use std::sync::Arc;

/// Which sketch kernel a mapped column's states belong to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MappedSketchKernel {
    DDSketch,
    Kll,
    CountMin,
}

impl MappedSketchKernel {
    /// The kernel of a sketch column of `family`; `None` for a family with
    /// no sketch view layout.
    pub(crate) fn of(family: &FieldDataType) -> Option<Self> {
        match family {
            FieldDataType::Sketch(SketchAlgorithm::DDSketch) => Some(Self::DDSketch),
            FieldDataType::Sketch(SketchAlgorithm::KLL) => Some(Self::Kll),
            FieldDataType::Sketch(SketchAlgorithm::CountMinSketch) => Some(Self::CountMin),
            _ => None,
        }
    }
}

/// The view layout of a family's states: a sketch view, or an exact record.
pub(crate) enum ViewLayout {
    Sketch(MappedSketchKernel),
    Record(ExactKind),
}

impl ViewLayout {
    /// `None` for a family with no view layout.
    pub(crate) fn of(family: &FieldDataType) -> Option<Self> {
        match family {
            FieldDataType::ExactAggregate(kind, _) => Some(Self::Record(*kind)),
            family => MappedSketchKernel::of(family).map(Self::Sketch),
        }
    }
}

/// Whether states of `family` have a view layout, so a column of them can
/// be written as view bytes ([`super::StateColumn::view_bytes`]) and read
/// back in place ([`super::StateColumn::from_views`]): DDSketch, KLL,
/// Count-Min and every exact family.
pub fn family_has_view_layout(family: &FieldDataType) -> bool {
    ViewLayout::of(family).is_some()
}

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

/// One buffer of states: state `i` at
/// `bytes[offsets[i]..offsets[i + 1]]`.
struct MappedPart {
    bytes: Buffer,
    offsets: ScalarBuffer<u32>,
}

impl MappedPart {
    fn state(&self, index: usize) -> &[u8] {
        &self.bytes[self.offsets[index] as usize..self.offsets[index + 1] as usize]
    }
}

/// Checks `offsets` over `bytes`: at least one, ascending, within `bytes`.
fn check_offsets(bytes: &Buffer, offsets: &ScalarBuffer<u32>) -> Result<(), Error> {
    if offsets.is_empty() {
        return Err(invalid("view offsets need the end offset"));
    }
    if offsets.windows(2).any(|pair| pair[0] > pair[1])
        || offsets
            .last()
            .is_some_and(|&end| end as usize > bytes.len())
    {
        return Err(invalid("view offsets descend or run past the bytes"));
    }
    Ok(())
}

/// Checks that every state of `part` is a `kernel` view, so the reads below
/// cannot fail.
fn check_views(kernel: MappedSketchKernel, part: &MappedPart) -> Result<(), Error> {
    for index in 0..part.offsets.len() - 1 {
        let view = part.state(index);
        match kernel {
            MappedSketchKernel::DDSketch => DdSketchView::from_bytes(view).map(|_| ()),
            MappedSketchKernel::Kll => KllView::from_bytes(view).map(|_| ()),
            MappedSketchKernel::CountMin => CountMinF64View::from_bytes(view).map(|_| ()),
        }
        .map_err(|e| invalid(format!("state {index}: {e}")))?;
    }
    Ok(())
}

/// Mapped sketch states, possibly from several buffers (a column joined
/// from several mapped columns keeps pointing at their buffers).
pub struct MappedSketches {
    kernel: MappedSketchKernel,
    parts: Vec<Arc<MappedPart>>,
    /// State `i` is `parts[p].state(s)` for `states[i] == (p, s)`; `None`:
    /// one part, state `i` is its state `i`.
    states: Option<Vec<(u32, u32)>>,
}

impl std::fmt::Debug for MappedSketches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MappedSketches")
            .field("kernel", &self.kernel)
            .field("states", &self.len())
            .finish()
    }
}

impl MappedSketches {
    pub(crate) fn kernel(&self) -> MappedSketchKernel {
        self.kernel
    }

    /// The number of states.
    pub(crate) fn len(&self) -> usize {
        match &self.states {
            Some(states) => states.len(),
            None => self.parts[0].offsets.len() - 1,
        }
    }

    /// State `index`'s view bytes, where they lie.
    pub(crate) fn state_bytes(&self, index: usize) -> &[u8] {
        match &self.states {
            Some(states) => {
                let (part, state) = states[index];
                self.parts[part as usize].state(state as usize)
            }
            None => self.parts[0].state(index),
        }
    }

    /// The mapped bytes of state `index`'s view, for sharing it into
    /// another column ([`Self::gather`]).
    fn locate(&self, index: usize) -> (&Arc<MappedPart>, u32) {
        match &self.states {
            Some(states) => {
                let (part, state) = states[index];
                (&self.parts[part as usize], state)
            }
            None => (&self.parts[0], index as u32),
        }
    }

    /// The column of `selected` states (column, index), each still read
    /// where it is mapped: joining mapped columns copies no state.
    pub(crate) fn gather<'c>(
        kernel: MappedSketchKernel,
        selected: impl Iterator<Item = (&'c MappedSketches, usize)>,
    ) -> Self {
        let mut parts: Vec<Arc<MappedPart>> = Vec::new();
        let mut states = Vec::new();
        for (column, index) in selected {
            let (part, state) = column.locate(index);
            let at = match parts.iter().position(|p| Arc::ptr_eq(p, part)) {
                Some(at) => at,
                None => {
                    parts.push(part.clone());
                    parts.len() - 1
                }
            };
            states.push((at as u32, state));
        }
        Self {
            kernel,
            parts,
            states: Some(states),
        }
    }

    /// The `kernel` views at `offsets` over `bytes`, which something
    /// outside the run holds, read where they lie. Each view is checked
    /// here (in range, 8-byte aligned, a `kernel` view), so reading it
    /// later cannot fail.
    pub(crate) fn over(
        kernel: MappedSketchKernel,
        bytes: Buffer,
        offsets: ScalarBuffer<u32>,
    ) -> Result<Self, Error> {
        check_offsets(&bytes, &offsets)?;
        let part = MappedPart { bytes, offsets };
        check_views(kernel, &part)?;
        Ok(Self {
            kernel,
            parts: vec![Arc::new(part)],
            states: None,
        })
    }

    /// The column of `selected` states (column, index), their bytes copied
    /// into one new buffer of exactly their size ([`Self::packed`]): what a
    /// run holds for states it keeps without the rest of their source
    /// buffers.
    pub(crate) fn copied<'c>(
        kernel: MappedSketchKernel,
        selected: impl Iterator<Item = (&'c MappedSketches, usize)>,
    ) -> Result<(Self, usize), Error> {
        let selected: Vec<&[u8]> = selected
            .map(|(column, index)| column.state_bytes(index))
            .collect();
        Self::packed(kernel, selected.iter().copied())
    }

    /// The `kernel` views `views` (each as `to_view_bytes` writes it)
    /// packed into one buffer of 8-byte words the run holds, each view
    /// starting at a word boundary, and the bytes that buffer and its
    /// 4-byte offsets take. Fails over 4 GiB, past what `u32` offsets
    /// address.
    pub(crate) fn packed<'a>(
        kernel: MappedSketchKernel,
        views: impl ExactSizeIterator<Item = &'a [u8]> + Clone,
    ) -> Result<(Self, usize), Error> {
        let words_len: usize = views.clone().map(|view| view.len().div_ceil(8)).sum();
        if words_len * 8 > u32::MAX as usize {
            return Err(invalid("a column of views over 4 GiB"));
        }
        // One allocation of exactly the views' words, so the charge is
        // what the run holds.
        let mut words = Vec::with_capacity(words_len);
        let mut offsets = Vec::with_capacity(views.len() + 1);
        offsets.push(0u32);
        for view in views {
            for chunk in view.chunks(8) {
                let mut bytes = [0u8; 8];
                bytes[..chunk.len()].copy_from_slice(chunk);
                words.push(u64::from_le_bytes(bytes));
            }
            offsets.push((words.len() * 8) as u32);
        }
        debug_assert_eq!(words.len(), words_len);
        let charged = words.capacity() * 8 + offsets.capacity() * 4;
        let part = MappedPart {
            bytes: Buffer::from(words),
            offsets: ScalarBuffer::from(offsets),
        };
        // Views written by `to_view_bytes` read back; every read below
        // expects them to.
        debug_assert!(check_views(kernel, &part).is_ok());
        Ok((
            Self {
                kernel,
                parts: vec![Arc::new(part)],
                states: None,
            },
            charged,
        ))
    }

    /// Sketch state `index` as an owned kernel object, an accumulator to
    /// merge further states into; a KLL accumulator's compaction coin is
    /// seeded with `seed`, so a merge is reproducible.
    pub(crate) fn accumulator(&self, index: usize, seed: u64) -> Arc<dyn AggregateCore> {
        let bytes = self.state_bytes(index);
        match self.kernel {
            MappedSketchKernel::DDSketch => Arc::new(DDSketchAccumulator {
                inner: DdSketchView::from_bytes(bytes)
                    .expect("a view `to_view_bytes` wrote")
                    .to_owned_sketch(),
            }),
            MappedSketchKernel::Kll => Arc::new(DatasketchesKLLAccumulator {
                inner: KllView::from_bytes(bytes)
                    .expect("a view `to_view_bytes` wrote")
                    .to_owned_sketch(seed),
            }),
            MappedSketchKernel::CountMin => Arc::new(CountMinSketchAccumulator {
                inner: CountMinF64View::from_bytes(bytes)
                    .expect("a view `to_view_bytes` wrote")
                    .to_owned_sketch(),
            }),
        }
    }

    /// `statistic` of state `index`, read on its view as the owned
    /// accumulator's `estimate` answers it, with no owned sketch built: a
    /// DDSketch's or KLL's quantile (`None` for an empty state), a
    /// Count-Min's total. Fails for a statistic its family does not answer
    /// or a quantile outside [0, 1].
    pub(crate) fn estimate(
        &self,
        index: usize,
        statistic: &SketchStatistic,
    ) -> Result<Option<f64>, String> {
        const WRITTEN: &str = "a view `to_view_bytes` wrote";
        let bytes = self.state_bytes(index);
        match (self.kernel, statistic) {
            (MappedSketchKernel::DDSketch, SketchStatistic::Quantile { q }) => {
                DdSketchView::from_bytes(bytes)
                    .expect(WRITTEN)
                    .quantile_interpolated(*q)
            }
            (MappedSketchKernel::Kll, SketchStatistic::Quantile { q }) => {
                let view = KllView::from_bytes(bytes).expect(WRITTEN);
                match (view.count(), (0.0..=1.0).contains(q)) {
                    (0, _) => Ok(None),
                    (_, true) => Ok(Some(
                        crate::summaries::summary_kernels::datasketches_kll::unsigned_nan(
                            view.quantile(*q),
                        ),
                    )),
                    (_, false) => Err("quantile must be in [0, 1]".into()),
                }
            }
            (MappedSketchKernel::CountMin, SketchStatistic::PointCount { value: None, .. }) => Ok(
                Some(CountMinF64View::from_bytes(bytes).expect(WRITTEN).total()),
            ),
            (kernel, statistic) => Err(format!("{kernel:?} does not answer {statistic:?}")),
        }
    }

    /// The bytes state `index`'s view reads, an upper bound on what
    /// merging it can add to an accumulator.
    pub(crate) fn state_len(&self, index: usize) -> usize {
        self.state_bytes(index).len()
    }

    /// Folds sketch state `index` into `accumulator` in place, reading the
    /// state where it is stored. Fails when the accumulator is of another
    /// kernel or shape (as merging two owned states would).
    pub(crate) fn merge_into(
        &self,
        index: usize,
        accumulator: &mut dyn AggregateCore,
    ) -> Result<(), Error> {
        let bytes = self.state_bytes(index);
        let any = accumulator.as_any_mut();
        let merged = match self.kernel {
            MappedSketchKernel::DDSketch => any
                .downcast_mut::<DDSketchAccumulator>()
                .ok_or_else(|| invalid("DDSketch merges only with DDSketch"))?
                .inner
                .merge_view(
                    &DdSketchView::from_bytes(bytes).expect("a view `to_view_bytes` wrote"),
                ),
            MappedSketchKernel::Kll => any
                .downcast_mut::<DatasketchesKLLAccumulator>()
                .ok_or_else(|| invalid("KLL merges only with KLL"))?
                .inner
                .merge_view(&KllView::from_bytes(bytes).expect("a view `to_view_bytes` wrote")),
            MappedSketchKernel::CountMin => any
                .downcast_mut::<CountMinSketchAccumulator>()
                .ok_or_else(|| invalid("Count-Min Sketch merges only with Count-Min Sketch"))?
                .inner
                .merge_view(
                    &CountMinF64View::from_bytes(bytes).expect("a view `to_view_bytes` wrote"),
                ),
        };
        merged.map_err(|e| Error::Operator(e.to_string()))
    }
}

/// A `kernel` sketch state's bytes in its view layout (8-byte aligned once
/// placed at an 8-byte boundary); `None` when `state` is not of `kernel`,
/// so a column's views are all of its own kernel.
pub(crate) fn state_view_bytes(
    kernel: MappedSketchKernel,
    state: &dyn AggregateCore,
) -> Option<Vec<u8>> {
    let any = state.as_any();
    match kernel {
        MappedSketchKernel::DDSketch => any
            .downcast_ref::<DDSketchAccumulator>()
            .map(|dd| dd.inner.to_view_bytes()),
        MappedSketchKernel::Kll => any
            .downcast_ref::<DatasketchesKLLAccumulator>()
            .map(|kll| kll.inner.to_view_bytes()),
        MappedSketchKernel::CountMin => any
            .downcast_ref::<CountMinSketchAccumulator>()
            .map(|cms| cms.inner.to_view_bytes()),
    }
}

/// The record of an exact state: little-endian 8-byte words. A presence
/// word is 0 or 1; the words of an absent part are zero.
///
/// | kind | words |
/// |---|---|
/// | SUM | `sum`, `compensation` (f64), or once it holds only Int64 values `integer_sum` (i128, low word first); flags word (bit 0: a value was added; bit 1: the first two words are `integer_sum`) |
/// | COUNT | `count` (u64) |
/// | MIN, MAX | presence word, `value` (f64) |
/// | counter (rate, increase) | presence word, `starting_value` (f64), `starting_timestamp` (i64), `last_seen_value` (f64), `last_seen_timestamp` (i64), `reset_correction` (f64), `sample_count` (u64) |
/// | irate | twice (older first): presence word, `timestamp` (i64), `value` (f64) |
/// | last | presence word, `timestamp` (i64), `value` (f64) |
/// | avg | `sum`, or once incremental `mean` (f64), `compensation` (f64), `count` (u64; top bit: the mean is incremental) |
/// | sum of squared deviations | `count` (u64), `mean`, `sum_squared_deviations` (f64) |
///
/// A counter's sixth word is its reset correction, the sum of the values
/// before its resets (state format 2; in format 1 it held the counter's
/// whole increase). A SUM's flags word and integer sum are state format 3
/// (in format 2 the word was a presence word and an Int64 value was added
/// to the Float64 sum). Changing what any word means bumps
/// [`STATE_FORMAT_VERSION`].
pub(crate) fn exact_record_bytes(record: &ScalarState) -> Vec<u8> {
    let mut out = Vec::with_capacity(56);
    let mut word = |value: u64| out.extend_from_slice(&value.to_le_bytes());
    match record {
        ScalarState::Sum { .. } => {
            for sum_word in record.sum_to_words().expect("a SUM state") {
                word(sum_word);
            }
        }
        ScalarState::Count(count) => word(*count),
        ScalarState::Min(value) | ScalarState::Max(value) => {
            word(u64::from(value.is_some()));
            word(value.unwrap_or(0.0).to_bits());
        }
        ScalarState::Counter(counter) => {
            word(u64::from(counter.is_some()));
            let c = counter
                .clone()
                .unwrap_or_else(|| IncreaseAccumulator::new(0.0, 0, 0.0, 0));
            word(c.starting_value.to_bits());
            word(c.starting_timestamp as u64);
            word(c.last_seen_value.to_bits());
            word(c.last_seen_timestamp as u64);
            word(c.reset_correction.to_bits());
            word(c.sample_count);
        }
        ScalarState::LastTwoSamples(samples) => {
            for sample in samples {
                word(u64::from(sample.is_some()));
                let (time, value) = sample.unwrap_or((0, 0.0));
                word(time as u64);
                word(value.to_bits());
            }
        }
        ScalarState::LastSample(sample) => {
            word(u64::from(sample.is_some()));
            let (time, value) = sample.unwrap_or((0, 0.0));
            word(time as u64);
            word(value.to_bits());
        }
        ScalarState::Avg(average) => {
            let (value, compensation, count) = average.to_words();
            word(value.to_bits());
            word(compensation.to_bits());
            word(count);
        }
        ScalarState::SumOfSquaredDeviations(moments) => {
            word(moments.count);
            word(moments.mean.to_bits());
            word(moments.sum_squared_deviations.to_bits());
        }
    }
    out
}

/// The size in bytes of an exact kind's record ([`exact_record_bytes`]).
fn record_size(kind: ExactKind) -> usize {
    match kind {
        ExactKind::Sum => 24,
        ExactKind::Count => 8,
        ExactKind::Min | ExactKind::Max => 16,
        ExactKind::Counter => 56,
        ExactKind::IRate => 48,
        ExactKind::Last | ExactKind::LastOrStaleMarker => 24,
        ExactKind::Avg => 24,
        ExactKind::SumOfSquaredDeviations => 24,
    }
}

/// The byte offsets of a record's presence words, each 0 or 1.
fn presence_offsets(kind: ExactKind) -> &'static [usize] {
    match kind {
        // A SUM's last word is a flags word ([`exact_record_bytes`]).
        ExactKind::Sum | ExactKind::Count => &[],
        ExactKind::Avg => &[],
        // Empty: a count of 0.
        ExactKind::SumOfSquaredDeviations => &[],
        ExactKind::Min
        | ExactKind::Max
        | ExactKind::Counter
        | ExactKind::Last
        | ExactKind::LastOrStaleMarker => &[0],
        ExactKind::IRate => &[0, 24],
    }
}

fn u64_at(record: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(record[at..at + 8].try_into().expect("8 bytes"))
}

fn f64_at(record: &[u8], at: usize) -> f64 {
    f64::from_bits(u64_at(record, at))
}

fn i64_at(record: &[u8], at: usize) -> i64 {
    u64_at(record, at) as i64
}

/// Exact records of one kind ([`exact_record_bytes`]) back to back in bytes
/// something outside the run holds, read where they lie.
pub(crate) struct MappedRecords {
    kind: ExactKind,
    bytes: Buffer,
}

impl MappedRecords {
    /// The `kind` records at `offsets` over `bytes`: record `i` must start
    /// at `i` times its kind's size, and each presence word be 0 or 1.
    pub(crate) fn over(
        kind: ExactKind,
        bytes: Buffer,
        offsets: ScalarBuffer<u32>,
    ) -> Result<Self, Error> {
        check_offsets(&bytes, &offsets)?;
        let size = record_size(kind);
        if offsets
            .iter()
            .enumerate()
            .any(|(i, &offset)| offset as usize != i * size)
        {
            return Err(invalid(format!(
                "{kind:?} records are not {size} bytes each"
            )));
        }
        let bytes = bytes.slice_with_length(0, (offsets.len() - 1) * size);
        if let Some(index) = bytes.chunks_exact(size).position(|record| {
            presence_offsets(kind)
                .iter()
                .any(|&at| u64_at(record, at) > 1)
                || kind == ExactKind::Sum && u64_at(record, 16) > SUM_SEEN | SUM_INTEGER
        }) {
            return Err(invalid(format!("{kind:?} record {index} is malformed")));
        }
        Ok(Self { kind, bytes })
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len() / record_size(self.kind)
    }

    /// Record `index`'s bytes, where they lie.
    pub(crate) fn record_bytes(&self, index: usize) -> &[u8] {
        let size = record_size(self.kind);
        &self.bytes[index * size..(index + 1) * size]
    }

    /// Record `index`.
    pub(crate) fn get(&self, index: usize) -> ScalarState {
        let record = self.record_bytes(index);
        let present = |at: usize| u64_at(record, at) == 1;
        match self.kind {
            ExactKind::Sum => ScalarState::sum_from_words([
                u64_at(record, 0),
                u64_at(record, 8),
                u64_at(record, 16),
            ]),
            ExactKind::Count => ScalarState::Count(u64_at(record, 0)),
            ExactKind::Min => ScalarState::Min(present(0).then(|| f64_at(record, 8))),
            ExactKind::Max => ScalarState::Max(present(0).then(|| f64_at(record, 8))),
            ExactKind::Counter => ScalarState::Counter(present(0).then(|| IncreaseAccumulator {
                starting_value: f64_at(record, 8),
                starting_timestamp: i64_at(record, 16),
                last_seen_value: f64_at(record, 24),
                last_seen_timestamp: i64_at(record, 32),
                reset_correction: f64_at(record, 40),
                sample_count: u64_at(record, 48),
            })),
            ExactKind::IRate => {
                let sample = |at: usize| {
                    present(at).then(|| (i64_at(record, at + 8), f64_at(record, at + 16)))
                };
                ScalarState::LastTwoSamples([sample(0), sample(24)])
            }
            ExactKind::Last | ExactKind::LastOrStaleMarker => {
                ScalarState::LastSample(present(0).then(|| (i64_at(record, 8), f64_at(record, 16))))
            }
            ExactKind::Avg => ScalarState::Avg(RunningAvg::from_words((
                f64_at(record, 0),
                f64_at(record, 8),
                u64_at(record, 16),
            ))),
            ExactKind::SumOfSquaredDeviations => ScalarState::SumOfSquaredDeviations(Moments {
                count: u64_at(record, 0),
                mean: f64_at(record, 8),
                sum_squared_deviations: f64_at(record, 16),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    //! A state read back from its view layout is the state written.
    use super::*;
    use crate::summaries::state_column::StateStorage;
    use crate::summaries::state_column_updater::StateColumnUpdater;
    use planner_types::summary_type::SketchParams;

    /// A sealed KLL read in place answers a NaN as `f64::NAN`, whatever sign
    /// ranked it (below every number here, PromQL's order), as the owned
    /// sketch does, so no comparison downstream sees the sign.
    #[test]
    fn a_kll_view_reads_a_nan_back_without_its_sign() {
        let family = FieldDataType::Sketch(SketchAlgorithm::KLL);
        let mut updater =
            StateColumnUpdater::new(&family, Some(&SketchParams::Kll { k: 200 })).unwrap();
        updater.ensure_groups(1).unwrap();
        for value in [
            crate::summaries::summary_kernels::datasketches_kll::ranked_nan(false),
            1.0,
            2.0,
        ] {
            updater.update(0, value, 0).unwrap();
        }
        let column = updater.seal();
        let StateStorage::Mapped(mapped) = column.storage() else {
            panic!("a sealed KLL column is held in its view layout")
        };
        let rank_0 = mapped
            .estimate(0, &SketchStatistic::Quantile { q: 0.0 })
            .unwrap()
            .unwrap();
        assert!(rank_0.is_nan() && rank_0.is_sign_positive());
    }

    /// Every exact kind's record, present and absent, is its kind's size
    /// and reads back as the state it was written from.
    #[test]
    fn exact_records_read_back_as_written() {
        let counter = IncreaseAccumulator::new(3.0, 1_000, 10.5, 9_000);
        // Means that `add` and `merge` build once a sum would overflow.
        let mut added_past_overflow = RunningAvg::default();
        for _ in 0..3 {
            added_past_overflow.add(1e308);
        }
        assert!(added_past_overflow.incremental);
        let mut sum_near_max = RunningAvg::default();
        sum_near_max.add(1e308);
        let merged_past_overflow = sum_near_max.merge(&sum_near_max);
        assert!(merged_past_overflow.incremental);
        let cases = [
            (
                ExactKind::Sum,
                vec![
                    ScalarState::Sum {
                        sum: 7.25,
                        compensation: -1e-17,
                        integer_sum: 0,
                        seen: true,
                    },
                    ScalarState::Sum {
                        sum: 0.0,
                        compensation: 0.0,
                        integer_sum: i128::from(i64::MAX) * 3 + 1,
                        seen: true,
                    },
                    ScalarState::Sum {
                        sum: 0.0,
                        compensation: 0.0,
                        integer_sum: -1,
                        seen: true,
                    },
                    ScalarState::Sum {
                        sum: 0.0,
                        compensation: 0.0,
                        integer_sum: 0,
                        seen: false,
                    },
                ],
            ),
            (
                ExactKind::Count,
                vec![ScalarState::Count(42), ScalarState::Count(0)],
            ),
            (
                ExactKind::Min,
                vec![ScalarState::Min(Some(-2.5)), ScalarState::Min(None)],
            ),
            (
                ExactKind::Max,
                vec![ScalarState::Max(Some(f64::NAN)), ScalarState::Max(None)],
            ),
            (
                ExactKind::Counter,
                vec![
                    ScalarState::Counter(Some(counter)),
                    ScalarState::Counter(None),
                ],
            ),
            (
                ExactKind::IRate,
                vec![
                    ScalarState::LastTwoSamples([Some((1_000, 1.0)), Some((2_000, 4.0))]),
                    ScalarState::LastTwoSamples([None, Some((-5, 0.5))]),
                    ScalarState::LastTwoSamples([None, None]),
                ],
            ),
            (
                ExactKind::Last,
                vec![
                    ScalarState::LastSample(Some((2_000, 4.0))),
                    ScalarState::LastSample(None),
                ],
            ),
            (
                ExactKind::LastOrStaleMarker,
                vec![
                    ScalarState::LastSample(Some((
                        2_000,
                        f64::from_bits(crate::values::STALE_MARKER),
                    ))),
                    ScalarState::LastSample(None),
                ],
            ),
            (
                ExactKind::Avg,
                vec![
                    ScalarState::Avg(RunningAvg {
                        sum: 1e16,
                        compensation: 1.0,
                        count: 3,
                        ..RunningAvg::default()
                    }),
                    ScalarState::Avg(RunningAvg {
                        compensation: 0.5,
                        mean: 1e308,
                        count: 4,
                        incremental: true,
                        ..RunningAvg::default()
                    }),
                    ScalarState::Avg(added_past_overflow),
                    ScalarState::Avg(merged_past_overflow),
                    ScalarState::Avg(RunningAvg::default()),
                ],
            ),
            (
                ExactKind::SumOfSquaredDeviations,
                vec![
                    ScalarState::SumOfSquaredDeviations(Moments {
                        count: 3,
                        mean: 7.0 / 3.0,
                        sum_squared_deviations: 14.0 / 3.0,
                    }),
                    ScalarState::SumOfSquaredDeviations(Moments {
                        count: 2,
                        mean: f64::NAN,
                        sum_squared_deviations: f64::NAN,
                    }),
                    ScalarState::SumOfSquaredDeviations(Moments::default()),
                ],
            ),
        ];
        for (kind, states) in cases {
            let records: Vec<Vec<u8>> = states.iter().map(exact_record_bytes).collect();
            assert!(
                records.iter().all(|r| r.len() == record_size(kind)),
                "{kind:?}"
            );
            let offsets: Vec<u32> = (0..=records.len())
                .map(|i| (i * record_size(kind)) as u32)
                .collect();
            let mapped = MappedRecords::over(
                kind,
                Buffer::from_vec(records.concat()),
                ScalarBuffer::from(offsets),
            )
            .unwrap();
            assert_eq!(mapped.len(), states.len());
            for (index, state) in states.iter().enumerate() {
                // Field by field (Debug, so a NaN compares equal to itself):
                // the state read back is the state written, not only its value.
                assert_eq!(format!("{:?}", mapped.get(index)), format!("{state:?}"));
                // Bit-equal, so a NaN compares equal to itself.
                assert_eq!(
                    exact_record_bytes(&mapped.get(index)),
                    records[index],
                    "{kind:?} {state:?}"
                );
                assert_eq!(mapped.record_bytes(index), &records[index][..]);
            }
        }
    }
}
