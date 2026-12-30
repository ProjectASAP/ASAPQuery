//! Folding a grouped aggregate's input into its groups' states, on one
//! thread or, split by group, on several ([`fold_by_group`]).
//!
//! Split, each input batch is cut into `P` pieces by a hash of its rows'
//! groups, and part `i` folds the `i`-th piece of every batch, in input
//! order, into states of its own. A group's rows all go to one part and
//! keep their order, so its state is the one a single thread builds: a sum
//! adds in the same order, a sketch sees the same items in the same order.
//! The parts' groups are disjoint and are joined at the end.
use super::*;
use crate::operators::group_table::GroupHasher;
use crate::runtime::{SharedValue, ThreadSlot};

/// The groups an aggregate has seen and their open states.
pub(super) trait OpenGroups: Send + Sized {
    /// The most rows [`Self::fold`] takes at once: memory is charged and
    /// cancellation seen after each fold.
    const ROWS_AT_ONCE: usize;

    fn fold(&mut self, rows: &Batch) -> Result<(), Error>;

    /// Adds `other`'s groups, none of which it has.
    fn append(&mut self, other: Self) -> Result<(), Error>;
}

/// Rows read before they are split and folded together. Memory for the
/// pieces is bounded by it, and idle threads are looked for again after it.
const WAVE_ROWS: usize = 1 << 18;
/// Fewer rows than this in all are folded on the run's own thread, which is
/// faster than starting another.
const MIN_SPLIT_ROWS: usize = 1 << 14;
/// The fewest rows per part in the first wave.
const MIN_ROWS_PER_PART: usize = 1 << 11;
/// The fewest rows per piece, on average: cutting and folding a piece has a
/// cost whatever its rows, so with smaller ones more threads are slower.
const MIN_ROWS_PER_PIECE: usize = 1 << 8;

/// Folds `input` into the groups of its columns `groups`. When `splittable`
/// (no two groups share state) and the run's aggregates may use several
/// threads ([`RunContext::with_aggregate_threads`]), a large input is split
/// by group. `new` makes the states of one of so many parts.
pub(super) async fn fold_by_group<G: OpenGroups>(
    mut input: Input<'_, Batch>,
    groups: &[usize],
    splittable: bool,
    context: &RunContext,
    new: impl Fn(usize) -> Result<G, Error>,
) -> Result<G, Error> {
    let mut wave = Vec::new();
    if let (true, false, Some((threads, slot))) =
        (splittable, groups.is_empty(), context.aggregate_threads())
    {
        wave = next_wave(&mut input, context).await?;
        let parts = part_count(&wave).min(threads);
        if parts > 1 {
            let parts = (0..parts)
                .map(|_| new(parts))
                .collect::<Result<_, Error>>()?;
            return fold_in_parts(input, wave, groups, (threads, slot), context, parts).await;
        }
    }
    let mut work = Cooperative::new(context);
    let mut states = new(1)?;
    for batch in wave {
        fold_batch(&mut states, &batch, &mut work).await?;
    }
    while let Some(batch) = input.next().await {
        fold_batch(&mut states, &*batch?, &mut work).await?;
    }
    Ok(states)
}

async fn fold_batch<G: OpenGroups>(
    states: &mut G,
    batch: &Batch,
    work: &mut Cooperative,
) -> Result<(), Error> {
    for rows in chunks_of(batch, G::ROWS_AT_ONCE) {
        states.fold(&rows)?;
        work.checkpoint_rows(rows.num_rows()).await?;
    }
    Ok(())
}

/// The next batches of `input`: about [`WAVE_ROWS`] rows, or a sixteenth of
/// the run's memory limit. Empty at the end of the input.
async fn next_wave(
    input: &mut Input<'_, Batch>,
    context: &RunContext,
) -> Result<Vec<SharedValue<Batch>>, Error> {
    let mut wave = Vec::new();
    let (mut rows, mut bytes) = (0, 0);
    while rows < WAVE_ROWS && bytes < context.max_bytes() / 16 {
        let Some(batch) = input.next().await else {
            break;
        };
        let batch = batch?;
        rows += batch.num_rows();
        bytes += batch.memory_bytes();
        wave.push(batch);
    }
    Ok(wave)
}

/// How many parts are worth splitting an input that starts with `wave`.
fn part_count(wave: &[SharedValue<Batch>]) -> usize {
    let rows: usize = wave.iter().map(|batch| batch.num_rows()).sum();
    if rows < MIN_SPLIT_ROWS {
        return 1;
    }
    (rows / MIN_ROWS_PER_PART).min(rows / wave.len() / MIN_ROWS_PER_PIECE)
}

/// `batch` cut into `parts` pieces by group, each in `batch`'s row order.
fn pieces(batch: &Batch, hasher: &GroupHasher<'_>, parts: usize) -> Result<Vec<Batch>, Error> {
    let mut rows_of: Vec<Vec<u32>> = vec![Vec::new(); parts];
    for (row, hash) in hasher.hashes(batch)?.into_iter().enumerate() {
        rows_of[(hash >> 32) as usize % parts].push(row as u32);
    }
    rows_of
        .into_iter()
        .map(|rows| batch.take(&UInt32Array::from(rows)))
        .collect()
}

/// Folds `wave` and the rest of `input` into `parts`, one task per part, on
/// up to `threads` threads, and joins the parts.
async fn fold_in_parts<G: OpenGroups>(
    mut input: Input<'_, Batch>,
    mut wave: Vec<SharedValue<Batch>>,
    groups: &[usize],
    (threads, slot): (usize, &ThreadSlot),
    context: &RunContext,
    mut parts: Vec<G>,
) -> Result<G, Error> {
    let mut work = Cooperative::new(context);
    let mut hasher = GroupHasher::new(groups, context);
    while !wave.is_empty() {
        let batches: Vec<&Batch> = wave.iter().map(|batch| &**batch).collect();
        let rows = batches.iter().map(|batch| batch.num_rows()).sum();
        // The pieces copy the wave's rows.
        let _pieces = context.reserve(batches.iter().map(|batch| batch.memory_bytes()).sum())?;
        let count = parts.len();
        let cut = slot
            .run_all(threads, batches, |batch| pieces(batch, &hasher, count))
            .into_iter()
            .collect::<Result<Vec<_>, Error>>()?;
        slot.run_all(
            threads,
            parts.iter_mut().enumerate().collect(),
            |(part, states)| {
                cut.iter()
                    .flat_map(|pieces| chunks_of(&pieces[part], G::ROWS_AT_ONCE))
                    .try_for_each(|rows| states.fold(&rows))
            },
        )
        .into_iter()
        .collect::<Result<(), Error>>()?;
        work.checkpoint_rows(rows).await?;
        wave = next_wave(&mut input, context).await?;
        hasher.drop_unused_dictionaries();
    }
    drop(hasher);
    let mut parts = parts.into_iter();
    let mut joined = parts.next().expect("at least one part");
    for part in parts {
        joined.append(part)?;
    }
    Ok(joined)
}
