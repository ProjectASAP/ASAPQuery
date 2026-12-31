//! The coordinator's side of collector states (§8): each arrived state
//! applied to its `(view, series, window)`'s state sequences, staged until
//! its window commits, merged late into a closed window still kept, or
//! held for its base; and the state sequences of each committed window.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_executor::AggregateCore;
use asap_self_instrumentation::Metrics;
use asap_storage_engine::Series;
use smallvec::{smallvec, SmallVec};

use super::{outcome, reject, CollectorStateIngestReport};
use crate::ingestion::{ClockReading, ClosedWindow, Ingestion, KeptWindows};
use asap_self_instrumentation::LogLimiter;

/// One state that passed the checks, for the coordinator to stage.
pub(crate) struct ArrivedState {
    pub group: usize,
    pub node_id: PhysicalASAPNodeId,
    pub series: &'static Series,
    pub end_ms: i64,
    /// The collector instance that sent it.
    pub collector_instance_id: u64,
    /// Its place in its state sequence: 0 for a full, else a delta onto
    /// record `sequence - 1`.
    pub sequence: u64,
    pub state: Arc<dyn AggregateCore>,
    /// The length of its encoded state, in bytes: what it counts, while
    /// held, against [`MAX_HELD_BYTES`].
    pub encoded_state_len_bytes: usize,
}

/// How far one state sequence of a `(view, series, window)` is applied: a
/// collector instance's records of it, applied through `last_sequence`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub(crate) struct AppliedSequence {
    collector_instance_id: u64,
    last_sequence: u64,
}

/// A `(view, series, window)`'s state sequences: almost always one, held
/// inline.
pub(super) type StateSequences = SmallVec<[AppliedSequence; 1]>;

/// What a record does to its `(view, series, window)`'s state sequences.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Applies {
    /// A full of a new instance id, or a delta onto its state sequence's last applied
    /// record: its state is merged in.
    Merged,
    /// Its `(instance id, sequence)` was applied already.
    Duplicate,
    /// A delta past its state sequence's next record, or of an instance id with no
    /// state sequence yet: its base has not come, so it waits for it.
    Ahead,
}

impl ArrivedState {
    /// What it counts against [`MAX_HELD_BYTES`] while held.
    fn held_bytes(&self) -> usize {
        self.encoded_state_len_bytes + HELD_RECORD_BYTES
    }

    /// Applies this record to `state_sequences` (the series' state sequences in its
    /// window), §8's receiver rules.
    fn apply_to(&self, state_sequences: &mut StateSequences) -> Applies {
        match state_sequences
            .iter_mut()
            .find(|applied| applied.collector_instance_id == self.collector_instance_id)
        {
            Some(state_sequence) if self.sequence <= state_sequence.last_sequence => {
                Applies::Duplicate
            }
            Some(state_sequence) => match self.sequence.checked_sub(1) {
                Some(base_sequence) if base_sequence == state_sequence.last_sequence => {
                    state_sequence.last_sequence = self.sequence;
                    Applies::Merged
                }
                _ => Applies::Ahead,
            },
            None => match self.sequence.checked_sub(1) {
                None => {
                    let state_sequence = AppliedSequence {
                        collector_instance_id: self.collector_instance_id,
                        last_sequence: self.sequence,
                    };
                    state_sequences.push(state_sequence);
                    Applies::Merged
                }
                Some(_) => Applies::Ahead,
            },
        }
    }

    /// Where it is held while it waits for its base.
    fn held_key(&self) -> HeldKey {
        (
            self.group,
            self.end_ms,
            self.series.id,
            self.collector_instance_id,
        )
    }
}

/// A held record's state sequence: `(group, window end, series id, instance id)`.
type HeldKey = (usize, i64, u32, u64);

/// The held keys of window `(group, end_ms)`.
fn held_keys_of((group, end_ms): (usize, i64)) -> std::ops::RangeInclusive<HeldKey> {
    (group, end_ms, 0, 0)..=(group, end_ms, u32::MAX, u64::MAX)
}

/// The most bytes the records held for their bases count, over every
/// collector instance together: each its encoded state plus
/// [`HELD_RECORD_BYTES`]. 64 MiB holds over 20,000 DDSketch α 0.05
/// records (a state takes about 2.1 KB in memory, less encoded), so two
/// requests of 10,000 series' deltas whose fulls are all late; and it
/// bounds larger summaries (KLL) and restarted collectors (new instance
/// ids) alike. A decoded state may take a few times its encoding (a
/// DDSketch's counts are 8 bytes each in memory), so held memory is a
/// small multiple of the cap. A record past the cap is dropped, as one
/// whose base never comes, and its window is marked incomplete for good:
/// while the cap is reached, every record that comes before its base is,
/// until held records apply or leave retention.
const MAX_HELD_BYTES: usize = 64 << 20;

/// What a held record counts besides its encoded state: its place in the
/// held maps (a state sequence's first record allocates about 0.9 KB).
const HELD_RECORD_BYTES: usize = 1 << 10;

/// One series' state of one window, staged until the window commits.
pub(crate) struct StagedState {
    pub(super) series: &'static Series,
    pub(super) state: Arc<dyn AggregateCore>,
    /// The state sequences merged into it: a record already applied is a
    /// duplicate, and a delta applies only onto its state sequence's last record.
    pub(super) state_sequences: StateSequences,
}

/// The collector states staged per window and series, on the ingest
/// coordinator, the state sequences of each committed window still kept, and the
/// windows marked incomplete.
#[derive(Default)]
pub(crate) struct Staging {
    /// By `(group, window end)`, then by series id.
    windows: BTreeMap<(usize, i64), BTreeMap<u32, StagedState>>,
    /// Per committed window still kept, by `(group, window end)`, its
    /// series' state sequences.
    committed_window_sequences: BTreeMap<(usize, i64), CommittedSequences>,
    /// The windows a broken state sequence made incomplete, while kept: their
    /// records are no longer applied.
    incomplete: BTreeSet<(usize, i64)>,
    /// The records that came before their base, by state sequence and
    /// sequence, waiting for their base while their window is kept (in
    /// window order, so the windows past retention are a prefix of each
    /// group's: [`Self::drop_held_past_retention`]). Each is applied when
    /// its base is.
    held: BTreeMap<HeldKey, BTreeMap<u64, ArrivedState>>,
    /// The bytes the held records count, at most [`MAX_HELD_BYTES`].
    held_bytes: usize,
    /// The closed windows with a held record, marked incomplete for it:
    /// their records still apply, and once none of theirs is held, the
    /// window is repaired ([`StageOutcome::repaired`]).
    marked_missing_base: BTreeSet<(usize, i64)>,
    /// Limits how often a failed merge is logged.
    merge_failure_log_limiter: LogLimiter,
}

/// A committed window's state sequences. At commit almost every series
/// has one state sequence, and the same one: record 0 of the one collector
/// instance (`common_sequence`). So the window keeps which series have a
/// state (`series`) and only the state sequences of the series whose
/// sequences differ from it (`exceptions`): those a late delta moved on, a
/// second collector instance id, or a full from another instance id.
#[derive(Debug, Default)]
struct CommittedSequences {
    /// The series with a state in the window, sorted by id (4 bytes a
    /// series).
    series: Vec<u32>,
    /// The state sequence of each series in `series` with none in
    /// `exceptions`.
    common_sequence: AppliedSequence,
    /// The other series' state sequences, by series id. A request that
    /// moves every series at once (a collector restart or replay) costs
    /// `O(log n)` a record.
    exceptions: BTreeMap<u32, StateSequences>,
}

impl CommittedSequences {
    /// The window's sequences of `staged` (sorted by series id), the
    /// common sequence being the most common single state sequence.
    fn of_staged(staged: &[StagedState]) -> Self {
        debug_assert!(staged.windows(2).all(|w| w[0].series.id < w[1].series.id));
        debug_assert!(staged.iter().all(|state| !state.state_sequences.is_empty()));
        let mut counts: HashMap<AppliedSequence, usize> = HashMap::new();
        for state in staged {
            if let [one] = state.state_sequences[..] {
                *counts.entry(one).or_default() += 1;
            }
        }
        let common_sequence = counts
            .into_iter()
            .max_by_key(|&(_, count)| count)
            .map_or_else(AppliedSequence::default, |(sequence, _)| sequence);
        let exceptions = staged
            .iter()
            .filter(|state| state.state_sequences[..] != [common_sequence])
            .map(|state| (state.series.id, state.state_sequences.clone()))
            .collect();
        Self {
            series: staged.iter().map(|state| state.series.id).collect(),
            common_sequence,
            exceptions,
        }
    }

    /// `series`' state sequences in the window; empty when it has no state.
    fn of_series(&self, series: u32) -> StateSequences {
        if let Some(listed) = self.exceptions.get(&series) {
            listed.clone()
        } else if self.series.binary_search(&series).is_ok() {
            smallvec![self.common_sequence]
        } else {
            StateSequences::new()
        }
    }

    /// Sets `series`' state sequences in the window (not empty).
    fn set(&mut self, series: u32, of_series: &[AppliedSequence]) {
        if let Err(at) = self.series.binary_search(&series) {
            // A series new to the window after it closed: rare.
            self.series.insert(at, series);
        }
        if of_series == [self.common_sequence] {
            self.exceptions.remove(&series);
        } else {
            self.exceptions
                .insert(series, StateSequences::from_slice(of_series));
        }
    }
}

/// What [`Staging::stage`] did with a request's states.
#[derive(Default)]
pub(crate) struct StageOutcome {
    pub report: CollectorStateIngestReport,
    /// States of closed windows still kept, by window, to merge into them.
    pub late: BTreeMap<ClosedWindow, Vec<StagedState>>,
    /// The windows a rejected state leaves without its series (`merge`),
    /// or a held record past the byte cap: to mark incomplete for
    /// good ([`Staging::mark_incomplete`]).
    pub incomplete: Vec<ClosedWindow>,
    /// The closed windows a record was just held for: marked incomplete
    /// until it applies.
    pub marked_missing_base: Vec<ClosedWindow>,
    /// The windows of `late` marked for a held record whose held records
    /// have all applied: their mark is taken back once `late` merges, so
    /// they answer as if each base had come in order.
    pub repaired: BTreeSet<ClosedWindow>,
}

/// What applying one record needs of the ingestion, read once per request.
struct WindowsNow {
    /// Which windows are still kept.
    kept: KeptWindows,
    /// Per group, its windows ending at or before this are closed.
    closed_through: Vec<Option<i64>>,
}

impl WindowsNow {
    fn kept(&self, &(group, end): &(usize, i64)) -> bool {
        self.kept.keeps(group, end)
    }

    fn closed(&self, group: usize, end_ms: i64) -> bool {
        self.closed_through[group].is_some_and(|through| end_ms <= through)
    }
}

impl Staging {
    /// Stages `states`, applying each to its series' state sequences in its
    /// window (§8): a merged one is staged, merged into the staged state,
    /// or, for a closed window still kept, returned to merge into it; one
    /// of a window past retention is late; one that came before its base
    /// is held until the base comes, and applied then (with the records
    /// held after it), at `now`. A view's group starts at the oldest window
    /// of its first states, and each group with staged windows is to close
    /// through its newest. Counts each state's outcome in `metrics`.
    pub(crate) fn stage(
        &mut self,
        states: Vec<ArrivedState>,
        ingestion: &mut Ingestion,
        now: ClockReading,
        metrics: &Metrics,
    ) -> StageOutcome {
        let mut outcome = StageOutcome::default();
        let mut oldest: BTreeMap<usize, i64> = BTreeMap::new();
        for state in &states {
            let end = oldest.entry(state.group).or_insert(state.end_ms);
            *end = (*end).min(state.end_ms);
        }
        for (group, end_ms) in oldest {
            ingestion.start_collector_group(group, end_ms);
        }
        let windows = WindowsNow {
            kept: ingestion.kept_windows(),
            closed_through: ingestion.refreshed_through(),
        };
        // Committed windows no longer kept take no more states.
        self.committed_window_sequences
            .retain(|window, _| windows.kept(window));
        self.incomplete.retain(|window| windows.kept(window));
        self.marked_missing_base
            .retain(|window| windows.kept(window));
        let mut newest: BTreeMap<usize, i64> = BTreeMap::new();
        for arrived in states {
            if !windows.closed(arrived.group, arrived.end_ms) {
                let newest = newest.entry(arrived.group).or_insert(arrived.end_ms);
                *newest = (*newest).max(arrived.end_ms);
            }
            // Applied, it releases the record held after it, if any.
            let mut next = Some(arrived);
            while let Some(arrived) = next.take() {
                let (key, sequence) = (arrived.held_key(), arrived.sequence);
                let applies = self.apply(arrived, &windows, &mut outcome, metrics);
                if applies == Some(Applies::Merged) {
                    next = self.release(key, sequence + 1);
                }
            }
        }
        for (group, end_ms) in newest {
            ingestion.collector_arrived(group, end_ms, now);
        }
        // A marked window whose records merged late and that holds no
        // record any more is repaired by its late states.
        for &window in outcome.late.keys() {
            let key = (window.group, window.end_ms);
            if !self.holds_records_of(key) && self.marked_missing_base.remove(&key) {
                outcome.repaired.insert(window);
            }
        }
        outcome
    }

    /// Whether a record of `(group, end_ms)` is held.
    fn holds_records_of(&self, window: (usize, i64)) -> bool {
        self.held.range(held_keys_of(window)).next().is_some()
    }

    /// Removes and returns the record `sequence` held at `key`, if any.
    fn release(&mut self, key: HeldKey, sequence: u64) -> Option<ArrivedState> {
        let held = self.held.get_mut(&key)?;
        let released = held.remove(&sequence)?;
        if held.is_empty() {
            self.held.remove(&key);
        }
        self.held_bytes -= released.held_bytes();
        Some(released)
    }

    /// Removes every record held at `key`.
    fn release_all(&mut self, key: HeldKey) -> Vec<ArrivedState> {
        let released: Vec<ArrivedState> = self
            .held
            .remove(&key)
            .map(|held| held.into_values().collect())
            .unwrap_or_default();
        self.held_bytes -= released.iter().map(ArrivedState::held_bytes).sum::<usize>();
        released
    }

    /// Applies one record (see [`Self::stage`]); what it did to its
    /// state sequences, `None` when it was dropped before any state sequence rule (late,
    /// or of an incomplete window) or did not merge.
    fn apply(
        &mut self,
        arrived: ArrivedState,
        windows: &WindowsNow,
        outcome: &mut StageOutcome,
        metrics: &Metrics,
    ) -> Option<Applies> {
        let view = arrived.node_id;
        let key = (arrived.group, arrived.end_ms);
        let report = &mut outcome.report;
        let closed = windows.closed(arrived.group, arrived.end_ms);
        if closed && !windows.kept(&key) {
            metrics
                .collector_states
                .outcome(view, outcome::DROPPED_LATE, 1);
            return None;
        }
        if self.incomplete.contains(&key) {
            metrics
                .collector_states
                .outcome(view, outcome::INCOMPLETE, 1);
            return None;
        }
        let series = arrived.series.id;
        let mut state_sequences_after = if closed {
            self.committed_window_sequences
                .get(&key)
                .map(|committed| committed.of_series(series))
        } else {
            self.windows
                .get(&key)
                .and_then(|staged| staged.get(&series))
                .map(|staged| staged.state_sequences.clone())
        }
        .unwrap_or_default();
        let applies = arrived.apply_to(&mut state_sequences_after);
        match applies {
            Applies::Duplicate => {
                metrics
                    .collector_states
                    .outcome(view, outcome::DUPLICATE, 1);
            }
            Applies::Ahead => {
                let window = ClosedWindow {
                    group: arrived.group,
                    end_ms: arrived.end_ms,
                };
                let held_key = arrived.held_key();
                if self
                    .held
                    .get(&held_key)
                    .is_some_and(|held| held.contains_key(&arrived.sequence))
                {
                    metrics
                        .collector_states
                        .outcome(view, outcome::DUPLICATE, 1);
                } else if self.held_bytes + arrived.held_bytes() > MAX_HELD_BYTES {
                    // Past the cap: dropped as a record whose base never
                    // comes.
                    metrics
                        .collector_states
                        .outcome(view, outcome::INCOMPLETE, 1);
                    outcome.incomplete.push(window);
                } else {
                    metrics.collector_states.outcome(view, outcome::HELD, 1);
                    self.held_bytes += arrived.held_bytes();
                    self.held
                        .entry(held_key)
                        .or_default()
                        .insert(arrived.sequence, arrived);
                    // A closed window answers without the record: it is
                    // marked until the record applies.
                    if closed && self.marked_missing_base.insert(key) {
                        outcome.marked_missing_base.push(window);
                    }
                }
            }
            Applies::Merged if closed => {
                // A closed window still kept: merged in by the late path.
                self.committed_window_sequences
                    .entry(key)
                    .or_default()
                    .set(series, &state_sequences_after);
                metrics
                    .collector_states
                    .outcome(view, outcome::MERGED_LATE, 1);
                outcome
                    .late
                    .entry(ClosedWindow {
                        group: arrived.group,
                        end_ms: arrived.end_ms,
                    })
                    .or_default()
                    .push(StagedState {
                        series: arrived.series,
                        state: arrived.state,
                        state_sequences: StateSequences::new(),
                    });
            }
            Applies::Merged => {
                let series = self.windows.entry(key).or_default();
                match series.get_mut(&arrived.series.id) {
                    None => {
                        series.insert(
                            arrived.series.id,
                            StagedState {
                                series: arrived.series,
                                state: arrived.state,
                                state_sequences: state_sequences_after,
                            },
                        );
                        metrics.collector_states.outcome(view, outcome::STAGED, 1);
                    }
                    Some(staged) => match staged.state.merge_with(&*arrived.state) {
                        Ok(merged) => {
                            staged.state = Arc::from(merged);
                            staged.state_sequences = state_sequences_after;
                            metrics.collector_states.outcome(view, outcome::MERGED, 1);
                        }
                        Err(error) => {
                            *report.rejected.entry(reject::MERGE).or_default() += 1;
                            metrics
                                .collector_states
                                .rejected(Some(view), reject::MERGE, 1);
                            if let Some(suppressed) =
                                self.merge_failure_log_limiter.suppressed_if_due()
                            {
                                tracing::warn!(view, %error, suppressed, "a collector state does not merge with the staged one");
                            }
                            outcome.incomplete.push(ClosedWindow {
                                group: arrived.group,
                                end_ms: arrived.end_ms,
                            });
                            return None;
                        }
                    },
                }
            }
        }
        Some(applies)
    }

    /// Drops the records held for windows past retention, counted
    /// `dropped_late`: each group's are the first of its held records, so
    /// this costs the records dropped plus one lookup per group.
    pub(crate) fn drop_held_past_retention(&mut self, ingestion: &Ingestion, metrics: &Metrics) {
        let kept_windows = ingestion.kept_windows();
        let mut next_group = 0;
        while let Some(&(group, ..)) = self
            .held
            .range((next_group, i64::MIN, 0, 0)..)
            .next()
            .map(|(key, _)| key)
        {
            next_group = group + 1;
            let Some(after_ms) = kept_windows.after_ms(group) else {
                continue;
            };
            let past: Vec<HeldKey> = self
                .held
                .range((group, i64::MIN, 0, 0)..=(group, after_ms, u32::MAX, u64::MAX))
                .map(|(&key, _)| key)
                .collect();
            for key in past {
                for held in self.release_all(key) {
                    metrics
                        .collector_states
                        .outcome(held.node_id, outcome::DROPPED_LATE, 1);
                }
            }
        }
    }

    /// Marks `window`, closing now, incomplete while a record of it is
    /// held; whether it did (the window is then to mark in the store).
    pub(crate) fn mark_held_at_close(&mut self, window: ClosedWindow) -> bool {
        let key = (window.group, window.end_ms);
        self.holds_records_of(key) && self.marked_missing_base.insert(key)
    }

    /// Marks `windows` incomplete, those still kept, for good: their held
    /// records are dropped, counted `incomplete`, and a mark for a held
    /// record on them is no longer repaired. Returns the ones not marked
    /// before, for the committer to mark in the store. A record of a window
    /// marked is not applied.
    pub(crate) fn mark_incomplete(
        &mut self,
        windows: impl IntoIterator<Item = ClosedWindow>,
        ingestion: &Ingestion,
        metrics: &Metrics,
    ) -> Vec<ClosedWindow> {
        let kept_windows = ingestion.kept_windows();
        let marked: Vec<ClosedWindow> = windows
            .into_iter()
            .filter(|window| {
                kept_windows.keeps(window.group, window.end_ms)
                    && self.incomplete.insert((window.group, window.end_ms))
            })
            .collect();
        for window in &marked {
            let key = (window.group, window.end_ms);
            self.marked_missing_base.remove(&key);
            let keys: Vec<HeldKey> = self
                .held
                .range(held_keys_of(key))
                .map(|(&key, _)| key)
                .collect();
            for key in keys {
                for held in self.release_all(key) {
                    metrics
                        .collector_states
                        .outcome(held.node_id, outcome::INCOMPLETE, 1);
                }
            }
        }
        marked
    }

    /// The states staged for `window`, removed, for it to commit; empty
    /// when none is (it is then stored empty). Their state sequences are kept
    /// while the window is, so a record already applied is a duplicate and
    /// a delta finds its base.
    pub(crate) fn take(&mut self, window: ClosedWindow) -> Vec<StagedState> {
        let key = (window.group, window.end_ms);
        let staged: Vec<StagedState> = self
            .windows
            .remove(&key)
            .map(|series| series.into_values().collect())
            .unwrap_or_default();
        // A window is taken once, when it closes, and a record of a closed
        // window goes to its committed state sequences: none are here yet.
        if !staged.is_empty() {
            self.committed_window_sequences
                .insert(key, CommittedSequences::of_staged(&staged));
        }
        staged
    }

    /// Drops the states staged for windows of `group` ending at or before
    /// `through` (windows skipped as expired), returning how many.
    pub(crate) fn drop_through(&mut self, group: usize, through: i64) -> u64 {
        let expired: Vec<(usize, i64)> = self
            .windows
            .range((group, i64::MIN)..=(group, through))
            .map(|(&window, _)| window)
            .collect();
        expired
            .into_iter()
            .filter_map(|window| self.windows.remove(&window))
            .map(|series| series.len() as u64)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use asap_executor::summary_kernels::{DDSketchAccumulator, KmvAccumulator};
    use asap_storage_engine::intern_pairs;

    use super::*;
    use crate::collector::tests::ingestion;

    /// A committed window keeps the series with a state and only the
    /// state sequences that differ from its common sequence: a series whose
    /// set differs is listed, one set back to the common sequence is
    /// unlisted, and a series added late is present.
    #[test]
    fn committed_state_sequences_list_only_those_off_the_common_one() {
        let state_sequence = |collector_instance_id, last_sequence| AppliedSequence {
            collector_instance_id,
            last_sequence,
        };
        let common_sequence = state_sequence(1, 0);
        let mut committed = CommittedSequences {
            series: vec![3, 5, 7],
            common_sequence,
            exceptions: BTreeMap::from([(7, smallvec![state_sequence(1, 2)])]),
        };
        committed.set(3, &[state_sequence(1, 1), state_sequence(2, 0)]);
        committed.set(9, &[state_sequence(2, 0)]);
        committed.set(4, &[common_sequence]);
        assert_eq!(committed.series, [3, 4, 5, 7, 9]);
        assert_eq!(
            committed.exceptions,
            BTreeMap::from([
                (3, smallvec![state_sequence(1, 1), state_sequence(2, 0)]),
                (7, smallvec![state_sequence(1, 2)]),
                (9, smallvec![state_sequence(2, 0)]),
            ])
        );
        assert_eq!(committed.of_series(4).to_vec(), [common_sequence]);
        assert_eq!(committed.of_series(5).to_vec(), [common_sequence]);
        assert_eq!(committed.of_series(6).to_vec(), []);
        assert_eq!(committed.of_series(7).to_vec(), [state_sequence(1, 2)]);
        committed.set(7, &[common_sequence]);
        assert_eq!(committed.of_series(7).to_vec(), [common_sequence]);
        assert_eq!(committed.exceptions.len(), 2);
    }

    /// A record of the one series' state sequence of instance id
    /// `collector_instance_id` in the window ending `end_ms` of group `group`:
    /// sequence `sequence`, a full when 0, else a delta on the record
    /// before.
    fn record(
        group: usize,
        end_ms: i64,
        collector_instance_id: u64,
        sequence: u64,
    ) -> ArrivedState {
        record_of(
            "collector-unit",
            group,
            end_ms,
            collector_instance_id,
            sequence,
        )
    }

    /// A record of series `job`: a full for sequence 0, else a delta on
    /// the record before.
    fn record_of(
        job: &str,
        group: usize,
        end_ms: i64,
        collector_instance_id: u64,
        sequence: u64,
    ) -> ArrivedState {
        ArrivedState {
            group,
            node_id: 0,
            series: intern_pairs(&[("__name__", "data"), ("job", job)]),
            end_ms,
            collector_instance_id,
            sequence,
            state: Arc::new(DDSketchAccumulator::new(0.05)),
            encoded_state_len_bytes: 100,
        }
    }

    /// A request's windows close through its newest when it ends, in any
    /// order within it. A later record of a closed window still kept is
    /// returned to merge into it (or to store it with) unless it was
    /// applied already; a record of a window past retention is late.
    #[test]
    fn windows_close_through_the_newest_staged_and_later_states_merge() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let earlier = 100 * width;
        let newest = earlier + width;
        // The newest window first, then the earlier one, a second instance id's
        // full of the newest (a restarted collector) and a repeat.
        let (outcome, counted) = stage(
            &mut staging,
            vec![
                record(0, newest, 1, 0),
                record(0, earlier, 1, 0),
                record(0, newest, 2, 0),
                record(0, newest, 1, 0),
            ],
            &mut ingestion,
            ClockReading::default(),
        );
        assert_eq!(
            (counted.staged, counted.merged, counted.duplicate),
            (2, 1, 1)
        );
        assert!(outcome.late.is_empty());
        let closed = ingestion.close();
        assert_eq!(
            closed.iter().map(|w| w.end_ms).collect::<Vec<_>>(),
            [earlier, newest]
        );
        for window in &closed {
            assert_eq!(staging.take(*window).len(), 1);
        }
        // Later records of the committed windows: a delta on its base
        // merges, records applied already (committed, or merged later)
        // are duplicates.
        let (outcome, counted) = stage(
            &mut staging,
            vec![
                record(0, earlier, 1, 1),
                record(0, earlier, 1, 1),
                record(0, earlier, 1, 0),
                record(0, newest, 2, 0),
            ],
            &mut ingestion,
            ClockReading::default(),
        );
        assert_eq!((counted.merged_late, counted.duplicate), (1, 3));
        let windows: Vec<i64> = outcome.late.keys().map(|w| w.end_ms).collect();
        assert_eq!(windows, [earlier]);
        // A request two windows on: the window between closes with no
        // state; its records coming later are to store it with, and a
        // repeat of one is a duplicate.
        let latest = newest + 2 * width;
        staging.stage(
            vec![record(0, latest, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        let closed = ingestion.close();
        assert_eq!(closed.len(), 2);
        for window in &closed {
            staging.take(*window);
        }
        let between = newest + width;
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, between, 1, 0), record(0, between, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
        );
        assert_eq!((counted.merged_late, counted.duplicate), (1, 1));
        assert_eq!(
            outcome.late.keys().map(|w| w.end_ms).collect::<Vec<_>>(),
            [between]
        );
        // One past the view's retention is late.
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, earlier - 100 * width, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
        );
        assert_eq!(counted.dropped_late, 1);
        assert!(outcome.late.is_empty());
    }

    /// A committed window's records keep §8's rules while it lists only
    /// the state sequences that differ from its common sequence: a retry of
    /// the common sequence's record is a duplicate, a series with no state
    /// at commit takes a late full (not a duplicate of the common
    /// sequence), a late delta moves a series off the common sequence and
    /// its retry is a duplicate, a second collector instance id's full adds
    /// a state sequence, a delta ahead of its base waits for it; past the
    /// view's retention the window's state sequences are dropped and its
    /// records are late.
    #[test]
    fn a_committed_window_lists_only_the_state_sequences_off_the_common_sequence() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let end = 100 * width;
        let window = (0, end);
        staging.stage(
            ["a", "b", "c"]
                .map(|job| record_of(job, 0, end, 1, 0))
                .into(),
            &mut ingestion,
            at(0),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        let id = |job| record_of(job, 0, end, 1, 0).series.id;
        let committed = &staging.committed_window_sequences[&window];
        assert_eq!(committed.series.len(), 3);
        assert!(committed.exceptions.is_empty());
        let (_, counted) = stage(
            &mut staging,
            vec![
                record_of("a", 0, end, 1, 0),
                record_of("b", 0, end, 1, 1),
                record_of("b", 0, end, 1, 1),
                record_of("d", 0, end, 1, 0),
                record_of("d", 0, end, 1, 0),
                record_of("c", 0, end, 2, 0),
                record_of("c", 0, end, 2, 0),
                record_of("a", 0, end, 1, 2),
            ],
            &mut ingestion,
            at(10),
        );
        assert_eq!(
            (counted.merged_late, counted.duplicate, counted.held),
            (3, 4, 1)
        );
        // The base of a's held delta: both apply.
        let (_, counted) = stage(
            &mut staging,
            vec![record_of("a", 0, end, 1, 1), record_of("b", 0, end, 1, 2)],
            &mut ingestion,
            at(20),
        );
        assert_eq!((counted.merged_late, counted.held), (3, 0));
        let sequence = |collector_instance_id, last_sequence| AppliedSequence {
            collector_instance_id,
            last_sequence,
        };
        let committed = &staging.committed_window_sequences[&window];
        assert_eq!(committed.of_series(id("a")).to_vec(), [sequence(1, 2)]);
        assert_eq!(committed.of_series(id("b")).to_vec(), [sequence(1, 2)]);
        assert_eq!(
            committed.of_series(id("c")).to_vec(),
            [sequence(1, 0), sequence(2, 0)]
        );
        assert_eq!(committed.of_series(id("d")).to_vec(), [sequence(1, 0)]);
        assert_eq!(committed.series.len(), 4);
        assert_eq!(committed.exceptions.len(), 3);
        // A window far past the view's retention closes: the first is
        // dropped, and its records are late.
        let latest = end + 100_000 * width;
        staging.stage(
            vec![record_of("a", 0, latest, 1, 0)],
            &mut ingestion,
            at(30),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        let (_, counted) = stage(
            &mut staging,
            vec![record_of("a", 0, end, 1, 3)],
            &mut ingestion,
            at(40),
        );
        assert_eq!(counted.dropped_late, 1);
        assert!(!staging.committed_window_sequences.contains_key(&window));
    }

    /// A staging of the demo's scale: 10,000 series of one view (full of
    /// instance id 1) in each of 30 windows committed (those within the
    /// view's retention kept), and then, with `late`, 1% of the series a
    /// late delta in each window.
    fn demo_staging(late: bool) -> (Staging, Ingestion, Vec<String>, Vec<i64>) {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let jobs: Vec<String> = (0..10_000).map(|i| format!("s{i}")).collect();
        let ends: Vec<i64> = (0..30).map(|w| (100 + w) * width).collect();
        for &end in &ends {
            staging.stage(
                jobs.iter()
                    .map(|job| record_of(job, 0, end, 1, 0))
                    .collect(),
                &mut ingestion,
                at(0),
                &metrics,
            );
            for window in ingestion.close() {
                staging.take(window);
            }
        }
        if late {
            let (_, counted) = stage(
                &mut staging,
                ends.iter()
                    .flat_map(|&end| {
                        jobs.iter()
                            .step_by(100)
                            .map(move |job| record_of(job, 0, end, 1, 1))
                    })
                    .collect(),
                &mut ingestion,
                at(0),
            );
            let kept = staging.committed_window_sequences.len() as u64;
            assert_eq!(counted.merged_late, kept * 100);
        }
        (staging, ingestion, jobs, ends)
    }

    /// The heap bytes `staging`'s committed state sequences hold, from
    /// their sizes: each series id kept, and each exception's key and
    /// value with any sequences spilled off inline. The B-trees' node
    /// overhead is not counted.
    fn committed_bytes(staging: &Staging) -> usize {
        use std::mem::size_of;
        staging
            .committed_window_sequences
            .values()
            .map(|committed| {
                let exceptions: usize = committed
                    .exceptions
                    .values()
                    .map(|sequences| {
                        let spilled = if sequences.spilled() {
                            sequences.capacity() * size_of::<AppliedSequence>()
                        } else {
                            0
                        };
                        size_of::<u32>() + size_of::<StateSequences>() + spilled
                    })
                    .sum();
                committed.series.capacity() * size_of::<u32>() + exceptions
            })
            .sum()
    }

    /// The bytes of the committed windows' state sequences at the demo's
    /// scale ([`demo_staging`]), and the time a restarted collector's fulls
    /// of every series of a window take in one request.
    /// `cargo test -p asap-ingest-engine --lib committed_state_sequences_bytes -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn committed_state_sequences_bytes_at_demo_scale() {
        let (staging, ..) = demo_staging(false);
        let windows = staging.committed_window_sequences.len();
        let bytes = committed_bytes(&staging);
        let (staging, ..) = demo_staging(true);
        let late_windows = staging.committed_window_sequences.len();
        let exceptions: usize = staging
            .committed_window_sequences
            .values()
            .map(|committed| committed.exceptions.len())
            .sum();
        let with_late = committed_bytes(&staging);
        let (mut staging, mut ingestion, jobs, ends) = demo_staging(false);
        let newest = *ends.last().unwrap();
        let restart = std::time::Instant::now();
        let (_, counted) = stage(
            &mut staging,
            jobs.iter()
                .map(|job| record_of(job, 0, newest, 2, 0))
                .collect(),
            &mut ingestion,
            at(0),
        );
        let restart = restart.elapsed();
        assert_eq!(counted.merged_late, 10_000);
        println!(
            "committed state sequences: {windows} windows kept x 10000 series: {bytes} bytes \
             ({} per window); with 1% late deltas: {late_windows} windows kept, {exceptions} exceptions, \
             {with_late} bytes ({} per window); \
             a restart's 10000 fulls of one window in one request: {restart:?}",
            bytes / windows,
            with_late / late_windows
        );
    }

    /// A restarted (or replaying) collector's fulls of every series of a
    /// committed window in one request each add a state sequence, and its
    /// repeat is a duplicate of each.
    #[test]
    fn every_series_off_the_common_sequence_in_one_request() {
        let (mut staging, mut ingestion, jobs, ends) = demo_staging(false);
        let newest = *ends.last().unwrap();
        let fulls = || -> Vec<ArrivedState> {
            jobs.iter()
                .map(|job| record_of(job, 0, newest, 2, 0))
                .collect()
        };
        let (_, counted) = stage(&mut staging, fulls(), &mut ingestion, at(0));
        assert_eq!(counted.merged_late, 10_000);
        let committed = staging.committed_window_sequences.values().last().unwrap();
        assert_eq!(committed.exceptions.len(), 10_000);
        let (_, counted) = stage(&mut staging, fulls(), &mut ingestion, at(0));
        assert_eq!(counted.duplicate, 10_000);
    }

    /// Two late states with equal bytes (two late samples of equal value)
    /// are two records, sequences 1 and 2: both merge. The old duplicate
    /// check by bytes kept only the first.
    #[test]
    fn late_states_with_equal_bytes_both_merge() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let end = 100 * width;
        staging.stage(
            vec![record(0, end, 1, 0)],
            &mut ingestion,
            ClockReading::default(),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, end, 1, 1), record(0, end, 1, 2)],
            &mut ingestion,
            ClockReading::default(),
        );
        assert_eq!((counted.merged_late, counted.duplicate), (2, 0));
        assert_eq!(outcome.late.values().map(Vec::len).sum::<usize>(), 2);
    }

    /// The outcomes of one `Staging::stage` call, read from the
    /// counts of `asap_collector_states_total` it records.
    #[derive(Debug)]
    struct Outcomes {
        staged: u64,
        duplicate: u64,
        merged: u64,
        merged_late: u64,
        dropped_late: u64,
        held: u64,
        incomplete: u64,
    }

    /// `staging.stage(states, ..)` with metrics of its own, and the
    /// outcomes they counted.
    fn stage(
        staging: &mut Staging,
        states: Vec<ArrivedState>,
        ingestion: &mut Ingestion,
        now: ClockReading,
    ) -> (StageOutcome, Outcomes) {
        let metrics = Metrics::new(&[]);
        let stage_outcome = staging.stage(states, ingestion, now, &metrics);
        let total = |outcome| metrics.collector_states.outcome_total(outcome);
        let outcomes = Outcomes {
            staged: total(outcome::STAGED),
            duplicate: total(outcome::DUPLICATE),
            merged: total(outcome::MERGED),
            merged_late: total(outcome::MERGED_LATE),
            dropped_late: total(outcome::DROPPED_LATE),
            held: total(outcome::HELD),
            incomplete: total(outcome::INCOMPLETE),
        };
        (stage_outcome, outcomes)
    }

    /// Monotonic (and wall-clock) time `ms`.
    fn at(ms: i64) -> ClockReading {
        ClockReading {
            wall_ms: ms,
            monotonic_ms: ms,
        }
    }

    /// A collector exporting concurrently: a delta that comes before its
    /// state sequence's previous record, and a new instance id's delta before its full,
    /// are held, then applied in order once their bases come (in a closed
    /// window through the late merge path, in an open one staged). A
    /// repeat of a held record is a duplicate. Nothing is incomplete.
    #[test]
    fn records_before_their_base_wait_for_it() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let (first, second) = (100 * width, 101 * width);
        staging.stage(
            vec![record(0, first, 1, 0)],
            &mut ingestion,
            at(0),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        let (outcome, counted) = stage(
            &mut staging,
            vec![
                record(0, first, 1, 3),
                record(0, first, 1, 2),
                record(0, first, 2, 1),
                record(0, first, 1, 3),
            ],
            &mut ingestion,
            at(10),
        );
        assert_eq!(
            (counted.held, counted.duplicate, counted.merged_late),
            (3, 1, 0)
        );
        assert!(outcome.late.is_empty());
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, first, 1, 1), record(0, first, 2, 0)],
            &mut ingestion,
            at(20),
        );
        assert_eq!(
            (counted.merged_late, counted.held, counted.incomplete),
            (5, 0, 0)
        );
        assert_eq!(
            outcome.late[&ClosedWindow {
                group: 0,
                end_ms: first
            }]
                .len(),
            5
        );
        assert!(staging.held.is_empty());
        let series = record(0, first, 1, 0).series.id;
        assert_eq!(
            staging.committed_window_sequences[&(0, first)]
                .of_series(series)
                .to_vec(),
            vec![
                AppliedSequence {
                    collector_instance_id: 1,
                    last_sequence: 3
                },
                AppliedSequence {
                    collector_instance_id: 2,
                    last_sequence: 1
                }
            ]
        );
        // An open window: the delta first, then its full, in one request.
        let (_, counted) = stage(
            &mut staging,
            vec![record(0, second, 1, 1), record(0, second, 1, 0)],
            &mut ingestion,
            at(30),
        );
        assert_eq!((counted.held, counted.staged, counted.merged), (1, 1, 1));
        assert!(staging.marked_missing_base.is_empty());
        assert_eq!(staging.held_bytes, 0);
    }

    /// A record held for a closed window marks the window, once, and a
    /// window closing with a held record is marked at its close; other
    /// windows are untouched. The records stay held: once the bases come
    /// and no record of the window is held, the window is repaired by its
    /// late states.
    #[test]
    fn a_held_record_marks_its_closed_window_until_its_base_comes() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let (first, second, third) = (100 * width, 101 * width, 102 * width);
        let window = |end_ms| ClosedWindow { group: 0, end_ms };
        staging.stage(
            vec![record(0, first, 1, 0), record(0, second, 1, 0)],
            &mut ingestion,
            at(0),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        // A gap in the first window (sequence 1 not come yet), and a new
        // instance id's delta whose full has not come.
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, first, 1, 2), record(0, first, 2, 1)],
            &mut ingestion,
            at(100),
        );
        assert_eq!((counted.held, counted.incomplete), (2, 0));
        assert_eq!(outcome.marked_missing_base, [window(first)]);
        // One base, late: it and the record held after it merge, but the
        // other instance's delta is still held.
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, first, 1, 1), record(0, second, 1, 1)],
            &mut ingestion,
            at(200),
        );
        assert_eq!((counted.incomplete, counted.merged_late), (0, 3));
        assert_eq!(
            outcome.late.keys().copied().collect::<Vec<_>>(),
            [window(first), window(second)]
        );
        assert!(outcome.repaired.is_empty());
        // The other base: nothing of the window is held, it is repaired.
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, first, 2, 0)],
            &mut ingestion,
            at(300),
        );
        assert_eq!(counted.merged_late, 2);
        assert_eq!(outcome.repaired, BTreeSet::from([window(first)]));
        // An open window's delta whose full has not come when the window
        // closes: marked at its close, repaired when the full comes.
        let (outcome, _) = stage(
            &mut staging,
            vec![record(0, third, 1, 1)],
            &mut ingestion,
            at(400),
        );
        assert!(outcome.marked_missing_base.is_empty(), "open");
        for closed in ingestion.close() {
            staging.take(closed);
            assert_eq!(staging.mark_held_at_close(closed), closed == window(third));
        }
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, third, 1, 0)],
            &mut ingestion,
            at(500),
        );
        assert_eq!(counted.merged_late, 2);
        assert_eq!(outcome.repaired, BTreeSet::from([window(third)]));
        assert_eq!(staging.held_bytes, 0);
    }

    /// A window marked incomplete for good drops the records held for it,
    /// and a later base no longer repairs it.
    #[test]
    fn a_window_marked_for_good_drops_its_held_records() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let first = 100 * width;
        let window = ClosedWindow {
            group: 0,
            end_ms: first,
        };
        staging.stage(
            vec![record(0, first, 1, 0)],
            &mut ingestion,
            at(0),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        let (outcome, _) = stage(
            &mut staging,
            vec![record(0, first, 1, 2)],
            &mut ingestion,
            at(100),
        );
        assert_eq!(outcome.marked_missing_base, [window]);
        assert_eq!(
            staging.mark_incomplete([window], &ingestion, &metrics),
            [window]
        );
        assert!(staging.held.is_empty());
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, first, 1, 1)],
            &mut ingestion,
            at(200),
        );
        assert_eq!((counted.incomplete, counted.merged_late), (1, 0));
        assert!(outcome.repaired.is_empty());
    }

    /// A state that does not merge with the one staged (rejected, `merge`)
    /// leaves its window without its series: the window is to mark
    /// incomplete.
    #[test]
    fn a_state_that_does_not_merge_makes_its_window_incomplete() {
        let (mut ingestion, width) = ingestion();
        let mut staging = Staging::default();
        let end_ms = 100 * width;
        let mut other_kernel = record(0, end_ms, 2, 0);
        other_kernel.state = Arc::new(KmvAccumulator::new(16));
        let (outcome, _) = stage(
            &mut staging,
            vec![record(0, end_ms, 1, 0), other_kernel],
            &mut ingestion,
            at(0),
        );
        assert_eq!(outcome.report.rejected.get(reject::MERGE), Some(&1));
        assert_eq!(outcome.incomplete, [ClosedWindow { group: 0, end_ms }]);
    }

    /// The records held, of every collector instance together, count at
    /// most [`MAX_HELD_BYTES`]: once two instances' records reach it, the
    /// next one, of a third, is dropped, as one whose base never comes,
    /// and its window is to mark incomplete for good.
    #[test]
    fn records_held_past_the_byte_cap_mark_their_window_for_good() {
        let (mut ingestion, width) = ingestion();
        let mut staging = Staging::default();
        let end_ms = 100 * width;
        // Each instance's delta before its full, half the cap each.
        let ahead: Vec<ArrivedState> = (1..=3)
            .map(|instance| ArrivedState {
                encoded_state_len_bytes: MAX_HELD_BYTES / 2 - HELD_RECORD_BYTES,
                ..record(0, end_ms, instance, 1)
            })
            .collect();
        let (outcome, counted) = stage(&mut staging, ahead, &mut ingestion, at(0));
        assert_eq!(counted.held, 2);
        assert_eq!(counted.incomplete, 1);
        assert_eq!(outcome.incomplete, [ClosedWindow { group: 0, end_ms }]);
    }

    /// The records held for a window that leaves retention are dropped,
    /// counted `dropped_late`, and no longer count against the byte cap.
    #[test]
    fn records_held_for_a_window_past_retention_are_dropped() {
        let (mut ingestion, width) = ingestion();
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let first = 100 * width;
        stage(
            &mut staging,
            vec![record(0, first, 1, 0), record(0, first, 1, 2)],
            &mut ingestion,
            at(0),
        );
        staging.drop_held_past_retention(&ingestion, &metrics);
        assert_eq!(staging.held.len(), 1, "its window is kept");
        // A window far past the first one's retention.
        stage(
            &mut staging,
            vec![record(0, first + 1_000 * width, 1, 0)],
            &mut ingestion,
            at(100),
        );
        ingestion.close();
        staging.drop_held_past_retention(&ingestion, &metrics);
        assert!(staging.held.is_empty());
        assert_eq!(staging.held_bytes, 0);
        assert_eq!(
            metrics
                .collector_states
                .outcome_total(outcome::DROPPED_LATE),
            1
        );
    }
}
