//! The coordinator's side of collector states (§8): each arrived state
//! applied to its `(view, series, window)`'s state sequences, staged until
//! its window commits, merged late into a closed window still kept, or
//! held for its base; and the state sequences of each committed window.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_executor::AggregateCore;
use internal_metrics::Metrics;
use smallvec::{smallvec, SmallVec};
use storage::series_ids::Series;

use super::{outcome, reject, CollectorStateIngestReport};
use crate::ingestion::{ClockReading, ClosedWindow, Ingestion, KeptWindows};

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

/// A record held for its base, since monotonic `since_ms`.
struct Held {
    state: ArrivedState,
    since_ms: i64,
}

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
    /// The records that came before their base, by state sequence and sequence,
    /// waiting for their base. Each is applied when its base is, or marks its
    /// window incomplete once the base wait passes
    /// ([`Self::expire_held`]).
    held: BTreeMap<HeldKey, BTreeMap<u64, Held>>,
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
    pub fn stage(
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
                let applies = self.apply(arrived, &windows, now, &mut outcome, metrics);
                if applies == Some(Applies::Merged) {
                    if let Some(held) = self.held.get_mut(&key) {
                        next = held.remove(&(sequence + 1)).map(|held| held.state);
                        if held.is_empty() {
                            self.held.remove(&key);
                        }
                    }
                }
            }
        }
        for (group, end_ms) in newest {
            ingestion.collector_arrived(group, end_ms, now);
        }
        outcome
    }

    /// Applies one record (see [`Self::stage`]); what it did to its
    /// state sequences, `None` when it was dropped before any state sequence rule (late,
    /// or of an incomplete window) or did not merge.
    fn apply(
        &mut self,
        arrived: ArrivedState,
        windows: &WindowsNow,
        now: ClockReading,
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
                let held = self.held.entry(arrived.held_key()).or_default();
                match held.entry(arrived.sequence) {
                    std::collections::btree_map::Entry::Occupied(_) => {
                        metrics
                            .collector_states
                            .outcome(view, outcome::DUPLICATE, 1);
                    }
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        metrics.collector_states.outcome(view, outcome::HELD, 1);
                        slot.insert(Held {
                            state: arrived,
                            since_ms: now.monotonic_ms,
                        });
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
                            tracing::warn!(view, %error, "a collector state does not merge with the staged one");
                            return None;
                        }
                    },
                }
            }
        }
        Some(applies)
    }

    /// Gives up on the records held longer than the base wait at `now`
    /// (their base never came): each one's window, if still kept, is marked
    /// incomplete, and every record held for it is dropped, counted
    /// `incomplete` (or `dropped_late` for a window past retention).
    /// Returns the windows newly marked, for the view store.
    pub fn expire_held(
        &mut self,
        ingestion: &Ingestion,
        now: ClockReading,
        metrics: &Metrics,
    ) -> Vec<ClosedWindow> {
        let wait_ms = ingestion.collector_close_wait_ms();
        let expired: BTreeSet<(usize, i64)> = self
            .held
            .iter()
            .filter(|(_, held)| {
                held.values()
                    .any(|h| now.monotonic_ms.saturating_sub(h.since_ms) >= wait_ms)
            })
            .map(|(&(group, end_ms, ..), _)| (group, end_ms))
            .collect();
        if expired.is_empty() {
            return Vec::new();
        }
        let kept_windows = ingestion.kept_windows();
        for &(group, end_ms) in &expired {
            let kept = kept_windows.keeps(group, end_ms);
            let keys: Vec<HeldKey> = self
                .held
                .range((group, end_ms, 0, 0)..=(group, end_ms, u32::MAX, u64::MAX))
                .map(|(&key, _)| key)
                .collect();
            for key in keys {
                for held in self
                    .held
                    .remove(&key)
                    .into_iter()
                    .flat_map(|h| h.into_values())
                {
                    let what = if kept {
                        outcome::INCOMPLETE
                    } else {
                        outcome::DROPPED_LATE
                    };
                    metrics
                        .collector_states
                        .outcome(held.state.node_id, what, 1);
                }
            }
        }
        self.mark_incomplete(
            expired
                .into_iter()
                .map(|(group, end_ms)| ClosedWindow { group, end_ms }),
            ingestion,
        )
    }

    /// Marks `windows` incomplete, those still kept; returns the ones not
    /// marked before, for the committer to mark in the store. A record of a
    /// window marked is not applied.
    pub fn mark_incomplete(
        &mut self,
        windows: impl IntoIterator<Item = ClosedWindow>,
        ingestion: &Ingestion,
    ) -> Vec<ClosedWindow> {
        let kept_windows = ingestion.kept_windows();
        windows
            .into_iter()
            .filter(|window| {
                kept_windows.keeps(window.group, window.end_ms)
                    && self.incomplete.insert((window.group, window.end_ms))
            })
            .collect()
    }

    /// The states staged for `window`, removed, for it to commit; empty
    /// when none is (it is then stored empty). Their state sequences are kept
    /// while the window is, so a record already applied is a duplicate and
    /// a delta finds its base.
    pub fn take(&mut self, window: ClosedWindow) -> Vec<StagedState> {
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
    pub fn drop_through(&mut self, group: usize, through: i64) -> u64 {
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
    use asap_executor::summary_kernels::DDSketchAccumulator;
    use storage::series_ids::intern_pairs;

    use super::*;
    use crate::collector::tests::ingestion;
    use crate::collector::CollectorViewOptions;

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
    /// `cargo test -p precompute --lib committed_state_sequences_bytes -- --ignored --nocapture`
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
        assert!(staging
            .expire_held(&ingestion, at(1_000_000), &metrics)
            .is_empty());
    }

    /// A held record whose base has not come once the base wait (the
    /// collector's declared close delay plus the skew allowance) has passed
    /// marks its window
    /// incomplete, once, and the window's other held records are dropped;
    /// later records of the window are not applied. Before the wait,
    /// nothing is marked; other windows are untouched.
    #[test]
    fn a_base_missing_past_the_base_wait_marks_its_window_incomplete() {
        let (mut ingestion, width) = ingestion();
        let wait = CollectorViewOptions::default().close_wait_ms as i64;
        let metrics = Metrics::new(&[]);
        let mut staging = Staging::default();
        let (first, second, third) = (100 * width, 101 * width, 102 * width);
        staging.stage(
            vec![record(0, first, 1, 0), record(0, second, 1, 0)],
            &mut ingestion,
            at(0),
            &metrics,
        );
        for window in ingestion.close() {
            staging.take(window);
        }
        // A gap in the first window (sequence 1 lost), and a new instance id's
        // delta whose full was lost.
        let (_, counted) = stage(
            &mut staging,
            vec![record(0, first, 1, 2), record(0, first, 2, 1)],
            &mut ingestion,
            at(100),
        );
        assert_eq!(counted.held, 2);
        assert!(staging
            .expire_held(&ingestion, at(100 + wait - 1), &metrics)
            .is_empty());
        assert_eq!(
            staging.expire_held(&ingestion, at(100 + wait), &metrics),
            [ClosedWindow {
                group: 0,
                end_ms: first
            }]
        );
        assert!(staging.held.is_empty());
        // Its base, late: the window is incomplete, nothing is applied.
        let (outcome, counted) = stage(
            &mut staging,
            vec![record(0, first, 1, 1), record(0, second, 1, 1)],
            &mut ingestion,
            at(200 + wait),
        );
        assert_eq!((counted.incomplete, counted.merged_late), (1, 1));
        assert_eq!(
            outcome.late.keys().map(|w| w.end_ms).collect::<Vec<_>>(),
            [second]
        );
        // An open window's delta whose full never comes.
        staging.stage(
            vec![record(0, third, 1, 1)],
            &mut ingestion,
            at(300 + wait),
            &metrics,
        );
        assert_eq!(
            staging.expire_held(&ingestion, at(300 + 2 * wait), &metrics),
            [ClosedWindow {
                group: 0,
                end_ms: third
            }]
        );
        assert!(staging
            .expire_held(&ingestion, at(400 + 2 * wait), &metrics)
            .is_empty());
    }
}
