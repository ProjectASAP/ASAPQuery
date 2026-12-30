//! The query-time results ([`QueryTimeResults`]): each query-time
//! `OneEvaluation` node's output at one evaluation time, computed once and
//! shared by the queries at that time.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_executor::Batch;
use asap_storage_engine::{DataRevision, Snapshot};

/// One query-time result's state.
enum ResultState<E> {
    /// Its first reader is computing it; others wait on the entry.
    Computing,
    /// Computed: the rows and their bytes.
    Done(Arc<Vec<Batch>>, usize),
    /// Its computation failed; the readers that waited get the error.
    Failed(E),
}

/// One query-time result and the condition its waiters wait on.
type QueryTimeEntry<E> = Arc<(Mutex<ResultState<E>>, Condvar)>;

/// The query-time results by `(T, node)`, each with the revision of the
/// stored data it was computed from.
type QueryTimeEntries<E> = BTreeMap<(i64, PhysicalASAPNodeId), (DataRevision, QueryTimeEntry<E>)>;

/// The query-time results: the output of each
/// query-time `OneEvaluation` node at one evaluation time `T`, shared by
/// every query run at `T` that reads it, keyed by `(T, node)`. Query
/// workers write it during their runs, so unlike the ingestion-time views
/// it is not a published snapshot. A missing result is computed by the
/// first run that needs it while the others wait for it (single flight);
/// a failure reaches the runs that waited and is not kept. A result of a
/// node that reads raw data is kept only at a time the watermark has
/// passed (its inputs are complete); one at a later time is computed by
/// each run that needs it. A result of a node that reads only views is
/// kept at any time: it was computed, so every view window it read was
/// stored, and a window never changes but by a revision (as a root's final
/// answer in the result cache). A result is kept while `T` is within
/// `retention_ms` of the watermark or of the newest time just kept,
/// whichever is later, and the oldest are dropped while more than
/// `max_bytes` are held. A result read from views or raw data that late
/// samples changed since ([`Snapshot::changed_since`]) is computed again.
pub struct QueryTimeResults<E> {
    entries: Mutex<QueryTimeEntries<E>>,
    retention_ms: i64,
    max_bytes: usize,
    bytes: AtomicU64,
    computes: AtomicU64,
    hits: AtomicU64,
}

impl<E: Clone> QueryTimeResults<E> {
    pub(crate) fn new(retention_ms: i64, max_bytes: usize) -> Self {
        Self {
            entries: Mutex::default(),
            retention_ms,
            max_bytes,
            bytes: AtomicU64::new(0),
            computes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        }
    }

    /// `node`'s output at `time_ms`, as of `snapshot`: stored, or computed now
    /// by `compute` (once, however many runs ask at once, when `node` reads
    /// only views, `reads_raw_data` false, or `time_ms` is at or before
    /// `watermark_ms`; by each run otherwise).
    pub(crate) fn get_or_compute(
        &self,
        node: PhysicalASAPNodeId,
        time_ms: i64,
        watermark_ms: Option<i64>,
        reads_raw_data: bool,
        snapshot: &Snapshot,
        compute: impl FnOnce() -> Result<Vec<Batch>, E>,
    ) -> Result<Arc<Vec<Batch>>, E> {
        if reads_raw_data && watermark_ms.is_none_or(|watermark| time_ms > watermark) {
            self.computes.fetch_add(1, Ordering::Relaxed);
            return compute().map(Arc::new);
        }
        let (entry, computer) = {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            match entries.get(&(time_ms, node)) {
                Some((revision, entry)) if !snapshot.changed_since(*revision, time_ms) => {
                    (entry.clone(), false)
                }
                stale => {
                    if let Some((_, stale)) = stale {
                        let bytes = match &*stale.0.lock().unwrap_or_else(|e| e.into_inner()) {
                            ResultState::Done(_, bytes) => *bytes,
                            _ => 0,
                        };
                        self.bytes.fetch_sub(bytes as u64, Ordering::Relaxed);
                    }
                    let entry: QueryTimeEntry<E> =
                        Arc::new((Mutex::new(ResultState::Computing), Condvar::new()));
                    entries.insert(
                        (time_ms, node),
                        (snapshot.revision(reads_raw_data), entry.clone()),
                    );
                    (entry, true)
                }
            }
        };
        let (state, done) = &*entry;
        if !computer {
            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
            while matches!(*state, ResultState::Computing) {
                state = done.wait(state).unwrap_or_else(|e| e.into_inner());
            }
            self.hits.fetch_add(1, Ordering::Relaxed);
            return match &*state {
                ResultState::Done(batches, _) => Ok(batches.clone()),
                ResultState::Failed(error) => Err(error.clone()),
                ResultState::Computing => unreachable!("waited above"),
            };
        }
        self.computes.fetch_add(1, Ordering::Relaxed);
        let result = compute().map(Arc::new);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let held = entries
            .get(&(time_ms, node))
            .is_some_and(|(_, held)| Arc::ptr_eq(held, &entry));
        {
            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
            *state = match &result {
                Ok(batches) => {
                    let bytes = batches.iter().map(Batch::memory_bytes).sum::<usize>();
                    if held {
                        self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
                    }
                    ResultState::Done(batches.clone(), bytes)
                }
                Err(error) => ResultState::Failed(error.clone()),
            };
            done.notify_all();
        }
        if result.is_err() && held {
            entries.remove(&(time_ms, node));
        }
        // Retention counts back from the watermark or from the time just
        // kept, a time whose inputs were complete: never from a client's
        // time no stored window reaches (its run failed).
        let kept_ms = (held && result.is_ok()).then_some(time_ms);
        if let Some(horizon_ms) = watermark_ms.max(kept_ms) {
            self.drop_old(&mut entries, horizon_ms);
        }
        result
    }

    /// Drops the results more than the retention behind `watermark_ms`,
    /// then the oldest while more than `max_bytes` are held; never one
    /// being computed (its computer finds it gone and does not count it).
    fn drop_old(&self, entries: &mut QueryTimeEntries<E>, watermark_ms: i64) {
        let oldest_kept_ms = watermark_ms.saturating_sub(self.retention_ms);
        let keys: Vec<(i64, PhysicalASAPNodeId)> = entries.keys().copied().collect();
        for key in keys {
            let expired = key.0 < oldest_kept_ms;
            let over = self.bytes.load(Ordering::Relaxed) as usize > self.max_bytes;
            if !expired && !over {
                break;
            }
            let bytes = {
                let Ok(state) = entries[&key].1 .0.try_lock() else {
                    continue;
                };
                match &*state {
                    ResultState::Computing => continue,
                    ResultState::Done(_, bytes) => *bytes,
                    ResultState::Failed(_) => 0,
                }
            };
            entries.remove(&key);
            self.bytes.fetch_sub(bytes as u64, Ordering::Relaxed);
        }
    }

    /// Bytes of the results held.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Results held, computed or being computed.
    pub fn len(&self) -> usize {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Results computed so far (misses), kept or not.
    pub fn computes(&self) -> u64 {
        self.computes.load(Ordering::Relaxed)
    }

    /// Reads served by a result another run computed, waiting for it if
    /// needed.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_snapshot() -> Snapshot {
        asap_storage_engine::open(Default::default()).2.current()
    }

    /// A query-time result at a time the watermark has passed is computed
    /// once and then read; one past the watermark is not kept; a failed
    /// computation is not kept; results more than the retention behind the
    /// watermark are dropped and their bytes released.
    #[test]
    fn query_time_results_are_computed_once_and_expire() {
        let results = QueryTimeResults::<()>::new(10_000, usize::MAX);
        let ok = || Ok::<_, ()>(Vec::new());
        let watermark = Some(1_000);
        results
            .get_or_compute(7, 1_000, watermark, true, &empty_snapshot(), ok)
            .unwrap();
        results
            .get_or_compute(7, 1_000, watermark, true, &empty_snapshot(), ok)
            .unwrap();
        assert_eq!((results.computes(), results.hits()), (1, 1));
        // Past the watermark (a client's far-future time): not kept.
        results
            .get_or_compute(7, 99_000, watermark, true, &empty_snapshot(), ok)
            .unwrap();
        results
            .get_or_compute(7, 99_000, watermark, true, &empty_snapshot(), ok)
            .unwrap();
        assert_eq!((results.computes(), results.len()), (3, 1));
        assert!(results
            .get_or_compute(8, 1_000, watermark, true, &empty_snapshot(), || Err(()))
            .is_err());
        assert_eq!(results.len(), 1);
        results
            .get_or_compute(8, 1_000, watermark, true, &empty_snapshot(), ok)
            .unwrap();
        assert_eq!(results.len(), 2);
        // Retention counts back from the watermark, not from client times.
        results
            .get_or_compute(7, 11_000, Some(11_000), true, &empty_snapshot(), ok)
            .unwrap();
        assert_eq!(results.len(), 3);
        results
            .get_or_compute(7, 11_001, Some(11_001), true, &empty_snapshot(), ok)
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results.bytes(), 0);
    }

    /// A query-time result of a node that reads only views (a merge of
    /// collector view windows, with no raw data and so no watermark) is
    /// computed once and then read, past the watermark too; a failed run (a
    /// client's time no stored window reaches) is not kept and does not
    /// move the retention; retention counts back from the newest time kept.
    #[test]
    fn query_time_results_of_a_node_reading_only_views_need_no_watermark() {
        let results = QueryTimeResults::<()>::new(10_000, usize::MAX);
        let snapshot = empty_snapshot();
        let ok = || Ok::<_, ()>(Vec::new());
        for _ in 0..2 {
            results
                .get_or_compute(7, 1_000, None, false, &snapshot, ok)
                .unwrap();
        }
        assert_eq!((results.computes(), results.hits()), (1, 1));
        for _ in 0..2 {
            results
                .get_or_compute(7, 5_000, Some(2_000), false, &snapshot, ok)
                .unwrap();
        }
        assert_eq!(
            (results.computes(), results.hits(), results.len()),
            (2, 2, 2)
        );
        // A far-future time whose run fails evicts nothing.
        assert!(results
            .get_or_compute(7, 99_000, None, false, &snapshot, || Err(()))
            .is_err());
        assert_eq!(results.len(), 2);
        // A newer time kept: results more than the retention behind it go.
        results
            .get_or_compute(7, 11_001, None, false, &snapshot, ok)
            .unwrap();
        assert_eq!(results.len(), 2);
    }

    /// Runs waiting for a result being computed get its value, or its
    /// failure, without computing it themselves.
    #[test]
    fn waiters_share_the_computers_result_or_failure() {
        for fails in [false, true] {
            let results = Arc::new(QueryTimeResults::<&'static str>::new(10_000, usize::MAX));
            let (started, wait_started) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let computer = {
                let results = results.clone();
                std::thread::spawn(move || {
                    results.get_or_compute(1, 0, Some(0), true, &empty_snapshot(), || {
                        started.send(()).unwrap();
                        released.recv().unwrap();
                        if fails {
                            Err("failed")
                        } else {
                            Ok(Vec::new())
                        }
                    })
                })
            };
            wait_started.recv().unwrap();
            let waiter = {
                let results = results.clone();
                std::thread::spawn(move || {
                    results.get_or_compute(1, 0, Some(0), true, &empty_snapshot(), || {
                        panic!("the waiter computed")
                    })
                })
            };
            // Let the waiter block on the entry before the result is set.
            std::thread::sleep(std::time::Duration::from_millis(100));
            release.send(()).unwrap();
            let (first, second) = (computer.join().unwrap(), waiter.join().unwrap());
            assert_eq!(first.is_err(), fails);
            assert_eq!(second.is_err(), fails);
            assert_eq!(results.computes(), 1);
            assert_eq!(results.len(), usize::from(!fails));
        }
    }
}
