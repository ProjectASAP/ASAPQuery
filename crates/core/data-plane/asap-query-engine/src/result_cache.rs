//! The query result cache: a planned query root's final answer at one
//! evaluation time `T`, kept so a dashboard that refreshes a range panel
//! every few seconds computes only the steps it has not answered before.
//! An instant query at `T` and a range step at `T` share one entry.
//!
//! Only a final answer is kept: one whose inputs can no longer change
//! ([`crate::CompiledQueries`] decides). The least recently used go while
//! more than `max_bytes` are held. An answer's age never drops it: a range
//! reads steps as old as its span, which the plan does not say, and their
//! inputs may be gone, so a dropped step could not be computed again. An
//! answer read from views late samples revised since
//! ([`ViewStore::changed_since`]) is stale: a lookup drops it.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;

use crate::{Answer, ResultSample};
use asap_storage_engine::ViewStore;

/// An entry's key: the query root and the evaluation time.
type Key = (PhysicalASAPNodeId, i64);

struct Entry {
    answer: Answer,
    /// The revision of the views it was computed from.
    revision: u64,
    bytes: usize,
    /// When it was last read or stored, on the cache's use clock.
    used: u64,
}

#[derive(Default)]
struct Entries {
    by_key: HashMap<Key, Entry>,
    /// Keys by last use, least recent first.
    by_use: BTreeMap<u64, Key>,
    clock: u64,
    bytes: usize,
}

impl Entries {
    fn remove(&mut self, key: Key) -> Option<Entry> {
        let entry = self.by_key.remove(&key)?;
        self.by_use.remove(&entry.used);
        self.bytes -= entry.bytes;
        Some(entry)
    }
}

pub struct ResultCache {
    entries: Mutex<Entries>,
    max_bytes: usize,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

impl ResultCache {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            entries: Mutex::default(),
            max_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    /// `root`'s answer at `time_ms`, if kept and no window it read was
    /// revised since, as of `views` (a stale answer is dropped).
    pub(crate) fn get(
        &self,
        root: PhysicalASAPNodeId,
        time_ms: i64,
        views: &ViewStore,
    ) -> Option<Answer> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let entries = &mut *entries;
        entries.clock += 1;
        let clock = entries.clock;
        if entries
            .by_key
            .get(&(root, time_ms))
            .is_some_and(|entry| views.changed_since(entry.revision, time_ms))
        {
            entries.remove((root, time_ms));
        }
        let Some(entry) = entries.by_key.get_mut(&(root, time_ms)) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        entries.by_use.remove(&entry.used);
        entry.used = clock;
        entries.by_use.insert(clock, (root, time_ms));
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(entry.answer.clone())
    }

    /// Keeps `answer`, `root`'s final answer at `time_ms` computed from
    /// views at `revision`, then drops the least recently used beyond
    /// `max_bytes`.
    pub(crate) fn insert(
        &self,
        root: PhysicalASAPNodeId,
        time_ms: i64,
        answer: Answer,
        revision: u64,
    ) {
        let bytes = entry_bytes(&answer);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let entries = &mut *entries;
        entries.clock += 1;
        let used = entries.clock;
        entries.remove((root, time_ms));
        entries.by_key.insert(
            (root, time_ms),
            Entry {
                answer,
                revision,
                bytes,
                used,
            },
        );
        entries.by_use.insert(used, (root, time_ms));
        entries.bytes += bytes;
        let mut evicted = 0;
        while entries.bytes > self.max_bytes {
            let Some((_, &key)) = entries.by_use.first_key_value() else {
                break;
            };
            entries.remove(key);
            evicted += 1;
        }
        self.evictions.fetch_add(evicted, Ordering::Relaxed);
    }

    /// Lookups that found an answer.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Lookups that found none.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    /// Answers dropped to stay within `max_bytes`.
    pub fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    /// Answers kept.
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .by_key
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes of the answers kept (estimated).
    pub fn bytes(&self) -> usize {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).bytes
    }
}

/// The heap bytes an entry takes beside its answer's samples and labels,
/// estimated: its slots in the two maps, which may be half empty, and the
/// answer's `Arc` (two counts) and `Vec`. Without them an empty answer
/// would take nothing, and `max_bytes` would not limit how many are kept.
const ENTRY_BYTES: usize = 2
    * (std::mem::size_of::<(Key, Entry)>() + std::mem::size_of::<(u64, Key)>())
    + 2 * std::mem::size_of::<usize>()
    + std::mem::size_of::<Vec<ResultSample>>();

/// The heap bytes an entry of `answer` takes, estimated: the entry's own
/// ([`ENTRY_BYTES`]), each sample, and each label
/// map only this answer holds (an input series' map is the interner's,
/// shared by every answer of that series) with its names, values and tree
/// nodes.
fn entry_bytes(answer: &[ResultSample]) -> usize {
    const LABEL_NODE_BYTES: usize = 2 * std::mem::size_of::<String>() + 16;
    ENTRY_BYTES
        + std::mem::size_of_val(answer)
        + answer
            .iter()
            .filter(|sample| Arc::strong_count(&sample.labels) == 1)
            .flat_map(|sample| sample.labels.iter())
            .map(|(name, value)| name.capacity() + value.capacity() + LABEL_NODE_BYTES)
            .sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(series: usize) -> Answer {
        Arc::new(
            (0..series)
                .map(|i| ResultSample {
                    labels: Arc::new([("job".to_string(), format!("j{i}"))].into()),
                    value: i as f64,
                })
                .collect(),
        )
    }

    /// An answer is read back by its root and time only.
    #[test]
    fn reads_an_answer_back_by_its_root_and_time() {
        let views = ViewStore::default();
        let cache = ResultCache::new(usize::MAX);
        cache.insert(1, 10_000, answer(2), 0);
        assert_eq!(cache.get(1, 10_000, &views).unwrap().len(), 2);
        assert!(cache.get(2, 10_000, &views).is_none());
        assert!(cache.get(1, 20_000, &views).is_none());
        assert_eq!((cache.hits(), cache.misses()), (1, 2));
    }

    /// Answers without a sample count towards `max_bytes` too: a query that
    /// matches no series cannot fill the memory with entries.
    #[test]
    fn evicts_empty_answers_by_bytes() {
        let cache = ResultCache::new(10 * ENTRY_BYTES);
        for time_ms in 0..100 {
            cache.insert(1, time_ms, answer(0), 0);
        }
        assert_eq!(cache.len(), 10);
        assert_eq!(cache.evictions(), 90);
    }

    /// Beyond `max_bytes`, the least recently used answer goes first.
    #[test]
    fn evicts_least_recently_used_by_bytes() {
        let one = entry_bytes(&answer(10));
        let views = ViewStore::default();
        let cache = ResultCache::new(2 * one);
        cache.insert(1, 1, answer(10), 0);
        cache.insert(1, 2, answer(10), 0);
        cache.get(1, 1, &views);
        cache.insert(1, 3, answer(10), 0);
        assert!(cache.get(1, 1, &views).is_some());
        assert!(cache.get(1, 2, &views).is_none(), "least recently used");
        assert!(cache.get(1, 3, &views).is_some());
        assert_eq!(cache.bytes(), 2 * one);
        assert_eq!(cache.evictions(), 1);
    }
}
