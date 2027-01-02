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
//!
//! The answers share their label maps: a query's answers over time mostly
//! have the same series, and a map takes many times the 16 bytes of a
//! sample. So the answer kept holds the cache's map of each label set
//! instead of its own, and `max_bytes` counts that map once, for as long
//! as any answer kept holds it.

use std::collections::hash_map::{self, HashMap};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;

use crate::{Answer, LabelSet, ResultSample};
use asap_storage_engine::ViewStore;

/// An entry's key: the query root and the evaluation time.
type Key = (PhysicalASAPNodeId, i64);

struct Entry {
    answer: Answer,
    /// The revision of the views it was computed from; `None`: it read
    /// none, so no revision makes it stale.
    views_revision: Option<u64>,
    /// When it was last read or stored, on the cache's use clock.
    used: u64,
}

#[derive(Default)]
struct Entries {
    /// A tree, not a hash table: its memory shrinks with its entries when
    /// fewer, larger answers replace many small ones.
    by_key: BTreeMap<Key, Entry>,
    /// Keys by last use, least recent first.
    by_use: BTreeMap<u64, Key>,
    /// Each label set the query built, with how many samples of the
    /// answers kept hold this map.
    labels: HashMap<Arc<LabelSet>, usize, ahash::RandomState>,
    clock: u64,
    /// The bytes of the answers and of `labels`.
    bytes: usize,
}

impl Entries {
    fn remove(&mut self, key: Key) -> Option<Entry> {
        let entry = self.by_key.remove(&key)?;
        self.by_use.remove(&entry.used);
        self.bytes -= answer_bytes(&entry.answer);
        for sample in entry.answer.iter() {
            let hash_map::Entry::Occupied(mut held) = self.labels.entry(sample.labels.clone())
            else {
                continue;
            };
            // An input series' own map, of the same labels, is not counted.
            if !Arc::ptr_eq(held.key(), &sample.labels) {
                continue;
            }
            *held.get_mut() -= 1;
            if *held.get() == 0 {
                self.bytes -= labels_bytes(held.key());
                held.remove();
            }
        }
        Some(entry)
    }

    /// Makes `samples`, about to be kept, hold the map of `labels` in place
    /// of each map only they hold, and puts the maps replaced in `replaced`.
    /// A map held elsewhere is left as it is, whether or not an answer
    /// keeps it: an input series' map, which the interner never forgets, or
    /// one of [`asap_storage_engine::result_labels`], whose table never
    /// forgets a map either.
    fn share_labels(&mut self, samples: &mut [ResultSample], replaced: &mut Vec<Arc<LabelSet>>) {
        for sample in samples {
            if Arc::strong_count(&sample.labels) > 1 {
                continue;
            }
            let held = self.labels.entry(sample.labels.clone());
            if matches!(held, hash_map::Entry::Vacant(_)) {
                self.bytes += labels_bytes(&sample.labels);
            }
            replaced.push(std::mem::replace(&mut sample.labels, held.key().clone()));
            *held.or_insert(0) += 1;
        }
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
            .and_then(|entry| entry.views_revision)
            .is_some_and(|revision| views.changed_since(revision, time_ms))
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

    /// Keeps `samples`, `root`'s final answer at `time_ms`, computed from
    /// views at `views_revision` (`None`: from raw samples only), then
    /// drops the least recently used beyond `max_bytes`. Returns the
    /// answer, which shares its label maps with the answers kept.
    pub(crate) fn insert(
        &self,
        root: PhysicalASAPNodeId,
        time_ms: i64,
        mut samples: Vec<ResultSample>,
        views_revision: Option<u64>,
    ) -> Answer {
        // Declared before the lock is taken, so freed after it is released:
        // freeing thousands of label maps would make the lookups wait.
        let mut replaced = Vec::with_capacity(samples.len());
        let mut dropped = Vec::new();
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let entries = &mut *entries;
        entries.clock += 1;
        let used = entries.clock;
        dropped.extend(entries.remove((root, time_ms)));
        entries.share_labels(&mut samples, &mut replaced);
        let answer = Arc::new(samples);
        entries.bytes += answer_bytes(&answer);
        entries.by_key.insert(
            (root, time_ms),
            Entry {
                answer: answer.clone(),
                views_revision,
                used,
            },
        );
        entries.by_use.insert(used, (root, time_ms));
        let mut evicted = 0;
        while entries.bytes > self.max_bytes {
            let Some((_, &key)) = entries.by_use.first_key_value() else {
                break;
            };
            dropped.extend(entries.remove(key));
            evicted += 1;
        }
        self.evictions.fetch_add(evicted, Ordering::Relaxed);
        answer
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

/// The most memory an allocation of `bytes` takes with glibc's allocator
/// or jemalloc (the `asapdb` executable's): its size is rounded up to one
/// of four per power of two, and a header (glibc) or, from 16 KiB on, a
/// page more (jemalloc) is added.
fn allocated_bytes(bytes: usize) -> usize {
    let rounded = bytes.next_multiple_of((bytes.next_power_of_two() / 8).max(16));
    rounded + if rounded < 16 << 10 { 16 } else { 4 << 10 }
}

/// The bytes an answer kept takes, without its label maps
/// ([`labels_bytes`]): its slots in `by_key` and `by_use`, whose nodes may
/// be half empty, and its samples.
fn answer_bytes(answer: &[ResultSample]) -> usize {
    let slots = std::mem::size_of::<(Key, Entry)>() + std::mem::size_of::<(u64, Key)>();
    // The `Arc`'s two counts and the `Vec`.
    let header = 2 * std::mem::size_of::<usize>() + std::mem::size_of::<Vec<ResultSample>>();
    5 * slots / 2 + allocated_bytes(header) + allocated_bytes(std::mem::size_of_val(answer))
}

/// The bytes a label map takes in `Entries::labels`: its slot, which may be
/// half of the table's, and what it allocates: the `Arc`, the names and
/// values, and the tree's nodes. A node has room for 11 labels, however few
/// it holds: one for up to 5 labels is most of the map.
fn labels_bytes(labels: &LabelSet) -> usize {
    let slot = 5 * std::mem::size_of::<(Arc<LabelSet>, usize)>() / 2;
    let header = 2 * std::mem::size_of::<usize>() + std::mem::size_of::<LabelSet>();
    let node = 11 * std::mem::size_of::<(String, String)>() + 2 * std::mem::size_of::<usize>();
    let texts: usize = labels
        .iter()
        .map(|(name, value)| allocated_bytes(name.capacity()) + allocated_bytes(value.capacity()))
        .sum();
    // A tree of n labels has at most 1 + n / 6 nodes.
    slot + allocated_bytes(header) + (1 + labels.len() / 6) * allocated_bytes(node) + texts
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer with the series `jobs`, whose label maps only it holds, as
    /// the query engine builds them for `by (job)`.
    fn answer(jobs: std::ops::Range<usize>) -> Vec<ResultSample> {
        jobs.map(|i| ResultSample {
            labels: Arc::new([("job".to_string(), format!("j{i}"))].into()),
            value: i as f64,
        })
        .collect()
    }

    /// An answer is read back by its root and time only.
    #[test]
    fn reads_an_answer_back_by_its_root_and_time() {
        let views = ViewStore::default();
        let cache = ResultCache::new(usize::MAX);
        cache.insert(1, 10_000, answer(0..2), None);
        assert_eq!(cache.get(1, 10_000, &views).unwrap().len(), 2);
        assert!(cache.get(2, 10_000, &views).is_none());
        assert!(cache.get(1, 20_000, &views).is_none());
        assert_eq!((cache.hits(), cache.misses()), (1, 2));
    }

    /// Answers without a sample count towards `max_bytes` too: a query that
    /// matches no series cannot fill the memory with entries.
    #[test]
    fn evicts_empty_answers_by_bytes() {
        let cache = ResultCache::new(10 * answer_bytes(&[]));
        for time_ms in 0..100 {
            cache.insert(1, time_ms, answer(0..0), None);
        }
        assert_eq!(cache.len(), 10);
        assert_eq!(cache.evictions(), 90);
    }

    /// Beyond `max_bytes`, the least recently used answer goes first.
    #[test]
    fn evicts_least_recently_used_by_bytes() {
        let samples = answer(0..10);
        let labels: usize = samples.iter().map(|s| labels_bytes(&s.labels)).sum();
        let max_bytes = labels + 2 * answer_bytes(&samples);
        let views = ViewStore::default();
        let cache = ResultCache::new(max_bytes);
        cache.insert(1, 1, answer(0..10), None);
        cache.insert(1, 2, answer(0..10), None);
        cache.get(1, 1, &views);
        cache.insert(1, 3, answer(0..10), None);
        assert!(cache.get(1, 1, &views).is_some());
        assert!(cache.get(1, 2, &views).is_none(), "least recently used");
        assert!(cache.get(1, 3, &views).is_some());
        assert_eq!(cache.bytes(), max_bytes);
        assert_eq!(cache.evictions(), 1);
    }

    /// Answers with the same series share one map per series, which counts
    /// towards `max_bytes` once and until the last answer holding it goes.
    #[test]
    fn a_label_map_is_shared_and_counted_while_an_answer_holds_it() {
        let labels: usize = answer(0..3).iter().map(|s| labels_bytes(&s.labels)).sum();
        let cache = ResultCache::new(usize::MAX);
        let first = cache.insert(1, 1, answer(0..2), None);
        // Another query's answer, with one series more.
        let second = cache.insert(2, 1, answer(0..3), None);
        assert!(Arc::ptr_eq(&first[0].labels, &second[0].labels));
        let samples = answer_bytes(&first) + answer_bytes(&second);
        assert_eq!(cache.bytes(), labels + samples);
        let remove = |key| cache.entries.lock().unwrap().remove(key);
        remove((1, 1));
        assert_eq!(cache.bytes(), labels + answer_bytes(&second));
        remove((2, 1));
        assert_eq!(cache.bytes(), 0);
        assert!(cache.entries.lock().unwrap().labels.is_empty());
    }

    /// An input series' map, which the interner keeps, is not counted: also
    /// next to a counted map of the same labels.
    #[test]
    fn an_input_series_labels_are_not_counted() {
        let interned = answer(0..1);
        let cache = ResultCache::new(usize::MAX);
        let built = cache.insert(1, 1, answer(0..1), None);
        let bytes = cache.bytes();
        let input = cache.insert(1, 2, interned.clone(), None);
        assert!(Arc::ptr_eq(&input[0].labels, &interned[0].labels));
        assert_eq!(cache.bytes(), bytes + answer_bytes(&input));
        cache.entries.lock().unwrap().remove((1, 2));
        assert_eq!(cache.bytes(), bytes);
        drop(built);
        cache.entries.lock().unwrap().remove((1, 1));
        assert_eq!(cache.bytes(), 0);
    }
}
