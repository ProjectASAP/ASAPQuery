//! Series interning: each label set is mapped to one shared [`Series`], with
//! a `u32` id, once, when Remote Write delivers it, and its identity text
//! (the canonical JSON of its labels) is computed then. The raw store's
//! chunks hold each row's series as an index into their series, and the
//! metric is read from the series, so no stage builds, hashes or compares a
//! label map per sample.
//!
//! The interner is process-wide: ids are the same for a label set whichever
//! request, worker or query thread meets it. It never forgets a series, so
//! a series is a `&'static Series`: holding or passing one on (once per
//! sample, from decode through ingestion to the raw store) writes no
//! reference count shared between threads.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hasher};
use std::ops::Deref;
use std::sync::{Arc, OnceLock, RwLock};

use ahash::RandomState;

/// One label set, interned.
#[derive(Debug)]
pub struct Series {
    /// The series' id, dense from 0 in the order series are first seen.
    pub id: u32,
    /// The `__name__` label (empty without one), interned: every series of
    /// a metric shares this one, so two series' metrics are equal exactly
    /// when the pointers are ([`Self::metric_key`]).
    pub metric: Arc<str>,
    /// The canonical JSON of every label, `__name__` included: the series
    /// identity column of a raw-data read, computed once when interned.
    pub identity: Arc<str>,
    /// Shared with every query result row of this series.
    labels: Arc<BTreeMap<String, String>>,
    /// Each label's name id ([`label_name_ids`]) and value hash
    /// ([`label_value_hash`]), in label order: a raw read's label selection
    /// judges the series by them without reading its texts.
    name_ids_and_value_hashes: Box<[(u32, u32)]>,
}

impl Series {
    /// Its metric's identity: equal for two series exactly when their
    /// metric names are, compared without reading the names.
    pub fn metric_key(&self) -> usize {
        Arc::as_ptr(&self.metric) as *const u8 as usize
    }

    /// The label set, shared: a query result row of this series holds it
    /// without copying.
    pub fn labels(&self) -> &Arc<BTreeMap<String, String>> {
        &self.labels
    }

    /// The hash ([`label_value_hash`]) of its value of the label whose
    /// name id is `name_id` ([`label_name_ids`]); `None` when it lacks the
    /// label. Of pairs repeating a name, the last one, as the label map
    /// keeps.
    pub(crate) fn value_hash(&self, name_id: u32) -> Option<u32> {
        self.name_ids_and_value_hashes
            .iter()
            .rev()
            .find(|(name, _)| *name == name_id)
            .map(|&(_, hash)| hash)
    }
}

impl Deref for Series {
    type Target = BTreeMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.labels
    }
}

impl PartialEq for Series {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for Series {}

impl PartialOrd for Series {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Series {
    /// By labels, as Prometheus orders series.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        if self.id == other.id {
            return std::cmp::Ordering::Equal;
        }
        self.labels.cmp(&other.labels)
    }
}

impl std::hash::Hash for Series {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u32(self.id);
    }
}

#[derive(Default)]
struct Interner {
    /// Series ids by label-set hash; a hash collision lists several.
    by_hash: ahash::HashMap<u64, Vec<u32>>,
    /// Series ids by identity text, for reading a query result's series
    /// back without parsing its JSON.
    by_identity: ahash::HashMap<Arc<str>, u32>,
    /// Every metric name, shared by its series.
    metrics: ahash::HashSet<Arc<str>>,
    series: Vec<&'static Series>,
    /// Every label name with its id, dense from 0 in the order names are
    /// first seen: few, as label names are. A name gets its id when the
    /// first series holding it is interned, under the same write lock.
    label_name_ids: ahash::HashMap<Box<str>, u32>,
}

fn interner() -> &'static RwLock<Interner> {
    static INTERNER: OnceLock<RwLock<Interner>> = OnceLock::new();
    INTERNER.get_or_init(|| RwLock::new(Interner::default()))
}

/// Fixed seeds, so a label set hashes (and shards) the same in every run.
fn hasher() -> ahash::AHasher {
    RandomState::with_seeds(0x5eed_0001, 0x5eed_0002, 0x5eed_0003, 0x5eed_0004).build_hasher()
}

/// The hash of `pairs`, sorted by name: each name and value with its
/// length, so a byte moving across a boundary changes the hash.
fn hash_sorted<'a>(pairs: impl Iterator<Item = (&'a str, &'a str)>) -> u64 {
    let mut hasher = hasher();
    for (name, value) in pairs {
        hasher.write_usize(name.len());
        hasher.write(name.as_bytes());
        hasher.write_usize(value.len());
        hasher.write(value.as_bytes());
    }
    hasher.finish()
}

/// A label name without an id yet, while its series is being interned.
const NEW_NAME: u32 = u32::MAX;

/// The hash a series keeps of a label value ([`Series::value_hash`]),
/// whichever label holds it. Two values may share a hash: a read judging
/// series by value hashes may keep a series holding neither of its values
/// (a false positive, removed when the executor re-applies the `Scan`'s
/// predicates), and never drops one holding one of them.
pub(crate) fn label_value_hash(value: &str) -> u32 {
    // Tests force a collision: `"v~collides"` hashes as `"v"`.
    #[cfg(test)]
    if let Some(colliding) = value.strip_suffix("~collides") {
        return label_value_hash(colliding);
    }
    let mut hasher = hasher();
    hasher.write(value.as_bytes());
    hasher.finish() as u32
}

/// The id of each of `names` as a label name ([`Series::value_hash`]),
/// `None` for a name no series holds, and the number of series interned
/// then, read under one lock: a name without an id is held by none of the
/// series below that number, which were interned before.
pub(crate) fn label_name_ids<'a>(names: impl Iterator<Item = &'a str>) -> (Vec<Option<u32>>, u32) {
    let interner = interner().read().expect("interner lock");
    let ids = names
        .map(|name| interner.label_name_ids.get(name).copied())
        .collect();
    (ids, interner.series.len() as u32)
}

/// The series of the label pairs `pairs`, in any order (Remote Write sends
/// them sorted by name); interned on first sight.
pub fn intern_pairs<N: AsRef<str>, V: AsRef<str>>(pairs: &[(N, V)]) -> &'static Series {
    let mut sorted: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(n, v)| (n.as_ref(), v.as_ref()))
        .collect();
    if !sorted.windows(2).all(|w| w[0].0 <= w[1].0) {
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
    }
    let hash = hash_sorted(sorted.iter().copied());
    let matches = |series: &Series| {
        series.labels.len() == sorted.len()
            && series
                .labels
                .iter()
                .zip(&sorted)
                .all(|((n, v), (name, value))| n == name && v == value)
    };
    // A new series' label name ids are read under the read lock
    // (`NEW_NAME`: a name no series holds yet) and its value hashes taken
    // outside any lock: the write lock only gives new names their ids.
    let (mut name_ids_and_value_hashes, names_known): (Box<[(u32, u32)]>, bool) = {
        let interner = interner().read().expect("interner lock");
        for &id in interner.by_hash.get(&hash).into_iter().flatten() {
            let series = interner.series[id as usize];
            if matches(series) {
                return series;
            }
        }
        let name_ids: Box<[(u32, u32)]> = sorted
            .iter()
            .map(|(name, _)| {
                (
                    interner
                        .label_name_ids
                        .get(*name)
                        .map_or(NEW_NAME, |&id| id),
                    0,
                )
            })
            .collect();
        let known = name_ids.iter().all(|&(id, _)| id != NEW_NAME);
        (name_ids, known)
    };
    for ((_, hash), (_, value)) in name_ids_and_value_hashes.iter_mut().zip(&sorted) {
        *hash = label_value_hash(value);
    }
    let mut interner = interner().write().expect("interner lock");
    for &id in interner.by_hash.get(&hash).into_iter().flatten() {
        let series = interner.series[id as usize];
        if matches(series) {
            return series;
        }
    }
    let labels: BTreeMap<String, String> = sorted
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    let id = u32::try_from(interner.series.len()).expect("fewer than 2^32 series");
    if !names_known {
        for ((name_id, _), (name, _)) in name_ids_and_value_hashes.iter_mut().zip(&sorted) {
            if *name_id == NEW_NAME {
                let count = u32::try_from(interner.label_name_ids.len())
                    .ok()
                    .filter(|&count| count != NEW_NAME)
                    .expect("fewer than 2^32 - 1 label names");
                *name_id = *interner
                    .label_name_ids
                    .entry((*name).into())
                    .or_insert(count);
            }
        }
    }
    let name = labels.get("__name__").map_or("", String::as_str);
    let metric = match interner.metrics.get(name) {
        Some(metric) => metric.clone(),
        None => {
            let metric: Arc<str> = name.into();
            interner.metrics.insert(metric.clone());
            metric
        }
    };
    // Never freed: the interner keeps every series.
    let series: &'static Series = Box::leak(Box::new(Series {
        id,
        metric,
        identity: serde_json::to_string(&labels)
            .expect("labels serialize")
            .into(),
        labels: Arc::new(labels),
        name_ids_and_value_hashes,
    }));
    interner.series.push(series);
    interner.by_hash.entry(hash).or_default().push(id);
    interner.by_identity.insert(series.identity.clone(), id);
    series
}

/// The interned series whose identity text is `identity`, if one is: a
/// query result row of an input series, rather than one whose labels the
/// query changed.
pub fn by_identity(identity: &str) -> Option<&'static Series> {
    let interner = interner().read().expect("interner lock");
    let id = *interner.by_identity.get(identity)?;
    Some(interner.series[id as usize])
}

/// A series' label set, shared by every row and answer that carries it.
pub type Labels = Arc<BTreeMap<String, String>>;

/// The labels of a query result series whose identity text is `identity`
/// and that is not an input series (the query changed its labels, e.g.
/// `max_over_time` drops `__name__`): parsed once and shared by every
/// result row and cached answer of that series. Never forgets a label
/// set, as the interner never forgets a series.
pub fn result_labels(identity: &str) -> Result<Labels, serde_json::Error> {
    static RESULT_LABELS: OnceLock<RwLock<ahash::HashMap<Arc<str>, Labels>>> = OnceLock::new();
    let table = RESULT_LABELS.get_or_init(RwLock::default);
    if let Some(labels) = table.read().expect("result labels lock").get(identity) {
        return Ok(labels.clone());
    }
    let labels: Labels = Arc::new(serde_json::from_str(identity)?);
    Ok(table
        .write()
        .expect("result labels lock")
        .entry(identity.into())
        .or_insert(labels)
        .clone())
}

/// The labels of the series whose identity text is `identity`: an
/// interned series' own (no parse), else parsed once ([`result_labels`]);
/// `None` when `identity` is not a label set's JSON.
pub(crate) fn labels_of_identity(identity: &str) -> Option<Arc<BTreeMap<String, String>>> {
    match by_identity(identity) {
        Some(series) => Some(series.labels().clone()),
        None => result_labels(identity).ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Series of one metric share its interned name, so metrics compare by
    /// pointer; series of different metrics do not.
    #[test]
    fn series_of_one_metric_share_its_name() {
        let a = intern_pairs(&[("__name__", "m_interned"), ("i", "1")]);
        let b = intern_pairs(&[("i", "2"), ("__name__", "m_interned")]);
        let other = intern_pairs(&[("__name__", "m_interned_other"), ("i", "1")]);
        let unnamed = intern_pairs(&[("i", "1")]);
        assert!(Arc::ptr_eq(&a.metric, &b.metric));
        assert_eq!(a.metric_key(), b.metric_key());
        assert_ne!(a.metric_key(), other.metric_key());
        assert_ne!(a.metric_key(), unnamed.metric_key());
        assert_eq!(&*unnamed.metric, "");
    }

    /// Label sets that differ only in where a value ends, or in quotes and
    /// escapes, are different series, and each identity text reads back
    /// as exactly its labels: the identity is the label map's JSON, not a
    /// joined `name=value;` text.
    #[test]
    fn values_holding_separators_are_different_series() {
        let sets: [&[(&str, &str)]; 7] = [
            &[("__name__", "m_sep"), ("a", "b"), ("c", "d")],
            &[("__name__", "m_sep"), ("a", "b;c=d")],
            &[("__name__", "m_sep"), ("a", "b;c=d;")],
            &[("__name__", "m_sep"), ("a", "b"), ("c", "d;")],
            &[("__name__", "m_sep"), ("a", r#"b", c="d"#)],
            &[("__name__", "m_sep"), ("a", "b\\"), ("c", "d")],
            &[("__name__", "m_sep"), ("a", "line\nbreak \u{85} \u{4e16}")],
        ];
        let series: Vec<&Series> = sets.iter().map(|set| intern_pairs(set)).collect();
        let ids: std::collections::BTreeSet<u32> = series.iter().map(|s| s.id).collect();
        assert_eq!(ids.len(), sets.len());
        for (series, set) in series.iter().zip(sets) {
            let want: BTreeMap<String, String> = set
                .iter()
                .map(|(n, v)| (n.to_string(), v.to_string()))
                .collect();
            assert_eq!(*labels_of_identity(&series.identity).unwrap(), want);
            assert_eq!(by_identity(&series.identity).unwrap().id, series.id);
        }
    }

    /// Interning new series from 16 threads at once, as Remote Write
    /// workers do: 700,000 series of the read benchmark's shape
    /// (`store::tests::bench_filtered_read_of_many_series`), each thread
    /// interning its own 43,750, then interning them all again (every one
    /// already interned). Median of 3 rounds, each of new series. Run with
    /// `cargo test --release -p asap-storage-engine --lib bench_interning -- --ignored --nocapture`.
    #[test]
    #[ignore = "benchmark: 2.1M series; run in release with --ignored --nocapture"]
    fn bench_interning_from_16_threads() {
        const SERIES: usize = 700_000;
        const THREADS: usize = 16;
        let label_sets = |round: usize, thread: usize| -> Vec<[(String, String); 6]> {
            (thread..SERIES)
                .step_by(THREADS)
                .map(|i| {
                    [
                        ("__name__".into(), format!("m_bench_interning_{round}")),
                        ("env".into(), format!("env-{}", i % 3)),
                        ("instance".into(), format!("host-{i}")),
                        ("job".into(), format!("job-{}", i % 20)),
                        ("region".into(), format!("region-{}", i % 8)),
                        ("service".into(), format!("svc-{}", i % 1_000)),
                    ]
                })
                .collect()
        };
        // Each thread's interning time of its label sets, after every
        // thread has built its own.
        let intern_from_threads = |sets: &[Vec<[(String, String); 6]>]| {
            let started = std::sync::Barrier::new(THREADS + 1);
            std::thread::scope(|scope| {
                for one in sets {
                    let started = &started;
                    scope.spawn(move || {
                        started.wait();
                        for pairs in one {
                            intern_pairs(pairs);
                        }
                    });
                }
                started.wait();
                std::time::Instant::now()
            })
            .elapsed()
            .as_secs_f64()
                * 1e3
        };
        let (mut new, mut again) = (Vec::new(), Vec::new());
        for round in 0..3 {
            let sets: Vec<_> = (0..THREADS).map(|t| label_sets(round, t)).collect();
            new.push(intern_from_threads(&sets));
            again.push(intern_from_threads(&sets));
        }
        new.sort_by(f64::total_cmp);
        again.sort_by(f64::total_cmp);
        println!(
            "interning {SERIES} new series from {THREADS} threads: median {:.0} ms of \
             {new:.0?} ({:.0} series/s); again: median {:.0} ms of {again:.0?}",
            new[1],
            SERIES as f64 / new[1] * 1e3,
            again[1]
        );
    }
}
