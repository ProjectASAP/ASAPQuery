//! The data plane's time-indexed store, which the executor reads through
//! `asap_executor::sources::DataStore`:
//!
//! - **raw data**: every Remote Write sample of a metric some `Scan` of the
//!   plan reads, as a time series table `(ts, value,
//!   $promql_series_identity, labels...)`. A read
//!   returns the samples in the request's time range; the executor's own
//!   `TimeRange`s keep each window, an instant selector's latest sample per
//!   series, and drop Prometheus stale markers.
//! - **materialized views**: each view's rows, appended by the ingestion
//!   run that refreshed them with the `(start, end]` they cover, kept for
//!   the view's `retention_ms` ([`ViewStore`]). A read returns exactly the
//!   rows tiling the requested range and fails when one is missing.
//!
//! Raw samples are held columnar, by pane ([`RawData`]): a Remote Write
//! request's samples of a pane become one immutable chunk, a pane the
//! watermark has passed is compacted into one chunk, and eviction drops
//! whole panes. A series' identity text is computed once, when it is
//! interned, and each row holds an index into its chunk's series.
//!
//! A run reads a [`Snapshot`]: an immutable snapshot sharing both parts.
//! Each copy of a part has one writer (raw data: each ingest shard, for
//! its own series; views: the precompute committer), which changes it
//! (copy on write: clones share every chunk and batch); the copies are
//! published ([`crate::RawWriter`], [`crate::ViewWriter`]; raw data by the
//! ingest coordinator), so
//! a run never sees a change and never blocks one.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use asap_executor::arrow::array::{
    Array, ArrayRef, DictionaryArray, Float64Array, StringArray, TimestampMillisecondArray,
    UInt32Array,
};
use asap_executor::arrow::datatypes::UInt32Type;
use asap_executor::planner::ir::operator::Source;
use asap_executor::planner::ir::schema::{DataType, FieldDataType, Schema, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::plan::materialized_view::{MaterializedView, ViewRetention};
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_executor::runtime::{OutputStream, RunContext};
use asap_executor::sources::{DataStore, MaterializedViewRequest, RawDataRequest};
use asap_executor::values::{SchemaRef, Value};
use asap_executor::Error;
use asap_executor::{Batch, BatchColumn};
use asap_self_instrumentation::{PhaseStats, RawReadCounts, Timer};
use futures::{stream, StreamExt};

use crate::label_selection::{HashedLabelSelection, LabelSelection};
use crate::persist::{ViewRead, WindowLocation};
use crate::series_ids::Series;
use crate::window_cache::{WindowCache, WindowKey};

/// One raw sample: its series (interned: its id and full label set,
/// `__name__` included), time and value.
#[derive(Debug, Clone, PartialEq)]
pub struct RawSample {
    pub labels: &'static Series,
    pub timestamp_ms: i64,
    pub value: f64,
}

/// Raw samples of one metric, columnar and immutable: one Remote Write
/// request's samples of a pane, or a closed pane's samples compacted into
/// one chunk. Rows keep arrival order.
#[derive(Debug)]
struct Chunk {
    time: TimestampMillisecondArray,
    value: Float64Array,
    /// Each row's series, as an index into `series`.
    codes: UInt32Array,
    /// The chunk's distinct series, in order of their first row.
    series: Vec<&'static Series>,
    /// Each series' identity text, by code: the dictionary of the series
    /// identity column, built by the first read that needs it and shared by
    /// every later one.
    identities: std::sync::OnceLock<ArrayRef>,
    /// The oldest and newest sample time.
    time_bounds_ms: (i64, i64),
}

impl Chunk {
    /// `rows` (series, time, value), in order; `None` when there is none.
    fn new(rows: impl Iterator<Item = (&'static Series, i64, f64)>) -> Option<Self> {
        let mut code_of: ahash::HashMap<u32, u32> = ahash::HashMap::default();
        let mut series: Vec<&'static Series> = Vec::new();
        let (mut times, mut values, mut codes) = (Vec::new(), Vec::new(), Vec::new());
        for (row_series, time, value) in rows {
            let code = *code_of.entry(row_series.id).or_insert_with(|| {
                series.push(row_series);
                series.len() as u32 - 1
            });
            times.push(time);
            values.push(value);
            codes.push(code);
        }
        let time_bounds_ms = (*times.iter().min()?, *times.iter().max()?);
        Some(Self {
            time: TimestampMillisecondArray::from(times),
            value: Float64Array::from(values),
            codes: UInt32Array::from(codes),
            series,
            identities: std::sync::OnceLock::new(),
            time_bounds_ms,
        })
    }

    fn rows(&self) -> impl Iterator<Item = (&'static Series, i64, f64)> + '_ {
        self.codes
            .values()
            .iter()
            .zip(self.time.values().iter())
            .zip(self.value.values().iter())
            .map(|((&code, &time), &value)| (self.series[code as usize], time, value))
    }

    fn len(&self) -> usize {
        self.time.len()
    }

    /// Each series' identity text, by code.
    fn identities(&self) -> &ArrayRef {
        self.identities.get_or_init(|| {
            Arc::new(StringArray::from_iter_values(
                self.series.iter().map(|s| &*s.identity),
            ))
        })
    }

    /// Bytes of its samples. The series identity column a read builds
    /// later ([`Self::identities`]) is a read cache and not counted: a
    /// chunk's bytes are fixed when it is made, so the raw data can keep
    /// their running total.
    fn bytes(&self) -> usize {
        self.time.get_array_memory_size()
            + self.value.get_array_memory_size()
            + self.codes.get_array_memory_size()
            + self.series.len() * std::mem::size_of::<&Series>()
    }

    /// The rows in `(start, end]`; the chunk itself when all are.
    fn in_range(self: &Arc<Self>, (start, end): (i64, i64)) -> Option<Arc<Self>> {
        let (oldest, newest) = self.time_bounds_ms;
        if start < oldest && newest <= end {
            return Some(self.clone());
        }
        if newest <= start || end < oldest {
            return None;
        }
        Self::new(self.rows().filter(|(_, t, _)| start < *t && *t <= end)).map(Arc::new)
    }

    /// The rows of the series in `partition`, in order: the chunk itself
    /// when every series is, `None` when none is.
    fn in_partition(self: &Arc<Self>, partition: SeriesPartition) -> Option<Arc<Self>> {
        self.select(|series| partition.holds(series.id))
    }

    /// The rows of the series `keep` holds, in order: the chunk itself
    /// when it holds every series, `None` (no row touched) when it holds
    /// none. `keep` is asked once per series of the chunk, and the rows
    /// are copied in one pass with no lookup per row: each series' new
    /// code is found once.
    fn select(self: &Arc<Self>, mut keep: impl FnMut(&Series) -> bool) -> Option<Arc<Self>> {
        const DROPPED: u32 = u32::MAX;
        let mut new_code = vec![DROPPED; self.series.len()];
        let mut series = Vec::new();
        for (code, one) in self.series.iter().enumerate() {
            if keep(one) {
                new_code[code] = series.len() as u32;
                series.push(*one);
            }
        }
        if series.len() == self.series.len() {
            return Some(self.clone());
        }
        if series.is_empty() {
            return None;
        }
        let (mut times, mut values, mut codes) = (Vec::new(), Vec::new(), Vec::new());
        let rows = self
            .codes
            .values()
            .iter()
            .zip(self.time.values().iter())
            .zip(self.value.values().iter());
        for ((&code, &time), &value) in rows {
            let code = new_code[code as usize];
            if code != DROPPED {
                times.push(time);
                values.push(value);
                codes.push(code);
            }
        }
        let time_bounds_ms = (*times.iter().min()?, *times.iter().max()?);
        Some(Arc::new(Self {
            time: TimestampMillisecondArray::from(times),
            value: Float64Array::from(values),
            codes: UInt32Array::from(codes),
            series,
            identities: std::sync::OnceLock::new(),
            time_bounds_ms,
        }))
    }

    fn column(&self, kind: &ColumnKind) -> Result<ArrayRef, Error> {
        Ok(match kind {
            ColumnKind::Time => Arc::new(self.time.clone()),
            ColumnKind::Value => Arc::new(self.value.clone()),
            ColumnKind::SeriesIdentity => Arc::new(
                DictionaryArray::try_new(self.codes.clone(), self.identities().clone())
                    .map_err(|e| Error::Invalid(e.to_string()))?,
            ),
            ColumnKind::Label(name) => {
                // Series sharing a label value share its dictionary entry.
                let mut code_of_text: HashMap<&str, u32> = HashMap::new();
                let mut texts: Vec<&str> = Vec::new();
                let label_code: Vec<u32> = self
                    .series
                    .iter()
                    .map(|series| {
                        let text = series.get(name).map_or("", String::as_str);
                        *code_of_text.entry(text).or_insert_with(|| {
                            texts.push(text);
                            texts.len() as u32 - 1
                        })
                    })
                    .collect();
                let keys = UInt32Array::from_iter_values(
                    self.codes.values().iter().map(|&c| label_code[c as usize]),
                );
                Arc::new(
                    DictionaryArray::try_new(keys, Arc::new(StringArray::from(texts)))
                        .map_err(|e| Error::Invalid(e.to_string()))?,
                )
            }
        })
    }
}

/// The samples of one pane `(end - width, end]` of a metric, as chunks.
type Pane = Vec<Arc<Chunk>>;

/// How many samples of each series a compressed block takes at least: its
/// panes are consecutive closed panes, enough of them for this many samples
/// per series (Prometheus' samples-per-chunk target; an XOR chunk of a few
/// samples costs its header and slack per sample).
const COMPRESSED_SAMPLES_PER_SERIES: usize = 120;

/// Consecutive closed panes' samples kept only for windows computed again
/// from raw samples (late samples of an order-sensitive view): one XOR chunk
/// per series over all its panes ([`crate::xor_chunk`]), decoded when read.
/// No columnar pane ends within its span (its first to its last pane end).
#[derive(Debug)]
struct CompressedBlock {
    /// Its panes' ends, oldest first.
    pane_ends: Vec<i64>,
    series: Vec<(&'static Series, Vec<u8>)>,
    samples: usize,
    bytes: usize,
}

impl CompressedBlock {
    /// The rows of `panes` (consecutive, oldest first), per series in time
    /// order.
    fn new(panes: &[(i64, Pane)]) -> Self {
        type SeriesSamples = (&'static Series, Vec<(i64, f64)>);
        let mut by_series: ahash::HashMap<u32, SeriesSamples> = ahash::HashMap::default();
        let mut samples = 0;
        for (series, time, value) in panes
            .iter()
            .flat_map(|(_, pane)| pane)
            .flat_map(|chunk| chunk.rows())
        {
            by_series
                .entry(series.id)
                .or_insert_with(|| (series, Vec::new()))
                .1
                .push((time, value));
            samples += 1;
        }
        let mut by_series: Vec<SeriesSamples> = by_series.into_values().collect();
        by_series.sort_unstable_by_key(|(series, _)| series.id);
        let series: Vec<(&'static Series, Vec<u8>)> = by_series
            .into_iter()
            .map(|(series, mut rows)| {
                rows.sort_by_key(|row| row.0);
                (series, crate::xor_chunk::encode(&rows))
            })
            .collect();
        let pane_ends: Vec<i64> = panes.iter().map(|(end, _)| *end).collect();
        let bytes = series
            .iter()
            .map(|(_, chunk)| chunk.capacity() + std::mem::size_of::<(&Series, Vec<u8>)>())
            .sum::<usize>()
            + pane_ends.capacity() * std::mem::size_of::<i64>();
        Self {
            pane_ends,
            series,
            samples,
            bytes,
        }
    }

    fn first_end(&self) -> i64 {
        self.pane_ends[0]
    }

    /// Its rows in time order (equal times by series).
    fn rows(&self) -> Vec<(&'static Series, i64, f64)> {
        let mut rows: Vec<(&'static Series, i64, f64)> = self
            .series
            .iter()
            .flat_map(|(series, chunk)| {
                crate::xor_chunk::decode(chunk)
                    .unwrap_or_default()
                    .into_iter()
                    .map(move |(time, value)| (*series, time, value))
            })
            .collect();
        rows.sort_by_key(|row| row.1);
        rows
    }

    /// Its rows as one chunk in time order.
    fn chunk(&self) -> Option<Arc<Chunk>> {
        Chunk::new(self.rows().into_iter()).map(Arc::new)
    }

    /// Its panes, columnar again: one chunk each, in time order.
    fn panes(&self, pane_width_ms: i64) -> Vec<(i64, Pane)> {
        let mut by_pane: BTreeMap<i64, Vec<(&'static Series, i64, f64)>> = BTreeMap::new();
        for row in self.rows() {
            by_pane
                .entry(window_end(row.1, pane_width_ms))
                .or_default()
                .push(row);
        }
        by_pane
            .into_iter()
            .filter_map(|(end, rows)| Some((end, vec![Arc::new(Chunk::new(rows.into_iter())?)])))
            .collect()
    }
}

/// A metric's closed panes to compress off the ingest thread
/// ([`RawData::panes_to_compress`]): [`Self::encode`] them anywhere, then
/// [`RawData::install_compressed`] the result into the raw data they came
/// from.
#[derive(Debug)]
pub struct PanesToCompress {
    metric: String,
    /// Each block's panes, as they were taken.
    blocks: Vec<Vec<(i64, Pane)>>,
}

impl PanesToCompress {
    /// Samples taken, over every block.
    pub fn samples(&self) -> usize {
        self.blocks
            .iter()
            .flatten()
            .map(|(_, pane)| pane_totals(pane).0)
            .sum()
    }

    pub fn encode(self) -> CompressedPanes {
        let through_ms = self
            .blocks
            .iter()
            .flatten()
            .map(|(end, _)| *end)
            .max()
            .expect("panes to compress");
        CompressedPanes {
            metric: self.metric,
            through_ms,
            blocks: self
                .blocks
                .into_iter()
                .map(|panes| (CompressedBlock::new(&panes), panes))
                .collect(),
        }
    }
}

/// Encoded [`PanesToCompress`], each block with the panes it was made from.
#[derive(Debug)]
pub struct CompressedPanes {
    metric: String,
    /// The newest pane end taken.
    through_ms: i64,
    blocks: Vec<(CompressedBlock, Vec<(i64, Pane)>)>,
}

/// One metric's samples.
#[derive(Debug, Clone, Default)]
struct MetricPanes {
    /// Panes by end.
    panes: BTreeMap<i64, Pane>,
    /// Closed panes kept compressed ([`RawData::panes_to_compress`]), as
    /// blocks by their last pane end; no columnar pane ends within a
    /// block's span.
    compressed: BTreeMap<i64, Arc<CompressedBlock>>,
    /// Panes in `compressed`.
    compressed_panes: usize,
    /// The newest pane end of each batch of its panes being compressed
    /// ([`PanesToCompress`]): only panes newer than every batch in flight
    /// are taken.
    compressing_through_ms: BTreeSet<i64>,
    /// Samples at or before this are evicted: a read never returns them,
    /// though the oldest pane kept may still hold some.
    evicted_through_ms: Option<i64>,
    /// Every pane ending at or before this is compacted
    /// ([`RawData::seal_through`]), but those in `unsealed`: a seal starts
    /// after it.
    sealed_through_ms: Option<i64>,
    /// Panes ending at or before `sealed_through_ms` that a late sample
    /// gave another chunk: the next seal compacts them.
    unsealed: BTreeSet<i64>,
    /// Panes whose chunks are not in time order with each other (a
    /// request older than the pane's newest sample added one), each with
    /// its chunks merged in time order, built by the first read of the
    /// pane as it stands and shared by later reads (and by clones); an
    /// append replaces it. Sealing compacts such a pane in time order.
    unsorted: BTreeMap<i64, Arc<std::sync::OnceLock<Option<Arc<Chunk>>>>>,
}

/// The raw samples of each metric the plan scans, columnar, by pane: the
/// panes `(end - width, end]` with `end` on multiples of `pane_width_ms`.
/// Cloning shares every chunk.
#[derive(Debug, Clone)]
pub struct RawData {
    pane_width_ms: i64,
    by_metric: HashMap<String, MetricPanes>,
    /// Samples held, kept as panes are added, compacted, compressed and
    /// evicted, so reading it walks no pane.
    samples: usize,
    /// Bytes of the samples held, kept the same way.
    bytes: usize,
}

/// Compacts `pane` into one chunk, in time order when `unsorted` (equal
/// times in chunk order); returns its bytes before and after.
fn compact(pane: &mut Pane, unsorted: bool) -> (usize, usize) {
    let (_, bytes) = pane_totals(pane);
    *pane = merged(pane, unsorted).into_iter().collect();
    (bytes, pane_totals(pane).1)
}

/// `pane`'s rows as one chunk, in time order when `unsorted`.
fn merged(pane: &Pane, unsorted: bool) -> Option<Arc<Chunk>> {
    let rows = pane.iter().flat_map(|chunk| chunk.rows());
    let compacted = if unsorted {
        let mut rows: Vec<(&'static Series, i64, f64)> = rows.collect();
        rows.sort_by_key(|row| row.1);
        Chunk::new(rows.into_iter())
    } else {
        Chunk::new(rows)
    };
    compacted.map(Arc::new)
}

/// Samples and bytes of `pane`'s chunks.
fn pane_totals(pane: &Pane) -> (usize, usize) {
    pane.iter().fold((0, 0), |(samples, bytes), chunk| {
        (samples + chunk.len(), bytes + chunk.bytes())
    })
}

impl RawData {
    /// Keeps the samples of `metrics` from now on, in panes of
    /// `pane_width_ms`; samples of any other metric are not stored
    /// ([`Self::reads`]).
    pub fn for_metrics<'a>(
        metrics: impl IntoIterator<Item = &'a String>,
        pane_width_ms: i64,
    ) -> Self {
        Self {
            pane_width_ms,
            by_metric: metrics
                .into_iter()
                .map(|metric| (metric.clone(), MetricPanes::default()))
                .collect(),
            samples: 0,
            bytes: 0,
        }
    }

    /// The same metrics, in the same panes, with no sample.
    pub fn emptied(&self) -> Self {
        Self::for_metrics(self.by_metric.keys(), self.pane_width_ms)
    }

    /// The width of the panes samples are kept in.
    pub fn pane_width_ms(&self) -> i64 {
        self.pane_width_ms
    }

    /// The `(series id, time)` of each sample of `metric` held in the pane
    /// ending at `pane_end` (columnar or compressed).
    pub fn sample_times(&self, metric: &str, pane_end: i64) -> Vec<(u32, i64)> {
        let Some(metric) = self.by_metric.get(metric) else {
            return Vec::new();
        };
        let times = |(series, time, _): (&'static Series, i64, f64)| (series.id, time);
        if let Some(pane) = metric.panes.get(&pane_end) {
            return pane
                .iter()
                .flat_map(|chunk| chunk.rows())
                .map(times)
                .collect();
        }
        metric
            .compressed
            .range(pane_end..)
            .next()
            .filter(|(_, block)| block.first_end() <= pane_end)
            .map(|(_, block)| {
                block
                    .rows()
                    .into_iter()
                    .filter(|row| window_end(row.1, self.pane_width_ms) == pane_end)
                    .map(times)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether some `Scan` reads `metric`.
    pub fn reads(&self, metric: &str) -> bool {
        self.by_metric.contains_key(metric)
    }

    /// Appends `samples`, in order, as one chunk per metric and pane;
    /// samples of a metric no `Scan` reads are not stored. A pane's rows
    /// stay in time order (runs read a series' samples in time order): rows
    /// older than the pane's newest, or out of order among themselves (a
    /// late sample), make the pane one chunk sorted by time, equal times in
    /// arrival order.
    pub fn append(&mut self, samples: &[RawSample]) {
        // Grouped by the interned metric ([`Series::metric_key`]), not by
        // comparing names; a request's samples mostly run in one group.
        type Group<'a> = ((usize, i64), &'a str, Vec<&'a RawSample>);
        let mut groups: Vec<Group> = Vec::new();
        let mut group_of: ahash::HashMap<(usize, i64), usize> = ahash::HashMap::default();
        let mut last: Option<usize> = None;
        for sample in samples {
            let key = (
                sample.labels.metric_key(),
                window_end(sample.timestamp_ms, self.pane_width_ms),
            );
            let index = match last {
                Some(index) if groups[index].0 == key => index,
                _ => *group_of.entry(key).or_insert_with(|| {
                    groups.push((key, &sample.labels.metric, Vec::new()));
                    groups.len() - 1
                }),
            };
            groups[index].2.push(sample);
            last = Some(index);
        }
        for ((_, pane_end), metric, rows) in groups {
            let Some(metric) = self.by_metric.get_mut(metric) else {
                continue;
            };
            // A late sample within a compressed block: its panes are
            // columnar again.
            let block = metric
                .compressed
                .range(pane_end..)
                .next()
                .filter(|(_, block)| block.first_end() <= pane_end)
                .map(|(&last, _)| last);
            if let Some(block) = block.and_then(|last| metric.compressed.remove(&last)) {
                self.samples -= block.samples;
                self.bytes -= block.bytes;
                metric.compressed_panes -= block.pane_ends.len();
                for (end, pane) in block.panes(self.pane_width_ms) {
                    let (samples, bytes) = pane_totals(&pane);
                    self.samples += samples;
                    self.bytes += bytes;
                    metric.panes.insert(end, pane);
                }
            }
            let pane = metric.panes.entry(pane_end).or_default();
            // Rows out of order among themselves are sorted (equal times in
            // arrival order); rows older than the pane's newest make the
            // pane unsorted: its chunks are merged in time order when read
            // or sealed, not here per request.
            let sorted = rows
                .windows(2)
                .all(|pair| pair[0].timestamp_ms <= pair[1].timestamp_ms);
            let chunk = if sorted {
                Chunk::new(rows.iter().map(|s| (s.labels, s.timestamp_ms, s.value)))
            } else {
                let mut rows: Vec<(&'static Series, i64, f64)> = rows
                    .iter()
                    .map(|s| (s.labels, s.timestamp_ms, s.value))
                    .collect();
                rows.sort_by_key(|row| row.1);
                Chunk::new(rows.into_iter())
            };
            let Some(chunk) = chunk else { continue };
            if metric.unsorted.contains_key(&pane_end)
                || pane
                    .last()
                    .is_some_and(|last| last.time_bounds_ms.1 > chunk.time_bounds_ms.0)
            {
                metric.unsorted.insert(pane_end, Arc::default());
            }
            self.samples += chunk.len();
            self.bytes += chunk.bytes();
            pane.push(Arc::new(chunk));
            if pane.len() > 1 && metric.sealed_through_ms.is_some_and(|s| pane_end <= s) {
                metric.unsealed.insert(pane_end);
            }
        }
    }

    /// Compacts each pane ending at or before `watermark_ms` into one chunk:
    /// no more samples are expected for it (a late one adds a chunk, which
    /// the next call compacts). Only the panes after the last call's
    /// watermark, and those late samples changed since, are visited.
    pub fn seal_through(&mut self, watermark_ms: i64) {
        for metric in self.by_metric.values_mut() {
            let newer = metric.unsealed.split_off(&watermark_ms.saturating_add(1));
            let late = std::mem::replace(&mut metric.unsealed, newer);
            let unsorted = &mut metric.unsorted;
            let mut changed = |end: i64, pane: &mut Pane| {
                if pane.len() > 1 {
                    let (before, after) = match unsorted.remove(&end) {
                        // A read merged it already.
                        Some(once) if once.get().is_some_and(Option::is_some) => {
                            let (_, before) = pane_totals(pane);
                            *pane = once.get().cloned().flatten().into_iter().collect();
                            (before, pane_totals(pane).1)
                        }
                        unsorted => compact(pane, unsorted.is_some()),
                    };
                    self.bytes = self.bytes - before + after;
                }
            };
            for end in late {
                if let Some(pane) = metric.panes.get_mut(&end) {
                    changed(end, pane);
                }
            }
            let start = match metric.sealed_through_ms {
                Some(sealed) if sealed >= watermark_ms => continue,
                Some(sealed) => Bound::Excluded(sealed),
                None => Bound::Unbounded,
            };
            for (&end, pane) in metric
                .panes
                .range_mut((start, Bound::Included(watermark_ms)))
            {
                changed(end, pane);
            }
            metric.sealed_through_ms = Some(watermark_ms);
        }
    }

    /// Evicts `metric`'s samples at or before `oldest_kept_ms`: no read
    /// returns them, and the panes ending at or before it are dropped.
    pub fn evict_through(&mut self, metric: &str, oldest_kept_ms: i64) {
        if let Some(metric) = self.by_metric.get_mut(metric) {
            let kept = metric.panes.split_off(&oldest_kept_ms.saturating_add(1));
            for pane in std::mem::replace(&mut metric.panes, kept).values() {
                let (samples, bytes) = pane_totals(pane);
                self.samples -= samples;
                self.bytes -= bytes;
            }
            let kept = metric
                .compressed
                .split_off(&oldest_kept_ms.saturating_add(1));
            for block in std::mem::replace(&mut metric.compressed, kept).values() {
                self.samples -= block.samples;
                self.bytes -= block.bytes;
                metric.compressed_panes -= block.pane_ends.len();
            }
            metric.unsealed = metric.unsealed.split_off(&oldest_kept_ms.saturating_add(1));
            metric.unsorted = metric.unsorted.split_off(&oldest_kept_ms.saturating_add(1));
            metric.evicted_through_ms = metric.evicted_through_ms.max(Some(oldest_kept_ms));
        }
    }

    /// `metric`'s columnar panes ending at or before `through_ms`, in
    /// blocks of consecutive panes of [`COMPRESSED_SAMPLES_PER_SERIES`]
    /// samples per series at least ([`CompressedBlock`]): only windows
    /// computed again from raw samples read them, and reads decode them.
    /// The newest panes that do not fill a block yet stay columnar.
    /// `None` when there is no block. Panes taken and not yet installed
    /// are not taken again, so several batches can be in flight. Compressed panes leave the columnar ones, so only panes
    /// not compressed yet (newly closed, or made columnar again by a late
    /// sample) are visited.
    pub fn panes_to_compress(&mut self, metric: &str, through_ms: i64) -> Option<PanesToCompress> {
        self.panes_to_compress_in_blocks_of(metric, through_ms, COMPRESSED_SAMPLES_PER_SERIES)
    }

    fn panes_to_compress_in_blocks_of(
        &mut self,
        metric: &str,
        through_ms: i64,
        samples_per_series: usize,
    ) -> Option<PanesToCompress> {
        let name = metric;
        let metric = self.by_metric.get_mut(metric)?;
        let after = metric
            .compressing_through_ms
            .last()
            .map_or(Bound::Unbounded, |&end| Bound::Excluded(end));
        if metric
            .panes
            .range((after, Bound::Unbounded))
            .next()
            .is_none_or(|(&end, _)| end > through_ms)
        {
            return None;
        }
        let mut blocks = Vec::new();
        let mut block: Vec<(i64, Pane)> = Vec::new();
        let (mut samples, mut needed) = (0, 0);
        for (&end, pane) in metric.panes.range((after, Bound::Included(through_ms))) {
            // Not sealed in time order yet: compressed once it is.
            if metric.unsorted.contains_key(&end) {
                break;
            }
            if block.is_empty() {
                let series = pane.iter().map(|chunk| chunk.series.len()).max();
                needed = samples_per_series * series.unwrap_or(1);
            }
            samples += pane_totals(pane).0;
            block.push((end, pane.clone()));
            if samples >= needed {
                blocks.push(std::mem::take(&mut block));
                samples = 0;
            }
        }
        let last = blocks.last()?.last()?.0;
        metric.compressing_through_ms.insert(last);
        Some(PanesToCompress {
            metric: name.to_string(),
            blocks,
        })
    }

    /// Installs compressed panes ([`Self::panes_to_compress`]): each block
    /// whose panes are still as they were taken, with no other columnar
    /// pane within its span, replaces them; a block whose panes a late
    /// sample or an eviction changed since is dropped, and its panes are
    /// taken again later.
    pub fn install_compressed(&mut self, compressed: CompressedPanes) {
        let Some(metric) = self.by_metric.get_mut(&compressed.metric) else {
            return;
        };
        metric.compressing_through_ms.remove(&compressed.through_ms);
        for (block, sources) in compressed.blocks {
            let span = block.first_end()..=*block.pane_ends.last().expect("a block has panes");
            let unchanged = metric.panes.range(span.clone()).count() == sources.len()
                && sources.iter().all(|(end, taken)| {
                    metric.panes.get(end).is_some_and(|pane| {
                        pane.len() == taken.len()
                            && pane.iter().zip(taken).all(|(a, b)| Arc::ptr_eq(a, b))
                    })
                });
            if !unchanged {
                continue;
            }
            for (end, _) in &sources {
                let pane = metric.panes.remove(end).expect("checked above");
                let (samples, bytes) = pane_totals(&pane);
                self.samples -= samples;
                self.bytes -= bytes;
            }
            self.samples += block.samples;
            self.bytes += block.bytes;
            metric.compressed_panes += block.pane_ends.len();
            metric.compressed.insert(*span.end(), Arc::new(block));
        }
    }

    #[cfg(test)]
    fn chunks(&self) -> impl Iterator<Item = &Arc<Chunk>> {
        self.by_metric
            .values()
            .flat_map(|metric| metric.panes.values())
            .flatten()
    }

    /// Panes held, over every metric.
    pub fn panes(&self) -> usize {
        self.by_metric
            .values()
            .map(|m| m.panes.len() + m.compressed_panes)
            .sum()
    }

    /// Samples held, over every metric.
    pub fn len(&self) -> usize {
        self.samples
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes of the samples held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// `metric`'s samples in `time_range_ms` (`(start, end]`, every sample
    /// when `None`) as batches of `request`'s schema: one per chunk of the
    /// panes overlapping the range, the open pane's included. A chunk read
    /// whole is converted once per `reads` and shared by its later reads.
    /// Only the series the request's label predicates select are returned
    /// ([`crate::label_selection`]).
    pub fn read(
        &self,
        metric: &str,
        request: &RawDataRequest,
        reads: Option<&RawReads>,
        partition: Option<&PartitionReads>,
    ) -> Result<Vec<Batch>, Error> {
        let selection = SelectedSeries::of(request, reads);
        Ok(self
            .read_counted(metric, request, reads, partition, selection.as_ref())?
            .batches)
    }

    /// [`Self::read`] with `selection`, the series the request's label
    /// predicates select ([`SelectedSeries::of`]; `None`: every series),
    /// and the rows of the read's series in its time range before it
    /// selected some.
    fn read_counted(
        &self,
        metric: &str,
        request: &RawDataRequest,
        reads: Option<&RawReads>,
        partition: Option<&PartitionReads>,
        selection: Option<&SelectedSeries>,
    ) -> Result<RawRead, Error> {
        let columns = column_kinds(metric, request)?;
        let Some(metric_data) = self.by_metric.get(metric) else {
            return Ok(RawRead::default());
        };
        // A range starting before the evicted samples cannot be read whole:
        // the read fails, as a missing view window does. A read of every
        // sample returns the kept ones.
        let evicted_through = metric_data.evicted_through_ms.unwrap_or(i64::MIN);
        let (start, end) = request.time_range_ms.unwrap_or((evicted_through, i64::MAX));
        if start < evicted_through {
            return Err(Error::Invalid(format!(
                "the raw samples of {metric} at or before {evicted_through} are evicted, so ({start}, {end}] cannot be read whole"
            )));
        }
        if start >= end {
            return Ok(RawRead::default());
        }
        // Pane `(e - w, e]` overlaps `(start, end]` when
        // `start < e < end + w`.
        let range = (
            Bound::Excluded(start),
            Bound::Excluded(end.saturating_add(self.pane_width_ms)),
        );
        // Compressed blocks overlapping the range are decoded for this read
        // only: those whose last pane is after `start` and whose first is
        // before `end + w`.
        let decoded: Vec<Arc<Chunk>> = metric_data
            .compressed
            .range((Bound::Excluded(start), Bound::Unbounded))
            .take_while(|(_, block)| block.first_end() < end.saturating_add(self.pane_width_ms))
            .filter_map(|(_, block)| block.chunk())
            .collect();
        // An unsorted pane's chunks are merged in time order for this read.
        let mut chunks: Vec<(Arc<Chunk>, bool)> = Vec::new();
        for (end, pane) in metric_data.panes.range(range) {
            if let Some(merged_once) = metric_data.unsorted.get(end) {
                let chunk = merged_once.get_or_init(|| merged(pane, true));
                chunks.extend(chunk.iter().map(|chunk| (chunk.clone(), true)));
            } else {
                chunks.extend(pane.iter().map(|chunk| (chunk.clone(), true)));
            }
        }
        chunks.extend(decoded.into_iter().map(|chunk| (chunk, false)));
        let convert = |chunk: &Chunk| -> Result<Batch, Error> {
            #[cfg(test)]
            if let Some(reads) = reads {
                reads.conversions.fetch_add(1, Ordering::Relaxed);
            }
            let columns = columns
                .iter()
                .map(|kind| chunk.column(kind).map(BatchColumn::Plain))
                .collect::<Result<Vec<_>, Error>>()?;
            Batch::try_from_columns(request.schema.clone(), columns)
        };
        // `chunk` whole: converted once per `shared` when given.
        let whole = |chunk: &Arc<Chunk>, shared: Option<&RawReads>| match shared {
            Some(reads) => reads.get_or_convert(chunk, request.schema, || convert(chunk)),
            None => convert(chunk),
        };
        // `chunk`'s rows of the selected series; its whole conversion when
        // it holds no other series.
        let select =
            |chunk: &Arc<Chunk>, verdicts: &SeriesVerdicts, shared: Option<&RawReads>| match chunk
                .select(|series| verdicts.keeps(series))
            {
                None => Ok(None),
                Some(cut) if Arc::ptr_eq(&cut, chunk) => whole(chunk, shared).map(Some),
                Some(cut) => convert(&cut).map(Some),
            };
        let mut batches = Vec::new();
        let mut rows_in_time_range = 0;
        for (stored, cached) in &chunks {
            let (stored, cached) = (stored, *cached);
            let Some(chunk) = stored.in_range((start, end)) else {
                continue;
            };
            let Some(chunk) = (match partition {
                Some(partition) if cached && Arc::ptr_eq(stored, &chunk) => partition.chunk(stored),
                Some(partition) => chunk.in_partition(partition.partition),
                None => Some(chunk),
            }) else {
                continue;
            };
            rows_in_time_range += chunk.len() as u64;
            // A stored chunk read whole is converted (or cut) once per
            // `reads`.
            let shared = reads.filter(|_| cached && Arc::ptr_eq(stored, &chunk));
            let batch = match (selection, shared) {
                (None, _) => Some(whole(&chunk, shared)?),
                (
                    Some(SelectedSeries {
                        verdicts,
                        id: Some(id),
                    }),
                    Some(reads),
                ) => reads.get_or_select(stored, request.schema, *id, || {
                    select(stored, verdicts, shared)
                })?,
                (Some(SelectedSeries { verdicts, .. }), _) => select(&chunk, verdicts, None)?,
            };
            batches.extend(batch);
        }
        Ok(RawRead {
            batches,
            rows_in_time_range,
        })
    }
}

/// The series one raw read's label predicates select, built once per read
/// (for every shard it reads): their verdicts, and the selection's id in the
/// read's shared conversions.
struct SelectedSeries {
    verdicts: SeriesVerdicts,
    /// The selection's id in the `RawReads` the read shares; `None` without.
    id: Option<u32>,
}

impl SelectedSeries {
    /// The series `request`'s label predicates select; `None` when no
    /// predicate is pushed down (every series is read).
    fn of(request: &RawDataRequest, reads: Option<&RawReads>) -> Option<Self> {
        let selection = LabelSelection::from_predicates(request.schema, request.predicates)?;
        Some(Self {
            id: reads.map(|reads| reads.selection_id(&selection)),
            verdicts: SeriesVerdicts::new(selection),
        })
    }
}

/// Each series' verdict under one label selection: a series is judged once
/// per read, however many chunks (and shards) hold it, by its label name
/// ids and value hashes ([`LabelSelection::by_name_ids_and_value_hashes`]),
/// or by its texts when interned after the read started with a restricted
/// label no series held. A value hash collision keeps a series the texts
/// would not; the executor's filter drops its rows. Holds only the series
/// the read meets, so its size follows the read, not the series ever
/// interned.
struct SeriesVerdicts {
    selection: LabelSelection,
    hashed: HashedLabelSelection,
    /// By series id: whether the selection keeps it.
    by_id: std::cell::RefCell<ahash::HashMap<u32, bool>>,
}

impl SeriesVerdicts {
    fn new(selection: LabelSelection) -> Self {
        Self {
            hashed: selection.by_name_ids_and_value_hashes(),
            selection,
            by_id: Default::default(),
        }
    }

    fn keeps(&self, series: &Series) -> bool {
        *self.by_id.borrow_mut().entry(series.id).or_insert_with(|| {
            self.hashed
                .may_hold(series)
                .unwrap_or_else(|| self.selection.holds(series))
        })
    }
}

/// One raw read's batches, and the rows in its time range (of the run's
/// series partition, when it has one) before the `Scan`'s label predicates
/// selected some: without a pushed-down predicate, the rows returned.
#[derive(Debug, Default)]
struct RawRead {
    batches: Vec<Batch>,
    rows_in_time_range: u64,
}

/// One of `count` disjoint parts of the series, by series id: a window's
/// ingestion run split by series reads one part per run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeriesPartition {
    pub index: u32,
    pub count: u32,
}

impl SeriesPartition {
    fn holds(&self, series_id: u32) -> bool {
        series_id % self.count == self.index
    }
}

/// One run's part of the series and the stored chunks it has cut to that
/// part, so the run's scans filter each chunk (and build its series
/// identities) once, as a whole run reads each chunk's cached ones.
pub struct PartitionReads {
    partition: SeriesPartition,
    /// By chunk address; each entry holds the chunk, so its address is not
    /// reused while it is kept.
    chunks: Mutex<HashMap<usize, CutChunk>>,
}

/// A stored chunk and its rows of one part of the series (`None`: none).
type CutChunk = (Arc<Chunk>, Option<Arc<Chunk>>);

impl PartitionReads {
    pub(crate) fn new(partition: SeriesPartition) -> Self {
        Self {
            partition,
            chunks: Mutex::default(),
        }
    }

    fn chunk(&self, stored: &Arc<Chunk>) -> Option<Arc<Chunk>> {
        let key = Arc::as_ptr(stored) as usize;
        let mut chunks = self.chunks.lock().unwrap_or_else(|e| e.into_inner());
        chunks
            .entry(key)
            .or_insert_with(|| (stored.clone(), stored.in_partition(self.partition)))
            .1
            .clone()
    }
}

/// Raw-data chunks already converted to batches, for the evaluations of
/// one range request: every step reads the same snapshot, and a chunk read
/// whole by several steps is converted once (its label columns built,
/// its series identities attached) rather than once per step.
pub struct RawReads {
    /// By chunk and request schema, in shards by chunk so the query
    /// workers rarely wait for each other; each entry holds the chunk and
    /// the schema, so their addresses are not reused while it is kept.
    shards: Vec<Mutex<ConvertedChunks>>,
    /// A stored chunk's rows of the series a label selection selects, by
    /// chunk, request schema and selection, sharded as `shards`: `None`
    /// when it holds none of them. Never mixed with whole conversions.
    selected: Vec<Mutex<SelectedChunks>>,
    /// Each label selection read so far, by its id in `selected`'s keys:
    /// a read hashes its selection once, not once per chunk.
    selection_ids: Mutex<HashMap<LabelSelection, u32>>,
    /// Chunks (whole or cut) converted to batches.
    #[cfg(test)]
    conversions: AtomicU64,
}

type ConvertedChunks = HashMap<(usize, usize), (Arc<Chunk>, SchemaRef, Batch)>;

type SelectedChunks = HashMap<(usize, usize, u32), (Arc<Chunk>, SchemaRef, Option<Batch>)>;

impl Default for RawReads {
    fn default() -> Self {
        Self {
            shards: (0..64).map(|_| Mutex::default()).collect(),
            selected: (0..64).map(|_| Mutex::default()).collect(),
            selection_ids: Mutex::default(),
            #[cfg(test)]
            conversions: AtomicU64::new(0),
        }
    }
}

impl RawReads {
    /// The id of `selection` among the selections read through `self`.
    fn selection_id(&self, selection: &LabelSelection) -> u32 {
        let mut ids = self.selection_ids.lock().unwrap_or_else(|e| e.into_inner());
        let next = ids.len() as u32;
        *ids.entry(selection.clone()).or_insert(next)
    }

    /// `chunk`'s rows of the series selection `selection_id` selects,
    /// converted by `cut` on the first read.
    fn get_or_select(
        &self,
        chunk: &Arc<Chunk>,
        schema: &SchemaRef,
        selection_id: u32,
        cut: impl FnOnce() -> Result<Option<Batch>, Error>,
    ) -> Result<Option<Batch>, Error> {
        let key = (
            Arc::as_ptr(chunk) as usize,
            Arc::as_ptr(schema) as usize,
            selection_id,
        );
        let shard = &self.selected[(key.0 >> 4) % self.selected.len()];
        if let Some((_, _, batch)) = shard.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
            return Ok(batch.clone());
        }
        let batch = cut()?;
        Ok(shard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_insert_with(|| (chunk.clone(), schema.clone(), batch))
            .2
            .clone())
    }

    fn get_or_convert(
        &self,
        chunk: &Arc<Chunk>,
        schema: &SchemaRef,
        convert: impl FnOnce() -> Result<Batch, Error>,
    ) -> Result<Batch, Error> {
        let key = (Arc::as_ptr(chunk) as usize, Arc::as_ptr(schema) as usize);
        // Chunks are at least 8-byte aligned: shard by the bits above.
        let shard = &self.shards[(key.0 >> 4) % self.shards.len()];
        if let Some((_, _, batch)) = shard.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
            return Ok(batch.clone());
        }
        // Converted outside the lock; a step converting the same chunk at
        // the same time keeps the first batch stored.
        let batch = convert()?;
        Ok(shard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_insert_with(|| (chunk.clone(), schema.clone(), batch))
            .2
            .clone())
    }
}

/// What one column of a time series table holds: the rule a raw-data read
/// fills its columns by, and a collector view its rows' columns by.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnKind {
    Time,
    Value,
    /// The canonical JSON of every label, `__name__` included.
    SeriesIdentity,
    /// One label's value, empty when the series lacks it.
    Label(String),
}

/// What column `index` of `schema` holds, by the column's name and type
/// alone: the time index, the sample value (`value`, `Float64`), the
/// series identity, or a label (any other `Utf8` column); `None` for any
/// other column (a summary state, for example).
pub fn column_kind(schema: &Schema, index: usize) -> Option<ColumnKind> {
    let field = schema.fields.get(index)?;
    if Some(index) == schema.time_index {
        Some(ColumnKind::Time)
    } else if field.name == PROMQL_SERIES_IDENTITY {
        Some(ColumnKind::SeriesIdentity)
    } else if field.name == "value" && field.dtype == FieldDataType::Plain(DataType::Float64) {
        Some(ColumnKind::Value)
    } else if field.dtype == FieldDataType::Plain(DataType::Utf8) {
        Some(ColumnKind::Label(field.name.clone()))
    } else {
        None
    }
}

/// What each column of `request`'s schema holds ([`column_kind`]).
fn column_kinds(metric: &str, request: &RawDataRequest) -> Result<Vec<ColumnKind>, Error> {
    (0..request.schema.fields.len())
        .map(|index| {
            column_kind(request.schema, index).ok_or_else(|| {
                let field = &request.schema.fields[index];
                Error::Invalid(format!(
                    "time series {metric} has no column {} of type {:?}",
                    field.name, field.dtype
                ))
            })
        })
        .collect()
}

/// The raw data of every ingest shard: each shard holds the samples of
/// its series; a read takes the union.
pub type RawShards = Arc<Vec<Arc<RawData>>>;

/// What one run reads: the store as it was when the run started
/// ([`crate::Snapshots::current`]), and the watermark it was published
/// with. It records the first view or raw read that found its rows
/// missing (a view window not stored, raw samples evicted), which says the
/// query cannot be answered from what is stored (rather than that it
/// failed).
pub struct Snapshot {
    raw_data: RawShards,
    views: Arc<ViewStore>,
    /// The watermark as of the raw data: no sample at or before it is
    /// expected any more. `None` before the first, and for a snapshot the
    /// ingest engine reads while it builds the views.
    watermark_ms: Option<i64>,
    /// Chunks converted by the other evaluations of the same range request.
    raw_reads: Option<Arc<RawReads>>,
    /// The series the run reads raw samples of; `None`: every series.
    partition: Option<PartitionReads>,
    /// The query-time results the run reads, by node: each computed for
    /// the run's evaluation time before the run starts and held by the run.
    query_time_results: HashMap<PhysicalASAPNodeId, Arc<Vec<Batch>>>,
    missing_rows: Mutex<Option<String>>,
    /// Whether raw reads return only the series the `Scan`'s label
    /// predicates select ([`crate::label_selection`]); `false` reads every
    /// series in the time range.
    label_pushdown: bool,
    /// Where the run counts its raw reads' rows.
    raw_read_counts: Option<Arc<RawReadCounts>>,
}

impl Snapshot {
    /// A snapshot of `raw_data` and `views` with no watermark, every
    /// series read. For tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new(raw_data: RawShards, views: Arc<ViewStore>) -> Self {
        Self::published(raw_data, views, None)
    }

    /// The snapshot of `raw_data` and `views`, published complete through
    /// `watermark_ms`.
    pub(crate) fn published(
        raw_data: RawShards,
        views: Arc<ViewStore>,
        watermark_ms: Option<i64>,
    ) -> Self {
        Self {
            raw_data,
            views,
            watermark_ms,
            raw_reads: None,
            partition: None,
            query_time_results: HashMap::new(),
            missing_rows: Mutex::new(None),
            label_pushdown: true,
            raw_read_counts: None,
        }
    }

    /// The run reads every series of a raw read's time range, whatever the
    /// `Scan`'s label predicates (for comparison; the executor applies
    /// them either way).
    pub fn without_label_pushdown(mut self) -> Self {
        self.label_pushdown = false;
        self
    }

    /// The run counts its raw reads' rows in `counts`.
    pub fn with_raw_read_counts(mut self, counts: Arc<RawReadCounts>) -> Self {
        self.raw_read_counts = Some(counts);
        self
    }

    /// A run of the ingest engine reading the raw samples of `partition`'s
    /// series only.
    pub fn for_partition(
        raw_data: RawShards,
        views: Arc<ViewStore>,
        partition: Option<SeriesPartition>,
    ) -> Self {
        Self {
            partition: partition.map(PartitionReads::new),
            ..Self::published(raw_data, views, None)
        }
    }

    /// One run over this snapshot's raw data and views, reading
    /// `query_time_results` besides them and sharing converted raw chunks
    /// through `raw_reads`.
    pub fn for_run(
        &self,
        raw_reads: Option<Arc<RawReads>>,
        query_time_results: HashMap<PhysicalASAPNodeId, Arc<Vec<Batch>>>,
    ) -> Self {
        Self {
            raw_reads,
            query_time_results,
            ..Self::published(self.raw_data.clone(), self.views.clone(), self.watermark_ms)
        }
    }

    /// For tests: the raw samples each ingest shard holds.
    #[doc(hidden)]
    pub fn raw_samples_per_shard(&self) -> Vec<usize> {
        self.raw_data.iter().map(|shard| shard.len()).collect()
    }

    /// The views as of this snapshot.
    pub fn views(&self) -> &Arc<ViewStore> {
        &self.views
    }

    /// The watermark the raw data was published with; `None` before the
    /// first.
    pub fn watermark_ms(&self) -> Option<i64> {
        self.watermark_ms
    }

    /// Why the run's first view or raw read failed, if one did.
    pub fn missing_rows(&self) -> Option<String> {
        self.missing_rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn record_missing(&self, error: &Error) {
        self.missing_rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(|| error.to_string());
    }
}

impl DataStore for Snapshot {
    fn read_raw_data(
        &self,
        source: &Source,
        request: &RawDataRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let metric = stored_metric(source);
        // Without pushdown the store reads by the time range only; the
        // executor applies every predicate either way.
        let unselected = RawDataRequest {
            predicates: &[],
            ..*request
        };
        let request = if self.label_pushdown {
            request
        } else {
            &unselected
        };
        // The selected series, found once for every shard.
        let selection = SelectedSeries::of(request, self.raw_reads.as_deref());
        let mut batches = Vec::new();
        let mut rows_in_time_range = 0;
        for shard in self.raw_data.iter() {
            let read = shard
                .read_counted(
                    metric,
                    request,
                    self.raw_reads.as_deref(),
                    self.partition.as_ref(),
                    selection.as_ref(),
                )
                .inspect_err(|error| self.record_missing(error))?;
            rows_in_time_range += read.rows_in_time_range;
            batches.extend(read.batches);
        }
        if let Some(counts) = &self.raw_read_counts {
            let returned: usize = batches.iter().map(Batch::num_rows).sum();
            counts.reads.fetch_add(1, Ordering::Relaxed);
            counts
                .rows_in_time_range
                .fetch_add(rows_in_time_range, Ordering::Relaxed);
            counts
                .rows_returned
                .fetch_add(returned as u64, Ordering::Relaxed);
        }
        Ok(stream::iter(batches)
            .map(move |batch| {
                if context.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let _reservation = context.reserve(batch.memory_bytes())?;
                Ok(batch)
            })
            .boxed_local())
    }

    fn read_materialized_view(
        &self,
        view: &MaterializedView,
        request: &MaterializedViewRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        // A query-time result is the node's whole output at the run's
        // evaluation time, whatever range the request names.
        if let Some(batches) = self.query_time_results.get(&view.node_id) {
            return Ok(stream::iter(batches.iter().cloned())
                .map(move |batch| {
                    if context.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    Ok(batch)
                })
                .boxed_local());
        }
        self.views
            .read(view, request, context)
            .inspect_err(|error| self.record_missing(error))
    }
}

/// Every view's stored rows: per view, each window's `(start, end]` and
/// batches, oldest first.
#[doc(hidden)]
pub type ViewRowsByView = BTreeMap<PhysicalASAPNodeId, Vec<((i64, i64), Vec<Batch>)>>;

/// The end at or before which `view`'s windows are past its retention,
/// counted back from the window ending at `newest_end`.
pub(crate) fn oldest_kept_end(view: &MaterializedView, newest_end: i64) -> i64 {
    newest_end.saturating_sub(kept_ms(view))
}

/// How far back from its newest window `view`'s rows are kept: its
/// `retention_ms`, or, for a view kept until the plan is removed, every
/// row.
pub fn kept_ms(view: &MaterializedView) -> i64 {
    match view.retention() {
        ViewRetention::BackFromNewestEvaluationMs(retention_ms) => millis(retention_ms),
        ViewRetention::UntilPlanRemoved => i64::MAX,
    }
}

/// A duration option in milliseconds as a time offset, saturating.
pub fn millis(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// End of the tumbling window of width `width_ms` (on multiples of it)
/// that holds `timestamp_ms`. Windows are `(end - width_ms, end]`, like
/// PromQL ranges: a sample at a boundary belongs to the window it ends.
pub fn window_end(timestamp_ms: i64, width_ms: i64) -> i64 {
    -((-timestamp_ms).div_euclid(width_ms)) * width_ms
}

/// How far a view read asks the kernel to read cold windows' fragments
/// ahead of their decode, in file bytes: enough to queue a long range's
/// reads together, while the page cache it fills stays small.
const PREFETCH_AHEAD_BYTES: u64 = 32 << 20;

/// How many windows one chunk of a view's rows holds.
const WINDOWS_PER_CHUNK: usize = 1024;

/// Rows stored for one view: one entry per appended window, oldest first,
/// in chunks of about [`WINDOWS_PER_CHUNK`] that clones of the store share.
/// The committer appends to a store a run or the published snapshot still
/// holds, so it copies it on write; with chunks a write copies the chunk
/// list and the chunk it changes, not every window the view keeps.
#[derive(Default, Clone)]
struct ViewRows {
    /// Each chunk with the position of its first window, counted from the
    /// first window ever stored (so dropping the oldest windows moves no
    /// position). Never an empty chunk.
    chunks: VecDeque<(usize, Arc<Vec<ViewWindow>>)>,
    /// The position of the oldest window kept.
    first: usize,
    len: usize,
}

impl ViewRows {
    fn len(&self) -> usize {
        self.len
    }

    fn iter(&self) -> impl Iterator<Item = &ViewWindow> {
        self.chunks.iter().flat_map(|(_, chunk)| chunk.iter())
    }

    fn last(&self) -> Option<&ViewWindow> {
        self.chunks.back()?.1.last()
    }

    /// The chunk holding window `at` and its index there; `None` past the
    /// last.
    fn locate(&self, at: usize) -> Option<(usize, usize)> {
        if at >= self.len {
            return None;
        }
        let position = self.first + at;
        let chunk = self.chunks.partition_point(|&(start, _)| start <= position) - 1;
        Some((chunk, position - self.chunks[chunk].0))
    }

    fn get(&self, at: usize) -> Option<&ViewWindow> {
        let (chunk, at) = self.locate(at)?;
        self.chunks[chunk].1.get(at)
    }

    fn get_mut(&mut self, at: usize) -> Option<&mut ViewWindow> {
        let (chunk, at) = self.locate(at)?;
        Arc::make_mut(&mut self.chunks[chunk].1).get_mut(at)
    }

    /// The index of the first window for which `pred` is false (`pred`
    /// true for a prefix of the windows, as `slice::partition_point`).
    fn partition_point(&self, pred: impl Fn(&ViewWindow) -> bool) -> usize {
        let whole = self
            .chunks
            .partition_point(|(_, chunk)| chunk.last().is_some_and(&pred));
        match self.chunks.get(whole) {
            Some((start, chunk)) => start - self.first + chunk.partition_point(&pred),
            None => self.len,
        }
    }

    /// The windows from `first` up to `past_last`, oldest first.
    fn range(&self, first: usize, past_last: usize) -> impl Iterator<Item = &ViewWindow> {
        let (chunk, at) = self.locate(first).unwrap_or((self.chunks.len(), 0));
        self.chunks
            .range(chunk..)
            .flat_map(|(_, chunk)| chunk.iter())
            .skip(at)
            .take(past_last.saturating_sub(first))
    }

    fn push(&mut self, window: ViewWindow) {
        match self.chunks.back_mut() {
            Some((_, chunk)) if chunk.len() < WINDOWS_PER_CHUNK => {
                Arc::make_mut(chunk).push(window)
            }
            _ => {
                let mut chunk = Vec::with_capacity(WINDOWS_PER_CHUNK);
                chunk.push(window);
                self.chunks
                    .push_back((self.first + self.len, Arc::new(chunk)));
            }
        }
        self.len += 1;
    }

    /// Inserts `window` before window `at` (after the last when `at` is
    /// past it).
    fn insert(&mut self, at: usize, window: ViewWindow) {
        let Some((chunk, index)) = self.locate(at) else {
            return self.push(window);
        };
        Arc::make_mut(&mut self.chunks[chunk].1).insert(index, window);
        for (start, _) in self.chunks.range_mut(chunk + 1..) {
            *start += 1;
        }
        self.len += 1;
    }

    /// Removes the oldest `count` windows, telling each it left the store.
    fn drop_oldest(&mut self, count: usize) {
        let count = count.min(self.len);
        self.first += count;
        self.len -= count;
        while let Some((start, chunk)) = self.chunks.front_mut() {
            let gone = self.first.saturating_sub(*start).min(chunk.len());
            if gone == 0 {
                break;
            }
            if gone == chunk.len() {
                for window in chunk.iter() {
                    window.slot.left_store();
                }
                self.chunks.pop_front();
            } else {
                for window in Arc::make_mut(chunk).drain(..gone) {
                    window.slot.left_store();
                }
                *start = self.first;
            }
        }
    }
}

/// One window of a view's rows: the `(start, end]` they cover and where
/// the rows are.
#[derive(Clone)]
struct ViewWindow {
    time_range_ms: (i64, i64),
    slot: Arc<WindowSlot>,
}

#[cfg(test)]
impl ViewWindow {
    /// The window's batches, for tests: it must be in memory.
    fn batches(&self) -> Arc<Vec<Batch>> {
        self.slot.batches().unwrap()
    }
}

/// The cold tier's shared parts (docs/design/tiered-view-storage.md): the
/// window cache, how cold windows are read, and what the tier counts.
pub struct ViewTier {
    pub cache: WindowCache,
    pub read: ViewRead,
    /// For tests: each cold decode waits this long first.
    pub decode_delay: std::time::Duration,
    /// Bytes of windows committed and not yet written to a file.
    pub pending_bytes: AtomicU64,
    /// Bytes of windows that cannot be written, kept in memory.
    pub pinned_bytes: AtomicU64,
    /// Cold windows decoded, and the file bytes they read.
    pub cold_reads: AtomicU64,
    pub cold_read_bytes: AtomicU64,
    /// Decoding cold windows (`phase="view_decode"`).
    pub decode: PhaseStats,
}

impl ViewTier {
    pub fn new(cache: WindowCache, read: ViewRead, decode_delay: std::time::Duration) -> Self {
        Self {
            cache,
            read,
            decode_delay,
            pending_bytes: AtomicU64::new(0),
            pinned_bytes: AtomicU64::new(0),
            cold_reads: AtomicU64::new(0),
            cold_read_bytes: AtomicU64::new(0),
            decode: PhaseStats::default(),
        }
    }
}

/// Where a committed window's rows are.
enum SlotState {
    /// Committed, not yet written to a file: in memory.
    Pending(Arc<Vec<Batch>>),
    /// Written: its fragment in a segment, decoded on read unless cached.
    Stored(WindowLocation),
    /// Cannot be written (no encoding, a write error, or persistence off):
    /// in memory for as long as the window is kept.
    Pinned(Arc<Vec<Batch>>),
}

/// One view's stored window, shared by every snapshot holding it. Its
/// state moves from `Pending` to `Stored` (or `Pinned`) once its persist
/// thread has written it, without the view store changing.
pub struct WindowSlot {
    key: WindowKey,
    schema: SchemaRef,
    /// Its charge when appended ([`window_batch_bytes`]: its buffers and
    /// states, less the view's shared texts), kept although a run that
    /// later reads its states marks them held outside the run, after which
    /// [`Batch::memory_bytes`] no longer counts them.
    bytes: u64,
    /// Its state, and whether the window left the store (past retention).
    state: Mutex<(SlotState, bool)>,
    tier: Option<Arc<ViewTier>>,
}

impl WindowSlot {
    fn lock(&self) -> std::sync::MutexGuard<'_, (SlotState, bool)> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The window was written at `location`: it leaves memory unless the
    /// cache keeps it.
    pub(crate) fn stored(&self, location: WindowLocation) {
        let mut state = self.lock();
        let SlotState::Pending(batches) = &state.0 else {
            return;
        };
        let batches = batches.clone();
        let dropped = state.1;
        state.0 = SlotState::Stored(location);
        drop(state);
        if let Some(tier) = &self.tier {
            if !dropped {
                tier.pending_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
                tier.cache
                    .insert(self.key, batches, self.bytes, std::time::Instant::now());
            }
        }
    }

    /// The window cannot be written: it stays in memory.
    pub fn pin(&self) {
        let mut state = self.lock();
        let SlotState::Pending(batches) = &state.0 else {
            return;
        };
        state.0 = SlotState::Pinned(batches.clone());
        if let (Some(tier), false) = (&self.tier, state.1) {
            tier.pending_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
            tier.pinned_bytes.fetch_add(self.bytes, Ordering::Relaxed);
        }
    }

    /// The window left the store (past retention): it is no longer counted
    /// or cached; snapshots holding it still read it.
    fn left_store(&self) {
        let mut state = self.lock();
        if state.1 {
            return;
        }
        state.1 = true;
        let Some(tier) = &self.tier else {
            return;
        };
        match &state.0 {
            SlotState::Pending(_) => {
                tier.pending_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
            }
            SlotState::Pinned(_) => {
                tier.pinned_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
            }
            SlotState::Stored(_) => tier.cache.remove(self.key),
        }
    }

    /// Starts reading the window's fragment from its file when it is
    /// stored and not cached ([`WindowLocation::prefetch`]); returns the
    /// bytes asked for.
    fn prefetch(&self) -> u64 {
        let location = match &self.lock().0 {
            SlotState::Stored(location) => location.clone(),
            _ => return 0,
        };
        match &self.tier {
            Some(tier) if !tier.cache.contains(self.key) => location.prefetch(),
            _ => 0,
        }
    }

    /// The window's batches: from memory, the cache, or its fragment.
    fn batches(&self) -> Result<Arc<Vec<Batch>>, Error> {
        let location = match &self.lock().0 {
            SlotState::Pending(batches) | SlotState::Pinned(batches) => return Ok(batches.clone()),
            SlotState::Stored(location) => location.clone(),
        };
        let tier = self
            .tier
            .as_ref()
            .ok_or_else(|| Error::Invalid("a stored view window without a tier".into()))?;
        tier.cache
            .get_or_load(self.key, std::time::Instant::now(), || {
                if !tier.decode_delay.is_zero() {
                    std::thread::sleep(tier.decode_delay);
                }
                let timer = Timer::start();
                let batch = location.read(&self.schema, tier.read).map_err(|error| {
                    Error::Invalid(format!(
                        "materialized view {} window ending {}: {error}",
                        self.key.view, self.key.end_ms
                    ))
                })?;
                tier.decode.record(timer);
                tier.cold_reads.fetch_add(1, Ordering::Relaxed);
                tier.cold_read_bytes
                    .fetch_add(location.read_bytes(), Ordering::Relaxed);
                let segment = location.segment();
                let bytes =
                    window_batch_bytes(&batch, |values| segment.shares_dictionary(values)) as u64;
                Ok((Arc::new(vec![batch]), bytes))
            })
    }
}

/// The texts of one text column of one view, each stored once: every
/// window's dictionary column of that view has this one values array, and
/// a window holds only its rows' keys into it. Append-only: a text stays
/// for as long as the data plane runs, as the series interner keeps its
/// series, so a text's code (its series id, for the identity column) never
/// changes and every values array built before is a prefix of the current
/// one. A window read back from a segment adds the texts it holds, so the
/// texts grow with every series read back as well as every series
/// appended.
#[derive(Default)]
struct SharedTexts {
    code_of: HashMap<Arc<str>, u32>,
    texts: Vec<Arc<str>>,
    /// The values array the windows share: the latest built, which may
    /// lack the texts added since ([`Self::current_values`] rebuilds it).
    values: Option<ArrayRef>,
    /// Every values array built so far, by address, held weakly: a window
    /// keyed into one of them is keyed into the latest. A dead entry's
    /// address may be reused, so an entry counts only while alive.
    built: HashMap<usize, Weak<dyn Array>>,
    /// For another dictionary's values (a segment's texts, or a window's
    /// own), by address, held weakly: the code here of each of its entries
    /// met so far (only those), so a segment read again maps keys, not
    /// texts.
    codes_of_foreign: HashMap<usize, ForeignCodes>,
    /// Live entries of `built` and `codes_of_foreign` at their last
    /// pruning: dead entries are dropped when a map doubles past it.
    live_after_pruning: (usize, usize),
}

/// The codes of another dictionary's entries in a [`SharedTexts`].
struct ForeignCodes {
    values: Weak<dyn Array>,
    code_of_entry: HashMap<u32, u32>,
}

/// `values`' address, the key of [`SharedTexts::built`] and
/// [`SharedTexts::codes_of_foreign`].
fn address(values: &ArrayRef) -> usize {
    Arc::as_ptr(values) as *const u8 as usize
}

impl SharedTexts {
    /// `column` keyed into the shared values (codes, which do not change,
    /// over the latest array); `None` when it is not a dictionary of texts,
    /// or, unless `may_rebuild`, when it holds a text the latest array
    /// lacks (its texts are added, so the next rebuild has them). A column
    /// keyed into an older shared array only changes array; another
    /// dictionary's entries are coded once per dictionary.
    fn share(&mut self, column: &ArrayRef, may_rebuild: bool) -> Result<Option<ArrayRef>, Error> {
        let Some(dictionary) = column
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
        else {
            return Ok(None);
        };
        let Some(foreign_values) = dictionary.values().as_any().downcast_ref::<StringArray>()
        else {
            return Ok(None);
        };
        if self
            .values
            .as_ref()
            .is_some_and(|values| Arc::ptr_eq(values, dictionary.values()))
        {
            return Ok(Some(column.clone()));
        }
        let at = address(dictionary.values());
        let alive = |weak: &Weak<dyn Array>| weak.strong_count() > 0;
        let (keys, needed) = if self.built.get(&at).is_some_and(alive) {
            (dictionary.keys().clone(), dictionary.values().len())
        } else {
            let mut foreign = match self.codes_of_foreign.remove(&at) {
                Some(foreign) if alive(&foreign.values) => foreign,
                _ => ForeignCodes {
                    values: Arc::downgrade(dictionary.values()),
                    code_of_entry: HashMap::new(),
                },
            };
            let keyed = self.key_foreign(dictionary, foreign_values, &mut foreign);
            self.codes_of_foreign.insert(at, foreign);
            self.prune();
            keyed?
        };
        let latest = self.values.clone().filter(|values| needed <= values.len());
        let values = match (latest, may_rebuild) {
            (Some(values), _) => values,
            (None, true) => self.current_values(),
            (None, false) => return Ok(None),
        };
        Ok(Some(Arc::new(
            DictionaryArray::<UInt32Type>::try_new(keys, values)
                .map_err(|e| Error::Invalid(e.to_string()))?,
        )))
    }

    /// `dictionary`'s keys as codes here, through (and filling) `foreign`;
    /// with the number of texts those codes need (the largest code + 1).
    fn key_foreign(
        &mut self,
        dictionary: &DictionaryArray<UInt32Type>,
        foreign_values: &StringArray,
        foreign: &mut ForeignCodes,
    ) -> Result<(UInt32Array, usize), Error> {
        let keys = dictionary.keys();
        let mut needed = 0;
        let mut shared_keys = Vec::with_capacity(keys.len());
        for row in 0..keys.len() {
            if keys.is_null(row) {
                shared_keys.push(None);
                continue;
            }
            let entry = keys.value(row);
            let code = match foreign.code_of_entry.get(&entry) {
                Some(&code) => code,
                None => {
                    let code = self.code(foreign_values.value(entry as usize))?;
                    foreign.code_of_entry.insert(entry, code);
                    code
                }
            };
            needed = needed.max(code as usize + 1);
            shared_keys.push(Some(code));
        }
        Ok((UInt32Array::from(shared_keys), needed))
    }

    /// The code of `text`, added when new (the values array is rebuilt
    /// when next asked for).
    fn code(&mut self, text: &str) -> Result<u32, Error> {
        if let Some(&code) = self.code_of.get(text) {
            return Ok(code);
        }
        let code = u32::try_from(self.texts.len())
            .map_err(|_| Error::Invalid("more than u32::MAX texts in one view".into()))?;
        let text: Arc<str> = text.into();
        self.texts.push(text.clone());
        self.code_of.insert(text, code);
        Ok(code)
    }

    /// The values array of every text so far, rebuilt when texts were added
    /// since the latest.
    fn current_values(&mut self) -> ArrayRef {
        if let Some(values) = self.values.as_ref().filter(|v| v.len() == self.texts.len()) {
            return values.clone();
        }
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            self.texts.iter().map(|text| &**text),
        ));
        self.built.insert(address(&values), Arc::downgrade(&values));
        self.prune();
        self.values = Some(values.clone());
        values
    }

    /// Drops the dead entries of `built` and `codes_of_foreign` once
    /// either holds twice the live entries of the last pruning, so pruning
    /// costs a constant per entry added.
    fn prune(&mut self) {
        let (built, foreign) = self.live_after_pruning;
        if self.built.len() <= 2 * built.max(8) && self.codes_of_foreign.len() <= 2 * foreign.max(8)
        {
            return;
        }
        self.built.retain(|_, weak| weak.strong_count() > 0);
        self.codes_of_foreign
            .retain(|_, foreign| foreign.values.strong_count() > 0);
        self.live_after_pruning = (self.built.len(), self.codes_of_foreign.len());
    }

    /// Bytes of the shared values (counted once per view column) and of
    /// the codes kept for other dictionaries' entries.
    fn bytes(&self) -> usize {
        const CODE_ENTRY_BYTES: usize = 16;
        self.values
            .as_ref()
            .map_or(0, |values| values.get_array_memory_size())
            + self
                .codes_of_foreign
                .values()
                .map(|foreign| foreign.code_of_entry.len() * CODE_ENTRY_BYTES)
                .sum::<usize>()
    }
}

/// Each materialized view's stored rows. Cloning shares every batch, so a
/// writer copies only the per-view lists when a run still reads them; the
/// shared texts are shared by every clone (only the precompute thread
/// appends).
#[derive(Default, Clone)]
pub struct ViewStore {
    by_view: BTreeMap<PhysicalASAPNodeId, ViewRows>,
    /// The cold tier, when the views are persisted; without it every
    /// window stays in memory.
    tier: Option<Arc<ViewTier>>,
    /// Per view, window part and text column index, the texts its windows
    /// share. A window split by series keeps one batch per part (the
    /// parts' series are stable across windows), and each part has its own
    /// texts: a run charges each batch it reads for its buffers, the shared
    /// values included, so one view-wide array in every part's batch would
    /// be charged once per part per window.
    texts: BTreeMap<(PhysicalASAPNodeId, usize, usize), Arc<Mutex<SharedTexts>>>,
    /// For a view another refresh group reads (a narrower level of a window
    /// chain, read by `SummaryMergeWindows`): per reader group, the end of
    /// its newest committed window. The view keeps its rows ending after
    /// the oldest of these whatever its retention: the plan sizes the
    /// retention for a reader that runs right behind it, and the precompute
    /// pool lets a group run ahead of its readers.
    readers: BTreeMap<PhysicalASAPNodeId, BTreeMap<usize, i64>>,
    /// Per view, the start of the first window ever stored, or after a
    /// restart the first loaded from the files. Windows are `(start, end]`,
    /// so with the stream start declared, a first window starting before it
    /// holds it and the view has no data before that window: a read
    /// reaching back past it answers from the rows that exist, as PromQL
    /// does over a range that starts before the first sample. A first
    /// window starting at or after the stream start follows windows that
    /// had data and are gone.
    first_start: BTreeMap<PhysicalASAPNodeId, i64>,
    /// Where the producer's stream starts, when declared: no view has data
    /// before it, so a view with no window yet reads as empty there.
    stream_start_ms: Option<i64>,
    /// The windows marked incomplete ([`Self::mark_incomplete`]), by view
    /// and end, with how many marks each holds, while within their view's
    /// retention: a read of a range holding one fails as a read of a
    /// missing window does.
    incomplete: BTreeMap<(PhysicalASAPNodeId, i64), u32>,
    /// How many windows late samples revised ([`Self::merge_late`]).
    revision: u64,
    /// Each revision of the newest [`REVISIONS_KEPT`]: the end of the
    /// window it changed, oldest first. A result cached from this store
    /// names the revision it read; it is stale once a window it read
    /// changed after that ([`Self::changed_since`]).
    revisions: Arc<VecDeque<(u64, i64)>>,
}

/// How many revisions [`ViewStore`] remembers the window of: a result
/// cached before the oldest of them is taken as stale.
const REVISIONS_KEPT: usize = 4096;

impl ViewStore {
    /// Declares where the producer's stream starts (see `stream_start_ms`).
    pub(crate) fn with_stream_start(mut self, stream_start_ms: Option<i64>) -> Self {
        self.stream_start_ms = stream_start_ms;
        self
    }

    /// An empty store whose windows, once written, are read through `tier`.
    pub(crate) fn tiered(tier: Arc<ViewTier>) -> Self {
        Self {
            tier: Some(tier),
            ..Self::default()
        }
    }

    /// The cache of decoded windows, when the views are persisted.
    pub fn window_cache(&self) -> Option<&WindowCache> {
        self.tier.as_deref().map(|tier| &tier.cache)
    }

    /// The window of `view` ending at `end_ms`, to tell it where it was
    /// written.
    pub fn slot(&self, view: PhysicalASAPNodeId, end_ms: i64) -> Option<Arc<WindowSlot>> {
        let rows = self.by_view.get(&view)?;
        let at = rows.partition_point(|window| window.time_range_ms.1 < end_ms);
        rows.get(at)
            .filter(|window| window.time_range_ms.1 == end_ms)
            .map(|window| window.slot.clone())
    }

    /// Checks that `(start, end]` is after `view`'s stored rows.
    fn check_after(&self, view: PhysicalASAPNodeId, (start, end): (i64, i64)) -> Result<(), Error> {
        if start >= end
            || self
                .by_view
                .get(&view)
                .and_then(|rows| rows.last())
                .is_some_and(|window| start < window.time_range_ms.1)
        {
            return Err(Error::Invalid(format!(
                "materialized view {view}: appended rows ({start}, {end}] are empty or not after the stored ones"
            )));
        }
        Ok(())
    }

    /// Adds `slot` covering `time_range_ms` to `view`'s rows, then drops its
    /// rows ending [`kept_ms`] or more before it (the newest are
    /// always kept).
    fn push(&mut self, view: &MaterializedView, time_range_ms: (i64, i64), slot: WindowSlot) {
        let end = time_range_ms.1;
        self.first_start
            .entry(view.node_id)
            .or_insert(time_range_ms.0);
        let rows = self.by_view.entry(view.node_id).or_default();
        rows.push(ViewWindow {
            time_range_ms,
            slot: Arc::new(slot),
        });
        let mut oldest_kept_end = oldest_kept_end(view, end);
        if let Some(&held) = self
            .readers
            .get(&view.node_id)
            .and_then(|r| r.values().min())
        {
            oldest_kept_end = oldest_kept_end.min(held);
        }
        // Rows are oldest first and the one just pushed is the newest, so
        // the rows past retention are a prefix: dropping them costs what
        // they hold, not every row kept.
        let past_retention =
            rows.partition_point(|window| window.time_range_ms.1 <= oldest_kept_end);
        rows.drop_oldest(past_retention.min(rows.len() - 1));
        if !self.incomplete.is_empty() {
            let view = view.node_id;
            self.incomplete
                .retain(|&(marked, end), _| marked != view || end > oldest_kept_end);
        }
    }

    /// Marks `view`'s window ending `end_ms` incomplete, stored or not: a
    /// collector view window some of whose states were lost, or a window
    /// built from one. A read of a range holding it fails, as a read of a
    /// missing window does, so no query answers from it; a result cached
    /// from it is stale. The mark goes when the window leaves the view's
    /// retention.
    pub fn mark_incomplete(&mut self, view: PhysicalASAPNodeId, end_ms: i64) {
        let marks = self.incomplete.entry((view, end_ms)).or_default();
        *marks += 1;
        if *marks == 1 {
            self.revised(end_ms);
        }
    }

    /// Takes back one mark [`Self::mark_incomplete`] put on `view`'s
    /// window ending `end_ms`: a collector view window whose missing base
    /// came within retention, or a window built from one. The window reads
    /// again once no mark is left on it.
    pub fn unmark_incomplete(&mut self, view: PhysicalASAPNodeId, end_ms: i64) {
        if let std::collections::btree_map::Entry::Occupied(mut marks) =
            self.incomplete.entry((view, end_ms))
        {
            *marks.get_mut() -= 1;
            if *marks.get() == 0 {
                marks.remove();
            }
        }
    }

    /// Adds `view`'s window covering `time_range_ms` already written at
    /// `location` (indexed at startup), read back as `schema`.
    pub(crate) fn append_stored(
        &mut self,
        view: &MaterializedView,
        time_range_ms: (i64, i64),
        location: WindowLocation,
        schema: SchemaRef,
    ) -> Result<(), Error> {
        self.check_after(view.node_id, time_range_ms)?;
        let slot = WindowSlot {
            key: WindowKey {
                view: view.node_id,
                end_ms: time_range_ms.1,
                revision: location.revision(),
            },
            schema,
            bytes: 0,
            state: Mutex::new((SlotState::Stored(location), false)),
            tier: self.tier.clone(),
        };
        self.push(view, time_range_ms, slot);
        Ok(())
    }

    /// Registers `readers`, the refresh groups that read `view`, as having
    /// committed nothing yet: until each commits, `view` keeps every row.
    pub fn hold_for_readers(&mut self, view: PhysicalASAPNodeId, readers: &[usize]) {
        let held = self.readers.entry(view).or_default();
        for &reader in readers {
            held.entry(reader).or_insert(i64::MIN);
        }
    }

    /// Reader group `reader` committed its window ending `end_ms`, reading
    /// `view`: rows of `view` ending at or before it are no longer held.
    pub fn reader_committed(&mut self, view: PhysicalASAPNodeId, reader: usize, end_ms: i64) {
        let through = self
            .readers
            .entry(view)
            .or_default()
            .entry(reader)
            .or_insert(end_ms);
        *through = (*through).max(end_ms);
    }

    /// Every view's rows: per view, each window's `(start, end]` and
    /// batches, oldest first (cold windows are decoded; a window that
    /// cannot be read is left out).
    #[doc(hidden)]
    pub fn rows(&self) -> ViewRowsByView {
        self.by_view
            .iter()
            .map(|(view, rows)| {
                let windows = rows
                    .iter()
                    .filter_map(|w| {
                        let batches = w.slot.batches().ok()?;
                        Some((w.time_range_ms, batches.as_ref().clone()))
                    })
                    .collect();
                (*view, windows)
            })
            .collect()
    }

    /// Appends `batches` as `view`'s rows covering `time_range_ms`
    /// (`(start, end]`), then drops its rows ending [`kept_ms`]
    /// or more before `end` (the newest are always kept), except those a
    /// reader group has yet to read ([`Self::hold_for_readers`]). Bad input when
    /// the range is empty or starts before the end of the rows appended
    /// last (the store is append-only). Each text column (a series
    /// identity or a label) is stored with the view's shared texts, so a
    /// text is held once per view however many windows it is in.
    pub fn append(
        &mut self,
        view: &MaterializedView,
        time_range_ms: (i64, i64),
        batches: Vec<Batch>,
    ) -> Result<(), Error> {
        self.check_after(view.node_id, time_range_ms)?;
        let schema = batches
            .first()
            .map(|batch| batch.schema().clone())
            .unwrap_or_else(|| {
                Arc::new(asap_executor::planner::ir::schema::Schema::new(Vec::new()))
            });
        let slot = self.committed_slot(view.node_id, time_range_ms.1, 0, schema, batches)?;
        self.push(view, time_range_ms, slot);
        Ok(())
    }

    /// A committed window's slot of `view` ending `end_ms`, at `revision`:
    /// its batches (keyed into the view's shared texts) in memory until
    /// written.
    fn committed_slot(
        &mut self,
        view: PhysicalASAPNodeId,
        end_ms: i64,
        revision: u64,
        schema: SchemaRef,
        batches: Vec<Batch>,
    ) -> Result<WindowSlot, Error> {
        let batches = batches
            .into_iter()
            .enumerate()
            .map(|(part, batch)| self.share_texts(view, part, batch))
            .collect::<Result<Vec<_>, Error>>()?;
        let bytes = batches
            .iter()
            .map(|batch| window_batch_bytes(batch, |_| true))
            .sum::<usize>() as u64;
        let batches = Arc::new(batches);
        let state = match &self.tier {
            Some(tier) => {
                tier.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
                SlotState::Pending(batches)
            }
            None => SlotState::Pinned(batches),
        };
        Ok(WindowSlot {
            key: WindowKey {
                view,
                end_ms,
                revision,
            },
            schema,
            bytes,
            state: Mutex::new((state, false)),
            tier: self.tier.clone(),
        })
    }

    /// The revision of `view`'s stored window ending `end_ms` (0 until late
    /// samples revise it); `None` when it is not stored.
    pub fn window_revision(&self, view: PhysicalASAPNodeId, end_ms: i64) -> Option<u64> {
        self.slot(view, end_ms).map(|slot| slot.key.revision)
    }

    /// Merges `late`, the rows of `view`'s window ending `end_ms` computed
    /// from late samples alone, into the stored window: a row whose plain
    /// columns equal a stored row's merges its states into that row's
    /// (each kernel's `merge_with`), any other row is added. The window is
    /// replaced by the merged rows at `revision` (in memory until written
    /// again, as a committed window), and a result cached from an earlier
    /// revision that read it is stale ([`Self::changed_since`]). Returns
    /// the merged rows, to write. A window not stored is stored with
    /// `late`'s rows alone when `insert` is set ([`Self::replace_window`]);
    /// otherwise (past the view's retention, skipped or failed) `late` is
    /// lost and the result is `None`. `late` holds at least one batch.
    pub fn merge_late(
        &mut self,
        view: &MaterializedView,
        time_range_ms: (i64, i64),
        revision: u64,
        late: Vec<Batch>,
        insert: bool,
    ) -> Result<Option<Vec<Batch>>, Error> {
        let end_ms = time_range_ms.1;
        let schema = late
            .first()
            .ok_or_else(|| Error::Invalid("no late rows to merge".into()))?
            .schema()
            .clone();
        let Some(old) = self.slot(view.node_id, end_ms) else {
            if !insert {
                return Ok(None);
            }
            let rows = merged_rows(late.iter())?;
            let batches = vec![Batch::try_new(schema, rows)?];
            return self.replace_window(view, time_range_ms, revision, batches, true);
        };
        let view = view.node_id;
        let stored = old.batches()?;
        let rows = merged_rows(stored.iter().chain(&late))?;
        let merged = if rows.is_empty() {
            Vec::new()
        } else {
            vec![Batch::try_new(schema.clone(), rows)?]
        };
        let slot = Arc::new(self.committed_slot(view, end_ms, revision, schema, merged.clone())?);
        let rows = self.by_view.get_mut(&view).expect("the window is stored");
        let at = rows.partition_point(|window| window.time_range_ms.1 < end_ms);
        rows.get_mut(at).expect("the window is stored").slot = slot;
        old.left_store();
        self.revised(end_ms);
        Ok(Some(merged))
    }

    /// Replaces `view`'s window covering `time_range_ms` by `batches` (its
    /// rows computed again) at `revision`, or, when it is not stored and
    /// `insert` is set, stores it behind the newest window: the window of
    /// a collector view whose first states came after a later window's.
    /// A result cached from an earlier revision that read it is stale.
    /// Returns the stored rows, to write; `None` when the window is not
    /// stored and is not inserted (not `insert`, past the view's
    /// retention of its newest window, or overlapping a stored one).
    pub fn replace_window(
        &mut self,
        view: &MaterializedView,
        time_range_ms: (i64, i64),
        revision: u64,
        batches: Vec<Batch>,
        insert: bool,
    ) -> Result<Option<Vec<Batch>>, Error> {
        let (start, end) = time_range_ms;
        let rows = self.by_view.entry(view.node_id).or_default();
        let at = rows.partition_point(|window| window.time_range_ms.1 < end);
        let stored = rows
            .get(at)
            .is_some_and(|window| window.time_range_ms == time_range_ms);
        if !stored {
            let newest = rows.last().map(|window| window.time_range_ms.1);
            let fits = start < end
                && at
                    .checked_sub(1)
                    .and_then(|before| rows.get(before))
                    .is_none_or(|before| before.time_range_ms.1 <= start)
                && rows
                    .get(at)
                    .is_none_or(|after| end <= after.time_range_ms.0)
                && newest.is_none_or(|newest| end > oldest_kept_end(view, newest));
            if !insert || !fits {
                return Ok(None);
            }
        }
        let schema = batches
            .first()
            .map(|batch| batch.schema().clone())
            .unwrap_or_else(|| {
                Arc::new(asap_executor::planner::ir::schema::Schema::new(Vec::new()))
            });
        let slot =
            Arc::new(self.committed_slot(view.node_id, end, revision, schema, batches.clone())?);
        let rows = self.by_view.get_mut(&view.node_id).expect("entered above");
        if stored {
            let stored = rows.get_mut(at).expect("the window is stored");
            let old = std::mem::replace(&mut stored.slot, slot);
            old.left_store();
        } else {
            rows.insert(
                at,
                ViewWindow {
                    time_range_ms,
                    slot,
                },
            );
            let first = self.first_start.entry(view.node_id).or_insert(start);
            *first = (*first).min(start);
        }
        self.revised(end);
        Ok(Some(batches))
    }

    /// Notes a revision of a window ending `end_ms`.
    fn revised(&mut self, end_ms: i64) {
        self.revision += 1;
        let revisions = Arc::make_mut(&mut self.revisions);
        if revisions.len() == REVISIONS_KEPT {
            revisions.pop_front();
        }
        revisions.push_back((self.revision, end_ms));
    }

    /// How many windows late samples revised so far.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Whether a window ending at or before `time_ms` was revised after
    /// `revision` (true when that is older than the revisions remembered):
    /// a result at `time_ms` computed from `revision` may then be stale.
    pub fn changed_since(&self, revision: u64, time_ms: i64) -> bool {
        if revision >= self.revision {
            return false;
        }
        match self.revisions.front() {
            Some(&(oldest, _)) if oldest <= revision + 1 => self
                .revisions
                .iter()
                .any(|&(changed, end)| changed > revision && end <= time_ms),
            _ => true,
        }
    }

    /// `batch`, part `part` of its window, with each text column keyed into
    /// that part's shared texts of `view`.
    fn share_texts(
        &mut self,
        view: PhysicalASAPNodeId,
        part: usize,
        batch: Batch,
    ) -> Result<Batch, Error> {
        for (index, field) in batch.schema().fields.iter().enumerate() {
            if batch.state_column(index).is_none()
                && field.dtype == FieldDataType::Plain(DataType::Utf8)
            {
                self.texts.entry((view, part, index)).or_default();
            }
        }
        keyed_into_shared_texts(
            batch,
            |index| self.texts.get(&(view, part, index)).cloned(),
            true,
        )
    }

    /// The end of `view`'s newest stored rows.
    pub fn stored_through(&self, view: PhysicalASAPNodeId) -> Option<i64> {
        self.by_view
            .get(&view)?
            .last()
            .map(|window| window.time_range_ms.1)
    }
}

/// `batch` with each text column keyed into its shared texts
/// (`texts_of(column index)`), when it has some: a window appended keys
/// its own texts in (`may_rebuild`: the shared array is rebuilt with
/// them); a window read keys its older shared array, or its segment's
/// dictionary, into the latest one, so every window one run reads of a
/// view part shares one array per text column, and the executor resolves
/// each series once per run, not once per window. A window read that
/// holds a text the latest array lacks is handed out as it is (its texts
/// are added for the next read).
fn keyed_into_shared_texts(
    batch: Batch,
    texts_of: impl Fn(usize) -> Option<Arc<Mutex<SharedTexts>>>,
    may_rebuild: bool,
) -> Result<Batch, Error> {
    let schema = batch.schema().clone();
    let mut changed = false;
    let mut columns = Vec::with_capacity(schema.fields.len());
    for (index, field) in schema.fields.iter().enumerate() {
        if let Some(states) = batch.state_column(index) {
            let indices = batch
                .column(index)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| Error::Invalid("state indices are not u32".into()))?
                .clone();
            columns.push(BatchColumn::States {
                indices,
                states: states.clone(),
            });
            continue;
        }
        let column = batch.column(index);
        let shared = match (&field.dtype, texts_of(index)) {
            (FieldDataType::Plain(DataType::Utf8), Some(texts)) => {
                let mut texts = texts.lock().unwrap_or_else(|e| e.into_inner());
                texts.share(column, may_rebuild)?
            }
            _ => None,
        };
        match shared {
            Some(array) => {
                changed |= !Arc::ptr_eq(&array, column);
                columns.push(BatchColumn::Plain(array));
            }
            None => columns.push(BatchColumn::Plain(column.clone())),
        }
    }
    if !changed {
        return Ok(batch);
    }
    Batch::try_from_columns(schema, columns)
}

impl ViewStore {
    /// Bytes of the stored rows: each window in memory as counted when it
    /// was appended (states included, whether or not a run has read them
    /// since), each cached window as the cache charges it, each view's
    /// shared texts once, and each live text dictionary of the segments
    /// holding stored windows once (built when one of their windows is read
    /// back).
    pub fn bytes(&self) -> usize {
        let windows: usize = match &self.tier {
            None => self
                .by_view
                .values()
                .flat_map(ViewRows::iter)
                .map(|window| window.slot.bytes as usize)
                .sum(),
            Some(tier) => {
                let mut pending_and_pinned_bytes = 0;
                let mut dictionary_bytes = 0;
                let mut segments_counted = BTreeSet::new();
                for window in self.by_view.values().flat_map(ViewRows::iter) {
                    match &window.slot.lock().0 {
                        SlotState::Pending(_) | SlotState::Pinned(_) => {
                            pending_and_pinned_bytes += window.slot.bytes as usize
                        }
                        SlotState::Stored(location) => {
                            if segments_counted.insert(Arc::as_ptr(location.segment())) {
                                dictionary_bytes += location.segment().dictionary_bytes();
                            }
                        }
                    }
                }
                pending_and_pinned_bytes + dictionary_bytes + tier.cache.stats().bytes as usize
            }
        };
        let texts: usize = self
            .texts
            .values()
            .map(|texts| texts.lock().unwrap_or_else(|e| e.into_inner()).bytes())
            .sum();
        windows + texts
    }

    /// `view`'s rows whose ranges tile `request.time_range_ms` exactly;
    /// fails when one is missing.
    fn read(
        &self,
        view: &MaterializedView,
        request: &MaterializedViewRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let (requested_start, end) = request.time_range_ms;
        // With the stream start declared, there is no data before it: a
        // range ending before it is empty, and a range reaching back before
        // the view's first window reads the rows that exist (PromQL
        // semantics while a window is still filling) when that window holds
        // the stream start, i.e. starts before it (windows are
        // `(start, end]`). A gap after the first window is still missing
        // data, and so is a range reaching back before a first window
        // starting at or after the stream start: it follows windows skipped
        // as already past retention, or dropped from the files before a
        // restart, among them the one holding the stream start, which had
        // data. Without a declared stream start, the windows before the
        // first may have had data, so they are missing too.
        let start = match (self.stream_start_ms, self.first_start.get(&view.node_id)) {
            (Some(stream_start), _) if end < stream_start => end,
            (Some(stream_start), Some(&first))
                if first < stream_start && requested_start < first =>
            {
                first.min(end)
            }
            _ => requested_start,
        };
        let missing = || {
            Error::Invalid(format!(
                "materialized view {} has no rows tiling ({requested_start}, {end}]",
                view.node_id
            ))
        };
        let selected: Vec<&ViewWindow> = match self.by_view.get(&view.node_id) {
            // Rows are disjoint and oldest first, so the rows inside the
            // range are one run: from the first starting at or after
            // `start` to the last ending at or before `end`.
            Some(rows) => {
                let first = rows.partition_point(|window| window.time_range_ms.0 < start);
                let past_last = rows.partition_point(|window| window.time_range_ms.1 <= end);
                rows.range(first, past_last).collect()
            }
            // Wholly before the stream start: no data, not missing data.
            None if start == end => Vec::new(),
            None => return Err(missing()),
        };
        // The selected ranges, oldest first, must tile `(start, end]`.
        let mut covered_to = start;
        for window in &selected {
            let (row_start, row_end) = window.time_range_ms;
            if row_start != covered_to {
                return Err(missing());
            }
            covered_to = row_end;
        }
        if covered_to != end {
            return Err(missing());
        }
        let after_start = start.saturating_add(1);
        if let Some(&(_, incomplete)) = (after_start <= end)
            .then(|| {
                self.incomplete
                    .range((view.node_id, after_start)..=(view.node_id, end))
                    .next()
                    .map(|(window, _)| window)
            })
            .flatten()
        {
            return Err(Error::Invalid(format!(
                "materialized view {}: its window ending {incomplete} is incomplete (a collector state was lost), so ({requested_start}, {end}] cannot be read whole",
                view.node_id
            )));
        }
        // Cold windows are decoded as the stream is pulled, so a run holds
        // one decoded window at a time beyond what the cache keeps. Their
        // fragments are read from disk ahead of the decode, up to
        // `PREFETCH_AHEAD_BYTES` past it, so their disk reads queue
        // together instead of each waiting in turn.
        let slots: Vec<Arc<WindowSlot>> = selected
            .into_iter()
            .map(|window| window.slot.clone())
            .collect();
        let mut prefetched_bytes = vec![0u64; slots.len()];
        let (mut prefetched_to, mut bytes_ahead) = (0, 0u64);
        let (texts, view_id) = (&self.texts, view.node_id);
        // The view's shared texts rebuilt once, here, with the texts earlier
        // reads added; the windows read below add texts but rebuild nothing
        // (a window holding a text the array lacks is handed out as read),
        // so a read holds a text column's lock for one rebuild at most.
        for shared in texts
            .range((view_id, 0, 0)..=(view_id, usize::MAX, usize::MAX))
            .map(|(_, shared)| shared)
        {
            shared
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .current_values();
        }
        Ok(stream::iter(0..slots.len())
            .flat_map(move |at| {
                while prefetched_to < slots.len()
                    && (prefetched_to <= at || bytes_ahead < PREFETCH_AHEAD_BYTES)
                {
                    prefetched_bytes[prefetched_to] = slots[prefetched_to].prefetch();
                    bytes_ahead += prefetched_bytes[prefetched_to];
                    prefetched_to += 1;
                }
                bytes_ahead -= prefetched_bytes[at];
                let batches: Vec<Result<Batch, Error>> = if context.is_cancelled() {
                    vec![Err(Error::Cancelled)]
                } else {
                    match slots[at].batches() {
                        // Each part's text columns over the part's current
                        // shared texts.
                        Ok(batches) => batches
                            .iter()
                            .enumerate()
                            .map(|(part, batch)| {
                                keyed_into_shared_texts(
                                    batch.clone(),
                                    |index| texts.get(&(view_id, part, index)).cloned(),
                                    false,
                                )
                            })
                            .collect(),
                        Err(error) => vec![Err(error)],
                    }
                };
                stream::iter(batches)
            })
            .boxed_local())
    }
}

/// The rows of `batches`, one per distinct value of their plain columns:
/// rows with equal plain columns are one row whose states are merged.
fn merged_rows<'a>(batches: impl Iterator<Item = &'a Batch>) -> Result<Vec<Vec<Value>>, Error> {
    let mut rows: Vec<Vec<Value>> = Vec::new();
    let mut row_of: HashMap<Vec<u8>, usize> = HashMap::new();
    for batch in batches {
        for row in batch.to_rows() {
            let mut key = Vec::new();
            for value in row.iter().filter(|v| !matches!(v, Value::Summary { .. })) {
                key.extend(value.key()?);
            }
            let Some(&at) = row_of.get(&key) else {
                row_of.insert(key, rows.len());
                rows.push(row);
                continue;
            };
            for (stored, late) in rows[at].iter_mut().zip(row) {
                if let (Value::Summary { state, .. }, Value::Summary { state: other, .. }) =
                    (stored, late)
                {
                    *state = Arc::from(
                        state
                            .merge_with(&*other)
                            .map_err(|e| Error::Invalid(format!("merging a late state: {e}")))?,
                    );
                }
            }
        }
    }
    Ok(rows)
}

/// A window batch's bytes apart from its shared texts: its own buffers and
/// every state column in full ([`Batch::stored_bytes`], view-layout columns
/// held outside any run included) less each text column's values array
/// that `is_shared`, which is counted once by its owner: the view's
/// [`SharedTexts`] for a window as appended, its segment's dictionary for
/// a window read back from its file. A window read back with dictionaries
/// of its own rows' texts is charged them. A window's cache charge both
/// when appended and when read back. A window evicted from the cache
/// while a run still holds it is counted nowhere until the run drops it:
/// its own dictionaries, as its states already were.
fn window_batch_bytes(batch: &Batch, is_shared: impl Fn(&ArrayRef) -> bool) -> usize {
    let shared: usize = (0..batch.schema().fields.len())
        .filter(|&index| batch.state_column(index).is_none())
        .filter_map(|index| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .map(|dictionary| dictionary.values())
                .filter(|values| is_shared(values))
                .map(|values| values.get_array_memory_size())
        })
        .sum();
    batch.stored_bytes().saturating_sub(shared)
}

/// The newest published snapshot of the store, which every query run reads.
pub(crate) struct PublishedStore {
    snapshot: RwLock<(RawShards, Arc<ViewStore>)>,
    /// The watermark as of the raw data published, `i64::MIN` before the
    /// first: no sample at or before it is expected any more.
    watermark_ms: std::sync::atomic::AtomicI64,
}

impl PublishedStore {
    /// Nothing published yet: no raw data, no views.
    pub(crate) fn new() -> Self {
        Self {
            snapshot: RwLock::default(),
            watermark_ms: std::sync::atomic::AtomicI64::new(i64::MIN),
        }
    }

    /// Makes `raw_data`, complete through `watermark_ms`, what new runs
    /// read.
    pub(crate) fn publish_raw_data(&self, raw_data: RawShards, watermark_ms: Option<i64>) {
        self.snapshot.write().unwrap_or_else(|e| e.into_inner()).0 = raw_data;
        if let Some(watermark_ms) = watermark_ms {
            self.watermark_ms.fetch_max(watermark_ms, Ordering::SeqCst);
        }
    }

    /// The watermark as of the raw data published; `None` before the
    /// first.
    pub(crate) fn watermark_ms(&self) -> Option<i64> {
        Some(self.watermark_ms.load(Ordering::SeqCst)).filter(|&w| w != i64::MIN)
    }

    /// Makes `views` what new runs read.
    pub(crate) fn publish_views(&self, views: Arc<ViewStore>) {
        self.snapshot.write().unwrap_or_else(|e| e.into_inner()).1 = views;
    }

    /// What runs starting now read: the newest published raw data and
    /// views. The watermark is read first: raw data is published before
    /// the watermark that covers it, so the snapshot read next holds every
    /// sample at or before this watermark.
    pub(crate) fn snapshot(&self) -> Snapshot {
        let watermark_ms = self.watermark_ms();
        let (raw_data, views) = self
            .snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Snapshot::published(raw_data, views, watermark_ms)
    }

    /// The views last published.
    pub(crate) fn views(&self) -> Arc<ViewStore> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .1
            .clone()
    }
}

/// Every metric a `Scan` of `nodes` reads.
pub fn scanned_metrics<'a>(
    nodes: impl IntoIterator<
        Item = &'a asap_executor::planner::plan::physical_asap_dag::PhysicalASAPDAGNode,
    >,
) -> BTreeSet<String> {
    use asap_executor::planner::ir::{NonASAPOp, Operator};
    nodes
        .into_iter()
        .filter_map(|node| match &node.payload {
            Operator::NonASAP(NonASAPOp::Scan { source, .. }) => {
                Some(stored_metric(source).to_string())
            }
            _ => None,
        })
        .collect()
}

/// The stored metric a `Scan` of `source` reads: a time series' metric,
/// or the metric a SQL table names. The data plane stores time series
/// only; a table's rows are its metric's samples, each with its time, its
/// `value` and its labels as the table's other columns ([`column_kind`]).
pub fn stored_metric(source: &Source) -> &str {
    match source {
        Source::TimeSeries { metric } => metric,
        Source::Table { table_ref } => table_ref,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_executor::planner::ir::scalar::expr_ir::{CompareOpKind, ScalarValue};
    use asap_executor::planner::ir::scalar::{ExprSemantics, ScalarExpr};
    use asap_executor::planner::ir::schema::Field;
    use asap_executor::planner::plan::materialized_view::STATE_FORMAT_VERSION;
    use asap_executor::values::Value;

    use crate::series_ids::intern_pairs;

    /// The rows the row-wise store this one replaced read: every retained
    /// sample of the metric in `(start, end]`, in arrival order, with the
    /// series identity serialized per series.
    fn row_read(
        samples: &[RawSample],
        schema: &Schema,
        range: Option<(i64, i64)>,
    ) -> Vec<Vec<Value>> {
        samples
            .iter()
            .filter(|s| {
                range.is_none_or(|(start, end)| start < s.timestamp_ms && s.timestamp_ms <= end)
            })
            .map(|sample| {
                schema
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        if Some(index) == schema.time_index {
                            Value::Timestamp(sample.timestamp_ms)
                        } else if field.name == PROMQL_SERIES_IDENTITY {
                            let labels: &BTreeMap<String, String> = sample.labels;
                            Value::Utf8(serde_json::to_string(labels).unwrap().into())
                        } else if field.name == "value" {
                            Value::Float64(sample.value)
                        } else {
                            Value::Utf8(
                                sample
                                    .labels
                                    .get(&field.name)
                                    .cloned()
                                    .unwrap_or_default()
                                    .into(),
                            )
                        }
                    })
                    .collect()
            })
            .collect()
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                Field::plain("job", DataType::Utf8, false),
            ],
            0,
            vec![],
        ))
    }

    /// Samples of `m_store_test` from four series (two sharing a `job`, one
    /// without one) every 700 ms over 30 s, sent in requests of 3 s with
    /// series interleaved, plus one late sample.
    fn samples() -> Vec<Vec<RawSample>> {
        let series = [
            intern_pairs(&[("__name__", "m_store_test"), ("job", "a"), ("i", "1")]),
            intern_pairs(&[("__name__", "m_store_test"), ("job", "a"), ("i", "2")]),
            intern_pairs(&[("__name__", "m_store_test"), ("job", "b"), ("i", "3")]),
            intern_pairs(&[("__name__", "m_store_test"), ("i", "4")]),
        ];
        let mut requests: Vec<Vec<RawSample>> = Vec::new();
        for t in (0..30_000).step_by(700) {
            if t % 3_000 < 700 {
                requests.push(Vec::new());
            }
            for (index, series) in series.iter().enumerate() {
                requests.last_mut().unwrap().push(RawSample {
                    labels: series,
                    timestamp_ms: t + index as i64,
                    value: (t / 100 + index as i64) as f64,
                });
            }
        }
        requests.push(vec![RawSample {
            labels: series[0],
            timestamp_ms: 4_242,
            value: -1.0,
        }]);
        requests
    }

    fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<String> {
        let mut text: Vec<String> = rows.drain(..).map(|row| format!("{row:?}")).collect();
        text.sort();
        text
    }

    fn read_rows(
        raw: &RawData,
        schema: &Arc<Schema>,
        range: Option<(i64, i64)>,
        reads: Option<&RawReads>,
    ) -> Vec<Vec<Value>> {
        let request = RawDataRequest {
            time_range_ms: range,
            schema,
            predicates: &[],
        };
        raw.read("m_store_test", &request, reads, None)
            .unwrap()
            .iter()
            .flat_map(Batch::to_rows)
            .collect()
    }

    /// A window of view 1 covering `(end - 1, end]`, with no rows.
    fn view_window(end: i64) -> ViewWindow {
        ViewWindow {
            time_range_ms: (end - 1, end),
            slot: Arc::new(WindowSlot {
                key: WindowKey {
                    view: 1,
                    end_ms: end,
                    revision: 0,
                },
                schema: Arc::new(Schema::new(Vec::new())),
                bytes: 0,
                state: Mutex::new((SlotState::Pinned(Arc::new(Vec::new())), false)),
                tier: None,
            }),
        }
    }

    fn ends<'a>(windows: impl Iterator<Item = &'a ViewWindow>) -> Vec<i64> {
        windows.map(|window| window.time_range_ms.1).collect()
    }

    /// A view's rows over several chunks answer as one list would:
    /// lookups, ranges, an insert and dropping the oldest across a chunk
    /// boundary.
    #[test]
    fn view_rows_over_chunks_read_as_one_list() {
        let count = 2 * WINDOWS_PER_CHUNK + WINDOWS_PER_CHUNK / 2;
        let mut rows = ViewRows::default();
        let mut model: Vec<i64> = Vec::new();
        for i in 0..count as i64 {
            rows.push(view_window(2 * i + 2));
            model.push(2 * i + 2);
        }
        assert_eq!(rows.chunks.len(), 3);
        assert_eq!(rows.len(), count);
        for end in [
            0,
            1,
            2,
            3,
            2048,
            2049,
            2050,
            4097,
            2 * count as i64,
            2 * count as i64 + 5,
        ] {
            let at = rows.partition_point(|window| window.time_range_ms.1 < end);
            assert_eq!(at, model.partition_point(|&e| e < end), "end {end}");
            assert_eq!(
                rows.get(at).map(|w| w.time_range_ms.1),
                model.get(at).copied()
            );
        }
        let (first, past_last) = (WINDOWS_PER_CHUNK - 3, WINDOWS_PER_CHUNK + 3);
        assert_eq!(ends(rows.range(first, past_last)), model[first..past_last]);
        assert_eq!(ends(rows.range(count, count)), Vec::<i64>::new());
        let at = WINDOWS_PER_CHUNK + 7;
        rows.insert(at, view_window(model[at] - 1));
        model.insert(at, model[at] - 1);
        assert_eq!(ends(rows.iter()), model);
        let dropped: Vec<ViewWindow> = rows.chunks[0].1.iter().take(3).cloned().collect();
        rows.drop_oldest(WINDOWS_PER_CHUNK + 5);
        model.drain(..WINDOWS_PER_CHUNK + 5);
        assert_eq!(ends(rows.iter()), model);
        assert_eq!(
            rows.last().map(|w| w.time_range_ms.1),
            model.last().copied()
        );
        assert!(dropped.iter().all(|window| window.slot.lock().1));
        assert!(rows.chunks.iter().all(|(_, chunk)| !chunk.is_empty()));
        assert_eq!(rows.len(), model.len());
        // Lookups after dropping count from the oldest window kept.
        rows.push(view_window(4 * count as i64));
        model.push(4 * count as i64);
        for (at, &end) in model.iter().enumerate() {
            assert_eq!(rows.get(at).map(|w| w.time_range_ms.1), Some(end));
            assert_eq!(rows.partition_point(|w| w.time_range_ms.1 < end), at);
        }
        assert!(rows.get(model.len()).is_none());
    }

    /// A clone shares every chunk; appending to the original copies only
    /// the chunk it writes, so a write after a run or the published
    /// snapshot took a clone costs one chunk, however many windows the
    /// view keeps.
    #[test]
    fn appending_to_shared_rows_copies_one_chunk() {
        let mut rows = ViewRows::default();
        for end in 1..=(3 * WINDOWS_PER_CHUNK as i64 - 1) {
            rows.push(view_window(end));
        }
        let published = rows.clone();
        rows.push(view_window(3 * WINDOWS_PER_CHUNK as i64));
        let shared = rows
            .chunks
            .iter()
            .zip(&published.chunks)
            .filter(|((_, a), (_, b))| Arc::ptr_eq(a, b))
            .count();
        assert_eq!(shared, 2);
        assert_eq!(published.len(), 3 * WINDOWS_PER_CHUNK - 1);
        assert_eq!(rows.len(), 3 * WINDOWS_PER_CHUNK);
    }

    /// A columnar read returns the rows the row-wise read returned, for
    /// ranges inside one pane, across panes (the open one included) and
    /// unbounded, before and after panes are compacted; and so do reads
    /// that share converted chunks, as a range request's steps do.
    #[test]
    fn columnar_read_returns_the_row_read_rows() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        let ranges = [
            None,
            Some((5_000, 10_000)),
            Some((4_000, 4_242)),
            Some((2_100, 27_001)),
            Some((25_000, 40_000)),
            Some((-10, 0)),
        ];
        for sealed in [false, true] {
            if sealed {
                raw.seal_through(20_000);
            }
            let shared = RawReads::default();
            for range in ranges {
                for reads in [None, Some(&shared), Some(&shared)] {
                    assert_eq!(
                        sorted(read_rows(&raw, &schema, range, reads)),
                        sorted(row_read(&all, &schema, range)),
                        "range {range:?}, sealed {sealed}, shared {}",
                        reads.is_some()
                    );
                }
            }
            let converted: usize = shared.shards.iter().map(|s| s.lock().unwrap().len()).sum();
            // An unsorted pane is read as one chunk, its chunks merged.
            let metric = &raw.by_metric["m_store_test"];
            let read_chunks: usize = metric
                .panes
                .iter()
                .map(|(end, pane)| {
                    if metric.unsorted.contains_key(end) {
                        1
                    } else {
                        pane.len()
                    }
                })
                .sum();
            assert_eq!(converted, read_chunks, "each chunk converted once");
        }
        // A closed pane is compacted into one chunk; the open ones are not.
        let panes = &raw.by_metric["m_store_test"].panes;
        assert_eq!(panes[&5_000].len(), 1);
        assert!(panes[&25_000].len() > 1);
    }

    /// Panes kept compressed read back as the columnar panes did, row for
    /// row, take fewer bytes, and a late sample of a compressed pane joins
    /// it in time order.
    #[test]
    fn compressed_panes_read_as_the_columnar_ones() {
        let schema = schema();
        let mut columnar = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in samples() {
            columnar.append(&request);
        }
        let mut compressed = columnar.clone();
        // A block per pane.
        compress_in_blocks_of(&mut compressed, 20_000, 1);
        let read = |raw: &RawData| sorted(read_rows(raw, &schema, Some((0, 30_000)), None));
        assert_eq!(read(&compressed), read(&columnar));
        assert!(compressed.bytes() < columnar.bytes());
        assert_eq!(compressed.len(), columnar.len());
        let late = RawSample {
            timestamp_ms: 7_350,
            value: 99.0,
            ..samples()[0][0].clone()
        };
        columnar.append(std::slice::from_ref(&late));
        compressed.append(std::slice::from_ref(&late));
        assert_eq!(read(&compressed), read(&columnar));
    }

    /// Requests out of time order (concurrent senders) each add a chunk of
    /// their own rather than rebuilding the pane: reads return exactly the
    /// rows, in the order, one pane sorted by time (equal times in arrival
    /// order) returns, before and after sealing, and after a late request
    /// into a sealed pane; sealing leaves one chunk per pane.
    #[test]
    fn out_of_order_requests_read_as_one_sorted_pane() {
        let schema = schema();
        let mut requests = samples();
        // Each pair of requests arrives swapped.
        for pair in requests.chunks_mut(2) {
            pair.reverse();
        }
        let late = vec![
            RawSample {
                timestamp_ms: 9_100,
                value: 42.0,
                ..requests[0][0].clone()
            },
            RawSample {
                timestamp_ms: 6_000,
                value: 43.0,
                ..requests[0][1].clone()
            },
        ];
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            let before: Vec<Arc<Chunk>> = raw.chunks().cloned().collect();
            raw.append(request);
            // No pane is rebuilt: every chunk held before is still held.
            let after: Vec<Arc<Chunk>> = raw.chunks().cloned().collect();
            assert!(before
                .iter()
                .all(|chunk| after.iter().any(|kept| Arc::ptr_eq(chunk, kept))));
        }
        // What the pane held when each request rebuilt it: every row so
        // far, stably sorted by time.
        let sorted_pane = |requests: &[Vec<RawSample>]| {
            let mut all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
            all.sort_by_key(|sample| sample.timestamp_ms);
            let mut reference = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
            reference.append(&all);
            reference
        };
        let ranges = [
            None,
            Some((5_000, 10_000)),
            Some((2_100, 27_001)),
            Some((25_000, 40_000)),
        ];
        let same = |raw: &RawData, reference: &RawData, step: &str| {
            for range in ranges {
                let in_order = |raw: &RawData| -> Vec<String> {
                    read_rows(raw, &schema, range, None)
                        .iter()
                        .map(|row| format!("{row:?}"))
                        .collect()
                };
                assert_eq!(
                    in_order(raw),
                    in_order(reference),
                    "{step}, range {range:?}"
                );
            }
            assert_eq!((raw.len(), raw.bytes()), walked_totals(raw), "{step}");
        };
        same(&raw, &sorted_pane(&requests), "unsealed");
        raw.seal_through(20_000);
        let panes = &raw.by_metric["m_store_test"].panes;
        assert!(panes.range(..=20_000).all(|(_, pane)| pane.len() == 1));
        same(&raw, &sorted_pane(&requests), "sealed");
        raw.append(&late);
        requests.push(late);
        same(
            &raw,
            &sorted_pane(&requests),
            "a late request into sealed panes",
        );
        raw.seal_through(20_000);
        same(&raw, &sorted_pane(&requests), "sealed again");
    }

    /// Compresses the test metric's panes through `through_ms`, here and
    /// now, in blocks of `samples_per_series`.
    fn compress_in_blocks_of(raw: &mut RawData, through_ms: i64, samples_per_series: usize) {
        if let Some(panes) =
            raw.panes_to_compress_in_blocks_of("m_store_test", through_ms, samples_per_series)
        {
            raw.install_compressed(panes.encode());
        }
    }

    /// Several batches of one metric can be in flight: a second take gets
    /// only panes newer than the first; installed in either order, reads
    /// equal the columnar ones, and a block a late sample changed while in
    /// flight is taken again once the newest batch is installed.
    #[test]
    fn batches_in_flight_install_in_any_order() {
        let schema = schema();
        let mut columnar = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in samples() {
            columnar.append(&request);
        }
        columnar.seal_through(30_000);
        let mut raw = columnar.clone();
        let first = raw
            .panes_to_compress_in_blocks_of("m_store_test", 15_000, 7)
            .expect("panes through 15 s");
        assert!(raw
            .panes_to_compress_in_blocks_of("m_store_test", 15_000, 7)
            .is_none());
        let second = raw
            .panes_to_compress_in_blocks_of("m_store_test", 25_000, 7)
            .expect("panes after 15 s");
        assert!(second.samples() > 0 && first.samples() > 0);
        // A late sample changes a pane of the first batch while in flight.
        let late = RawSample {
            timestamp_ms: 7_400,
            value: 5.0,
            ..samples()[0][0].clone()
        };
        for raw in [&mut raw, &mut columnar] {
            raw.append(std::slice::from_ref(&late));
            raw.seal_through(30_000);
        }
        raw.install_compressed(second.encode());
        raw.install_compressed(first.encode());
        let read = |raw: &RawData| sorted(read_rows(raw, &schema, Some((0, 30_000)), None));
        assert_eq!(read(&raw), read(&columnar));
        assert_eq!(walked_totals(&raw), (raw.len(), raw.bytes()));
        assert!(raw.by_metric["m_store_test"].panes.contains_key(&10_000));
        compress_in_blocks_of(&mut raw, 25_000, 7);
        assert!(!raw.by_metric["m_store_test"].panes.contains_key(&10_000));
        assert_eq!(read(&raw), read(&columnar));
    }

    /// The samples and panes held, by walking every pane.
    fn walked_panes(raw: &RawData) -> usize {
        raw.by_metric
            .values()
            .map(|metric| {
                metric.panes.len()
                    + metric
                        .compressed
                        .values()
                        .map(|block| block.pane_ends.len())
                        .sum::<usize>()
            })
            .sum()
    }

    /// Panes compressed several to a block read back as the columnar ones,
    /// row for row, over ranges inside, across and outside blocks: after
    /// compressing, after late samples in a block's first, middle and last
    /// pane, after compressing
    /// again, and after evicting part of a block. A block taken off the
    /// thread is installed only if a late sample changed none of its panes.
    #[test]
    fn multi_pane_blocks_read_as_the_columnar_ones() {
        let schema = schema();
        let mut columnar = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in samples() {
            columnar.append(&request);
        }
        columnar.seal_through(30_000);
        let mut compressed = columnar.clone();
        let ranges = [
            None,
            Some((0, 30_000)),
            Some((4_000, 12_000)),
            Some((9_999, 10_001)),
            Some((10_000, 20_000)),
            Some((14_500, 26_000)),
        ];
        let same = |columnar: &RawData, compressed: &RawData, step: &str| {
            for range in ranges {
                let read = |raw: &RawData| sorted(read_rows(raw, &schema, range, None));
                assert_eq!(read(compressed), read(columnar), "{step}, range {range:?}");
            }
            assert_eq!(
                (compressed.len(), compressed.bytes(), compressed.panes()),
                {
                    let (samples, bytes) = walked_totals(compressed);
                    (samples, bytes, walked_panes(compressed))
                },
                "{step}"
            );
            assert_eq!(compressed.len(), columnar.len(), "{step}");
            assert_eq!(compressed.panes(), columnar.panes(), "{step}");
        };
        // About 7 samples per series per pane: two panes to a block.
        compress_in_blocks_of(&mut compressed, 25_000, 14);
        let blocks = &compressed.by_metric["m_store_test"].compressed;
        assert!(blocks.len() >= 2);
        assert!(blocks.values().all(|block| block.pane_ends.len() == 2));
        assert!(compressed.bytes() < columnar.bytes());
        same(&columnar, &compressed, "compressed");
        let late = |timestamp_ms: i64, value: f64| RawSample {
            timestamp_ms,
            value,
            ..samples()[1][2].clone()
        };
        let firsts: Vec<i64> = blocks.values().map(|block| block.first_end()).collect();
        let lasts: Vec<i64> = blocks.keys().copied().collect();
        for (step, sample) in [
            (
                "a late sample in a block's first pane",
                late(firsts[0] - 1, 1.5),
            ),
            (
                "a late sample in a block's last pane",
                late(lasts[1] - 4_000, 2.5),
            ),
            ("a late sample at a block's boundary", late(lasts[0], 3.5)),
            (
                "another late sample in a block",
                late(firsts[1] - 2_500, 4.5),
            ),
        ] {
            for raw in [&mut columnar, &mut compressed] {
                raw.append(std::slice::from_ref(&sample));
                raw.seal_through(30_000);
            }
            same(&columnar, &compressed, step);
            compress_in_blocks_of(&mut compressed, 25_000, 14);
            same(&columnar, &compressed, &format!("{step}, compressed again"));
        }
        // Taken off the thread, then a late sample: that block stays
        // columnar; the next take compresses it.
        let job = compressed
            .panes_to_compress_in_blocks_of("m_store_test", 30_000, 7)
            .expect("panes to compress");
        assert!(compressed
            .panes_to_compress_in_blocks_of("m_store_test", 30_000, 7)
            .is_none());
        let sample = late(26_000, 5.5);
        for raw in [&mut columnar, &mut compressed] {
            raw.append(std::slice::from_ref(&sample));
        }
        compressed.install_compressed(job.encode());
        same(
            &columnar,
            &compressed,
            "a block changed while it was encoded",
        );
        assert!(compressed.by_metric["m_store_test"]
            .panes
            .contains_key(&30_000));
        compressed.seal_through(30_000);
        columnar.seal_through(30_000);
        compress_in_blocks_of(&mut compressed, 30_000, 7);
        assert!(!compressed.by_metric["m_store_test"]
            .panes
            .contains_key(&30_000));
        same(&columnar, &compressed, "compressed after the change");
        // Evicting through the middle of a block keeps the block; reads
        // return no evicted sample.
        let cut = firsts[1];
        for raw in [&mut columnar, &mut compressed] {
            raw.evict_through("m_store_test", cut);
        }
        for range in [None, Some((cut, 30_000))] {
            let read = |raw: &RawData| sorted(read_rows(raw, &schema, range, None));
            assert_eq!(
                read(&compressed),
                read(&columnar),
                "evicted, range {range:?}"
            );
        }
        assert_eq!(
            walked_totals(&compressed),
            (compressed.len(), compressed.bytes())
        );
    }

    /// The samples and bytes held, by walking every pane.
    fn walked_totals(raw: &RawData) -> (usize, usize) {
        let columnar = raw.chunks().fold((0, 0), |(samples, bytes), chunk| {
            (samples + chunk.len(), bytes + chunk.bytes())
        });
        raw.by_metric
            .values()
            .flat_map(|metric| metric.compressed.values())
            .fold(columnar, |(samples, bytes), pane| {
                (samples + pane.samples, bytes + pane.bytes)
            })
    }

    /// The running sample and byte totals equal a walk over every pane
    /// after each step of appends in and out of order, late samples of a
    /// sealed and of a compressed pane, sealing, compressing and evicting.
    #[test]
    fn running_totals_equal_a_walk_over_the_panes() {
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        let check = |raw: &RawData, step: &str| {
            assert_eq!((raw.len(), raw.bytes()), walked_totals(raw), "after {step}");
        };
        let late = |timestamp_ms: i64| RawSample {
            timestamp_ms,
            value: 7.0,
            ..samples()[0][0].clone()
        };
        for request in samples() {
            raw.append(&request);
            check(&raw, "an append");
        }
        raw.seal_through(15_000);
        check(&raw, "sealing");
        // In order within its sealed pane: a second chunk, then compacted.
        raw.append(&[late(14_999)]);
        check(&raw, "a late sample after a sealed pane's newest");
        // Older than its sealed pane's newest: the pane is sorted again.
        raw.append(&[late(11_000)]);
        check(&raw, "a late sample within a sealed pane");
        raw.append(&[late(9_999)]);
        check(&raw, "a late sample after another sealed pane's newest");
        assert_eq!(raw.by_metric["m_store_test"].panes[&10_000].len(), 2);
        raw.seal_through(20_000);
        check(&raw, "sealing again");
        // Sealing visits only the panes after its last watermark and the
        // sealed ones late samples changed: every pane sealed is one chunk.
        let panes = &raw.by_metric["m_store_test"].panes;
        assert!(panes.range(..=20_000).all(|(_, pane)| pane.len() == 1));
        assert!(panes[&25_000].len() > 1);
        compress_in_blocks_of(&mut raw, 15_000, 14);
        check(&raw, "compressing");
        raw.append(&[late(7_350)]);
        check(&raw, "a late sample of a compressed pane");
        compress_in_blocks_of(&mut raw, 20_000, 14);
        check(&raw, "compressing again");
        raw.evict_through("m_store_test", 9_000);
        check(&raw, "evicting compressed panes");
        raw.evict_through("m_store_test", 22_000);
        check(&raw, "evicting columnar panes");
        assert!(!raw.is_empty());
        let emptied = raw.emptied();
        check(&emptied, "emptying");
        assert_eq!((emptied.len(), emptied.bytes()), (0, 0));
    }

    /// `column = 'v'` on column `column` of the request schema.
    fn label_is(column: usize, value: &str) -> ScalarExpr<()> {
        compare_label(column, CompareOpKind::Eq, value)
    }

    fn compare_label(column: usize, op: CompareOpKind, value: &str) -> ScalarExpr<()> {
        ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(column)),
            op,
            right: Box::new(ScalarExpr::Literal(ScalarValue::Utf8(value.into()))),
            semantics: ExprSemantics::Promql,
        }
    }

    fn label_in(column: usize, values: &[&str], negated: bool) -> ScalarExpr<()> {
        ScalarExpr::InList {
            expr: Box::new(ScalarExpr::Column(column)),
            list: values
                .iter()
                .map(|v| ScalarExpr::Literal(ScalarValue::Utf8((*v).into())))
                .collect(),
            negated,
        }
    }

    /// `job = 'v'` on the test schema's `job` column.
    fn job_is(value: &str) -> ScalarExpr<()> {
        label_is(3, value)
    }

    /// A read of `metric` with `predicates`: its rows, batches and rows in
    /// the time range.
    fn read_with(
        raw: &RawData,
        metric: &str,
        schema: &Arc<Schema>,
        range: Option<(i64, i64)>,
        predicates: &[ScalarExpr<()>],
        reads: Option<&RawReads>,
        partition: Option<&PartitionReads>,
    ) -> (Vec<Vec<Value>>, usize, u64) {
        let request = RawDataRequest {
            time_range_ms: range,
            schema,
            predicates,
        };
        let read = raw
            .read_counted(
                metric,
                &request,
                reads,
                partition,
                SelectedSeries::of(&request, reads).as_ref(),
            )
            .unwrap();
        let rows = read.batches.iter().flat_map(Batch::to_rows).collect();
        (rows, read.batches.len(), read.rows_in_time_range)
    }

    /// The rows of `rows` whose column `column` holds one of `values`: the
    /// rows the executor's filter keeps from an unfiltered read.
    fn filtered(rows: Vec<Vec<Value>>, column: usize, values: &[&str]) -> Vec<Vec<Value>> {
        rows.into_iter()
            .filter(|row| matches!(&row[column], Value::Utf8(v) if values.contains(&&**v)))
            .collect()
    }

    /// The samples of the series whose `job` is `job`.
    fn of_job(samples: &[RawSample], job: &str) -> Vec<RawSample> {
        samples
            .iter()
            .filter(|s| s.labels.get("job").map(String::as_str) == Some(job))
            .cloned()
            .collect()
    }

    /// A read whose predicates restrict `job` returns the rows of the
    /// series holding it only: the unfiltered read's rows filtered
    /// afterwards. For ranges inside one pane, across panes and
    /// unbounded; with the open panes, after sealing and from compressed
    /// blocks; with and without shared conversions. Its rows in the time
    /// range are the rows a read without predicates returns.
    #[test]
    fn label_selected_read_returns_the_selected_series_rows() {
        let schema = schema();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &samples() {
            raw.append(request);
        }
        let ranges = [
            None,
            Some((5_000, 10_000)),
            Some((4_000, 4_242)),
            Some((2_100, 27_001)),
        ];
        let predicates = [
            (vec![job_is("a")], vec!["a"]),
            (vec![label_in(3, &["a", "b"], false)], vec!["a", "b"]),
            (
                vec![ScalarExpr::BoolOr(vec![job_is("b"), job_is("c")])],
                vec!["b", "c"],
            ),
            // The series without a `job` reads it as `''`.
            (vec![job_is("")], vec![""]),
            (vec![label_in(3, &["a", ""], false)], vec!["a", ""]),
            // Values compare case-sensitively: no series holds `A`.
            (vec![job_is("A")], vec!["A"]),
        ];
        for stage in ["open", "sealed", "compressed"] {
            match stage {
                "sealed" => raw.seal_through(20_000),
                "compressed" => compress_in_blocks_of(&mut raw, 20_000, 1),
                _ => {}
            }
            let shared = RawReads::default();
            for range in ranges {
                let (all, _, _) = read_with(&raw, "m_store_test", &schema, range, &[], None, None);
                for (predicate, values) in &predicates {
                    for reads in [None, Some(&shared), Some(&shared)] {
                        let what = format!(
                            "{predicate:?}, range {range:?}, {stage}, shared {}",
                            reads.is_some()
                        );
                        let (rows, _, in_range) =
                            read_with(&raw, "m_store_test", &schema, range, predicate, reads, None);
                        assert_eq!(
                            sorted(rows),
                            sorted(filtered(all.clone(), 3, values)),
                            "{what}"
                        );
                        assert_eq!(in_range as usize, all.len(), "{what}: rows in range");
                    }
                }
            }
        }
    }

    /// A series whose label value shares a hash with an allowed value
    /// (forced: `"a~collides"` hashes as `"a"`) is read too: a false
    /// positive. The executor re-applies the `Scan`'s predicates to a raw
    /// read's rows, so its rows are dropped there and the answer is exact;
    /// the rows of the series holding the allowed value are all read.
    #[test]
    fn a_value_hash_collision_reads_extra_rows_and_misses_none() {
        let schema = schema();
        let metric = "m_store_collision";
        let series = [
            intern_pairs(&[("__name__", metric), ("job", "a")]),
            intern_pairs(&[("__name__", metric), ("job", "a~collides")]),
            intern_pairs(&[("__name__", metric), ("job", "b")]),
        ];
        let samples: Vec<RawSample> = (0..30)
            .flat_map(|t| {
                series.iter().map(move |labels| RawSample {
                    labels,
                    timestamp_ms: t * 1_000 + 1,
                    value: t as f64,
                })
            })
            .collect();
        let mut raw = RawData::for_metrics(&[metric.to_string()], 5_000);
        raw.append(&samples);
        let (all, _, _) = read_with(&raw, metric, &schema, None, &[], None, None);
        let (rows, _, _) = read_with(&raw, metric, &schema, None, &[job_is("a")], None, None);
        assert_eq!(
            sorted(rows.clone()),
            sorted(filtered(all.clone(), 3, &["a", "a~collides"]))
        );
        // The executor's filter of the rows read: exactly job `a`'s rows.
        assert_eq!(
            sorted(filtered(rows, 3, &["a"])),
            sorted(filtered(all, 3, &["a"]))
        );
    }

    /// Predicates the store does not push down (`!=`, `NOT IN`, regular
    /// expressions, negated regular expressions) read every series, as
    /// without predicates: the executor applies them.
    #[test]
    fn unrecognized_predicates_read_every_series() {
        let schema = schema();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &samples() {
            raw.append(request);
        }
        let (all, _, _) = read_with(&raw, "m_store_test", &schema, None, &[], None, None);
        for predicate in [
            compare_label(3, CompareOpKind::Ne, "a"),
            label_in(3, &["a"], true),
            compare_label(3, CompareOpKind::Regex, "a|b"),
            compare_label(3, CompareOpKind::NotRegex, "a"),
        ] {
            let (rows, _, in_range) = read_with(
                &raw,
                "m_store_test",
                &schema,
                None,
                std::slice::from_ref(&predicate),
                None,
                None,
            );
            assert_eq!(sorted(rows), sorted(all.clone()), "{predicate:?}");
            assert_eq!(in_range as usize, all.len(), "{predicate:?}");
        }
    }

    /// A predicate on a label no series holds selects no series (each
    /// reads it as `''`, which the executor would not keep either), and a
    /// series lacking a restricted label is not selected.
    #[test]
    fn a_predicate_on_a_missing_label_selects_no_series() {
        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                Field::plain("job", DataType::Utf8, false),
                Field::plain("zone", DataType::Utf8, false),
            ],
            0,
            vec![],
        ));
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &samples() {
            raw.append(request);
        }
        let (all, _, _) = read_with(&raw, "m_store_test", &schema, None, &[], None, None);
        let read = |predicates: &[ScalarExpr<()>]| {
            read_with(&raw, "m_store_test", &schema, None, predicates, None, None)
        };
        let (rows, batches, in_range) = read(&[label_is(4, "x")]);
        assert_eq!((rows.len(), batches, in_range as usize), (0, 0, all.len()));
        assert_eq!(filtered(all.clone(), 4, &["x"]).len(), 0);
        // `job = 'a'`: the series without a `job` is not read.
        let (rows, _, _) = read(&[job_is("a"), label_in(4, &["x", "y"], true)]);
        assert_eq!(sorted(rows), sorted(filtered(all.clone(), 3, &["a"])));
    }

    /// Series with more than 64 labels, restricted on the labels past the
    /// 64th: the selected series' rows exactly. Guards against a selection
    /// that tracks restricted labels in a 64-bit mask (a filtered read of
    /// the replaced backend lost rows that way).
    #[test]
    fn selects_on_label_columns_past_the_64th() {
        const LABELS: usize = 70;
        let name = |label: usize| format!("l{label:02}");
        let mut fields = vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
            Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
        ];
        fields.extend((0..LABELS).map(|label| Field::plain(name(label), DataType::Utf8, false)));
        let schema = Arc::new(Schema::with_time_index(fields, 0, vec![]));
        let column = |label: usize| 3 + label;
        // Series `s` holds `l{k} = v{(s + k) % 5}` for every label `k`.
        let series: Vec<&'static Series> = (0..10)
            .map(|s| {
                let mut pairs = vec![("__name__".to_string(), "m_wide".to_string())];
                pairs.extend((0..LABELS).map(|k| (name(k), format!("v{}", (s + k) % 5))));
                intern_pairs(&pairs)
            })
            .collect();
        let mut raw = RawData::for_metrics(&["m_wide".to_string()], 5_000);
        for t in (0..20_000).step_by(1_000) {
            let request: Vec<RawSample> = series
                .iter()
                .enumerate()
                .map(|(index, labels)| RawSample {
                    labels,
                    timestamp_ms: t + index as i64,
                    value: index as f64,
                })
                .collect();
            raw.append(&request);
        }
        raw.seal_through(10_000);
        let (all, _, _) = read_with(&raw, "m_wide", &schema, None, &[], None, None);
        let (rows, _, _) = read_with(
            &raw,
            "m_wide",
            &schema,
            None,
            &[label_in(column(69), &["v1", "v2"], false)],
            None,
            None,
        );
        let expected = filtered(all.clone(), column(69), &["v1", "v2"]);
        assert_eq!(expected.len(), all.len() * 2 / 5);
        assert_eq!(sorted(rows), sorted(expected.clone()));
        // Two restricted labels past the 64th: their intersection.
        let (rows, _, _) = read_with(
            &raw,
            "m_wide",
            &schema,
            None,
            &[
                label_in(column(69), &["v1", "v2"], false),
                label_is(column(65), "v3"),
            ],
            None,
            None,
        );
        let expected = filtered(expected, column(65), &["v3"]);
        assert!(!expected.is_empty());
        assert_eq!(sorted(rows), sorted(expected));
    }

    /// `__name__` as a label column: a predicate on it selects every series
    /// of the metric, or none for another name.
    #[test]
    fn a_predicate_on_the_metric_name_selects_by_it() {
        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain("__name__", DataType::Utf8, false),
                Field::plain("job", DataType::Utf8, false),
            ],
            0,
            vec![],
        ));
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &samples() {
            raw.append(request);
        }
        let read = |predicates: &[ScalarExpr<()>]| {
            read_with(&raw, "m_store_test", &schema, None, predicates, None, None).0
        };
        let all = read(&[]);
        assert_eq!(read(&[label_is(2, "m_store_test")]).len(), all.len());
        assert!(read(&[label_is(2, "other")]).is_empty());
        assert_eq!(
            sorted(read(&[label_is(2, "m_store_test"), label_is(3, "a")])),
            sorted(filtered(all, 3, &["a"]))
        );
    }

    /// Random conjunctions of `=`, `IN`, `!=`, `NOT IN` and `OR`s (on one
    /// label or several) over labels some series lack, with values
    /// including `''` and another case: the executor's filter over the
    /// pushed-down read keeps exactly what it keeps over the full read.
    #[test]
    fn executor_filtering_of_a_selected_read_equals_that_of_the_full_read() {
        use asap_executor::expressions::CompiledExpression;
        use asap_executor::planner::ir::OperatorNode;

        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                Field::plain("job", DataType::Utf8, false),
                Field::plain("zone", DataType::Utf8, false),
                Field::plain("i", DataType::Utf8, false),
            ],
            0,
            vec![],
        ));
        // Series over every combination of `job` in {a, b, '', absent} and
        // `zone` in {x, absent}.
        let mut series: Vec<&'static Series> = Vec::new();
        for (index, job) in ["a", "b", "", "-"].iter().enumerate() {
            for zone in ["x", "-"] {
                let i = format!("{index}{zone}");
                let mut pairs = vec![("__name__", "m_store_prop"), ("i", i.as_str())];
                if *job != "-" {
                    pairs.push(("job", job));
                }
                if zone != "-" {
                    pairs.push(("zone", zone));
                }
                series.push(intern_pairs(&pairs));
            }
        }
        let mut raw = RawData::for_metrics(&["m_store_prop".to_string()], 5_000);
        for t in (0..12_000).step_by(1_000) {
            let request: Vec<RawSample> = series
                .iter()
                .enumerate()
                .map(|(index, labels)| RawSample {
                    labels,
                    timestamp_ms: t + index as i64,
                    value: index as f64,
                })
                .collect();
            raw.append(&request);
        }
        raw.seal_through(5_000);
        // A small deterministic generator (xorshift).
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        const VALUES: [&str; 5] = ["a", "b", "", "x", "A"];
        let atom = |next: &mut dyn FnMut(u64) -> u64| {
            let column = 3 + next(3) as usize;
            let value = VALUES[next(5) as usize];
            match next(4) {
                0 => label_is(column, value),
                1 => compare_label(column, CompareOpKind::Ne, value),
                2 => label_in(column, &[value, VALUES[next(5) as usize]], false),
                _ => label_in(column, &[value], true),
            }
        };
        let compile = |predicate: &ScalarExpr<()>| {
            let planned = predicate
                .map_operator_refs(&mut |_| -> std::rc::Rc<OperatorNode> { unreachable!() });
            CompiledExpression::compile(&planned, &schema).unwrap()
        };
        let keep = |predicates: &[CompiledExpression], rows: Vec<Vec<Value>>| -> Vec<String> {
            sorted(
                rows.into_iter()
                    .filter(|row| {
                        predicates
                            .iter()
                            .all(|p| matches!(p.evaluate(row).unwrap(), Value::Bool(true)))
                    })
                    .collect(),
            )
        };
        let (all, _, _) = read_with(&raw, "m_store_prop", &schema, None, &[], None, None);
        let shared = RawReads::default();
        let mut pushed_down = 0;
        for case in 0..500 {
            let conjuncts = 1 + next(3);
            let predicates: Vec<ScalarExpr<()>> = (0..conjuncts)
                .map(|_| match next(3) {
                    0 => ScalarExpr::BoolOr(vec![atom(&mut next), atom(&mut next)]),
                    _ => atom(&mut next),
                })
                .collect();
            let reads = (case % 2 == 0).then_some(&shared);
            let (rows, _, _) = read_with(
                &raw,
                "m_store_prop",
                &schema,
                None,
                &predicates,
                reads,
                None,
            );
            if rows.len() < all.len() {
                pushed_down += 1;
            }
            let compiled: Vec<CompiledExpression> = predicates.iter().map(compile).collect();
            assert_eq!(
                keep(&compiled, rows),
                keep(&compiled, all.clone()),
                "{predicates:?}"
            );
        }
        assert!(pushed_down > 100, "only {pushed_down} cases pushed down");
    }

    /// A chunk holding none of the selected series yields no batch.
    #[test]
    fn chunks_without_a_selected_series_are_skipped() {
        let schema = schema();
        let a = intern_pairs(&[("__name__", "m_store_test"), ("job", "a"), ("i", "1")]);
        let b = intern_pairs(&[("__name__", "m_store_test"), ("job", "b"), ("i", "3")]);
        let sample = |labels, timestamp_ms| RawSample {
            labels,
            timestamp_ms,
            value: 1.0,
        };
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        // Pane 5 000: both series; pane 10 000: `b` only, in two chunks.
        raw.append(&[sample(a, 1_000), sample(b, 1_000)]);
        raw.append(&[sample(b, 6_000)]);
        raw.append(&[sample(b, 7_000)]);
        let range = Some((0, 10_000));
        let read = |job| {
            read_with(
                &raw,
                "m_store_test",
                &schema,
                range,
                &[job_is(job)],
                None,
                None,
            )
        };
        let (rows, batches, in_range) = read("a");
        assert_eq!((rows.len(), batches, in_range), (1, 1, 4));
        let (rows, batches, in_range) = read("none");
        assert_eq!((rows.len(), batches, in_range), (0, 0, 4));
    }

    /// Reads sharing converted chunks keep a selected conversion apart from
    /// the whole one and from another selection's, in either order; reads
    /// of one selection convert each chunk once.
    #[test]
    fn shared_conversions_keep_selections_apart() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        // Every pane sorted, so each stored chunk is read as it is.
        raw.seal_through(30_000);
        let shared = RawReads::default();
        let whole = sorted(row_read(&all, &schema, None));
        let job_a = sorted(row_read(&of_job(&all, "a"), &schema, None));
        let job_b = sorted(row_read(&of_job(&all, "b"), &schema, None));
        for _ in 0..2 {
            for (predicates, expected) in [
                (vec![], &whole),
                (vec![job_is("a")], &job_a),
                (vec![job_is("b")], &job_b),
                (vec![], &whole),
            ] {
                let (rows, _, _) = read_with(
                    &raw,
                    "m_store_test",
                    &schema,
                    None,
                    &predicates,
                    Some(&shared),
                    None,
                );
                assert_eq!(&sorted(rows), expected, "{predicates:?}");
            }
        }
        // Each chunk once whole, and once per selection keeping some but
        // not all of its series (one keeping all reads the whole
        // conversion; one keeping none converts nothing).
        let cut_by = |job: &str| {
            raw.chunks()
                .filter(|c| {
                    let kept = c
                        .series
                        .iter()
                        .filter(|s| s.get("job").map(String::as_str) == Some(job))
                        .count();
                    0 < kept && kept < c.series.len()
                })
                .count()
        };
        let converted = shared.conversions.load(Ordering::Relaxed) as usize;
        assert_eq!(converted, raw.chunks().count() + cut_by("a") + cut_by("b"));
    }

    /// A read with random label predicates returns exactly the rows the
    /// pushed-down ones keep, judged here row by row on the label texts (a
    /// missing label reads as `''`). Rows may lack a label or hold an
    /// empty one; in half of the cases both labels take the same texts, so
    /// a value accepted under the wrong label shows. The predicates are
    /// equalities, `IN`, `OR`s of equalities, lists holding `''`, values no
    /// row holds, and forms left to the executor (`NOT`, `!=`, regular
    /// expressions). Read with and without a time range, a series
    /// partition and shared conversions, from open, sealed and compressed
    /// panes, then again after late rows bring series and label values
    /// first seen after the first reads.
    #[test]
    fn a_filtered_read_returns_exactly_the_matching_rows() {
        const METRIC: &str = "m_store_filtered";
        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain("job", DataType::Utf8, false),
                Field::plain("instance", DataType::Utf8, false),
            ],
            0,
            vec![],
        ));
        let mut state = 0x5eed_u64;
        let mut random = move |below: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % below
        };
        let partition = SeriesPartition { index: 1, count: 3 };
        let (mut kept_some, mut kept_none) = (0, 0);
        for case in 0..120 {
            let kinds = [["j", "i"], ["w", "w"]][random(2)];
            // Texts of this case only; text 0 is the empty one.
            let text = |kind: &str, i: usize| match i {
                0 => String::new(),
                i => format!("{kind}{case}_{i}"),
            };
            // A sample of texts `(job, instance)` at `t`: an empty text is
            // a label the series holds at even `t`, and lacks at odd `t`.
            let sample = |job: &str, instance: &str, t: i64| {
                let mut pairs = vec![("__name__", METRIC)];
                for (name, value) in [("job", job), ("instance", instance)] {
                    if !value.is_empty() || t % 2 == 0 {
                        pairs.push((name, value));
                    }
                }
                RawSample {
                    labels: intern_pairs(&pairs),
                    timestamp_ms: t,
                    value: t as f64,
                }
            };
            // Early rows hold texts below 5; a third of the late rows hold
            // texts 5 to 9: new series, of new values.
            let mut row = |t: i64, first: usize| {
                let (job, instance) = (first + random(5), first + random(5));
                sample(&text(kinds[0], job), &text(kinds[1], instance), t)
            };
            let early: Vec<RawSample> = (1..120).map(|t| row(t * 201, 0)).collect();
            let late: Vec<RawSample> = (1..60)
                .map(|t| row(t * 403 + 1, if t % 3 == 0 { 5 } else { 0 }))
                .collect();
            // The conjuncts, and the values the pushed-down ones allow per
            // label (job, instance).
            let mut allowed: [Option<Vec<String>>; 2] = [None, None];
            let mut predicates = Vec::new();
            for _ in 0..1 + random(4) {
                let which = random(2);
                let column = 2 + which;
                // Early rows hold texts below 5, late rows below 10.
                let below = [5, 12][random(2)];
                let values: Vec<String> = (0..1 + random(4))
                    .map(|_| text(kinds[which], random(below)))
                    .collect();
                let refs: Vec<&str> = values.iter().map(String::as_str).collect();
                let (predicate, pushed) = match random(8) {
                    0 => (label_is(column, refs[0]), Some(values[..1].to_vec())),
                    1 | 2 => (label_in(column, &refs, false), Some(values.clone())),
                    3 => (
                        ScalarExpr::BoolOr(refs.iter().map(|v| label_is(column, v)).collect()),
                        Some(values.clone()),
                    ),
                    4 => (label_in(column, &refs, true), None),
                    5 => (compare_label(column, CompareOpKind::Ne, refs[0]), None),
                    6 => (compare_label(column, CompareOpKind::Regex, refs[0]), None),
                    _ => (
                        label_in(column, &[refs[0], ""], false),
                        Some(vec![values[0].clone(), String::new()]),
                    ),
                };
                predicates.push(predicate);
                if let Some(values) = pushed {
                    match &mut allowed[which] {
                        Some(kept) => kept.retain(|v| values.contains(v)),
                        none => *none = Some(values),
                    }
                }
            }
            let keeps = |sample: &RawSample| {
                ["job", "instance"]
                    .iter()
                    .zip(&allowed)
                    .all(|(label, allowed)| {
                        let text = sample.labels.get(*label).map_or("", String::as_str);
                        allowed.as_ref().is_none_or(|a| a.iter().any(|v| v == text))
                    })
            };
            let start = random(15_000) as i64;
            let ranges = [None, Some((start, start + 1 + random(9_000) as i64))];
            let mut check = |raw: &RawData, held: &[RawSample], when: &str| {
                for range in ranges {
                    for part in [None, Some(partition)] {
                        let read: Vec<RawSample> = held
                            .iter()
                            .filter(|s| part.is_none_or(|p| p.holds(s.labels.id)))
                            .cloned()
                            .collect();
                        let in_range = row_read(&read, &schema, range).len();
                        let kept: Vec<RawSample> = read.into_iter().filter(keeps).collect();
                        let expected = sorted(row_read(&kept, &schema, range));
                        kept_some += usize::from(!expected.is_empty() && expected.len() < in_range);
                        kept_none += usize::from(expected.is_empty() && in_range > 0);
                        let shared = RawReads::default();
                        // The second shared read is answered by the cut
                        // the first one cached.
                        for reads in [None, Some(&shared), Some(&shared)] {
                            let part_reads = part.map(PartitionReads::new);
                            let (rows, _, rows_in_range) = read_with(
                                raw,
                                METRIC,
                                &schema,
                                range,
                                &predicates,
                                reads,
                                part_reads.as_ref(),
                            );
                            let what = format!(
                                "case {case} {when}, {range:?}, partition {}, shared {}: \
                                 {predicates:?}",
                                part.is_some(),
                                reads.is_some()
                            );
                            assert_eq!(sorted(rows), expected, "{what}");
                            assert_eq!(rows_in_range as usize, in_range, "{what}");
                        }
                    }
                }
            };
            let mut raw = RawData::for_metrics(&[METRIC.to_string()], 5_000);
            early.chunks(17).for_each(|rows| raw.append(rows));
            check(&raw, &early, "open");
            raw.seal_through(15_000);
            check(&raw, &early, "sealed");
            if let Some(panes) = raw.panes_to_compress_in_blocks_of(METRIC, 15_000, 2) {
                raw.install_compressed(panes.encode());
            }
            check(&raw, &early, "compressed");
            raw.append(&late);
            let all = [early, late].concat();
            check(&raw, &all, "with late rows");
            raw.seal_through(25_000);
            check(&raw, &all, "sealed again");
        }
        assert!(kept_some > 300 && kept_none > 30, "{kept_some} {kept_none}");
    }

    /// A filtered read's time over 12M rows of 700,000 series, keeping the
    /// series of 5 (then 26) of 1,000 `service` values: the shape label
    /// selection changes are measured with. Median of 3 reads, one
    /// thread. Run with
    /// `cargo test --release -p asap-storage-engine --lib bench_filtered_read -- --ignored --nocapture`.
    #[test]
    #[ignore = "benchmark: 12M rows; run in release with --ignored --nocapture"]
    fn bench_filtered_read_of_many_series() {
        const METRIC: &str = "m_bench_filtered";
        const SERIES: usize = 700_000;
        const ROWS: usize = 12_000_000;
        const SERVICES: usize = 1_000;
        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain("service", DataType::Utf8, false),
            ],
            0,
            vec![],
        ));
        let interning = std::time::Instant::now();
        let series: Vec<&'static Series> = (0..SERIES)
            .map(|i| {
                intern_pairs(&[
                    ("__name__", METRIC.to_string()),
                    ("env", format!("env-{}", i % 3)),
                    ("instance", format!("host-{i}")),
                    ("job", format!("job-{}", i % 20)),
                    ("region", format!("region-{}", i % 8)),
                    ("service", format!("svc-{}", i % SERVICES)),
                ])
            })
            .collect();
        println!(
            "interned {SERIES} series in {:.0} ms",
            interning.elapsed().as_secs_f64() * 1e3
        );
        let mut raw = RawData::for_metrics(&[METRIC.to_string()], 5_000);
        // One row of every series each 10 s (one pane in two), sent in
        // requests of 100,000 rows.
        let mut sent = 0;
        let mut step = 0;
        while sent < ROWS {
            let count = SERIES.min(ROWS - sent);
            let rows: Vec<RawSample> = series[..count]
                .iter()
                .map(|labels| RawSample {
                    labels,
                    timestamp_ms: step * 10_000 + 1,
                    value: step as f64,
                })
                .collect();
            rows.chunks(100_000).for_each(|request| raw.append(request));
            sent += count;
            step += 1;
        }
        raw.seal_through(step * 10_000);
        for values in [5, 26] {
            let texts: Vec<String> = (0..values).map(|v| format!("svc-{}", v * 37)).collect();
            let refs: Vec<&str> = texts.iter().map(String::as_str).collect();
            let predicates = [label_in(2, &refs, false)];
            let request = RawDataRequest {
                time_range_ms: None,
                schema: &schema,
                predicates: &predicates,
            };
            let mut millis = Vec::new();
            let mut returned = 0;
            for _ in 0..3 {
                let started = std::time::Instant::now();
                let batches = raw.read(METRIC, &request, None, None).unwrap();
                millis.push(started.elapsed().as_secs_f64() * 1e3);
                returned = batches.iter().map(Batch::num_rows).sum::<usize>();
            }
            millis.sort_by(f64::total_cmp);
            println!(
                "filtered read: {ROWS} rows, {SERIES} series, {values} values, 1 thread: \
                 median {:.1} ms of {millis:.1?}, {returned} rows returned",
                millis[1]
            );
        }
    }

    /// An ingestion run's part of the series and the label selection
    /// compose: the rows of the part's series that the predicates select.
    #[test]
    fn series_partition_and_label_selection_compose() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        for index in 0..2 {
            let partition = SeriesPartition { index, count: 2 };
            let reads = PartitionReads::new(partition);
            let expected: Vec<RawSample> = of_job(&all, "a")
                .into_iter()
                .filter(|s| partition.holds(s.labels.id))
                .collect();
            let (rows, _, _) = read_with(
                &raw,
                "m_store_test",
                &schema,
                None,
                &[job_is("a")],
                None,
                Some(&reads),
            );
            assert_eq!(
                sorted(rows),
                sorted(row_read(&expected, &schema, None)),
                "partition {index}"
            );
        }
    }

    /// Eviction drops the panes ending at or before the cutoff, keeps the
    /// pane the cutoff falls in, and no read returns a sample at or
    /// before the cutoff: a read of a range starting before it fails (its
    /// window would be partial), a read of every sample returns the kept
    /// ones.
    #[test]
    fn evicts_whole_panes() {
        let schema = schema();
        let all: Vec<RawSample> = samples().into_iter().flatten().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        raw.append(&all);
        let bytes_before = raw.bytes();
        raw.evict_through("m_store_test", 12_000);
        let ends: Vec<i64> = raw.by_metric["m_store_test"]
            .panes
            .keys()
            .copied()
            .collect();
        assert_eq!(ends, [15_000, 20_000, 25_000, 30_000]);
        assert!(raw.bytes() < bytes_before);
        let kept: Vec<RawSample> = all
            .iter()
            .filter(|s| s.timestamp_ms > 12_000)
            .cloned()
            .collect();
        for range in [None, Some((12_000, 14_000))] {
            assert_eq!(
                sorted(read_rows(&raw, &schema, range, None)),
                sorted(row_read(&kept, &schema, range)),
            );
        }
        let request = RawDataRequest {
            time_range_ms: Some((0, 14_000)),
            schema: &schema,
            predicates: &[],
        };
        assert!(raw.read("m_store_test", &request, None, None).is_err());
    }

    /// A window missing behind the newest (a collector view's whose first
    /// states came late) is inserted in order, so a range across it tiles
    /// again; one overlapping a stored window, or past the view's retention
    /// of its newest, is not; without `insert`, nothing missing is stored.
    #[test]
    fn a_missing_window_is_inserted_behind_the_newest() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 100,
        }))
        .unwrap();
        let mut views = ViewStore::default();
        for end in [110, 130] {
            views.append(&view, (end - 10, end), Vec::new()).unwrap();
        }
        assert!(views
            .replace_window(&view, (110, 120), 0, Vec::new(), false)
            .unwrap()
            .is_none());
        let revision = views.revision();
        assert!(views
            .replace_window(&view, (110, 120), 0, Vec::new(), true)
            .unwrap()
            .is_some());
        assert!(views.changed_since(revision, 120));
        let ends: Vec<i64> = views.rows()[&1].iter().map(|(range, _)| range.1).collect();
        assert_eq!(ends, [110, 120, 130]);
        // Overlapping (115, 125], and (20, 30], past retention (130 − 100).
        for range in [(115, 125), (20, 30)] {
            assert!(views
                .replace_window(&view, range, 0, Vec::new(), true)
                .unwrap()
                .is_none());
        }
        assert_eq!(views.rows()[&1].len(), 3);
    }

    /// A view read returns exactly the stored windows that tile the
    /// requested range, and fails when they do not.
    #[test]
    fn view_reads_select_the_windows_tiling_the_range() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let mut views = ViewStore::default().with_stream_start(Some(5));
        for end in [10, 20, 30, 40] {
            views.append(&view, (end - 10, end), Vec::new()).unwrap();
        }
        let context = RunContext::new(
            asap_executor::runtime::Scope::Query {
                evaluation_time_ms: 40,
            },
            asap_executor::runtime::Limits::default(),
        )
        .unwrap();
        let schema = schema();
        for (range, tiled) in [
            ((10, 30), true),
            ((0, 40), true),
            ((30, 40), true),
            ((5, 30), false),
            ((10, 35), false),
            ((40, 50), false),
            // With the stream start declared inside the first window, there
            // is no data before that window: a range reaching back past it
            // reads the rows that exist (PromQL semantics while a window
            // fills), and one ending before the stream start is empty.
            ((-20, 20), true),
            ((-10, 0), true),
            ((-5, 25), false),
        ] {
            let request = MaterializedViewRequest {
                time_range_ms: range,
                schema: &schema,
            };
            assert_eq!(
                views.read(&view, &request, context.clone()).is_ok(),
                tiled,
                "{range:?}"
            );
        }
        // Without a declared stream start, windows before the first may
        // have had data; with the first window starting exactly at the
        // stream start, the window `(-10, 0]` holding it had data (a sample
        // at the stream start). Either way a range reaching back past the
        // first window is missing data; one ending before the stream start
        // is still empty.
        let mut undeclared = ViewStore::default();
        let mut at_stream_start = ViewStore::default().with_stream_start(Some(0));
        for views in [&mut undeclared, &mut at_stream_start] {
            views.append(&view, (0, 10), Vec::new()).unwrap();
        }
        for (views, range, tiled) in [
            (&undeclared, (-20, 10), false),
            (&at_stream_start, (-20, 10), false),
            (&at_stream_start, (-20, -10), true),
            (&at_stream_start, (0, 10), true),
        ] {
            let request = MaterializedViewRequest {
                time_range_ms: range,
                schema: &schema,
            };
            assert_eq!(
                views.read(&view, &request, context.clone()).is_ok(),
                tiled,
                "{range:?}"
            );
        }
    }

    /// A window marked incomplete (a collector state of it was lost) fails
    /// every read of a range holding it, stored or not, as a missing window
    /// does; ranges beside it read. It reads again once each mark is taken
    /// back. The mark goes once the window leaves the view's retention.
    #[test]
    fn a_range_holding_an_incomplete_window_is_not_read() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 30,
        }))
        .unwrap();
        let mut views = ViewStore::default().with_stream_start(Some(0));
        for end in [10, 20, 30] {
            views.append(&view, (end - 10, end), Vec::new()).unwrap();
        }
        let revision = views.revision();
        views.mark_incomplete(1, 20);
        assert!(views.changed_since(revision, 20));
        let context = RunContext::new(
            asap_executor::runtime::Scope::Query {
                evaluation_time_ms: 30,
            },
            asap_executor::runtime::Limits::default(),
        )
        .unwrap();
        let schema = schema();
        let read = |views: &ViewStore, range| {
            let request = MaterializedViewRequest {
                time_range_ms: range,
                schema: &schema,
            };
            views.read(&view, &request, context.clone()).is_ok()
        };
        assert!(!read(&views, (10, 20)));
        assert!(!read(&views, (0, 30)));
        assert!(read(&views, (0, 10)));
        assert!(read(&views, (20, 30)));
        assert!(read(&views, (20, 20)));
        // A second mark: taking one back leaves the window unread, taking
        // both back reads it again.
        views.mark_incomplete(1, 20);
        views.unmark_incomplete(1, 20);
        assert!(!read(&views, (10, 20)));
        views.unmark_incomplete(1, 20);
        assert!(read(&views, (10, 20)));
        views.mark_incomplete(1, 20);
        // Two windows on, the window ending 20 is past retention.
        for end in [40, 50] {
            views.append(&view, (end - 10, end), Vec::new()).unwrap();
        }
        assert!(views.incomplete.is_empty());
    }

    /// When the watermark jumps past a view's retention, its windows that
    /// would already be dropped are never built, so its first stored window
    /// starts after the stream start: the skipped windows had data, and a
    /// range reaching back into them is missing data, not empty. Only a
    /// range wholly before the stream start reads as empty.
    #[test]
    fn windows_skipped_after_the_stream_start_are_missing() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let mut views = ViewStore::default().with_stream_start(Some(0));
        for end in [270, 280] {
            views.append(&view, (end - 10, end), Vec::new()).unwrap();
        }
        let context = RunContext::new(
            asap_executor::runtime::Scope::Query {
                evaluation_time_ms: 280,
            },
            asap_executor::runtime::Limits::default(),
        )
        .unwrap();
        let schema = schema();
        for (range, tiled) in [
            ((0, 30), false),
            ((250, 280), false),
            ((260, 280), true),
            ((-20, -10), true),
        ] {
            let request = MaterializedViewRequest {
                time_range_ms: range,
                schema: &schema,
            };
            assert_eq!(
                views.read(&view, &request, context.clone()).is_ok(),
                tiled,
                "{range:?}"
            );
        }
    }

    /// Every window of a view keys its text columns into one shared values
    /// array: a series identity is stored once per view, the rows read back
    /// unchanged, and a series first seen in a later window is added
    /// without changing the earlier windows' rows.
    #[test]
    fn view_windows_share_one_copy_of_each_text() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let schema = schema();
        // Identities of 200 bytes: one copy of 101 of them is 20 KB.
        let identity = |s: usize| {
            format!(
                r#"{{"__name__":"data","instance":"host-{s:04}","pad":"{}"}}"#,
                "x".repeat(155)
            )
        };
        let window = |end: i64, series: usize| -> Vec<Vec<Value>> {
            (0..series)
                .map(|s| {
                    vec![
                        Value::Timestamp(end),
                        Value::Float64(s as f64),
                        Value::Utf8(identity(s).into()),
                        Value::Utf8(format!("job-{}", s % 3).into()),
                    ]
                })
                .collect()
        };
        let mut views = ViewStore::default();
        let mut appended = Vec::new();
        for (end, series) in [(10, 100), (20, 100), (30, 101)] {
            let rows = window(end, series);
            views
                .append(
                    &view,
                    (end - 10, end),
                    vec![Batch::try_new(schema.clone(), rows.clone()).unwrap()],
                )
                .unwrap();
            appended.push(rows);
        }
        let stored = &views.by_view[&1];
        for (window, rows) in stored.iter().zip(&appended) {
            assert_eq!(
                format!("{:?}", window.batches()[0].to_rows()),
                format!("{rows:?}")
            );
        }
        let values = |window: &ViewWindow, column: usize| {
            window.batches()[0]
                .column(column)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .unwrap()
                .values()
                .clone()
        };
        // The first two windows share one values array per text column;
        // the third, with a new series, holds the grown one.
        for column in [2, 3] {
            assert!(Arc::ptr_eq(
                &values(stored.get(0).unwrap(), column),
                &values(stored.get(1).unwrap(), column)
            ));
        }
        assert_eq!(values(stored.get(2).unwrap(), 2).len(), 101);
        // A window adds its rows' columns and keys, not a copy of the
        // identities.
        let identities: usize = (0..101).map(|s| identity(s).len()).sum();
        let one_window = views.bytes();
        views
            .append(
                &view,
                (30, 40),
                vec![Batch::try_new(schema.clone(), window(40, 101)).unwrap()],
            )
            .unwrap();
        let added = views.bytes() - one_window;
        assert!(
            added < identities / 2,
            "a window added {added} bytes; identities are {identities}"
        );
    }

    /// A window split by series keeps one batch per part; each part's text
    /// columns share that part's texts across windows, holding only the
    /// part's own series, so a run charged per batch read is not charged a
    /// whole view's texts once per part.
    #[test]
    fn split_window_parts_keep_their_own_shared_texts() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let schema = schema();
        let part = |end: i64, series: std::ops::Range<usize>| {
            let rows = series
                .map(|s| {
                    vec![
                        Value::Timestamp(end),
                        Value::Float64(s as f64),
                        Value::Utf8(format!("series-{s}").into()),
                        Value::Utf8(format!("job-{}", s % 3).into()),
                    ]
                })
                .collect();
            Batch::try_new(schema.clone(), rows).unwrap()
        };
        let mut views = ViewStore::default();
        for end in [10, 20] {
            views
                .append(
                    &view,
                    (end - 10, end),
                    vec![part(end, 0..50), part(end, 50..100)],
                )
                .unwrap();
        }
        let identities = |window: &ViewWindow, part: usize| {
            window.batches()[part]
                .column(2)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .unwrap()
                .values()
                .clone()
        };
        let stored = &views.by_view[&1];
        for part in [0, 1] {
            let (first, second) = (stored.get(0).unwrap(), stored.get(1).unwrap());
            assert_eq!(identities(first, part).len(), 50);
            assert!(Arc::ptr_eq(
                &identities(first, part),
                &identities(second, part)
            ));
        }
    }
}
