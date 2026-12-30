//! Materialized views on disk (docs/design/tiered-view-storage.md): per
//! refresh group and retention of its views, a directory
//! `group-<index>/retention-<ms>/` of time segments (`<first window end
//! ms>.seg`, see [`crate::segment`]), so each view's windows are deleted at
//! its own retention, not its group's longest; one record per
//! refreshed window holding its `(start, end]` and one columnar fragment
//! per view appended. The files are both the views' recovery and their cold
//! tier: a window evicted from memory is read back from its fragment.
//! Segments are synced every sync interval, roll every `segment_ms` of
//! windows, and are deleted once every window in them is past their views'
//! retention.
//! Once a newer sealed segment exists, a segment's pages are advised cold
//! ([`crate::segment::Segment::mark_cold`]): queries read a view's newest
//! windows on every evaluation, an older window only once more, and
//! without memory pressure the kernel would keep every page read while
//! the segment was young on its active list.
//! At startup the segments are indexed from their record heads, without
//! decoding any fragment.
//!
//! A segment starts with a header naming the plan (a hash of the plan
//! file), the group and the format version; a segment of another plan,
//! group or version, and a version 1 file (`group-<index>.log`), is renamed
//! `*.stale` and never read. A torn record at a segment's end (a crash
//! while writing), or the first record that does not decode and
//! everything after it, is cut off at startup, before the segment is
//! mapped: a later record's text keys would index the segment's texts
//! shifted.
//!
//! A state is stored by its existing form: an exact state by its serde
//! form, and a sketch state by `asap_sketchlib`'s ASAPv1 bytes with the
//! kernel it rebuilds, through each kernel's `sketch()` and
//! `restore_from_disk`. A Hydra-Count-Min grid, shared by every group of a
//! build, is stored once per record. A UnivMon whose heaps mix key types
//! has no ASAPv1 encoding, so a view holding one is not persisted (counted
//! in `asap_view_windows_not_persisted_total`) and stays in memory.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use asap_executor::planner::plan::materialized_view::{MaterializedView, STATE_FORMAT_VERSION};
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_executor::summary_kernels::exact::ExactAccumulator;
use asap_executor::summary_kernels::univmon::UnivMonAccumulator;
use asap_executor::summary_kernels::weighted_frequency::{FrequencySketch, WeightedFrequency};
use asap_executor::summary_kernels::{
    CountMinSketchAccumulator, DDSketchAccumulator, DatasketchesKLLAccumulator, HllRegisters,
    HllSketchAccumulator, HydraCms, HydraCmsGroup, HydraKllSketchAccumulator, IncreaseAccumulator,
    KmvAccumulator,
};
use asap_executor::values::{SchemaRef, Value};
use asap_executor::AggregateCore;
use asap_executor::Batch;
use asap_sketchlib::sketches::hll::HyperLogLogImpl;
use asap_sketchlib::{
    Classic, CountMinF64, CountMinSketch, CountMinSketchWithHeap, CountSketch, CountSketchWithHeap,
    DdSketch, Hydra, Kll, Kmv, UnivMon,
};
use serde::{Deserialize, Serialize};

pub(crate) use crate::segment::FORMAT_VERSION;
use crate::segment::{encode_fragment, RecordHead, Segment, SegmentHeader, SegmentTexts};
pub(crate) use crate::segment::{ViewRead, WindowLocation};

/// The kernels whose sketch state is stored as ASAPv1 bytes, with what
/// rebuilding one needs beyond the bytes.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SketchKernel {
    DDSketch,
    Kll,
    CountMin,
    Kmv,
    HydraKll,
    /// HyperLogLog at a precision.
    Hll(u8),
    WeightedFrequency(FrequencyKind),
    UnivMon {
        max_key_bytes: usize,
        inserted_key_bytes: usize,
    },
}

/// Which sketch a weighted-frequency state keeps.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FrequencyKind {
    Cms,
    CountSketch,
    CmsHeap,
    CountSketchHeap,
}

/// One stored state of a view row.
#[derive(Serialize, Deserialize)]
pub(crate) enum StoredValue {
    Exact(ExactAccumulator),
    Increase(IncreaseAccumulator),
    Sketch {
        kernel: SketchKernel,
        #[serde(with = "serde_bytes")]
        asapv1: Vec<u8>,
    },
    /// A Hydra-Count-Min group: its group name, and its grid by index in
    /// the record's grids (one grid serves every group of a build).
    HydraCmsGroup {
        grid: u32,
        group: String,
    },
}

// Reached from outside only through `test_support`.
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
/// What persisting one window wrote.
#[derive(Debug, Default, Clone)]
pub struct Written {
    /// Bytes added to the files.
    pub bytes: u64,
    pub sync_ns: u64,
    /// Views whose window could not be encoded.
    pub not_persisted: u64,
    /// Where each persisted view's fragment of the window is, for reading
    /// it back cold.
    pub locations: Vec<(PhysicalASAPNodeId, WindowLocation)>,
    /// Segments marked cold by this append (`RetentionFiles::cool`).
    pub segments_marked_cold: u64,
}

/// The windows indexed at startup, by view: each window's range and
/// location, oldest first.
pub(crate) type ViewIndex = BTreeMap<PhysicalASAPNodeId, Vec<((i64, i64), WindowLocation)>>;

/// The segment being appended to, with its texts by text.
struct ActiveSegment {
    segment: Arc<Segment>,
    texts: HashMap<Arc<str>, u32>,
    /// The labels of each series identity its records held, looked up once
    /// per segment ([`SegmentTexts::identity_labels`]).
    labels_by_identity: crate::segment::LabelsByIdentity,
    /// The start of its first window: it rolls once a window starts
    /// `segment_ms` or more after it.
    first_start_ms: i64,
}

/// The segments of one refresh group's views of one retention.
#[derive(Default)]
struct RetentionFiles {
    active: Option<ActiveSegment>,
    /// Sealed segments, oldest first.
    sealed: Vec<Arc<Segment>>,
}

impl RetentionFiles {
    /// Seals the active segment.
    fn seal_active(&mut self) -> std::io::Result<()> {
        if let Some(active) = self.active.take() {
            active.segment.seal()?;
            self.sealed.push(active.segment);
        }
        Ok(())
    }

    /// Marks cold every sealed segment but the newest: queries read a
    /// view's newest windows on every evaluation (the active segment and
    /// the newest sealed one), while an older window is read only once
    /// more, when it leaves a range's far edge. Returns how many it marked.
    fn cool(&self) -> u64 {
        let behind_newest = self.sealed.len().saturating_sub(1);
        self.sealed[..behind_newest]
            .iter()
            .filter(|segment| segment.mark_cold())
            .count() as u64
    }
}

// Reached from outside only through `test_support`.
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
/// The view files of some refresh groups in one directory, for one plan.
pub struct ViewFiles {
    dir: PathBuf,
    plan_hash: u64,
    segment_ms: i64,
    /// Each view's retention: a refresh group's views of one retention
    /// share segments, so each view's windows are deleted at its own
    /// retention. A view not listed is kept until its group's files go.
    view_retention_ms: BTreeMap<PhysicalASAPNodeId, i64>,
    /// The segments by refresh group and retention.
    files: BTreeMap<(usize, i64), RetentionFiles>,
    /// Files are synced at most this often; a window's record is durable
    /// within this long after it is written.
    sync_interval: Duration,
    last_sync: Instant,
    /// The (group, retention) files written since the last sync.
    unsynced: BTreeSet<(usize, i64)>,
    /// The windows [`Self::index`] found marked incomplete, by view and end,
    /// until [`Self::take_incomplete`].
    incomplete_indexed: BTreeSet<(PhysicalASAPNodeId, i64)>,
    /// The files [`Self::index`] set aside (`*.stale`), never read.
    set_aside: u64,
}

/// A stable 64-bit FNV-1a hash of `bytes`.
pub fn plan_hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The default `segment_ms`: 15 minutes.
pub const DEFAULT_SEGMENT_MS: i64 = 900_000;

/// Renames `path` to `<path>.stale`, so it is never read again.
fn set_aside(path: &Path, why: &str) -> std::io::Result<()> {
    let mut stale = path.as_os_str().to_owned();
    stale.push(".stale");
    tracing::warn!(path = %path.display(), why, "view file set aside, not loaded");
    std::fs::rename(path, stale)
}

/// The empty file in a view directory that says a data plane has run on it,
/// kept after its view files are set aside or deleted.
const STARTED_FILE_NAME: &str = "started";

/// Notes that a data plane runs on the view directory `dir` (created if
/// missing), and returns whether the directory ever held view data (the
/// started file, or any other entry): then this start is a restart. Raw
/// samples are not persisted, so after a restart the samples of a window
/// still open at the stop are gone, also when no window was written yet;
/// only a directory that never held view data starts fresh, whatever
/// plan or stream start it is started with.
pub(crate) fn note_started(dir: &Path) -> std::io::Result<bool> {
    let missing: Vec<PathBuf> = dir
        .ancestors()
        .take_while(|ancestor| !ancestor.as_os_str().is_empty() && !ancestor.exists())
        .map(Path::to_path_buf)
        .collect();
    std::fs::create_dir_all(dir)?;
    // Each directory created is durable once its parent is synced.
    for created in &missing {
        // A relative path's top directory has the empty parent: the
        // current directory.
        match created.parent() {
            Some(parent) if parent.as_os_str().is_empty() => sync_dir(Path::new("."))?,
            Some(parent) => sync_dir(parent)?,
            None => {}
        }
    }
    let path = dir.join(STARTED_FILE_NAME);
    if path.exists() {
        return Ok(true);
    }
    let held_data = std::fs::read_dir(dir)?.next().is_some();
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?
        .sync_all()?;
    sync_dir(dir)?;
    Ok(held_data)
}

/// Syncs directory `dir`, so the entries created or renamed in it are
/// durable.
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

// Reached from outside only through `test_support`.
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
impl ViewFiles {
    /// The group files in `dir` (created if missing) of the plan whose
    /// file hashes to `plan_hash`.
    pub fn open(dir: &Path, plan_hash: u64, sync_interval: Duration) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            plan_hash,
            segment_ms: DEFAULT_SEGMENT_MS,
            view_retention_ms: BTreeMap::new(),
            files: BTreeMap::new(),
            sync_interval,
            last_sync: Instant::now(),
            unsynced: BTreeSet::new(),
            incomplete_indexed: BTreeSet::new(),
            set_aside: 0,
        })
    }

    /// Rolls each group to a new segment once a window starts `segment_ms`
    /// or more after its active segment's first window.
    pub fn with_segment_ms(mut self, segment_ms: i64) -> Self {
        self.segment_ms = segment_ms.max(1);
        self
    }

    /// Writes and deletes each view's windows by its retention (in ms,
    /// past the newest window).
    #[cfg(test)]
    fn with_view_retention_ms(
        mut self,
        view_retention_ms: BTreeMap<PhysicalASAPNodeId, i64>,
    ) -> Self {
        self.view_retention_ms = view_retention_ms;
        self
    }

    /// The retention `view`'s windows are written and deleted by.
    fn retention_of(&self, view: PhysicalASAPNodeId) -> i64 {
        self.view_retention_ms
            .get(&view)
            .copied()
            .unwrap_or(i64::MAX)
    }

    /// Splits the files into `shards` sets, refresh group `g` going to set
    /// `g % shards`: one writer per group, so records stay in window order.
    pub fn split(self, shards: usize) -> Vec<ViewFiles> {
        let shards = shards.max(1);
        let mut out: Vec<ViewFiles> = (0..shards)
            .map(|_| ViewFiles {
                dir: self.dir.clone(),
                plan_hash: self.plan_hash,
                segment_ms: self.segment_ms,
                view_retention_ms: self.view_retention_ms.clone(),
                files: BTreeMap::new(),
                sync_interval: self.sync_interval,
                last_sync: Instant::now(),
                unsynced: BTreeSet::new(),
                incomplete_indexed: BTreeSet::new(),
                set_aside: 0,
            })
            .collect();
        for ((group, retention_ms), files) in self.files {
            out[group % shards]
                .files
                .insert((group, retention_ms), files);
        }
        out
    }

    /// How often the files are synced.
    pub fn sync_interval(&self) -> Duration {
        self.sync_interval
    }

    /// Bytes of the segments held, over every group.
    pub fn bytes(&self) -> u64 {
        self.files
            .values()
            .flat_map(|g| g.sealed.iter().chain(g.active.iter().map(|a| &a.segment)))
            .map(|segment| segment.len())
            .sum()
    }

    /// Syncs every file written since the last sync when the sync interval
    /// has passed; returns the nanoseconds spent syncing.
    pub(crate) fn sync_if_due(&mut self) -> std::io::Result<u64> {
        if self.last_sync.elapsed() < self.sync_interval {
            return Ok(0);
        }
        self.sync()
    }

    /// Syncs every file written since the last sync; returns the
    /// nanoseconds spent.
    pub fn sync(&mut self) -> std::io::Result<u64> {
        let started = Instant::now();
        for key in std::mem::take(&mut self.unsynced) {
            if let Some(active) = self.files.get(&key).and_then(|g| g.active.as_ref()) {
                active.segment.sync()?;
            }
        }
        self.last_sync = Instant::now();
        Ok(started.elapsed().as_nanos() as u64)
    }

    fn group_dir(&self, group: usize) -> PathBuf {
        self.dir.join(format!("group-{group}"))
    }

    /// The directory of `group`'s segments holding views of `retention_ms`.
    fn retention_dir(&self, group: usize, retention_ms: i64) -> PathBuf {
        self.group_dir(group)
            .join(format!("retention-{retention_ms}"))
    }

    /// Seals `group`'s active segments now; its next window starts new
    /// ones. For tests and the micro benchmarks.
    #[cfg(any(test, feature = "test-support"))]
    pub fn seal(&mut self, group: usize) -> std::io::Result<()> {
        for (&key, files) in self.files.range_mut((group, i64::MIN)..=(group, i64::MAX)) {
            files.seal_active()?;
            files.cool();
            self.unsynced.remove(&key);
        }
        Ok(())
    }

    /// Deletes `group`'s sealed segments whose every record is past its
    /// views' retention of `newest_end_ms` (ends at or before
    /// `newest_end_ms - retention`); returns how many. A reader still
    /// holding one keeps reading it (the file stays open until it is done).
    pub(crate) fn delete_expired(
        &mut self,
        group: usize,
        newest_end_ms: i64,
    ) -> std::io::Result<usize> {
        let mut deleted = 0;
        for (&(_, retention_ms), files) in
            self.files.range_mut((group, i64::MIN)..=(group, i64::MAX))
        {
            let oldest_kept_end_ms = newest_end_ms.saturating_sub(retention_ms);
            let mut kept = Vec::with_capacity(files.sealed.len());
            let mut failed = None;
            for segment in files.sealed.drain(..) {
                if failed.is_some() || segment.max_end_ms() > oldest_kept_end_ms {
                    kept.push(segment);
                    continue;
                }
                match std::fs::remove_file(segment.path()) {
                    Ok(()) => deleted += 1,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => deleted += 1,
                    Err(error) => {
                        kept.push(segment);
                        failed = Some(error);
                    }
                }
            }
            files.sealed = kept;
            if let Some(error) = failed {
                return Err(error);
            }
        }
        Ok(deleted)
    }

    /// Appends the rows each of `views` got for `(start, end]` as one record
    /// per retention of `group`'s views, each to the active segment of that
    /// retention (rolling to a new one when due), synced with the other
    /// files once the sync interval has passed. A view holding a state with
    /// no byte encoding is left out of the record and counted. `revision`
    /// is the window's: a window revised by late samples is appended again
    /// with a higher one, and [`Self::index`] reads the highest.
    pub fn append(
        &mut self,
        group: usize,
        range_ms: (i64, i64),
        views: &[(PhysicalASAPNodeId, &[Batch])],
        revision: u64,
    ) -> std::io::Result<Written> {
        let mut by_retention: BTreeMap<i64, Vec<(PhysicalASAPNodeId, &[Batch])>> = BTreeMap::new();
        for &(view, batches) in views {
            by_retention
                .entry(self.retention_of(view))
                .or_default()
                .push((view, batches));
        }
        let mut written = Written::default();
        for (retention_ms, views) in by_retention {
            let part = self.append_record(group, retention_ms, range_ms, &views, revision, &[])?;
            written.bytes += part.bytes;
            written.not_persisted += part.not_persisted;
            written.locations.extend(part.locations);
            written.segments_marked_cold += part.segments_marked_cold;
        }
        written.sync_ns = self.sync_if_due()?;
        Ok(written)
    }

    /// Marks `views`' (of `group`) window `range_ms` incomplete in the
    /// files: one record per retention of the views, holding the marks
    /// alone, to the active segment of that retention. [`Self::index`]
    /// finds the marks after a restart, whatever revision of the window is
    /// read; they are deleted with their segment. Returns the bytes added.
    pub fn mark_incomplete(
        &mut self,
        group: usize,
        range_ms: (i64, i64),
        views: &[PhysicalASAPNodeId],
    ) -> std::io::Result<u64> {
        let mut by_retention: BTreeMap<i64, Vec<PhysicalASAPNodeId>> = BTreeMap::new();
        for &view in views {
            by_retention
                .entry(self.retention_of(view))
                .or_default()
                .push(view);
        }
        let mut bytes = 0;
        for (retention_ms, views) in by_retention {
            bytes += self
                .append_record(group, retention_ms, range_ms, &[], 0, &views)?
                .bytes;
        }
        self.sync_if_due()?;
        Ok(bytes)
    }

    /// The windows found marked incomplete by [`Self::index`] (within their
    /// view's retention of its newest window), by view and end; taken once.
    pub fn take_incomplete(&mut self) -> BTreeSet<(PhysicalASAPNodeId, i64)> {
        std::mem::take(&mut self.incomplete_indexed)
    }

    /// How many files [`Self::index`] set aside: of another plan, group,
    /// file format or state format, their windows not loaded.
    pub fn set_aside(&self) -> u64 {
        self.set_aside
    }

    /// Appends one record of `group`'s views of `retention_ms`: the rows of
    /// `views`, and the marks of `incomplete` (no record when both are
    /// empty).
    fn append_record(
        &mut self,
        group: usize,
        retention_ms: i64,
        (start_ms, end_ms): (i64, i64),
        views: &[(PhysicalASAPNodeId, &[Batch])],
        revision: u64,
        incomplete: &[PhysicalASAPNodeId],
    ) -> std::io::Result<Written> {
        let mut written = Written::default();
        let segment_ms = self.segment_ms;
        let header = SegmentHeader::new(self.plan_hash, group);
        let dir = self.retention_dir(group, retention_ms);
        let files = self.files.entry((group, retention_ms)).or_default();
        if files
            .active
            .as_ref()
            .is_some_and(|active| start_ms >= active.first_start_ms.saturating_add(segment_ms))
        {
            files.seal_active()?;
            written.segments_marked_cold = files.cool();
        }
        let no_texts = HashMap::new();
        // The segment is created only once a fragment is encoded; until then
        // the identities' labels go to a map that becomes the new segment's.
        let mut no_labels = crate::segment::LabelsByIdentity::new();
        let mut texts = match files.active.as_mut() {
            Some(ActiveSegment {
                segment,
                texts,
                labels_by_identity,
                ..
            }) => SegmentTexts {
                known: texts,
                labels_by_identity,
                base: segment.text_count() as u32,
                new: Vec::new(),
                new_index: HashMap::new(),
            },
            None => SegmentTexts {
                known: &no_texts,
                labels_by_identity: &mut no_labels,
                base: 0,
                new: Vec::new(),
                new_index: HashMap::new(),
            },
        };
        let mut grids = Grids::default();
        let mut fragments: Vec<(PhysicalASAPNodeId, Vec<u8>)> = Vec::new();
        for (view, batches) in views {
            let (mark, grids_mark) = (texts.new.len(), grids.bytes.len());
            let encoded = batches.first().and_then(|first| {
                let (rows, sources) = window_rows(batches)?;
                encode_fragment(first.schema(), &rows, &sources, &mut texts, &mut grids)
            });
            match encoded {
                Some(fragment) => fragments.push((*view, fragment)),
                None if batches.is_empty() => {}
                None => {
                    texts.forget_after(mark);
                    grids.forget_after(grids_mark);
                    written.not_persisted += 1;
                }
            }
        }
        if fragments.is_empty() && incomplete.is_empty() {
            return Ok(written);
        }
        let new_texts = texts.new;
        if files.active.is_none() {
            files.active = Some(ActiveSegment {
                segment: Segment::create_new(&dir, end_ms, &header)?,
                texts: HashMap::new(),
                labels_by_identity: no_labels,
                first_start_ms: start_ms,
            });
            written.bytes += files.active.as_ref().expect("set").segment.len();
        }
        let active = files.active.as_mut().expect("set");
        let texts_part =
            rmp_serde::to_vec(&new_texts.iter().map(|t| t.as_ref()).collect::<Vec<&str>>())
                .map_err(std::io::Error::other)?;
        let grids_part = if grids.bytes.is_empty() {
            Vec::new()
        } else {
            rmp_serde::to_vec(
                &grids
                    .bytes
                    .iter()
                    .map(|b| serde_bytes::ByteBuf::from(b.clone()))
                    .collect::<Vec<_>>(),
            )
            .map_err(std::io::Error::other)?
        };
        let mut parts: Vec<&[u8]> = vec![&texts_part, &grids_part];
        parts.extend(fragments.iter().map(|(_, fragment)| fragment.as_slice()));
        let base = active.segment.text_count() as u32;
        let (head, frame_bytes) =
            active
                .segment
                .append_record(&parts, new_texts.clone(), end_ms, |placed| RecordHead {
                    start_ms,
                    end_ms,
                    texts: placed[0],
                    grids: placed[1],
                    views: fragments
                        .iter()
                        .zip(&placed[2..])
                        .map(|((view, _), (offset, len))| (*view, *offset, *len))
                        .collect(),
                    revision,
                    incomplete: incomplete.to_vec(),
                })?;
        for (i, text) in new_texts.into_iter().enumerate() {
            active.texts.insert(text, base + i as u32);
        }
        written.locations = head
            .views
            .iter()
            .map(|&(view, offset, len)| {
                (
                    view,
                    WindowLocation::new(
                        active.segment.clone(),
                        (offset, len),
                        head.grids,
                        head.revision,
                    ),
                )
            })
            .collect();
        self.unsynced.insert((group, retention_ms));
        written.bytes += frame_bytes;
        Ok(written)
    }

    /// The windows of `groups` (each refresh group's views with their
    /// output schemas) within each view's retention of its newest window,
    /// with their locations, oldest first, read from record heads only:
    /// no fragment is decoded; of a window written more than once (revised
    /// by late samples), the record of the highest revision. Every segment
    /// found is sealed; appends start
    /// a new one. Records each view's retention, by which its windows are
    /// written and deleted from now on. A version 1 file, and a
    /// segment of another plan, group or version, is renamed `*.stale`; a
    /// torn record at a segment's end is cut off. The windows found marked
    /// incomplete are kept for [`Self::take_incomplete`].
    pub fn index(
        &mut self,
        groups: &[Vec<(MaterializedView, SchemaRef)>],
    ) -> std::io::Result<ViewIndex> {
        for (view, _) in groups.iter().flatten() {
            self.view_retention_ms
                .insert(view.node_id, crate::store::kept_ms(view));
        }
        let mut index = ViewIndex::new();
        for (group, group_views) in groups.iter().enumerate() {
            let v1 = self.dir.join(format!("group-{group}.log"));
            if v1.exists() {
                set_aside(&v1, "a version 1 view file")?;
                self.set_aside += 1;
            }
            let segments = |dir: &Path| -> Vec<(i64, PathBuf)> {
                std::fs::read_dir(dir)
                    .into_iter()
                    .flatten()
                    .filter_map(|entry| entry.ok().map(|e| e.path()))
                    .filter(|path| path.extension().is_some_and(|x| x == "seg"))
                    .filter_map(|path| {
                        // `<end>.seg`, or `<end>_<n>.seg` beside an existing one.
                        let stem = path.file_stem()?.to_str()?;
                        let end = stem.split('_').next()?.parse::<i64>().ok()?;
                        Some((end, path))
                    })
                    .collect()
            };
            let dir = self.group_dir(group);
            // (retention, first window end, path), oldest first.
            let mut paths: Vec<(i64, i64, PathBuf)> = Vec::new();
            for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                let retention_ms = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| name.strip_prefix("retention-")?.parse::<i64>().ok());
                if let Some(retention_ms) = retention_ms {
                    paths.extend(
                        segments(&entry.path())
                            .into_iter()
                            .map(|(end, path)| (retention_ms, end, path)),
                    );
                }
            }
            paths.sort();
            let expected = SegmentHeader::new(self.plan_hash, group);
            let mut by_view = ViewIndex::new();
            let mut marks: BTreeMap<PhysicalASAPNodeId, Vec<i64>> = BTreeMap::new();
            for (retention_ms, _, path) in paths {
                let Some((segment, heads)) = Segment::open(&path, &expected)? else {
                    set_aside(
                        &path,
                        &format!(
                            "a segment of another plan, group, file format or state format \
                             (this data plane reads file format {FORMAT_VERSION}, state format \
                             {STATE_FORMAT_VERSION})"
                        ),
                    )?;
                    self.set_aside += 1;
                    continue;
                };
                for head in heads {
                    for &view in &head.incomplete {
                        marks.entry(view).or_default().push(head.end_ms);
                    }
                    for &(view, offset, len) in &head.views {
                        by_view.entry(view).or_default().push((
                            (head.start_ms, head.end_ms),
                            WindowLocation::new(
                                segment.clone(),
                                (offset, len),
                                head.grids,
                                head.revision,
                            ),
                        ));
                    }
                }
                self.files
                    .entry((group, retention_ms))
                    .or_default()
                    .sealed
                    .push(segment);
            }
            for (_, files) in self.files.range((group, i64::MIN)..=(group, i64::MAX)) {
                files.cool();
            }
            for (view, _) in group_views {
                let marked = marks.remove(&view.node_id).unwrap_or_default();
                let Some(mut windows) = by_view.remove(&view.node_id) else {
                    // No window stored: every mark stands.
                    self.incomplete_indexed
                        .extend(marked.into_iter().map(|end| (view.node_id, end)));
                    continue;
                };
                // A window revised by late samples has a record per
                // revision: the highest is its rows.
                windows.sort_by_key(|(range, location)| (*range, location.revision()));
                windows.dedup_by(|later, earlier| {
                    let same = later.0 == earlier.0;
                    if same {
                        std::mem::swap(later, earlier);
                    }
                    same
                });
                let Some(newest_end) = windows.last().map(|(range, _)| range.1) else {
                    continue;
                };
                let oldest_kept_end = crate::store::oldest_kept_end(view, newest_end);
                windows.retain(|((_, end), _)| *end > oldest_kept_end || *end == newest_end);
                self.incomplete_indexed.extend(
                    marked
                        .into_iter()
                        .filter(|&end| end > oldest_kept_end)
                        .map(|end| (view.node_id, end)),
                );
                index.insert(view.node_id, windows);
            }
        }
        Ok(index)
    }
}

/// The rows of a window's `batches`. A window split by series is kept as
/// one batch per part; its rows are written in the order one run over
/// every series emits them (by their plain columns' values), so a window's
/// fragment is the same whichever way its run was split. With each row,
/// the batch and row it came from ([`crate::segment::RowSource`]). `None`
/// when a plain value has no order.
fn window_rows(batches: &[Batch]) -> Option<(Vec<Vec<Value>>, Vec<crate::segment::RowSource<'_>>)> {
    let mut rows: Vec<(Vec<Value>, crate::segment::RowSource<'_>)> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .to_rows()
                .into_iter()
                .enumerate()
                .map(move |(row, values)| (values, (batch, row)))
        })
        .collect();
    if batches.len() > 1 {
        let plain: Vec<usize> = batches[0]
            .schema()
            .fields
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                matches!(
                    field.dtype,
                    asap_executor::planner::ir::schema::FieldDataType::Plain(_)
                )
            })
            .map(|(column, _)| column)
            .collect();
        let mut keyed = rows
            .into_iter()
            .map(|row| {
                let key = plain
                    .iter()
                    .map(|&column| row.0[column].key())
                    .collect::<Result<Vec<_>, _>>()
                    .ok()?;
                Some((key, row))
            })
            .collect::<Option<Vec<_>>>()?;
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        rows = keyed.into_iter().map(|(_, row)| row).collect();
    }
    Some(rows.into_iter().unzip())
}

/// The state `value` stores, with the record's rebuilt `grids`.
pub(crate) fn decode_stored_state(
    value: StoredValue,
    grids: &[Option<Arc<HydraCms>>],
) -> Option<Arc<dyn AggregateCore>> {
    Some(match value {
        StoredValue::Exact(state) => Arc::new(state),
        StoredValue::Increase(state) => Arc::new(state),
        StoredValue::Sketch { kernel, asapv1 } => decode_sketch(kernel, &asapv1)?,
        StoredValue::HydraCmsGroup { grid, group } => Arc::new(HydraCmsGroup {
            grid: grids.get(grid as usize)?.clone()?,
            group,
        }),
    })
}

/// Each HyperLogLog precision's sketch type, from the executor's
/// `HllRegisters`.
macro_rules! hll_precisions {
    ($($variant:ident($storage:ident, $precision:literal)),* $(,)?) => {
        /// The precision and ASAPv1 bytes of an HLL state.
        fn encode_hll(registers: &HllRegisters) -> Option<(u8, Vec<u8>)> {
            match registers {
                $(HllRegisters::$variant(hll) => Some(($precision, hll.to_asapv1().ok()?)),)*
            }
        }

        /// The HLL state of `precision` the bytes encode.
        fn decode_hll(precision: u8, asapv1: &[u8]) -> Option<HllRegisters> {
            use asap_executor::summary_kernels::hll_sketch::hll_registers::*;
            match precision {
                $($precision => Some(HllRegisters::$variant(
                    HyperLogLogImpl::<Classic, $storage>::from_asapv1(asapv1).ok()?,
                )),)*
                _ => None,
            }
        }
    };
}

hll_precisions!(
    P4(HllRegistersP4, 4),
    P5(HllRegistersP5, 5),
    P6(HllRegistersP6, 6),
    P7(HllRegistersP7, 7),
    P8(HllRegistersP8, 8),
    P9(HllRegistersP9, 9),
    P10(HllRegistersP10, 10),
    P11(HllRegistersP11, 11),
    P12(HllRegistersP12, 12),
    P13(HllRegistersP13, 13),
    P14(HllRegistersP14, 14),
    P15(HllRegistersP15, 15),
    P16(HllRegistersP16, 16),
    P17(HllRegistersP17, 17),
    P18(HllRegistersP18, 18),
);

/// The Hydra-Count-Min grids of one record, each stored once.
#[derive(Default)]
pub(crate) struct Grids {
    pub(crate) bytes: Vec<Vec<u8>>,
    /// Each grid's index, by its address.
    index: std::collections::HashMap<usize, u32>,
}

impl Grids {
    /// `grid`'s index, its bytes stored on first sight; `None` when it does
    /// not encode.
    fn index(&mut self, grid: &Arc<HydraCms>) -> Option<u32> {
        let address = Arc::as_ptr(grid) as usize;
        if let Some(&index) = self.index.get(&address) {
            return Some(index);
        }
        let bytes = grid.sketch().to_asapv1().ok()?;
        let index = self.bytes.len() as u32;
        self.bytes.push(bytes);
        self.index.insert(address, index);
        Some(index)
    }

    /// Drops the grids after the first `mark` (a view left out).
    pub(crate) fn forget_after(&mut self, mark: usize) {
        self.bytes.truncate(mark);
        self.index.retain(|_, index| (*index as usize) < mark);
    }
}

/// `state` as stored bytes, when its kernel can be rebuilt from them; a
/// Hydra-Count-Min group's grid goes to `grids`.
pub(crate) fn encode_state(state: &dyn AggregateCore, grids: &mut Grids) -> Option<StoredValue> {
    let any = state.as_any();
    let sketch = |kernel, bytes: Option<Vec<u8>>| {
        Some(StoredValue::Sketch {
            kernel,
            asapv1: bytes?,
        })
    };
    if let Some(exact) = any.downcast_ref::<ExactAccumulator>() {
        Some(StoredValue::Exact(exact.clone()))
    } else if let Some(increase) = any.downcast_ref::<IncreaseAccumulator>() {
        Some(StoredValue::Increase(increase.clone()))
    } else if let Some(dd) = any.downcast_ref::<DDSketchAccumulator>() {
        sketch(SketchKernel::DDSketch, dd.sketch().to_asapv1().ok())
    } else if let Some(kll) = any.downcast_ref::<DatasketchesKLLAccumulator>() {
        sketch(SketchKernel::Kll, kll.sketch().to_asapv1().ok())
    } else if let Some(cms) = any.downcast_ref::<CountMinSketchAccumulator>() {
        sketch(SketchKernel::CountMin, cms.sketch().to_asapv1().ok())
    } else if let Some(kmv) = any.downcast_ref::<KmvAccumulator>() {
        sketch(SketchKernel::Kmv, kmv.sketch().to_asapv1().ok())
    } else if let Some(hydra) = any.downcast_ref::<HydraKllSketchAccumulator>() {
        sketch(SketchKernel::HydraKll, hydra.sketch().to_asapv1().ok())
    } else if let Some(hll) = any.downcast_ref::<HllSketchAccumulator>() {
        let (precision, bytes) = encode_hll(hll.sketch())?;
        sketch(SketchKernel::Hll(precision), Some(bytes))
    } else if let Some(frequency) = any.downcast_ref::<WeightedFrequency>() {
        let (kind, bytes) = match frequency.sketch() {
            FrequencySketch::Cms(s) => (FrequencyKind::Cms, s.to_asapv1().ok()?),
            FrequencySketch::CountSketch(s) => (FrequencyKind::CountSketch, s.to_asapv1().ok()?),
            FrequencySketch::CmsHeap(s) => (FrequencyKind::CmsHeap, s.to_asapv1().ok()?),
            FrequencySketch::CountSketchHeap(s) => {
                (FrequencyKind::CountSketchHeap, s.to_asapv1().ok()?)
            }
        };
        sketch(SketchKernel::WeightedFrequency(kind), Some(bytes))
    } else if let Some(univmon) = any.downcast_ref::<UnivMonAccumulator>() {
        // A UnivMon whose heaps mix key types has no ASAPv1 encoding.
        sketch(
            SketchKernel::UnivMon {
                max_key_bytes: univmon.max_key_bytes(),
                inserted_key_bytes: univmon.inserted_key_bytes(),
            },
            univmon.sketch().to_asapv1().ok(),
        )
    } else if let Some(group) = any.downcast_ref::<HydraCmsGroup>() {
        Some(StoredValue::HydraCmsGroup {
            grid: grids.index(&group.grid)?,
            group: group.group.clone(),
        })
    } else {
        None
    }
}

/// Rebuilds sketch states of one kernel from ASAPv1 bytes, as the view
/// files rebuild a stored state: for states built elsewhere (a collector's)
/// into the kernel the executor builds for their view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Asapv1Decoder(SketchKernel);

impl Asapv1Decoder {
    /// The decoder of `template`'s kernel (an empty state the executor
    /// built); `None` for a state not stored as ASAPv1 bytes (an exact
    /// state, a Hydra-Count-Min group).
    pub fn of_state(template: &dyn AggregateCore) -> Option<Self> {
        match encode_state(template, &mut Grids::default())? {
            StoredValue::Sketch { kernel, .. } => Some(Self(kernel)),
            _ => None,
        }
    }

    /// The state `asapv1` encodes; `None` when the bytes are not this
    /// kernel's.
    pub fn decode(&self, asapv1: &[u8]) -> Option<Arc<dyn AggregateCore>> {
        decode_sketch(self.0, asapv1)
    }
}

/// The kernel state `kernel` rebuilds from `asapv1`.
pub(crate) fn decode_sketch(kernel: SketchKernel, asapv1: &[u8]) -> Option<Arc<dyn AggregateCore>> {
    Some(match kernel {
        SketchKernel::DDSketch => Arc::new(
            DDSketchAccumulator::restore_from_disk(DdSketch::from_asapv1(asapv1).ok()?).ok()?,
        ),
        SketchKernel::Kll => Arc::new(
            DatasketchesKLLAccumulator::restore_from_disk(Kll::from_asapv1(asapv1).ok()?).ok()?,
        ),
        SketchKernel::CountMin => Arc::new(
            CountMinSketchAccumulator::restore_from_disk(CountMinF64::from_asapv1(asapv1).ok()?)
                .ok()?,
        ),
        SketchKernel::Kmv => {
            Arc::new(KmvAccumulator::restore_from_disk(Kmv::from_asapv1(asapv1).ok()?).ok()?)
        }
        SketchKernel::HydraKll => Arc::new(
            HydraKllSketchAccumulator::restore_from_disk(Hydra::from_asapv1(asapv1).ok()?).ok()?,
        ),
        SketchKernel::Hll(precision) => {
            Arc::new(HllSketchAccumulator::restore_from_disk(decode_hll(precision, asapv1)?).ok()?)
        }
        SketchKernel::WeightedFrequency(kind) => {
            let sketch = match kind {
                FrequencyKind::Cms => {
                    FrequencySketch::Cms(CountMinSketch::from_asapv1(asapv1).ok()?)
                }
                FrequencyKind::CountSketch => {
                    FrequencySketch::CountSketch(CountSketch::from_asapv1(asapv1).ok()?)
                }
                FrequencyKind::CmsHeap => {
                    FrequencySketch::CmsHeap(CountMinSketchWithHeap::from_asapv1(asapv1).ok()?)
                }
                FrequencyKind::CountSketchHeap => {
                    FrequencySketch::CountSketchHeap(CountSketchWithHeap::from_asapv1(asapv1).ok()?)
                }
            };
            Arc::new(WeightedFrequency::restore_from_disk(sketch).ok()?)
        }
        SketchKernel::UnivMon {
            max_key_bytes,
            inserted_key_bytes,
        } => Arc::new(
            UnivMonAccumulator::restore_from_disk(
                UnivMon::from_asapv1(asapv1).ok()?,
                max_key_bytes,
                inserted_key_bytes,
            )
            .ok()?,
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_executor::planner::summary_type::SketchStatistic;
    use asap_executor::values::Value;
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};

    /// `state` as ASAPv1 bytes with its kernel, if it is one of the sketch
    /// kernels persisted (Hydra-Count-Min groups aside, stored by grid).
    fn encode_sketch(state: &dyn AggregateCore) -> Option<(SketchKernel, Vec<u8>)> {
        match encode_state(state, &mut Grids::default())? {
            StoredValue::Sketch { kernel, asapv1 } => Some((kernel, asapv1)),
            _ => None,
        }
    }

    /// Two states of each persisted sketch kernel, built from different
    /// samples.
    type StatePair = (SketchKernel, Box<dyn AggregateCore>, Box<dyn AggregateCore>);

    fn states() -> Vec<StatePair> {
        let mut out: Vec<StatePair> = Vec::new();
        let empty_dd = DDSketchAccumulator::new(0.01).sketch().clone();
        let (mut a, mut b) = (empty_dd.clone(), empty_dd);
        let (mut c, mut d) = (
            DatasketchesKLLAccumulator::new(200),
            DatasketchesKLLAccumulator::new(200),
        );
        let (mut e, mut f) = (
            CountMinSketchAccumulator::new(3, 64).unwrap(),
            CountMinSketchAccumulator::new(3, 64).unwrap(),
        );
        let (mut g, mut h) = (KmvAccumulator::new(64), KmvAccumulator::new(64));
        let (mut i, mut j) = (
            HydraKllSketchAccumulator::new(2, 8, 50),
            HydraKllSketchAccumulator::new(2, 8, 50),
        );
        let (mut k, mut l) = (
            HllSketchAccumulator::new(12).unwrap(),
            HllSketchAccumulator::new(12).unwrap(),
        );
        use asap_executor::summary_kernels::weighted_frequency::FrequencyAlgorithm;
        let frequency = |algorithm, capacity| {
            (
                WeightedFrequency::new(algorithm, 64, 3, capacity).unwrap(),
                WeightedFrequency::new(algorithm, 64, 3, capacity).unwrap(),
            )
        };
        let mut frequencies = [
            (FrequencyKind::Cms, frequency(FrequencyAlgorithm::Cms, 0)),
            (
                FrequencyKind::CountSketch,
                frequency(FrequencyAlgorithm::CountSketch, 0),
            ),
            (
                FrequencyKind::CmsHeap,
                frequency(FrequencyAlgorithm::Cms, 4),
            ),
            (
                FrequencyKind::CountSketchHeap,
                frequency(FrequencyAlgorithm::CountSketch, 4),
            ),
        ];
        let (mut m, mut o) = (
            UnivMonAccumulator::new(8, 3, 64, 4).unwrap(),
            UnivMonAccumulator::new(8, 3, 64, 4).unwrap(),
        );
        for n in 0..500 {
            let v = (n * 37 % 1000) as f64 + 0.5;
            let (first, key) = (n % 2 == 0, [format!("k{}", n % 5)]);
            let text = [Value::Utf8(key[0].as_str().into())];
            if first {
                a.add(&v);
                c.update(v);
                e.update(&key[0], 1.0 + v);
                g.insert_sample(v);
                i.update(&key, v);
                k.update(&v.to_le_bytes());
                m.insert_sample(v % 50.0).unwrap();
            } else {
                b.add(&v);
                d.update(v);
                f.update(&key[0], 1.0 + v);
                h.insert_sample(v);
                j.update(&key, v);
                l.update(&v.to_le_bytes());
                o.insert_sample(v % 50.0).unwrap();
            }
            for (_, (x, y)) in &mut frequencies {
                if first { x } else { y }.update(&text, 1.0 + v).unwrap();
            }
        }
        let dd = |sketch| Box::new(DDSketchAccumulator::restore_from_disk(sketch).unwrap());
        out.push((SketchKernel::DDSketch, dd(a), dd(b)));
        out.push((SketchKernel::Kll, Box::new(c), Box::new(d)));
        out.push((SketchKernel::CountMin, Box::new(e), Box::new(f)));
        out.push((SketchKernel::Kmv, Box::new(g), Box::new(h)));
        out.push((SketchKernel::HydraKll, Box::new(i), Box::new(j)));
        out.push((SketchKernel::Hll(12), Box::new(k), Box::new(l)));
        for (kind, (x, y)) in frequencies {
            out.push((
                SketchKernel::WeightedFrequency(kind),
                Box::new(x),
                Box::new(y),
            ));
        }
        let univmon = SketchKernel::UnivMon {
            max_key_bytes: m.max_key_bytes(),
            inserted_key_bytes: m.inserted_key_bytes(),
        };
        out.push((univmon, Box::new(m), Box::new(o)));
        out
    }

    /// What can be read from a state of `kernel`, to compare two states.
    fn readout(kernel: SketchKernel, state: &dyn AggregateCore) -> Vec<f64> {
        let any = state.as_any();
        match kernel {
            SketchKernel::DDSketch | SketchKernel::Kll => [0.1, 0.5, 0.99]
                .iter()
                .map(|&q| state.estimate(&SketchStatistic::Quantile { q }).unwrap())
                .collect(),
            SketchKernel::CountMin => {
                let cms = any.downcast_ref::<CountMinSketchAccumulator>().unwrap();
                (0..5).map(|k| cms.query_key(&[format!("k{k}")])).collect()
            }
            SketchKernel::Kmv => vec![state.estimate(&SketchStatistic::Cardinality).unwrap()],
            SketchKernel::HydraKll => {
                let hydra = any.downcast_ref::<HydraKllSketchAccumulator>().unwrap();
                (0..5)
                    .map(|k| hydra.query_key(&[format!("k{k}")], 0.5))
                    .collect()
            }
            SketchKernel::Hll(_) => {
                let hll = any.downcast_ref::<HllSketchAccumulator>().unwrap();
                hll.registers().iter().map(|&r| f64::from(r)).collect()
            }
            SketchKernel::WeightedFrequency(_) => {
                let frequency = any.downcast_ref::<WeightedFrequency>().unwrap();
                let mut out = frequency.counters().to_vec();
                out.extend(frequency.rows(4).iter().flatten().filter_map(|v| match v {
                    Value::Float64(x) => Some(*x),
                    _ => None,
                }));
                out
            }
            SketchKernel::UnivMon { .. } => [
                SketchStatistic::FrequencyL2,
                SketchStatistic::FrequencyEntropy,
            ]
            .iter()
            .map(|statistic| state.estimate(statistic).unwrap())
            .collect(),
        }
    }

    /// Readouts equal. A merged UnivMon is compared on its L2 estimate
    /// only: its merge breaks heap ties in a nondeterministic order
    /// (asap_sketchlib #266), so the heavy hitters, and the entropy read
    /// from them, differ between two merges of the same states.
    fn assert_same_readout(kernel: SketchKernel, a: Vec<f64>, b: Vec<f64>, what: &str) {
        if matches!(kernel, SketchKernel::UnivMon { .. }) && what.ends_with("merge") {
            assert_eq!(a[0], b[0], "{what}: {a:?} vs {b:?}");
        } else {
            assert_eq!(a, b, "{what}");
        }
    }

    /// Each persisted kernel's state survives bytes: re-encoding gives the
    /// same bytes, and estimates and merges read as before.
    #[test]
    fn sketch_states_round_trip_through_bytes() {
        for (kernel, a, b) in states() {
            let (kind, bytes_a) = encode_sketch(a.as_ref()).unwrap();
            assert_eq!(kind, kernel);
            let (_, bytes_b) = encode_sketch(b.as_ref()).unwrap();
            let a2 = decode_sketch(kernel, &bytes_a).unwrap();
            let b2 = decode_sketch(kernel, &bytes_b).unwrap();
            assert_eq!(encode_sketch(a2.as_ref()).unwrap().1, bytes_a, "{kernel:?}");
            assert_same_readout(
                kernel,
                readout(kernel, a.as_ref()),
                readout(kernel, a2.as_ref()),
                &format!("{kernel:?}"),
            );
            let merged = a.merge_with(b.as_ref()).unwrap();
            let merged2 = a2.merge_with(b2.as_ref()).unwrap();
            assert_same_readout(
                kernel,
                readout(kernel, merged.as_ref()),
                readout(kernel, merged2.as_ref()),
                &format!("{kernel:?} merge"),
            );
            if !matches!(kernel, SketchKernel::UnivMon { .. }) {
                assert_eq!(
                    encode_sketch(merged.as_ref()).unwrap().1,
                    encode_sketch(merged2.as_ref()).unwrap().1,
                    "{kernel:?} merge bytes"
                );
            }
        }
    }

    /// A Hydra-Count-Min grid shared by several groups is stored once per
    /// record, and its rebuilt grid answers every group's point counts as
    /// before.
    #[test]
    fn hydra_cms_grids_are_stored_once_and_rebuilt() {
        let mut grid = HydraCms::new(2, 16, 32, 3).unwrap();
        for (group, item) in [("g1", "a"), ("g1", "b"), ("g2", "a"), ("g2", "a")] {
            grid.count(group, item, 1).unwrap();
        }
        let grid = Arc::new(grid);
        let groups: Vec<HydraCmsGroup> = ["g1", "g2"]
            .iter()
            .map(|group| HydraCmsGroup {
                grid: grid.clone(),
                group: group.to_string(),
            })
            .collect();
        let mut grids = Grids::default();
        let stored: Vec<StoredValue> = groups
            .iter()
            .map(|group| encode_state(group, &mut grids).unwrap())
            .collect();
        assert_eq!(grids.bytes.len(), 1);
        let rebuilt = Arc::new(
            HydraCms::restore_from_disk(Hydra::from_asapv1(&grids.bytes[0]).unwrap()).unwrap(),
        );
        for value in stored {
            let StoredValue::HydraCmsGroup { grid: 0, group } = value else {
                panic!("not a Hydra-Count-Min group");
            };
            for item in ["a", "b", "c"] {
                assert_eq!(
                    rebuilt.point(&group, item).unwrap(),
                    grid.point(&group, item).unwrap()
                );
            }
        }
    }

    // ── Tiered view storage: segments and columnar fragments ──────────
    // docs/design/tiered-view-storage.md, tests V2, V3, V9, V12, V13,
    // V18, V19.

    use asap_executor::arrow::array::DictionaryArray;
    use asap_executor::arrow::datatypes::UInt32Type;
    use asap_executor::planner::ir::schema::{
        DataType, Field, FieldDataType, Schema, PROMQL_SERIES_IDENTITY,
    };
    use asap_executor::planner::summary_type::{ExactKind, ExactParams, SketchAlgorithm};

    /// Each row of `batch` as a fragment row's source.
    fn sources_of(batch: &Batch) -> Vec<crate::segment::RowSource<'_>> {
        (0..batch.num_rows()).map(|row| (batch, row)).collect()
    }

    /// Only a directory that never held view data starts fresh: once the
    /// started file is there, or any other entry (a segment, a set-aside
    /// file, a leftover temporary file), every start is a restart. The
    /// directory is created with its missing parents.
    #[test]
    fn only_a_directory_that_never_held_view_data_starts_fresh() {
        let root = segment_dir("started");
        let dir = root.join("nested").join("views");
        assert!(!note_started(&dir).unwrap());
        assert!(dir.join("started").exists());
        assert!(note_started(&dir).unwrap());
        for leftover in ["group-0", "started.tmp"] {
            let used = root.join(leftover.replace('.', "-"));
            std::fs::create_dir_all(&used).unwrap();
            std::fs::write(used.join(leftover), "").unwrap();
            assert!(note_started(&used).unwrap(), "{leftover}");
            assert!(note_started(&used).unwrap(), "{leftover}");
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// A fresh directory for one test's segments.
    fn segment_dir(test: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("asap-segments-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// The view column family a state of `kernel` has, if a view column
    /// can hold it (Hydra-KLL and heapless weighted frequency cannot).
    fn family(kernel: SketchKernel) -> Option<FieldDataType> {
        use SketchAlgorithm as A;
        Some(FieldDataType::Sketch(match kernel {
            SketchKernel::DDSketch => A::DDSketch,
            SketchKernel::Kll => A::KLL,
            SketchKernel::CountMin => A::CountMinSketch,
            SketchKernel::Kmv => A::KMV,
            SketchKernel::Hll(_) => A::HLL,
            SketchKernel::WeightedFrequency(FrequencyKind::CmsHeap) => A::CountMinSketchWithHeap,
            SketchKernel::WeightedFrequency(FrequencyKind::CountSketchHeap) => {
                A::CountSketchWithHeap
            }
            SketchKernel::UnivMon { .. } => A::UnivMon,
            _ => return None,
        }))
    }

    /// A view window's batch: a time column, a series identity, a label,
    /// a nullable value with one null, and a state column of `family`
    /// holding `states` (one row each).
    fn window_batch(
        end_ms: i64,
        family: FieldDataType,
        states: Vec<Arc<dyn AggregateCore>>,
    ) -> Batch {
        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                Field::plain("job", DataType::Utf8, false),
                Field::plain("v", DataType::Float64, true),
                Field::new("state", family.clone(), false),
            ],
            0,
            vec![],
        ));
        let rows = states
            .into_iter()
            .enumerate()
            .map(|(row, state)| {
                vec![
                    Value::Timestamp(end_ms),
                    Value::Utf8(format!(r#"{{"__name__":"data","instance":"i{row}"}}"#).into()),
                    Value::Utf8(format!("job{}", row % 2).into()),
                    if row == 1 {
                        Value::Null
                    } else {
                        Value::Float64(row as f64 + 0.25)
                    },
                    Value::Summary {
                        family: family.clone(),
                        state,
                    },
                ]
            })
            .collect();
        Batch::try_new(schema, rows).unwrap()
    }

    /// A state's bytes, to compare two states: ASAPv1 for sketches, the
    /// serde form for exact states, the grid's bytes and the group for a
    /// Hydra-Count-Min group.
    fn state_bytes(state: &dyn AggregateCore) -> Vec<u8> {
        if let Some((_, bytes)) = encode_sketch(state) {
            return bytes;
        }
        let any = state.as_any();
        if let Some(exact) = any.downcast_ref::<ExactAccumulator>() {
            return rmp_serde::to_vec(exact).unwrap();
        }
        if let Some(group) = any.downcast_ref::<HydraCmsGroup>() {
            let mut bytes = group.grid.sketch().to_asapv1().unwrap();
            bytes.extend_from_slice(group.group.as_bytes());
            return bytes;
        }
        panic!("no byte form for this state");
    }

    /// Whether `read` holds the rows of `written`: plain values equal,
    /// states equal by their bytes.
    fn assert_same_rows(written: &Batch, read: &Batch, what: &str) {
        let (a, b) = (written.to_rows(), read.to_rows());
        assert_eq!(a.len(), b.len(), "{what}: row count");
        for (row, (x, y)) in a.iter().zip(&b).enumerate() {
            assert_eq!(x.len(), y.len(), "{what}: row {row} width");
            for (column, (x, y)) in x.iter().zip(y).enumerate() {
                match (x, y) {
                    (
                        Value::Summary {
                            family: fx,
                            state: sx,
                        },
                        Value::Summary {
                            family: fy,
                            state: sy,
                        },
                    ) => {
                        assert_eq!(fx, fy, "{what}: row {row} column {column} family");
                        // A DDSketch read back is shrunk (sealed), and a
                        // KLL read from its view is rebuilt as an
                        // accumulator (level 0 sorted), so their bytes may
                        // differ from the written state's; their answers
                        // are the same.
                        match encode_sketch(sx.as_ref()) {
                            Some((kernel @ (SketchKernel::DDSketch | SketchKernel::Kll), _)) => {
                                assert_same_readout(
                                    kernel,
                                    readout(kernel, sx.as_ref()),
                                    readout(kernel, sy.as_ref()),
                                    &format!("{what}: row {row} column {column} state"),
                                )
                            }
                            _ => assert_eq!(
                                state_bytes(sx.as_ref()),
                                state_bytes(sy.as_ref()),
                                "{what}: row {row} column {column} state"
                            ),
                        }
                    }
                    (x, y) => assert_eq!(
                        format!("{x:?}"),
                        format!("{y:?}"),
                        "{what}: row {row} column {column}"
                    ),
                }
            }
        }
    }

    /// The location `written` reports for `view`.
    fn location_of(written: &Written, view: PhysicalASAPNodeId) -> WindowLocation {
        written
            .locations
            .iter()
            .find(|(v, _)| *v == view)
            .map(|(_, location)| location.clone())
            .unwrap_or_else(|| panic!("no location for view {view}"))
    }

    /// One window per state family a view column can hold, plus exact
    /// Sum, Max, Counter (the state `rate` and `increase` read) and
    /// SumOfSquaredDeviations (`stddev`), and Hydra-Count-Min groups.
    fn every_family() -> Vec<(String, Batch)> {
        let mut out = Vec::new();
        for (kernel, a, b) in states() {
            let Some(family) = family(kernel) else {
                continue;
            };
            let (a, b): (Arc<dyn AggregateCore>, Arc<dyn AggregateCore>) =
                (Arc::from(a), Arc::from(b));
            out.push((
                format!("{kernel:?}"),
                window_batch(10, family, vec![a.clone(), b, a]),
            ));
        }
        for (kind, params) in [
            (ExactKind::Sum, ExactParams::Sum),
            (ExactKind::Max, ExactParams::Max),
            (ExactKind::Counter, ExactParams::Counter),
            (
                ExactKind::SumOfSquaredDeviations,
                ExactParams::SumOfSquaredDeviations,
            ),
        ] {
            let family = FieldDataType::ExactAggregate(kind, params);
            let states: Vec<Arc<dyn AggregateCore>> = (0..3)
                .map(|row| {
                    let mut state = ExactAccumulator::new(family.clone(), false).unwrap();
                    for sample in 0..15 {
                        state.update(None, (row * 100 + sample) as f64 * 0.5, sample * 1000);
                    }
                    Arc::new(state) as Arc<dyn AggregateCore>
                })
                .collect();
            out.push((format!("{kind:?}"), window_batch(10, family, states)));
        }
        // An instant selector's state: row 1's latest sample is the
        // Prometheus stale marker (its series ended), which must read back
        // with its exact NaN bits from a compact column.
        let family = FieldDataType::ExactAggregate(
            ExactKind::LastOrStaleMarker,
            ExactParams::LastOrStaleMarker,
        );
        let states: Vec<Arc<dyn AggregateCore>> = (0..3)
            .map(|row| {
                let mut state = ExactAccumulator::new(family.clone(), false).unwrap();
                state.update(None, row as f64, 1_000);
                if row == 1 {
                    state.update(None, f64::from_bits(0x7ff0_0000_0000_0002), 2_000);
                }
                Arc::new(state) as Arc<dyn AggregateCore>
            })
            .collect();
        out.push(("LastOrStaleMarker".into(), window_batch(10, family, states)));
        let mut grid = HydraCms::new(2, 16, 32, 3).unwrap();
        for (group, item) in [("g1", "a"), ("g1", "b"), ("g2", "a")] {
            grid.count(group, item, 1).unwrap();
        }
        let grid = Arc::new(grid);
        let groups: Vec<Arc<dyn AggregateCore>> = ["g1", "g2", "g3"]
            .iter()
            .map(|group| {
                Arc::new(HydraCmsGroup {
                    grid: grid.clone(),
                    group: group.to_string(),
                }) as Arc<dyn AggregateCore>
            })
            .collect();
        out.push((
            "HydraCms".into(),
            window_batch(
                10,
                FieldDataType::Sketch(SketchAlgorithm::HydraCountMinSketch),
                groups,
            ),
        ));
        out
    }

    /// One 1 s pane of 1,000 series, ten samples each, in a DDSketch at
    /// alpha 0.02 (the demo's finest quantile view): the window's stored
    /// fragment, with its series and label columns.
    fn ten_sample_ddsketch_window() -> Batch {
        // Samples uniform in [50, 100), full precision (xorshift).
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut sample = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            50.0 + 50.0 * (seed >> 11) as f64 / (1u64 << 53) as f64
        };
        let states = (0..1000)
            .map(|_| {
                let mut sketch = DdSketch::new(0.02);
                for _ in 0..10 {
                    sketch.add(&sample());
                }
                Arc::new(DDSketchAccumulator::restore_from_disk(sketch).unwrap())
                    as Arc<dyn AggregateCore>
            })
            .collect();
        window_batch(
            1_000,
            FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            states,
        )
    }

    /// The window of [`ten_sample_ddsketch_window`] takes 8.3 kB on disk
    /// (8 B a series), not the 82 kB its DDSketch views alone take in the
    /// view layout.
    #[test]
    fn a_ten_sample_ddsketch_window_is_stored_compact() {
        let dir = segment_dir("dd-bytes");
        let batch = ten_sample_ddsketch_window();
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let written = files
            .append(0, (0, 1_000), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        let views: usize =
            crate::segment::view_bytes(&batch.schema().fields[4].dtype, &sources_of(&batch), 4)
                .unwrap()
                .iter()
                .map(|view| view.len())
                .sum();
        assert_eq!(views, 82_176);
        assert_eq!(location_of(&written, 1).len(), 8_309);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// V2. A cold window decodes, from its columnar fragment, to the rows
    /// that were committed, read from the active segment (by `pread`) and
    /// again once the segment is sealed (mapped), and with `ViewRead::Pread`.
    #[test]
    fn every_family_reads_back_from_its_fragment() {
        let dir = segment_dir("families");
        for (what, batch) in every_family() {
            let _ = std::fs::remove_dir_all(&dir);
            let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
            let written = files
                .append(0, (0, 10), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
            assert_eq!(written.not_persisted, 0, "{what}");
            let location = location_of(&written, 1);
            assert!(
                !location.is_sealed(),
                "{what}: the newest segment is active"
            );
            let active = location.read(batch.schema(), ViewRead::Mmap).unwrap();
            assert_same_rows(&batch, &active, &format!("{what}, active segment"));
            files.seal(0).unwrap();
            assert!(location.is_sealed(), "{what}");
            let mapped = location.read(batch.schema(), ViewRead::Mmap).unwrap();
            assert_same_rows(&batch, &mapped, &format!("{what}, mapped"));
            let pread = location.read(batch.schema(), ViewRead::Pread).unwrap();
            assert_same_rows(&batch, &pread, &format!("{what}, pread"));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A window with no rows (every series filtered out) reads back as an
    /// empty batch from the active and from a sealed segment; its empty
    /// fixed-width columns are aligned buffers too.
    #[test]
    fn an_empty_window_reads_back_empty() {
        let dir = segment_dir("empty");
        let (_, batch) = every_family().remove(0);
        let empty = window_batch(10, batch.schema().fields[4].dtype.clone(), Vec::new());
        assert_eq!(empty.num_rows(), 0);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let written = files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&empty))], 0)
            .unwrap();
        let location = location_of(&written, 1);
        for how in [ViewRead::Pread, ViewRead::Mmap] {
            assert_eq!(location.read(empty.schema(), how).unwrap().num_rows(), 0);
        }
        files.seal(0).unwrap();
        for how in [ViewRead::Pread, ViewRead::Mmap] {
            assert_eq!(location.read(empty.schema(), how).unwrap().num_rows(), 0);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// V3. A view's fragment decodes without the record's other views,
    /// and a damaged fragment is an error, not a panic or wrong rows.
    #[test]
    fn each_views_fragment_reads_alone() {
        let dir = segment_dir("fragments");
        let batches: Vec<Batch> = every_family().into_iter().take(4).map(|(_, b)| b).collect();
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let views: Vec<(PhysicalASAPNodeId, &[Batch])> = batches
            .iter()
            .enumerate()
            .map(|(i, batch)| (i as PhysicalASAPNodeId + 1, std::slice::from_ref(batch)))
            .collect();
        let written = files.append(0, (0, 10), &views, 0).unwrap();
        files.seal(0).unwrap();
        let damaged = location_of(&written, 2);
        let mut file = OpenOptions::new()
            .write(true)
            .open(damaged.segment_path())
            .unwrap();
        file.seek(SeekFrom::Start(damaged.offset())).unwrap();
        file.write_all(&vec![0xff; damaged.len() as usize]).unwrap();
        drop(file);
        for (i, batch) in batches.iter().enumerate() {
            let view = i as PhysicalASAPNodeId + 1;
            let read = location_of(&written, view).read(batch.schema(), ViewRead::Mmap);
            if view == 2 {
                assert!(read.is_err(), "a damaged fragment must not decode");
            } else {
                assert_same_rows(batch, &read.unwrap(), &format!("view {view}"));
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A cold read rebuilds a KLL column (no compact form) in the mapped
    /// layout in buffers of its own, which the batch's stored bytes count
    /// and its run memory count leaves out; every window of a segment
    /// shares one dictionary of texts; `ViewRead::Pread` reads the same rows.
    #[test]
    fn cold_reads_count_state_bytes_and_share_one_dictionary() {
        let dir = segment_dir("cold-read");
        let (_, a, b) = states().remove(1);
        let (a, b): (Arc<dyn AggregateCore>, Arc<dyn AggregateCore>) = (Arc::from(a), Arc::from(b));
        let kll = FieldDataType::Sketch(SketchAlgorithm::KLL);
        let states: Vec<Arc<dyn AggregateCore>> = (0..1000)
            .map(|i| if i % 2 == 0 { a.clone() } else { b.clone() })
            .collect();
        let held = 4 * (states.len() + 1)
            + crate::segment::view_bytes(
                &kll,
                &sources_of(&window_batch(10, kll.clone(), states.clone())),
                4,
            )
            .unwrap()
            .iter()
            .map(|view| view.len().div_ceil(8) * 8)
            .sum::<usize>();
        let (first, second) = (
            window_batch(10, kll.clone(), states.clone()),
            window_batch(20, kll, states),
        );
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let w1 = files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&first))], 0)
            .unwrap();
        let w2 = files
            .append(0, (10, 20), &[(1, std::slice::from_ref(&second))], 0)
            .unwrap();
        files.seal(0).unwrap();
        let (l1, l2) = (location_of(&w1, 1), location_of(&w2, 1));
        let r1 = l1.read(first.schema(), ViewRead::Mmap).unwrap();
        let r2 = l2.read(second.schema(), ViewRead::Mmap).unwrap();
        assert_same_rows(&first, &r1, "mapped");
        // The column reports the bytes its views span, but a run reading
        // it is charged none of them: they are the store's.
        assert_eq!(r1.state_column(4).unwrap().state_memory_bytes(), held);
        assert_eq!(r1.memory_bytes() + held, r1.stored_bytes());
        let identity = |batch: &Batch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .expect("a cold text column is a dictionary over the segment's texts")
                .clone()
        };
        assert!(
            Arc::ptr_eq(identity(&r1).values(), identity(&r2).values()),
            "one dictionary per segment"
        );
        let copied = l1.read(first.schema(), ViewRead::Pread).unwrap();
        assert_same_rows(&first, &copied, "pread");
        // The window's charge counts the rebuilt states, mapped or copied
        // alike.
        assert_eq!(copied.stored_bytes(), r1.stored_bytes());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A view of `series` series with the series identity, three label
    /// columns and the value. `labels_match`: each label column holds its
    /// series' label (`zone` is no label, so `""`); otherwise `job` holds
    /// another text. Odd series are no input series (no `__name__`, as a
    /// `rate` result): their identities are never interned.
    fn labeled_window(end_ms: i64, series: usize, labels_match: bool) -> Batch {
        let schema = Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                Field::plain("job", DataType::Utf8, false),
                Field::plain("region", DataType::Utf8, false),
                Field::plain("zone", DataType::Utf8, false),
                Field::plain("v", DataType::Float64, false),
            ],
            0,
            vec![],
        ));
        let rows = (0..series)
            .map(|s| {
                let mut labels: BTreeMap<String, String> = [
                    ("job".to_string(), format!("job-{}", s % 7)),
                    ("region".to_string(), format!("region-{}", s % 3)),
                    ("series".to_string(), format!("series-{s}")),
                ]
                .into();
                let identity: Arc<str> = if s % 2 == 0 {
                    labels.insert("__name__".into(), "data".into());
                    crate::series_ids::intern_pairs(&labels.iter().collect::<Vec<_>>())
                        .identity
                        .clone()
                } else {
                    labels.insert("series".into(), format!("never-interned-{s}"));
                    serde_json::to_string(&labels).unwrap().into()
                };
                let job = if labels_match {
                    labels["job"].clone()
                } else {
                    format!("other-{}", s % 7)
                };
                vec![
                    Value::Timestamp(end_ms),
                    Value::Utf8(identity),
                    Value::Utf8(job.into()),
                    Value::Utf8(labels["region"].clone().into()),
                    Value::Utf8("".into()),
                    Value::Float64(s as f64),
                ]
            })
            .collect();
        Batch::try_new(schema, rows).unwrap()
    }

    /// A text column holding its series' label is not stored: it reads
    /// back, from the active segment and once sealed, from the series
    /// identity, saving its 4-byte key per row; a text column that is not
    /// its series' label is stored as before.
    #[test]
    fn label_columns_are_read_back_from_the_series_identity() {
        let dir = segment_dir("identity-labels");
        let series = 300;
        let (labeled, other) = (
            labeled_window(10, series, true),
            labeled_window(10, series, false),
        );
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let written = files
            .append(
                0,
                (0, 10),
                &[
                    (1, std::slice::from_ref(&labeled)),
                    (2, std::slice::from_ref(&other)),
                ],
                0,
            )
            .unwrap();
        let (l1, l2) = (location_of(&written, 1), location_of(&written, 2));
        // `job` (other) is stored in view 2 only; `region` and `zone` in
        // neither.
        // (Fragments are compressed: only the order of their lengths is
        // fixed.)
        assert!(l2.len() > l1.len());
        for (location, batch, what) in [(&l1, &labeled, "labels"), (&l2, &other, "other")] {
            let active = location.read(batch.schema(), ViewRead::Mmap).unwrap();
            assert_same_rows(batch, &active, &format!("{what}, active segment"));
        }
        // A later window with series new to the active segment: the label
        // values built for the first read are extended by the new texts.
        let later = labeled_window(20, series + 50, true);
        let later_written = files
            .append(0, (10, 20), &[(1, std::slice::from_ref(&later))], 0)
            .unwrap();
        let l3 = location_of(&later_written, 1);
        assert!(!l3.is_sealed());
        let read = l3.read(later.schema(), ViewRead::Mmap).unwrap();
        assert_same_rows(&later, &read, "labels, extended values");
        let read = l1.read(labeled.schema(), ViewRead::Mmap).unwrap();
        assert_same_rows(&labeled, &read, "labels, first window after the extension");
        files.seal(0).unwrap();
        for how in [ViewRead::Mmap, ViewRead::Pread] {
            for (location, batch, what) in [(&l1, &labeled, "labels"), (&l2, &other, "other")] {
                let read = location.read(batch.schema(), how).unwrap();
                assert_same_rows(batch, &read, &format!("{what}, sealed, {how:?}"));
            }
        }
        // After a restart: the segment indexed from its file.
        drop((written, l1, l2));
        drop(files);
        let view = |id: u64| -> MaterializedView {
            serde_json::from_value(serde_json::json!({
                "node_id": id,
                "refresh": "at_ingestion",
                "plan_id": "test-plan",
                "view_state_key": {"definition_id": format!("v{id}"),
                    "state_format_version": STATE_FORMAT_VERSION, "window": null,
                    "logical_properties": {"parameters": null}},
                "coverage": {"definition_id": format!("v{id}"), "selection": []},
                "inputs": {"materialized_views": []},
                "retention_ms": 1_000_000,
            }))
            .unwrap()
        };
        let groups = vec![vec![
            (view(1), labeled.schema().clone()),
            (view(2), other.schema().clone()),
        ]];
        let index = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .index(&groups)
            .unwrap();
        for (id, batch, what) in [(1, &labeled, "labels"), (2, &other, "other")] {
            let location = &index[&id][0].1;
            let read = location.read(batch.schema(), ViewRead::Mmap).unwrap();
            assert_same_rows(batch, &read, &format!("{what}, indexed at startup"));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A segment of an older file format, with states of an older executor
    /// state format, or with a format 6 header (no state format), is set
    /// aside at startup, not read: its label columns or its states would be
    /// misread. Its windows are not loaded (raw samples are not persisted,
    /// so nothing rebuilds them); windows refreshed after the restart are
    /// written into a new segment.
    #[test]
    fn a_segment_of_an_older_format_is_set_aside() {
        let older_file_format: fn(&Path) =
            |path| rewrite_header(path, |header| header.version -= 1);
        let older_state_format: fn(&Path) =
            |path| rewrite_header(path, |header| header.state_format_version -= 1);
        for (what, edit) in [
            ("file format", older_file_format),
            ("state format", older_state_format),
            ("format 6 header", write_format_6_header as fn(&Path)),
        ] {
            let dir = segment_dir(&format!("older-{}", what.replace(' ', "-")));
            let batch = labeled_window(10, 3, true);
            let groups = vec![vec![(view_kept(1, 1_000_000), batch.schema().clone())]];
            let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
            let written = files
                .append(0, (0, 10), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
            let path = location_of(&written, 1).segment_path().to_path_buf();
            drop(written);
            drop(files);
            edit(&path);
            let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
            let index = files.index(&groups).unwrap();
            assert!(index.get(&1).is_none_or(Vec::is_empty), "{what}");
            assert_eq!(files.set_aside(), 1, "{what}");
            assert!(!path.exists(), "{what}");
            let mut stale = path.into_os_string();
            stale.push(".stale");
            assert!(PathBuf::from(stale).exists(), "{what}");
            let written = files
                .append(0, (20, 30), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
            let read = location_of(&written, 1)
                .read(batch.schema(), ViewRead::Mmap)
                .unwrap();
            assert_same_rows(
                &batch,
                &read,
                &format!("a new window after an older {what}"),
            );
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// V19. A segment unlinked while a location still holds it stays
    /// readable (the mapping keeps its pages); no read can touch past the
    /// end of a mapped file.
    #[test]
    fn an_unlinked_sealed_segment_stays_readable() {
        let dir = segment_dir("unlinked");
        let (_, batch) = every_family().remove(0);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let written = files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        files.seal(0).unwrap();
        let location = location_of(&written, 1);
        let before = location.read(batch.schema(), ViewRead::Mmap).unwrap();
        std::fs::remove_file(location.segment_path()).unwrap();
        let after = location.read(batch.schema(), ViewRead::Mmap).unwrap();
        assert_same_rows(&before, &after, "after unlink");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The segment files under `dir`, in every refresh group and
    /// retention directory.
    fn segment_files(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().is_some_and(|x| x == "seg") {
                    out.push(path);
                }
            }
        }
        out.sort();
        out
    }

    /// V9 (unit). Segments roll every `segment_ms` of windows, and only
    /// sealed segments whose every record is past the view's retention of
    /// the newest window are deleted.
    #[test]
    fn segments_roll_and_expire_whole() {
        let dir = segment_dir("roll");
        let (_, batch) = every_family().remove(0);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .with_segment_ms(20)
            .with_view_retention_ms(BTreeMap::from([(1, 20)]));
        for end in (10..=60).step_by(10) {
            files
                .append(0, (end - 10, end), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
        }
        assert_eq!(segment_files(&dir).len(), 3, "(0, 20], (20, 40], (40, 60]");
        assert_eq!(files.delete_expired(0, 60).unwrap(), 2);
        assert_eq!(segment_files(&dir).len(), 1);
        // The active segment is never deleted.
        assert_eq!(files.delete_expired(0, 1_000).unwrap(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Each view's windows are deleted at its own retention: a refresh
    /// group's views of different retentions are written to different
    /// segments, so a short-retention view's bytes leave the disk once past
    /// its retention while a long-retention view of the same group keeps
    /// its windows (and stays readable).
    #[test]
    fn each_view_expires_at_its_own_retention() {
        let dir = segment_dir("per-view-retention");
        let (_, batch) = every_family().remove(0);
        let (short, long) = (1, 2);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .with_segment_ms(20)
            .with_view_retention_ms(BTreeMap::from([(short, 20), (long, 1_000)]));
        let mut oldest = None;
        for end in (10..=80).step_by(10) {
            let written = files
                .append(
                    0,
                    (end - 10, end),
                    &[
                        (short, std::slice::from_ref(&batch)),
                        (long, std::slice::from_ref(&batch)),
                    ],
                    0,
                )
                .unwrap();
            oldest.get_or_insert((location_of(&written, short), location_of(&written, long)));
        }
        let (oldest_short, oldest_long) = oldest.unwrap();
        assert_ne!(
            oldest_short.segment_path(),
            oldest_long.segment_path(),
            "views of different retentions share no segment"
        );
        let bytes_before = files.bytes();
        // Newest window ends at 80: the short view keeps windows ending
        // after 60, so its segments (0, 20] and (20, 40] go; (40, 60] ends
        // at the cutoff and goes too. The long view keeps everything.
        assert_eq!(files.delete_expired(0, 80).unwrap(), 3);
        assert!(!oldest_short.segment_path().exists());
        assert!(oldest_long.segment_path().exists());
        assert!(files.bytes() < bytes_before);
        let read = oldest_long.read(batch.schema(), ViewRead::Mmap).unwrap();
        assert_same_rows(&batch, &read, "the long-retention view's oldest window");
        let left: Vec<PathBuf> = segment_files(&dir);
        assert_eq!(left.len(), 5, "short: (60, 80]; long: four segments");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Once a newer sealed segment exists, older sealed segments are marked
    /// cold (their pages advised cold, once each): only the newest sealed
    /// segment and the active one stay hot. A cold segment reads back the
    /// same rows.
    #[test]
    fn segments_behind_the_newest_sealed_one_are_marked_cold() {
        let dir = segment_dir("cold");
        let (_, batch) = every_family().remove(0);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .with_segment_ms(20);
        let mut locations = Vec::new();
        let mut marked_cold = 0;
        for end in (10..=80).step_by(10) {
            let written = files
                .append(0, (end - 10, end), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
            marked_cold += written.segments_marked_cold;
            locations.push(location_of(&written, 1));
            if end == 20 {
                // Map the first segment before it turns cold: the advice
                // applies to a live mapping.
                files.seal(0).unwrap();
                locations[0].read(batch.schema(), ViewRead::Mmap).unwrap();
            }
        }
        // Segments (0, 20], (20, 40], (40, 60] sealed; (60, 80] active.
        let cold: Vec<bool> = locations.iter().map(WindowLocation::is_cold).collect();
        assert_eq!(
            cold,
            [true, true, true, true, false, false, false, false],
            "only (0, 20] and (20, 40] are behind the newest sealed segment"
        );
        assert_eq!(marked_cold, 2, "each segment is marked once");
        files.seal(0).unwrap();
        assert!(locations[4].is_cold(), "sealing (60, 80] cools (40, 60]");
        assert!(!locations[6].is_cold());
        let read = locations[0].read(batch.schema(), ViewRead::Mmap).unwrap();
        assert_same_rows(&batch, &read, "a cold segment");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rewrites the header of the segment at `path` as a format 6 data plane
    /// wrote it: plan hash, group and version 6, without a state format. Its
    /// MessagePack is one byte shorter and fits the same padded frame.
    fn write_format_6_header(path: &Path) {
        #[derive(Serialize)]
        struct Format6Header {
            plan_hash: u64,
            group: usize,
            version: u32,
        }
        let mut bytes = std::fs::read(path).unwrap();
        let header_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        let header: SegmentHeader = rmp_serde::from_slice(&bytes[8..8 + header_len]).unwrap();
        let format_6 = rmp_serde::to_vec(&Format6Header {
            plan_hash: header.plan_hash,
            group: header.group,
            version: 6,
        })
        .unwrap();
        assert_eq!(format_6.len().div_ceil(8), header_len.div_ceil(8));
        bytes[..4].copy_from_slice(&(format_6.len() as u32).to_le_bytes());
        bytes[8..8 + header_len].fill(0);
        bytes[8..8 + format_6.len()].copy_from_slice(&format_6);
        std::fs::write(path, bytes).unwrap();
    }

    /// Rewrites the header of the segment at `path` with `edit`, in place
    /// (its MessagePack keeps its length: small numbers are one byte).
    fn rewrite_header(path: &Path, edit: fn(&mut SegmentHeader)) {
        let mut bytes = std::fs::read(path).unwrap();
        let header_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        let payload = &mut bytes[8..8 + header_len];
        let mut header: SegmentHeader = rmp_serde::from_slice(payload).unwrap();
        edit(&mut header);
        let edited = rmp_serde::to_vec(&header).unwrap();
        assert_eq!(edited.len(), header_len);
        payload.copy_from_slice(&edited);
        std::fs::write(path, bytes).unwrap();
    }

    /// A view whose windows are kept `retention_ms` past its newest.
    fn view_kept(node_id: PhysicalASAPNodeId, retention_ms: i64) -> MaterializedView {
        serde_json::from_value(serde_json::json!({
            "node_id": node_id,
            "refresh": "at_ingestion",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": format!("v{node_id}"),
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": format!("v{node_id}"), "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": retention_ms,
        }))
        .unwrap()
    }

    /// Windows marked incomplete are found again after a restart, stored
    /// or not and whatever revision of the window is read later; a mark
    /// past its view's retention of its newest window is not. Each view's
    /// marks are its own, in its retention's files.
    #[test]
    fn incomplete_marks_are_indexed_after_a_restart() {
        let dir = segment_dir("incomplete-marks");
        let (_, batch) = every_family().remove(0);
        let groups = vec![vec![
            (view_kept(1, 1_000_000), batch.schema().clone()),
            (view_kept(2, 30), batch.schema().clone()),
        ]];
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .with_view_retention_ms(BTreeMap::from([(1, 1_000_000), (2, 30)]));
        for end in [10, 20, 30] {
            files
                .append(
                    0,
                    (end - 10, end),
                    &[
                        (1, std::slice::from_ref(&batch)),
                        (2, std::slice::from_ref(&batch)),
                    ],
                    0,
                )
                .unwrap();
        }
        assert!(files.mark_incomplete(0, (10, 20), &[1, 2]).unwrap() > 0);
        // A window not stored (yet) is marked too.
        files.mark_incomplete(0, (40, 50), &[1]).unwrap();
        // A later revision of the marked window: it stays marked.
        files
            .append(0, (10, 20), &[(1, std::slice::from_ref(&batch))], 1)
            .unwrap();
        // View 2's newest window moves on: (10, 20] leaves its retention.
        for end in [40, 50, 60] {
            files
                .append(0, (end - 10, end), &[(2, std::slice::from_ref(&batch))], 0)
                .unwrap();
        }
        drop(files);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let index = files.index(&groups).unwrap();
        assert_eq!(index[&1].len(), 3, "the marks are no windows");
        assert_eq!(files.take_incomplete(), BTreeSet::from([(1, 20), (1, 50)]));
        assert!(files.take_incomplete().is_empty(), "taken once");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A window revised by late samples is appended again at a higher
    /// revision, here after a restart into a segment named by an older end
    /// than the original's: indexing reads the highest revision, whatever
    /// the segments' order.
    #[test]
    fn the_highest_revision_of_a_window_is_indexed() {
        let dir = segment_dir("revisions");
        let families = every_family();
        let (first, second) = (families[0].1.clone(), families[1].1.clone());
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "at_ingestion",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "v",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "v", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let groups = vec![vec![(view, first.schema().clone())]];
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        for end in [10, 20, 30] {
            files
                .append(0, (end - 10, end), &[(1, std::slice::from_ref(&first))], 0)
                .unwrap();
        }
        files
            .append(0, (10, 20), &[(1, std::slice::from_ref(&second))], 2)
            .unwrap();
        drop(files);
        // After a restart: no active segment, so revision 1 of (0, 10]
        // starts one named `10.seg`, older than the original's.
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        files.index(&groups).unwrap();
        files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&second))], 1)
            .unwrap();
        files
            .append(0, (20, 30), &[(1, std::slice::from_ref(&second))], 0)
            .unwrap();
        let index = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .index(&groups)
            .unwrap();
        let revisions: Vec<((i64, i64), u64)> = index[&1]
            .iter()
            .map(|(range, location)| (*range, location.revision()))
            .collect();
        assert_eq!(revisions, [((0, 10), 1), ((10, 20), 2), ((20, 30), 0)]);
        assert_same_rows(
            &second,
            &index[&1][0]
                .1
                .read(second.schema(), ViewRead::Mmap)
                .unwrap(),
            "revision 1",
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// V12 (unit). A torn record at the end of the active segment is cut
    /// off before indexing (so before any mapping), and later appends stay
    /// aligned; indexing decodes no fragment.
    #[test]
    fn a_torn_segment_tail_is_cut_and_appends_continue() {
        let dir = segment_dir("torn");
        let (_, batch) = every_family().remove(0);
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "at_ingestion",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "v",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "v", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let groups = vec![vec![(view, batch.schema().clone())]];
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let written = files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        files
            .append(0, (10, 20), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        let path = location_of(&written, 1).segment_path().to_path_buf();
        drop(files);
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&[100, 0, 0, 0, 1, 2, 3]).unwrap();
        drop(file);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let index = files.index(&groups).unwrap();
        let ranges: Vec<(i64, i64)> = index[&1].iter().map(|(range, _)| *range).collect();
        assert_eq!(ranges, [(0, 10), (10, 20)]);
        files
            .append(0, (20, 30), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        let index = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .index(&groups)
            .unwrap();
        assert_eq!(index[&1].len(), 3);
        for (_, location) in &index[&1] {
            assert_same_rows(
                &batch,
                &location.read(batch.schema(), ViewRead::Mmap).unwrap(),
                "after the cut",
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A segment file is created only once a fragment encodes, and never
    /// over an existing one: a window recomputed after a restart whose end
    /// is a recovered segment's first end goes to a new file, and the
    /// recovered windows stay readable.
    #[test]
    fn appends_never_truncate_an_existing_segment() {
        let dir = segment_dir("no-truncate");
        let (_, batch) = every_family().remove(0);
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "at_ingestion",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "v",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "v", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let groups = vec![vec![(view, batch.schema().clone())]];
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        files.append(0, (0, 10), &[(1, &[])], 0).unwrap();
        assert!(segment_files(&dir).is_empty(), "nothing encoded");
        for end in [10, 20] {
            files
                .append(0, (end - 10, end), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
        }
        drop(files);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let recovered = files.index(&groups).unwrap();
        files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        assert_eq!(segment_files(&dir).len(), 2);
        for (_, location) in &recovered[&1] {
            assert_same_rows(
                &batch,
                &location.read(batch.schema(), ViewRead::Mmap).unwrap(),
                "recovered",
            );
        }
        let index = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .index(&groups)
            .unwrap();
        // (0, 10) written twice is one window, read from one of its records.
        assert_eq!(index[&1].len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A whole record that does not decode ends its segment there: the
    /// records after it are not indexed (their text keys would index the
    /// segment's texts shifted) and are cut off with it.
    #[test]
    fn an_undecodable_record_ends_its_segment() {
        use std::os::unix::fs::FileExt;
        let dir = segment_dir("undecodable");
        let (_, batch) = every_family().remove(0);
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "at_ingestion",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "v",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "v", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let groups = vec![vec![(view, batch.schema().clone())]];
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let written = files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        let path = location_of(&written, 1).segment_path().to_path_buf();
        let one_record = std::fs::metadata(&path).unwrap().len();
        for end in [20, 30] {
            files
                .append(0, (end - 10, end), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
        }
        drop(files);
        // The second record's frame stays whole, but its kind is unknown.
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(&9u32.to_le_bytes(), one_record + 4)
            .unwrap();
        drop(file);
        let index = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .index(&groups)
            .unwrap();
        let ranges: Vec<(i64, i64)> = index[&1].iter().map(|(range, _)| *range).collect();
        assert_eq!(ranges, [(0, 10)]);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), one_record);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// V13 (unit). A version 1 file and a segment of another plan are
    /// renamed `*.stale` and not indexed.
    #[test]
    fn old_format_and_other_plan_files_are_set_aside() {
        let dir = segment_dir("stale");
        let (_, batch) = every_family().remove(0);
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "at_ingestion",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "v",
                "state_format_version": STATE_FORMAT_VERSION, "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "v", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let groups = vec![vec![(view, batch.schema().clone())]];
        std::fs::create_dir_all(&dir).unwrap();
        // A version 1 file of the same plan: its header frame and one empty
        // record, in the version 1 layout (spelled out here, since the
        // writer no longer produces it).
        #[derive(Serialize)]
        struct V1Header {
            plan_hash: u64,
            group: usize,
        }
        #[derive(Serialize)]
        struct V1Record {
            start_ms: i64,
            end_ms: i64,
            new_texts: Vec<String>,
            hydra_cms_grids: Vec<serde_bytes::ByteBuf>,
            views: Vec<(PhysicalASAPNodeId, Vec<Vec<u8>>)>,
        }
        let framed = |payload: Vec<u8>| -> Vec<u8> {
            let mut bytes = (payload.len() as u32).to_le_bytes().to_vec();
            bytes.extend(payload);
            bytes
        };
        let v1 = dir.join("group-0.log");
        let mut bytes = framed(
            rmp_serde::to_vec(&V1Header {
                plan_hash: 7,
                group: 0,
            })
            .unwrap(),
        );
        bytes.extend(framed(
            rmp_serde::to_vec(&V1Record {
                start_ms: 0,
                end_ms: 10,
                new_texts: vec![],
                hydra_cms_grids: vec![],
                views: vec![],
            })
            .unwrap(),
        ));
        std::fs::write(&v1, bytes).unwrap();
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO).unwrap();
        let index = files.index(&groups).unwrap();
        assert!(index.get(&1).is_none_or(Vec::is_empty));
        assert!(!v1.exists() && dir.join("group-0.log.stale").exists());
        // A segment of plan 7 is set aside by a data plane of plan 8.
        let written = files
            .append(0, (0, 10), &[(1, std::slice::from_ref(&batch))], 0)
            .unwrap();
        let segment = location_of(&written, 1).segment_path().to_path_buf();
        drop(files);
        let index = ViewFiles::open(&dir, 8, Duration::ZERO)
            .unwrap()
            .index(&groups)
            .unwrap();
        assert!(index.get(&1).is_none_or(Vec::is_empty));
        assert!(!segment.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An unlink failure keeps the rest of the sealed list, so
    /// a later call deletes what it could not.
    #[test]
    fn a_failed_unlink_keeps_the_sealed_list() {
        use std::os::unix::fs::PermissionsExt;
        let dir = segment_dir("unlink");
        let (_, batch) = every_family().remove(0);
        let mut files = ViewFiles::open(&dir, 7, Duration::ZERO)
            .unwrap()
            .with_segment_ms(20)
            .with_view_retention_ms(BTreeMap::from([(1, 20)]));
        for end in (10..=100).step_by(10) {
            files
                .append(0, (end - 10, end), &[(1, std::slice::from_ref(&batch))], 0)
                .unwrap();
        }
        assert_eq!(segment_files(&dir).len(), 5);
        let retention_dir = dir.join("group-0").join("retention-20");
        std::fs::set_permissions(&retention_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        assert!(files.delete_expired(0, 100).is_err());
        std::fs::set_permissions(&retention_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            files.delete_expired(0, 100).unwrap(),
            4,
            "every expired segment, after the failure"
        );
        assert_eq!(segment_files(&dir).len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
