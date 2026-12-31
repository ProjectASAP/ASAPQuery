//! The timeline view of a [`ParallelismView`]: the plan's tasks placed on
//! the threads that run them, over a few windows of schematic time.
//!
//! Lanes are threads, grouped by pool with the plan's pool sizes: ingest
//! shards, the collector (when a task is built there), close-time workers
//! and query workers. A pool with more than [`SHOWN_ONE_BY_ONE`] threads
//! shows the threads it needs one by one and folds the rest into one lane.
//!
//! The x axis is schematic time over [`WINDOWS`] windows of the shortest
//! refresh interval, `w0`, `w1`, …, chosen so that every task's window
//! closes at the end of the last one; the time is not measured, only the
//! order is meaningful. On it:
//!
//! - a task built as samples arrive runs one copy per shard for the whole
//!   window (`append + update`), copy `k` owning `series_id % N = k`, and
//!   commits when its window closes: the copies' outputs concatenate into
//!   the task's views;
//! - a task built when the window closes runs after the close, one bar per
//!   copy on the close-time workers, each copy reading every sample of the
//!   window and keeping its own series; a task that waits for others starts
//!   after their commits (a `waits` arrow), and a task with one window at a
//!   time keeps one thread, its next window after this one (`next window`);
//! - the queries arrive after the last window's commits: each query's run
//!   on a query worker, a shared task computed by the first run reading it
//!   while the others wait (`waits`), stored views read `via store` from
//!   the commit that wrote the window they read, one arrow per producing
//!   task;
//! - then a range request of one query: its steps in flight across the
//!   query workers (data parallelism by time), each step one evaluation
//!   time, the rest queued after.
//!
//! Notes say how the data is split and where the copies' outputs go. Every
//! decision comes from the [`ParallelismView`]; this module only places it
//! on lanes and times. The page draws the result as is.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

use asap_types::plan::parallelism_plan::BuildTiming;
use asap_types::plan::physical_asap_dag::PhysicalASAPNodeId;
use serde::{Deserialize, Serialize};

use super::{duration, merge_rules, IngestLane, NodeView, QueryLane, QueryView};
use super::{BuiltView, DataParallelismView, EdgeKind, LegendKey, TaskView};

/// The windows drawn before the queries arrive.
pub const WINDOWS: u32 = 3;
/// A pool with at most this many threads shows each; a larger one shows
/// the threads it needs (at least 2) and folds the rest into one lane, and
/// a task with more copies draws 2 and folds the rest.
pub const SHOWN_ONE_BY_ONE: u32 = 4;

// Schematic durations, in ticks. Multiples of `TICKS_PER_COLUMN` so the
// text form lines up.
const WINDOW: u32 = 96;
const COMMIT_GAP: u32 = 6;
const WAIT_GAP: u32 = 12;
const CLOSE_RUN: u32 = 54;
const QUERY_GAP: u32 = 18;
const QUERY_RUN: u32 = 42;
const STEP_RUN: u32 = 72;
const TAIL: u32 = 12;
/// Ticks per column of the text form.
const TICKS_PER_COLUMN: u32 = 6;

/// The plan's tasks on the threads that run them, over schematic time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimelineView {
    /// The shortest refresh interval, the width of one drawn window, such
    /// as `1m`.
    pub window: String,
    /// The drawn windows, `w0` … and the open window after the last close.
    pub windows: Vec<WindowMark>,
    /// The time axis's end, in ticks.
    pub end: u32,
    pub lanes: Vec<TimelineLane>,
    pub bars: Vec<TimelineBar>,
    pub commits: Vec<CommitTick>,
    /// One bracket per task run with more than one copy, over its lanes.
    pub brackets: Vec<CopyBracket>,
    pub arrivals: Vec<QueryArrival>,
    pub arrows: Vec<TimelineArrow>,
    /// How data is split and where copies' outputs go, as text by a lane.
    pub notes: Vec<TimelineNote>,
}

/// One window of the time axis.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowMark {
    /// `w0`, `w1`, …
    pub name: String,
    pub start: u32,
    pub end: u32,
    /// The window closes at `end` (a close line); false for the open
    /// window after the last close.
    pub closes: bool,
}

/// A thread pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadPool {
    IngestShards,
    /// The source that builds views before ingest (the collector). JSON
    /// `collector` (the view format's name).
    #[serde(rename = "collector")]
    Source,
    CloseTimeWorkers,
    QueryWorkers,
}

/// One lane: one thread, or several folded into one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimelineLane {
    pub pool: ThreadPool,
    /// The pool's threads this lane stands for, `first..=last`.
    pub first: u32,
    pub last: u32,
    /// The pool's size.
    pub pool_size: u32,
    /// Such as `shard 0`, `query workers 2–15 (×14)`.
    pub label: String,
    /// Rows of bars: the tasks built as samples arrive share each shard,
    /// one row each.
    pub tracks: u32,
}

/// What a bar is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarKind {
    /// One copy of a task built as samples arrive, for one window.
    AsSamplesArrive,
    /// One copy of a task built when its window closes.
    WhenWindowCloses,
    /// A task with one window at a time: its next window, after this one
    /// on the same thread (drawn right after; the window itself closes
    /// later).
    NextWindowRun,
    /// The source (the collector) building a task's window. JSON
    /// `by_collector` (the view format's name).
    #[serde(rename = "by_collector")]
    BySource,
    /// A query's run at one evaluation time.
    QueryRun,
    /// A shared task, computed once by the first run reading it.
    SharedRun,
    /// A run blocked until another thread's result is ready.
    Waiting,
    /// Steps of a range request, in flight on different workers.
    RangeSteps,
    /// The range request's next steps, queued until a step finishes.
    QueuedSteps,
}

impl BarKind {
    /// Every bar kind, for the legend contract.
    pub const ALL: [BarKind; 9] = [
        BarKind::AsSamplesArrive,
        BarKind::WhenWindowCloses,
        BarKind::NextWindowRun,
        BarKind::BySource,
        BarKind::QueryRun,
        BarKind::SharedRun,
        BarKind::Waiting,
        BarKind::RangeSteps,
        BarKind::QueuedSteps,
    ];

    /// Its legend entry (its border); its fill is its data parallelism.
    /// A range step keeps its query task's border.
    pub fn legend(self) -> LegendKey {
        match self {
            BarKind::AsSamplesArrive => LegendKey::Built(BuildTiming::AsSamplesArrive),
            BarKind::WhenWindowCloses => LegendKey::Built(BuildTiming::WhenWindowCloses),
            BarKind::NextWindowRun => LegendKey::NextWindowRun,
            BarKind::BySource => LegendKey::Built(BuildTiming::BySource),
            BarKind::QueryRun | BarKind::RangeSteps => LegendKey::QueryRun,
            BarKind::SharedRun => LegendKey::SharedRun,
            BarKind::Waiting => LegendKey::Waiting,
            BarKind::QueuedSteps => LegendKey::QueuedSteps,
        }
    }
}

/// Which copies of a task a bar draws.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyView {
    /// Copies `first..=last` (one bar folds the copies past the first 2).
    pub first: u32,
    pub last: u32,
    /// Of this many.
    pub of: u32,
    pub by: CopyBy,
}

/// How a task's copies split its data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyBy {
    /// Copy `i` over the series with `series_id % of == i`.
    Series,
    /// Copy `i` computes some of a range request's steps.
    Time,
}

/// One run of (a copy of) a task on one lane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimelineBar {
    /// Unique, such as `T0@w1#2` (task, window, copy).
    pub id: String,
    /// The task, such as `T0`.
    pub task: String,
    pub kind: BarKind,
    /// Its lane, and how many lanes down it spans (a folded bar).
    pub lane: usize,
    pub lanes: usize,
    pub track: u32,
    pub start: u32,
    pub end: u32,
    /// The window it builds or reads, such as `w1`.
    pub window: Option<String>,
    pub copy: Option<CopyView>,
    /// Its fill: the task's data parallelism.
    pub data: DataParallelismView,
    /// Each copy scans every sample of the window and keeps 1/N.
    pub reads_all: Option<u32>,
    /// The data this copy owns or computes, such as `owns series_id % 4
    /// = 0: each sample goes to shard series_id % 4` or `computes t = start
    /// + 2·1m`; `None` for one copy.
    pub slice: Option<String>,
    /// Such as `T0 copy 0 · series_id % 4 = 0 · w0 · append + update`; the
    /// page drops its last ` · ` parts when the bar is narrow.
    pub label: String,
    /// The same in a few characters, such as `T0 %4=0`, for a narrow bar
    /// and the text form.
    pub short: String,
}

/// A task's commit: its window's views written to the store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitTick {
    /// Such as `T0@w1`.
    pub id: String,
    pub task: String,
    pub window: String,
    pub at: u32,
    /// The lanes of the copies it joins, `first_lane..=last_lane`.
    pub first_lane: usize,
    pub last_lane: usize,
    pub track: u32,
    pub views: Vec<PhysicalASAPNodeId>,
}

/// A task run's copies, side by side on their lanes: a bracket at the
/// run's start over `first_lane..=last_lane`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyBracket {
    pub task: String,
    pub first_lane: usize,
    pub last_lane: usize,
    pub track: u32,
    pub start: u32,
    /// How the copies split the data, such as `split by series_id % 4:
    /// each sample goes to one shard`.
    pub split: String,
    /// Where their outputs go, such as `concatenate at window close into
    /// views 1,7` (the merge rule from the views' mergeability).
    pub merge: String,
}

/// When queries arrive at the query engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryArrival {
    pub at: u32,
    /// Such as `q1, q2 arrive`.
    pub label: String,
}

/// What crosses an arrow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArrowKind {
    /// The receiver blocks until the sender's result is ready (sync).
    Waits,
    /// A stored view read by a query run: no blocking.
    ViaStore,
    /// A task with one window at a time: its next window after this one,
    /// on the same thread.
    NextWindow,
}

impl ArrowKind {
    /// Every arrow kind, for the legend contract.
    pub const ALL: [ArrowKind; 3] = [ArrowKind::Waits, ArrowKind::ViaStore, ArrowKind::NextWindow];

    pub fn legend(self) -> LegendKey {
        match self {
            ArrowKind::Waits => LegendKey::Edge(EdgeKind::Waits),
            ArrowKind::ViaStore => LegendKey::Edge(EdgeKind::ViaStore),
            ArrowKind::NextWindow => LegendKey::NextWindow,
        }
    }
}

/// Data or a handoff crossing threads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimelineArrow {
    pub kind: ArrowKind,
    /// A bar's or a commit's id.
    pub from: String,
    /// A bar's id.
    pub to: String,
    /// Such as `views 28,37 window w2 via store`, `waits: T1 → T2`.
    pub label: String,
    /// The same in a few words, such as `via store ×2 views`.
    pub short: String,
    /// The views a `via store` arrow carries; empty otherwise.
    pub views: Vec<PhysicalASAPNodeId>,
}

/// What a note says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoteKind {
    /// How a run's copies split the data.
    Split,
    /// Where a run's copies' outputs go (the merge point).
    Merge,
    /// A range request: its range, step and steps in flight.
    Range,
    /// The sub-DAG each copy of a range request's steps computes.
    SubDag,
}

impl NoteKind {
    /// Every note kind, for the legend contract.
    pub const ALL: [NoteKind; 4] = [
        NoteKind::Split,
        NoteKind::Merge,
        NoteKind::Range,
        NoteKind::SubDag,
    ];

    /// Its legend entry (its text color).
    pub fn legend(self) -> LegendKey {
        match self {
            NoteKind::Split | NoteKind::SubDag => LegendKey::Copies,
            NoteKind::Merge => LegendKey::MergePoint,
            NoteKind::Range => LegendKey::QueryArrival,
        }
    }
}

/// Where a note's text sits between `at` and `until`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoteAnchor {
    /// Starting at `at`.
    Start,
    /// Ending at `until`.
    End,
}

/// A line of text above a lane, in its gutter: how data is split, where it
/// goes, a range request's shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimelineNote {
    pub kind: NoteKind,
    pub task: String,
    pub lane: usize,
    /// Its row among the lane's notes, 0 the top.
    pub row: u32,
    /// Drawn under the lane (a range request's notes, under its last
    /// lane, where no line crosses) instead of in the gutter above it.
    pub below: bool,
    /// The span the text may take, in ticks.
    pub at: u32,
    pub until: u32,
    pub anchor: NoteAnchor,
    /// The text, longest first: the page draws the longest that fits, and
    /// shows the first in the details.
    pub texts: Vec<String>,
}

/// The marks the timeline draws besides bars and arrows, each with a legend
/// entry.
pub const MARKS: [LegendKey; 5] = [
    LegendKey::WindowClose,
    LegendKey::Commit,
    LegendKey::Copies,
    LegendKey::Folded,
    LegendKey::QueryArrival,
];

/// A bar before its threads are mapped to lanes.
struct Placed {
    pool: ThreadPool,
    first: u32,
    last: u32,
    bar: TimelineBar,
}

struct PlacedCommit {
    pool: ThreadPool,
    /// The close (1-based) whose window it commits.
    close: u32,
    first: u32,
    last: u32,
    tick: CommitTick,
}

/// A note on the lane of `pool`'s `thread`.
struct PlacedNote {
    pool: ThreadPool,
    thread: u32,
    note: TimelineNote,
}

#[derive(Default)]
struct Builder {
    bars: Vec<Placed>,
    commits: Vec<PlacedCommit>,
    arrows: Vec<TimelineArrow>,
    notes: Vec<PlacedNote>,
    /// A run's split and merge, by (task, start, track) of its copy 0.
    groups: HashMap<(String, u32, u32), (String, String)>,
}

impl Builder {
    fn bar(&mut self, pool: ThreadPool, thread: u32, bar: TimelineBar) {
        self.bars.push(Placed {
            pool,
            first: thread,
            last: thread,
            bar,
        });
    }

    fn end_of(&self, id: &str) -> u32 {
        self.bars
            .iter()
            .find(|p| p.bar.id == id)
            .map_or(0, |p| p.bar.end)
    }

    #[allow(clippy::too_many_arguments)]
    fn note(
        &mut self,
        pool: ThreadPool,
        thread: u32,
        kind: NoteKind,
        task: &str,
        row: u32,
        (at, until): (u32, u32),
        anchor: NoteAnchor,
        texts: Vec<String>,
    ) {
        self.notes.push(PlacedNote {
            pool,
            thread,
            note: TimelineNote {
                kind,
                task: task.to_string(),
                lane: 0,
                row,
                below: false,
                at,
                until,
                anchor,
                texts,
            },
        });
    }

    fn arrow(&mut self, kind: ArrowKind, from: String, to: String, label: String, short: String) {
        self.arrows.push(TimelineArrow {
            kind,
            from,
            to,
            label,
            short,
            views: Vec::new(),
        });
    }
}

fn bar(task: &TaskView, kind: BarKind, start: u32, end: u32) -> TimelineBar {
    TimelineBar {
        id: String::new(),
        task: task.id.clone(),
        kind,
        lane: 0,
        lanes: 1,
        track: 0,
        start,
        end,
        window: None,
        copy: None,
        data: task.data_parallelism,
        reads_all: None,
        slice: None,
        label: String::new(),
        short: task.id.clone(),
    }
}

/// The copies of `task`'s run.
fn copies_of(task: &TaskView) -> u32 {
    match task.data_parallelism {
        DataParallelismView::BySeries { copies } => copies.max(1),
        _ => 1,
    }
}

/// `views` as `view 14` or `views 1,7`.
fn views_text(views: &[PhysicalASAPNodeId]) -> String {
    let ids: Vec<String> = views.iter().map(ToString::to_string).collect();
    match ids.len() {
        1 => format!("view {}", ids[0]),
        _ => format!("views {}", ids.join(",")),
    }
}

/// A series-split run's split and merge sentences, and the split note's and
/// merge note's texts (longest first).
struct SeriesGroup {
    split: String,
    merge: String,
    split_texts: Vec<String>,
    merge_texts: Vec<String>,
}

fn series_group(task: &TaskView, copies: u32) -> SeriesGroup {
    let rule = match merge_rules(task) {
        rule if rule.is_empty() => "concatenate".to_string(),
        rule => rule,
    };
    let views = views_text(&task.outputs);
    let (split, split_texts) = if task.built == Some(BuiltView::WhenWindowCloses) {
        let split = format!(
            "split by series_id % {copies}: each copy reads all samples of the window, keeps its own series"
        );
        let id = &task.id;
        let texts = vec![
            format!("{id} {split}"),
            format!("{id} split by series_id % {copies}: each copy reads all, keeps 1/{copies}"),
            format!("{id} split by series_id % {copies}"),
            format!("{id} split: series_id % {copies}"),
            format!("{id}: series_id % {copies}"),
            format!("{id} %{copies}"),
        ];
        (split, texts)
    } else {
        let split = format!("split by series_id % {copies}: each sample goes to one ingest thread");
        let id = &task.id;
        let texts = vec![
            format!("{id} {split}"),
            format!("{id} split by series_id % {copies}"),
            format!("{id} split: series_id % {copies}"),
            format!("{id}: series_id % {copies}"),
            format!("{id} %{copies}"),
        ];
        (split, texts)
    };
    let merge = format!("{rule} at window close into {views}");
    let id = &task.id;
    let merge_texts = vec![
        format!("{id} ⇒ {merge}"),
        format!("{id} ⇒ {rule} into {views}"),
        format!("{id} ⇒ {views}"),
        format!("{id} ⇒"),
    ];
    SeriesGroup {
        split,
        merge,
        split_texts,
        merge_texts,
    }
}

/// The timeline of a view's lanes, tasks and edges.
pub(super) fn timeline(
    queries: &[QueryView],
    ingest: &IngestLane,
    query: &QueryLane,
    edges: &[super::EdgeView],
    nodes: &[NodeView],
) -> TimelineView {
    let window_ms = ingest
        .tasks
        .iter()
        .filter_map(|task| task.refresh_ms)
        .filter(|&ms| ms > 0)
        .min()
        .unwrap_or(60_000);
    // No ingest task: no window to draw, the queries come first.
    let drawn = if ingest.tasks.is_empty() { 0 } else { WINDOWS };
    let last_close = drawn * WINDOW;
    // Every window closes at the last close; a task of refresh `r` also at
    // the closes a multiple of `r` before it.
    let closes_at = |task: &TaskView, close: u32| match task.refresh_ms {
        Some(r) if r > window_ms => (u64::from(WINDOWS - close) * window_ms).is_multiple_of(r),
        _ => true,
    };
    // A task's window ending at close `close` (1-based, may be past the
    // drawn ones), such as `w1`, or `5m ending with w2` for a wider one.
    let window_name = |task: &TaskView, close: u32| match task.refresh_ms {
        Some(r) if r > window_ms => format!("{} ending with w{}", duration(r), close - 1),
        _ => format!("w{}", close - 1),
    };
    let mut b = Builder::default();

    // ── Built as samples arrive, and by the collector: whole windows ────
    let mut shard_tracks = 0;
    let mut source_tracks = 0;
    for task in &ingest.tasks {
        let (pool, kind, track) = match task.built {
            Some(BuiltView::AsSamplesArrive) => {
                shard_tracks += 1;
                (
                    ThreadPool::IngestShards,
                    BarKind::AsSamplesArrive,
                    shard_tracks - 1,
                )
            }
            Some(BuiltView::BySource) => {
                source_tracks += 1;
                (ThreadPool::Source, BarKind::BySource, source_tracks - 1)
            }
            _ => continue,
        };
        let copies = copies_of(task);
        let group = series_group(task, copies);
        let mut start = 0;
        // The closing windows, then the open one after the last close
        // (its end is set once the axis's end is known).
        let closes: Vec<u32> = (1..=WINDOWS).filter(|&c| closes_at(task, c)).collect();
        for (i, &close) in closes.iter().chain(std::iter::once(&0)).enumerate() {
            let open = i == closes.len();
            let (end, window, key) = if open {
                (u32::MAX, format!("w{WINDOWS}"), format!("w{WINDOWS}"))
            } else {
                (
                    close * WINDOW,
                    window_name(task, close),
                    format!("w{}", close - 1),
                )
            };
            for copy in 0..copies {
                let mut bar = bar(task, kind, start, end);
                bar.id = format!("{}@{key}#{copy}", task.id);
                bar.track = track;
                bar.window = Some(window.clone());
                let what = match kind {
                    BarKind::BySource => "built by the collector",
                    _ => "append + update",
                };
                if copies > 1 {
                    bar.label = format!(
                        "{} copy {copy} · series_id % {copies} = {copy} · {window} · {what}",
                        task.id
                    );
                    bar.short = format!("{} %{copies}={copy}", task.id);
                    bar.slice = Some(format!(
                        "owns series_id % {copies} = {copy}: each sample goes to ingest thread series_id % {copies}"
                    ));
                    bar.copy = Some(CopyView {
                        first: copy,
                        last: copy,
                        of: copies,
                        by: CopyBy::Series,
                    });
                } else {
                    bar.label = format!("{} · {window} · {what}", task.id);
                }
                b.bar(pool, copy, bar);
            }
            if copies > 1 {
                b.groups.insert(
                    (task.id.clone(), start, track),
                    (group.split.clone(), group.merge.clone()),
                );
            }
            if !open {
                b.commits.push(PlacedCommit {
                    pool,
                    close,
                    first: 0,
                    last: copies - 1,
                    tick: CommitTick {
                        id: format!("{}@{key}", task.id),
                        task: task.id.clone(),
                        window: window.clone(),
                        at: end,
                        first_lane: 0,
                        last_lane: 0,
                        track,
                        views: task.outputs.clone(),
                    },
                });
            }
            start = end;
        }
        // The split once, in the first window; the merge at the second
        // window's close (or under the split when one window closes).
        if copies > 1 {
            let first_end = closes.first().map_or(u32::MAX, |&c| c * WINDOW);
            b.note(
                pool,
                0,
                NoteKind::Split,
                &task.id,
                0,
                (0, first_end),
                NoteAnchor::Start,
                group.split_texts.clone(),
            );
            let (span, row) = match closes.get(1) {
                Some(&second) => ((first_end, second * WINDOW), 0),
                None => ((0, first_end), 1),
            };
            b.note(
                pool,
                0,
                NoteKind::Merge,
                &task.id,
                row,
                span,
                NoteAnchor::End,
                group.merge_texts.clone(),
            );
        }
    }

    // ── Built when the window closes: after each close ───────────────────
    let workers = ingest.close_time_workers.max(1);
    let mut free = vec![0u32; workers as usize];
    // A task with one window at a time: its thread and its last run.
    let mut pinned: BTreeMap<&str, (u32, String, u32)> = BTreeMap::new();
    // A split task's runs: (close, start, end), for its notes.
    let mut split_runs: BTreeMap<&str, Vec<(u32, u32, u32)>> = BTreeMap::new();
    for close in 1..=WINDOWS {
        for task in &ingest.tasks {
            if task.built != Some(BuiltView::WhenWindowCloses) || !closes_at(task, close) {
                continue;
            }
            let window = window_name(task, close);
            let key = format!("w{}", close - 1);
            let mut ready = close * WINDOW + COMMIT_GAP;
            let mut waits = Vec::new();
            for producer in &task.waits_for {
                // The producer's latest commit up to this close.
                if let Some(commit) = b
                    .commits
                    .iter()
                    .filter(|c| c.tick.task == *producer && c.close <= close)
                    .max_by_key(|c| (c.close, c.tick.at))
                {
                    ready = ready.max(commit.tick.at + WAIT_GAP);
                    waits.push(commit.tick.id.clone());
                }
            }
            let copies = copies_of(task).min(workers);
            let threads: Vec<u32> = if copies > 1 {
                (0..copies).collect()
            } else if let Some((thread, _, _)) = pinned.get(task.id.as_str()) {
                vec![*thread]
            } else {
                // The lowest thread free when it is ready, else the first free.
                let thread = (0..workers)
                    .find(|&t| free[t as usize] <= ready)
                    .unwrap_or_else(|| (0..workers).min_by_key(|&t| free[t as usize]).unwrap());
                vec![thread]
            };
            let previous = pinned.get(task.id.as_str()).map(|(_, id, _)| id.clone());
            let start = threads
                .iter()
                .map(|&t| free[t as usize])
                .chain([ready])
                .chain(previous.as_deref().map(|id| b.end_of(id)))
                .max()
                .unwrap_or(ready);
            let end = start + CLOSE_RUN;
            let reads_all = task.nodes.iter().find_map(|p| p.reads_all);
            for (copy, &thread) in threads.iter().enumerate() {
                let copy = copy as u32;
                let mut bar = bar(task, BarKind::WhenWindowCloses, start, end);
                bar.id = format!("{}@{key}#{copy}", task.id);
                bar.window = Some(window.clone());
                bar.reads_all = reads_all;
                if copies > 1 {
                    let keeps = format!("series_id % {copies} = {copy}");
                    bar.label = match reads_all {
                        Some(_) => format!(
                            "{} copy {copy} · keeps {keeps} · {window} · reads all samples",
                            task.id
                        ),
                        None => format!("{} copy {copy} · {keeps} · {window}", task.id),
                    };
                    bar.short = format!("{} %{copies}={copy}", task.id);
                    bar.slice = Some(match reads_all {
                        Some(_) => format!("reads all samples of the window, keeps {keeps}"),
                        None => format!("owns {keeps}"),
                    });
                    bar.copy = Some(CopyView {
                        first: copy,
                        last: copy,
                        of: copies,
                        by: CopyBy::Series,
                    });
                } else {
                    bar.label = format!("{} · {window}", task.id);
                    if task.one_window_at_a_time {
                        bar.label.push_str(" · one window at a time");
                    }
                }
                b.bar(ThreadPool::CloseTimeWorkers, thread, bar);
                free[thread as usize] = end;
            }
            if copies > 1 {
                let group = series_group(task, copies);
                b.groups
                    .insert((task.id.clone(), start, 0), (group.split, group.merge));
                split_runs
                    .entry(&task.id)
                    .or_default()
                    .push((close, start, end));
            }
            let first_bar = format!("{}@{key}#0", task.id);
            for from in waits {
                let producer = from.split('@').next().unwrap_or_default().to_string();
                b.arrow(
                    ArrowKind::Waits,
                    from,
                    first_bar.clone(),
                    format!("waits: {producer} → {}", task.id),
                    format!("waits: {producer} → {}", task.id),
                );
            }
            if task.one_window_at_a_time {
                if let Some(previous) = previous {
                    b.arrow(
                        ArrowKind::NextWindow,
                        previous,
                        first_bar.clone(),
                        format!("{}: its next window after this one, same thread", task.id),
                        "next window".to_string(),
                    );
                }
                pinned.insert(&task.id, (threads[0], first_bar, close));
            }
            b.commits.push(PlacedCommit {
                pool: ThreadPool::CloseTimeWorkers,
                close,
                first: *threads.iter().min().unwrap(),
                last: *threads.iter().max().unwrap(),
                tick: CommitTick {
                    id: format!("{}@{key}", task.id),
                    task: task.id.clone(),
                    window,
                    at: end,
                    first_lane: 0,
                    last_lane: 0,
                    track: 0,
                    views: task.outputs.clone(),
                },
            });
        }
    }
    // Each split close-time task's notes: the split by its first run, the
    // merge after its second (or under the split).
    for (id, runs) in &split_runs {
        let task = ingest.tasks.iter().find(|t| t.id == *id).unwrap();
        let group = series_group(task, copies_of(task).min(workers));
        let next_close = |close: u32| (close + 1) * WINDOW;
        let (close, start, _) = runs[0];
        b.note(
            ThreadPool::CloseTimeWorkers,
            0,
            NoteKind::Split,
            id,
            0,
            (start, next_close(close)),
            NoteAnchor::Start,
            group.split_texts,
        );
        // Over the second run's gutter and on to the next close.
        let (span, row) = match runs.get(1) {
            Some(&(close, start, _)) => ((start, next_close(close)), 0),
            None => ((runs[0].2, next_close(close)), 1),
        };
        b.note(
            ThreadPool::CloseTimeWorkers,
            0,
            NoteKind::Merge,
            id,
            row,
            span,
            NoteAnchor::Start,
            group.merge_texts,
        );
    }
    let ingest_done = b
        .bars
        .iter()
        .map(|p| p.bar.end)
        .filter(|&end| end != u32::MAX)
        .chain(b.commits.iter().map(|c| c.tick.at))
        .chain([last_close])
        .max()
        .unwrap_or(last_close);
    // A task with one window at a time: its next window, after its last
    // drawn one finishes, on the same thread.
    for task in &ingest.tasks {
        let Some((thread, previous, close)) = pinned.get(task.id.as_str()).cloned() else {
            continue;
        };
        // Its next window is `refresh` later than the last drawn one; named
        // by that, not by a window index (a refresh need not be a multiple
        // of the drawn window).
        let previous_window = window_name(task, close);
        let window = format!(
            "next {} window",
            duration(task.refresh_ms.unwrap_or(window_ms))
        );
        let id = format!("{}@next#0", task.id);
        let start = free[thread as usize].max(b.end_of(&previous)) + WAIT_GAP;
        let mut run = bar(task, BarKind::NextWindowRun, start, start + CLOSE_RUN);
        run.id = id.clone();
        run.window = Some(window.clone());
        run.label = format!(
            "{} · {window} · after {} {previous_window} finishes, same thread",
            task.id, task.id
        );
        run.short = format!("{} next", task.id);
        b.bar(ThreadPool::CloseTimeWorkers, thread, run);
        free[thread as usize] = start + CLOSE_RUN;
        b.arrow(
            ArrowKind::NextWindow,
            previous,
            id,
            format!(
                "{}: one window at a time: its {window} runs after {previous_window}, on the same thread",
                task.id
            ),
            "next window".to_string(),
        );
    }

    // ── Queries: one evaluation each ─────────────────────────────────────
    let arrive = ingest_done + QUERY_GAP;
    let mut arrivals = Vec::new();
    let tasks = &query.tasks;
    let index_of: HashMap<&str, usize> = tasks
        .iter()
        .enumerate()
        .map(|(i, t)| (t.id.as_str(), i))
        .collect();
    let roots: Vec<usize> = (0..tasks.len()).filter(|&i| !tasks[i].shared).collect();
    let answers = |task: &TaskView| -> Vec<String> {
        queries
            .iter()
            .filter(|q| task.outputs.contains(&q.root))
            .map(|q| q.name.clone())
            .collect()
    };
    if !tasks.is_empty() {
        let names: Vec<String> = roots.iter().flat_map(|&i| answers(&tasks[i])).collect();
        arrivals.push(QueryArrival {
            at: arrive,
            label: match names.len() {
                0..=3 => format!("{} arrive", names.join(", ")),
                n => format!("{n} queries arrive"),
            },
        });
    }
    // Each run on its own worker; a shared task computed inline by the
    // first run that needs it, the other runs waiting for it.
    let query_workers = query.workers.max(1);
    let mut qfree = vec![0u32; query_workers as usize];
    let mut computed: HashMap<usize, (u32, String)> = HashMap::new();
    let deps = |i: usize| -> Vec<usize> {
        let mut all = BTreeSet::new();
        let mut pending = vec![i];
        while let Some(t) = pending.pop() {
            for id in &tasks[t].waits_for {
                if let Some(&d) = index_of.get(id.as_str()) {
                    if all.insert(d) {
                        pending.push(d);
                    }
                }
            }
        }
        all.into_iter().collect()
    };
    // Roots, then any shared task no root reads.
    let mut order: Vec<usize> = roots.clone();
    order.extend((0..tasks.len()).filter(|i| tasks[*i].shared));
    for &root in &order {
        if computed.contains_key(&root) {
            continue;
        }
        let thread = (0..query_workers)
            .find(|&t| qfree[t as usize] <= arrive)
            .unwrap_or_else(|| {
                (0..query_workers)
                    .min_by_key(|&t| qfree[t as usize])
                    .unwrap()
            });
        let mut cursor = arrive.max(qfree[thread as usize]);
        let mut items: Vec<usize> = deps(root)
            .into_iter()
            .filter(|d| !computed.contains_key(d))
            .collect();
        items.push(root);
        for item in items {
            let task = &tasks[item];
            let mut ready = cursor;
            let mut waits = Vec::new();
            for id in &task.waits_for {
                let Some(&(dep_thread, ref dep_bar)) =
                    index_of.get(id.as_str()).and_then(|d| computed.get(d))
                else {
                    continue;
                };
                if dep_thread != thread {
                    ready = ready.max(b.end_of(dep_bar) + WAIT_GAP);
                    waits.push((dep_bar.clone(), tasks[index_of[id.as_str()]].outputs[0]));
                }
            }
            let id = format!("{}@eval", task.id);
            if ready > cursor {
                let mut wait = bar(task, BarKind::Waiting, cursor, ready);
                let on: Vec<String> = waits
                    .iter()
                    .map(|(bar, _)| bar.split('@').next().unwrap_or_default().to_string())
                    .collect();
                wait.id = format!("{id}#wait");
                wait.data = DataParallelismView::None;
                wait.label = format!("{} waits for {}", task.id, on.join(", "));
                wait.short = "wait".to_string();
                b.bar(ThreadPool::QueryWorkers, thread, wait);
            }
            let kind = if task.shared {
                BarKind::SharedRun
            } else {
                BarKind::QueryRun
            };
            let mut run = bar(task, kind, ready, ready + QUERY_RUN);
            run.id = id.clone();
            run.data = DataParallelismView::None;
            run.label = if task.shared {
                format!(
                    "{} · node {} · computed once for all queries that read it",
                    task.id, task.outputs[0]
                )
            } else {
                format!("{} · {}", task.id, answers(task).join(", "))
            };
            b.bar(ThreadPool::QueryWorkers, thread, run);
            for (from, node) in waits {
                b.arrow(
                    ArrowKind::Waits,
                    from,
                    id.clone(),
                    format!("shared result of node {node}"),
                    format!("shared result of node {node}"),
                );
            }
            cursor = ready + QUERY_RUN;
            computed.insert(item, (thread, id));
        }
        qfree[thread as usize] = cursor;
    }
    // Stored views each run reads, from the commit that wrote the window:
    // one arrow per producing task.
    let mut reads: BTreeMap<(String, String), Vec<PhysicalASAPNodeId>> = BTreeMap::new();
    for edge in edges.iter().filter(|e| e.kind == EdgeKind::ViaStore) {
        let views = reads
            .entry((edge.to.task.clone(), edge.from.task.clone()))
            .or_default();
        if !views.contains(&edge.from.node) {
            views.push(edge.from.node);
        }
    }
    for ((reader, producer), views) in reads {
        let to = format!("{reader}@eval");
        let start = b
            .bars
            .iter()
            .find(|p| p.bar.id == to)
            .map_or(arrive, |p| p.bar.start);
        let Some(commit) = b
            .commits
            .iter()
            .filter(|c| c.tick.task == producer && c.tick.at <= start)
            .max_by_key(|c| c.tick.at)
        else {
            continue;
        };
        let short = match views.len() {
            1 => format!("via store: view {}", views[0]),
            n => format!("via store ×{n} views"),
        };
        b.arrows.push(TimelineArrow {
            kind: ArrowKind::ViaStore,
            from: commit.tick.id.clone(),
            to,
            label: format!(
                "{} window {} via store (from {producer})",
                views_text(&views),
                commit.tick.window
            ),
            short,
            views,
        });
    }

    // ── A range request: steps in flight, the rest queued ────────────────
    let steps = query.range_steps_in_flight.min(query_workers);
    let mut range_end = 0;
    if let (true, Some(&root)) = (steps > 1, roots.first()) {
        let task = &tasks[root];
        let name = answers(task).join(", ");
        let step = duration(window_ms);
        let at = b
            .bars
            .iter()
            .filter(|p| p.pool == ThreadPool::QueryWorkers)
            .map(|p| p.bar.end)
            .max()
            .unwrap_or(arrive)
            + QUERY_GAP;
        arrivals.push(QueryArrival {
            at,
            label: format!("range request of {name}"),
        });
        let inline: Vec<String> = deps(root).iter().map(|&d| tasks[d].id.clone()).collect();
        let t = |k: u32| format!("t = start + {k}·{step}");
        // The same for a bar's label: `t = start`, `t = start+1m`.
        let t_short = |k: u32| match k {
            0 => "t = start".to_string(),
            k => format!("t = start+{}", duration(window_ms * u64::from(k))),
        };
        for (wave, kind, start) in [
            ("steps", BarKind::RangeSteps, at),
            ("queued", BarKind::QueuedSteps, at + STEP_RUN),
        ] {
            for copy in 0..steps {
                let k = copy + if wave == "queued" { steps } else { 0 };
                let mut run = bar(task, kind, start, start + STEP_RUN);
                run.id = format!("{}@range-{wave}#{copy}", task.id);
                run.data = DataParallelismView::ByTime {
                    steps_in_flight: steps,
                };
                run.copy = Some(CopyView {
                    first: copy,
                    last: copy,
                    of: steps,
                    by: CopyBy::Time,
                });
                run.window = None;
                run.label = match wave {
                    "steps" => format!("{} ({name}) step {} · {}", task.id, k + 1, t_short(k)),
                    _ => format!("{} step {} · queued · {}", task.id, k + 1, t_short(k)),
                };
                run.short = format!("{} step {}", task.id, k + 1);
                run.slice = Some(format!(
                    "computes {name} at {}: one evaluation time of the range{}",
                    t(k),
                    if inline.is_empty() {
                        String::new()
                    } else {
                        format!(", computing {} at that time first", inline.join(", "))
                    }
                ));
                b.bar(ThreadPool::QueryWorkers, copy, run);
            }
        }
        let total = 2 * steps;
        let split = format!(
            "split by time: step k computes t = start + k·{step}, ≤{steps} at the same time"
        );
        let merge = format!("steps assembled into the range result of {name}");
        b.groups
            .insert((task.id.clone(), at, 0), (split.clone(), merge.clone()));
        b.groups
            .insert((task.id.clone(), at + STEP_RUN, 0), (split, merge.clone()));
        b.note(
            ThreadPool::QueryWorkers,
            steps - 1,
            NoteKind::Range,
            &task.id,
            0,
            (0, at + 2 * STEP_RUN),
            NoteAnchor::End,
            vec![
                format!("range request of {name}: [start, start + {}·{step}], step {step} → {total} steps, ≤{steps} at the same time", total - 1),
                format!("range [start, start + {}·{step}], step {step} → {total} steps, ≤{steps} at the same time", total - 1),
                format!("{total} steps of {step}, ≤{steps} at the same time"),
                format!("≤{steps} at the same time"),
            ],
        );
        // The sub-DAG each step computes, leaves first.
        let operator = |id: PhysicalASAPNodeId| {
            nodes
                .iter()
                .find(|n| n.id == id)
                .map_or("?", |n| n.operator.as_str())
        };
        let ops: Vec<&str> = task.nodes.iter().map(|p| operator(p.node)).collect();
        let head = format!("×{steps} copies of {}", task.id);
        // The shared tasks each step computes first, at its own time.
        let inline_note = match inline.is_empty() {
            true => String::new(),
            false => format!(" (+ {} at each step)", inline.join(", ")),
        };
        let mut texts = vec![format!("{head}: {}{inline_note}", ops.join(" → "))];
        if !inline_note.is_empty() {
            texts.push(format!("{head}: {}", ops.join(" → ")));
        }
        if ops.len() > 4 {
            texts.push(format!(
                "{head}: {} → … ({} nodes)",
                ops[..3].join(" → "),
                ops.len()
            ));
        }
        texts.push(format!("{head} ({} nodes)", ops.len()));
        texts.push(head);
        b.note(
            ThreadPool::QueryWorkers,
            steps - 1,
            NoteKind::SubDag,
            &task.id,
            1,
            (0, at + 2 * STEP_RUN),
            NoteAnchor::End,
            texts,
        );
        b.note(
            ThreadPool::QueryWorkers,
            steps - 1,
            NoteKind::Merge,
            &task.id,
            2,
            (0, at + 2 * STEP_RUN),
            NoteAnchor::End,
            vec![
                format!("⇒ {merge}"),
                "⇒ range result".to_string(),
                "⇒".to_string(),
            ],
        );
        for placed in b
            .notes
            .iter_mut()
            .filter(|n| n.note.task == task.id && n.pool == ThreadPool::QueryWorkers)
        {
            placed.note.below = true;
        }
        range_end = at + 2 * STEP_RUN;
    } else if let Some(&root) = roots.first() {
        // Why no range request is drawn.
        let why = if query_workers <= 1 {
            "1 query worker: a range request's steps run one at a time".to_string()
        } else {
            format!(
                "{} range step at a time: a range request's steps run one at a time",
                query.range_steps_in_flight
            )
        };
        b.note(
            ThreadPool::QueryWorkers,
            0,
            NoteKind::Range,
            &tasks[root].id,
            0,
            (arrive, u32::MAX),
            NoteAnchor::Start,
            vec![
                format!("no range request drawn: {why}"),
                "no range request drawn".to_string(),
            ],
        );
        if let Some(placed) = b.notes.last_mut() {
            placed.note.below = true;
        }
        range_end = arrive + QUERY_RUN + 200;
    }

    // ── Lanes: each pool's threads, the unneeded ones folded ─────────────
    let end = b
        .bars
        .iter()
        .map(|p| p.bar.end)
        .filter(|&e| e != u32::MAX)
        .chain(arrivals.iter().map(|a| a.at))
        .chain([range_end])
        .max()
        .unwrap_or(last_close)
        .max(if drawn > 0 {
            last_close + WINDOW / 2
        } else {
            0
        })
        + TAIL;
    let end = end.div_ceil(TICKS_PER_COLUMN) * TICKS_PER_COLUMN;
    for placed in &mut b.bars {
        if placed.bar.end == u32::MAX {
            placed.bar.end = end;
        }
    }
    let mut pools = vec![(ThreadPool::IngestShards, ingest.shards.max(1), shard_tracks)];
    if source_tracks > 0 {
        pools.push((ThreadPool::Source, 1, source_tracks));
    }
    pools.push((ThreadPool::CloseTimeWorkers, workers, 1));
    pools.push((ThreadPool::QueryWorkers, query_workers, 1));

    let mut lanes: Vec<TimelineLane> = Vec::new();
    // Each pool's first lane and threads shown one by one.
    let mut lane_of: BTreeMap<ThreadPool, (usize, u32, u32)> = BTreeMap::new();
    for &(pool, size, tracks) in &pools {
        let used: Vec<&Placed> = b.bars.iter().filter(|p| p.pool == pool).collect();
        // A run's copies past the first 2 fold when it has more than
        // SHOWN_ONE_BY_ONE; every other bar needs its own thread's lane.
        let needed = used
            .iter()
            .filter(|p| {
                p.bar
                    .copy
                    .is_none_or(|c| c.of <= SHOWN_ONE_BY_ONE || c.first < 2)
            })
            .map(|p| p.last + 1)
            .max()
            .unwrap_or(0);
        let shown = if used.is_empty() {
            0
        } else if size <= SHOWN_ONE_BY_ONE {
            size
        } else {
            needed.max(2).min(size)
        };
        let base = lanes.len();
        lane_of.insert(pool, (base, shown, size));
        for thread in 0..shown {
            lanes.push(TimelineLane {
                pool,
                first: thread,
                last: thread,
                pool_size: size,
                label: thread_label(pool, thread, thread),
                tracks: tracks.max(1),
            });
        }
        if shown < size {
            let mut label = thread_label(pool, shown, size - 1);
            if used.is_empty() {
                label.push_str(": idle");
            }
            lanes.push(TimelineLane {
                pool,
                first: shown,
                last: size - 1,
                pool_size: size,
                label,
                tracks: tracks.max(1),
            });
        }
    }
    let lane = |pool: ThreadPool, thread: u32| {
        let (base, shown, _) = lane_of[&pool];
        base + thread.min(shown) as usize
    };

    // Fold each run's copies past the first 2 into one bar over their lanes.
    let mut bars: Vec<TimelineBar> = Vec::new();
    let mut brackets: Vec<CopyBracket> = Vec::new();
    for placed in &b.bars {
        let mut bar = placed.bar.clone();
        bar.lane = lane(placed.pool, placed.first);
        if let Some(copy) = bar.copy {
            if copy.of > SHOWN_ONE_BY_ONE && copy.first >= 2 {
                if copy.first > 2 {
                    continue;
                }
                let last = lane(placed.pool, copy.of - 1);
                bar.lanes = last - bar.lane + 1;
                bar.copy = Some(CopyView {
                    last: copy.of - 1,
                    ..copy
                });
                let base = bar
                    .id
                    .rsplit_once('#')
                    .map_or(bar.id.as_str(), |(base, _)| base);
                bar.id = format!("{base}#2-{}", copy.of - 1);
                let (n, folded) = (copy.of, copy.of - 2);
                match bar.kind {
                    BarKind::RangeSteps | BarKind::QueuedSteps => {
                        let first = if bar.kind == BarKind::QueuedSteps {
                            n + 2
                        } else {
                            2
                        };
                        let last = first + folded - 1;
                        let step = duration(window_ms);
                        bar.label = format!(
                            "{} steps {}–{} (×{folded}) · t = start + {first}·{step} … {last}·{step}",
                            bar.task,
                            first + 1,
                            last + 1
                        );
                        bar.slice = Some(format!(
                            "computes t = start + {first}·{step} … start + {last}·{step}, one step per worker"
                        ));
                    }
                    _ => {
                        bar.label = format!(
                            "{} copies 2–{} (×{folded}) · series_id % {n} = 2 … {}",
                            bar.task,
                            n - 1,
                            n - 1
                        );
                        bar.slice = Some(format!(
                            "copies 2–{} own series_id % {n} = 2 … {}",
                            n - 1,
                            n - 1
                        ));
                    }
                }
                bar.short = format!("×{folded}");
            }
            if copy.first == 0 {
                let (split, merge) = b
                    .groups
                    .get(&(bar.task.clone(), bar.start, bar.track))
                    .cloned()
                    .unwrap_or_default();
                brackets.push(CopyBracket {
                    task: bar.task.clone(),
                    first_lane: bar.lane,
                    last_lane: lane(placed.pool, copy.of - 1),
                    track: bar.track,
                    start: bar.start,
                    split,
                    merge,
                });
            }
        }
        bars.push(bar);
    }
    let commits = b
        .commits
        .into_iter()
        .map(|placed| CommitTick {
            first_lane: lane(placed.pool, placed.first),
            last_lane: lane(placed.pool, placed.last),
            ..placed.tick
        })
        .collect();
    let notes = b
        .notes
        .into_iter()
        .map(|placed| TimelineNote {
            lane: lane(placed.pool, placed.thread),
            until: placed.note.until.min(end),
            ..placed.note
        })
        .collect();
    // Drop any arrow whose ends were folded away.
    let ids: BTreeSet<&str> = bars.iter().map(|bar| bar.id.as_str()).collect();
    let arrows = b
        .arrows
        .into_iter()
        .filter(|arrow| ids.contains(arrow.to.as_str()))
        .collect();

    let mut windows: Vec<WindowMark> = (0..drawn)
        .map(|w| WindowMark {
            name: format!("w{w}"),
            start: w * WINDOW,
            end: (w + 1) * WINDOW,
            closes: true,
        })
        .collect();
    if drawn > 0 {
        windows.push(WindowMark {
            name: format!("w{drawn}"),
            start: last_close,
            end,
            closes: false,
        });
    }

    TimelineView {
        window: duration(window_ms),
        windows,
        end,
        lanes,
        bars,
        commits,
        brackets,
        arrivals,
        arrows,
        notes,
    }
}

fn thread_label(pool: ThreadPool, first: u32, last: u32) -> String {
    let (one, many) = match pool {
        ThreadPool::IngestShards => ("ingest thread", "ingest threads"),
        ThreadPool::Source => ("collector", "collector"),
        ThreadPool::CloseTimeWorkers => ("precompute thread", "precompute threads"),
        ThreadPool::QueryWorkers => ("query thread", "query threads"),
    };
    match (pool, first == last) {
        (ThreadPool::Source, _) => "collector (outside)".to_string(),
        (_, true) => format!("{one} {first}"),
        _ => format!("{many} {first}–{last} (×{})", last - first + 1),
    }
}

impl TimelineView {
    /// The timeline as text: a chart, one row per lane and track (one
    /// column per 6 ticks), then how each run splits its data, each run,
    /// commit and arrow.
    ///
    /// In the chart, `[T0 %4=1]` is the copy of task `T0` owning
    /// `series_id % 4 = 1`, `~` a run waiting, `-` a queued run, `.` lanes
    /// a folded bar spans, `:` a window close.
    pub fn to_text(&self) -> String {
        let columns = (self.end / TICKS_PER_COLUMN) as usize;
        let col = |t: u32| (t / TICKS_PER_COLUMN) as usize;
        let head = self
            .lanes
            .iter()
            .map(|lane| lane.label.chars().count())
            .max()
            .unwrap_or(0)
            .max(20)
            + 2;
        let mut out = String::new();
        let w = &mut out;
        if self.windows.is_empty() {
            writeln!(
                w,
                "timeline: no view to compute, so no window. The order is meaningful; the lengths are not measured. 1 column = {TICKS_PER_COLUMN} units"
            )
            .unwrap();
        } else {
            writeln!(
                w,
                "timeline: windows of {} (the shortest of the plan); every window ends at the end of w{}. The order is meaningful; the lengths are not measured. 1 column = {TICKS_PER_COLUMN} units, 1 window = {} columns",
                self.window,
                WINDOWS - 1,
                WINDOW / TICKS_PER_COLUMN
            )
            .unwrap();
        }
        // Window names, then close lines and arrivals.
        let mut names = vec![' '; columns + 1];
        let mut events = vec![' '; columns + 1];
        for window in &self.windows {
            put(&mut names, col(window.start) + 1, &window.name);
            if window.closes {
                events[col(window.end)] = '|';
            }
        }
        for arrival in &self.arrivals {
            events[col(arrival.at)] = 'v';
        }
        let line = format!("{:head$}{}", "", trim(&names));
        if !line.trim().is_empty() {
            writeln!(w, "{}", line.trim_end()).unwrap();
        }
        let line = format!("{:head$}{}", "ends |, queries v", trim(&events));
        writeln!(w, "{}", line.trim_end()).unwrap();
        for (index, lane) in self.lanes.iter().enumerate() {
            for track in 0..lane.tracks {
                let mut row = vec![' '; columns + 1];
                for window in self.windows.iter().filter(|w| w.closes) {
                    row[col(window.end)] = ':';
                }
                for bar in self
                    .bars
                    .iter()
                    .filter(|b| b.track == track && (b.lane..b.lane + b.lanes).contains(&index))
                {
                    let (from, to) = (col(bar.start), col(bar.end).max(col(bar.start) + 1));
                    let width = to - from;
                    let cells: Vec<char> = if bar.lane != index {
                        vec!['.'; width]
                    } else if bar.kind == BarKind::Waiting {
                        vec!['~'; width]
                    } else {
                        let fill = match bar.kind {
                            BarKind::QueuedSteps | BarKind::NextWindowRun => '-',
                            _ if bar.lanes > 1 => '.',
                            _ => '=',
                        };
                        let mut cells = vec![fill; width];
                        if width >= 2 {
                            cells[0] = '[';
                            cells[width - 1] = ']';
                            for (i, c) in bar.short.chars().take(width - 2).enumerate() {
                                cells[i + 1] = c;
                            }
                        } else {
                            cells[0] = '|';
                        }
                        cells
                    };
                    row[from..to].copy_from_slice(&cells);
                }
                let label = if track == 0 { lane.label.as_str() } else { "" };
                let line = format!("{label:head$}{}", trim(&row));
                writeln!(w, "{}", line.trim_end()).unwrap();
            }
        }
        writeln!(w, "\nhow tasks are split into copies:").unwrap();
        let mut seen = BTreeSet::new();
        let mut any = false;
        for bracket in &self.brackets {
            if !seen.insert(&bracket.task) {
                continue;
            }
            any = true;
            writeln!(
                w,
                "  {}: {}; ⇒ {}",
                bracket.task, bracket.split, bracket.merge
            )
            .unwrap();
        }
        if !any {
            writeln!(w, "  none: every task runs as one copy").unwrap();
        }
        writeln!(w, "\nwhat runs (start-end, in units):").unwrap();
        let mut bars: Vec<&TimelineBar> = self.bars.iter().collect();
        bars.sort_by_key(|bar| (bar.start, bar.lane, bar.track));
        for bar in bars {
            if bar.copy.is_some_and(|c| c.first > 0) {
                continue;
            }
            let lanes = if bar.lanes > 1 || self.bracket_of(bar).is_some() {
                let last = self
                    .bracket_of(bar)
                    .map_or(bar.lane + bar.lanes - 1, |b| b.last_lane);
                format!(
                    "{} .. {}",
                    self.lanes[bar.lane].label, self.lanes[last].label
                )
            } else {
                self.lanes[bar.lane].label.clone()
            };
            let copies = match bar.copy {
                Some(CopyView {
                    of,
                    by: CopyBy::Series,
                    ..
                }) => format!(" [×{of}: copy k owns series_id % {of} = k]"),
                Some(CopyView {
                    of,
                    by: CopyBy::Time,
                    ..
                }) => format!(" [×{of} by time: step k computes t = start + k·step]"),
                None => String::new(),
            };
            writeln!(
                w,
                "  {:>3}-{:<3} {lanes}: {}{copies}",
                bar.start, bar.end, bar.label
            )
            .unwrap();
        }
        writeln!(w, "\nviews stored:").unwrap();
        if self.commits.is_empty() {
            writeln!(w, "  none").unwrap();
        }
        let mut commits: Vec<&CommitTick> = self.commits.iter().collect();
        commits.sort_by_key(|commit| (commit.at, commit.first_lane));
        for commit in commits {
            writeln!(
                w,
                "  {:>3} {} {} writes {}",
                commit.at,
                commit.task,
                commit.window,
                views_text(&commit.views)
            )
            .unwrap();
        }
        writeln!(w, "\nqueries arrive:").unwrap();
        for arrival in &self.arrivals {
            writeln!(w, "  {:>3} {}", arrival.at, arrival.label).unwrap();
        }
        writeln!(w, "\nnotes:").unwrap();
        if self.notes.is_empty() {
            writeln!(w, "  none").unwrap();
        }
        for note in &self.notes {
            writeln!(
                w,
                "  {} {} {}..{}: {}",
                self.lanes[note.lane].label,
                note.task,
                note.at,
                note.until,
                note.texts.first().map_or("", String::as_str)
            )
            .unwrap();
        }
        writeln!(w, "\narrows:").unwrap();
        if self.arrows.is_empty() {
            writeln!(w, "  none").unwrap();
        }
        for arrow in &self.arrows {
            let kind = match arrow.kind {
                ArrowKind::Waits => "==waits==>",
                ArrowKind::ViaStore => ": via store :>",
                ArrowKind::NextWindow => "--next window-->",
            };
            writeln!(w, "  {} {kind} {}: {}", arrow.from, arrow.to, arrow.label).unwrap();
        }
        out
    }

    fn bracket_of(&self, bar: &TimelineBar) -> Option<&CopyBracket> {
        self.brackets.iter().find(|b| {
            b.task == bar.task
                && b.first_lane == bar.lane
                && b.start == bar.start
                && b.track == bar.track
        })
    }
}

fn put(row: &mut [char], at: usize, text: &str) {
    for (i, c) in text.chars().enumerate() {
        if let Some(cell) = row.get_mut(at + i) {
            *cell = c;
        }
    }
}

fn trim(row: &[char]) -> String {
    row.iter().collect::<String>().trim_end().to_string()
}
