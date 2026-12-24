# Design: tiered view storage (hot windows in the heap, cold windows in files)

> **Paths.** This document predates the folder moves of
> `docs/design/repo-layout.md` and keeps its original paths: `data_plane/` is
> now `bins/asapdb-server/` (its tests in `integration-tests/`), `control_plane/` is `crates/core/planner/` (its executable in `bins/asapdb-cli/`),
> `examples/*_bench.rs` are in `crates/benchmarks/micro/` (`remote_write_load.rs`
> is in `examples/examples/`), the workloads in `examples/` are in
> `docs/examples/`, `scripts/profile.sh` and `scripts/tiered_views_cgroup.sh`
> are in `crates/benchmarks/scripts/`, and `bench/demo/` is split into `eval/`,
> `eval/demo/` and `deployment/monitoring/`. The data plane's sources are
> split into crates: `src/{ingestion,push}.rs` and the ingest and
> precompute threads of `src/engine.rs` are in `crates/core/data-plane/ingest-engine/`,
> `src/{query,result_cache}.rs` and the query workers in `crates/core/data-plane/query-engine/`,
> and the stores, persistence and the persist threads in `crates/core/data-plane/storage-engine/`.

## Audience and context

This document is for developers and architects of the backend data plane.
It extends [the data plane demo design](data-plane-demo.md) ("the demo
design") and is independent of
[parallel precompute](parallel-precompute.md): that one changes how a
window's views are computed, and this one changes where a committed window
is kept and how a query reads it.

In the demo design:

- the precompute committer appends each refreshed window's rows to the
  materialized view store (`ViewStore`), as decoded Arrow batches whose
  summary columns hold one `Arc<dyn AggregateCore>` per row, and keeps
  them for the view's `retention_ms`;
- persist threads write the same rows, encoded, to one append-only file
  per refresh group (`persist.rs`), for recovery only: no query ever reads
  the files.

Terms used here:

- **Window**: one view's rows for one `(start, end]`; the unit
  `ViewStore` appends, reads and drops. (The demo design's raw *panes*
  are unrelated and are not tiered here.)
- **Hot window**: decoded batches in the heap, read without copying.
- **Cold window**: only its encoded bytes in a file, read through the OS
  page cache and decoded on read.
- **Window cache**: the bounded set of decoded windows shared by every
  query (the hot tier).

## Problem and why now

At 10k series and 1 sample/s, the data plane's RSS is larger than
VictoriaMetrics':

| Workload (10k series), comparison runs | ASAP steady RSS | VictoriaMetrics steady RSS |
| --- | --- | --- |
| dashboard-heavy | 6.7 GB | 3.7 GB |
| typical-dashboard | 4.1 GB | 0.5 GB |

An in-process run of the dashboard plan alone (see
[Measured expectations](#measured-expectations)) holds 3.9 GB, about
3.1 GB of it view windows, while the same windows take 1.46 GB in its view
files.

The two engines hold different things:

- **VictoriaMetrics** keeps compressed raw samples (about 1–2 B each) in
  files and reads them through the page cache. Its caches shrink under
  memory pressure, and the kernel reclaims clean file pages.
- **The data plane** keeps every view window decoded in the heap until
  retention drops it. A 15 s window at 1 sample/s summarizes 15 samples,
  yet a decoded KLL state takes about 0.96 KB and a DDSketch state
  1.2–1.5 KB (from the memory investigation of the dashboard runs). The
  view files hold the same windows in compact form, but nothing reads
  them while running.

Experiments now run both engines in cgroups with the same `memory.max`,
which counts page cache as well as anonymous memory. Under that limit
VictoriaMetrics slows down (its page cache is reclaimed) while the data
plane is killed (its heap cannot be reclaimed). The data plane needs a
way to hold windows that it can give back under pressure.

## Goals and non-goals

Goals:

- Windows that recent evaluations did not read live only in files and are
  read through the page cache; the heap holds a bounded set of decoded
  windows.
- Under a cgroup `memory.max`, the data plane is never OOM-killed because
  of view windows: their memory is either a bounded cache or reclaimable
  page cache.
- The persistence files and the cold tier are the same files: each window
  is encoded and written once.
- Answers are identical with tiering on and off.
- A restart reads the same files and does not decode them all up front.
- Disk use is bounded by retention (today the files grow without
  trimming).

Non-goals (v1):

- Tiering raw panes (only open windows and query-time `Scan` lookbacks
  hold raw samples).
- Tiering query-time results or the result cache (both are already
  bounded by bytes).
- Compressing the encoded states further (general-purpose compression,
  columnar re-encoding); measured below as a follow-up.
- The Planner choosing placement per view. The requirements are listed in
  [What the Planner cost model would need](#what-the-planner-cost-model-would-need).
- Shrinking the decoded states themselves (compact sealed KLL, shared
  identity columns, smaller exact-state records). That work is
  complementary and is discussed under
  [Alternatives](#alternatives-and-decisions).

## Inputs, outputs, and end-to-end behavior

- Inputs: unchanged (Remote Write, the `InstallablePlan`), plus two
  options: a byte budget for the window cache and an idle time after which
  a window leaves it.
- Outputs: unchanged answers. New `/metrics` series for the cache and the
  cold reads. View files are now per group *directory* of time segments.

Example (dashboard plan, demo design example 4): four 15 s views over two
metrics, `quantile_over_time(0.99, lat[1h])` and three others, every 15 s.

| | Today | Tiered, no rollups | Tiered, with rollup levels |
| --- | --- | --- | --- |
| Windows kept per view | 240 (1 h) | 240, in files | 240 fine + 12 coarse, in files |
| Decoded in the heap | all 240 | those read in the last idle period, up to the budget: all 240 if the budget fits them | about 12 coarse + 20–40 fine |
| A query at T reads | 240 hot windows | hot windows, plus cold ones decoded | about 12 coarse + 20–40 fine, all hot |
| Under a small `memory.max` | OOM | slower queries (cold decode), no OOM | fits |

Today's dashboard reads every window of the hour at every evaluation, so
recency alone keeps every window hot. Tiering then lowers RSS only when a
budget forces it, and pays with decode CPU per query. Hierarchical rollup
levels (an upcoming Planner change, demo design "Hierarchical rollups")
make most fine windows unread, so they leave the heap at no query cost.

## Proposed design

```
precompute committer ──append──► ViewStore snapshot (immutable, Arc)
   │                               per (view, window): location + state
   │                               Pending(batches) │ Stored(segment, offset, len)
   │ insert decoded windows        ▲ ack (window → offset)
   ▼                               │
window cache (hot tier) ◄───── persist-N threads: encode once, append the
  sharded map, byte budget,        record to group-g/<segment>.seg, sync
  CLOCK eviction, single-flight    every interval, roll and delete segments
  decode on miss                   past retention
   ▲
   │ hit: Arc<Vec<Batch>>; miss: decode the fragment from the mapped segment → insert
query workers (RunStore::read_materialized_view)
```

### Window states

Each `ViewWindow` in the store keeps its `(start, end]` and one of:

- **`Pending(Arc<Vec<Batch>>)`**: committed but not yet written to a
  file. Always in the heap. Every window starts here.
- **`Stored(WindowLocation)`**: written (not necessarily synced); its
  segment, byte offset and length. The decoded batches may or may not be
  in the window cache.
- **`Pinned(Arc<Vec<Batch>>)`**: cannot be written (a UnivMon whose heaps
  mix key types, an encoding error, or a write error), or persistence is
  off. Always in the heap and counted in `asap_view_pinned_bytes`.

The committer is still the only writer of `ViewStore`. Each window is a
`WindowSlot` shared by every snapshot holding it, and its state is the one
thing that changes after commit: once a persist thread's write returns, it
moves the window's slot from `Pending` to `Stored` with its location (and
inserts the decoded batches into the cache), or to `Pinned` when the view
was not written. No snapshot needs republishing, and an event-time barrier
answered after the write sees the window `Stored`.

### Tiering policy

The window cache decides which `Stored` windows stay decoded:

1. **Insert on commit.** The committer inserts each committed window
   into the cache, so the newest windows, which every reader of a
   periodic query reads at its next evaluation, start hot. The entry and
   the window's `Pending` state share one `Arc`; its bytes count once.
2. **Recency.** Each read sets the entry's reference bit. A CLOCK hand
   (second chance) evicts entries whose bit is clear. An entry not read
   for `--view-cache-idle-ms` is evicted even when the budget has room.
   The default is 60 s, four 15 s dashboard refreshes, raised per view to
   twice the newest interval between evaluation times of the slowest query
   reading it, when that is at most 30 min (a slower query decodes its
   windows again at each evaluation): the installed plan does not carry
   its queries' intervals, so the query engine measures them, and a
   periodic query repeating exactly every 60 s would otherwise find its
   windows evicted just before each evaluation. A window read by every evaluation never
   goes idle.
3. **Budget.** When the cache holds more than `--view-cache-max-bytes`
   (counted with the bytes `ViewStore::append` already records per window,
   independent of the states' held-outside-run flag), the CLOCK hand runs
   until it fits.
4. **Promotion.** A read of a cold window decodes it and inserts it, so a
   window read again soon is hot.

This approximates "hot = read by the next evaluation" without the store
knowing the executor's tiling: periodic readers mark the windows their
next evaluation needs, while windows only long ranges or edges read
(for example the middle fine windows under rollup levels, or the tail of
a long range request) age out. A plan-derived next-read time (Belady
order, possible because the readers' ranges and intervals are known) is a
follow-up if recency evicts badly in B2.

`Pending` and `Pinned` windows are never evicted: their bytes count
against the budget first, and the cache gets the rest.

### On-disk format

Per refresh group and retention of its views, a directory
`group-<g>/retention-<ms>/` of time segments `<first window end ms>.seg`:
a group's views of one retention share segments, so each view's windows
are deleted at its own retention, not at its group's longest (a 15 s group
holding a 1 h and a 6 h view would otherwise keep the 1 h view's bytes
5 h too long). Each segment is append-only. It is
**active** while its persist thread appends to it and **sealed** once the
thread rolls to the next one; a sealed segment never changes again until
it is deleted whole. A segment holds the existing framing (a little-endian
`u32` length and a payload per frame), with every frame starting on an
8-byte boundary (zero padding; format 2 borrowed fixed-width columns in
place, format 4 decompresses each fragment):

- a header frame (MessagePack): plan hash, group, the executor's state
  format (ASAPPlanner's `STATE_FORMAT_VERSION`) and **format version 7**;
- one record frame per refreshed window. Its head is a small MessagePack
  map, followed by the parts it points at:

```
Record v2 head = { start_ms, end_ms,
                   texts: (offset, len),   // texts new to this segment
                   grids: (offset, len),   // Hydra-Count-Min grids, ASAPv1, once per record
                   views: [(view id, offset, len)] }   // one columnar fragment per view
```

**Columnar fragments** (format 2; format 4 changes the encodings, see "Compact, compressed fragments" below). Each view's rows of the window are one fragment,
laid out by column (all offsets relative to the fragment, every section
8-byte aligned):

```
Fragment = { rows: u32, columns: [(kind, flags, offset, len)] }
  text column       u32 keys into the segment's dictionary (+ validity bitmap)
  identity label    nothing: a text column whose every row holds its series
                    identity's label of the column's name ("" without it);
                    read back from the identity column (its index in flags)
  timestamp column  i64 per row, or one i64 when every row has the same value
                    (the window end, today stored once per row)
  plain column      f64 / i64 / u64 / bool per row (+ validity bitmap)
  state column      family tag, then u32 offsets[rows + 1] and the states'
                    bytes back to back: ASAPv1 through sketch() for sketches,
                    the existing serde form for exact and increase states,
                    a grid index plus group name for Hydra-Count-Min groups
```

What each state's bytes are does not change; only the layout around them
does (columns instead of row-wise `Vec<Vec<StoredValue>>`). That removes
the per-value enum tags and the per-row identity indices interleaved with
states (exact states take about 140 B per state on disk today for a 48 B
counter), and it lets fixed-width columns be read without decoding.

**Segment dictionary.** Texts (series identities and label values) are
stored once per segment: a record's `texts` part is a string column
(`u32` offsets and UTF-8 bytes, the Arrow layout) of texts new to the
segment, and a segment's first use of a text writes it again. Deleting an
old segment then never strands a later one's keys. At 10k series and about
96 B per identity this costs about 1–2 MB per segment.

**Label columns from the series identity.** A text column whose every row
holds its series' label of the column's name (the `job`, `region`, …
columns a per-series view carries) is not written: the fragment marks it
`identity label`, and its label values are not added to the segment's
texts. A read takes the identity column's keys as its keys, into a
per-segment array per label name holding that label of each segment text
taken as a series identity (from the interned series, else parsed from the
identity's JSON once per label name per segment). At 10k series that array is about
100–150 KB per label name per segment, counted with the segment's
dictionary; on disk it saves 4 B per row per label column.

**Narrow fragments read into dictionaries of their own.** A segment's
texts are every series of every view its records hold, so building its
shared arrays costs time and memory in all of them: a one-series view
whose records share segments with a view of tens of thousands of series
would parse every one of those identities per label, per segment, on its
first cold read. A fragment whose rows times the segment's records (about
its windows) are fewer than the segment's texts therefore reads its text
and label columns into arrays of just the texts its rows use, re-keyed.
By that bound, building them for every window of the segment costs less
than building the shared arrays once, and holding all of them less than
holding the shared ones. They are charged to the window in the cache; the
shared arrays are counted once per segment in the view bytes, outside the
cache budget. A wider fragment shares the segment's arrays, built once.
(The active segment's record count still grows, so its early windows lean
to own arrays; they are mostly read hot.)

**Compact, compressed fragments (format version 4).** The mapped state
layout is large for the small states of narrow panes. In the live demo a
DDSketch of the ten samples one series has in a 1 s pane took 160 B a
row on disk (an 88-byte head, 64 bytes from format 5, with `alpha`, the admission rate and a count
that every row repeats, then sparse `u32` keys), more than the raw samples;
an exact counter took 72 B. Format 4 keeps the columnar fragment and
changes two things (format 3 added the label columns above):

- **Compact state and text columns.** A DDSketch column stores `alpha`
  and the admission rate once, leaves out the count (the bucket and zero
  counts sum to it), and keeps only non-empty buckets: per store a varint
  header, the first bucket index as a delta from the previous row's, then
  either varint gaps and counts (sparse) or every count from the first
  non-empty bucket to the last (dense), whichever is shorter. Exact records
  keep a tag byte of which fields are set, the floats that are, and
  timestamps as varint deltas from the previous row's; a counter's
  increase is left out when it is the plain difference of its values. A
  column's varints form one stream and each float field (sum, min, max;
  start, last value) its own stream of byte planes, so the sign and
  exponent bytes of one field across series sit together. Text keys are
  varint deltas from the previous row's key. KLL and Count-Min columns keep
  the mapped layout. Every encoding is lossless: a read rebuilds the mapped
  layout byte for byte, so answers do not change; a state not in the form
  the executor writes is kept whole.
- **zstd level 1 per fragment.** A stored fragment is its columnar bytes'
  length (`u32`) and those bytes compressed. A cold read still reads one
  (view, window) fragment; level 3 saved under 2% more for twice the
  encode CPU.

Measured on the demo's segments (27 minutes, 7.1 GB, format 2), bytes a
row including the record frame: DDSketch at a 1 s pane 160 → 17, at 5 s
233 → 31, at 60 s 272 → 89; exact counter at 1 s 72 → 7.5; exact sum at
1 s 40 → 3.2. A cold read now decompresses and rebuilds the states into
buffers of its own instead of borrowing the mapping, and the window cache
charges those bytes; the page cache holds the smaller compressed
fragments. Segments of formats 2 and 3 are set aside at startup like those of
another plan.

Index: `WindowLocation { segment: Arc<Segment>, offset: u64, len: u32 }`
points at a view's fragment. It lives in the `ViewWindow` in memory (about
40 B per (view, window)); there is no index file. At startup the index is
rebuilt by reading only record heads, never fragments.

The index is per (view, window), not per (series, window). A view read
(`MaterializedViewRequest { time_range_ms, schema }`) always returns whole
windows; nothing reads one series of a view window. A per-series index
would add bytes to every row for no reader.

Segments roll every `--view-segment-ms` (default 15 min, so a 1 h view
spans about five). The persist thread that owns a group deletes (unlinks)
a sealed segment once every record in it ends at or before every view's
oldest kept window end. Readers holding an `Arc<Segment>` keep its mapping
and file descriptor, so an unlinked segment stays readable until they
finish. Disk use is then retention plus one segment, not unbounded.

A file in the old format (`group-<g>.log`, version 1) is renamed
`*.stale` and not loaded, as a file of another plan is today.

**Format version 5.** The same layout as format 4, over the sketch library
version in which a DDSketch keeps no sum, minimum or maximum (`asap_sketchlib`
ASAPv1 kind `0x05 0x01`): its view head is 64 bytes, and a compact DDSketch
column has no float streams. The data plane sets a format 4 segment aside
(renamed `.stale`) when it opens it, and does not migrate it.

**Format version 6.** A record head lists the views whose window it marks
incomplete (a collector state of it was lost), and a record may hold
marks alone; no query answers from a marked window.

**Format version 7.** The header names the state format the executor wrote
the states in. A state's bytes change meaning between state formats (in
format 1 a counter's sixth word is its increase, in format 2 the sum of the
values before its resets), so a segment of another state format, and any
segment before format 7, is set aside rather than misread. Raw samples are
not persisted, so its windows are not rebuilt: they stay missing, and
queries over that history answer `NotReady` until the views' retention
passes. The data plane does not migrate segments.

### Read path

`RunStore::read_materialized_view` returns a stream of the windows
tiling the range, as today. Each window yields:

- `Pending`/`Pinned`: its batches;
- `Stored` and in the cache: the cached `Arc<Vec<Batch>>` (reference bit
  set);
- `Stored` and not cached: the cache's single-flight `get_or_load`, which
  decodes the fragment from its segment's bytes, inserts the batches and
  returns them. Other runs needing the same window wait for that decode.

Decoding happens lazily as the stream is pulled, so a `SummaryMerge` over
240 windows holds at most the window it is merging plus its accumulator,
not 240 decoded windows.

**`mmap` of sealed segments.** A sealed segment is mapped once, read-only
(`MAP_SHARED`, `PROT_READ`), when its first window is read cold, and
unmapped when its last `Arc<Segment>` drops. (Format 4 decompresses each
fragment from the mapping and decodes the copy: columns are no longer
borrowed from the mapping; see "Compact, compressed fragments".) In
format 2, decoding read directly from the mapped bytes:

- text keys, timestamps and plain columns become Arrow buffers over the
  mapping itself (`Buffer::from_custom_allocation` with the
  `Arc<Segment>` as owner): no copy;
- the segment dictionary is a `StringArray` over the mapping, shared by
  every fragment of the segment, and a text column is a
  `DictionaryArray<UInt32>` of borrowed keys over it: no copy and no
  per-row allocation;
- states are rebuilt from their bytes in place (`from_asapv1(&[u8])` on
  the mapped slice) into owned sketch structures. This is what is
  implemented now; the revision below replaces it with read-only views of
  the mapped states, so nothing is rebuilt.

`SIGBUS` comes only from accessing a mapped page past the end of the file.
That cannot happen here: only sealed segments are mapped, a sealed
segment's length never changes, a torn tail is cut off only at startup
before any mapping, and deletion is `unlink`, which keeps the mapped pages
valid. A disk read error under a mapping would also raise `SIGBUS`
instead of an error; `--view-read=pread` reads every fragment with
`pread` into a buffer and decodes the same way (with copies), for hosts
where that matters or a measured case prefers it. B3 compares the two.

**The active segment** holds the newest windows, which are mostly still
in the cache. A cold read of one of them uses `pread` of the fragment,
then the same decoder; mapping a file that
is still growing would need re-mapping as it grows and is not worth it for
the few windows involved. When the segment is sealed, later reads map it.

**Decode cost** (measured below, today's row-wise format) is about 3 µs
per state, dominated by rebuilding sketch structures and the row-to-batch
conversion. The columnar fragment removes the conversion and the per-row
text decode; B3 reports the new cost per kernel. It is paid once per cache
miss, not per read.

**Range requests.** A range request takes one snapshot for all its steps
(the demo design's read-once snapshot). Its steps share cold windows
through the window cache, not through a per-request map like `RawReads`:
a per-request map of decoded windows would hold every window of the span
plus the range (480 windows for a 1 h range of 1 h queries) outside any
budget. Steps are dispatched in time order, so the windows the next step
needs are the ones the previous steps just inserted.

**Result cache.** Unchanged. A hit reads no view; a refreshed range
computes only its new steps, which read the newest windows, which are hot.
Final answers stay bounded by `--result-cache-bytes`.

**Query-time results** (`OneEvaluation`) are outputs of runs, not view
windows; unchanged and bounded by `--query-time-results-max-bytes`.

**Hierarchical rollup levels.** With levels, a step of `quantile_over_time
(0.99, lat[1h])` reads about 12 coarse windows and its unaligned fine
edges (demo design: about 10–15 windows with four levels, at most 49 with
15 s + 5 min) instead of 240. The fine windows in the middle of the hour
are read only when a coarse window is built (once, when it closes, while
they are still hot) and by queries whose edges fall on them. They go idle
and leave the cache, so the hot set shrinks by about the same factor as
the merges, and cold reads stay rare. Nothing in this design depends on
levels: each level is its own view, tiered the same way.

### Zero-copy state views

*Superseded for storage by format 4 ("Compact, compressed fragments"): a cold read decompresses its fragment and rebuilds the states in buffers of its own, so they are no longer read in place from the mapping. The executor's mapped-state API below is what those rebuilt buffers use.*

**Why.** Decoding a cold window rebuilds every state on the heap. The
implementation measured so far (sketch states rebuilt from their mapped
ASAPv1 bytes) bounds the *steady* heap, but not a query's: the executor's
`SummaryMerge` collects every input batch before merging
(`merge_summary` in the executor's summary operators), so a 1 h quantile
over cold windows decodes all 240 windows at once. Dashboard plan, 10k
series, 1 sample/s, a cgroup of 3 GiB, window cache budget 0: anonymous
memory is about 0.2 GB between queries and peaks at **2.54 GB** during
`quantile_over_time(0.99, lat[1h])` (10–14 s), above the 1.7 GB that
keeping every window decoded takes. Decoding also costs about 1.9 µs per
KLL state with the page cache warm (B3).

**Goal.** A state stored on disk is *used* where it is mapped: the query
reads a read-only view of the mapped bytes and folds it into one heap
accumulator per group. The only heap allocation a query makes for cold
windows is its accumulators (and its output).

**Fragment layout.** The columnar v2 fragment's state column stores each
family in a zero-copy-readable layout: little-endian, every array 8-byte
aligned, per row an offset into the column's data section.

| Family | Layout of one state (fixed header, then arrays) | View operations |
| --- | --- | --- |
| DDSketch | `alpha`, `count`, `sum`, `min`, `max`, `zero_count`; per sign: `offset: i32`, `len: u32`, `counts: [u64; len]` | `merge_into(&mut DdSketch)` (add bucket counts at index + offset), `quantile`, `count`, `sum`, `min`, `max` |
| KLL (f64) | `k`, `m`, `num_levels`; `levels: [u32; num_levels + 1]`; `items: [f64; levels[num_levels]]` | `merge_into(&mut Kll)` (each level's items into the accumulator's level, then its compaction), `quantile`, `cdf`, `count` |
| Count-Min (f64), Count Sketch | `rows`, `cols`; `grid: [f64 or i64; rows × cols]` | `merge_into` (element-wise add), `point(key)` |
| HyperLogLog | `precision`; `registers: [u8; 2^p]` (padded to 8) | `merge_into` (element-wise max), `cardinality` |
| KMV | `k`; `hashes: [u64; n]` sorted | `merge_into` (merge of sorted hashes into the accumulator), `cardinality` |
| Exact Sum / Count / Min / Max | one fixed record: `sum: f64, compensation: f64, seen: u8` / `count: u64` / `present: u8, value: f64` | `merge_into(&mut ScalarState)`, `finalize` |
| Counter (`rate`/`increase`) | its fields as one record: first and last sample `(ts: i64, value: f64)`, `increase: f64`, `resets: u64`, `samples: u64` (the executor's `IncreaseAccumulator` fields, in a fixed order) | `merge_into` in time order (windows arrive oldest first), `finalize(readout)` |
| IRate | two `(ts: i64, value: f64)` slots with presence flags | `merge_into`, `finalize` |
| Compressed samples (Planner design "compressed sample windows") | one blob: the block as the codec wrote it | decoded at query time (below) |

**Read-only view types live in `asap_sketchlib`** (one sketchlib PR):
per family a `…View<'a>` over `&'a [u8]` (or typed slices of it) with
`from_bytes(&[u8]) -> Result<Self>` (validates lengths and alignment, never
panics on bad bytes), `to_view_bytes(&self) -> Vec<u8>` on the owned type
(the writer), `merge_into(&self, &mut Owned)`, and the family's estimates.
The executor (one ASAPPlanner PR pinning that sketchlib commit) adds a
state storage variant `Mapped { family, bytes: Arc<dyn Allocation>,
offsets }` to its state columns; `SummaryMerge`, `SummaryEstimate` and
`FinalizeExactAccumulator` accept owned or mapped states, and
`SummaryMerge` folds its input batch by batch into its accumulators
instead of collecting every batch first. The backend pins both and builds
a cold window's state column as `Mapped` over the segment's mapping: no
state is rebuilt, and the batch holds only the mapping's `Arc`.

**Fallback: decode to owned** for the families where a zero-copy view is
impractical:

| Family | Why |
| --- | --- |
| Count-Min / Count Sketch with heap (top-k) | the heap holds variable-length keys; the grid could be a view, but `merge_into` must rebuild the heap from both sides anyway |
| UnivMon | layers of Count Sketches with L2 norms plus a heap per layer with keys of several types; no fixed layout covers the heaps |
| Hydra-KLL, Hydra-Count-Min | a grid of per-cell sketches shared by many groups, with a key schema; rare at ingestion time, decoded once per record's grid |

These keep today's path (state bytes rebuilt into owned states, cached by
the window cache). Each family can move to a view later without a format
change, since the state column records its family.

**Memory accounting.** Mapped pages are page cache: clean, reclaimable,
counted by the cgroup as `file` (and in RSS as `RssFile` once touched),
never as `anon`. A query's `anon` for cold windows is its accumulators: for
the 1 h quantile at 10k series, 10k KLL accumulators (about 10 MB) instead
of 240 decoded windows (2.3 GB). Hot owned windows (the window cache,
`Pending` and `Pinned`) stay `anon`. With views, the window cache matters
mainly for the fallback families and the open segment; for view families
it can stay small.

**Compressed-sample windows in the data plane** (the Planner's
compressed-sample-windows design; approved):

- *Write path.* A `CompressedSamples` chain's window state is one block
  per series, encoded by the executor's codec when the window seals. The
  data plane commits it like any state and the persist thread writes the
  block bytes unchanged into the fragment's state column as a blob (no
  re-encode). The hot window holds the blocks, which are already compact.
- *Unsealed-window reads.* `DecodeSamplesInRange` with
  `reads_unsealed_window` also reads the open window. The data plane keeps
  the raw panes of a metric scanned by an open window until that window
  closes (the window path already does), and serves the open window's
  samples from them through the same read, so it declares
  `unsealed_window_reads: true`. Push mode (parallel precompute) holds no
  raw panes for views; there it declares `false` until a shard can hand
  out its open block.
- *Storage.* A blob column: `u32` offsets and the blocks back to back, in
  the segment, mapped like any fragment; the blob is read in place.
- *Decode at query time.* `DecodeSamplesInRange` decodes each overlapping
  window's block from the mapped bytes into raw rows, one window at a
  time, streamed to the exact operators above it; the decoded rows are run
  memory (charged to the run's limit), never kept.

### Memory accounting under a cgroup

The cgroup charges the data plane for:

| Memory | Kind | Bounded by |
| --- | --- | --- |
| Window cache (hot windows) | anonymous | `--view-cache-max-bytes` |
| `Pending` and `Pinned` windows | anonymous | the persist backlog (`--max-persist-backlog-bytes`) and pinned views |
| Raw panes | anonymous | open windows and `Scan` lookbacks (unchanged) |
| Query runs | anonymous | query workers × `--run-memory-limit-bytes` |
| Query-time results, result cache | anonymous | their byte options (1 GiB and 256 MiB) |
| Persist backlog | anonymous | `--max-persist-backlog-bytes` (256 MiB) |
| Allocator dirty pages and metadata | anonymous | jemalloc decay settings |
| Cold segments read | file (clean) | reclaimable by the kernel |
| Segments being written | file (dirty, then clean after sync) | the sync interval (5 s) |

Only anonymous memory can trigger the OOM killer; clean file pages are
reclaimed first. So "never OOM because of cold windows" holds when the
anonymous sum stays under `memory.max`:

- **Default budget.** When the data plane runs in a cgroup with a
  `memory.max`, `--view-cache-max-bytes` defaults to `memory.max` minus
  the other bounded pools above minus a headroom of 10 % (for page cache
  of the segments being written and the newest cold reads). Without a
  limit it defaults to unbounded, which keeps today's behavior except
  that idle windows leave the heap.
- **Backstop.** A memory monitor thread reads `memory.current` and
  `memory.stat` (`anon`, `file`) once per second. When `anon` passes the
  budget's assumption (other pools larger than estimated: a long range's
  steps, allocator slack), it lowers the cache's target for the next
  second, down to zero cached `Stored` windows. Every view read then
  decodes from the page cache: slower, still answered.
- **Allocator.** Freed decoded windows must leave RSS. The jemalloc
  settings from the memory investigation
  (`background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0`) become
  the default in `main.rs`; otherwise evicted windows stay resident as
  dirty pages.
- **Hints.** Each mapping gets `MADV_RANDOM` (a read takes exactly one
  fragment; readahead of neighbors wastes page cache under a limit); a
  fragment about to be decoded gets `MADV_WILLNEED` over its range; when
  a window leaves the cache its fragment's range gets `MADV_COLD`, so the
  kernel reclaims those pages first. The startup scan of record heads
  uses `POSIX_FADV_SEQUENTIAL`. No `POSIX_FADV_DONTNEED` after writing:
  whether a just-written window will be read cold is not known, and the
  kernel's LRU already evicts unread pages first.
- **RSS reporting.** Mapped pages that were touched count in the
  process's RSS as `RssFile`, although they are clean and reclaimable.
  Reports split RSS into `RssAnon` (what can OOM) and `RssFile`, next to
  the cgroup's `anon` and `file`, so the comparison with VictoriaMetrics
  (which also maps its files) stays fair. A cached decoded window whose
  fixed-width columns borrow the mapping holds those columns in page
  cache, not in the heap.

`asap_view_bytes` is split: `asap_view_cache_bytes` (hot, decoded),
`asap_view_pending_bytes`, `asap_view_pinned_bytes`, and
`asap_view_file_bytes` (on disk). The memory investigation showed the old
gauge undercounts once queries mark states held outside a run; the new
gauges count bytes recorded at append, which the budget also uses.

### Eviction under `memory.max`

- Eviction drops the cache's `Arc`; the memory is freed once runs that
  hold the batches finish. Overshoot is bounded by the windows in flight:
  query workers × windows one run holds at once (one per streaming view
  read).
- A cold read inserts into the cache only if, after evicting, the window
  fits the target. Otherwise the decoded batches go to the run alone and
  are freed when it finishes, so a budget of zero still answers.
- Page cache of cold segments is reclaimed by the kernel; a read after
  that goes to disk. That is the "slows down rather than OOM" behavior
  VictoriaMetrics has under the same limit.
- Ingest and precompute never wait for the disk: when it cannot keep up,
  more windows stay `Pending` (in memory, as without tiering) until they
  are written, and the windows queued past `--max-persist-backlog-bytes`
  are counted (`asap_view_persist_over_bound_total`). Waiting instead let
  a slow disk under reclaim hold refreshes and the watermark (a harness run
  at 10 Hz under a 3 GiB limit lagged 43–89 s).

### Recovery

- At startup, for each group directory: segments are listed by start;
  each is opened, its header checked (another plan, group or version →
  renamed `*.stale`), its frames scanned for record ranges, texts and the
  views' slices; a torn tail of the last segment is cut off, as today,
  and so is a whole record that does not decode (not a record frame, or
  its head or texts unreadable) with everything after it, since a later
  record's text keys would index the segment's texts shifted.
- Only a view directory that never held view data starts fresh: any
  start on a directory that holds the empty file `started` (created, and
  synced with the directory and each directory created for it, at the
  first start) or any other entry is a restart, whatever plan or stream
  start it is started with. Raw samples are not persisted, so the samples
  of a window still open at a stop are gone; after a restart a declared
  stream start no longer makes a group's first window complete, and that
  window is skipped (left missing, answered 422, never from part of its
  samples). A new stream starts on an empty directory; on a reused one
  (such as a campaign script's reused output directory) its first window is
  left missing. Never wipe the directory to restart the same stream: the
  restart would then take the window open at the stop as complete. A
  `--view-dir` at the root of a fresh filesystem (which holds `lost+found`)
  is always a restart, so use a subdirectory. The stream start is part of the hash in
  the segment headers, so segments of another plan or stream start are
  renamed `*.stale` and never read; nothing deletes them, so a directory
  reused for many streams grows until they are removed by hand. Without
  view persistence a restart cannot be detected: a restart of a stream
  that has already begun drops `--stream-start-ms`.
- Windows within each view's retention of its newest window become
  `Stored` entries with their locations. Nothing is decoded at startup;
  the first evaluations decode what they read and fill the cache.
- Startup reads each segment once (sequentially) and decodes only the
  texts, so it takes about the time to read the files, not to decode
  them (today it decodes every window; measured below).
- Durability is unchanged: a window is durable within the sync interval
  (5 s); after a crash the windows of the last interval may be missing.
  A window is evicted from the heap only after its record is written, so
  a running data plane never loses a window it has answered from: reads
  of written-but-unsynced bytes come from the page cache.

### Concurrency

- **Ingest shards** (and push execution from parallel precompute): do not
  touch the store or the files. Per-shard partial states are never
  persisted.
- **Committer**: still the only writer of `ViewStore`; it appends
  `Pending` windows, drops windows past retention,
  and publishes snapshots, as today. It also inserts committed windows into
  the cache.
- **Persist threads**: one writer per group directory (group `g` on
  thread `g % n`, as today). They encode, append, sync, roll and delete
  segments, and move written windows' slots to `Stored`. Encoding is done once; the bytes written are
  the bytes later read.
- **Query workers**: read snapshots without locks. The cache is a sharded
  map (64 shards, as `RawReads`) with one `OnceLock` per entry for single
  flight; eviction takes one shard lock at a time.
- **Ordering**: a window's location exists only after its bytes are in the
  file, and a segment is deleted only after the store dropped all its
  windows and readers holding it finish (by `Arc`), so a read never sees a
  location without bytes.

### Measured expectations

Measured on a 56-core x86 server (8 cores pinned, rotating disk) with a
scratch in-process probe (not committed): the dashboard plan (demo design
example 4) planned with raw data not retained (KLL quantile chain, Max,
Rate and Increase chains, 15 s windows, 1 h retention, 30 min for Max), 10k
series per metric at 1 sample/s, 70 min of samples, views persisted. One
run of each step.

**Today (everything hot):**

| | Value |
| --- | --- |
| Steady RSS (after 65 min) | 3.94–3.96 GB |
| `asap_view_bytes` before any query | 3.08 GB |
| View files written per hour | 1.46 GB (about 6 MB per 15 s window, four views) |
| of which the three exact views | 0.85 GB/h (about 140 B per state on disk; about 220 B in the heap) |
| of which the KLL view | about 0.6 GB/h (about 250 B per state on disk; about 960 B in the heap) |
| Query latency, warm heap | q01 quantile 4.6–7.2 s; q02 topk-rate and q04 increase 1.0–1.2 s; q03 max 0.45–0.56 s |
| Load at restart (decodes every window in retention: about 856 (view, window) pairs, 8.5M states, page cache warm) | 26.2–26.6 s on one thread: about 31 ms per (view, window) of 10k rows, about 3.1 µs per state |
| Reading the 1.03 GB file, warm page cache / cold (rotating disk) | 0.23 s / 15.8 s; a random 3.5 MB `pread` cold: 78 ms |

So the encoded windows are about 2.7x smaller than the decoded ones (3.8x
for KLL, 1.6x for the exact states), and decoding costs about 3 µs per
state. The row-wise MessagePack encoding is bloated for exact states
(140 B for a 48 B counter state plus a 4 B identity index), which is why
version 2 is columnar.

**Expected after tiering** (estimated before implementation, from the
numbers above):

| Setting | Heap for views | Page cache (reclaimable) | Query cost |
| --- | --- | --- | --- |
| Default outside a cgroup (unbounded budget) | about 3.1 GB, as today: every window is read every 15 s | up to 1.46 GB | as today |
| Budget 1.0 GB (for example `memory.max` 1.5 GiB), no rollups | 1.0 GB; RSS about 1.4 GB | 1.46 GB, reclaimed as needed | about 170 of 244 windows per view cold per evaluation: +5 s CPU per 1 h query with the page cache warm; with it reclaimed, + about 1 GB read from disk per evaluation round (about 15 s on this disk) |
| Budget 0 (fallback), no rollups | `Pending` windows only (tens of MB) | 1.46 GB | +7.5 s CPU per 1 h query (244 windows × 31 ms) |
| Rollup levels 15 s + 5 min, default budget | about 0.6–0.9 GB: 12 coarse + 20–40 fine windows per 1 h view stay read; the middle fine windows go idle | 1.5 GB plus the coarse level | about as today's hot path, with 5–8x fewer merges |

Without rollup levels, tiering trades memory for decode CPU on this
workload, because every evaluation reads the whole hour. The cgroup case
is still the point: the data plane answers, slower, instead of being
killed. Rollup levels are what make the cold tier nearly free.

### What the Planner cost model would need

This is a requirements list for a separate ASAPPlanner change; nothing
here changes the Planner.

1. **A placement per view**: heap (today) or file-backed (tiered), or a
   number of hot windows per view, as a deployment capability
   (`view_file_tier`, with a memory budget and disk read bandwidth).
2. **Heap bytes per state, measured**: the decoded size including fixed
   overhead (KLL about 0.96 KB, DDSketch 1.2–1.5 KB at 15 samples), not
   the encoded size.
3. **Encoded bytes per state**: the file and page-cache size per state as
   a function of the kernel's parameters and samples per window.
4. **Decode cost per state** per kernel, plus a per-row cost for the
   row-to-batch conversion, from calibration.
5. **Cold reads per evaluation**: for each reader, the windows it reads
   per evaluation that are not hot (from its range, interval, tiling and
   rollup levels, and the hot set), times its evaluation rate, giving
   decode CPU per second and read bytes per second.
6. **Memory objective**: hot windows charged fully; file pages not charged
   as memory (reclaimable), or charged at a discount; disk bytes charged as
   storage.
7. **Write cost**: encoding and writing each window once (already paid by
   persistence; it should be charged whether or not the view is tiered).
8. **Rollup levels and tiering together**: levels lower both merges and
   cold reads, so their cost should be priced with the tier.

### Alternatives and decisions

| Question | Decision | Rejected and why |
| --- | --- | --- |
| Where cold windows live | the persistence files | a second cold file (double write); encoded bytes in the heap (compact, but not reclaimable, so the cgroup OOM stays) |
| Read primitive | `mmap` of sealed segments (format 4: each fragment decompressed from the mapping and decoded into buffers of its own; format 2: decoding in place (fixed-width columns and the dictionary borrowed, states rebuilt from the mapped bytes); `pread` for the active segment and as `--view-read=pread` | `pread` everywhere: copies every fragment into a buffer, and the row data again into Arrow arrays; kept as the fallback. `mmap` of the active segment: needs re-mapping as it grows, for windows that are mostly still cached |
| Fragment encoding | columnar per (view, window), state bytes unchanged | row-wise `Vec<Vec<StoredValue>>` as today: per-value tags and interleaved identity indices (140 B per exact state), a row-to-batch conversion on every decode, nothing to borrow |
| Index granularity | (view, window) → slice, in memory | (series, window) → offset: no reader reads one series of a view window; an index file: rebuilt from the frames at startup instead |
| Hot policy | CLOCK recency + idle time + byte budget, insert on commit | plan-derived next-read (couples the store to the executor's tiling; follow-up if B2 shows bad evictions); LRU list (a lock on every read) |
| Text dictionary | per segment | per file (deleting old segments strands indices); none (every row repeats a 96 B identity) |
| Disk growth | time segments deleted past retention | compaction of one file per group |
| Old files | renamed `*.stale` | reading version 1 (all windows decoded at load, as today): a second code path for a draft format |
| Shrink decoded states instead | complementary, not instead | compact sealed KLL, shared identity columns and smaller exact states cut the hot bytes about 4x (memory investigation), but they stay unreclaimable and still grow with retention; tiering bounds them. Both are wanted |
| Budget source | cgroup `memory.max` minus bounded pools, plus a 1 s monitor | a fixed default (wrong on every host); `memory.high` throttling alone (slows the whole process, including ingest) |

### Decisions

- **Read path:** `mmap` of sealed segments with in-place decoding;
  `pread` only for the active segment and as a fallback option. B3 still
  compares the two.
- **Hot policy:** recency (CLOCK, idle time, byte budget).
- **Fragment encoding:** columnar, format version 7: label columns are
  read back from the series identity, not stored (format 3); compact state
  and text columns, zstd level 1 per fragment (format 4); DDSketch states
  without sum, minimum or maximum (format 5); incomplete marks in record
  heads (format 6); the executor's state format in the header (format 7).
- **No cgroup limit:** no budget, plus idle eviction.
- **Old view files:** renamed `*.stale`.
- **Zero-copy revision:** states are used from the mapping
  through read-only views (section "Zero-copy state views"), with
  decode-to-owned only for the families listed there.

## Acceptance and test design

Each test states what it verifies, its inputs, the expected result, and
whether it fails today ("fails today" means it fails or cannot be built).
The tests were written before the implementation. Unless a row says otherwise, tiering is compared with the
same build with tiering off (`--view-cache-max-bytes` unbounded and
`--view-cache-idle-ms 0`, which keeps every window hot).

| # | Behavior verified | Inputs | Expected | Before this design |
| --- | --- | --- | --- | --- |
| V1 | Answers are identical with tiering on and off. | All parity workloads (`tests/workloads/`), raw data kept and not kept, ingest shards 1, 4 and 8 (`PARITY_INGEST_THREADS`), instant and range queries; tiering with a budget of zero (every read cold). | Equal to the Planner executor and to tiering off. KLL plans within the existing 5 %, as today. | Fails: no tiering options. |
| V2 (revised) | Every family answers identically from a mapped view and from an owned state. | Per view family (DDSketch, KLL, Count-Min, Count Sketch, HLL, KMV, exact Sum/Count/Min/Max, Counter, IRate): states written to a fragment, sealed, then read as views: each estimate or finalize, and `merge_into` of 1, 2 and 240 views into one accumulator, against the same on owned states. Fallback families (heap variants, UnivMon, Hydra) through decode-to-owned. | Equal answers (KLL: equal, since the same items merge in the same order into the same seeded accumulator); accumulators equal by bytes. | Fails: no view types. |
| V2 (implemented, kept) | A cold window decodes, from its columnar fragment, to the rows that were committed. | One window per state family a view column can hold (DDSketch, KLL, Count-Min, KMV, HLL, Count-Min and Count Sketch with heap, UnivMon, Hydra-Count-Min groups, exact Sum, Max and Counter), with a text column, a timestamp column and nulls; written, then read back through its location from a sealed (mapped) and from the active segment. | Same rows: texts equal, states equal by `sketch()` bytes or exact value. (Hydra-KLL and heapless weighted frequency cannot be a view column today.) | Fails: no fragment format, no locations. |
| V3 | A view's fragment decodes without the record's other views. | A record with four views; the bytes of view 2's fragment overwritten. | Views 1, 3 and 4 read correctly; view 2's read returns an error naming the view and window. | Fails: as V2. |
| V4 | The cache keeps windows recent reads touched and evicts idle ones. | Unit test on the cache: idle time 30 s, budget unbounded; windows read every 15 s and windows never read. | Read windows stay; unread ones leave after 30 s; eviction never touches `Pending` or `Pinned`. | Fails: no cache. |
| V5 | The byte budget holds. | Budget = 3 windows' bytes; 10 windows committed; reads of every window in turn. | Cached bytes ≤ budget after every insert; reads all answered; misses counted. | Fails: no cache. |
| V6 | Concurrent reads of one cold window decode it once. | 8 query workers reading the same cold window at once (a hook slows the decode). | One decode (`asap_view_cold_reads_total` +1), 8 equal answers. | Fails: no cache. |
| V7 | A window leaves the heap only after its record is written. | Persist delay hook (`persist_delay_ms`); budget zero; result cache off. | Until the write, the window is `Pending` and read from the heap; after the write it is `Stored`; answers unchanged throughout. | Fails: no window states. |
| V8 | Windows that cannot be persisted stay hot. | A UnivMon view whose heaps mix key types; persistence on, budget zero. | Answered from the heap; `asap_view_pinned_bytes` > 0; never evicted. | Fails: no pinned state. |
| V9 | Segments roll and are deleted past retention; disk is bounded. | 1 min retention, `--view-segment-ms` 15 s, 5 min of samples. | At most ⌈(retention + margin) / segment⌉ + 1 segments per group; `asap_view_file_bytes` flat after the first minute; answers unchanged. | Fails: one file per group grows without bound. |
| V10 | A segment deleted while a run reads it stays readable. | A hook holds a run after it took its snapshot; the segment it reads passes retention and is unlinked. | The run's answer is complete; the file is gone after it finishes. | Fails: no segments. |
| V11 | Restart reads the same files without decoding them up front. | Write 10 min at 1k series; stop; restart with no samples written. | Answers equal before and after; startup decodes no window (`asap_view_cold_reads_total` = 0 until the first query); `asap_view_windows_loaded_total` counts the windows indexed. | Fails: load decodes every window. |
| V12 | Crash recovery: a torn record at the end of the last segment is cut off. | Kill (`SIGKILL`) a child data plane mid-write (`persist_delay_ms` plus a write split by a hook), or truncate the last segment by a few bytes. | Restart loads every whole record; later appends stay aligned; answers for whole windows equal. | Guard: passes today for one file; must keep passing per segment. |
| V13 | Old-format and other-plan files are not loaded. | A version 1 `group-0.log`; a segment with another plan hash. | Renamed `*.stale`; nothing loaded; no panic. | Fails for version 1 (loaded today). |
| V14 | Budget defaults from the cgroup. | Unit test of the budget function over a fake cgroup directory (`memory.max`, `memory.stat`). | Budget = `memory.max` − pools − 10 %; `max` (no limit) gives unbounded; the monitor lowers the target when `anon` passes it. | Fails: no monitor. |
| V15 | No OOM under a small `memory.max`. | The dashboard plan at 10k series, 1 sample/s, 1 h retention, run in a cgroup with `memory.max` = 1.5 GiB (below today's view heap), swap off; 70 min; instant queries every 15 s. Script under `scripts/`, not CI. | No OOM kill (`memory.events` `oom_kill` 0); every query answered; latency reported. With tiering off the same run is OOM-killed (the control). | Fails: OOM-killed today. |
| V16 | Concurrency: commits, persist acks, segment deletion and queries race safely. | Loom-free stress test: 8 ingest shards, 4 precompute threads, 2 persist threads, 8 query workers, budget = 2 windows, segment 5 s, retention 30 s, 3 min. | Every answer equals the tiering-off run at the same T; no panic. | Fails: no tiering. |
| V17 | Metrics. | Any plan, a few windows, budget zero. | `asap_view_cache_{bytes,entries}`, `asap_view_{pending,pinned,file}_bytes`, `asap_view_cache_{hits,misses,evictions}_total`, `asap_view_cold_reads_total`, `asap_view_cold_read_bytes_total`, `phase="view_decode"` CPU. | Fails: new series. |
| B1 | Bench at 10k (reported, not CI). | Dashboard-heavy and typical-dashboard at 10k series, 1 sample/s, in the harness's cgroups with the same `memory.max` for both engines; tiering off, on with the default budget, on with a budget of zero. | RSS, `memory.current` split into anon and file, peak and steady; query latency per query; CPU per phase incl. `view_decode`; disk bytes. | Tiering-off numbers come from today's code. |
| B2 | Cold versus warm page cache (reported). | As B1, budget zero; before a round of queries, drop the segments' pages (`POSIX_FADV_DONTNEED` on each file) for the cold case. | Query latency and read bytes cold vs warm; cache hit ratio over a run (checks the recency policy). | — |
| V18 (revised; superseded by format 4) | States and fixed-width columns are used from the mapping. | A window of 1,000 KLL and 1,000 DDSketch rows read cold from a sealed segment. | Each view's item and bucket slices lie inside the segment's mapping; text keys and plain columns too; the dictionary is shared by every window of the segment. With `--view-read=pread` they lie outside it, and the answers are equal. | Fails: no view types. |
| V18 (format 4) | A cold read rebuilds its state columns in buffers of its own and reports their bytes; the segment's texts stay one shared dictionary. | A KLL window of 1,000 rows read cold from a sealed segment, and by `--view-read=pread`. | Same rows; the reported state bytes equal the states' mapped layout plus offsets; the dictionary values array is shared by every window of the segment. | Fails in formats 2 and 3: columns are borrowed, nothing is reported. |
| V19 | No `SIGBUS`: only sealed segments are mapped, and a sealed segment is never shortened. | Read a window of the active segment (by `pread`), seal it, read again (mapped); unlink a mapped segment and read through a held location; restart over a segment with a torn tail. | All reads equal; the torn tail is cut before any mapping; no crash. | Fails: as V2. |
| V20 (format 2; format 4 also holds each read window's rebuilt states) | A query over cold windows allocates only its accumulators. | Dashboard plan, 1k series, 1 h of windows, window cache budget 0, all segments sealed; a counting global allocator in the test binary; `quantile_over_time(0.99, lat[1h])` and `max_over_time(lat[30m])`. | Bytes allocated during the run ≤ accumulators (series × one accumulator state) + output + a fixed bound, and at least 10× below the decoded windows' bytes; same answers as tiering off. | Fails: windows are decoded, and `SummaryMerge` collects them. |
| V21 | Executor: `SummaryMerge` folds batch by batch and accepts mapped states. | Executor test (ASAPPlanner): a stream of 240 batches whose state columns are `Mapped`; a stream mixing owned and mapped batches; Counter windows out of order in the stream. | Same output as over owned states; at most one input batch held at a time; Counter merged in time order. | Fails: no `Mapped` storage; merge collects. |
| V22 | Compressed-sample windows through the data plane. | A plan with a `CompressedSamples` chain (Planner fixture): commit, persist, read sealed and active, restart; a query reading the open window. | Blob bytes on disk equal the block the executor sealed; decoded rows equal the raw samples; the open window's samples are included when `reads_unsealed_window`; decoded rows are not kept after the run. | Fails: no compressed-sample chains in the pinned Planner. |
| B3 | `pread` versus `mmap` (reported). | `examples/view_read_bench.rs` over one 10k-series segment of the dashboard plan: decode each window with `--view-read=mmap` and `pread`, page cache warm and cold. | ns per window and per state by family, bytes copied, `RssAnon`/`RssFile`. | — |

Status of the revision's tests: V2 and V18 (revised) read DDSketch, KLL,
Count-Min and every exact family through mapped views (same answers as
owned states; state bytes inside the mapping); V20 runs as
`tests/view_cold_allocations.rs`; V21 is ASAPPlanner's executor test
`mapped_states.rs` (mapped, owned and mixed windows merge alike; mapped
counter windows out of order merge in time order); its "one input batch at
a time" check could not be made to separate the two merge paths through
the run's reservations and is covered by V20 instead. V22 waits for the
compressed-sample codec, which lives in this repository (a separate PR
implementing the executor's codec trait): the fragments store its blocks
as blobs once it lands.

Parity, crash recovery and eviction are V1, V12 and V15. The test design is
by the author of this document; an independent review is requested in the
PR.

## Implementation plan

| Step | Work |
| --- | --- |
| 0 | V1–V17 and B1–B3, failing |
| 1 | Record v2 and segments: writer, scanner, per-segment dictionary, roll and delete (V2, V3, V9, V12, V13) |
| 2 | Window states and persist acks; startup index without decode (V7, V8, V11) |
| 3 | Window cache: CLOCK, idle time, budget, single flight; lazy cold reads in `read_materialized_view` (V4–V6, V10) |
| 4 | cgroup budget and monitor, jemalloc defaults, metrics (V14, V17) |
| 5 | Parity and stress (V1, V16); B1–B3 and the cgroup run (V15) |
| 6 (revision) | `asap_sketchlib` PR: view layouts, `…View` types, `to_view_bytes`, `merge_into`, estimates, with view-vs-owned tests per family |
| 7 (revision) | ASAPPlanner executor PR: `Mapped` state storage; streaming `SummaryMerge`; estimates and finalize over views (V21); pins the sketchlib commit |
| 8 (revision) | Backend: v2 state columns in view layout; cold reads build `Mapped` columns; fallback families unchanged; compressed-sample blobs (V2 revised, V18 revised, V20, V22); pins both |

## Risks, rollout, and exit criteria

- **Decode CPU.** Without rollup levels the dashboard reads every window
  at every evaluation; a budget below the hot set turns memory into decode
  CPU per query. B1 reports it; the default budget is unbounded outside a
  cgroup.
- **Recency is not the plan's schedule.** A reader with a long interval
  (a 1 h range every 5 min) may find its windows evicted between
  evaluations. The idle time defaults to 60 s (four 15 s dashboard
  refreshes) for that reason; B2 reports the hit ratio.
- **Budget estimate.** Bytes per window come from `Batch` accounting,
  which is about 10 % below the allocator's (KLL: 872 B counted vs 964 B
  allocated); the monitor is the backstop.
- **Format change.** Old view files are not loaded after the upgrade.
- **Rollout.** Tiering is on whenever persistence is on; the cache budget
  is unbounded outside a cgroup, so behavior there changes only by idle
  eviction. `--view-cache-idle-ms 0` turns that off.
- **Exit.** If B1 shows no RSS drop for typical-dashboard at the default
  budget, or V15 still OOMs, the design is revisited before more work.
