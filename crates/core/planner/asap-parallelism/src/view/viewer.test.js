// The page's color mapping (viewer.js) against the legend table
// (legend.json) and the example view the Rust tests pin
// (asap-planner-integration-tests' deployment_phases/data/parallelism-example.view.json):
//   node crates/core/planner/asap-parallelism/src/view/viewer.test.js
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const viewer = require('./viewer.js');
const legend = JSON.parse(fs.readFileSync(path.join(__dirname, 'legend.json'), 'utf8'));
const view = JSON.parse(fs.readFileSync(
  path.join(__dirname,
    '../../../asap-planner-integration-tests/tests/deployment_phases/data/parallelism-example.view.json'), 'utf8'));

const isColor = value => typeof value === 'string' && /^#[0-9a-f]{6}$/i.test(value);

// Every key the mapping tables name has a light and a dark color, and every
// legend entry is reachable from them (or is a node mark).
const mapped = [
  ...Object.values(viewer.DATA_KEY),
  ...Object.values(viewer.BUILT_KEY),
  ...Object.values(viewer.EDGE_KEY),
  ...Object.values(viewer.BAR_KEY),
  ...Object.values(viewer.ARROW_KEY),
  ...viewer.MARK_KEYS,
  'merge_point',
  'reads_all',
  'duplicated',
];
for (const key of mapped) {
  assert.ok(isColor(viewer.legendColor(legend, key, false)), key);
  assert.ok(isColor(viewer.legendColor(legend, key, true)), key);
}
assert.deepEqual([...new Set(mapped)].sort(), Object.keys(legend).sort());

// The values each variant serializes to map to their own keys.
assert.equal(viewer.placementKey({data: {kind: 'none'}}), 'data_none');
assert.equal(viewer.placementKey({data: {kind: 'by_series', copies: 4}}), 'data_by_series');
assert.equal(viewer.placementKey({data: {kind: 'by_time', steps_in_flight: 16}}), 'data_by_time');
assert.equal(viewer.placementKey({data: {kind: 'on_collector'}}), 'data_on_collector');
assert.equal(viewer.builtKey({built: 'as_samples_arrive'}), 'built_as_samples_arrive');
assert.equal(viewer.builtKey({built: 'when_window_closes'}), 'built_when_window_closes');
assert.equal(viewer.builtKey({built: 'by_collector'}), 'built_by_collector');
assert.equal(viewer.builtKey({built: null}), null);
assert.deepEqual(
  viewer.placementKeys({data: {kind: 'by_series', copies: 4}, reads_all: 4, duplicated: {times: 2}, merge_point: 'concatenate'}),
  ['data_by_series', 'reads_all', 'duplicated', 'merge_point']);

// Edges between tasks: one per (from, to, kind), counting node-level edges;
// edges inside a task are not drawn between boxes.
const end = (task, node) => ({task, node});
assert.deepEqual(viewer.taskEdges([
  {from: end('T0', 1), to: end('Q0', 2), kind: 'via_store'},
  {from: end('T0', 3), to: end('Q0', 4), kind: 'via_store'},
  {from: end('T0', 3), to: end('T1', 5), kind: 'waits'},
  {from: end('Q0', 2), to: end('Q0', 6), kind: 'within'},
]), [
  {from: 'T0', to: 'Q0', kind: 'via_store', count: 2},
  {from: 'T0', to: 'T1', kind: 'waits', count: 1},
]);
for (const kind of ['within', 'waits', 'via_store', 'duplicates']) {
  assert.equal(viewer.edgeKey({kind}), `edge_${kind}`);
}

// An unknown value is an error, not a silent default color.
assert.throws(() => viewer.placementKey({data: {kind: 'by_morsel'}}), /no legend key/);
assert.throws(() => viewer.edgeKey({kind: 'teleport'}), /no legend key/);
assert.throws(() => viewer.legendColor(legend, 'nope', false), /no legend entry/);

// Every mark, task and edge of the example view has a color.
assert.equal(view.schema, 'asapdb-parallelism/v1');
let placements = 0;
for (const task of [...view.ingest.tasks, ...view.query.tasks]) {
  const built = viewer.builtKey(task);
  if (built !== null) assert.ok(isColor(viewer.legendColor(legend, built, false)), task.id);
  for (const placement of task.nodes) {
    for (const key of viewer.placementKeys(placement)) {
      assert.ok(isColor(viewer.legendColor(legend, key, false)), `${task.id}/${placement.node} ${key}`);
    }
    placements += 1;
  }
}
assert.ok(placements > 0);
for (const edge of view.edges) {
  assert.ok(isColor(viewer.legendColor(legend, viewer.edgeKey(edge), true)), JSON.stringify(edge));
}

// ── The timeline ────────────────────────────────────────────────────────

// Every bar kind, arrow kind, note kind and mark maps to a legend entry the
// timeline's legend shows; the values each Rust variant serializes to map
// to their own keys.
const timelineLegend = new Set(viewer.legendKeysFor(legend, 'timeline'));
for (const key of [...Object.values(viewer.BAR_KEY), ...Object.values(viewer.ARROW_KEY), ...Object.values(viewer.NOTE_KEY),
  ...viewer.MARK_KEYS, ...Object.values(viewer.DATA_KEY), 'reads_all']) {
  assert.ok(timelineLegend.has(key), `${key} is not in the timeline legend`);
}
assert.deepEqual(Object.keys(viewer.BAR_KEY).sort(), ['as_samples_arrive', 'by_collector', 'next_window_run', 'query_run',
  'queued_steps', 'range_steps', 'shared_run', 'waiting', 'when_window_closes']);
assert.deepEqual(Object.keys(viewer.ARROW_KEY).sort(), ['next_window', 'via_store', 'waits']);
assert.deepEqual(Object.keys(viewer.NOTE_KEY).sort(), ['merge', 'range', 'split', 'sub_dag']);
assert.deepEqual(viewer.barKeys({kind: 'when_window_closes', data: {kind: 'by_series', copies: 4}, reads_all: 4, lanes: 1}),
  ['data_by_series', 'built_when_window_closes', 'reads_all']);
// A range step: filled by time, bordered like its query task's run.
assert.deepEqual(viewer.barKeys({kind: 'range_steps', data: {kind: 'by_time', steps_in_flight: 16}, lanes: 2}),
  ['data_by_time', 'tl_query_run', 'tl_folded']);
assert.equal(viewer.barKeys({kind: 'query_run', data: {kind: 'none'}, lanes: 1})[1], 'tl_query_run');
assert.equal(viewer.arrowKey({kind: 'waits'}), 'edge_waits');
assert.equal(viewer.arrowKey({kind: 'via_store'}), 'edge_via_store');
assert.equal(viewer.arrowKey({kind: 'next_window'}), 'tl_next_window');
assert.equal(viewer.noteKey({kind: 'merge'}), 'merge_point');
assert.throws(() => viewer.barKeys({kind: 'teleport', data: {kind: 'none'}, lanes: 1}), /no legend key/);
assert.throws(() => viewer.arrowKey({kind: 'wormhole'}), /no legend key/);
assert.throws(() => viewer.noteKey({kind: 'gossip'}), /no legend key/);
// Each tab has its own text where they differ; the Tasks tab keeps the
// viewer's original wording.
assert.equal(viewer.legendLabel(legend, 'edge_via_store', 'tasks'), 'via store: a query reads a stored view');
assert.equal(viewer.legendLabel(legend, 'edge_waits', 'tasks'), 'waits: crosses threads with synchronization');
assert.equal(viewer.legendLabel(legend, 'merge_point', 'tasks'), 'merge point (merge rule)');
assert.match(viewer.legendLabel(legend, 'edge_via_store', 'timeline'), /reads N views/);
assert.equal(viewer.legendLabel(legend, 'data_none', 'timeline'), legend.data_none.label);
// The tasks tab keeps its own entries; the timeline drops the dup mark.
assert.ok(viewer.legendKeysFor(legend, 'tasks').includes('duplicated'));
assert.ok(!timelineLegend.has('duplicated'));

// Gutter rows: a lane's notes first, then one row per arrow into it.
const tiny = {
  lanes: [{}, {}, {}],
  bars: [{id: 'a', lane: 0}, {id: 'b', lane: 2}, {id: 'c', lane: 2}, {id: 'd', lane: 1}],
  arrows: [
    {kind: 'via_store', from: 'T0@w2', to: 'b'},
    {kind: 'waits', from: 'a', to: 'c'},
    {kind: 'next_window', from: 'd', to: 'd'},
    {kind: 'via_store', from: 'T1@w2', to: 'b'},
  ],
  notes: [{lane: 0, row: 1}, {lane: 0, row: 0}, {lane: 2, row: 0}, {lane: 1, row: 2, below: true}],
};
assert.deepEqual(viewer.gutterRows(tiny),
  {rows: [0, 1, 0, 2], counts: [0, 1, 3], noteRows: [2, 0, 1], tagRows: [0, 0, 1], belowRows: [0, 3, 0]});
// Only the shown arrows take rows; a reader's lane keeps its tag row.
assert.deepEqual(viewer.gutterRows(tiny, new Set([1, 2])),
  {rows: [null, 0, 0, null], counts: [0, 1, 1], noteRows: [2, 0, 1], tagRows: [0, 0, 1], belowRows: [0, 3, 0]});
assert.deepEqual(viewer.readsTags([
  {views: [28, 37], from: 'T1@w2', label: 'views 28,37 window w2 via store'},
  {views: [29], from: 'T3@w2', label: 'view 29 window 1m ending with w2 via store'},
]), ['reads 3 views (T1, T3)', 'reads 3 views', '3 views']);
assert.throws(() => viewer.gutterRows({lanes: [{}], bars: [], arrows: [{kind: 'waits', from: 'x', to: 'y'}]}), /unknown bar/);

// Free spans and text placement: a label never crosses a line or a box.
assert.deepEqual(viewer.freeSpans(0, 100, [{x: 30}, {left: 60, right: 70}], 2), [[0, 28], [32, 58], [72, 100]]);
assert.deepEqual(viewer.freeSpans(0, 100, [], 2), [[0, 100]]);
const w = text => text.length * 10;
assert.deepEqual(viewer.placeText([[0, 28], [32, 58], [72, 100]], ['long', 'ab'], w),
  {text: 'ab', left: 0, width: 20});
assert.deepEqual(viewer.placeText([[0, 28], [32, 80]], ['long'], w), {text: 'long', left: 32, width: 40});
assert.deepEqual(viewer.placeText([[0, 50], [60, 100]], ['abc'], w, 'end'), {text: 'abc', left: 70, width: 30});
assert.equal(viewer.placeText([[0, 5]], ['abc'], w), null);
// A narrow bar drops its label's last parts, then shows its short form.
assert.deepEqual(viewer.labelCandidates({label: 'T1 copy 0 · series_id % 4 = 0 · w0', short: 'T1 %4=0'}),
  ['T1 copy 0 · series_id % 4 = 0 · w0', 'T1 copy 0 · series_id % 4 = 0', 'T1 %4=0']);
assert.deepEqual(viewer.labelCandidates({label: 'Q0', short: 'Q0'}), ['Q0']);
assert.deepEqual(viewer.labelCandidates({label: 'T2 · next window (w6) · after T2 w2', short: 'T2 next'}),
  ['T2 · next window (w6) · after T2 w2', 'T2 · next window (w6)', 'T2 next', 'T2']);
assert.deepEqual(viewer.labelCandidates({label: 'Q0 (q1) step 2 · t = start+1m', short: 'Q0 step 2'}),
  ['Q0 (q1) step 2 · t = start+1m', 'Q0 (q1) step 2', 'Q0 step 2']);

// The example's timeline: every bar, arrow and note has timeline legend
// colors, every arrow's ends exist, copies say which slice they own.
const timeline = view.timeline;
const ids = new Set([...timeline.bars.map(b => b.id), ...timeline.commits.map(c => c.id)]);
for (const bar of timeline.bars) {
  for (const key of viewer.barKeys(bar)) {
    assert.ok(timelineLegend.has(key), `${bar.id} ${key}`);
    assert.ok(isColor(viewer.legendColor(legend, key, true)), `${bar.id} ${key}`);
  }
  assert.ok(bar.lane + bar.lanes <= timeline.lanes.length, bar.id);
  if (bar.copy) assert.ok(bar.slice, `${bar.id} says no slice`);
}
for (const arrow of timeline.arrows) {
  assert.ok(timelineLegend.has(viewer.arrowKey(arrow)), JSON.stringify(arrow));
  assert.ok(ids.has(arrow.from) && ids.has(arrow.to), JSON.stringify(arrow));
  if (arrow.kind === 'via_store') assert.ok(arrow.views.length > 0, JSON.stringify(arrow));
}
for (const note of timeline.notes) {
  assert.ok(timelineLegend.has(viewer.noteKey(note)) && note.texts.length > 0, JSON.stringify(note));
}
const rows = viewer.gutterRows(timeline);
assert.equal(rows.counts.reduce((a, b) => a + b, 0), timeline.arrows.length);
// Via-store arrows are drawn only for a selected reader or producer bar.
const viaStore = new Set(timeline.arrows.map((a, i) => [a, i]).filter(([a]) => a.kind === 'via_store').map(([, i]) => i));
assert.ok(viaStore.size > 0);
assert.ok([...viewer.shownArrows(timeline, null)].every(i => !viaStore.has(i)));
const intoQ1 = [...viewer.shownArrows(timeline, 'Q1@eval')].filter(i => viaStore.has(i));
assert.deepEqual(intoQ1.map(i => timeline.arrows[i].to), ['Q1@eval', 'Q1@eval']);
const fromT0 = [...viewer.shownArrows(timeline, 'T0@w0#1')].filter(i => viaStore.has(i));
assert.ok(fromT0.length === 2 && fromT0.every(i => timeline.arrows[i].from.startsWith('T0@')));
const t0 = timeline.bars.filter(b => b.task === 'T0' && b.window === 'w0');
assert.deepEqual(t0.map(b => b.lane), [0, 1, 2, 3]);
assert.deepEqual(t0.map(b => b.short), ['T0 %4=0', 'T0 %4=1', 'T0 %4=2', 'T0 %4=3']);
assert.ok(timeline.brackets.every(b => b.split && b.merge), 'every copy group says its split and merge');
assert.ok(timeline.arrows.some(a => a.kind === 'via_store'));
assert.ok(timeline.notes.some(n => n.kind === 'sub_dag' && n.texts[0].includes('copies of Q0')));

console.log(`viewer.test.js: ok (${placements} placements, ${view.edges.length} edges, ${timeline.bars.length} bars, ${timeline.arrows.length} arrows, ${timeline.notes.length} notes)`);
