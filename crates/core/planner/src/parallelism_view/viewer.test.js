// The page's color mapping (viewer.js) against the legend table
// (legend.json) and the example view the Rust tests pin
// (tests/data/parallelism-example.view.json):
//   node crates/core/planner/src/parallelism_view/viewer.test.js
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const viewer = require('./viewer.js');
const legend = JSON.parse(fs.readFileSync(path.join(__dirname, 'legend.json'), 'utf8'));
const view = JSON.parse(fs.readFileSync(
  path.join(__dirname, '../../tests/data/parallelism-example.view.json'), 'utf8'));

const isColor = value => typeof value === 'string' && /^#[0-9a-f]{6}$/i.test(value);

// Every key the mapping tables name has a light and a dark color, and every
// legend entry is reachable from them (or is a node mark).
const mapped = [
  ...Object.values(viewer.DATA_KEY),
  ...Object.values(viewer.BUILT_KEY),
  ...Object.values(viewer.EDGE_KEY),
  'merge_point',
  'reads_all',
  'duplicated',
];
for (const key of mapped) {
  assert.ok(isColor(viewer.legendColor(legend, key, false)), key);
  assert.ok(isColor(viewer.legendColor(legend, key, true)), key);
}
assert.deepEqual([...mapped].sort(), Object.keys(legend).sort());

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
console.log(`viewer.test.js: ok (${placements} placements, ${view.edges.length} edges)`);
