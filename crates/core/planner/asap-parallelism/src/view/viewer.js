// The parallelism viewer's page: draws a `asapdb-parallelism/v1` view
// (planner::parallelism_view) with the legend table (legend.json), both
// inlined into the page. No library, no network: one file that opens
// offline. Under Node it only exports the color mapping, the edge grouping
// and the timeline's lane layout, for viewer.test.js.
//
// Two views of the same plan, one tab each:
//
// - Timeline: the view's `timeline` as Rust placed it (lanes = threads,
//   bars = task runs, commits, arrows); the page only maps ticks to pixels
//   and routes each arrow through its receiver lane's gutter.
// - Tasks: each task a box around its nodes.
//
// Tasks layout: data flows top to bottom. The ingest lane sits above the query
// lane; inside a task, leaves come first. Each lane is one row of task
// boxes with a channel above it. Edges between tasks are drawn box to box
// (one per task pair and kind, with a count) through the channels, so they
// never pass over a box: a lane's own edges leave and enter box tops through
// the lane's channel; `via store` edges leave an ingest box's bottom, run in
// the query lane's channel and enter the query box's top. Node-level edges
// appear only for the selected node or task.
'use strict';

// Each view value the page colors, mapped to its legend.json key. An
// unknown value throws: the page never colors a variant it does not know.
const DATA_KEY = Object.freeze({
  none: 'data_none',
  by_series: 'data_by_series',
  by_time: 'data_by_time',
  on_collector: 'data_on_collector',
});
const BUILT_KEY = Object.freeze({
  as_samples_arrive: 'built_as_samples_arrive',
  when_window_closes: 'built_when_window_closes',
  by_collector: 'built_by_collector',
});
const EDGE_KEY = Object.freeze({
  within: 'edge_within',
  waits: 'edge_waits',
  via_store: 'edge_via_store',
  duplicates: 'edge_duplicates',
});
// Timeline: a bar's border by its kind (its fill is DATA_KEY of its data),
// an arrow's stroke by its kind, and the other marks.
const BAR_KEY = Object.freeze({
  as_samples_arrive: 'built_as_samples_arrive',
  when_window_closes: 'built_when_window_closes',
  next_window_run: 'tl_next_window_run',
  by_collector: 'built_by_collector',
  query_run: 'tl_query_run',
  shared_run: 'tl_shared_run',
  waiting: 'tl_waiting',
  // A range step keeps its query task's border: one identity per task.
  range_steps: 'tl_query_run',
  queued_steps: 'tl_queued_steps',
});
// A note's text color by its kind.
const NOTE_KEY = Object.freeze({
  split: 'tl_copies',
  merge: 'merge_point',
  range: 'tl_query_arrival',
  sub_dag: 'tl_copies',
});
const ARROW_KEY = Object.freeze({
  waits: 'edge_waits',
  via_store: 'edge_via_store',
  next_window: 'tl_next_window',
});
const MARK_KEYS = Object.freeze(['tl_window_close', 'tl_commit', 'tl_copies', 'tl_folded', 'tl_query_arrival']);

function lookup(table, value, what) {
  const key = table[value];
  if (key === undefined) throw new Error(`no legend key for ${what} ${JSON.stringify(value)}`);
  return key;
}

/** The legend key of a node placement's fill (its data parallelism). */
function placementKey(placement) {
  return lookup(DATA_KEY, placement.data.kind, 'data parallelism');
}

/** The legend keys of every mark a placement shows: fill, reads all, duplicated, merge point. */
function placementKeys(placement) {
  const keys = [placementKey(placement)];
  if (placement.reads_all) keys.push('reads_all');
  if (placement.duplicated) keys.push('duplicated');
  if (placement.merge_point) keys.push('merge_point');
  return keys;
}

/** The legend key of a task's build timing (its box border); null for a query task. */
function builtKey(task) {
  return task.built == null ? null : lookup(BUILT_KEY, task.built, 'build timing');
}

/** The legend key of an edge. */
function edgeKey(edge) {
  return lookup(EDGE_KEY, edge.kind, 'edge kind');
}

/** The legend keys a timeline bar shows: fill, border, then its marks. */
function barKeys(bar) {
  // fill, border, marks
  const keys = [lookup(DATA_KEY, bar.data.kind, 'data parallelism'), lookup(BAR_KEY, bar.kind, 'bar kind')];
  if (bar.reads_all) keys.push('reads_all');
  if (bar.lanes > 1) keys.push('tl_folded');
  return keys;
}

/** The legend key of a timeline note (its text color). */
function noteKey(note) {
  return lookup(NOTE_KEY, note.kind, 'note kind');
}

/** The legend key of a timeline arrow. */
function arrowKey(arrow) {
  return lookup(ARROW_KEY, arrow.kind, 'arrow kind');
}

/** An entry's text on one tab: its `<tab>_label` when it has one, else its `label`. */
function legendLabel(legend, key, tab) {
  return legend[key][`${tab}_label`] || legend[key].label;
}

/** The legend entries one tab shows, in legend order. */
function legendKeysFor(legend, tab) {
  return Object.keys(legend).filter(key => (legend[key].views || []).includes(tab));
}

/**
 * The rows of each lane's gutter (the strip above the lane): its notes'
 * rows first (`noteRows[lane]`), then one row per arrow into the lane
 * (`rows[i]` for arrow `i`, counted in `counts[lane]`), where the arrow's
 * horizontal run and label go.
 */
function gutterRows(timeline, shown = null) {
  const bars = new Map(timeline.bars.map(bar => [bar.id, bar]));
  // A lane with a bar reading views via store gets a row for its tags.
  const tagRows = timeline.lanes.map(() => 0);
  for (const arrow of timeline.arrows) {
    const to = bars.get(arrow.to);
    if (arrow.kind === 'via_store' && to) tagRows[to.lane] = 1;
  }
  const noteRows = timeline.lanes.map(() => 0);
  const belowRows = timeline.lanes.map(() => 0);
  for (const note of timeline.notes || []) {
    const count = note.below ? belowRows : noteRows;
    count[note.lane] = Math.max(count[note.lane], note.row + 1);
  }
  const counts = timeline.lanes.map(() => 0);
  const rows = timeline.arrows.map((arrow, i) => {
    const to = bars.get(arrow.to);
    if (!to) throw new Error(`arrow to unknown bar ${JSON.stringify(arrow.to)}`);
    if (shown && !shown.has(i)) return null;
    return counts[to.lane]++;
  });
  return {rows, counts, noteRows, tagRows, belowRows};
}

/**
 * The arrows drawn while `selected` (a bar id, or null) is selected: every
 * `waits` and `next window` arrow always; a `via store` arrow only when its
 * reader bar, or a bar of the task that committed it, is selected.
 */
function shownArrows(timeline, selected) {
  const bars = new Map(timeline.bars.map(bar => [bar.id, bar]));
  const commits = new Map(timeline.commits.map(commit => [commit.id, commit]));
  const task = selected && bars.get(selected) ? bars.get(selected).task : null;
  const shown = new Set();
  timeline.arrows.forEach((arrow, i) => {
    if (arrow.kind !== 'via_store') { shown.add(i); return; }
    const from = commits.get(arrow.from) || bars.get(arrow.from);
    if (selected != null && (arrow.to === selected || (from && from.task === task))) shown.add(i);
  });
  return shown;
}

/** The tag on a bar reading views via store, longest first: `reads 3 views (T1, T2)`. */
function readsTags(arrows) {
  const views = arrows.reduce((n, a) => n + a.views.length, 0);
  // A via-store arrow leaves its producer's commit, `<task>@<window>`.
  const producers = [...new Set(arrows.map(a => a.from.split('@')[0]))];
  const noun = views === 1 ? 'view' : 'views';
  return [`reads ${views} ${noun} (${producers.join(', ')})`, `reads ${views} ${noun}`, `${views} ${noun}`];
}

/**
 * The free spans of `[from, to]` on one text row: the row's x range minus
 * every obstacle (a vertical line `{x}` or a box `{left, right}`) that
 * crosses it, each widened by `pad`.
 */
function freeSpans(from, to, obstacles, pad = 3) {
  const cuts = obstacles.map(o => (o.x != null ? [o.x - pad, o.x + pad] : [o.left - pad, o.right + pad]))
    .filter(([a, b]) => b > from && a < to).sort((p, q) => p[0] - q[0]);
  const spans = [];
  let x = from;
  for (const [a, b] of cuts) {
    if (a > x) spans.push([x, a]);
    x = Math.max(x, b);
  }
  if (x < to) spans.push([x, to]);
  return spans;
}

/**
 * The longest of `texts` that fits a free span (`width(text)` wide), and
 * where: in the leftmost span it fits (`anchor` 'start') or the rightmost
 * ('end'). `null` when none fits.
 */
function placeText(spans, texts, width, anchor = 'start') {
  const order = anchor === 'end' ? [...spans].reverse() : spans;
  for (const text of texts) {
    const w = width(text);
    const span = order.find(([a, b]) => b - a >= w);
    if (span) return {text, left: anchor === 'end' ? span[1] - w : span[0], width: w};
  }
  return null;
}

/**
 * A bar's label candidates, longest first: its label, then with its last
 * ` · ` parts dropped one by one down to two (the task and the slice it
 * owns), then its short form (which keeps the slice as a tag).
 */
function labelCandidates(bar) {
  const parts = bar.label.split(' · ');
  const out = [];
  for (let n = parts.length; n >= Math.min(2, parts.length); n--) out.push(parts.slice(0, n).join(' · '));
  // A short form with a slice tag (`T1 %4=0`) keeps the slice; else the
  // label's first part goes before the short form.
  const tag = bar.short.split(' ').slice(1).join(' ');
  if (tag.startsWith('%')) out.push(bar.short);
  else out.push(...[parts[0], bar.short].sort((a, b) => b.length - a.length));
  return [...new Set(out)];
}

/** The color of legend entry `key`, light or dark. */
function legendColor(legend, key, dark) {
  const entry = legend[key];
  if (!entry) throw new Error(`no legend entry ${JSON.stringify(key)}`);
  return dark ? entry.dark : entry.light;
}

/**
 * The edges between tasks, one per (from task, to task, kind), with how
 * many node-level edges each stands for; `within` edges are left out.
 */
function taskEdges(edges) {
  const groups = new Map();
  for (const edge of edges) {
    if (edge.kind === 'within') continue;
    const id = `${edge.from.task}>${edge.to.task}>${edge.kind}`;
    const group = groups.get(id);
    if (group) group.count += 1;
    else groups.set(id, {from: edge.from.task, to: edge.to.task, kind: edge.kind, count: 1});
  }
  return [...groups.values()];
}

function dataText(data) {
  switch (data.kind) {
    case 'by_series': return `×${data.copies} by series_id % ${data.copies}`;
    case 'by_time': return `range queries only: up to ${data.steps_in_flight} steps in flight`;
    case 'on_collector': return 'on the collector';
    default: return 'serial (one copy)';
  }
}

const BUILT_TEXT = {
  as_samples_arrive: 'as samples arrive',
  when_window_closes: 'when the window closes',
  by_collector: 'by the collector',
};

const LANE_TEXT = {
  none: 'no parallelism: one task, one copy',
  data: 'data parallelism inside its one task',
  node: 'node parallelism between tasks',
  mix: 'mix: node parallelism between tasks, data parallelism inside',
};

// ── The page ────────────────────────────────────────────────────────────

function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs || {})) {
    if (name === 'class') node.className = value;
    else if (name === 'style') node.style.cssText = value;
    else node.setAttribute(name, value);
  }
  for (const child of children) {
    if (child == null) continue;
    node.append(child instanceof Node ? child : String(child));
  }
  return node;
}

/** CSS variables `--c-<key>` for every legend entry, light and dark. */
function legendStyle(legend) {
  const vars = dark => Object.keys(legend).map(key => `--c-${key}: ${legendColor(legend, key, dark)};`).join(' ');
  return `:root { ${vars(false)} }\n`
    + `@media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) { ${vars(true)} } }\n`
    + `:root[data-theme="dark"] { ${vars(true)} }\n`;
}

// The duplicated mark: a hatched strip on the node's left edge, so its text
// stays on a plain fill.
const HATCH = 'background-image: repeating-linear-gradient(135deg, transparent 0 3px, var(--c-duplicated) 3px 5px); background-size: 8px 100%; background-repeat: no-repeat';

// Timeline swatches: lines for arrows and close lines, a tick, a bracket,
// and boxes bordered like their bars.
const TIMELINE_SWATCH = {
  tl_next_window: 'border-top: 2px dotted var(--c-tl_next_window); height: 0; border-radius: 0; border-left: 0; border-right: 0; border-bottom: 0',
  tl_window_close: 'border: 0; border-left: 1.5px dashed var(--c-tl_window_close); width: 10px; border-radius: 0',
  tl_commit: 'border: 0; border-left: 3px solid var(--c-tl_commit); width: 8px; border-radius: 0',
  tl_copies: 'border: 2px solid var(--c-tl_copies); border-right: 0; width: 8px; border-radius: 0',
  tl_folded: 'border: 1.5px dashed var(--c-tl_folded)',
  tl_waiting: 'border: 1px solid var(--c-tl_waiting); background-image: repeating-linear-gradient(45deg, transparent 0 3px, var(--c-tl_waiting) 3px 5px)',
  tl_query_run: 'border: 2px solid var(--c-tl_query_run)',
  tl_shared_run: 'border: 2px solid var(--c-tl_shared_run)',
  tl_queued_steps: 'border: 2px dashed var(--c-tl_queued_steps)',
  tl_query_arrival: 'border: 0; border-left: 2px dotted var(--c-tl_query_arrival); width: 8px; border-radius: 0',
};

function swatch(key) {
  if (TIMELINE_SWATCH[key]) return el('i', {class: 'swatch', style: TIMELINE_SWATCH[key]});
  if (key.startsWith('edge_')) {
    const style = key === 'edge_via_store' ? 'dashed' : key === 'edge_duplicates' ? 'dotted' : 'solid';
    return el('i', {class: 'swatch line', style: `border-top-color: var(--c-${key}); border-top-style: ${style}`});
  }
  if (key.startsWith('built_')) return el('i', {class: 'swatch', style: `border-left: 5px solid var(--c-${key})`});
  if (key === 'merge_point') return el('i', {class: 'swatch', style: `border: 3px double var(--c-${key})`});
  if (key === 'reads_all') return el('i', {class: 'swatch', style: `box-shadow: inset -5px 0 0 var(--c-${key})`});
  if (key === 'duplicated') return el('i', {class: 'swatch', style: HATCH});
  return el('i', {class: 'swatch', style: `background: var(--c-${key})`});
}

function nodeStyle(placement) {
  const parts = [`background-color: var(--c-${placementKey(placement)})`];
  if (placement.duplicated) parts.push(HATCH, 'padding-left: 14px');
  if (placement.reads_all) parts.push('box-shadow: inset -5px 0 0 var(--c-reads_all)', 'padding-right: 12px');
  if (placement.merge_point) parts.push('border: 3px double var(--c-merge_point)');
  return parts.join('; ');
}

function nodeMarks(placement, node) {
  const roots = node.root_of && node.root_of.length ? node.root_of.join(', ') : '';
  return [
    placement.data.kind === 'by_series' ? `×${placement.data.copies}` : null,
    placement.data.kind === 'on_collector' ? 'on the collector' : null,
    placement.reads_all ? `reads all ×${placement.reads_all}` : null,
    placement.duplicated ? `dup ×${placement.duplicated.times}` : null,
    placement.merge_point ? `merge: ${placement.merge_point}` : null,
    roots ? `${roots} root` : null,
    roots && placement.data.kind === 'by_time' ? `range queries: ≤${placement.data.steps_in_flight} steps in flight` : null,
  ].filter(Boolean).join(' · ');
}

function render(view, legend) {
  document.head.append(el('style', {}, legendStyle(legend)));
  const nodes = new Map(view.nodes.map(node => [node.id, node]));

  const queries = document.getElementById('queries');
  for (const query of view.queries) {
    queries.append(el('li', {}, el('span', {class: 'qname'}, query.name), el('code', {}, query.text)));
  }
  const legendBox = document.getElementById('legend');
  const showLegend = tab => legendBox.replaceChildren(
    ...legendKeysFor(legend, tab).map(key => el('span', {}, swatch(key), legendLabel(legend, key, tab))));

  const details = document.getElementById('details');
  const LEDE = {
    timeline: 'How the engines run this plan over time. A lane is one thread; a bar is one run of (a copy of) a task, its fill its data parallelism, its border when it is built. '
      + 'Different tasks on different lanes at once are node parallelism; copies of one run side by side (×N) are data parallelism. Solid red arrows: the receiver waits (sync); a query bar\'s "reads N views" tag: it reads stored views (no blocking; click it for the dashed arrows). '
      + 'Schematic time: the order is meaningful, the lengths are not measured. Click a bar for its task.',
    tasks: 'How the engines run this plan; data flows down. A box is one task (node parallelism); a node\'s fill is its data parallelism; mix = node parallelism between tasks, data parallelism inside them. Edges between tasks run box to box; click a node or a task for its details and its node-level edges.',
  };
  const show = (title, rows) => {
    details.replaceChildren(el('h2', {}, title),
      el('dl', {}, ...rows.filter(([, value]) => value !== '' && value != null)
        .flatMap(([name, value]) => [el('dt', {}, name), el('dd', {}, value)])));
  };
  const taskRows = task => [
    ['task', task.label],
    ['data parallelism', dataText(task.data_parallelism)],
    ['built', task.built ? BUILT_TEXT[task.built] : ''],
    ['refresh', task.refresh || ''],
    ['outputs', task.outputs.join(', ')],
    ['waits for', task.waits_for.join(', ') || '-'],
    ['one window at a time', task.built ? (task.one_window_at_a_time ? 'yes' : 'no') : ''],
    ['shared', task.built ? '' : (task.shared ? 'yes: single flight' : 'no')],
    ['why', task.why],
  ];

  const lanes = document.getElementById('lanes');
  const boxes = new Map();
  const buttons = new Map();
  const channels = {};
  let selection = null;
  let draw = () => {};
  const setSelection = (next, button) => {
    for (const b of lanes.querySelectorAll('.selected')) b.classList.remove('selected');
    if (button) button.classList.add('selected');
    selection = next;
    draw();
  };

  const laneMeta = {
    ingest: lane => [el('b', {}, 'ingest'), el('code', {}, `shards ${lane.shards}, close-time workers ${lane.close_time_workers}`)],
    query: lane => [el('b', {}, 'query'), el('code', {}, `workers ${lane.workers}`),
      el('div', {}, `data parallelism by time: up to ${lane.range_steps_in_flight} range steps in flight (range queries only)`),
      el('div', {}, `threads per aggregate: up to ${lane.aggregate_threads}`)],
  };
  for (const name of ['ingest', 'query']) {
    const lane = view[name];
    const row = el('div', {class: 'tasks'});
    for (const task of lane.tasks) {
      const key = builtKey(task);
      const border = key ? `border-left-color: var(--c-${key})` : 'border-left-color: var(--accent)';
      const badges = [task.refresh ? `refresh ${task.refresh}` : null,
        task.one_window_at_a_time ? '1 window at a time' : null,
        name === 'ingest' && task.aggregate_threads > 1 ? `up to ${task.aggregate_threads} threads per aggregate` : null,
        task.waits_for.length ? `waits for ${task.waits_for.join(', ')}` : null].filter(Boolean).join(' · ');
      const body = el('div', {class: 'task-body'});
      // Leaves first: data flows down.
      const layers = [...new Set(task.nodes.map(p => p.layer))].sort((a, b) => a - b);
      for (const layer of layers) {
        const layerRow = el('div', {class: 'row'});
        for (const placement of task.nodes.filter(p => p.layer === layer)) {
          const node = nodes.get(placement.node) || {};
          const marks = nodeMarks(placement, node);
          const button = el('button', {class: 'node', style: nodeStyle(placement), title: dataText(placement.data)},
            `${placement.node} ${node.operator || '?'}${node.metric ? ' ' + node.metric : ''}`,
            marks ? el('span', {class: 'marks'}, marks) : null);
          button.addEventListener('click', event => {
            event.stopPropagation();
            setSelection({task: task.id, node: placement.node}, button);
            show(`node ${placement.node}`, [
              ['operator', `${node.operator || '?'}${node.metric ? ' ' + node.metric : ''}`],
              ['root of', (node.root_of || []).join(', ')],
              ['data parallelism', dataText(placement.data)],
              ['merge point', placement.merge_point || ''],
              ['reads all', placement.reads_all ? `×${placement.reads_all}: each copy scans every sample of the window, keeps 1/${placement.reads_all}` : ''],
              ['duplicated', placement.duplicated ? `×${placement.duplicated.times}: ${placement.duplicated.why}` : ''],
              ['mergeability by series', node.mergeability_by_series],
              ['mergeability by time', node.mergeability_by_time],
              ...taskRows(task),
            ]);
          });
          buttons.set(`${task.id}/${placement.node}`, button);
          layerRow.append(button);
        }
        body.append(layerRow);
      }
      const head = el('button', {class: 'task-head'}, task.label, badges ? el('small', {}, badges) : null);
      const box = el('div', {class: 'task', style: border}, head, body);
      head.addEventListener('click', event => {
        event.stopPropagation();
        setSelection({task: task.id}, box);
        show(`task ${task.id}`, taskRows(task));
      });
      boxes.set(task.id, box);
      row.append(box);
    }
    if (!lane.tasks.length) row.append(el('p', {class: 'lede'}, 'no task'));
    const meta = el('div', {class: 'lane-meta'}, ...laneMeta[name](lane),
      el('div', {}, lane.tasks.length ? LANE_TEXT[lane.kind] : 'no task'));
    channels[name] = el('div', {class: 'channel'});
    lanes.append(el('section', {class: 'lane'}, meta, el('div', {class: 'lane-main'}, channels[name], row)));
  }
  // Parsed as HTML, an <svg> element gets the SVG namespace.
  lanes.insertAdjacentHTML('beforeend', '<svg class="edges"></svg>');
  const svg = lanes.lastElementChild;
  lanes.addEventListener('click', () => {
    setSelection(null, null);
    details.replaceChildren(el('h2', {}, 'Details'), el('p', {class: 'lede'}, 'Click a node or a task.'));
  });
  const groups = taskEdges(view.edges);
  const lane = id => (id.startsWith('T') ? 'ingest' : 'query');
  // A lane's own edges run in its channel; `via store` in the query lane's.
  const channelOf = group => (group.kind === 'via_store' ? 'query' : lane(group.from));
  const TRACK = 9;
  for (const name of ['ingest', 'query']) {
    const tracks = groups.filter(group => channelOf(group) === name).length;
    channels[name].style.height = `${tracks ? (tracks + 1) * TRACK + 6 : 6}px`;
  }
  document.getElementById('footer').textContent = `${view.schema} · ${boxes.size} tasks · ${groups.length} edges between tasks (${view.edges.length} node-level)`;

  draw = () => drawEdges(svg, lanes, {view, groups, boxes, buttons, channels, channelOf, selection, TRACK});
  window.addEventListener('resize', draw);

  const allTasks = new Map([...view.ingest.tasks, ...view.query.tasks].map(task => [task.id, task]));
  const timeline = view.timeline;
  const timelineView = document.getElementById('timeline-view');
  // The sub-DAG of a task, leaves first, as a list.
  const subDag = task => {
    const list = el('ul', {class: 'subdag'});
    for (const placement of task.nodes) {
      const node = nodes.get(placement.node) || {};
      list.append(el('li', {}, `${'  '.repeat(placement.layer)}${placement.node} ${node.operator || '?'}${node.metric ? ' ' + node.metric : ''}`));
    }
    return list;
  };
  const viaStoreText = arrows => arrows.map(a => a.label).join('; ');
  renderTimeline(timelineView, timeline, {
    onSelectBar: bar => {
      const task = allTasks.get(bar.task);
      const bracket = timeline.brackets.find(b => b.task === bar.task && b.start === bar.start && b.track === bar.track);
      const into = timeline.arrows.filter(a => a.to === bar.id && a.kind === 'via_store');
      const notes = timeline.notes.filter(n => n.task === bar.task).map(n => n.texts[0]);
      const rows = [
        ['run', bar.label],
        ['copies', copiesText(bar)],
        ['slice', bar.slice || ''],
        ['split', bracket ? bracket.split : ''],
        ['merge point', bracket && bracket.merge ? `⇒ ${bracket.merge}` : ''],
        ['window', bar.window || ''],
        ['reads all', bar.reads_all ? `×${bar.reads_all}: each copy scans every sample of the window, keeps 1/${bar.reads_all}` : ''],
        ['reads via store', viaStoreText(into)],
        ['thread', timeline.lanes[bar.lane].label],
        ['notes', [...new Set(notes)].join(' · ')],
        ...(task ? taskRows(task) : []),
      ];
      show(`${bar.task}: ${bar.kind.replace(/_/g, ' ')}`, rows);
      if (task) details.append(el('h2', {style: 'margin-top: 12px'}, `sub-DAG of ${task.id} (leaves first)`), subDag(task));
    },
    onSelectArrow: arrow => {
      show(`${arrow.kind.replace(/_/g, ' ')} arrow`, [
        ['what', arrow.label],
        ['views', arrow.views.length ? arrow.views.join(', ') : ''],
        ['from', arrow.from],
        ['to', arrow.to],
        ['kind', arrow.kind === 'waits' ? 'sync: the receiver blocks until the sender is done'
          : arrow.kind === 'via_store' ? 'through the store: no blocking'
            : 'one window at a time: the next window after this one, on the same thread'],
      ]);
    },
  });

  const main = document.getElementById('main');
  const tasksView = document.getElementById('tasks-view');
  const tabs = {timeline: document.getElementById('tab-timeline'), tasks: document.getElementById('tab-tasks')};
  const showTab = tab => {
    for (const [name, button] of Object.entries(tabs)) button.setAttribute('aria-selected', String(name === tab));
    timelineView.hidden = tab !== 'timeline';
    tasksView.hidden = tab !== 'tasks';
    main.className = tab === 'timeline' ? 'timeline' : '';
    document.getElementById('lede').textContent = LEDE[tab];
    details.replaceChildren(el('h2', {}, 'Details'), el('p', {class: 'lede'}, tab === 'timeline' ? 'Click a bar or an arrow.' : 'Click a node or a task.'));
    showLegend(tab);
    if (tab === 'tasks') draw();
  };
  tabs.timeline.addEventListener('click', () => showTab('timeline'));
  tabs.tasks.addEventListener('click', () => showTab('tasks'));
  showTab('timeline');
}

function copiesText(bar) {
  if (!bar.copy) return 'one copy';
  const range = bar.copy.first === bar.copy.last ? `copy ${bar.copy.first}` : `copies ${bar.copy.first}–${bar.copy.last}`;
  return bar.copy.by === 'series'
    ? `× ${bar.copy.of} copies, by series_id % ${bar.copy.of} (this bar: ${range})`
    : `× ${bar.copy.of} steps in flight, by time (this bar: ${range})`;
}

// ── The timeline ────────────────────────────────────────────────────────

const TL = Object.freeze({
  LABEL_W: 210, POOL_H: 20, TRACK_H: 26, BAR_H: 18, GUTTER_ROW: 15, GUTTER_PAD: 5,
  HEADER_ROW: 16, RIGHT_PAD: 24, MIN_SCALE: 0.8, CHAR_W: 5.8, NOTE_CHAR_W: 5.8,
});

const POOL_TEXT = {
  ingest_shards: size => (size === 1 ? 'ingest shards · 1 thread'
    : `ingest shards · ${size} threads · each sample goes to shard series_id % ${size}`),
  collector: () => 'collector',
  close_time_workers: size => `close-time workers · ${size} thread${size === 1 ? '' : 's'}`,
  query_workers: size => `query workers · ${size} thread${size === 1 ? '' : 's'}`,
};

/** The vertical layout: each lane's gutter (notes, then arrows), tracks and pool header. */
function timelineLayout(timeline, headerRows, shown) {
  const {counts, noteRows, tagRows, belowRows} = gutterRows(timeline, shown);
  let y = headerRows * TL.HEADER_ROW + 10;
  const lanes = [];
  const pools = [];
  timeline.lanes.forEach((lane, i) => {
    if (i === 0 || timeline.lanes[i - 1].pool !== lane.pool) {
      pools.push({pool: lane.pool, size: lane.pool_size, y});
      y += TL.POOL_H;
    }
    const gutter = TL.GUTTER_PAD + (noteRows[i] + tagRows[i] + counts[i]) * TL.GUTTER_ROW;
    const bottom = y + gutter + lane.tracks * TL.TRACK_H;
    lanes.push({top: y, gutter, noteRows: noteRows[i], tagRow: tagRows[i] ? noteRows[i] : null,
      arrowBase: noteRows[i] + tagRows[i], tracksTop: y + gutter, bottom,
      below: belowRows[i] ? bottom + 4 : bottom, end: bottom + (belowRows[i] ? 6 + belowRows[i] * TL.GUTTER_ROW : 0)});
    y = lanes[i].end;
  });
  return {lanes, pools, height: y + 8};
}

/** Label rows for the header events, each label in the first row it fits. */
function headerEvents(events, x, measure) {
  const rowsEnd = [];
  for (const event of events) {
    const left = x(event.at) + 3;
    const width = measure(event);
    let row = rowsEnd.findIndex(end => end < left);
    if (row < 0) { row = rowsEnd.length; rowsEnd.push(0); }
    rowsEnd[row] = left + width + 8;
    event.row = row;
  }
  return Math.max(1, rowsEnd.length);
}

/**
 * Draws the timeline; selecting a bar (or a reader's tag) draws again with
 * that bar's via-store arrows shown.
 */
function renderTimeline(container, timeline, handlers) {
  let selected = null;
  const draw = () => {
    container.replaceChildren();
    drawTimeline(container, timeline, handlers, selected, id => { selected = id; draw(); });
  };
  draw();
}

function drawTimeline(container, timeline, {onSelectBar, onSelectArrow}, selected, setSelected) {
  const shown = shownArrows(timeline, selected);
  const width = Math.max(container.clientWidth || 1200, 600);
  const scale = Math.max(TL.MIN_SCALE, (width - TL.LABEL_W - TL.RIGHT_PAD) / timeline.end);
  const x = t => TL.LABEL_W + t * scale;
  const events = [
    ...timeline.windows.filter(w => w.closes).map(w => ({at: w.end, label: `${w.name} closes`, kind: 'close'})),
    ...timeline.arrivals.map(a => ({at: a.at, label: a.label, kind: 'arrival'})),
  ].sort((a, b) => a.at - b.at);
  container.insertAdjacentHTML('beforeend', '<svg class="timeline"></svg>');
  const svg = container.lastElementChild;
  const add = (parent, tag, attrs, style, text) => {
    const node = svgEl(svg, tag, attrs, style);
    if (text != null) node.textContent = text;
    parent.append(node);
    return node;
  };
  // The rendered width of a text at a font size, measured once.
  const probe = add(svg, 'text', {x: '-1000', y: '-1000'}, {fontSize: '11px'});
  const widths = new Map();
  const measure = (text, size = '11px', weight = '400') => {
    const id = `${size}|${weight}|${text}`;
    if (!widths.has(id)) {
      probe.style.fontSize = size;
      probe.style.fontWeight = weight;
      probe.textContent = text;
      widths.set(id, probe.getComputedTextLength());
    }
    return widths.get(id);
  };
  const headerWidth = event => measure(event.label, '11px', event.kind === 'arrival' ? '600' : '400');
  const eventRows = headerEvents(events, x, headerWidth);
  const layout = timelineLayout(timeline, 1 + eventRows, shown);
  const right = Math.max(x(timeline.end), ...events.map(e => x(e.at) + 3 + headerWidth(e))) + TL.RIGHT_PAD;
  svg.setAttribute('width', String(Math.ceil(right)));
  svg.setAttribute('height', String(Math.ceil(layout.height)));
  const defs = add(svg, 'defs');
  for (const key of new Set(Object.values(ARROW_KEY))) {
    const marker = add(defs, 'marker', {id: `tl-arrow-${key}`, viewBox: '0 0 10 10', refX: '9', refY: '5',
      markerWidth: '7', markerHeight: '7', orient: 'auto-start-reverse'});
    add(marker, 'path', {d: 'M0,0 L10,5 L0,10 z'}, {fill: `var(--c-${key})`});
  }
  const hatch = add(defs, 'pattern', {id: 'tl-hatch', width: '6', height: '6', patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)'});
  add(hatch, 'rect', {width: '6', height: '6'}, {fill: 'var(--panel)'});
  add(hatch, 'rect', {width: '2.5', height: '6'}, {fill: 'var(--c-tl_waiting)', opacity: '0.55'});

  const barTop = (lane, track) => layout.lanes[lane].tracksTop + track * TL.TRACK_H + (TL.TRACK_H - TL.BAR_H) / 2;
  const chartTop = layout.pools.length ? layout.pools[0].y : 0;
  // Everything a label must not cross: vertical lines {x, top, bottom} and
  // boxes {left, right, top, bottom}.
  const obstacles = [];
  const crossing = (top, bottom) => obstacles.filter(o => o.bottom > top && o.top < bottom);

  // Lanes: stripes, labels, pool headers.
  const back = add(svg, 'g');
  timeline.lanes.forEach((lane, i) => {
    const geo = layout.lanes[i];
    if (i % 2 === 1) add(back, 'rect', {x: '0', y: String(geo.top), width: String(right), height: String(geo.bottom - geo.top)}, {fill: 'var(--panel-2)', opacity: '0.55'});
    const label = add(back, 'text', {x: '12', y: String(geo.tracksTop + (lane.tracks * TL.TRACK_H) / 2 + 4)}, {}, lane.label);
    if (lane.first !== lane.last) label.setAttribute('class', 'muted');
  });
  for (const pool of layout.pools) {
    add(back, 'line', {x1: '0', x2: String(right), y1: String(pool.y), y2: String(pool.y)}, {stroke: 'var(--line)'});
    add(back, 'text', {x: '8', y: String(pool.y + 14), class: 'pool'}, {}, POOL_TEXT[pool.pool](pool.size));
    obstacles.push({left: 0, right: 8 + POOL_TEXT[pool.pool](pool.size).length * 6.6, top: pool.y, bottom: pool.y + TL.POOL_H});
  }

  // Header: window names, then closes and arrivals; close lines down the chart.
  const header = add(svg, 'g');
  for (const w of timeline.windows) {
    add(header, 'text', {x: String((x(w.start) + x(w.end)) / 2), y: String(TL.HEADER_ROW), 'text-anchor': 'middle', class: 'muted'},
      {fontWeight: '600'}, w.closes ? w.name : `${w.name} (open)`);
    if (w.closes) {
      add(header, 'line', {x1: String(x(w.end)), x2: String(x(w.end)), y1: String(TL.HEADER_ROW + 4), y2: String(layout.height)},
        {stroke: 'var(--c-tl_window_close)', strokeDasharray: '4 3', strokeWidth: '1'});
      obstacles.push({x: x(w.end), top: TL.HEADER_ROW + 4, bottom: layout.height});
    }
  }
  for (const event of events) {
    const y = TL.HEADER_ROW * (2 + event.row);
    const color = event.kind === 'close' ? 'var(--c-tl_window_close)' : 'var(--c-tl_query_arrival)';
    add(header, 'text', {x: String(x(event.at) + 3), y: String(y), class: 'halo'}, {fill: color, fontWeight: event.kind === 'arrival' ? '600' : '400'}, event.label);
  }
  if (!timeline.windows.length) {
    add(header, 'text', {x: String(TL.LABEL_W), y: String(TL.HEADER_ROW), class: 'muted'}, {}, 'no ingest task: no window');
  }
  const queryLanes = timeline.lanes.map((lane, i) => [lane, i]).filter(([lane]) => lane.pool === 'query_workers').map(([, i]) => i);
  for (const arrival of timeline.arrivals) {
    const ax = x(arrival.at);
    const top = queryLanes.length ? layout.lanes[queryLanes[0]].top : chartTop;
    const bottom = queryLanes.length ? layout.lanes[queryLanes[queryLanes.length - 1]].bottom : layout.height;
    add(header, 'line', {x1: String(ax), x2: String(ax), y1: String(TL.HEADER_ROW + 4), y2: String(bottom)},
      {stroke: 'var(--c-tl_query_arrival)', strokeDasharray: '1 3', strokeWidth: '1.5'});
    add(header, 'path', {d: `M${ax - 5},${top - 1} L${ax + 5},${top - 1} L${ax},${top + 6} z`}, {fill: 'var(--c-tl_query_arrival)'});
    obstacles.push({x: ax, top: TL.HEADER_ROW + 4, bottom});
  }

  // Bars.
  const barsLayer = add(svg, 'g');
  const selectable = new Map();
  for (const bar of timeline.bars) {
    const [fill, border] = barKeys(bar);
    const top = barTop(bar.lane, bar.track);
    const bottom = barTop(bar.lane + bar.lanes - 1, bar.track) + TL.BAR_H;
    const left = x(bar.start) + 1.5;
    const w = Math.max(3, x(bar.end) - x(bar.start) - 3);
    obstacles.push({left, right: left + w, top, bottom});
    const g = add(barsLayer, 'g', {class: 'bar'});
    add(g, 'title', {}, {}, [bar.label, copiesText(bar), bar.slice].filter(Boolean).join('\n'));
    const folded = bar.lanes > 1;
    const dashed = folded || bar.kind === 'queued_steps' || bar.kind === 'next_window_run';
    add(g, 'rect', {class: 'body', x: String(left), y: String(top), width: String(w), height: String(bottom - top), rx: '3'}, {
      fill: bar.kind === 'waiting' ? 'url(#tl-hatch)' : `var(--c-${fill})`,
      stroke: `var(--c-${folded ? 'tl_folded' : border})`,
      strokeWidth: bar.kind === 'waiting' ? '1' : '1.8',
      strokeDasharray: dashed ? '4 3' : '',
      opacity: bar.kind === 'queued_steps' ? '0.75' : '1',
    });
    if (bar.reads_all) add(g, 'rect', {x: String(left + w - 5), y: String(top + 2), width: '3', height: String(bottom - top - 4)}, {fill: 'var(--c-reads_all)'});
    const room = w - 8 - (bar.reads_all ? 6 : 0);
    const text = labelCandidates(bar).find(t => measure(t) <= room);
    if (text) {
      add(g, 'text', {x: String(left + 6), y: String((top + bottom) / 2 + 4), class: bar.kind === 'waiting' ? 'halo' : ''},
        folded ? {fill: 'var(--muted)'} : {}, text);
    }
    g.addEventListener('click', event => {
      event.stopPropagation();
      setSelected(bar.id);
      onSelectBar(bar);
    });
    selectable.set(bar.id, g);
  }

  // The vertical spans a mark over lanes `first..=last` on `track` may
  // take: one span when every lane there has one row, else one per lane on
  // that track only, so it never crosses another task's bars.
  const trackSpans = (first, last, track, pad) => {
    const lanes = timeline.lanes.slice(first, last + 1);
    if (lanes.every(lane => lane.tracks === 1)) {
      return [[barTop(first, track) - pad, barTop(last, track) + TL.BAR_H + pad]];
    }
    return lanes.map((_, i) => [barTop(first + i, track) - pad, barTop(first + i, track) + TL.BAR_H + pad]);
  };

  // Copy brackets: a line joining a run's copies across their lanes.
  for (const bracket of timeline.brackets) {
    const bx = x(bracket.start) + 4;
    const g = add(barsLayer, 'g');
    add(g, 'title', {}, {}, [bracket.split, bracket.merge && `⇒ ${bracket.merge}`].filter(Boolean).join('\n'));
    for (const [top, bottom] of trackSpans(bracket.first_lane, bracket.last_lane, bracket.track, -2)) {
      add(g, 'path', {d: `M${bx + 3},${top} H${bx} V${bottom} H${bx + 3}`}, {fill: 'none', stroke: 'var(--c-tl_copies)', strokeWidth: '2'});
      obstacles.push({x: bx, top, bottom});
    }
  }

  // Commits: a tick over the copies they join.
  const commitsById = new Map();
  for (const commit of timeline.commits) {
    const cx = x(commit.at);
    const g = add(barsLayer, 'g');
    add(g, 'title', {}, {}, `${commit.task} commits ${commit.window}: views ${commit.views.join(', ')}`);
    for (const [top, bottom] of trackSpans(commit.first_lane, commit.last_lane, commit.track, 3)) {
      add(g, 'path', {d: `M${cx - 3},${top} H${cx + 3} M${cx},${top} V${bottom} M${cx - 3},${bottom} H${cx + 3}`}, {stroke: 'var(--c-tl_commit)', strokeWidth: '2.5', fill: 'none'});
      obstacles.push({left: cx - 4, right: cx + 4, top, bottom});
    }
    commitsById.set(commit.id, commit);
  }

  // Arrows, routed through the receiver lane's gutter: down (or up) from
  // the sender just right of its end, along the receiver's gutter row,
  // down into the receiver's top. Same lane and row: straight along it.
  for (const [id, node] of selectable) node.classList.toggle('selected', id === selected);
  const {rows} = gutterRows(timeline, shown);
  const bars = new Map(timeline.bars.map(bar => [bar.id, bar]));
  const arrowsLayer = add(svg, 'g');
  const labelsLayer = add(svg, 'g');
  const rowY = (lane, row) => layout.lanes[lane].top + TL.GUTTER_PAD + (layout.lanes[lane].arrowBase + row + 1) * TL.GUTTER_ROW - 3;
  const routed = timeline.arrows.map((arrow, i) => {
    if (rows[i] == null) return null;
    const to = bars.get(arrow.to);
    const from = bars.get(arrow.from);
    const commit = commitsById.get(arrow.from);
    const sx = from ? x(from.end) : x(commit.at);
    const first = from ? from.lane : commit.first_lane;
    const last = from ? from.lane + from.lanes - 1 : commit.last_lane;
    const track = from ? from.track : commit.track;
    const tx = x(to.start) + 1.5;
    const tTop = barTop(to.lane, to.track);
    const gy = rowY(to.lane, rows[i]);
    const sameRow = to.lane >= first && to.lane <= last && to.track === track;
    // Straight along the row only when no bar sits between the two ends.
    const clear = !timeline.bars.some(b => b.id !== to.id && b.track === to.track
      && to.lane >= b.lane && to.lane < b.lane + b.lanes && x(b.end) > sx + 1 && x(b.start) < tx - 1);
    if (sameRow && clear && arrow.kind !== 'next_window') {
      const y = tTop + TL.BAR_H / 2;
      // Its label goes in the gutter row just above, around the arrow.
      return {arrow, gy, from: sx - 30, to: tx + 150, d: `M${sx + 1},${y} H${tx - 1}`};
    }
    // Else up into the receiver's gutter row (its own row, so overlapping
    // arrows stay apart), along it, and down into the receiver.
    const dx = sx + (arrow.kind === 'via_store' ? 3 : 6);
    const sy = sameRow || (to.lane >= first && to.lane <= last) ? tTop - 3
      : to.lane > last ? barTop(last, track) + TL.BAR_H + 3 : barTop(first, track) - 3;
    const ex = Math.min(tx + 8 + rows[i] * 5, x(to.end) - 4);
    obstacles.push({x: dx, top: Math.min(sy, gy), bottom: Math.max(sy, gy)});
    obstacles.push({x: ex, top: gy, bottom: tTop});
    return {arrow, gy, from: Math.min(dx, ex), to: Math.max(dx, ex), d: `M${dx},${sy} V${gy} H${ex} V${tTop - 1}`};
  });
  const placed = [];
  // A label in the row at `y` between `from` and `to`; with `startBy`, only
  // in a free span starting by then (right beside what is at `from`).
  const putLabel = (layer, y, from, to, texts, anchor, style, startBy = null) => {
    const band = [y - 10, y + 1];
    let spans = freeSpans(from, to, [...crossing(...band), ...placed.filter(p => p.top < band[1] && p.bottom > band[0])]);
    if (startBy != null) spans = spans.slice(0, 1).filter(([a]) => a <= startBy);
    const fit = placeText(spans, texts, text => measure(text, style.fontSize, style.fontWeight) + 2, anchor);
    if (!fit) return null;
    placed.push({left: fit.left, right: fit.left + fit.width, top: band[0], bottom: band[1]});
    return add(layer, 'text', {x: String(fit.left), y: String(y - 1), class: 'halo'}, style, fit.text);
  };
  for (const {arrow, gy, from, to, d} of routed.filter(Boolean)) {
    const key = arrowKey(arrow);
    const style = {fill: 'none', stroke: `var(--c-${key})`, strokeWidth: arrow.kind === 'waits' ? '2.2' : '1.5',
      strokeDasharray: arrow.kind === 'via_store' ? '6 4' : arrow.kind === 'next_window' ? '2 3' : ''};
    const g = add(arrowsLayer, 'g', {class: 'bar'});
    add(g, 'title', {}, {}, arrow.label);
    add(g, 'path', {d, 'marker-end': `url(#tl-arrow-${key})`}, style);
    // A wide invisible stroke to click.
    add(g, 'path', {d}, {fill: 'none', stroke: 'transparent', strokeWidth: '9', pointerEvents: 'stroke'});
    g.addEventListener('click', event => {
      event.stopPropagation();
      onSelectArrow(arrow);
    });
    const texts = arrow.kind !== 'via_store' ? [arrow.short]
      : arrow.views.length > 1 ? [arrow.short, `×${arrow.views.length} views`] : [arrow.short, `view ${arrow.views[0]}`];
    const labelStyle = {fill: `var(--c-${key})`, fontSize: '10.5px'};
    // On its own run; else just left of where the run starts.
    if (!putLabel(labelsLayer, gy - 2, from + 2, to - 2, texts, 'start', labelStyle)) {
      putLabel(labelsLayer, gy - 2, Math.max(TL.LABEL_W, from - 140), from - 2, texts, 'end', labelStyle);
    }
  }

  // Notes in each lane's top gutter rows: how data is split, where it goes.
  for (const note of timeline.notes) {
    const geo = layout.lanes[note.lane];
    const y = note.below ? geo.below + (note.row + 1) * TL.GUTTER_ROW - 3
      : geo.top + TL.GUTTER_PAD + (note.row + 1) * TL.GUTTER_ROW - 3;
    putLabel(labelsLayer, y, x(note.at) + 6, Math.min(x(note.until), right) - 4, note.texts, note.anchor,
      {fill: `var(--c-${noteKey(note)})`, fontSize: '10.5px', fontWeight: note.kind === 'merge' || note.kind === 'split' ? '600' : '400'});
  }

  // A tag on each bar reading views via store; clicking it selects the
  // bar, which draws its via-store arrows.
  const reads = new Map();
  for (const arrow of timeline.arrows.filter(a => a.kind === 'via_store')) {
    if (!reads.has(arrow.to)) reads.set(arrow.to, []);
    reads.get(arrow.to).push(arrow);
  }
  for (const [id, arrows] of reads) {
    const bar = bars.get(id);
    const geo = layout.lanes[bar.lane];
    const y = geo.top + TL.GUTTER_PAD + (geo.tagRow + 1) * TL.GUTTER_ROW - 3;
    // Over its own bar's span, else directly right of the bar; never over
    // another bar.
    const style = {fill: 'var(--c-edge_via_store)', fontSize: '10.5px', cursor: 'pointer', textDecoration: 'underline dotted'};
    const beside = x(bar.end) + 3;
    // Beside it only up to the next bar on its row: the tag stays above
    // its own bar or empty track, never above another bar.
    const next = Math.min(right, ...timeline.bars.filter(b => b.lane === bar.lane && b.track === bar.track
      && b.start >= bar.end && b.id !== bar.id).map(b => x(b.start)));
    let tag = null;
    for (const text of readsTags(arrows)) {
      tag = putLabel(labelsLayer, y, x(bar.start) + 2, x(bar.end), [text], 'start', style)
        || putLabel(labelsLayer, y, beside, Math.min(beside + 280, next - 3), [text], 'start', style, beside + 4);
      if (tag) break;
    }
    if (!tag) continue;
    add(tag, 'title', {}, {}, arrows.map(a => a.label).join('\n'));
    tag.addEventListener('click', event => {
      event.stopPropagation();
      setSelected(bar.id);
      onSelectBar(bar);
    });
  }

  svg.addEventListener('click', () => { if (selected != null) setSelected(null); });
}

function svgEl(svg, tag, attrs, style) {
  const node = document.createElementNS(svg.namespaceURI, tag);
  for (const [name, value] of Object.entries(attrs || {})) node.setAttribute(name, value);
  Object.assign(node.style, style || {});
  return node;
}

function strokeStyle(kind, faded) {
  const key = lookup(EDGE_KEY, kind, 'edge kind');
  return {
    fill: 'none',
    stroke: `var(--c-${key})`,
    strokeWidth: kind === 'waits' ? '2.5' : '1.5',
    strokeDasharray: kind === 'via_store' ? '6 4' : kind === 'duplicates' ? '2 3' : '',
    opacity: faded ? '0.25' : '1',
  };
}

/**
 * Draws each task-level edge as an orthogonal path through its channel
 * (box border to box border), then the selected node's or task's
 * node-level edges.
 */
function drawEdges(svg, container, state) {
  const {view, groups, boxes, buttons, channels, channelOf, selection, TRACK} = state;
  const origin = container.getBoundingClientRect();
  const rect = element => {
    const r = element.getBoundingClientRect();
    return {left: r.left - origin.left, right: r.right - origin.left, top: r.top - origin.top,
      bottom: r.bottom - origin.top, x: r.left - origin.left + r.width / 2, width: r.width};
  };
  svg.replaceChildren();
  const defs = svgEl(svg, 'defs');
  for (const key of Object.values(EDGE_KEY)) {
    const marker = svgEl(svg, 'marker', {id: `arrow-${key}`, viewBox: '0 0 10 10', refX: '9', refY: '5',
      markerWidth: '7', markerHeight: '7', orient: 'auto-start-reverse'});
    marker.append(svgEl(svg, 'path', {d: 'M0,0 L10,5 L0,10 z'}, {fill: `var(--c-${key})`}));
    defs.append(marker);
  }
  svg.append(defs);

  // Where each group leaves and enters: a box's top, or (via store) the
  // producing box's bottom. Ends on one side of a box are spread along it,
  // ordered by the other end's position.
  const ends = [];
  for (const group of groups) {
    group.fromSide = group.kind === 'via_store' ? 'bottom' : 'top';
    ends.push({group, task: group.from, side: group.fromSide, other: group.to});
    ends.push({group, task: group.to, side: 'top', other: group.from});
  }
  const bySide = new Map();
  for (const end of ends) {
    const id = `${end.task}/${end.side}`;
    if (!bySide.has(id)) bySide.set(id, []);
    bySide.get(id).push(end);
  }
  for (const list of bySide.values()) {
    const box = boxes.get(list[0].task);
    if (!box) continue;
    const r = rect(box);
    list.sort((a, b) => rect(boxes.get(a.other)).x - rect(boxes.get(b.other)).x);
    list.forEach((end, i) => {
      end.x = r.left + (r.width * (i + 1)) / (list.length + 1);
      end.y = end.side === 'top' ? r.top : r.bottom;
      if (end.task === end.group.from && end.side === end.group.fromSide) end.group.start = end;
      else end.group.end = end;
    });
  }
  // One track per group in its channel, the shortest spans nearest the boxes.
  const selectedTask = selection && selection.task;
  for (const name of Object.keys(channels)) {
    const channel = rect(channels[name]);
    const inChannel = groups.filter(group => channelOf(group) === name && group.start && group.end)
      .sort((a, b) => Math.abs(b.start.x - b.end.x) - Math.abs(a.start.x - a.end.x));
    inChannel.forEach((group, i) => {
      const y = channel.top + TRACK * (i + 1);
      const {start, end} = group;
      const faded = selectedTask != null && group.from !== selectedTask && group.to !== selectedTask;
      const path = svgEl(svg, 'path', {d: `M${start.x},${start.y} V${y} H${end.x} V${end.y}`,
        'marker-end': `url(#arrow-${EDGE_KEY[group.kind]})`}, strokeStyle(group.kind, faded));
      svg.append(path);
      if (group.count > 1) {
        const label = svgEl(svg, 'text', {x: String((start.x + end.x) / 2), y: String(y - 2), 'text-anchor': 'middle'},
          {fill: `var(--c-${EDGE_KEY[group.kind]})`, fontSize: '11px', opacity: faded ? '0.25' : '1'});
        label.textContent = `×${group.count}`;
        svg.append(label);
      }
    });
  }

  // Node-level edges of the selection only.
  if (!selection) return;
  for (const edge of view.edges) {
    const touches = selection.node == null
      ? edge.from.task === selection.task || edge.to.task === selection.task
      : (edge.from.task === selection.task && edge.from.node === selection.node)
        || (edge.to.task === selection.task && edge.to.node === selection.node);
    if (!touches) continue;
    const from = buttons.get(`${edge.from.task}/${edge.from.node}`);
    const to = buttons.get(`${edge.to.task}/${edge.to.node}`);
    if (!from || !to) continue;
    const a = rect(from);
    const b = rect(to);
    // Data flows down: from the producer's bottom to the reader's top, or
    // side by side when they share a row.
    let ay = a.bottom; let by = b.top;
    if (b.bottom <= a.top) { ay = a.top; by = b.bottom; }
    else if (b.top < a.bottom) { ay = (a.top + a.bottom) / 2; by = (b.top + b.bottom) / 2; }
    const bend = Math.max(16, Math.abs(by - ay) / 2);
    const dir = by < ay ? -1 : 1;
    svg.append(svgEl(svg, 'path', {
      d: `M${a.x},${ay} C${a.x},${ay + dir * bend} ${b.x},${by - dir * bend} ${b.x},${by}`,
      'marker-end': `url(#arrow-${EDGE_KEY[edge.kind]})`}, strokeStyle(edge.kind, false)));
  }
}

if (typeof module === 'object' && module.exports) {
  module.exports = {DATA_KEY, BUILT_KEY, EDGE_KEY, BAR_KEY, ARROW_KEY, MARK_KEYS, placementKey, placementKeys, builtKey,
    edgeKey, barKeys, arrowKey, noteKey, NOTE_KEY, legendKeysFor, legendLabel, gutterRows, shownArrows, readsTags, freeSpans, placeText, labelCandidates,
    legendColor, taskEdges};
} else {
  render(JSON.parse(document.getElementById('view-data').textContent),
    JSON.parse(document.getElementById('legend-data').textContent));
}
