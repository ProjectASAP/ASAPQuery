// The parallelism viewer's page: draws a `asapdb-parallelism/v1` view
// (planner::parallelism_view) with the legend table (legend.json), both
// inlined into the page. No library, no network: one file that opens
// offline. Under Node it only exports the color mapping and the edge
// grouping, for viewer.test.js.
//
// Layout: data flows top to bottom. The ingest lane sits above the query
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

function swatch(key) {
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
  for (const key of Object.keys(legend)) legendBox.append(el('span', {}, swatch(key), legend[key].label));

  const details = document.getElementById('details');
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
      el('div', {}, `data parallelism by time: up to ${lane.range_steps_in_flight} range steps in flight (range queries only)`)],
  };
  for (const name of ['ingest', 'query']) {
    const lane = view[name];
    const row = el('div', {class: 'tasks'});
    for (const task of lane.tasks) {
      const key = builtKey(task);
      const border = key ? `border-left-color: var(--c-${key})` : 'border-left-color: var(--accent)';
      const badges = [task.refresh ? `refresh ${task.refresh}` : null,
        task.one_window_at_a_time ? '1 window at a time' : null,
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
  draw();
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
  module.exports = {DATA_KEY, BUILT_KEY, EDGE_KEY, placementKey, placementKeys, builtKey, edgeKey, legendColor, taskEdges};
} else {
  render(JSON.parse(document.getElementById('view-data').textContent),
    JSON.parse(document.getElementById('legend-data').textContent));
}
