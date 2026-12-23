//! The time-window lowering: the native operator of a `TimeRange` or a
//! `TimeShift` over raw data or a tumbling-window chain, and the windows a
//! node is read through, above it ([`window_read_above`]) or below it
//! ([`window_below`]), over the shared walks of
//! `asap_types::plan::time_window` run over the nodes being compiled
//! ([`CompileGraph`]).

use super::*;
use planner_types::ir::operator::AtModifier;
use planner_types::ir::properties::ExecutionTiming;
use planner_types::plan::time_window::{
    shift_back_ms_below, windows_computed_from, windows_readers_need, InputRows, InputTimeAccess,
    TimeIndexedPlan,
};
use planner_types::stages::Lifetime;

/// The nodes one compile reads, as the time walks see them: each node's
/// inputs (`dependencies`), the compiled nodes reading it (`consumers`;
/// a materialized view's input is not compiled, so it has none), and the
/// compile roots. A root reached through a node reading
/// `WhatItsReadersRead` reads `AllRows`. A current-time read of any node
/// needs every row ([`TimeIndexedPlan::current_time_read_needs_every_row`]):
/// today's executor store reads a slot only through the windows above it,
/// and reads every slot whole otherwise (#1291).
pub(super) struct CompileGraph<'a> {
    pub(super) nodes: &'a BTreeMap<NodeId, &'a PhysicalASAPDAGNode>,
    pub(super) dependencies: &'a BTreeMap<NodeId, Vec<NodeId>>,
    pub(super) consumers: &'a BTreeMap<NodeId, Vec<NodeId>>,
    pub(super) roots: &'a BTreeSet<NodeId>,
}

impl TimeIndexedPlan for CompileGraph<'_> {
    type Node = NodeId;
    type Child = PhysicalASAPNodeId;

    fn readers_of(&self, node: NodeId) -> Vec<NodeId> {
        self.consumers.get(&node).cloned().unwrap_or_default()
    }

    fn inputs_of(&self, node: NodeId) -> Vec<NodeId> {
        self.dependencies.get(&node).cloned().unwrap_or_default()
    }

    /// An unbound view (a non-root `AcrossEvaluations` ingestion-time node)
    /// reads as if placed at query time. The walks ask this only of
    /// compiled nodes (every reader is one), and such a node is a view this
    /// compile does not bind: it is computed here for the compiled nodes
    /// reading it. Example: the
    /// plan of `sum by (job)(rate(c[5m]))` compiled with no view bound, a
    /// 10 s chain at ingestion time under `TimeRange(5m)`: the chain reads
    /// what its readers read, `(T - 5m, T]`, not only its newest window
    /// `(T - 10s, T]`; a stored `TimeShift(1h)` reads its readers' windows
    /// 1 h back, not only the current time. A planned per-edge read window
    /// replaces this override: such a node then reads the union of its
    /// outgoing edges' windows.
    fn input_time_access(&self, node: NodeId) -> InputTimeAccess {
        let compiled = self.nodes[&node];
        let root = self.roots.contains(&node);
        let timing = match (compiled.output_state.timing, compiled.lifetime) {
            (ExecutionTiming::IngestionTime, Lifetime::AcrossEvaluations(_)) if !root => {
                ExecutionTiming::QueryTime
            }
            (timing, _) => timing,
        };
        let access = InputTimeAccess::of(&compiled.payload, timing, compiled.lifetime);
        match access.reads {
            InputRows::WhatItsReadersRead if root => InputTimeAccess {
                reads: InputRows::AllRows,
                shifts_back_ms: 0,
            },
            _ => access,
        }
    }

    fn current_time_read_needs_every_row(&self, _: NodeId) -> bool {
        true
    }

    fn operator_of(&self, node: NodeId) -> &Payload {
        &self.nodes[&node].payload
    }
}

/// The native operator of `id` when it is a `TimeRange` or a `TimeShift`
/// without an `@` anchor over a `Scan` of a SQL table or a time series, or
/// over a tumbling-window chain (below any stacked `TimeShift`s); `None`
/// for any other node.
///
/// A `TimeRange(w)` over shifts summing to `s` keeps the rows whose time
/// column lies in `(T - s - w, T - s]` at evaluation time `T`
/// ([`time_range_window`]), the window a PromQL selector and a SQL filter
/// against `now()` read; an ingestion run keeps the window ending at its
/// `window_end_ms` ([`Operator::time_range`]). Over a time series a stale
/// marker is not a row, and an instant window keeps each series' (each
/// label set's) latest row. Over a chain of width `c`, it keeps the windows
/// whose `window_end` lies there, `w / c` of them: `c` must divide `w` and
/// `s`, and the window must be a range. A `TimeShift` only moves the window
/// its `TimeRange` reads (the range above applies its offset), so it passes
/// the rows through. A `TimeRange` over a `Scan` may also read through one
/// shift anchored at `@ <t>` ([`below_shifts`]): its window then
/// ends at `t` minus the offsets at and below the anchor in a query run
/// ([`Operator::anchored_at`]). An instant window over a table is refused.
pub(super) fn time_window_operator(
    id: NodeId,
    graph: &CompileGraph<'_>,
    input_schemas: &[SchemaRef],
) -> Result<Option<Operator>, Error> {
    let (nodes, dependencies) = (graph.nodes, graph.dependencies);
    // A range's width and kind (`None` for a shift), and the node it reads.
    let (range, below) = match &nodes[&id].payload {
        Payload::NonASAP(NonASAPOp::TimeRange { range, kind, .. }) => {
            (Some((range, kind)), first_input(id, dependencies))
        }
        Payload::NonASAP(NonASAPOp::TimeShift { .. }) => (None, Some(id)),
        _ => return Ok(None),
    };
    // A semi- or anti-join keeps some of its left input's rows as they are
    // (a free variable's key selection): the range reads its left input's rows.
    let mut below = below;
    while let Some(Payload::NonASAP(op)) = below.map(|node| &nodes[&node].payload) {
        let free_variable_join = op.free_variable_join_where(|right| {
            nodes
                .get(&(*right as NodeId))
                .is_some_and(|node| node.payload.is_free_variable_relation())
        });
        if free_variable_join.is_none() {
            break;
        }
        below = below.and_then(|node| first_input(node, dependencies));
    }
    // A range under one `@ <t>` reads a window that ends at a fixed time; an
    // anchored shift itself evaluates its input at `t` (compiled elsewhere).
    let Some((below, offset_ms, anchor)) = below_shifts(below, nodes, dependencies) else {
        return Ok(None);
    };
    if anchor.is_some() && range.is_none() {
        return Ok(None);
    }
    let chain_width_ms = match &nodes[&below].payload {
        Payload::NonASAP(NonASAPOp::Scan { .. }) => None,
        Payload::ASAP(
            ASAPOp::SummaryTumblingWindowChain {
                tumbling_window_width_ms,
                ..
            }
            | ASAPOp::SummaryMergeWindows {
                tumbling_window_width_ms,
                ..
            },
        ) => Some(
            i64::try_from(*tumbling_window_width_ms)
                .map_err(|_| invalid("tumbling-window width exceeds Int64"))?,
        ),
        _ => return Ok(None),
    };
    let [input] = input_schemas else {
        return Err(invalid("a time range or shift reads one input"));
    };
    let Some((range, kind)) = range else {
        // A shift passes its rows through.
        let columns = input
            .fields
            .iter()
            .enumerate()
            .map(|(i, field)| (field.name.clone(), Expression::Column(i)))
            .collect();
        return Operator::project(input.clone(), columns).map(Some);
    };
    let millis = |ms: u64| i64::try_from(ms).map_err(|_| invalid("a time window overflows Int64"));
    let (end_offset_ms, width_ms) = match anchor {
        Some(_) => {
            if chain_width_ms.is_some() {
                return Err(invalid(
                    "a range over a tumbling-window chain under an @ anchor",
                ));
            }
            let width_ms = i64::try_from(range.expect_value().as_millis())
                .map_err(|_| invalid("a time window overflows Int64"))?;
            (offset_ms, width_ms)
        }
        None => {
            let Some(window) = time_range_window(id, graph) else {
                return Ok(None);
            };
            (
                millis(window.ends_before_evaluation_ms)?,
                millis(window.length_ms)?,
            )
        }
    };
    let time = input
        .time_index
        .ok_or_else(|| invalid("a time range needs its input's time column"))?;
    let (sample_value, latest_per_series) = match (&nodes[&below].payload, kind) {
        (_, TimeRangeKind::Instant) if chain_width_ms.is_some() => {
            return Err(invalid("an instant window over a tumbling-window chain"))
        }
        (Payload::ASAP(_), TimeRangeKind::Range) => {
            let chain_width_ms = chain_width_ms.expect("a chain");
            if width_ms % chain_width_ms != 0 || end_offset_ms % chain_width_ms != 0 {
                return Err(invalid(format!(
                    "a window ({end_offset_ms} ms back, {width_ms} ms wide) is not whole \
                     tumbling windows of {chain_width_ms} ms"
                )));
            }
            (None, None)
        }
        (
            Payload::NonASAP(NonASAPOp::Scan {
                source: planner_types::ir::operator::Source::Table { .. },
                ..
            }),
            TimeRangeKind::Range,
        ) => (None, None),
        (
            Payload::NonASAP(NonASAPOp::Scan {
                source: planner_types::ir::operator::Source::Table { .. },
                ..
            }),
            TimeRangeKind::Instant,
        ) => return Err(invalid("an instant window over a SQL table is unsupported")),
        (_, kind) => {
            let value = named_column(input, &ColumnRef::SampleValue)?;
            // A series is its label set: every column but its time and value.
            let series = (*kind == TimeRangeKind::Instant).then(|| {
                (0..input.fields.len())
                    .filter(|&column| column != value && column != time)
                    .collect()
            });
            (Some(value), series)
        }
    };
    let operator = Operator::time_range(
        input.clone(),
        time,
        end_offset_ms,
        width_ms,
        sample_value,
        latest_per_series,
    )?;
    match anchor {
        Some(at_ms) => operator.anchored_at(at_ms).map(Some),
        None => Ok(Some(operator)),
    }
}

/// The window the `TimeRange` `id` reads, its range over the `TimeShift`s
/// right below it ([`shift_back_ms_below`]): `(T - s - w, T - s]`
/// at evaluation time `T`. `None` when `id` is not a `TimeRange`, or a
/// shift below it has an `@` anchor or the offsets are negative.
pub(super) fn time_range_window(id: NodeId, graph: &CompileGraph<'_>) -> Option<TimeWindow> {
    let Payload::NonASAP(NonASAPOp::TimeRange { range, .. }) = &graph.nodes.get(&id)?.payload
    else {
        return None;
    };
    Some(TimeWindow {
        ends_before_evaluation_ms: shift_back_ms_below(graph, id)?,
        length_ms: u64::try_from(range.expect_value().as_millis()).ok()?,
    })
}

/// The window the `TimeRange` `id` reads under one `@ <t>` below it
/// ([`below_shifts`]), back from `t`, with `t`. `None` when `id` is not a
/// `TimeRange`, no shift below it is anchored at a timestamp, or the
/// offsets at and below the anchor are negative.
///
/// Example: `TimeRange(2m)` over `TimeShift(offset 1m, @ 3420)`: the window
/// ending 60,000 ms before 3,420,000, 120,000 ms long.
pub(super) fn anchored_range_window(
    id: NodeId,
    graph: &CompileGraph<'_>,
) -> Option<(TimeWindow, i64)> {
    let Payload::NonASAP(NonASAPOp::TimeRange { range, .. }) = &graph.nodes.get(&id)?.payload
    else {
        return None;
    };
    let (_, offset_ms, at_ms) = below_shifts(
        first_input(id, graph.dependencies),
        graph.nodes,
        graph.dependencies,
    )?;
    let window = TimeWindow {
        ends_before_evaluation_ms: u64::try_from(offset_ms).ok()?,
        length_ms: u64::try_from(range.expect_value().as_millis()).ok()?,
    };
    Some((window, at_ms?))
}

/// The window back from the evaluation time that the compiled consumers of
/// `id` read ([`windows_readers_need`]): through the
/// `TimeShift`s (without an `@` anchor) above it, a `TimeRange(w)` or a
/// chain of width `w` refreshed as a compile root (its window ending at
/// the evaluation time) over shifts summing to `s` reads `{s, w}`; several
/// read the smallest window holding all of theirs. A chain built for its
/// readers (at query time, or an unbound view,
/// [`CompileGraph::input_time_access`]) builds the windows they read, so
/// the walk passes up through it. `None` when `id` or a shift above it is
/// a compile root, another consumer reads it outside a window, or nothing
/// reads it.
///
/// A `TimeShift` materialized at ingestion time and refreshed as a compile
/// root reads its input at its evaluation time, which this walk reads
/// unbounded (every consumer outside a window is): its refresh over a
/// chain slot is refused ("read unbounded"), and over a raw `Scan` it
/// compiles and reads every row.
///
/// Example: a `Scan` read by a query-time chain of 1-minute windows, which
/// `TimeRange(5m)` and `TimeShift(1m) -> TimeRange(5m)` read, is read for
/// `{0, 6m}`.
pub(super) fn window_read_above(id: NodeId, graph: &CompileGraph<'_>) -> Option<TimeWindow> {
    if graph.roots.contains(&id) {
        return None;
    }
    windows_readers_need(graph, id)?
        .into_iter()
        .map(|(_, window)| window)
        .reduce(TimeWindow::union)
}

/// The window back from the evaluation time of the data `id`'s state
/// summarizes: the smallest window holding every window below it
/// ([`windows_computed_from`]). `None` when none is below it, or one
/// is read through an `@` anchor or a negative offset.
pub(super) fn window_below(id: NodeId, graph: &CompileGraph<'_>) -> Option<TimeWindow> {
    windows_computed_from(graph, id)?
        .into_iter()
        .reduce(TimeWindow::union)
}

pub(super) fn first_input(
    id: NodeId,
    dependencies: &BTreeMap<NodeId, Vec<NodeId>>,
) -> Option<NodeId> {
    dependencies.get(&id).and_then(|d| d.first()).copied()
}

/// The first node at or below `start` that is not a `TimeShift`; `None`
/// when `start` is `None`, a shift has an `@` anchor, or a shift lacks its
/// child.
pub(super) fn node_below_shifts(
    start: Option<NodeId>,
    nodes: &BTreeMap<NodeId, &PhysicalASAPDAGNode>,
    dependencies: &BTreeMap<NodeId, Vec<NodeId>>,
) -> Option<NodeId> {
    match below_shifts(start, nodes, dependencies)? {
        (node, _, None) => Some(node),
        (_, _, Some(_)) => None,
    }
}

/// The sum of the offsets of the `TimeShift`s at and below `start`, down to
/// the first node that is not one; `None` when one of them has an `@`
/// anchor ([`below_shifts`]). A chain built for its readers over them reads
/// its input that much earlier than its readers read it.
///
/// Example: `TimeShift(30s)` over `TimeShift(1m)` over a `Scan`: 90,000.
pub(super) fn offset_ms_of_shifts_below(
    start: Option<NodeId>,
    nodes: &BTreeMap<NodeId, &PhysicalASAPDAGNode>,
    dependencies: &BTreeMap<NodeId, Vec<NodeId>>,
) -> Option<i64> {
    match below_shifts(start, nodes, dependencies)? {
        (_, offset_ms, None) => Some(offset_ms),
        (_, _, Some(_)) => None,
    }
}

/// The first node at or below `start` that is not a `TimeShift`, the sum
/// of the offsets of the shifts passed, and the one of them anchored at `@
/// <t>`, if any, as `t`: a range over them ends that sum before the
/// evaluation time, or before `t` (then only the shifts at and below the
/// anchor count; one above it does not move the window). `None` when
/// `start` is `None`, a shift lacks its child, the sum overflows, or the
/// shifts hold two anchors or one at `@ start()` or `@ end()`.
///
/// Example: `TimeShift(offset 5s, @ 1000)` over `TimeShift(1m)` over a
/// `Scan`: the `Scan`, 65,000 and `Some(1,000,000)`.
fn below_shifts(
    start: Option<NodeId>,
    nodes: &BTreeMap<NodeId, &PhysicalASAPDAGNode>,
    dependencies: &BTreeMap<NodeId, Vec<NodeId>>,
) -> Option<(NodeId, i64, Option<i64>)> {
    let (mut below, mut offset_ms, mut anchor) = (start, 0i64, None::<i64>);
    while let Some(node) = below {
        let Payload::NonASAP(NonASAPOp::TimeShift { shift, .. }) = &nodes[&node].payload else {
            return Some((node, offset_ms, anchor));
        };
        match (shift.at, anchor) {
            (None, _) => offset_ms = offset_ms.checked_add(shift.offset_ms)?,
            (Some(AtModifier::Timestamp(at_ms)), None) => {
                (offset_ms, anchor) = (shift.offset_ms, Some(at_ms));
            }
            (Some(_), _) => return None,
        }
        below = first_input(node, dependencies);
    }
    None
}

/// The first node at or below `node` that is not a `TimeShift`, following
/// each shift's child: a range reads its raw source through any number of
/// stacked shifts. `operator` gives a node's non-ASAP operator (`None` for an
/// ASAP one) and `resolve` a child's node; an error when a child is missing.
pub(crate) fn below_time_shifts<'a, N, C: 'a>(
    mut node: &'a N,
    operator: impl Fn(&'a N) -> Option<&'a NonASAPOp<C>>,
    resolve: impl Fn(&'a C) -> Result<&'a N, Error>,
) -> Result<&'a N, Error> {
    while let Some(NonASAPOp::TimeShift { child, .. }) = operator(node) {
        node = resolve(child)?;
    }
    Ok(node)
}

/// The logical window of the counter evaluation `id`, as `(offset,
/// lookback, anchor)`: it ends `offset` ms before the evaluation time, or
/// before `t` under `@ <t>` (`anchor`), and spans `lookback` ms. It is the
/// union of the range windows the evaluation reads, each moved back by the
/// time shifts below its range (under an anchor, those at and below it):
/// one range for a single build or for the windows of a chain it merges.
/// `None` without a range; an error when the ranges do not form one window.
pub(super) fn counter_window(
    id: NodeId,
    nodes: &BTreeMap<NodeId, &PhysicalASAPDAGNode>,
    dependencies: &BTreeMap<NodeId, Vec<NodeId>>,
) -> Result<Option<(i64, i64, Option<i64>)>, Error> {
    let millis =
        |ms: u128| i64::try_from(ms).map_err(|_| invalid("counter lookback exceeds Int64"));
    let mut pending = vec![id];
    let mut visited = BTreeSet::new();
    // (anchor, offset, end of the window back from the evaluation time or
    // the anchor) per range.
    let mut windows = BTreeSet::new();
    while let Some(ancestor) = pending.pop() {
        if !visited.insert(ancestor) {
            continue;
        }
        // A cover reads its range from levels of one chain, without
        // shifts below it.
        if let Payload::NonASAP(NonASAPOp::TimeRangeCover { range, .. }) = &nodes[&ancestor].payload
        {
            windows.insert((None, 0, millis(range.as_millis())?));
            continue;
        }
        if let Payload::NonASAP(NonASAPOp::TimeRange { range, .. }) = &nodes[&ancestor].payload {
            let (_, offset, anchor) =
                below_shifts(first_input(ancestor, dependencies), nodes, dependencies)
                    .ok_or_else(|| invalid("counter window under an unsupported @ anchor"))?;
            let back = offset
                .checked_add(millis(range.expect_value().as_millis())?)
                .ok_or_else(|| invalid("counter window overflows Int64"))?;
            windows.insert((anchor, offset, back));
            continue;
        }
        pending.extend(dependencies.get(&ancestor).into_iter().flatten().copied());
    }
    let mut windows = windows.into_iter();
    let Some((anchor, offset, mut back)) = windows.next() else {
        return Ok(None);
    };
    // Back-to-back windows, newest first, form one window.
    for (other_anchor, start, end) in windows {
        if other_anchor != anchor || start != back {
            return Err(invalid("counter evaluation has ambiguous logical windows"));
        }
        back = end;
    }
    Ok(Some((offset, back - offset, anchor)))
}
