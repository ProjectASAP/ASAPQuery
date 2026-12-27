//! Time windows relative to an evaluation time, and the walks over a plan
//! that find them, shared by the cost model (retention and a scan's read),
//! Stage 3, the installer's checks and the executor. Four layers:
//!
//! 1. [`TimeWindow`]: the rows `(t - ends_before_evaluation_ms -
//!    length_ms, t - ends_before_evaluation_ms]` at evaluation time t.
//! 2. [`InputTimeAccess`]: how one node reads its time-indexed input,
//!    which rows ([`InputRows`]) and how much earlier its output rows are
//!    than those ([`InputTimeAccess::shifts_back_ms`]).
//! 3. [`TimeIndexedPlan`]: a plan the walks run over (plan nodes, Stage 2's
//!    output `PhysicalASAPMemoCandidates` or executor nodes): each node's readers, inputs, input
//!    time access and operator, and which nodes are raw data.
//! 4. The walks: up from a time-indexed producer (raw data, a chain,
//!    results stored per evaluation time) through its readers, the window
//!    each needs ([`windows_readers_need`]); down from a node, the windows
//!    its result is computed from ([`windows_computed_from`],
//!    [`shift_back_ms_below`]).
//!
//! Example: `sum_over_time(m[5m] offset 1m)` reads `m` through
//! `TimeShift(1m) -> TimeRange(5m)`. The shift reads what its reader
//! reads, one minute earlier (`WhatItsReadersRead`, `shifts_back_ms`
//! 60,000); the range reads `LastWindow { length_ms: 300_000 }`. So `m` is
//! read through `TimeWindow { ends_before_evaluation_ms: 60_000,
//! length_ms: 300_000 }`, `(t - 6m, t - 1m]`, reaching back 360,000 ms.

// The rules here answer per operator, and each lists every operator: a
// wildcard arm would give a new operator a default answer instead of
// failing the build (under `-D warnings`). Clippy does not check
// `matches!` and `let ... else`, so they stay only for a check of one
// variant's identity, where every other operator's answer is "no" by
// definition: "is it a `Scan`" (only a raw scan's read at t needs every
// row), "is it a `TimeShift`" (the shifts directly below a window), and
// the lifetime check "is it stored across evaluations" in
// `InputTimeAccess::of` (`matches!(lifetime, Lifetime::AcrossEvaluations(_))`).
#![warn(
    clippy::wildcard_enum_match_arm,
    clippy::match_wildcard_for_single_variants
)]

use serde::{Deserialize, Serialize};

use crate::ir::operator::arguments::AtModifier;
use crate::ir::operator::arguments::JoinKind;
use crate::ir::operator::asap::ASAPOp;
use crate::ir::operator::node::Operator;
use crate::ir::operator::non_asap::NonASAPOp;
use crate::ir::properties::execution_data_state::ExecutionTiming;
use crate::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use crate::stages::Lifetime;

/// The rows `(t - ends_before_evaluation_ms - length_ms, t -
/// ends_before_evaluation_ms]` at evaluation time t.
///
/// Example: a 5-minute read with offset 1m is `TimeWindow {
/// ends_before_evaluation_ms: 60_000, length_ms: 300_000 }`; it reaches
/// back 360,000 ms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TimeWindow {
    pub ends_before_evaluation_ms: u64,
    pub length_ms: u64,
}

impl TimeWindow {
    /// How far back from t the window reaches: `ends_before_evaluation_ms
    /// + length_ms` (saturating).
    pub fn reaches_back_ms(&self) -> u64 {
        self.ends_before_evaluation_ms
            .saturating_add(self.length_ms)
    }

    /// The smallest window holding both.
    pub fn union(self, other: Self) -> Self {
        let ends_before_evaluation_ms = self
            .ends_before_evaluation_ms
            .min(other.ends_before_evaluation_ms);
        Self {
            ends_before_evaluation_ms,
            length_ms: self
                .reaches_back_ms()
                .max(other.reaches_back_ms())
                .saturating_sub(ends_before_evaluation_ms),
        }
    }

    /// `(start, end]` of the window at evaluation time `evaluation_time_ms`,
    /// in ms (saturating).
    pub fn bounds_ms(&self, evaluation_time_ms: i64) -> (i64, i64) {
        let millis = |ms: u64| i64::try_from(ms).unwrap_or(i64::MAX);
        let end = evaluation_time_ms.saturating_sub(millis(self.ends_before_evaluation_ms));
        (end.saturating_sub(millis(self.length_ms)), end)
    }
}

/// The rows `(start_ms, end_ms]`, in ms since the Unix epoch, whatever the
/// evaluation time: the window a `TimeRange` reads under an absolute `@`
/// anchor ([`absolute_window_computed_from`]).
///
/// Example: `m[2m] @ 3420` is `AbsoluteWindow { start_ms: 3_300_000,
/// end_ms: 3_420_000 }`; with `offset 1m`, 60,000 ms earlier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AbsoluteWindow {
    pub start_ms: i64,
    pub end_ms: i64,
}

impl AbsoluteWindow {
    /// The time it spans, `end_ms - start_ms` (0 when empty or reversed).
    pub fn width_ms(&self) -> u64 {
        u64::try_from(self.end_ms.saturating_sub(self.start_ms)).unwrap_or(0)
    }

    /// The smallest window holding both.
    pub fn union(self, other: Self) -> Self {
        Self {
            start_ms: self.start_ms.min(other.start_ms),
            end_ms: self.end_ms.max(other.end_ms),
        }
    }
}

/// How one node reads its time-indexed input at its evaluation time t
/// ([`Self::of`]).
///
/// | Node | `reads` | `shifts_back_ms` |
/// |---|---|---|
/// | query-time `TimeShift(1h)` | `WhatItsReadersRead` | 3,600,000 |
/// | `TimeShift(1h)` stored at ingestion time | `CurrentTimeOnly` | 3,600,000 |
/// | query-time chain | `WhatItsReadersRead` | 0 |
/// | ingestion-time chain of width w | `LastWindow { length_ms: w }` | 0 |
/// | `TimeRange(5m)` | `LastWindow { length_ms: 300_000 }` | 0 |
/// | any other operator | `CurrentTimeOnly` | 0 |
/// | `TimeShift` with `@` | `AllRows` | 0 |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputTimeAccess {
    /// Which input rows it reads.
    pub reads: InputRows,
    /// How much earlier its output rows are than the rows it read: a
    /// `TimeShift`'s offset, else 0.
    pub shifts_back_ms: i64,
}

/// Which input rows a node reads at its evaluation time t
/// ([`InputTimeAccess::reads`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputRows {
    /// Stores nothing itself: it reads exactly what its readers read
    /// (shifted back). A query-time `TimeShift` without `@`, or a chain
    /// built at query time, which builds the windows its readers read.
    WhatItsReadersRead,
    /// The window `(t - length_ms, t]`: a `TimeRange`'s range, or an
    /// ingestion-time chain's tumbling window (it builds its newest window
    /// from it).
    LastWindow { length_ms: u64 },
    /// Only the rows at t: any other operator, and a `TimeShift` stored at
    /// ingestion time, whose refresh reads its input's newest output.
    CurrentTimeOnly,
    /// Every row, because the time it reads does not depend on t: a
    /// `TimeShift` anchored with `@`.
    AllRows,
}

impl InputTimeAccess {
    /// How `operator`, run at `timing` with `lifetime`, reads its input.
    ///
    /// Example: `TimeRange(5m)` reads `LastWindow { length_ms: 300_000 }`,
    /// shifting back 0; `TimeShift(1h)` at query time reads
    /// `WhatItsReadersRead`, shifting back 3,600,000, and stored at
    /// ingestion time reads `CurrentTimeOnly`, shifting back 3,600,000.
    pub fn of<C>(operator: &Operator<C>, timing: ExecutionTiming, lifetime: Lifetime) -> Self {
        let reads = |reads| Self {
            reads,
            shifts_back_ms: 0,
        };
        // The window a `TimeRange` or a chain covers, read in one place
        // ([`Operator::covered_window_ms`]); only those two arms call this.
        let last_window = || {
            reads(InputRows::LastWindow {
                length_ms: operator
                    .covered_window_ms()
                    .expect("a TimeRange or a tumbling-window chain covers a window"),
            })
        };
        // Every operator is listed, so a new one fails to build here until
        // its input time access is decided.
        match operator {
            Operator::NonASAP(NonASAPOp::TimeShift { shift, .. }) => match shift.at {
                None => Self {
                    reads: match timing == ExecutionTiming::IngestionTime
                        && matches!(lifetime, Lifetime::AcrossEvaluations(_))
                    {
                        true => InputRows::CurrentTimeOnly,
                        false => InputRows::WhatItsReadersRead,
                    },
                    shifts_back_ms: shift.offset_ms,
                },
                Some(_) => reads(InputRows::AllRows),
            },
            // A cover reads each level's windows ending in its range, the
            // whole range from the narrowest level at its edges, its offset
            // before its evaluation time.
            Operator::NonASAP(NonASAPOp::TimeRange { .. }) => last_window(),
            Operator::NonASAP(NonASAPOp::TimeRangeCover { offset_ms, .. }) => Self {
                shifts_back_ms: i64::try_from(*offset_ms).unwrap_or(i64::MAX),
                ..last_window()
            },
            // Wider windows merged from a narrower chain: at ingestion time
            // the narrower windows inside its newest window.
            Operator::ASAP(
                ASAPOp::SummaryTumblingWindowChain { .. } | ASAPOp::SummaryMergeWindows { .. },
            ) => match timing {
                ExecutionTiming::IngestionTime => last_window(),
                ExecutionTiming::QueryTime => reads(InputRows::WhatItsReadersRead),
            },
            // A subquery evaluates its input at other times than its own,
            // but is read here as the rows at t.
            Operator::NonASAP(NonASAPOp::PromqlSubquery { .. }) => {
                reads(InputRows::CurrentTimeOnly)
            }
            // A semi- or anti-join keeps some of its left input's rows as
            // they are (a free variable's key selection, `host IN $Y`), so it reads
            // the rows its readers read: `TimeRange(10m, Semi(Scan, Y))`
            // scans the last 10 minutes.
            Operator::NonASAP(NonASAPOp::Join {
                kind: JoinKind::Semi | JoinKind::Anti,
                ..
            }) => reads(InputRows::WhatItsReadersRead),
            Operator::NonASAP(
                NonASAPOp::Scan { .. }
                | NonASAPOp::Values { .. }
                | NonASAPOp::FreeVariableRelation { .. }
                | NonASAPOp::Filter { .. }
                | NonASAPOp::Project { .. }
                | NonASAPOp::Aggregate { .. }
                | NonASAPOp::Join { .. }
                | NonASAPOp::SetOp { .. }
                | NonASAPOp::Concat { .. }
                | NonASAPOp::Dedup { .. }
                | NonASAPOp::Sort { .. }
                | NonASAPOp::Limit { .. }
                | NonASAPOp::BinaryOp { .. }
                | NonASAPOp::SQLWindowFunc { .. }
                | NonASAPOp::PromqlVectorFromScalar(..)
                | NonASAPOp::PromqlRelabel { .. }
                | NonASAPOp::PromqlInfoEnrich { .. }
                | NonASAPOp::PromqlSeriesSample { .. },
            )
            | Operator::ASAP(
                ASAPOp::SummaryAgg { .. }
                | ASAPOp::SummaryEstimate { .. }
                | ASAPOp::FinalizeExactAccumulator { .. }
                | ASAPOp::MaintainPopulation { .. }
                | ASAPOp::EvaluatePopulation { .. }
                | ASAPOp::SummaryMerge { .. }
                | ASAPOp::SummarySubtract { .. }
                | ASAPOp::SummaryDelete { .. }
                | ASAPOp::SummaryJoin { .. }
                | ASAPOp::Extension { .. },
            ) => reads(InputRows::CurrentTimeOnly),
        }
    }
}

/// A plan the time walks run over: plan nodes, Stage 2's output
/// (`PhysicalASAPMemoCandidates`) or executor nodes.
pub trait TimeIndexedPlan {
    type Node: Copy + Ord;
    /// The child type of the operators it holds.
    type Child;
    /// The nodes that read `node`.
    fn readers_of(&self, node: Self::Node) -> Vec<Self::Node>;
    /// The nodes `node` reads, in input order.
    fn inputs_of(&self, node: Self::Node) -> Vec<Self::Node>;
    /// How `node` reads its time-indexed input ([`InputTimeAccess::of`]).
    fn input_time_access(&self, node: Self::Node) -> InputTimeAccess;
    /// Whether a reader of `node` that reads only the rows at its
    /// evaluation time (`CurrentTimeOnly`) in fact needs every row of
    /// `node`: true for raw data, which is not stored by evaluation time.
    fn current_time_read_needs_every_row(&self, node: Self::Node) -> bool;
    /// `node`'s operator, which the walks down read: a `TimeRange`'s range,
    /// a chain's tumbling window, a `TimeShift`'s offset.
    fn operator_of(&self, node: Self::Node) -> &Operator<Self::Child>;

    /// Whether `node` forwards to its readers the rows it reads, shifted
    /// back, as far back as they read: a query-time `TimeShift` without `@`
    /// or a query-time chain ([`InputRows::WhatItsReadersRead`]). A semi- or
    /// anti-join also reads what its readers read, but outputs only the rows
    /// a free variable selects.
    fn forwards_what_it_reads(&self, node: Self::Node) -> bool {
        self.input_time_access(node).reads == InputRows::WhatItsReadersRead
            && matches!(
                self.operator_of(node),
                Operator::NonASAP(NonASAPOp::TimeShift { .. })
                    | Operator::ASAP(
                        ASAPOp::SummaryTumblingWindowChain { .. }
                            | ASAPOp::SummaryMergeWindows { .. }
                    )
            )
    }
}

/// The plan as installed and costed: its edges give the readers and
/// inputs, each node's operator, timing and lifetime its input time access
/// ([`InputTimeAccess::of`]), and a current-time read of a `Scan` (raw
/// data) needs every row. O(edges) per node asked.
impl TimeIndexedPlan for PhysicalASAPDAG {
    type Node = PhysicalASAPNodeId;
    type Child = PhysicalASAPNodeId;

    fn readers_of(&self, node: PhysicalASAPNodeId) -> Vec<PhysicalASAPNodeId> {
        let edges = self.edges.iter().filter(|edge| edge.producer == node);
        edges.map(|edge| edge.consumer).collect()
    }

    fn inputs_of(&self, node: PhysicalASAPNodeId) -> Vec<PhysicalASAPNodeId> {
        let edges = self.edges.iter().filter(|edge| edge.consumer == node);
        edges.map(|edge| edge.producer).collect()
    }

    fn input_time_access(&self, node: PhysicalASAPNodeId) -> InputTimeAccess {
        let plan_node = plan_node(self, node);
        InputTimeAccess::of(
            &plan_node.payload,
            plan_node.output_state.timing,
            plan_node.lifetime,
        )
    }

    fn current_time_read_needs_every_row(&self, node: PhysicalASAPNodeId) -> bool {
        matches!(
            plan_node(self, node).payload,
            Operator::NonASAP(NonASAPOp::Scan { .. })
        )
    }

    fn operator_of(&self, node: PhysicalASAPNodeId) -> &Operator<PhysicalASAPNodeId> {
        &plan_node(self, node).payload
    }
}

/// The node of `dag` with id `id`.
fn plan_node(
    dag: &PhysicalASAPDAG,
    id: PhysicalASAPNodeId,
) -> &crate::plan::physical_asap_dag::PhysicalASAPDAGNode {
    dag.nodes
        .iter()
        .find(|node| node.id == id)
        .expect("a node of the plan")
}

/// Up: the window each reader of `producer` needs from its rows, walking
/// up through the readers that read `WhatItsReadersRead`. `None`,
/// unbounded, when one reads `AllRows`, a `CurrentTimeOnly` reader reads
/// a producer whose current-time read needs every row (raw data,
/// [`TimeIndexedPlan::current_time_read_needs_every_row`]), or a path's
/// offsets are negative or overflow. The retention `producer` needs is the largest
/// [`TimeWindow::reaches_back_ms`].
///
/// The walk starts at the producer's own `shifts_back_ms` (a stored
/// `TimeShift(1h)` keeps each row an hour before its readers read it).
/// Each reader that reads `WhatItsReadersRead` adds its `shifts_back_ms`
/// and the walk goes on above it; a `LastWindow` reader ends the path with
/// `{offset, length}`; a `CurrentTimeOnly` reader with `{offset, 0}` (raw
/// data: unbounded).
///
/// Example: a `Scan` read by `TimeRange(5m)` and by `TimeShift(1h) ->
/// TimeRange(5m)` is read through `{0, 5m}` and `{1h, 5m}`; the
/// `TimeShift(1h)` itself through `{1h, 5m}`. A chain read by a
/// `TimeShift(1h)` stored at ingestion time is read through `{0, 0}`, its
/// newest window.
pub fn windows_readers_need<P: TimeIndexedPlan>(
    plan: &P,
    producer: P::Node,
) -> Option<Vec<(P::Node, TimeWindow)>> {
    let needs_every_row = plan.current_time_read_needs_every_row(producer);
    let mut windows = Vec::new();
    // (node whose readers are next, the offsets walked through below them)
    let mut pending = vec![(producer, plan.input_time_access(producer).shifts_back_ms)];
    let mut seen = std::collections::BTreeSet::new();
    while let Some((node, offset_ms)) = pending.pop() {
        if !seen.insert((node, offset_ms)) {
            continue;
        }
        for reader in plan.readers_of(node) {
            let access = plan.input_time_access(reader);
            let length_ms = match access.reads {
                InputRows::WhatItsReadersRead => {
                    pending.push((reader, offset_ms.checked_add(access.shifts_back_ms)?));
                    continue;
                }
                // A window read back from the reader's own time shifted
                // back (a cover read under an offset).
                InputRows::LastWindow { length_ms } => {
                    (length_ms, offset_ms.checked_add(access.shifts_back_ms)?)
                }
                InputRows::CurrentTimeOnly if !needs_every_row => (0, offset_ms),
                InputRows::CurrentTimeOnly | InputRows::AllRows => return None,
            };
            let (length_ms, offset_ms) = length_ms;
            windows.push((
                reader,
                TimeWindow {
                    ends_before_evaluation_ms: u64::try_from(offset_ms).ok()?,
                    length_ms,
                },
            ));
        }
    }
    Some(windows)
}

/// The most any reader of `producer` in `plan` reaches back from the
/// evaluation time ([`windows_readers_need`]): each window's
/// `reaches_back_ms` plus the `span_ms` of the reader at its end (a range
/// query's span, for retention; 0 for one execution's read). `None`,
/// unbounded, when one reads it whole (an `@` anchor, or a reader of only
/// the current time over raw data). 0 when nothing reads it. Used by the
/// cost model and Stage 3 for retention and a query-time `Scan`'s read per
/// execution, and by the installer's materialized-view checks.
///
/// Example: `sum_over_time(m[5m] offset 1h)` reads `m` back 1h + 5m,
/// directly or through a query-time chain of 1-minute windows; through an
/// ingestion-time chain of 1-minute windows, `m` is read back 1 minute. A
/// stored `TimeShift(1h)` read by `TimeRange(5m)` is read back 1h + 5m.
///
/// A tumbling-window chain stored at ingestion time over `TimeShift`s
/// summing to `s` keeps each window for the span of data it summarizes,
/// `s` before the time its readers read it ([`shift_ms_below_chain`]), so
/// its rows are read back `s` further: `sum_over_time(m[5m] offset 2m)`
/// through a stored 1-minute chain over `TimeShift(2m)` reads the chain
/// back 7 minutes.
pub fn read_back_ms<P: TimeIndexedPlan>(
    plan: &P,
    producer: P::Node,
    span_ms: impl Fn(P::Node) -> u64,
) -> Option<u64> {
    let stored_chain_shift_ms = match (
        plan.operator_of(producer),
        plan.input_time_access(producer).reads,
    ) {
        (
            Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. }),
            InputRows::LastWindow { .. },
        ) => u64::try_from(shift_ms_below_chain(plan, producer)?).unwrap_or(0),
        _ => 0,
    };
    windows_readers_need(plan, producer)?
        .into_iter()
        .try_fold(0_u64, |most, (reader, window)| {
            Some(
                most.max(
                    window
                        .reaches_back_ms()
                        .checked_add(span_ms(reader))?
                        .checked_add(stored_chain_shift_ms)?,
                ),
            )
        })
}

/// How much earlier than its readers a tumbling-window chain `chain`
/// reads its input: the sum of the offsets of the `TimeShift`s below it,
/// walking down its first input through every node that passes its input
/// rows on with their own times: any node that reads what its readers
/// read ([`InputRows::WhatItsReadersRead`]: a query-time `TimeShift`, a
/// query-time chain, a key-selecting semi-join), and a `Filter`. 0 when
/// none is below it, or below an `@`-anchored shift (it evaluates its
/// input at its own time). `None` when the sum overflows. One rule for the
/// executor (the window a chain builds and the stamps of its windows) and
/// the retention of a stored chain ([`read_back_ms`]).
///
/// Example: a chain over `Filter` over `TimeShift(30s)` over
/// `TimeShift(1m)` over a `Scan`: 90,000.
pub fn shift_ms_below_chain<P: TimeIndexedPlan>(plan: &P, chain: P::Node) -> Option<i64> {
    let mut shift_ms = 0_i64;
    let mut below = plan.inputs_of(chain).first().copied();
    while let Some(node) = below {
        let access = plan.input_time_access(node);
        let passes_rows = access.reads == InputRows::WhatItsReadersRead
            || matches!(
                plan.operator_of(node),
                Operator::NonASAP(NonASAPOp::Filter { .. })
            );
        if !passes_rows {
            break;
        }
        shift_ms = shift_ms.checked_add(access.shifts_back_ms)?;
        below = plan.inputs_of(node).first().copied();
    }
    Some(shift_ms)
}

/// The sum of the offsets of the `TimeShift`s directly below `node`, each
/// the input of the node above it. Over a plan each of these nodes has one
/// input; over Stage 2's output (`PhysicalASAPMemoCandidates`) its inputs
/// are the alternative producers of its one input, and every path down
/// must give the same sum. `None` when one has an `@` anchor, the paths disagree, or the sum
/// is negative or overflows.
///
/// Example: `TimeRange(5m)` over `TimeShift(1m)` over `TimeShift(1h)`:
/// 3,660,000.
pub fn shift_back_ms_below<P: TimeIndexedPlan>(plan: &P, node: P::Node) -> Option<u64> {
    let mut shift_back_ms: Option<i64> = None;
    let mut seen = std::collections::BTreeSet::new();
    // (a node, the offsets of the shifts walked through to it)
    let mut pending = vec![(node, 0i64)];
    while let Some((current, walked_ms)) = pending.pop() {
        if !seen.insert((current, walked_ms)) {
            continue;
        }
        let inputs = plan.inputs_of(current);
        // A path ends at a node with no input, or at an input that is not a
        // shift.
        let mut path_ends = inputs.is_empty();
        for input in inputs {
            if let Operator::NonASAP(NonASAPOp::TimeShift { shift, .. }) = plan.operator_of(input) {
                if shift.at.is_some() {
                    return None;
                }
                pending.push((input, walked_ms.checked_add(shift.offset_ms)?));
            } else {
                path_ends = true;
            }
        }
        if path_ends {
            if shift_back_ms.is_some_and(|sum| sum != walked_ms) {
                return None;
            }
            shift_back_ms = Some(walked_ms);
        }
    }
    u64::try_from(shift_back_ms?).ok()
}

/// Down: the windows of input rows that `node`'s result is computed from:
/// each `TimeRange` at or below it, and each `SummaryTumblingWindowChain`
/// at or below it reached without passing one (its tumbling window), each
/// over the shifts directly below it ([`shift_back_ms_below`]). `None`
/// when one is read through an `@` anchor or a negative offset.
///
/// Example: a merge of `TimeRange(5m)` over a scan and of `TimeShift(1h)
/// -> TimeRange(5m)` over it: `{0, 5m}` and `{1h, 5m}`.
pub fn windows_computed_from<P: TimeIndexedPlan>(
    plan: &P,
    node: P::Node,
) -> Option<Vec<TimeWindow>> {
    let mut windows = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut pending = vec![node];
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let Some(length_ms) = plan.operator_of(id).covered_window_ms() else {
            pending.extend(plan.inputs_of(id));
            continue;
        };
        windows.push(TimeWindow {
            ends_before_evaluation_ms: shift_back_ms_below(plan, id)?,
            length_ms,
        });
    }
    Some(windows)
}

/// The one `@ <t>` the `TimeShift`s directly below `node` are anchored
/// at, as `(t, the sum of the offsets of that shift and of the shifts
/// below it)`: a window over them ends that sum before `t` (a shift above
/// the anchor does not move it). Over Stage 2's output every path down must
/// give the same pair. `None` when a path has no anchor, two, one at `@
/// start()` or `@ end()`, the paths disagree, or a sum overflows.
///
/// Example: `TimeRange(2m)` over `TimeShift(offset 1m, @ 3420)` over
/// `TimeShift(30s)`: `(3_420_000, 90_000)`.
pub(crate) fn anchor_below<P: TimeIndexedPlan>(plan: &P, node: P::Node) -> Option<(i64, i64)> {
    let mut anchor: Option<(i64, i64)> = None;
    let mut seen = std::collections::BTreeSet::new();
    // (a node, the anchor met so far, the offsets counted toward it)
    let mut pending = vec![(node, None::<i64>, 0i64)];
    while let Some((current, at_ms, offset_ms)) = pending.pop() {
        if !seen.insert((current, at_ms, offset_ms)) {
            continue;
        }
        let inputs = plan.inputs_of(current);
        let mut path_ends = inputs.is_empty();
        for input in inputs {
            let Operator::NonASAP(NonASAPOp::TimeShift { shift, .. }) = plan.operator_of(input)
            else {
                path_ends = true;
                continue;
            };
            let next = match (shift.at, at_ms) {
                (None, _) => (at_ms, offset_ms.checked_add(shift.offset_ms)?),
                (Some(AtModifier::Timestamp(t)), None) => (Some(t), shift.offset_ms),
                (Some(_), _) => return None,
            };
            pending.push((input, next.0, next.1));
        }
        if path_ends {
            let ended = (at_ms?, offset_ms);
            if anchor.is_some_and(|anchor| anchor != ended) {
                return None;
            }
            anchor = Some(ended);
        }
    }
    anchor
}

/// Down: whether some window below `node` (each `TimeRange`, and each
/// chain reached without passing one) is read through a `TimeShift`
/// anchored with `@`.
pub(crate) fn anchor_below_any<P: TimeIndexedPlan>(plan: &P, node: P::Node) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    let mut pending = vec![node];
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        if plan.operator_of(id).covered_window_ms().is_none() {
            pending.extend(plan.inputs_of(id));
            continue;
        }
        // The shifts directly below the window.
        let mut below = plan.inputs_of(id);
        while let Some(input) = below.pop() {
            if let Operator::NonASAP(NonASAPOp::TimeShift { shift, .. }) = plan.operator_of(input) {
                if shift.at.is_some() {
                    return true;
                }
                below.extend(plan.inputs_of(input));
            }
        }
    }
    false
}

/// Down: the absolute window of input rows `node`'s result is computed
/// from when every window below it ([`windows_computed_from`]: each
/// `TimeRange`, and each chain reached without passing one) is read under
/// one `@ <t>` with one offset ([`anchor_below`]): their union, ending at
/// `t` minus that offset. `None` when no window is below it, one is not
/// read under such an anchor, or two are read under different anchors or
/// offsets (no one ingestion run builds them).
///
/// Example: `sum(TimeRange(2m))` over `TimeShift(@ 3420)`: `(3_300_000,
/// 3_420_000]`.
pub fn absolute_window_computed_from<P: TimeIndexedPlan>(
    plan: &P,
    node: P::Node,
) -> Option<AbsoluteWindow> {
    let mut window: Option<AbsoluteWindow> = None;
    let mut anchor: Option<(i64, i64)> = None;
    let mut seen = std::collections::BTreeSet::new();
    let mut pending = vec![node];
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let Some(length_ms) = plan.operator_of(id).covered_window_ms() else {
            pending.extend(plan.inputs_of(id));
            continue;
        };
        let (at_ms, offset_ms) = anchor_below(plan, id)?;
        if anchor
            .replace((at_ms, offset_ms))
            .is_some_and(|met| met != (at_ms, offset_ms))
        {
            return None;
        }
        let end_ms = at_ms.checked_sub(offset_ms)?;
        let read = AbsoluteWindow {
            start_ms: end_ms.checked_sub(i64::try_from(length_ms).ok()?)?,
            end_ms,
        };
        window = Some(window.map_or(read, |window| window.union(read)));
    }
    window
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::Slot;

    const FIVE_MINUTES: TimeWindow = TimeWindow {
        ends_before_evaluation_ms: 0,
        length_ms: 300_000,
    };

    /// `(t - 6m, t - 1m]` and `(t - 5m, t]` are both held by `(t - 6m, t]`.
    #[test]
    fn the_union_of_two_windows_holds_both() {
        let shifted = TimeWindow {
            ends_before_evaluation_ms: 60_000,
            length_ms: 300_000,
        };
        assert_eq!(shifted.reaches_back_ms(), 360_000);
        assert_eq!(
            shifted.union(FIVE_MINUTES),
            TimeWindow {
                ends_before_evaluation_ms: 0,
                length_ms: 360_000
            }
        );
        assert_eq!(shifted.bounds_ms(1_000_000), (640_000, 940_000));
    }

    /// The operators whose input time access is a decision, not the rows
    /// at t: `TimeShift` by timing and lifetime, `@ end`, `TimeRange` and
    /// the chain, plus `PromqlSubquery`, which keeps reading the rows at t
    /// although it evaluates its input at other times. Pins the operators
    /// that exist today; a new operator fails to build in
    /// [`InputTimeAccess::of`], and its decision gets a row here.
    #[test]
    fn operators_with_a_time_access_decision() {
        use crate::ir::operator::{AggIntent, AtModifier, Reduction, TimeShift};
        use crate::ir::scalar::ColumnRef;
        use crate::ir::schema::FieldDataType;
        use crate::ir::TimeRangeKind;
        use crate::stages::StorageMedium;
        use crate::summary_type::{SketchAlgorithm, SummaryUpdate};
        use std::time::Duration;
        use ExecutionTiming::{IngestionTime, QueryTime};
        use InputRows::*;

        let non_asap = |op: NonASAPOp<u32>| Operator::NonASAP(op);
        let shift = |at| {
            non_asap(NonASAPOp::TimeShift {
                shift: TimeShift {
                    offset_ms: 3_600_000,
                    at,
                },
                child: 0,
            })
        };
        let chain = || {
            Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
                child: 0,
                summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
                input: SummaryUpdate::column(ColumnRef::SampleValue),
                reduction: Reduction::PerEntity,
                filter: None,
                tumbling_window_width_ms: 60_000,
            })
        };
        let subquery = non_asap(NonASAPOp::PromqlSubquery {
            range: Duration::from_secs(300),
            resolution: None,
            child: 0,
        });
        let aggregate = non_asap(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::PerEntity),
            measures: vec![Slot::Value(AggIntent::Rate)],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: 0,
        });
        // A semi- or anti-join keeps its left rows as they are, so it reads
        // what its readers read; an inner join pairs rows at t.
        let join = |kind| {
            non_asap(NonASAPOp::Join {
                kind,
                pred: crate::ir::Predicate(crate::ir::ScalarExpr::Column(0)),
                left: 0,
                right: 1,
            })
        };
        let stored = Lifetime::AcrossEvaluations(StorageMedium::Memory);
        let once = Lifetime::OneEvaluation(StorageMedium::Memory);
        let access = |reads, shifts_back_ms| InputTimeAccess {
            reads,
            shifts_back_ms,
        };
        let table: Vec<(Operator<u32>, ExecutionTiming, Lifetime, InputTimeAccess)> = vec![
            (
                shift(None),
                QueryTime,
                once,
                access(WhatItsReadersRead, 3_600_000),
            ),
            (
                shift(None),
                IngestionTime,
                once,
                access(WhatItsReadersRead, 3_600_000),
            ),
            (
                shift(None),
                IngestionTime,
                stored,
                access(CurrentTimeOnly, 3_600_000),
            ),
            (
                shift(Some(AtModifier::End)),
                QueryTime,
                once,
                access(AllRows, 0),
            ),
            (
                non_asap(NonASAPOp::TimeRange {
                    range: Slot::Value(Duration::from_secs(300)),
                    kind: TimeRangeKind::Range,
                    child: 0,
                }),
                QueryTime,
                once,
                access(LastWindow { length_ms: 300_000 }, 0),
            ),
            (chain(), QueryTime, once, access(WhatItsReadersRead, 0)),
            (
                chain(),
                IngestionTime,
                stored,
                access(LastWindow { length_ms: 60_000 }, 0),
            ),
            (subquery, QueryTime, once, access(CurrentTimeOnly, 0)),
            (aggregate, IngestionTime, stored, access(CurrentTimeOnly, 0)),
            (
                join(JoinKind::Semi),
                QueryTime,
                once,
                access(WhatItsReadersRead, 0),
            ),
            (
                join(JoinKind::Anti),
                QueryTime,
                once,
                access(WhatItsReadersRead, 0),
            ),
            (
                join(JoinKind::Inner),
                QueryTime,
                once,
                access(CurrentTimeOnly, 0),
            ),
        ];
        for (operator, timing, lifetime, expected) in table {
            assert_eq!(
                InputTimeAccess::of(&operator, timing, lifetime),
                expected,
                "{operator:?} at {timing:?}, {lifetime:?}"
            );
        }
    }

    /// A hand-built plan: each node's readers and input time access, and
    /// whether node 0 is raw data. The walks up read only these.
    struct Plan<R, A> {
        readers: R,
        access: A,
        raw_data: bool,
        operator: Operator<u32>,
    }

    impl<R: Fn(u32) -> Vec<u32>, A: Fn(u32) -> InputTimeAccess> TimeIndexedPlan for Plan<R, A> {
        type Node = u32;
        type Child = u32;
        fn readers_of(&self, node: u32) -> Vec<u32> {
            (self.readers)(node)
        }
        fn inputs_of(&self, _: u32) -> Vec<u32> {
            Vec::new()
        }
        fn input_time_access(&self, node: u32) -> InputTimeAccess {
            (self.access)(node)
        }
        fn current_time_read_needs_every_row(&self, node: u32) -> bool {
            self.raw_data && node == 0
        }
        fn operator_of(&self, _: u32) -> &Operator<u32> {
            &self.operator
        }
    }

    /// The plan of `readers` and `access`, node 0 raw data when `raw_data`.
    fn plan<R, A>(readers: R, access: A, raw_data: bool) -> Plan<R, A> {
        Plan {
            readers,
            access,
            raw_data,
            // Read only by the walks down, which these tests do not run.
            operator: Operator::NonASAP(NonASAPOp::TimeRange {
                range: Slot::Value(std::time::Duration::from_secs(300)),
                kind: crate::ir::TimeRangeKind::Range,
                child: 0,
            }),
        }
    }

    /// At query time a `TimeShift(1h)` and a chain forward what they read; a
    /// semi- or anti-join reads what its readers read too, but outputs only
    /// the rows a free variable selects; a `TimeRange(5m)` reads its own window.
    #[test]
    fn a_shift_or_chain_forwards_what_it_reads_and_a_join_does_not() {
        use crate::ir::operator::Reduction;
        use crate::ir::scalar::ColumnRef;
        use crate::ir::schema::FieldDataType;
        use crate::summary_type::{SketchAlgorithm, SummaryUpdate};
        let forwards = |operator: Operator<u32>| {
            let access = InputTimeAccess::of(&operator, ExecutionTiming::QueryTime, Lifetime::None);
            let plan = Plan {
                readers: |_: u32| Vec::new(),
                access: move |_: u32| access,
                raw_data: false,
                operator,
            };
            plan.forwards_what_it_reads(0)
        };
        let shift = Operator::NonASAP(NonASAPOp::TimeShift {
            shift: crate::ir::operator::arguments::TimeShift {
                offset_ms: 3_600_000,
                at: None,
            },
            child: 0,
        });
        let chain = Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 60_000,
        });
        let join = |kind| {
            Operator::NonASAP(NonASAPOp::Join {
                kind,
                // Which rows it keeps does not matter here.
                pred: crate::ir::scalar::Predicate(crate::ir::scalar::ScalarExpr::Column(1)),
                left: 0,
                right: 1,
            })
        };
        let range = Operator::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(std::time::Duration::from_secs(300)),
            kind: crate::ir::TimeRangeKind::Range,
            child: 0,
        });
        assert!(forwards(shift));
        assert!(forwards(chain));
        assert!(!forwards(join(JoinKind::Semi)));
        assert!(!forwards(join(JoinKind::Anti)));
        assert!(!forwards(range));
    }

    /// Nodes 0 (a scan) ← 1 `TimeRange(5m)`, and 0 ← 2 `TimeShift(1h)` ← 3
    /// `TimeRange(5m)`; node 4, a reader at the evaluation time, reads 0
    /// too. The scan is read through `{0, 5m}` and `{1h, 5m}`, the shift
    /// through `{1h, 5m}`; the reader at the evaluation time reads raw data
    /// whole. A shift stored at ingestion time ([`InputTimeAccess::of`]) is
    /// read through `{1h, 5m}` too, and reads its input through `{0, 0}`,
    /// its newest output, or, raw data, unbounded.
    #[test]
    fn readers_read_a_producer_through_the_shifts_above_it() {
        let readers = |node: u32| -> Vec<u32> {
            match node {
                0 => vec![1, 2],
                2 => vec![3],
                _ => vec![],
            }
        };
        let reads = |reads| InputTimeAccess {
            reads,
            shifts_back_ms: 0,
        };
        let access = |node: u32| match node {
            1 | 3 => reads(InputRows::LastWindow { length_ms: 300_000 }),
            2 => InputTimeAccess {
                reads: InputRows::WhatItsReadersRead,
                shifts_back_ms: 3_600_000,
            },
            _ => reads(InputRows::CurrentTimeOnly),
        };
        let mut windows = windows_readers_need(&plan(readers, access, true), 0).unwrap();
        // The shift itself is read an hour back too: what it stores is read
        // an hour after it is stored.
        assert_eq!(
            windows_readers_need(&plan(readers, access, false), 2),
            Some(vec![(
                3,
                TimeWindow {
                    ends_before_evaluation_ms: 3_600_000,
                    length_ms: 300_000
                }
            )])
        );
        windows.sort();
        assert_eq!(
            windows,
            vec![
                (1, FIVE_MINUTES),
                (
                    3,
                    TimeWindow {
                        ends_before_evaluation_ms: 3_600_000,
                        length_ms: 300_000
                    }
                )
            ]
        );
        // Stored at ingestion time, the shift keeps the hour itself: it is
        // still read through `{1h, 5m}`, and the producer below it (here a
        // chain, not raw data) only through its newest output, `{0, 0}`.
        let shift = Operator::<u32>::NonASAP(NonASAPOp::TimeShift {
            shift: crate::ir::operator::arguments::TimeShift {
                offset_ms: 3_600_000,
                at: None,
            },
            child: 0,
        });
        let stored_shift = InputTimeAccess::of(
            &shift,
            ExecutionTiming::IngestionTime,
            Lifetime::AcrossEvaluations(crate::stages::StorageMedium::Memory),
        );
        assert_eq!(
            stored_shift,
            InputTimeAccess {
                reads: InputRows::CurrentTimeOnly,
                shifts_back_ms: 3_600_000
            }
        );
        let stored = |node: u32| match node {
            2 => stored_shift,
            node => access(node),
        };
        assert_eq!(
            windows_readers_need(&plan(readers, stored, false), 2),
            windows_readers_need(&plan(readers, access, false), 2)
        );
        // Over raw data, which has no newest output, it reads unbounded.
        assert_eq!(windows_readers_need(&plan(readers, stored, true), 0), None);
        let mut windows = windows_readers_need(&plan(readers, stored, false), 0).unwrap();
        windows.sort();
        assert_eq!(
            windows,
            vec![
                (1, FIVE_MINUTES),
                (
                    2,
                    TimeWindow {
                        ends_before_evaluation_ms: 0,
                        length_ms: 0
                    }
                )
            ]
        );
        let with_reader_at_evaluation = |node: u32| match node {
            0 => vec![1, 4],
            _ => vec![],
        };
        assert_eq!(
            windows_readers_need(&plan(with_reader_at_evaluation, access, true), 0),
            None
        );
        assert_eq!(
            windows_readers_need(&plan(with_reader_at_evaluation, access, false), 0)
                .map(|windows| windows.len()),
            Some(2)
        );
    }
}
