//! The unified operator node: one node type before and after ASAP
//! optimization. A node is an operator plus the common planning properties
//! every traversal needs (output category and schema).
//! Physical properties (timing, lifetime, schedule) are not on the node:
//! each physical candidate holds its own
//! ([`crate::stages::PhysicalCandidate::properties`]).

// The questions answered here per operator (e.g. the window it covers)
// list every operator: a wildcard arm would give a new operator a default
// answer instead of failing the build (under `-D warnings`). Clippy does
// not check `if let` and `matches!`, so they stay only for a check of one
// variant's identity, where every other operator's answer is "no" by
// definition: "is it a `Scan`" (`scanned_sources`: only a scan reads a
// source itself) and "is it an ASAP operator" (`is_asap`).
#![warn(
    clippy::wildcard_enum_match_arm,
    clippy::match_wildcard_for_single_variants
)]

use std::collections::{BTreeSet, HashSet};
use std::rc::Rc;

use serde::{Deserialize, Serialize};

use super::arguments::{AtModifier, JoinKind, Source, TimeShift};
use super::asap::ASAPOp;
use super::input::OperatorInput;
use super::non_asap::NonASAPOp;
use super::AggIntent;
use crate::ir::schema::Schema;
use crate::ir::SchemaDerivationError;
use crate::ir::{FreeVariableId, Slot};

/// The output category of an operator, derived from the operation and its
/// inputs. Matching column schemas do not make categories interchangeable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorResultKind {
    Relation,
    InstantVector,
    RangeVector,
    /// Unfinalized summary / accumulator state.
    State,
}

/// The operation a node performs: an ordinary query operator or an ASAP
/// summary operator. Either category can consume the other's output.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Operator<C = Rc<OperatorNode>> {
    NonASAP(NonASAPOp<C>),
    ASAP(ASAPOp<C>),
}

impl<C> Operator<C> {
    pub fn children(&self) -> Vec<&C> {
        match self {
            Operator::NonASAP(op) => op.children(),
            Operator::ASAP(op) => op.children(),
        }
    }

    /// `self` with `f` applied to each child, in [`Self::children`] order.
    /// `f` may change the reference type, e.g. from `Rc<OperatorNode>` to a
    /// node id.
    pub fn map_children<D>(&self, f: impl FnMut(&C) -> D) -> Operator<D> {
        match self {
            Operator::NonASAP(op) => Operator::NonASAP(op.map_children(f)),
            Operator::ASAP(op) => Operator::ASAP(op.map_children(f)),
        }
    }

    pub fn kind_name(&self) -> &'static str {
        match self {
            Operator::NonASAP(op) => op.kind_name(),
            Operator::ASAP(op) => op.kind_name(),
        }
    }

    /// Whether it reads its input `input` off its own evaluation grid on
    /// purpose: a `SummaryMergeWindows`'s narrower chain (merged into wider
    /// windows), or a `TimeRangeCover`'s wider levels (it takes only their
    /// whole windows inside its range; its narrowest level, last, is on its
    /// grid). Such a read is exact only when that input's windows are
    /// anchored at the epoch: stored at ingestion time, which Stage 3
    /// requires. Pass 2's grid check and Stage 3's delivery check both
    /// exempt exactly these reads. Example: a cover over 5 min and 15 s
    /// levels read every 15 s reads input 0 off the grid, not input 1.
    pub fn reads_input_off_the_grid(&self, input: usize) -> bool {
        match self {
            Operator::ASAP(ASAPOp::SummaryMergeWindows { .. }) => input == 0,
            Operator::NonASAP(NonASAPOp::TimeRangeCover { levels, .. }) => input + 1 < levels.len(),
            Operator::NonASAP(_) | Operator::ASAP(_) => false,
        }
    }

    /// Its tumbling-window width when it is a `SummaryTumblingWindowChain`,
    /// in ms; `None` for every other operator. E.g. a chain of 1-minute
    /// windows: `Some(60_000)`; `TimeRange(5m)`: `None`.
    pub fn chain_tumbling_window_width_ms(&self) -> Option<u64> {
        match self {
            Operator::ASAP(
                ASAPOp::SummaryTumblingWindowChain {
                    tumbling_window_width_ms,
                    ..
                }
                | ASAPOp::SummaryMergeWindows {
                    tumbling_window_width_ms,
                    ..
                },
            ) => Some(*tumbling_window_width_ms),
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
                | NonASAPOp::TimeRange { .. }
                | NonASAPOp::TimeShift { .. }
                | NonASAPOp::TimeRangeCover { .. }
                | NonASAPOp::PromqlVectorFromScalar(..)
                | NonASAPOp::PromqlRelabel { .. }
                | NonASAPOp::PromqlInfoEnrich { .. }
                | NonASAPOp::PromqlSeriesSample { .. }
                | NonASAPOp::PromqlSubquery { .. },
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
            ) => None,
        }
    }

    /// The window of input rows one output covers, in ms: a `TimeRange`'s
    /// range or a chain's tumbling window; `None` for every other operator.
    /// E.g. `TimeRange(5m)`: `Some(300_000)`; a chain of 1-minute windows:
    /// `Some(60_000)`; `Filter`: `None`. A `PromqlSubquery` evaluates its
    /// input over a range, but each of its outputs is one evaluation, so it
    /// covers none here.
    ///
    /// A `TimeRange` longer than `u64::MAX` ms (about 584 million years)
    /// saturates to `Some(u64::MAX)`, so `Some` always means "covers a
    /// window"; a caller that once gave `None` for such a range
    /// (`windows_computed_from`, and so `RefreshWindow::computed_from`) now
    /// carries on with `u64::MAX`. PromQL planning never reaches it: costing such a range
    /// overflows first.
    pub fn covered_window_ms(&self) -> Option<u64> {
        match self {
            // Saturates, so `Some` means exactly "a window", whatever its length.
            Operator::NonASAP(NonASAPOp::TimeRange { range, .. }) => {
                Some(u64::try_from(range.value()?.as_millis()).unwrap_or(u64::MAX))
            }
            Operator::NonASAP(NonASAPOp::TimeRangeCover { range, .. }) => {
                Some(u64::try_from(range.as_millis()).unwrap_or(u64::MAX))
            }
            Operator::ASAP(
                ASAPOp::SummaryTumblingWindowChain {
                    tumbling_window_width_ms,
                    ..
                }
                | ASAPOp::SummaryMergeWindows {
                    tumbling_window_width_ms,
                    ..
                },
            ) => Some(*tumbling_window_width_ms),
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
                | NonASAPOp::TimeShift { .. }
                | NonASAPOp::PromqlVectorFromScalar(..)
                | NonASAPOp::PromqlRelabel { .. }
                | NonASAPOp::PromqlInfoEnrich { .. }
                | NonASAPOp::PromqlSeriesSample { .. }
                | NonASAPOp::PromqlSubquery { .. },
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
            ) => None,
        }
    }

    /// The shift of a `TimeShift` with `@ end()` or `@ start()`, whose
    /// input runs once per request at the anchor minus its offset; `None`
    /// for any other operator (`@ <ts>` included). Front ends lower
    /// `@ start()` as `@ end() offset <span>`, so the shift says what its
    /// anchor resolves to: `TimeShift { offset_ms: 180_000, at: End }` is
    /// 180 s before each request's end.
    pub fn request_anchor(&self) -> Option<TimeShift> {
        match self {
            Operator::NonASAP(NonASAPOp::TimeShift { shift, .. }) => match shift.at {
                Some(AtModifier::End | AtModifier::Start) => Some(*shift),
                Some(AtModifier::Timestamp(_)) | None => None,
            },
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
                | NonASAPOp::TimeRange { .. }
                | NonASAPOp::TimeRangeCover { .. }
                | NonASAPOp::PromqlVectorFromScalar(..)
                | NonASAPOp::PromqlRelabel { .. }
                | NonASAPOp::PromqlInfoEnrich { .. }
                | NonASAPOp::PromqlSeriesSample { .. }
                | NonASAPOp::PromqlSubquery { .. },
            )
            | Operator::ASAP(
                ASAPOp::SummaryTumblingWindowChain { .. }
                | ASAPOp::SummaryMergeWindows { .. }
                | ASAPOp::SummaryAgg { .. }
                | ASAPOp::SummaryEstimate { .. }
                | ASAPOp::FinalizeExactAccumulator { .. }
                | ASAPOp::MaintainPopulation { .. }
                | ASAPOp::EvaluatePopulation { .. }
                | ASAPOp::SummaryMerge { .. }
                | ASAPOp::SummarySubtract { .. }
                | ASAPOp::SummaryDelete { .. }
                | ASAPOp::SummaryJoin { .. }
                | ASAPOp::Extension { .. },
            ) => None,
        }
    }

    /// Whether the window its input covers is also its own, with the same
    /// length: `Filter` and `Project` keep each row and its time;
    /// `TimeShift` moves every row's time by one offset, so the window
    /// moves but keeps its length; a semi- or anti-join keeps some of its
    /// left input's rows as they are. E.g. `Filter <- TimeRange(5m)`,
    /// `TimeShift(1h) <- TimeRange(5m)` and `Semi(TimeRange(5m), Y)` all
    /// cover 5 minutes; `Aggregate <- TimeRange(5m)` combines rows, so
    /// `false`.
    pub fn keeps_input_window(&self) -> bool {
        match self {
            Operator::NonASAP(
                NonASAPOp::Filter { .. } | NonASAPOp::Project { .. } | NonASAPOp::TimeShift { .. },
            )
            | Operator::NonASAP(NonASAPOp::Join {
                kind: JoinKind::Semi | JoinKind::Anti,
                ..
            }) => true,
            Operator::NonASAP(
                NonASAPOp::Scan { .. }
                | NonASAPOp::Values { .. }
                | NonASAPOp::FreeVariableRelation { .. }
                | NonASAPOp::Aggregate { .. }
                | NonASAPOp::Join { .. }
                | NonASAPOp::SetOp { .. }
                | NonASAPOp::Concat { .. }
                | NonASAPOp::Dedup { .. }
                | NonASAPOp::Sort { .. }
                | NonASAPOp::Limit { .. }
                | NonASAPOp::BinaryOp { .. }
                | NonASAPOp::SQLWindowFunc { .. }
                | NonASAPOp::TimeRange { .. }
                | NonASAPOp::TimeRangeCover { .. }
                | NonASAPOp::PromqlVectorFromScalar(..)
                | NonASAPOp::PromqlRelabel { .. }
                | NonASAPOp::PromqlInfoEnrich { .. }
                | NonASAPOp::PromqlSeriesSample { .. }
                | NonASAPOp::PromqlSubquery { .. },
            )
            | Operator::ASAP(
                ASAPOp::SummaryAgg { .. }
                | ASAPOp::SummaryEstimate { .. }
                | ASAPOp::FinalizeExactAccumulator { .. }
                | ASAPOp::MaintainPopulation { .. }
                | ASAPOp::EvaluatePopulation { .. }
                | ASAPOp::SummaryMerge { .. }
                | ASAPOp::SummaryTumblingWindowChain { .. }
                | ASAPOp::SummaryMergeWindows { .. }
                | ASAPOp::SummarySubtract { .. }
                | ASAPOp::SummaryDelete { .. }
                | ASAPOp::SummaryJoin { .. }
                | ASAPOp::Extension { .. },
            ) => false,
        }
    }
}

/// The derivation rules, one set for every kind of input
/// ([`OperatorInput`]): front-end node trees and memo groups.
impl<I: OperatorInput> Operator<I> {
    /// The sources the `Scan`s at or below this operator read: a `Scan`'s
    /// own, else the union over its inputs'
    /// ([`OperatorInput::scanned_sources`]).
    pub(crate) fn scanned_sources(&self) -> BTreeSet<Source> {
        if let Operator::NonASAP(NonASAPOp::Scan { source, .. }) = self {
            return BTreeSet::from([source.clone()]);
        }
        self.children()
            .into_iter()
            .flat_map(OperatorInput::scanned_sources)
            .collect()
    }

    pub(crate) fn output_schema(&self) -> Result<Schema, SchemaDerivationError> {
        match self {
            Operator::NonASAP(op) => op.output_schema(),
            Operator::ASAP(op) => op.output_schema(),
        }
    }

    pub(crate) fn output_kind(&self) -> OperatorResultKind {
        match self {
            Operator::NonASAP(op) => op.output_kind(),
            Operator::ASAP(op) => op.output_kind(),
        }
    }

    pub(crate) fn validate_inputs(&self) -> Result<(), SchemaDerivationError> {
        match self {
            Operator::NonASAP(op) => op.validate_inputs(),
            Operator::ASAP(op) => op.validate_inputs(),
        }
    }

    /// Whether two equal copies of this operator over the same inputs return
    /// the same rows, so they may be one group: an ASAP operator, or a
    /// non-ASAP one [`NonASAPOp::is_shareable_when_equal`].
    pub(crate) fn is_shareable_when_equal(&self) -> bool {
        match self {
            Operator::NonASAP(op) => op.is_shareable_when_equal(),
            Operator::ASAP(_) => true,
        }
    }
}

/// A node of the logical DAG. Nodes are immutable and shared through `Rc`;
/// a structurally identical sub-DAG referenced from several parents is one
/// node.
///
/// `schema` and `result_kind` are derived from `operator` and its children
/// at construction and retained.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OperatorNode {
    pub operator: Operator,
    pub result_kind: OperatorResultKind,
    pub schema: Schema,
}

impl OperatorNode {
    /// Build a node, deriving its schema and output category. Fails when the
    /// schema cannot be derived (a column reference out of range, a reserved
    /// ASAP operator, ...).
    pub fn new(operator: Operator) -> Result<Self, SchemaDerivationError> {
        let schema = operator.output_schema()?;
        Ok(Self::with_schema(operator, schema))
    }

    /// Build a node with caller-supplied output names. For
    /// either operator category, `validate_structure` requires all other
    /// schema metadata to agree with derivation; output kind is derived here.
    pub fn with_schema(operator: Operator, schema: Schema) -> Self {
        let result_kind = operator.output_kind();
        Self {
            operator,
            result_kind,
            schema,
        }
    }

    /// Build a shared node for either operator category, deriving its schema
    /// and output category. Use `with_schema` before wrapping in `Rc` when
    /// planning supplies a more specific output schema.
    pub fn new_shared(operator: Operator) -> Result<Rc<Self>, SchemaDerivationError> {
        Self::new(operator).map(Rc::new)
    }

    /// The build whose state this summary-state node carries
    /// ([`summary_build`](super::asap::summary_build)).
    pub fn summary_build(self: &Rc<Self>) -> Option<ASAPOp> {
        super::asap::summary_build(self)
    }

    pub fn non_asap(&self) -> Option<&NonASAPOp> {
        match &self.operator {
            Operator::NonASAP(op) => Some(op),
            Operator::ASAP(_) => None,
        }
    }

    pub fn asap(&self) -> Option<&ASAPOp> {
        match &self.operator {
            Operator::ASAP(op) => Some(op),
            Operator::NonASAP(_) => None,
        }
    }

    pub fn is_asap(&self) -> bool {
        matches!(self.operator, Operator::ASAP(_))
    }

    /// The non-ASAP operator of a node that is known to be one; a front-end
    /// DAG never contains an ASAP node, so one here is a caller bug.
    #[cfg(any(test, feature = "test-support"))]
    pub fn expect_non_asap(&self) -> &NonASAPOp {
        self.non_asap().unwrap_or_else(|| {
            panic!(
                "expected a non-ASAP operator, found {}",
                self.operator.kind_name()
            )
        })
    }

    /// Direct inputs, including the operator nodes referenced from this
    /// node's scalar expressions.
    pub fn children(&self) -> Vec<&Rc<OperatorNode>> {
        self.operator.children()
    }

    /// Replace the children and rebuild: each child is replaced by `f(child)`
    /// and the node is rebuilt over the new children, re-deriving all
    /// structural schema metadata. Only names that override the old derived
    /// schema are retained, for either operator category. A change in output
    /// arity with such overrides needs an explicit new naming assignment.
    pub fn with_new_children(
        &self,
        f: impl FnMut(&Rc<OperatorNode>) -> Rc<OperatorNode>,
    ) -> Result<Self, SchemaDerivationError> {
        let previous = self.operator.output_schema()?;
        let mut rebuilt = Self::new(self.operator.map_children(f))?;
        for (i, (derived, retained)) in previous.fields.iter().zip(&self.schema.fields).enumerate()
        {
            if retained.name == derived.name {
                continue;
            }
            if rebuilt.schema.fields.len() != previous.fields.len() {
                return Err(SchemaDerivationError::InvalidScalarSignature(
                    "output arity changed; reassign explicit output names".into(),
                ));
            }
            rebuilt.schema.fields[i].name = retained.name.clone();
        }
        Ok(rebuilt)
    }

    /// Whether any node reachable from this one (including itself) is an
    /// ASAP operator. Visits each shared node once.
    pub fn contains_asap(&self) -> bool {
        fn walk(node: &OperatorNode, seen: &mut HashSet<*const OperatorNode>) -> bool {
            if node.is_asap() {
                return true;
            }
            node.children()
                .iter()
                .any(|child| seen.insert(Rc::as_ptr(child)) && walk(child, seen))
        }
        walk(self, &mut HashSet::new())
    }

    /// Every unique node reachable from `root`, parents before children
    /// (pre-order, deduplicated by pointer identity).
    pub fn reachable(root: &Rc<OperatorNode>) -> Vec<Rc<OperatorNode>> {
        fn walk(
            node: &Rc<OperatorNode>,
            seen: &mut HashSet<*const OperatorNode>,
            out: &mut Vec<Rc<OperatorNode>>,
        ) {
            if !seen.insert(Rc::as_ptr(node)) {
                return;
            }
            out.push(Rc::clone(node));
            for child in node.children() {
                walk(child, seen, out);
            }
        }
        let mut out = Vec::new();
        walk(root, &mut HashSet::new(), &mut out);
        out
    }

    /// Validate the whole DAG reachable from this node: every operator's
    /// input contract, scalar typing against the owning operator's input
    /// schema, and agreement between each retained schema and the one
    /// derived from the operator. Both operator categories may override field
    /// names; all structural metadata must match derivation.
    pub fn validate_structure(self: &Rc<Self>) -> Result<(), SchemaDerivationError> {
        for node in Self::reachable(self) {
            if node.schema.time_index.is_some_and(|i| {
                node.schema.fields.get(i).is_none_or(|f| {
                    f.plain_dtype() != Some(&crate::ir::schema::DataType::Timestamp)
                })
            }) || node
                .schema
                .unique_keys
                .iter()
                .flatten()
                .any(|i| *i >= node.schema.fields.len())
            {
                return Err(SchemaDerivationError::InvalidScalarSignature(
                    "invalid time or identity column in schema".into(),
                ));
            }
            node.operator.validate_inputs()?;
            if node.result_kind != node.operator.output_kind() {
                return Err(SchemaDerivationError::InvalidScalarSignature(
                    "retained result kind disagrees with operation".into(),
                ));
            }
            let mut derived = node.operator.output_schema()?;
            // Normalize only naming overrides, then compare the whole schema
            // so new structural metadata cannot accidentally escape validation.
            for (field, retained) in derived.fields.iter_mut().zip(&node.schema.fields) {
                field.name = retained.name.clone();
            }
            let agree = derived == node.schema;
            if !agree {
                return Err(SchemaDerivationError::InvalidScalarSignature(format!(
                    "retained schema of {} disagrees with its derived schema",
                    node.operator.kind_name()
                )));
            }
        }
        Ok(())
    }
}

/// What a free variable fills where an operator reads it: the kind of value a
/// `Slot` holds, or the rows of a free variable relation of `schema`. A free variable's
/// declared domain must be of this kind (`MemoGroupError::FreeVariableKindMismatch`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum FreeVariableUse<'a> {
    WindowRange,
    Reduction,
    Measure,
    QuantileLevel,
    RowCount,
    Relation(&'a Schema),
}

impl<C> Operator<C> {
    /// The free variables this operator's own arguments read: every `Slot::FreeVariable`
    /// among its fields (`TimeRange.range`, `Limit.n`,
    /// `Aggregate.reduction`, each measure, `Quantile.q`, `TopK.k`) and a
    /// `FreeVariableRelation`'s id. Not its children's.
    ///
    /// Example: `TimeRange { range: FreeVariable("q5.c0"), .. }` reads `{q5.c0}`;
    /// a `Join` over a `FreeVariableRelation("triage.Y")` reads nothing
    /// itself (its right child does).
    pub fn own_free_variables(&self) -> BTreeSet<FreeVariableId> {
        self.free_variable_uses()
            .into_iter()
            .map(|(free_variable, _)| free_variable.clone())
            .collect()
    }

    /// Each free variable this operator's own arguments read, with what it fills.
    pub(crate) fn free_variable_uses(&self) -> Vec<(&FreeVariableId, FreeVariableUse<'_>)> {
        use NonASAPOp::*;
        let Operator::NonASAP(op) = self else {
            return Vec::new();
        };
        let mut uses = Vec::new();
        match op {
            FreeVariableRelation { id, schema } => {
                uses.push((id, FreeVariableUse::Relation(schema)))
            }
            TimeRange { range, .. } => uses.extend(
                range
                    .free_variable()
                    .map(|h| (h, FreeVariableUse::WindowRange)),
            ),
            Limit { n, .. } => uses.extend(
                n.iter()
                    .filter_map(Slot::free_variable)
                    .map(|h| (h, FreeVariableUse::RowCount)),
            ),
            Aggregate {
                reduction,
                measures,
                ..
            } => {
                uses.extend(
                    reduction
                        .free_variable()
                        .map(|h| (h, FreeVariableUse::Reduction)),
                );
                for measure in measures {
                    match measure {
                        Slot::FreeVariable(h) => uses.push((h, FreeVariableUse::Measure)),
                        Slot::Value(AggIntent::Quantile { q, .. }) => uses.extend(
                            q.free_variable()
                                .map(|h| (h, FreeVariableUse::QuantileLevel)),
                        ),
                        Slot::Value(AggIntent::TopK { k }) => {
                            uses.extend(k.free_variable().map(|h| (h, FreeVariableUse::RowCount)))
                        }
                        Slot::Value(_) => {}
                    }
                }
            }
            Scan { .. }
            | Values { .. }
            | Filter { .. }
            | Project { .. }
            | Join { .. }
            | SetOp { .. }
            | Concat { .. }
            | Dedup { .. }
            | Sort { .. }
            | BinaryOp { .. }
            | SQLWindowFunc { .. }
            | TimeShift { .. }
            | TimeRangeCover { .. }
            | PromqlVectorFromScalar(_)
            | PromqlRelabel { .. }
            | PromqlInfoEnrich { .. }
            | PromqlSeriesSample { .. }
            | PromqlSubquery { .. } => {}
        }
        uses
    }
}

impl OperatorNode {
    /// The free variables the tree under this node reads: every node's own free variables
    /// (`Operator::own_free_variables`), each shared node visited once.
    pub fn reads_free_variables(&self) -> BTreeSet<FreeVariableId> {
        let mut free_variables = BTreeSet::new();
        let mut visited = HashSet::new();
        let mut pending = vec![self];
        while let Some(node) = pending.pop() {
            if !visited.insert(node as *const OperatorNode) {
                continue;
            }
            free_variables.extend(
                node.operator
                    .free_variable_uses()
                    .into_iter()
                    .map(|(free_variable, _)| free_variable.clone()),
            );
            pending.extend(
                node.operator
                    .children()
                    .into_iter()
                    .map(|child| child.as_ref()),
            );
        }
        free_variables
    }
}

#[cfg(test)]
mod tests {
    use crate::ir::Slot;
    use std::time::Duration;

    use super::*;
    use crate::ir::operator::{AggIntent, Reduction, TimeShift};
    use crate::ir::scalar::ColumnRef;
    use crate::ir::schema::FieldDataType;
    use crate::ir::{Predicate, ScalarExpr, TimeRangeKind};
    use crate::summary_type::{SketchAlgorithm, SummaryUpdate};

    fn scan() -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::Scan {
            source: Source::TimeSeries { metric: "m".into() },
            predicates: vec![],
            schema: Schema::default(),
        })
    }

    fn filter() -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::Filter {
            pred: Predicate(ScalarExpr::Column(0)),
            child: 0,
        })
    }

    fn project() -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::Project {
            cols: vec![],
            child: 0,
        })
    }

    fn time_shift_one_hour() -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::TimeShift {
            shift: TimeShift {
                offset_ms: 3_600_000,
                at: None,
            },
            child: 0,
        })
    }

    fn aggregate() -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::PerEntity),
            measures: vec![Slot::Value(AggIntent::Rate)],
            output_names: vec![String::new()],
            filters: vec![],
            having: None,
            child: 0,
        })
    }

    fn time_range_five_minutes() -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(300)),
            kind: TimeRangeKind::Range,
            child: 0,
        })
    }

    fn subquery_five_minutes() -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::PromqlSubquery {
            range: Duration::from_secs(300),
            resolution: None,
            child: 0,
        })
    }

    fn summary_agg() -> Operator<u32> {
        Operator::ASAP(ASAPOp::SummaryAgg {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
        })
    }

    fn chain_one_minute() -> Operator<u32> {
        Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::Sketch(SketchAlgorithm::KLL),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: Reduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 60_000,
        })
    }

    /// Only a chain has a tumbling-window width; a `TimeRange` covers a
    /// window but tumbles none.
    #[test]
    fn only_a_chain_has_a_tumbling_window_width() {
        let table = [
            (chain_one_minute(), Some(60_000)),
            (time_range_five_minutes(), None),
            (summary_agg(), None),
            (filter(), None),
        ];
        for (operator, expected) in table {
            assert_eq!(
                operator.chain_tumbling_window_width_ms(),
                expected,
                "{operator:?}"
            );
        }
    }

    /// A `TimeRange` covers its range and a chain its tumbling window; a
    /// subquery's range is not a covered window, as each of its outputs is
    /// one evaluation.
    #[test]
    fn a_time_range_and_a_chain_cover_a_window() {
        let table = [
            (time_range_five_minutes(), Some(300_000)),
            (chain_one_minute(), Some(60_000)),
            (subquery_five_minutes(), None),
            (time_shift_one_hour(), None),
            (aggregate(), None),
            (scan(), None),
        ];
        for (operator, expected) in table {
            assert_eq!(operator.covered_window_ms(), expected, "{operator:?}");
        }
    }

    fn join(kind: JoinKind) -> Operator<u32> {
        Operator::NonASAP(NonASAPOp::Join {
            kind,
            pred: Predicate(ScalarExpr::Column(0)),
            left: 0,
            right: 1,
        })
    }

    /// `Filter`, `Project`, `TimeShift` and a semi- or anti-join keep their
    /// input's time window; an operator that combines rows (an inner join
    /// pairs them) or covers its own window does not.
    #[test]
    fn filters_projections_and_shifts_keep_input_window() {
        let table = [
            (filter(), true),
            (project(), true),
            (time_shift_one_hour(), true),
            (join(JoinKind::Semi), true),
            (join(JoinKind::Anti), true),
            (join(JoinKind::Inner), false),
            (aggregate(), false),
            (time_range_five_minutes(), false),
            (chain_one_minute(), false),
            (scan(), false),
        ];
        for (operator, expected) in table {
            assert_eq!(operator.keeps_input_window(), expected, "{operator:?}");
        }
    }
}
