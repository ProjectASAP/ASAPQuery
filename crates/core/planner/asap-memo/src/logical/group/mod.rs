//! Group scope: memo groups, the distinct logical sub-expressions of the
//! workload, and the properties every candidate of a group shares.

use std::collections::{BTreeMap, BTreeSet};

mod aggregate_coverage;
mod column_properties;
mod shareable;

pub use aggregate_coverage::{AggregateCoverage, AggregateDefinition, CoverageError};
pub use column_properties::ColumnLineage;

use aggregate_coverage::aggregate_coverage;
use column_properties::column_lineage_and_signs;
use shareable::shareable_when_equal;

use crate::{CandidateForMemoGroup, InvariantViolation, Memo};
use asap_types::ir::operator::arguments::{AtModifier, Source, TimeShift};
use asap_types::ir::operator::input::OperatorInput;
use asap_types::ir::operator::node::FreeVariableUse;
use asap_types::ir::scalar::column_resolution::ResolveError;
use asap_types::ir::schema::topk::ranked_column;
use asap_types::ir::schema::{ColumnId, FieldDataType, Schema};
use asap_types::ir::ASAPOp;
use asap_types::ir::SchemaDerivationError;
use asap_types::ir::{FreeVariableId, Operator, OperatorResultKind};
use asap_types::ir::{NonASAPOp, ScalarExpr};
use asap_types::plan::ValueSign;
use asap_types::summary_type::SketchAlgorithm;
use asap_types::workload::{
    FreeVariable, FreeVariableDomain, FreeVariableSource, FreeVariableValue,
};

/// A group, by index in the memo's groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
pub struct MemoGroupId(pub u32);

/// One distinct logical sub-expression of the workload: what it computes
/// and the output every candidate of it must produce.
#[derive(Debug, Clone)]
pub struct MemoGroup {
    /// What it computes: one operator, with its arguments. Each
    /// `MemoGroupId` in it is an input group, never this group's own id. θ
    /// is no argument of an operator, so it is not part of a group.
    pub expression: Operator<MemoGroupId>,
    /// Derived once when the group is created, from its input groups; never
    /// changes.
    pub group_properties: GroupProperties,
    /// The groups that read it ([`Self::parent_groups`]) through their
    /// expression or a candidate's: kept up to date by
    /// [`Memo::find_or_add_group`](super::Memo::find_or_add_group) and
    /// [`Memo::add_candidate`](super::Memo::add_candidate).
    pub(super) parents: Vec<MemoGroupId>,
    /// The queries whose roots reach it ([`Self::reached_by_queries`]),
    /// ascending: kept up to date by
    /// [`Memo::add_query`](super::Memo::add_query) and
    /// [`Memo::add_candidate`](super::Memo::add_candidate).
    pub(super) queries: Vec<usize>,
    /// Its candidates: empty after Stage 0, filled by Stage 1.
    pub candidates: Vec<CandidateForMemoGroup>,
}

impl MemoGroup {
    /// The groups that read it.
    pub fn parent_groups(&self) -> &[MemoGroupId] {
        &self.parents
    }

    /// The queries whose roots reach it, by index in the workload, ascending.
    pub fn reached_by_queries(&self) -> &[usize] {
        &self.queries
    }
}

/// What every candidate of a group produces, derived from the group's
/// expression and its input groups' properties by the rules that check
/// operator nodes.
#[derive(Debug, Clone)]
pub struct GroupProperties {
    /// Fields: name, type, nullability.
    pub schema: Schema,
    pub result_kind: OperatorResultKind,
    /// Per output column, in schema order: the source column (of one scan)
    /// its values are copied from, or the group and column where they were
    /// computed (concepts doc, section 3, "Column lineage"), from the input
    /// groups' and, for a `Scan`, its source's columns.
    pub column_lineage: Vec<ColumnLineage>,
    /// Per output column, in schema order: the sign of its values, from the
    /// input groups' and, for a `Scan`, the declared ones.
    pub column_signs: Vec<ValueSign>,
    /// Whether the result reads a time relative to the evaluation time:
    /// true for a group under a `TimeRange` relative to it
    /// (`sum_over_time(m[5m])`), reading `time()` or `now()`, or under an
    /// `@ start()`/`@ end()` over a subtree that depends on it, also under
    /// an `@ T`, which pins only its own time; false for a window pinned by `@ T` (`sum_over_time(m[5m] @
    /// T)`) or a group reading no time (a `Scan`, `count(*)` over it). It
    /// says nothing about whether rows keep arriving: a result that does
    /// not depend on the evaluation time is final, the same at every
    /// evaluation, only once its rows no longer change
    /// ([`PhysicalASAPMemoCandidates::delivers_on`](crate::PhysicalASAPMemoCandidates::delivers_on)).
    pub depends_on_evaluation_time: bool,
    /// What an aggregate group covers: a summary state, a chain, a
    /// `TimeRange`/`TimeShift` over a chain or a merge over one, or an exact
    /// `Aggregate` result; `None` for any other group.
    pub aggregate_coverage: Option<AggregateCoverage>,
    /// Whether two equal expressions return the same rows for the same
    /// input rows, so they may be one group (not an unordered `LIMIT`).
    pub shareable_when_equal: bool,
    /// The sources the `Scan`s below this group read: a `Scan`'s own, else
    /// the union over its input groups.
    pub scanned_sources: BTreeSet<Source>,
    /// The free variables the group reads: the ones its own expression
    /// reads ([`Operator::own_free_variables`]), unioned with every input
    /// group's, including groups referenced from scalars (`IN (SELECT ..)`).
    /// Example: `Scan(auth) ⋉ FreeVariableRelation(triage.Y)` reads
    /// `{triage.Y}`; the `Scan(auth)` below it reads nothing.
    pub reads_free_variables: BTreeSet<FreeVariableId>,
    /// The latest time all of the group's inputs are known (rule R0): the
    /// maximum of `Ingestion` for a `Scan`, `Planning` for a `Values`, per
    /// free variable it reads `Round` (bound by an upstream query) or `Ask`
    /// (bound by the asker), and its input groups' binding times. The
    /// evaluation time (`$now`) does not count
    /// ([`Self::depends_on_evaluation_time`] carries it).
    pub binding_time: BindingTime,
}

/// When a group's inputs are all known, a total order (rule R0):
/// `Planning < Ingestion < Round < Ask`. Only a group whose binding time is
/// `Planning` or `Ingestion` may run at ingestion time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
pub enum BindingTime {
    /// Before deployment: a constant in the query text (`VALUES`).
    Planning,
    /// As each row arrives: a `Scan` and anything over it reading no free variable.
    Ingestion,
    /// Each round, from an upstream query's result (`host IN $Y`).
    Round,
    /// Each ask, from the asker (a weighted choice, or a variable no query
    /// binds).
    Ask,
}

impl GroupProperties {
    /// The `column_signs` entry of a state group's state column (its first
    /// field that is not plain): the sign of the values its states were
    /// updated with. `None` for a group without a state column.
    ///
    /// Example: a DDSketch state over `latency`, declared non-negative,
    /// is `NonNegative`; over a gauge with no declared sign, `Unknown`.
    pub fn state_column_sign(&self) -> Option<ValueSign> {
        let state = self
            .schema
            .fields
            .iter()
            .position(|field| !field.is_plain())?;
        self.column_signs.get(state).copied()
    }

    /// Whether the group outputs a Count-Min state (`CountMinSketch`, `CountMinSketchWithHeap`,
    /// `HydraCountMinSketch`) whose weights are not proven non-negative: its state
    /// column, which records the sign of the weights it is updated with,
    /// is not `NonNegative`. Its estimates are bounds only for
    /// non-negative weights, so no plan can build it
    /// (`listed_build_parameters` lists none).
    ///
    /// Example: `topk(5, sum by (host) (m))` over a gauge `m` with no
    /// declared sign: true for its `CountMinSketchWithHeap` state group.
    pub fn count_min_weights_not_proven_non_negative(&self) -> bool {
        matches!(
            self.sketch_algorithm_of_state(),
            Some(
                SketchAlgorithm::CountMinSketch
                    | SketchAlgorithm::CountMinSketchWithHeap
                    | SketchAlgorithm::HydraCountMinSketch
            )
        ) && self.state_column_sign() != Some(ValueSign::NonNegative)
    }

    /// The sketch algorithm of the state the group outputs; `None` for
    /// rows, values and exact states.
    pub fn sketch_algorithm_of_state(&self) -> Option<SketchAlgorithm> {
        if self.result_kind != OperatorResultKind::State {
            return None;
        }
        self.schema
            .fields
            .iter()
            .find_map(|field| match field.dtype {
                FieldDataType::Sketch(algorithm) => Some(algorithm),
                _ => None,
            })
    }
}

/// Why [`Memo::find_or_add_group`] adds no group; the memo is unchanged.
#[derive(Debug, thiserror::Error)]
pub enum MemoGroupError {
    /// Its output schema does not derive, or an input fails validation.
    #[error(transparent)]
    Schema(#[from] SchemaDerivationError),
    /// A merge reads states it may not merge (different definitions, or
    /// selections not proven to relate as the family's merge requires).
    #[error("invalid aggregate coverage: {0}")]
    Coverage(#[from] CoverageError),
    /// It reads a free variable the memo's free variable table does not declare.
    #[error("free variable {0:?} is read but not declared")]
    UndeclaredFreeVariable(FreeVariableId),
    /// It reads a free variable at a position its declared domain does not
    /// fit: a `Slot<Duration>` free variable whose domain holds no ranges, or a
    /// free variable relation whose schema is not the declared one.
    #[error("free variable {free_variable:?} is read as {read_as}, but its domain is {declared}")]
    FreeVariableKindMismatch {
        free_variable: FreeVariableId,
        read_as: String,
        declared: String,
    },
    /// It breaks one of the memo's invariants: a bug in its caller or in the
    /// derivation of a group's properties.
    #[error(transparent)]
    Invariant(#[from] InvariantViolation),
}

/// Whether `operator` is a valid expression over its input groups
/// ([`MemoGroupAsInput`]), never a node tree: its output schema derives, its
/// inputs pass validation, and a merge reads only states it may merge.
/// Returns the output schema and, for a merge, the coverage its check
/// derived.
pub(super) fn validate_expression_over_input_groups(
    operator: &Operator<MemoGroupAsInput<'_>>,
) -> Result<(Schema, Option<AggregateCoverage>), MemoGroupError> {
    let schema = operator.output_schema()?;
    operator.validate_inputs()?;
    // A merge is valid only over states of one definition it may merge.
    let merge_coverage = match operator {
        Operator::ASAP(ASAPOp::SummaryMerge { .. }) => Some(aggregate_coverage(operator)?),
        _ => None,
    };
    Ok((schema, merge_coverage))
}

/// The properties of new memo group `group` computing `expression` over
/// its input groups, once it is valid over them
/// ([`validate_expression_over_input_groups`]), reading each input group's
/// `group_properties` and `expression`.
pub(super) fn derive_group_properties(
    memo: &Memo,
    group: MemoGroupId,
    expression: &Operator<MemoGroupId>,
) -> Result<GroupProperties, MemoGroupError> {
    let operator = expression.map_children(|&group_id| MemoGroupAsInput { memo, group_id });
    let (schema, merge_coverage) = validate_expression_over_input_groups(&operator)?;
    let aggregate_coverage = merge_coverage.or_else(|| aggregate_coverage(&operator).ok());
    let (column_lineage, column_signs) =
        column_lineage_and_signs(group, &operator, &schema, &memo.source_facts);
    let inputs: Vec<&GroupProperties> = operator
        .children()
        .into_iter()
        .map(MemoGroupAsInput::group_properties)
        .collect();
    let (reads_free_variables, binding_time) = free_variables_and_binding_time(
        matches!(expression, Operator::NonASAP(NonASAPOp::Scan { .. })),
        expression.free_variable_uses(),
        &memo.free_variables,
        &inputs,
    )?;
    Ok(GroupProperties {
        column_lineage,
        column_signs,
        depends_on_evaluation_time: depends_on_evaluation_time(&operator),
        schema,
        result_kind: operator.output_kind(),
        aggregate_coverage,
        shareable_when_equal: shareable_when_equal(&operator),
        scanned_sources: operator.scanned_sources(),
        reads_free_variables,
        binding_time,
    })
}

/// The free variables a group reads, its own `free_variable_uses` and its `inputs`' (each
/// input group's properties), and its binding time (rule R0): `Ingestion`
/// for a `Scan`, else `Planning`, raised to `Round` by a free variable an upstream
/// query binds, to `Ask` by a free variable the asker binds, and to every input's
/// binding time. Fails when an own free variable is not in `free_variables`
/// (the memo's free variable table), or is declared with a domain of another kind than its use.
fn free_variables_and_binding_time(
    scan: bool,
    free_variable_uses: Vec<(&FreeVariableId, FreeVariableUse<'_>)>,
    free_variables: &BTreeMap<FreeVariableId, FreeVariable>,
    inputs: &[&GroupProperties],
) -> Result<(BTreeSet<FreeVariableId>, BindingTime), MemoGroupError> {
    let mut reads_free_variables = BTreeSet::new();
    let mut binding_time = match scan {
        true => BindingTime::Ingestion,
        false => BindingTime::Planning,
    };
    for (id, free_variable_use) in free_variable_uses {
        let free_variable = free_variables
            .get(id)
            .ok_or_else(|| MemoGroupError::UndeclaredFreeVariable(id.clone()))?;
        if !fits(free_variable_use, &free_variable.domain) {
            return Err(MemoGroupError::FreeVariableKindMismatch {
                free_variable: id.clone(),
                read_as: format!("{free_variable_use:?}"),
                declared: format!("{:?}", free_variable.domain),
            });
        }
        binding_time = binding_time.max(match free_variable.bound_by {
            FreeVariableSource::Upstream { .. } => BindingTime::Round,
            FreeVariableSource::Asker => BindingTime::Ask,
        });
        reads_free_variables.insert(id.clone());
    }
    for input in inputs {
        reads_free_variables.extend(input.reads_free_variables.iter().cloned());
        binding_time = binding_time.max(input.binding_time);
    }
    Ok((reads_free_variables, binding_time))
}

/// Whether a free variable of `domain` may fill `free_variable_use`: a choice of values of
/// the slot's kind, or a relation of the same schema.
fn fits(free_variable_use: FreeVariableUse<'_>, domain: &FreeVariableDomain) -> bool {
    match (free_variable_use, domain) {
        (
            FreeVariableUse::Relation(schema),
            FreeVariableDomain::Relation {
                schema: declared, ..
            },
        ) => schema == declared,
        (FreeVariableUse::Relation(_), FreeVariableDomain::Choice { .. })
        | (_, FreeVariableDomain::Relation { .. }) => false,
        (slot, FreeVariableDomain::Choice { alternatives }) => {
            alternatives.iter().all(|alternative| {
                matches!(
                    (slot, &alternative.value),
                    (
                        FreeVariableUse::WindowRange,
                        FreeVariableValue::WindowRange(_)
                    ) | (FreeVariableUse::Reduction, FreeVariableValue::Reduction(_))
                        | (FreeVariableUse::Measure, FreeVariableValue::Measure(_))
                        | (
                            FreeVariableUse::QuantileLevel,
                            FreeVariableValue::QuantileLevel(_)
                        )
                        | (FreeVariableUse::RowCount, FreeVariableValue::RowCount(_))
                )
            })
        }
    }
}

/// Whether `operator`'s result changes with the evaluation time: a
/// `TimeRange` reads the window before it, and `time()` and `now()` read it
/// directly. An `@ start()`/`@ end()` depends on it when the subtree below
/// it does. `@ T` pins only its own time: a `TimeRange` directly over a
/// `TimeShift { at: Timestamp }` reads a fixed window, and `@ T` over a
/// subtree that reads a time it does not pin
/// ([`reads_time_not_pinned_by_at`]) still depends on it. Any other
/// operator depends on it when an input group does. A `Scan` reads no time:
/// whether its rows keep arriving is
/// [`PhysicalASAPMemoCandidates::delivers_on`](crate::PhysicalASAPMemoCandidates::delivers_on)'s
/// check.
fn depends_on_evaluation_time(operator: &Operator<MemoGroupAsInput<'_>>) -> bool {
    match operator {
        Operator::NonASAP(NonASAPOp::TimeRange { child, .. }) => {
            !is_at_timestamp(&child.group().expression)
                || child.group_properties().depends_on_evaluation_time
        }
        // Selects the windows of the range before the evaluation time.
        Operator::NonASAP(NonASAPOp::TimeRangeCover { .. }) => true,
        Operator::NonASAP(NonASAPOp::TimeShift { child, .. }) if is_at_timestamp(operator) => {
            reads_time_not_pinned_by_at(child)
        }
        _ => {
            reads_evaluation_time_in_scalars(operator)
                || operator
                    .children()
                    .into_iter()
                    .any(|input| input.group_properties().depends_on_evaluation_time)
        }
    }
}

/// Whether `input`'s result reads a time no `@ T` above it pins: `now()`,
/// `time()`, or an `@ start()`/`@ end()` over a subtree that depends on the
/// evaluation time. It walks only
/// into groups that depend on the evaluation time, and stops at any
/// `TimeShift` with an `@`: an `@ start()`/`@ end()` that depends counts as
/// such a read, and a nested `@ T2` already answered this in its own
/// `depends_on_evaluation_time`.
///
/// Example: in `max_over_time((rate(x[5m] @ end()))[10m:1m] @ T)`, the walk
/// from `@ T` goes through the subquery to `TimeShift(@ end())`, which
/// depends: true. In `sum_over_time(x[5m] @ T)` the input of `@ T` is
/// `Scan x`, which does not depend: false.
fn reads_time_not_pinned_by_at(input: &MemoGroupAsInput<'_>) -> bool {
    if !input.group_properties().depends_on_evaluation_time {
        return false;
    }
    let expression = &input.group().expression;
    match expression {
        Operator::NonASAP(NonASAPOp::TimeShift {
            shift: TimeShift { at: Some(_), .. },
            ..
        }) => true,
        _ => {
            reads_evaluation_time_in_scalars(expression)
                || expression.children().into_iter().any(|&group_id| {
                    reads_time_not_pinned_by_at(&MemoGroupAsInput {
                        memo: input.memo,
                        group_id,
                    })
                })
        }
    }
}

/// Whether `operator` is a `TimeShift` pinned at an absolute time: PromQL
/// `@ <timestamp>`.
fn is_at_timestamp<C>(operator: &Operator<C>) -> bool {
    matches!(
        operator,
        Operator::NonASAP(NonASAPOp::TimeShift {
            shift: TimeShift {
                at: Some(AtModifier::Timestamp(_)),
                ..
            },
            ..
        })
    )
}

/// Whether `operator`'s own scalar expressions read the evaluation time
/// (`time()`) or the wall clock (`now()`): a non-ASAP operator's, or a
/// summary build's filter.
fn reads_evaluation_time_in_scalars<C>(operator: &Operator<C>) -> bool {
    match operator {
        Operator::NonASAP(op) => op.scalar_exprs().into_iter().any(reads_evaluation_time),
        Operator::ASAP(
            ASAPOp::SummaryAgg { filter, .. } | ASAPOp::SummaryTumblingWindowChain { filter, .. },
        ) => filter.iter().any(|pred| reads_evaluation_time(&pred.0)),
        Operator::ASAP(_) => false,
    }
}

/// Whether `expr` reads `time()` or `now()`.
fn reads_evaluation_time<C>(expr: &ScalarExpr<C>) -> bool {
    matches!(
        expr,
        ScalarExpr::EvalTimestamp | ScalarExpr::CurrentTimestamp
    ) || expr.children().into_iter().any(reads_evaluation_time)
}

/// A memo group read as an operator's input: its `group_properties` and
/// its `expression`, whose inputs are read the same way.
#[derive(Clone, Copy)]
pub(super) struct MemoGroupAsInput<'m> {
    pub(super) memo: &'m Memo,
    pub(super) group_id: MemoGroupId,
}

impl<'m> MemoGroupAsInput<'m> {
    fn group(&self) -> &'m MemoGroup {
        &self.memo.groups()[self.group_id.0 as usize]
    }

    pub(super) fn group_properties(&self) -> &'m GroupProperties {
        &self.group().group_properties
    }
}

impl OperatorInput for MemoGroupAsInput<'_> {
    fn schema(&self) -> &Schema {
        &self.group().group_properties.schema
    }

    fn result_kind(&self) -> OperatorResultKind {
        self.group().group_properties.result_kind
    }

    fn operator(&self) -> Operator<Self> {
        self.group().expression.map_children(|&group_id| Self {
            memo: self.memo,
            group_id,
        })
    }

    fn scanned_sources(&self) -> BTreeSet<Source> {
        self.group().group_properties.scanned_sources.clone()
    }
}

/// The column a top-k reading memo group `group` ranks it by
/// ([`ranked_column`](asap_types::ir::schema::topk) over the group as an input).
pub fn ranked_column_of_group(memo: &Memo, group: MemoGroupId) -> Result<ColumnId, ResolveError> {
    ranked_column(&MemoGroupAsInput {
        memo,
        group_id: group,
    })
}

#[cfg(test)]
mod tests;
