//! Aggregate coverage, a memo-group property: what an aggregate (a summary
//! state, an exact `Aggregate`, or an exact state finalized to one) covers ([`AggregateCoverage`]):
//! `definition` (what it computes, its inputs named by memo group) and
//! `selection` (which output rows of that computation it took, in the
//! selection algebra of [`asap_types::ir::properties::selection`]). Design:
//! `docs/design/planner/proposals/asap-primitive-schema.md` §4.2, after
//! Goldstein & Larson's view matching.
//!
//! The memo derives it once per aggregate group ([`aggregate_coverage`])
//! over the group's input groups and stores it in
//! `GroupProperties::aggregate_coverage`. Walking
//! down from a `SummaryAgg` or `Aggregate` through its inputs' operators, a
//! predicate conjunct moves into `selection` when it can be lifted to the
//! top (through `Filter`, a range `TimeRange`, a `TimeShift` and
//! direct-column `Project` items) and it is a value set or an interval on
//! one column whose lineage is a source column: a selection names the
//! column by that [`SourceColumn`] (the input groups'
//! `GroupProperties::column_lineage`). The `TimeRange` and `TimeShift`s
//! become one interval on the timestamp column ([`IntervalConstraintLimit`]). Everything else stays in
//! `definition` as a residual, so two states are merged only when they
//! compute the same thing over disjoint rows.

use asap_types::ir::Slot;
use std::collections::BTreeMap;
use std::ops::Bound;

use thiserror::Error;

use super::column_properties::{project_lineage, ColumnLineage};
use super::MemoGroupAsInput;
use crate::MemoGroupId;
use asap_types::ir::operator::arguments::{
    AtModifier, JoinKind, Reduction, SourceColumn, TimeShift,
};
use asap_types::ir::operator::asap::{
    finalized_aggregate, selected_from, summary_agg_layout, ASAPOp,
};
use asap_types::ir::operator::input::{InputOrTemporaryBuild, OperatorInput};
use asap_types::ir::operator::node::{Operator, OperatorResultKind};
use asap_types::ir::operator::non_asap::{NonASAPOp, TimeRangeKind};
use asap_types::ir::properties::selection::{
    constraint_of, union, Constraint, IntervalConstraintLimit, SelectionBox,
};
use asap_types::ir::scalar::expr_ir::ScalarValue;
use asap_types::ir::scalar::{ColumnRef, Predicate, ScalarExpr};
use asap_types::ir::schema::{ColumnId, FieldDataType};
use asap_types::ir::SchemaDerivationError;
use asap_types::summary_type::{
    ExactKind, MergeInputRule, SummaryInputExpr, SummaryTypeCapability,
};

/// What an aggregate computes, with every lifted selection removed, its
/// inputs named by memo group.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateDefinition {
    /// The input the unlifted operators read: the first input under the
    /// `SummaryAgg` or exact `Aggregate` that is not a `Filter`, a range
    /// `TimeRange`, a `TimeShift` without `@ start()`/`@ end()` or a
    /// direct-column `Project`. `None` when that input is a `Scan` with a
    /// liftable predicate (a PromQL label matcher): it is lifted too, and the
    /// `Scan` with the rest of its predicates is the last unlifted operator,
    /// so states over one source with different matchers may merge.
    pub input: Option<MemoGroupId>,
    /// The operators not lifted into the selection, listed top down from the
    /// `SummaryAgg` or `Aggregate`, each with only its residual arguments. `None` marks an
    /// operator's main input (the next unlifted operator, or `input`);
    /// `Some(g)` is another input it reads, such as the input a scalar
    /// subquery in a Filter reads. Two states may merge only if `input`
    /// and these operators are equal.
    pub unlifted_operators: Vec<Operator<Option<MemoGroupId>>>,
}

/// What an aggregate covers, its inputs named by memo group.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateCoverage {
    pub(crate) definition: AggregateDefinition,
    /// Union of boxes over the output rows of the unlifted operators' input.
    pub(crate) selection: Vec<SelectionBox>,
}

impl AggregateCoverage {
    pub fn definition(&self) -> &AggregateDefinition {
        &self.definition
    }

    /// Union of boxes over the output rows of the unlifted operators' input.
    pub fn selection(&self) -> &[SelectionBox] {
        &self.selection
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CoverageError {
    /// The node has no coverage: it is no aggregate (`SummaryAgg`,
    /// `Aggregate`, `SummaryTumblingWindowChain`, `SummaryMerge`, a
    /// `FinalizeExactAccumulator` of an exact `SummaryAgg` whose input is a
    /// column or that counts rows), or a
    /// `TimeRange`/`TimeShift` over a chain whose windows are not one
    /// interval on the timestamp column. A caller bug, or bad input when it
    /// is a merge's input.
    #[error("coverage is derived only for aggregates and one time interval over a chain")]
    NoCoverage,
    /// A `SummaryMerge` without inputs: bad input.
    #[error("summary merge requires at least one input")]
    EmptyMerge,
    /// The inputs of a `SummaryMerge` compute different things: bad input.
    #[error("summary merge inputs compute different things")]
    DefinitionMismatch,
    /// The inputs of a `SummaryMerge` are not proven to relate as the
    /// family's merge requires (disjoint, or disjoint in time for counter
    /// states): bad input.
    #[error(
        "summary merge inputs are not proven {}, which the family's merge requires",
        match required {
            MergeInputRule::DisjointInTime => "disjoint in time",
            _ => "disjoint",
        }
    )]
    InputsOverlap { required: MergeInputRule },
    /// A regrouping `SummaryMerge` key that is not one of the group keys
    /// its input states are built by (a build grouped `without` keys has
    /// none): bad input.
    #[error("regrouping merge key {key} is not a group key of its input states")]
    NotAGroupKey { key: ColumnId },
    /// A regrouping `SummaryMerge` of states whose summary type does not
    /// merge different groups: counter states (`Rate`, `Increase`) merge
    /// consecutive windows of one series, a summary type without a merge
    /// merges nothing, and a Hydra's groups share one state. Bad input.
    #[error("the inputs' summary type cannot merge different groups")]
    SummaryTypeCannotRegroup,
    /// The build a regrouping `SummaryMerge` stands for does not derive:
    /// bad input.
    #[error("the regrouped build does not derive: {reason}")]
    RegroupedBuild { reason: String },
}

/// An input of a coverage rule: an input group, or a build the rule
/// constructs only while it derives.
type Built<'m> = InputOrTemporaryBuild<MemoGroupAsInput<'m>>;

/// How a definition names `input`: its memo group; `None` for a build a
/// rule constructs only while it derives, which has none.
fn group_of(input: &Built<'_>) -> Option<MemoGroupId> {
    match input {
        InputOrTemporaryBuild::Input(input) => Some(input.group_id),
        InputOrTemporaryBuild::TemporaryBuild(_) => None,
    }
}

/// What input group `input` covers: its stored
/// `GroupProperties::aggregate_coverage`.
fn stored_coverage<'m>(input: &MemoGroupAsInput<'m>) -> Option<&'m AggregateCoverage> {
    input.group_properties().aggregate_coverage.as_ref()
}

/// Coverage of what a memo group computes with `operator` over its input
/// groups: a `SummaryAgg`, an exact `Aggregate`, a
/// `FinalizeExactAccumulator` of an exact `SummaryAgg` whose input is a
/// column or that counts rows (the coverage of the `Aggregate` it finalizes
/// to), a `SummaryTumblingWindowChain` (a build
/// over its input, the timestamp column unconstrained), a `TimeRange` or
/// `TimeShift` over a chain (the chain's coverage with the windows'
/// interval on the timestamp column), a `SummaryMerge`, or a `Filter` that
/// keeps whole states of a grouped `SummaryAgg`. So
/// `SummaryMerge(TimeRange(W, TimeShift(o, Chain[w](X))))`
/// covers what `SummaryAgg(TimeRange(W, TimeShift(o, X)))` does. A merge
/// reads its inputs' stored coverage and fails
/// unless every input has the same definition and their selections are
/// pairwise disjoint; a family whose merge is idempotent
/// ([`MergeInputRule::MayOverlap`] in the family-capability table) may
/// also merge overlapping selections, and a counter family
/// ([`MergeInputRule::DisjointInTime`]) needs disjoint time windows.
pub(super) fn aggregate_coverage<'m>(
    operator: &Operator<MemoGroupAsInput<'m>>,
) -> Result<AggregateCoverage, CoverageError> {
    let as_built = |op: &ASAPOp<MemoGroupAsInput<'m>>| -> ASAPOp<Built<'m>> {
        op.map_children(|input| InputOrTemporaryBuild::Input(*input))
    };
    match operator {
        Operator::NonASAP(NonASAPOp::Aggregate { child, .. }) => {
            let top =
                unlifted(&operator.map_children(|input| InputOrTemporaryBuild::Input(*input)));
            of_aggregate(&InputOrTemporaryBuild::Input(*child), None, |_| top)
        }
        Operator::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeShift { .. })
            if operator.output_kind() == OperatorResultKind::State =>
        {
            of_window_selection(operator, 0)
        }
        // The windows tiling the range, from levels of one build: what the
        // same range over its narrowest level selects, under its offset as
        // under a `TimeShift` by it.
        Operator::NonASAP(NonASAPOp::TimeRangeCover {
            range,
            offset_ms,
            levels,
        }) => {
            let narrowest = *levels.last().ok_or(CoverageError::NoCoverage)?;
            let offset_ms = i64::try_from(*offset_ms).map_err(|_| CoverageError::NoCoverage)?;
            of_window_selection(
                &Operator::NonASAP(NonASAPOp::TimeRange {
                    range: Slot::Value(*range),
                    kind: TimeRangeKind::Range,
                    child: narrowest,
                }),
                offset_ms,
            )
        }
        // The narrower chain's states merged into wider windows: the same
        // build, its time unconstrained.
        Operator::ASAP(ASAPOp::SummaryMergeWindows { child, .. }) => stored_coverage(child)
            .cloned()
            .ok_or(CoverageError::NoCoverage),
        Operator::NonASAP(NonASAPOp::Join {
            kind,
            pred,
            left,
            right,
        }) if operator.output_kind() == OperatorResultKind::State => {
            of_key_selection(kind, pred, left, right)
        }
        // Key-selecting filter over a chain's windows: their coverage, its
        // selection narrowed by the predicate's constraints.
        Operator::NonASAP(NonASAPOp::Filter { pred, child })
            if operator.output_kind() == OperatorResultKind::State
                && matches!(
                    child.operator(),
                    Operator::NonASAP(
                        NonASAPOp::TimeRange { .. }
                            | NonASAPOp::TimeShift { .. }
                            | NonASAPOp::TimeRangeCover { .. }
                    )
                ) =>
        {
            let coverage = stored_coverage(child)
                .cloned()
                .ok_or(CoverageError::NoCoverage)?;
            narrowed_by(coverage, pred, &child.group_properties().column_lineage)
        }
        Operator::NonASAP(_) => match selected_build(operator)? {
            Some(build) => of_summary_agg(&build),
            None => Err(CoverageError::NoCoverage),
        },
        Operator::ASAP(
            op @ (ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }),
        ) => of_summary_agg(&as_built(op)),
        Operator::ASAP(ASAPOp::SummaryMerge {
            children, group_by, ..
        }) => {
            let inputs = children
                .iter()
                .map(|child| {
                    stored_coverage(child)
                        .cloned()
                        .ok_or(CoverageError::NoCoverage)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let merged = of_merge(&inputs, time_column_of_build_input(&children[0]).as_ref())?;
            match group_by {
                None => Ok(merged),
                Some(keys) => regrouped(merged, &children[0], keys),
            }
        }
        // A finalized exact state covers what the aggregate it finalizes
        // to covers: `FinalizeExactAccumulator[Rate]` of
        // `SummaryAgg[Counter](m[5m])` covers what `Aggregate(Rate)(m[5m])`
        // does.
        Operator::ASAP(ASAPOp::FinalizeExactAccumulator {
            child,
            counter_readout,
            variance_readout,
        }) => {
            let operator = child.operator();
            let Operator::ASAP(
                build @ ASAPOp::SummaryAgg {
                    summary_type: FieldDataType::ExactAggregate(kind, _),
                    input,
                    ..
                },
            ) = &operator
            else {
                return Err(CoverageError::NoCoverage);
            };
            // A latest sample that a stale marker ends is no aggregate a
            // front end writes (`last_over_time` skips stale markers).
            if *kind == ExactKind::LastOrStaleMarker {
                return Err(CoverageError::NoCoverage);
            }
            // The aggregate as the front ends write it: its measure reads
            // the sample value as no column. A state of an input that is no
            // column computes no aggregate, unless it counts rows.
            let reads_sample_value = match &input.weight {
                SummaryInputExpr::Column(column) => *column == ColumnRef::SampleValue,
                _ if *kind == ExactKind::Count => false,
                _ => return Err(CoverageError::NoCoverage),
            };
            // The group's schema derived from the same aggregate, so this
            // does too: an error here is a caller bug.
            let Ok(Some(mut aggregate)) =
                finalized_aggregate(build, *counter_readout, *variance_readout)
            else {
                debug_assert!(false, "a finalize whose schema derives has an aggregate");
                return Err(CoverageError::NoCoverage);
            };
            if let NonASAPOp::Aggregate {
                measures, filters, ..
            } = &mut aggregate
            {
                if reads_sample_value {
                    // `finalized_aggregate` made this kind's measure with
                    // this readout, so one exists without a column too.
                    measures[0] = Slot::Value(
                        kind.measure(None, *counter_readout, *variance_readout)
                            .expect("a measure for this kind and readout"),
                    );
                }
                // No filter list when unfiltered.
                filters.retain(Option::is_some);
            }
            aggregate_coverage(&Operator::NonASAP(aggregate))
        }
        Operator::ASAP(_) => Err(CoverageError::NoCoverage),
    }
}

/// The coverage of a semi- or anti-join keeping the states of `left` whose
/// keys a free variable relation `right` binds (free variables rule R4): `left`'s, with the
/// join, over the rows the states are built from, as the first operator
/// below the build. So `SummaryAgg(by (host, user))(TimeRange(10m, auth))`
/// semi-joined with `Y` on `host` covers what `SummaryAgg(by (host,
/// user))(TimeRange(10m, auth ⋉ Y))` does, and regrouped by `user` what
/// the count by `user` over the hosts in `Y` does.
fn of_key_selection<'m>(
    kind: &JoinKind,
    pred: &Predicate<MemoGroupAsInput<'m>>,
    left: &MemoGroupAsInput<'m>,
    right: &MemoGroupAsInput<'m>,
) -> Result<AggregateCoverage, CoverageError> {
    let mut coverage = stored_coverage(left)
        .cloned()
        .ok_or(CoverageError::NoCoverage)?;
    let rows = build_input(left).ok_or(CoverageError::NoCoverage)?;
    let state_fields = &left.schema().fields;
    let row_fields = &rows.schema().fields;
    let mut unmapped = None;
    // A state key column is the input column of the same name; a free variable
    // relation column follows the rows' columns.
    let rows_pred = pred.0.map_columns(&mut |column| {
        if column >= state_fields.len() {
            return row_fields.len() + column - state_fields.len();
        }
        row_fields
            .iter()
            .position(|field| field.name == state_fields[column].name)
            .unwrap_or_else(|| {
                unmapped = Some(column);
                column
            })
    });
    if let Some(key) = unmapped {
        return Err(CoverageError::NotAGroupKey { key });
    }
    // The join is the first operator below the build (the definition's
    // first unlifted operator).
    let below_the_build = 1.min(coverage.definition.unlifted_operators.len());
    coverage.definition.unlifted_operators.insert(
        below_the_build,
        Operator::NonASAP(NonASAPOp::Join {
            kind: kind.clone(),
            pred: Predicate(
                rows_pred
                    .map_operator_refs(&mut |input: &MemoGroupAsInput<'m>| Some(input.group_id)),
            ),
            left: None,
            right: Some(right.group_id),
        }),
    );
    Ok(coverage)
}

/// `coverage` with each box narrowed by `pred`'s conjuncts, each a
/// constraint on a source column of the states' rows (`lineage`); no
/// coverage when a conjunct is not one or a box would select nothing it
/// can state. Example: `host IN (h0, h1)` over the windows of a (host,
/// user) count adds `host IN (h0, h1)` to the windows' selection.
fn narrowed_by<C>(
    mut coverage: AggregateCoverage,
    pred: &Predicate<C>,
    lineage: &[ColumnLineage],
) -> Result<AggregateCoverage, CoverageError> {
    let lineage: Vec<Option<ColumnLineage>> = lineage.iter().cloned().map(Some).collect();
    for conjunct in pred.0.conjuncts() {
        let (column, constraint) = constraint_of(conjunct).ok_or(CoverageError::NoCoverage)?;
        let column = source_column(&lineage, column).ok_or(CoverageError::NoCoverage)?;
        for selection in &mut coverage.selection {
            let combined = combined_with(selection.columns().get(&column), constraint.clone())
                .ok_or(CoverageError::NoCoverage)?;
            let mut columns = selection.columns().clone();
            columns.insert(column.clone(), combined);
            *selection = SelectionBox::new(columns);
        }
    }
    Ok(coverage)
}

/// For a `Filter` that keeps whole states of a grouped `SummaryAgg` by
/// their key columns, the build that computes exactly the kept states: the
/// same build over its input rows filtered by the same predicate on the
/// input columns those keys name. `None` for any other operator.
fn selected_build<'m>(
    operator: &Operator<MemoGroupAsInput<'m>>,
) -> Result<Option<ASAPOp<Built<'m>>>, CoverageError> {
    let Operator::NonASAP(NonASAPOp::Filter {
        pred,
        child: states,
    }) = operator
    else {
        return Ok(None);
    };
    if operator.output_kind() != OperatorResultKind::State {
        return Ok(None);
    }
    let Operator::ASAP(ASAPOp::SummaryAgg {
        child,
        summary_type: family,
        input,
        reduction: Reduction::Reduce(by),
        filter,
    }) = states.operator()
    else {
        return Err(CoverageError::NoCoverage);
    };
    if by.is_without() {
        return Err(CoverageError::NoCoverage);
    }
    // Each state key column is the input column of the same name it groups by.
    let mut unmapped = None;
    let rows_pred = pred.0.map_columns(&mut |column| {
        let mapped = by.keys().get(column).copied().filter(|&input_column| {
            matches!((states.schema().fields.get(column), child.schema().fields.get(input_column)),
                (Some(at_state), Some(at_input)) if at_state.name == at_input.name)
        });
        mapped.unwrap_or_else(|| {
            unmapped = Some(column);
            column
        })
    });
    if let Some(key) = unmapped {
        return Err(CoverageError::NotAGroupKey { key });
    }
    let mut built = |input: &MemoGroupAsInput<'m>| InputOrTemporaryBuild::Input(*input);
    let regrouped_build = |error: SchemaDerivationError| CoverageError::RegroupedBuild {
        reason: error.to_string(),
    };
    let rows = InputOrTemporaryBuild::build(NonASAPOp::Filter {
        pred: Predicate(rows_pred.map_operator_refs(&mut built)),
        child: InputOrTemporaryBuild::Input(child),
    })
    .map_err(regrouped_build)?;
    let reduction = Reduction::Reduce(by);
    summary_agg_layout(rows.schema(), &family, &reduction).map_err(regrouped_build)?;
    Ok(Some(ASAPOp::SummaryAgg {
        child: rows,
        summary_type: family,
        input,
        reduction,
        filter: filter.map(|pred| Predicate(pred.0.map_operator_refs(&mut built))),
    }))
}

/// The coverage of a merge of states covering `inputs`, whose builds read
/// rows with timestamp column `time_column`.
fn of_merge(
    inputs: &[AggregateCoverage],
    time_column: Option<&SourceColumn>,
) -> Result<AggregateCoverage, CoverageError> {
    let first = inputs.first().ok_or(CoverageError::EmptyMerge)?;
    if inputs
        .iter()
        .any(|input| input.definition != first.definition)
    {
        return Err(CoverageError::DefinitionMismatch);
    }
    // A family without a merge is checked as the strictest rule; the
    // executor rejects the merge itself.
    let required = match first.definition.unlifted_operators.first() {
        Some(Operator::ASAP(ASAPOp::SummaryAgg {
            summary_type: family,
            ..
        })) => SummaryTypeCapability::of(family).merge_inputs,
        _ => None,
    }
    .unwrap_or(MergeInputRule::Disjoint);
    let separated = |a: &SelectionBox, b: &SelectionBox| match required {
        MergeInputRule::MayOverlap => true,
        // Consecutive windows of one series: disjoint on the timestamp column.
        MergeInputRule::DisjointInTime => time_column.is_some_and(|column| {
            matches!(
                (a.columns().get(column), b.columns().get(column)),
                (Some(a), Some(b)) if a.disjoint(b)
            )
        }),
        MergeInputRule::Disjoint => a.disjoint(b),
    };
    // Every pair of boxes of different inputs.
    if required != MergeInputRule::MayOverlap
        && inputs.iter().enumerate().any(|(i, input)| {
            inputs[..i].iter().any(|other| {
                input
                    .selection
                    .iter()
                    .any(|a| other.selection.iter().any(|b| !separated(a, b)))
            })
        })
    {
        return Err(CoverageError::InputsOverlap { required });
    }
    Ok(AggregateCoverage {
        definition: first.definition.clone(),
        selection: union(inputs.iter().flat_map(|c| c.selection.clone()).collect()),
    })
}

/// The coverage of a regrouping merge, keyed by `keys`, of states whose
/// merge covers `merged` (`first` is its first input): the same rows
/// (`selection`), computed by the input's build grouped by the columns
/// `keys` name. The input states of one output group are different groups
/// of one build, so their rows are disjoint. A counter family merges only
/// time-disjoint windows, never different groups at one time.
fn regrouped(
    merged: AggregateCoverage,
    first: &MemoGroupAsInput<'_>,
    keys: &[ColumnId],
) -> Result<AggregateCoverage, CoverageError> {
    let Some(Operator::ASAP(ASAPOp::SummaryAgg {
        summary_type: family,
        input,
        reduction,
        filter,
        ..
    })) = merged.definition.unlifted_operators.first()
    else {
        return Err(CoverageError::NoCoverage);
    };
    if !SummaryTypeCapability::merges_groups(family) {
        return Err(CoverageError::SummaryTypeCannotRegroup);
    }
    let state = first.group_properties();
    let rows = build_input(first).ok_or(CoverageError::NoCoverage)?;
    let rows_lineage = &rows.group_properties().column_lineage;
    // The build's input column each key of the state names: the column of
    // the key's lineage (a computed key only the column of the same group
    // and column).
    let mapped = keys
        .iter()
        .map(|&key| {
            // The group key of the same lineage: a state's keys in their
            // order, after a chain's `window_end`.
            let column = match reduction {
                Reduction::Reduce(by) if !by.is_without() => by.keys().iter().copied().find(|&c| {
                    state.column_lineage.get(key).is_some()
                        && state.column_lineage.get(key) == rows_lineage.get(c)
                }),
                // A per-series state keeps its input's columns in place.
                Reduction::PerEntity => Some(key),
                Reduction::Reduce(_) => None,
            };
            column
                .filter(|&column| {
                    state
                        .schema
                        .fields
                        .get(key)
                        .is_some_and(|field| field.is_plain())
                        && matches!(state.column_lineage.get(key),
                            Some(lineage) if Some(lineage) == rows_lineage.get(column))
                })
                .ok_or(CoverageError::NotAGroupKey { key })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let reduction = Reduction::by(mapped);
    summary_agg_layout(rows.schema(), family, &reduction).map_err(|error| {
        CoverageError::RegroupedBuild {
            reason: error.to_string(),
        }
    })?;
    // A direct build's definition, so it is `==` to one.
    let mut definition = merged.definition.clone();
    definition.unlifted_operators[0] = Operator::ASAP(ASAPOp::SummaryAgg {
        child: None,
        summary_type: family.clone(),
        input: input.clone(),
        reduction,
        filter: filter.clone(),
    });
    Ok(AggregateCoverage {
        definition,
        selection: merged.selection,
    })
}

/// The input group the build of summary state `state` reads (its
/// `SummaryAgg`'s input; one build over a chain's window reads its range of
/// the chain's input, which has the input's schema and lineage). `None`
/// when `state` is no summary state.
fn build_input<'m>(state: &MemoGroupAsInput<'m>) -> Option<MemoGroupAsInput<'m>> {
    if let Some(states) = selected_from(state) {
        return build_input(&states);
    }
    match state.operator() {
        Operator::ASAP(
            ASAPOp::SummaryAgg { child, .. } | ASAPOp::SummaryTumblingWindowChain { child, .. },
        ) => Some(child),
        Operator::ASAP(ASAPOp::SummaryMerge { children, .. }) => build_input(children.first()?),
        _ => None,
    }
}

/// The timestamp column of the rows the build of summary state `state`
/// reads ([`build_input`]), as a selection names it.
fn time_column_of_build_input(state: &MemoGroupAsInput<'_>) -> Option<SourceColumn> {
    let rows = build_input(state)?;
    let lineage: Vec<Option<ColumnLineage>> = rows
        .group_properties()
        .column_lineage
        .iter()
        .cloned()
        .map(Some)
        .collect();
    source_column(&lineage, rows.schema().time_index?)
}

/// The coverage of `build`, a `SummaryAgg` or `SummaryTumblingWindowChain`
/// over inputs (or over an input a rule built over them): a chain covers
/// what its `SummaryAgg` over the same input would.
fn of_summary_agg(build: &ASAPOp<Built<'_>>) -> Result<AggregateCoverage, CoverageError> {
    let (ASAPOp::SummaryAgg {
        child,
        summary_type: family,
        input,
        reduction,
        filter,
    }
    | ASAPOp::SummaryTumblingWindowChain {
        child,
        summary_type: family,
        input,
        reduction,
        filter,
        ..
    }) = build
    else {
        unreachable!("called on a SummaryAgg or a chain");
    };
    of_aggregate(child, filter.as_ref(), |filter| {
        Operator::ASAP(ASAPOp::SummaryAgg {
            child: None,
            summary_type: family.clone(),
            input: input.clone(),
            reduction: reduction.clone(),
            filter,
        })
    })
}

/// The coverage of an aggregate over `child`: its input's operators walked
/// down through the liftable operators of its inputs' operators.
/// `filter` is the aggregate's own row filter (a `SummaryAgg`'s), and
/// `unlifted_top` makes the aggregate's unlifted operator from it.
///
/// That filter stays whole in the definition, never in the selection: it
/// keeps every group of its input and empties the states of those no row
/// passes, so it selects no output rows. Example: `COUNT(*) FILTER (WHERE
/// service = 's1') GROUP BY service` counts 0 for `s0`; lifted, it would
/// cover what `COUNT(*) GROUP BY service` covers for `service = 's1'`,
/// and a rule would answer it by a `Filter` that drops `s0` (ProjectASAP/ASAPPlanner#1406).
fn of_aggregate<'m>(
    child: &Built<'m>,
    filter: Option<&Predicate<Built<'m>>>,
    unlifted_top: impl FnOnce(Option<Predicate<Option<MemoGroupId>>>) -> Operator<Option<MemoGroupId>>,
) -> Result<AggregateCoverage, CoverageError> {
    // The operators a predicate can be lifted through, top to bottom, and
    // the first input below them. A subquery's input stays named in the
    // residual of the operator that reads it.
    let mut chain: Vec<Operator<Built<'m>>> = Vec::new();
    let mut base = child.clone();
    loop {
        let operator = base.operator();
        let passes = match &operator {
            Operator::NonASAP(NonASAPOp::Project { .. } | NonASAPOp::Filter { .. }) => true,
            Operator::NonASAP(NonASAPOp::TimeRange { kind, .. }) => *kind == TimeRangeKind::Range,
            // `@ end()` / `@ start()` pin their subtree to one end of the
            // request: not lifted, so their group is the input group.
            Operator::NonASAP(NonASAPOp::TimeShift { shift, .. }) => {
                !matches!(shift.at, Some(AtModifier::Start | AtModifier::End))
            }
            _ => false,
        };
        if !passes {
            break;
        }
        // The main input is an operator's first child.
        base = operator.children()[0].clone();
        chain.push(operator);
    }
    let InputOrTemporaryBuild::Input(base_input) = &base else {
        unreachable!("a rule builds only liftable operators over real inputs");
    };
    let top = lineage_at_top(&base_input.group_properties().column_lineage, &chain);
    let top = top.as_slice();
    // Top-down: decide which conjuncts are lifted. `kept[d]` is the residual
    // of `chain[d]` when it is a `Filter`.
    let mut lifted = BTreeMap::new();
    let agg_filter = filter.map(|pred| Predicate(pred.0.map_operator_refs(&mut group_of)));
    let kept: Vec<Option<Predicate<Option<MemoGroupId>>>> = chain
        .iter()
        .enumerate()
        .map(|(depth, link)| match link {
            Operator::NonASAP(NonASAPOp::Filter { pred, .. }) => {
                residual(pred, top, &chain[..depth], &mut lifted)
            }
            _ => None,
        })
        .collect();
    // A `Scan`'s predicates (PromQL label matchers) are lifted too; when
    // one is, the `Scan` with the rest of its predicates is the last
    // unlifted operator, and there is no input.
    let scan = match base.operator() {
        Operator::NonASAP(NonASAPOp::Scan {
            source,
            predicates,
            schema,
        }) => {
            let lifted_above = lifted.clone();
            let kept = predicates
                .iter()
                .filter_map(|pred| residual(pred, top, &chain, &mut lifted))
                .collect();
            (lifted != lifted_above).then_some(NonASAPOp::Scan {
                source,
                predicates: kept,
                schema,
            })
        }
        _ => None,
    };

    // The `TimeRange` and `TimeShift`s: one interval on the timestamp column
    // of the `TimeRange`'s input, when they make one and it combines with
    // what is lifted on that column already; else they stay unlifted.
    let time = time_constraint(&chain).and_then(|constraint| {
        let depth = chain
            .iter()
            .position(|link| matches!(link, Operator::NonASAP(NonASAPOp::TimeRange { .. })))?;
        let column = chain[depth].children()[0].schema().time_index?;
        let column = column_at_top(column, &chain[..=depth])?;
        source_column(top, column)?;
        Some((column, combined_with(lifted.get(&column), constraint)?))
    });
    let lift_time = time.is_some();
    lifted.extend(time);

    let mut unlifted_operators = vec![unlifted_top(agg_filter)];
    for (depth, link) in chain.iter().enumerate() {
        match link {
            Operator::NonASAP(NonASAPOp::Filter { .. }) => {
                if let Some(rest) = kept[depth].clone() {
                    unlifted_operators.push(Operator::NonASAP(NonASAPOp::Filter {
                        pred: rest,
                        child: None,
                    }));
                }
            }
            Operator::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeShift { .. })
                if lift_time => {}
            other => unlifted_operators.push(unlifted(other)),
        }
    }
    let input = match scan {
        Some(scan) => {
            unlifted_operators.push(Operator::NonASAP(scan));
            None
        }
        None => Some(base_input.group_id),
    };

    let selection = SelectionBox::new(
        lifted
            .into_iter()
            .filter_map(|(column, constraint)| Some((source_column(top, column)?, constraint)))
            .collect(),
    );
    Ok(AggregateCoverage {
        definition: AggregateDefinition {
            input,
            unlifted_operators,
        },
        selection: vec![selection],
    })
}

/// Lift what `pred`'s conjuncts can into `lifted` (keyed by the column of
/// the agg child, whose lineage is `top`) and return the rest, each scalar subquery
/// naming the input it reads. `above`
/// are the operators between the predicate and the `SummaryAgg`, top to
/// bottom. A conjunct on a column [`source_column`] cannot name stays.
fn residual(
    pred: &Predicate<Built<'_>>,
    top: &[Option<ColumnLineage>],
    above: &[Operator<Built<'_>>],
    lifted: &mut BTreeMap<ColumnId, Constraint>,
) -> Option<Predicate<Option<MemoGroupId>>> {
    let mut rest: Vec<ScalarExpr<Option<MemoGroupId>>> = Vec::new();
    for conjunct in pred.0.conjuncts() {
        let lift = constraint_of(conjunct).and_then(|(column, constraint)| {
            let column = column_at_top(column, above)?;
            source_column(top, column)?;
            Some((column, combined_with(lifted.get(&column), constraint)?))
        });
        match lift {
            Some((column, constraint)) => {
                lifted.insert(column, constraint);
            }
            None => rest.push(conjunct.map_operator_refs(&mut group_of)),
        }
    }
    match rest.len() {
        0 => None,
        1 => rest.pop().map(Predicate),
        _ => Some(Predicate(ScalarExpr::BoolAnd(rest))),
    }
}

/// `constraint` combined with what is lifted on its column already
/// (`existing`); `None` when the two do not combine.
fn combined_with(existing: Option<&Constraint>, constraint: Constraint) -> Option<Constraint> {
    match existing {
        Some(existing) => existing.intersect(&constraint),
        None => Some(constraint),
    }
}

/// `link`, a liftable operator or an exact `Aggregate` kept whole in a
/// definition: its main input `None`, every other input its reference.
fn unlifted(link: &Operator<Built<'_>>) -> Operator<Option<MemoGroupId>> {
    let mut operator = link.map_children(group_of);
    match &mut operator {
        Operator::NonASAP(
            NonASAPOp::Filter { child, .. }
            | NonASAPOp::Project { child, .. }
            | NonASAPOp::TimeRange { child, .. }
            | NonASAPOp::TimeShift { child, .. }
            | NonASAPOp::Aggregate { child, .. },
        ) => *child = None,
        _ => unreachable!("only liftable operators and aggregates are unlifted"),
    }
    operator
}

/// Map a column of the input of `above.last()` up to the agg child's output:
/// a `Project` passes it only as a direct column item.
fn column_at_top<C>(mut column: ColumnId, above: &[Operator<C>]) -> Option<ColumnId> {
    for link in above.iter().rev() {
        if let Operator::NonASAP(NonASAPOp::Project { cols, .. }) = link {
            column = cols
                .iter()
                .position(|item| matches!(item.expr, ScalarExpr::Column(c) if c == column))?;
        }
    }
    Some(column)
}

/// The lineage of the aggregate's input columns: the lineage of `base`
/// (the group below the liftable `chain`, top down), carried up through
/// it: a `Filter`, `TimeRange` or `TimeShift` keeps its input's, and a
/// `Project`'s is [`project_lineage`]'s. `None` is a column computed in the
/// chain, which no selection names.
fn lineage_at_top<C>(base: &[ColumnLineage], chain: &[Operator<C>]) -> Vec<Option<ColumnLineage>> {
    let mut lineage: Vec<Option<ColumnLineage>> = base.iter().cloned().map(Some).collect();
    for link in chain.iter().rev() {
        if let Operator::NonASAP(NonASAPOp::Project { cols, .. }) = link {
            lineage = project_lineage(cols, &lineage);
        }
    }
    lineage
}

/// The source column a selection names column `column` by: its lineage, one
/// of `lineage` (per column; `None` computed). `None` when the column is
/// computed, or another column has the same lineage (`Project [a AS k, a AS
/// k2]`), so a selection cannot name it apart.
fn source_column(lineage: &[Option<ColumnLineage>], column: ColumnId) -> Option<SourceColumn> {
    let Some(ColumnLineage::SourceColumn(source_column)) = lineage.get(column)? else {
        return None;
    };
    let namesakes = lineage
        .iter()
        .filter(|other| *other == &lineage[column])
        .count();
    (namesakes == 1).then(|| source_column.clone())
}

/// The interval on the timestamp column that `links` (top down, the
/// `TimeRange` and `TimeShift`s between an aggregate and its input) select:
/// `(anchor − o − W, anchor − o]` for the one range `TimeRange` of width W
/// and the shifts' offsets summing to o, left-open and right-closed like a
/// PromQL range. The anchor is the evaluation time t
/// (`EvaluationTimePlusMs`), or T for `@ T` (`FixedValue(Timestamp)`).
/// `None` when they are not one interval: no or several range `TimeRange`s,
/// an instant one, several `@`s, or an `@ end()` or `@ start()`, which pins
/// its subtree to one end of the request and is never lifted (the front
/// ends put it above the subtree it anchors).
fn time_constraint<C>(links: &[Operator<C>]) -> Option<Constraint> {
    let (mut width, mut offset_ms, mut at) = (None, 0i64, None::<AtModifier>);
    for link in links {
        match link {
            Operator::NonASAP(NonASAPOp::TimeRange { range, kind, .. }) => {
                if *kind != TimeRangeKind::Range || width.replace(*range.value()?).is_some() {
                    return None;
                }
            }
            Operator::NonASAP(NonASAPOp::TimeShift { shift, .. }) => {
                offset_ms = offset_ms.checked_add(shift.offset_ms)?;
                if let Some(anchor) = shift.at {
                    if at.replace(anchor).is_some() {
                        return None;
                    }
                }
            }
            _ => {}
        }
    }
    let width_ms = i64::try_from(width?.as_millis()).ok()?;
    let fixed_anchor = match at {
        Some(AtModifier::Timestamp(ms)) => Some(ms),
        Some(AtModifier::Start | AtModifier::End) => return None,
        None => None,
    };
    let before_anchor = |ms: i64| -> Option<IntervalConstraintLimit> {
        Some(match fixed_anchor {
            Some(anchor) => {
                IntervalConstraintLimit::FixedValue(ScalarValue::Timestamp(anchor.checked_sub(ms)?))
            }
            None => IntervalConstraintLimit::EvaluationTimePlusMs(ms.checked_neg()?),
        })
    };
    Some(Constraint::Interval {
        lower: Bound::Excluded(before_anchor(offset_ms.checked_add(width_ms)?)?),
        upper: Bound::Included(before_anchor(offset_ms)?),
    })
}

/// The coverage of `selection`, a `TimeRange` or `TimeShift` over a chain
/// (through more of them): the chain's coverage with the interval they
/// select on the timestamp column of the chain's input, in every box
/// (when it does not combine with the chain's constraint on that column,
/// the chain's selection with the `TimeRange` and `TimeShift`s unlifted
/// below the build: `TimeRange(10m, Chain[w](Filter(ts > T0, X)))` covers
/// what `SummaryAgg(TimeRange(10m, Filter(ts > T0, X)))` does);
/// moved `offset_ms` earlier (0: not moved), as by a `TimeShift` of that
/// offset just below `selection`: a `TimeRangeCover`'s range over its
/// narrowest level, under the cover's offset.
fn of_window_selection(
    selection: &Operator<MemoGroupAsInput<'_>>,
    offset_ms: i64,
) -> Result<AggregateCoverage, CoverageError> {
    let mut links = vec![selection.clone()];
    if offset_ms != 0 {
        links.push(Operator::NonASAP(NonASAPOp::TimeShift {
            shift: TimeShift {
                offset_ms,
                at: None,
            },
            child: *selection.children()[0],
        }));
    }
    let mut below = *selection.children()[0];
    while let Some(child) = selected_from(&below) {
        links.push(below.operator());
        below = child;
    }
    let only_time_selections = links.iter().all(|link| {
        matches!(
            link,
            Operator::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeShift { .. })
        )
    });
    if !only_time_selections
        || !matches!(
            below.operator(),
            Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
        )
    {
        return Err(CoverageError::NoCoverage);
    }
    let chain = stored_coverage(&below).ok_or(CoverageError::NoCoverage)?;
    let time_column = time_column_of_build_input(&below).ok_or(CoverageError::NoCoverage)?;
    let constraint = time_constraint(&links).ok_or(CoverageError::NoCoverage)?;
    let selection: Option<Vec<SelectionBox>> = chain
        .selection
        .iter()
        .map(|selection_box| {
            let mut columns = selection_box.columns().clone();
            let combined = combined_with(columns.get(&time_column), constraint.clone())?;
            columns.insert(time_column.clone(), combined);
            Some(SelectionBox::new(columns))
        })
        .collect();
    if let Some(selection) = selection {
        return Ok(AggregateCoverage {
            definition: chain.definition.clone(),
            selection,
        });
    }
    // The interval does not combine with the chain's own constraint on the
    // timestamp column (a fixed bound against one relative to the
    // evaluation time): the windows stay unlifted, below the build, as
    // `of_aggregate` keeps them for the same `SummaryAgg` over the rows.
    let mut definition = chain.definition.clone();
    let below_the_build = 1.min(definition.unlifted_operators.len());
    definition.unlifted_operators.splice(
        below_the_build..below_the_build,
        links.iter().map(|link| link.map_children(|_| None)),
    );
    Ok(AggregateCoverage {
        definition,
        selection: chain.selection.clone(),
    })
}
