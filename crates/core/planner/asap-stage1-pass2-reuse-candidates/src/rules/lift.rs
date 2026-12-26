//! The lift rule's cut with key selection (free variables design, rules R1 and R4):
//! a summary state group over rows that a semi- or anti-join with a free variable
//! relation selects is also computed from the same state kept per value of
//! the free variable's columns over the static rows below the join, by selecting the
//! bound partitions at query time and, when the free variable's columns are not
//! among the state's keys, merging them.
//!
//! Example: the exact count by `user` over `TimeRange(10m, auth ⋉ Y on
//! host)` gets the candidate `SummaryMerge { group_by: [user] }(Semi(F, Y
//! on host))`, where `F` is the exact count by `(user, host)` over
//! `TimeRange(10m, auth)`. `F` reads no free variable, so it may be kept across
//! evaluations; the selection and the merge read `Y` at query time.

use std::collections::BTreeSet;

use crate::rules::candidates::{
    add_candidate_if_output_matches, add_candidates_per_input_parameters,
    add_group_computing_itself,
};
use crate::Pass2RuleError;
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::operator::{AggIntent, FreeVariableJoin, Reduction};
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::scalar::{ColumnRef, ScalarValue};
use asap_types::ir::schema::{ColumnId, FieldDataType};
use asap_types::ir::{
    ASAPOp, ExprSemantics, FreeVariableId, NonASAPOp, Operator, Predicate, ProjectItem, ScalarExpr,
    Slot,
};
use asap_types::stages::{
    listed_build_parameters, Memo, MemoGroupId, OriginOfCandidateForMemoGroup,
};
use asap_types::summary_type::{
    absorbed_free_variables, FreeVariableRead, FreeVariableShape, SketchAlgorithm, StateAtCut,
    StatisticKind, SummaryInputExpr, SummaryUpdate,
};
use asap_types::workload::FreeVariableDomain;

/// A column of a join's left input and a column of its free variable relation.
type ColumnPair = (ColumnId, ColumnId);

/// One semi- or anti-join with a free variable relation between a state and its
/// static rows: its kind, its equi-join pairs (column of its left input,
/// column of the free variable relation), and the free variable relation's group and id.
#[derive(Debug, Clone)]
struct KeySelectionJoin {
    kind: JoinKind,
    pairs: Vec<ColumnPair>,
    /// A threshold conjunct `left > right` (left column, free variable relation
    /// column): a per-binding rank readout serves it (R2), key selection
    /// does not.
    threshold: Option<ColumnPair>,
    relation: MemoGroupId,
    free_variable: FreeVariableId,
}

/// The rows below a state group, split at its free variable joins: the row-wise
/// layers (`TimeRange`, `TimeShift`, a `Filter` reading no free variable) above the
/// static rows, outermost first, and the free variable joins, innermost first.
struct LiftedRows {
    row_wise_layers: Vec<Operator<MemoGroupId>>,
    joins: Vec<KeySelectionJoin>,
    static_rows: MemoGroupId,
}

/// One key selection [`add_key_selection_candidates`] added: the state
/// group it computes, the fine state group it selects from, its joins
/// (left columns the fine state's), and its merge's `group_by` (`None`
/// without a merge), which [`add_key_selections_over_panes`] adds again
/// over the fine state's panes.
#[derive(Debug, Clone)]
pub(crate) struct KeySelection {
    state: MemoGroupId,
    fine: MemoGroupId,
    joins: Vec<KeySelectionJoin>,
    merge_by: Option<Vec<ColumnId>>,
}

/// Adds, to every summary state group whose rows reach static rows through
/// row-wise layers and equi semi- or anti-joins with free variable relations only,
/// the key-selection candidate over the fine state the capability check
/// (`absorbed_free_variables`) accepts: one build per listed θ of the fine state,
/// origin `Lift`. The fine state is keyed by the state's keys, then the
/// free variable columns that are not among them; it merges only when there are
/// such columns. Returns the key selections it added.
pub(crate) fn add_key_selection_candidates(
    memo: &mut Memo,
) -> Result<Vec<KeySelection>, Pass2RuleError> {
    let mut added = Vec::new();
    for index in 0..memo.groups().len() {
        let state = MemoGroupId(index as u32);
        let (child, summary_type, input, filter, group_keys) =
            match &memo.groups()[index].expression {
                Operator::ASAP(ASAPOp::SummaryAgg {
                    child,
                    summary_type,
                    input,
                    reduction: Reduction::Reduce(by),
                    filter,
                }) if !by.is_without() && !reads_no_free_variable(memo, *child) => (
                    *child,
                    summary_type.clone(),
                    input.clone(),
                    filter.clone(),
                    by.keys().to_vec(),
                ),
                _ => continue,
            };
        let Some(lifted) = lifted_rows(memo, child) else {
            continue;
        };
        if lifted.joins.iter().any(|join| join.threshold.is_some()) {
            continue;
        }
        let mut partitions: Vec<ColumnId> = group_keys.clone();
        for join in &lifted.joins {
            push_left_columns(&mut partitions, &join.pairs);
        }
        let names = column_names(memo, child);
        let name_of = |columns: &[ColumnId]| -> BTreeSet<String> {
            columns
                .iter()
                .map(|&column| names[column].clone())
                .collect()
        };
        let state_at_cut = StateAtCut {
            summary_type: summary_type.clone(),
            partition_columns: name_of(&partitions),
            item_columns: input.item.as_ref().map(named_columns).unwrap_or_default(),
            value_column: named_columns(&input.weight).into_iter().next(),
        };
        let free_variables: Vec<FreeVariableRead> = lifted
            .joins
            .iter()
            .map(|join| FreeVariableRead {
                free_variable: join.free_variable.clone(),
                shape: FreeVariableShape::KeyValue,
                columns: join
                    .pairs
                    .iter()
                    .map(|&(left, _)| names[left].clone())
                    .collect(),
            })
            .collect();
        let absorbed =
            absorbed_free_variables(&state_at_cut, &name_of(&group_keys), &free_variables, None);
        if !free_variables
            .iter()
            .all(|free_variable| absorbed.contains(&free_variable.free_variable))
        {
            continue;
        }
        // Partition `p` of the fine state is its column `p`.
        let joins: Vec<KeySelectionJoin> = lifted
            .joins
            .iter()
            .map(|join| KeySelectionJoin {
                pairs: join
                    .pairs
                    .iter()
                    .map(|&(left, right)| (partition_of(&partitions, left), right))
                    .collect(),
                ..join.clone()
            })
            .collect();
        let merge_by =
            (partitions.len() > group_keys.len()).then(|| (0..group_keys.len()).collect());
        let rows = static_rows_group(memo, &lifted)?;
        let fine_expression = Operator::ASAP(ASAPOp::SummaryAgg {
            child: rows,
            summary_type,
            input,
            reduction: Reduction::by(partitions),
            filter,
        });
        let Some(fine) = state_group_with_listed_builds(memo, fine_expression)? else {
            continue;
        };
        add_selection(memo, state, fine, &joins, merge_by.clone())?;
        added.push(KeySelection {
            state,
            fine,
            joins,
            merge_by,
        });
    }
    Ok(added)
}

/// The group of the static rows `s` below `lifted`'s joins: its row-wise
/// layers over the rows below the joins. Every layer and join keeps its
/// input's schema, so the columns keep their positions.
fn static_rows_group(memo: &mut Memo, lifted: &LiftedRows) -> Result<MemoGroupId, Pass2RuleError> {
    let mut rows = lifted.static_rows;
    for layer in lifted.row_wise_layers.iter().rev() {
        rows = add_group_computing_itself(
            memo,
            layer.map_children(|_| rows),
            OriginOfCandidateForMemoGroup::Lift,
        )?;
    }
    Ok(rows)
}

/// The group of the state build `expression`, with one build per listed θ
/// when it has no candidate yet; `None` when it has none (a Count-Min over
/// weights not proven non-negative).
fn state_group_with_listed_builds(
    memo: &mut Memo,
    expression: Operator<MemoGroupId>,
) -> Result<Option<MemoGroupId>, Pass2RuleError> {
    let group = memo.find_or_add_group(expression.clone())?;
    if memo.groups()[group.0 as usize].candidates.is_empty() {
        let listed = listed_build_parameters(
            &expression,
            &memo.groups()[group.0 as usize].group_properties,
        );
        for theta in listed {
            add_candidate_if_output_matches(
                memo,
                group,
                expression.clone(),
                theta,
                OriginOfCandidateForMemoGroup::Lift,
            )?;
        }
    }
    Ok((!memo.groups()[group.0 as usize].candidates.is_empty()).then_some(group))
}

/// Adds to `state` the selection of `joins` (left columns those of
/// `states`) over the group `states` and, with `merge_by`, the regrouping
/// merge by those positions of `states`' columns: one candidate per θ of
/// `states`. Without a merge the outermost join is the candidate.
fn add_selection(
    memo: &mut Memo,
    state: MemoGroupId,
    states: MemoGroupId,
    joins: &[KeySelectionJoin],
    merge_by: Option<Vec<ColumnId>>,
) -> Result<(), Pass2RuleError> {
    let width = memo.groups()[states.0 as usize]
        .group_properties
        .schema
        .fields
        .len();
    let join_over = |join: &KeySelectionJoin, left: MemoGroupId| {
        Operator::NonASAP(NonASAPOp::Join {
            kind: join.kind.clone(),
            pred: equi_predicate(
                join.pairs
                    .iter()
                    .map(|&(left, right)| (left, width + right)),
            ),
            left,
            right: join.relation,
        })
    };
    let Some((outermost, inner)) = joins.split_last() else {
        return Ok(());
    };
    let mut selected = states;
    for join in inner {
        selected = add_group_computing_itself(
            memo,
            join_over(join, selected),
            OriginOfCandidateForMemoGroup::Lift,
        )?;
    }
    let operator = match merge_by {
        None => join_over(outermost, selected),
        Some(group_by) => {
            let selected = add_group_computing_itself(
                memo,
                join_over(outermost, selected),
                OriginOfCandidateForMemoGroup::Lift,
            )?;
            Operator::ASAP(ASAPOp::SummaryMerge {
                children: vec![selected],
                group_by: Some(group_by),
            })
        }
    };
    add_candidates_per_input_parameters(memo, state, operator, OriginOfCandidateForMemoGroup::Lift)
}

/// After the chains rule: each key selection of `selections` whose fine
/// state group has a pane chain (a `SummaryMerge` over a `TimeRange` over a
/// `SummaryTumblingWindowChain` among its candidates) is added again over
/// the panes, below the pane merge, so a readout merges the panes of the
/// selected keys only (`|Y| × panes`), not every key's.
pub(crate) fn add_key_selections_over_panes(
    memo: &mut Memo,
    selections: &[KeySelection],
) -> Result<(), Pass2RuleError> {
    let mut over_panes: Vec<(usize, MemoGroupId)> = Vec::new();
    for (index, selection) in selections.iter().enumerate() {
        for candidate in &memo.groups()[selection.fine.0 as usize].candidates {
            let Operator::ASAP(ASAPOp::SummaryMerge {
                children,
                group_by: None,
            }) = &candidate.expression.operator
            else {
                continue;
            };
            let [panes] = children.as_slice() else {
                continue;
            };
            // One level's windows (a `TimeRange` over a chain) or a
            // multi-level cover's (a `TimeRangeCover` over chains): both
            // have a chain's rows.
            let is_chain = |group: &MemoGroupId| {
                matches!(
                    memo.groups()[group.0 as usize].expression,
                    Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
                )
            };
            let reads_panes = match &memo.groups()[panes.0 as usize].expression {
                Operator::NonASAP(NonASAPOp::TimeRange { child, .. }) => is_chain(child),
                Operator::NonASAP(NonASAPOp::TimeRangeCover { levels, .. }) => {
                    levels.iter().all(is_chain)
                }
                _ => false,
            };
            if reads_panes && !over_panes.contains(&(index, *panes)) {
                over_panes.push((index, *panes));
            }
        }
    }
    for (index, panes) in over_panes {
        let selection = &selections[index];
        let keys = match &memo.groups()[selection.fine.0 as usize].expression {
            Operator::ASAP(ASAPOp::SummaryAgg {
                reduction: Reduction::Reduce(by),
                ..
            }) => by.keys().len(),
            _ => continue,
        };
        // The panes' rows are (window_end, keys…, state): each key one
        // column right of its place in the fine state's rows.
        let joins: Vec<KeySelectionJoin> = selection
            .joins
            .iter()
            .map(|join| KeySelectionJoin {
                pairs: join
                    .pairs
                    .iter()
                    .map(|&(left, right)| (left + 1, right))
                    .collect(),
                ..join.clone()
            })
            .collect();
        let merge_by = match &selection.merge_by {
            Some(by) => by.iter().map(|&position| position + 1).collect(),
            None => (1..=keys).collect(),
        };
        add_selection(memo, selection.state, panes, &joins, Some(merge_by))?;
    }
    Ok(())
}

/// The semi- or anti-join `operator` with a free variable relation on column
/// equalities and at most one threshold ([`KeySelectionJoin`]), and its left
/// input; `None` for any other operator.
fn key_selection_join(
    memo: &Memo,
    operator: &Operator<MemoGroupId>,
) -> Option<(KeySelectionJoin, MemoGroupId)> {
    let Operator::NonASAP(op) = operator else {
        return None;
    };
    let FreeVariableJoin {
        kind,
        pred,
        left,
        right,
    } = op.free_variable_join_where(|right| {
        memo.groups()[right.0 as usize]
            .expression
            .is_free_variable_relation()
    })?;
    let Operator::NonASAP(NonASAPOp::FreeVariableRelation { id, .. }) =
        &memo.groups()[right.0 as usize].expression
    else {
        return None;
    };
    let left_width = memo.groups()[left.0 as usize]
        .group_properties
        .schema
        .fields
        .len();
    let (pairs, threshold) = split_join_predicate(&pred.0, left_width)?;
    Some((
        KeySelectionJoin {
            kind,
            pairs,
            threshold,
            relation: *right,
            free_variable: id.clone(),
        },
        *left,
    ))
}

/// The rows below a state ([`LiftedRows`]); `None` when anything but a
/// row-wise layer or an equi semi- or anti-join with a free variable relation reads
/// a free variable on the way down, or when no free variable join is met.
fn lifted_rows(memo: &Memo, rows: MemoGroupId) -> Option<LiftedRows> {
    let mut row_wise_layers = Vec::new();
    let mut joins = Vec::new();
    let mut current = rows;
    while !reads_no_free_variable(memo, current) {
        let expression = &memo.groups()[current.0 as usize].expression;
        match expression {
            // A layer that reads a free variable itself (a window-range free variable) would
            // keep it in the static rows: no cut.
            _ if !expression.own_free_variables().is_empty() => return None,
            Operator::NonASAP(
                NonASAPOp::TimeRange { child, .. } | NonASAPOp::TimeShift { child, .. },
            ) => {
                row_wise_layers.push(expression.clone());
                current = *child;
            }
            Operator::NonASAP(NonASAPOp::Filter { pred, child })
                if pred.0.operator_refs().is_empty() =>
            {
                row_wise_layers.push(expression.clone());
                current = *child;
            }
            _ => {
                let (join, left) = key_selection_join(memo, expression)?;
                joins.push(join);
                current = left;
            }
        }
    }
    if joins.is_empty() {
        return None;
    }
    joins.reverse();
    Some(LiftedRows {
        row_wise_layers,
        joins,
        static_rows: current,
    })
}

/// A join predicate as its column equalities (left column, right column)
/// and at most one threshold `left > right` (also written `right < left`),
/// right columns counted from the right input's first; `None` for any
/// other predicate.
fn split_join_predicate<C>(
    pred: &ScalarExpr<C>,
    left_width: usize,
) -> Option<(Vec<ColumnPair>, Option<ColumnPair>)> {
    let conjuncts: Vec<&ScalarExpr<C>> = match pred {
        ScalarExpr::BoolAnd(conjuncts) => conjuncts.iter().collect(),
        conjunct => vec![conjunct],
    };
    let mut pairs = Vec::new();
    let mut threshold = None;
    for conjunct in conjuncts {
        let ScalarExpr::Compare {
            left, op, right, ..
        } = conjunct
        else {
            return None;
        };
        let (ScalarExpr::Column(a), ScalarExpr::Column(b)) = (left.as_ref(), right.as_ref()) else {
            return None;
        };
        let (a, b) = (*a, *b);
        match op {
            CompareOpKind::Eq if a < left_width && b >= left_width => {
                pairs.push((a, b - left_width))
            }
            CompareOpKind::Eq if b < left_width && a >= left_width => {
                pairs.push((b, a - left_width))
            }
            CompareOpKind::Gt if a < left_width && b >= left_width && threshold.is_none() => {
                threshold = Some((a, b - left_width))
            }
            CompareOpKind::Lt if b < left_width && a >= left_width && threshold.is_none() => {
                threshold = Some((b, a - left_width))
            }
            _ => return None,
        }
    }
    Some((pairs, threshold))
}

/// Adds, to every `count(*)` aggregate whose rows reach static rows
/// through row-wise layers and one semi-join with a free variable relation, the sum
/// of one per-binding readout per bound row (free variables rule R3, `SummaryJoin`)
/// over a state kept over the static rows:
/// - on equalities alone (`host IN $Y`): a Count-Min over the free variable's
///   column, read for each row's item (`ItemFrequency`);
/// - with a threshold (`bytes > $T`, per host `host = Y.host AND bytes >
///   Y.thresh`): a KLL over the threshold's column per value of the equal
///   columns, read for the count of values above each row's threshold
///   (`Rank`).
///
/// The group's keys must be among the free variable's equal columns (R7: the
/// readout lists only the bound rows' keys). Example: `count(*) … WHERE
/// host IN $Y` is `sum(count)` over `SummaryJoin { inner: Count-Min over
/// host, outer: Dedup(Y by host), partition_keys: [], query: ItemFrequency,
/// parameter: 0 }`, read as `coalesce(sum, 0)`: a global sum is NULL over
/// no bound row, where `count(*)` is 0.
pub(crate) fn add_per_binding_readout_candidates(memo: &mut Memo) -> Result<(), Pass2RuleError> {
    for index in 0..memo.groups().len() {
        let group = MemoGroupId(index as u32);
        let (child, group_keys, output_names) = match &memo.groups()[index].expression {
            Operator::NonASAP(NonASAPOp::Aggregate {
                child,
                reduction: Slot::Value(Reduction::Reduce(by)),
                measures,
                output_names,
                filters,
                having: None,
            }) if !by.is_without()
                && matches!(measures.as_slice(), [Slot::Value(AggIntent::Count)])
                && filters.iter().all(Option::is_none)
                && !reads_no_free_variable(memo, *child) =>
            {
                (*child, by.keys().to_vec(), output_names.clone())
            }
            _ => continue,
        };
        let Some(lifted) = lifted_rows(memo, child) else {
            continue;
        };
        let [join] = lifted.joins.as_slice() else {
            continue;
        };
        if join.kind != JoinKind::Semi {
            continue;
        }
        // R7: each group key is a column the free variable binds, listed by its rows.
        let Some(outer_keys) = group_keys
            .iter()
            .map(|key| {
                join.pairs
                    .iter()
                    .find(|(left, _)| left == key)
                    .map(|&(_, right)| right)
            })
            .collect::<Option<Vec<ColumnId>>>()
        else {
            continue;
        };
        let names = column_names(memo, child);
        let (summary_type, input, partitions, query, parameter) = match join.threshold {
            None => {
                let [(item, item_in_relation)] = join.pairs.as_slice() else {
                    continue;
                };
                (
                    SketchAlgorithm::CountMinSketch,
                    SummaryUpdate {
                        item: Some(SummaryInputExpr::Column(ColumnRef::Named(
                            names[*item].clone(),
                        ))),
                        weight: SummaryInputExpr::Constant(1.0),
                    },
                    Vec::new(),
                    StatisticKind::ItemFrequency,
                    *item_in_relation,
                )
            }
            Some((value, threshold_in_relation)) => {
                let mut partitions: Vec<ColumnId> = Vec::new();
                push_left_columns(&mut partitions, &join.pairs);
                (
                    SketchAlgorithm::KLL,
                    SummaryUpdate::column(ColumnRef::Named(names[value].clone())),
                    partitions,
                    StatisticKind::Rank,
                    threshold_in_relation,
                )
            }
        };
        let (shape, free_variable_columns) = match join.threshold {
            None => (
                FreeVariableShape::KeyValue,
                join.pairs
                    .iter()
                    .map(|&(left, _)| names[left].clone())
                    .collect(),
            ),
            Some((value, _)) => (FreeVariableShape::Threshold, vec![names[value].clone()]),
        };
        let state_at_cut = StateAtCut {
            summary_type: FieldDataType::Sketch(summary_type),
            partition_columns: partitions.iter().map(|&c| names[c].clone()).collect(),
            item_columns: input.item.as_ref().map(named_columns).unwrap_or_default(),
            value_column: named_columns(&input.weight).into_iter().next(),
        };
        let free_variable = FreeVariableRead {
            free_variable: join.free_variable.clone(),
            shape,
            columns: free_variable_columns,
        };
        let group_columns: BTreeSet<String> =
            group_keys.iter().map(|&k| names[k].clone()).collect();
        if !absorbed_free_variables(&state_at_cut, &group_columns, &[free_variable], None)
            .contains(&join.free_variable)
        {
            continue;
        }
        let rows = static_rows_group(memo, &lifted)?;
        let Some(states) = state_group_with_listed_builds(
            memo,
            Operator::ASAP(ASAPOp::SummaryAgg {
                child: rows,
                summary_type: FieldDataType::Sketch(summary_type),
                input,
                reduction: Reduction::by(partitions.clone()),
                filter: None,
            }),
        )?
        else {
            continue;
        };
        // The binding rows the readout reads, one count per row:
        // - each bound item once (`Dedup` by the item's column): a relation
        //   free variable holds distinct rows, but a `$Y` of `(host, user)` binding
        //   `host` may hold a host twice, and the semi-join counts a row
        //   once however many rows of `$Y` match it;
        // - a single threshold only from a one-row `$T` (the count above
        //   one threshold; over several, a row counts once for the lowest);
        // - per value of the equal columns, the lowest threshold
        //   (`min(thresh)` by host): a row counts once if it is above any.
        let relation_width = memo.groups()[join.relation.0 as usize]
            .group_properties
            .schema
            .fields
            .len();
        let identity: Vec<ColumnId> = (0..relation_width).collect();
        let (outer_operator, outer_of_relation, partition_keys, parameter) = match join.threshold {
            None => (
                Some(Operator::NonASAP(NonASAPOp::Dedup {
                    cols: vec![parameter],
                    child: join.relation,
                })),
                identity,
                Vec::new(),
                parameter,
            ),
            Some(_) if join.pairs.is_empty() => {
                let one_row = matches!(
                    memo.free_variable(&join.free_variable)
                        .map(|free_variable| &free_variable.domain),
                    Some(FreeVariableDomain::Relation { max_rows: 1, .. })
                );
                if !one_row {
                    continue;
                }
                (None, identity, Vec::new(), parameter)
            }
            Some(_) => {
                // Outer row: the equal columns in pair order, then the
                // lowest threshold; partition `p` of the states is their
                // column `p`.
                let keys: Vec<ColumnId> = join.pairs.iter().map(|&(_, right)| right).collect();
                let mut outer_of_relation = vec![usize::MAX; relation_width];
                for (position, &right) in keys.iter().enumerate() {
                    outer_of_relation[right] = position;
                }
                let partition_keys = join
                    .pairs
                    .iter()
                    .enumerate()
                    .map(|(position, &(left, _))| (position, partition_of(&partitions, left)))
                    .collect();
                (
                    Some(Operator::NonASAP(NonASAPOp::Aggregate {
                        child: join.relation,
                        reduction: Slot::Value(Reduction::by(keys.clone())),
                        measures: vec![Slot::Value(AggIntent::Min {
                            col: Some(parameter),
                        })],
                        output_names: vec![column_names(memo, join.relation)[parameter].clone()],
                        filters: Vec::new(),
                        having: None,
                    })),
                    outer_of_relation,
                    partition_keys,
                    keys.len(),
                )
            }
        };
        let outer = match outer_operator {
            Some(operator) => {
                add_group_computing_itself(memo, operator, OriginOfCandidateForMemoGroup::Lift)?
            }
            None => join.relation,
        };
        let outer_keys: Vec<ColumnId> = outer_keys
            .iter()
            .map(|&right| outer_of_relation[right])
            .collect();
        // A readout reads no θ of its own: the one candidate has none (as
        // a `SummaryEstimate`'s), whatever θ its states are built with.
        let readout_expression = Operator::ASAP(ASAPOp::SummaryJoin {
            inner: states,
            outer,
            partition_keys,
            query,
            parameter,
        });
        let mut readout = memo.find_or_add_group(readout_expression.clone())?;
        if memo.groups()[readout.0 as usize].candidates.is_empty() {
            add_candidate_if_output_matches(
                memo,
                readout,
                readout_expression,
                None,
                OriginOfCandidateForMemoGroup::Lift,
            )?;
        }
        let estimate = memo.groups()[outer.0 as usize]
            .group_properties
            .schema
            .fields
            .len();
        // A group the exact aggregate returns has a row; a bound key with
        // no row has none, where the readout counts 0.
        if !outer_keys.is_empty() {
            readout = add_group_computing_itself(
                memo,
                Operator::NonASAP(NonASAPOp::Filter {
                    pred: Predicate(ScalarExpr::Compare {
                        left: Box::new(ScalarExpr::Column(estimate)),
                        op: CompareOpKind::Gt,
                        right: Box::new(ScalarExpr::Literal(ScalarValue::Int64(0))),
                        semantics: ExprSemantics::Sql,
                    }),
                    child: readout,
                }),
                OriginOfCandidateForMemoGroup::Lift,
            )?;
        }
        let sum = Operator::NonASAP(NonASAPOp::Aggregate {
            child: readout,
            reduction: Slot::Value(Reduction::by(outer_keys)),
            measures: vec![Slot::Value(AggIntent::Sum {
                col: Some(estimate),
            })],
            output_names,
            filters: Vec::new(),
            having: None,
        });
        if add_candidate_if_output_matches(
            memo,
            group,
            sum.clone(),
            None,
            OriginOfCandidateForMemoGroup::Lift,
        )?
        .is_some()
        {
            continue;
        }
        // A global sum is NULL over no bound row, where `count(*)` is 0.
        let summed = add_group_computing_itself(memo, sum, OriginOfCandidateForMemoGroup::Lift)?;
        let summed_names = column_names(memo, summed);
        let last = summed_names.len() - 1;
        let cols = summed_names
            .into_iter()
            .enumerate()
            .map(|(column, name)| ProjectItem {
                alias: Some(name),
                expr: if column == last {
                    ScalarExpr::FunctionCall {
                        name: "coalesce".into(),
                        args: vec![
                            ScalarExpr::Column(column),
                            ScalarExpr::Literal(ScalarValue::Int64(0)),
                        ],
                    }
                } else {
                    ScalarExpr::Column(column)
                },
            })
            .collect();
        add_candidate_if_output_matches(
            memo,
            group,
            Operator::NonASAP(NonASAPOp::Project {
                cols,
                child: summed,
            }),
            None,
            OriginOfCandidateForMemoGroup::Lift,
        )?;
    }
    Ok(())
}

/// Appends to `columns` each left column of `pairs` not in it yet.
fn push_left_columns(columns: &mut Vec<ColumnId>, pairs: &[ColumnPair]) {
    for &(left, _) in pairs {
        if !columns.contains(&left) {
            columns.push(left);
        }
    }
}

/// The partition of a state kept per `partitions` that holds column `left`.
fn partition_of(partitions: &[ColumnId], left: ColumnId) -> usize {
    partitions
        .iter()
        .position(|&p| p == left)
        .expect("each join column is a partition column")
}

/// `left = right` for each pair, as one conjunction.
fn equi_predicate(pairs: impl Iterator<Item = ColumnPair>) -> Predicate<MemoGroupId> {
    let mut conjuncts: Vec<ScalarExpr<MemoGroupId>> = pairs
        .map(|(left, right)| ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(left)),
            op: CompareOpKind::Eq,
            right: Box::new(ScalarExpr::Column(right)),
            semantics: ExprSemantics::Sql,
        })
        .collect();
    Predicate(match conjuncts.len() {
        1 => conjuncts.remove(0),
        _ => ScalarExpr::BoolAnd(conjuncts),
    })
}

fn reads_no_free_variable(memo: &Memo, group: MemoGroupId) -> bool {
    memo.groups()[group.0 as usize]
        .group_properties
        .reads_free_variables
        .is_empty()
}

fn column_names(memo: &Memo, group: MemoGroupId) -> Vec<String> {
    memo.groups()[group.0 as usize]
        .group_properties
        .schema
        .fields
        .iter()
        .map(|field| field.name.clone())
        .collect()
}

/// The column names `expr` reads by name: one for a named column, each of
/// a tuple's.
fn named_columns(expr: &SummaryInputExpr) -> Vec<String> {
    match expr {
        SummaryInputExpr::Column(ColumnRef::Named(name)) => vec![name.clone()],
        SummaryInputExpr::Tuple(items) => items.iter().flat_map(named_columns).collect(),
        _ => Vec::new(),
    }
}
