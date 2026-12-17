//! The lift rule's cut with key selection (holes design, rules R1 and R4):
//! a summary state group over rows that a semi- or anti-join with a hole
//! relation selects is also computed from the same state kept per value of
//! the hole's columns over the static rows below the join, by selecting the
//! bound partitions at query time and, when the hole's columns are not
//! among the state's keys, merging them.
//!
//! Example: the exact count by `user` over `TimeRange(10m, auth ⋉ Y on
//! host)` gets the candidate `SummaryMerge { group_by: [user] }(Semi(F, Y
//! on host))`, where `F` is the exact count by `(user, host)` over
//! `TimeRange(10m, auth)`. `F` reads no hole, so it may be kept across
//! evaluations; the selection and the merge read `Y` at query time.

use std::collections::BTreeSet;

use crate::rules::candidates::{
    add_candidate_if_output_matches, add_candidates_per_input_parameters,
    add_group_computing_itself,
};
use crate::Pass2RuleError;
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::operator::Reduction;
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::scalar::ColumnRef;
use asap_types::ir::schema::ColumnId;
use asap_types::ir::{ASAPOp, HoleId, NonASAPOp, Operator, Predicate, ScalarExpr};
use asap_types::stages::{
    listed_build_parameters, Memo, MemoGroupId, OriginOfCandidateForMemoGroup,
};
use asap_types::summary_type::{absorbed_holes, HoleRead, HoleShape, StateAtCut, SummaryInputExpr};

/// A column of a join's left input and a column of its hole relation.
type ColumnPair = (ColumnId, ColumnId);

/// One semi- or anti-join with a hole relation between a state and its
/// static rows: its kind, its equi-join pairs (column of its left input,
/// column of the hole relation), and the hole relation's group and id.
#[derive(Debug, Clone)]
struct HoleJoin {
    kind: JoinKind,
    pairs: Vec<ColumnPair>,
    relation: MemoGroupId,
    hole: HoleId,
}

/// The rows below a state group, split at its hole joins: the row-wise
/// layers (`TimeRange`, `TimeShift`, a `Filter` reading no hole) above the
/// static rows, outermost first, and the hole joins, innermost first.
struct LiftedRows {
    row_wise_layers: Vec<Operator<MemoGroupId>>,
    joins: Vec<HoleJoin>,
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
    joins: Vec<HoleJoin>,
    merge_by: Option<Vec<ColumnId>>,
}

/// Adds, to every summary state group whose rows reach static rows through
/// row-wise layers and equi semi- or anti-joins with hole relations only,
/// the key-selection candidate over the fine state the capability check
/// (`absorbed_holes`) accepts: one build per listed θ of the fine state,
/// origin `Lift`. The fine state is keyed by the state's keys, then the
/// hole columns that are not among them; it merges only when there are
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
                }) if !by.is_without() && !reads_no_hole(memo, *child) => (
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
        let mut partitions: Vec<ColumnId> = group_keys.clone();
        for join in &lifted.joins {
            for &(left, _) in &join.pairs {
                if !partitions.contains(&left) {
                    partitions.push(left);
                }
            }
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
        let holes: Vec<HoleRead> = lifted
            .joins
            .iter()
            .map(|join| HoleRead {
                hole: join.hole.clone(),
                shape: HoleShape::KeyValue,
                columns: join
                    .pairs
                    .iter()
                    .map(|&(left, _)| names[left].clone())
                    .collect(),
            })
            .collect();
        let absorbed = absorbed_holes(&state_at_cut, &name_of(&group_keys), &holes, None);
        if !holes.iter().all(|hole| absorbed.contains(&hole.hole)) {
            continue;
        }
        // Partition `p` of the fine state is its column `p`.
        let joins: Vec<HoleJoin> = lifted
            .joins
            .iter()
            .map(|join| HoleJoin {
                pairs: join
                    .pairs
                    .iter()
                    .map(|&(left, right)| {
                        (
                            partitions.iter().position(|&p| p == left).unwrap_or(left),
                            right,
                        )
                    })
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
    joins: &[HoleJoin],
    merge_by: Option<Vec<ColumnId>>,
) -> Result<(), Pass2RuleError> {
    let width = memo.groups()[states.0 as usize]
        .group_properties
        .schema
        .fields
        .len();
    let join_over = |join: &HoleJoin, left: MemoGroupId| {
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
            let Operator::NonASAP(NonASAPOp::TimeRange { child, .. }) =
                &memo.groups()[panes.0 as usize].expression
            else {
                continue;
            };
            if matches!(
                memo.groups()[child.0 as usize].expression,
                Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
            ) && !over_panes.contains(&(index, *panes))
            {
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
        let joins: Vec<HoleJoin> = selection
            .joins
            .iter()
            .map(|join| HoleJoin {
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

/// The semi- or anti-join `operator` with a hole relation on column
/// equalities ([`HoleJoin`]), and its left input; `None` for any other
/// operator.
fn hole_join(memo: &Memo, operator: &Operator<MemoGroupId>) -> Option<(HoleJoin, MemoGroupId)> {
    let Operator::NonASAP(NonASAPOp::Join {
        kind: kind @ (JoinKind::Semi | JoinKind::Anti),
        pred,
        left,
        right,
    }) = operator
    else {
        return None;
    };
    let Operator::NonASAP(NonASAPOp::HoleRelation { id, .. }) =
        &memo.groups()[right.0 as usize].expression
    else {
        return None;
    };
    let left_width = memo.groups()[left.0 as usize]
        .group_properties
        .schema
        .fields
        .len();
    Some((
        HoleJoin {
            kind: kind.clone(),
            pairs: equi_pairs(&pred.0, left_width)?,
            relation: *right,
            hole: id.clone(),
        },
        *left,
    ))
}

/// The rows below a state ([`LiftedRows`]); `None` when anything but a
/// row-wise layer or an equi semi- or anti-join with a hole relation reads
/// a hole on the way down, or when no hole join is met.
fn lifted_rows(memo: &Memo, rows: MemoGroupId) -> Option<LiftedRows> {
    let mut row_wise_layers = Vec::new();
    let mut joins = Vec::new();
    let mut current = rows;
    while !reads_no_hole(memo, current) {
        let expression = &memo.groups()[current.0 as usize].expression;
        match expression {
            // A layer that reads a hole itself (a window-range hole) would
            // keep it in the static rows: no cut.
            _ if !expression.own_holes().is_empty() => return None,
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
                let (join, left) = hole_join(memo, expression)?;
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

/// The pairs (left column, right column) of a conjunction of column
/// equalities between a left input of `left_width` columns and the right
/// one, right columns counted from the right input's first; `None` for any
/// other predicate (a threshold `bytes > Y.thresh`).
fn equi_pairs<C>(pred: &ScalarExpr<C>, left_width: usize) -> Option<Vec<ColumnPair>> {
    let conjuncts: Vec<&ScalarExpr<C>> = match pred {
        ScalarExpr::BoolAnd(conjuncts) => conjuncts.iter().collect(),
        conjunct => vec![conjunct],
    };
    conjuncts
        .into_iter()
        .map(|conjunct| match conjunct {
            ScalarExpr::Compare {
                left,
                op: CompareOpKind::Eq,
                right,
                ..
            } => match (left.as_ref(), right.as_ref()) {
                (ScalarExpr::Column(a), ScalarExpr::Column(b))
                    if *a < left_width && *b >= left_width =>
                {
                    Some((*a, *b - left_width))
                }
                (ScalarExpr::Column(a), ScalarExpr::Column(b))
                    if *b < left_width && *a >= left_width =>
                {
                    Some((*b, *a - left_width))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// `left = right` for each pair, as one conjunction.
fn equi_predicate(pairs: impl Iterator<Item = ColumnPair>) -> Predicate<MemoGroupId> {
    let mut conjuncts: Vec<ScalarExpr<MemoGroupId>> = pairs
        .map(|(left, right)| ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(left)),
            op: CompareOpKind::Eq,
            right: Box::new(ScalarExpr::Column(right)),
            semantics: asap_types::ir::ExprSemantics::Sql,
        })
        .collect();
    Predicate(match conjuncts.len() {
        1 => conjuncts.remove(0),
        _ => ScalarExpr::BoolAnd(conjuncts),
    })
}

fn reads_no_hole(memo: &Memo, group: MemoGroupId) -> bool {
    memo.groups()[group.0 as usize]
        .group_properties
        .reads_holes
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
