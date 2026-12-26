//! A semi-join with a free variable relation over a `TimeRange` of a `Scan`, computed
//! below the time range: `Semi(TimeRange(Scan), F)` as
//! `TimeRange(Semi(Scan, F))`. A semi-join keeps some of its left input's
//! rows as they are, each with its time, so selecting rows and selecting a
//! window commute. The scan's consumer is then the semi-join, which a data
//! plane pushes into the scan as it does `key IN (the bound values)`: the
//! cost model charges the scan for the rows the free variable selects. Example:
//! `count by user` of `auth` over 10 min where `host IN $Y`, `$Y` 5 of 20
//! hosts: the scan reads 1,500,000 of 6,000,000 rows.

use crate::rules::candidates::{add_candidates_per_input_parameters, add_group_computing_itself};
use crate::Pass2RuleError;
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::operator::{free_variable_join_commutes_with_window, FreeVariableJoin};
use asap_types::ir::{NonASAPOp, Operator};
use asap_types::stages::{Memo, MemoGroupId, OriginOfCandidateForMemoGroup};

/// Adds to each group `Join { Semi, pred }(TimeRange(S), F)`, `S` a `Scan`
/// group and `F` a free variable relation's, the candidate `TimeRange(Join { Semi,
/// pred }(S, F))`; the join's predicate reads the same columns, as the
/// time range keeps its input's. Only where the two commute
/// ([`free_variable_join_commutes_with_window`], which the lowering reads too when
/// it puts free variable joins above windows): below an instant window, the join
/// may read only labels.
pub(crate) fn add_semi_joins_below_time_ranges(memo: &mut Memo) -> Result<(), Pass2RuleError> {
    if memo.free_variables().next().is_none() {
        return Ok(());
    }
    let expression = |group: MemoGroupId| &memo.groups()[group.0 as usize].expression;
    // (the join's group, the join over the scan, the time range over it)
    let mut additions: Vec<(MemoGroupId, Operator<MemoGroupId>, Operator<MemoGroupId>)> =
        Vec::new();
    for index in 0..memo.groups().len() {
        let Some(FreeVariableJoin {
            kind: JoinKind::Semi,
            pred,
            left,
            right,
        }) = memo.free_variable_join(MemoGroupId(index as u32))
        else {
            continue;
        };
        let time_range = expression(*left);
        let Operator::NonASAP(NonASAPOp::TimeRange {
            child: scan, kind, ..
        }) = time_range
        else {
            continue;
        };
        if !matches!(expression(*scan), Operator::NonASAP(NonASAPOp::Scan { .. })) {
            continue;
        }
        let left_schema = &memo.groups()[left.0 as usize].group_properties.schema;
        if !free_variable_join_commutes_with_window(&pred.0, left_schema, *kind) {
            continue;
        }
        let join = Operator::NonASAP(NonASAPOp::Join {
            kind: JoinKind::Semi,
            pred: pred.clone(),
            left: *scan,
            right: *right,
        });
        additions.push((MemoGroupId(index as u32), join, time_range.clone()));
    }
    for (group, join, time_range) in additions {
        let selected = add_group_computing_itself(
            memo,
            join,
            OriginOfCandidateForMemoGroup::SemiJoinBelowTimeRange,
        )?;
        add_candidates_per_input_parameters(
            memo,
            group,
            time_range.map_children(|_| selected),
            OriginOfCandidateForMemoGroup::SemiJoinBelowTimeRange,
        )?;
    }
    Ok(())
}
