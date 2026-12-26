//! A `Filter` on the keys of a summary state group, below the merge of its
//! windows: `Filter(p, SummaryMerge(W))` computed as `SummaryMerge{group_by:
//! keys}(Filter(p, W))`, where `W` selects a chain's tumbling windows (a
//! `TimeRange` or `TimeRangeCover` over its levels) and `keys` are the
//! state group's key columns in `W`'s rows (the merge by them drops the
//! windows' `window_end`). Merging states per key and selecting keys
//! commute, so the merge then reads only the selected keys' states.
//! Example: the compensation `host = p0 OR … OR p9` over a (host, user)
//! count kept over 10 min: the merge reads 10/10,000 of the windows'
//! 1,003,333 states, not all of them.

use crate::rules::candidates::{add_candidates_per_input_parameters, add_group_computing_itself};
use crate::Pass2RuleError;
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::{ASAPOp, NonASAPOp, Operator, Predicate};
use asap_types::stages::{Memo, MemoGroupId, OriginOfCandidateForMemoGroup};

/// Adds to each group `Filter(p, S)` whose predicate reads only key
/// columns of `S`, and each candidate `SummaryMerge(W)` of `S` (no
/// regrouping), the candidate `SummaryMerge{group_by: keys}(Filter(p', W))`,
/// `p'` and `keys` reading `S`'s key columns by name in `W`'s rows. Runs after the chain groups
/// (`chains::add_chain_groups`), which add the merges of windows.
pub(crate) fn add_filters_below_window_merges(memo: &mut Memo) -> Result<(), Pass2RuleError> {
    let mut additions: Vec<(MemoGroupId, Operator<MemoGroupId>, Vec<usize>)> = Vec::new();
    for (index, group) in memo.groups().iter().enumerate() {
        let Operator::NonASAP(NonASAPOp::Filter {
            pred,
            child: states,
        }) = &group.expression
        else {
            continue;
        };
        let states_group = &memo.groups()[states.0 as usize];
        let state_fields = &states_group.group_properties.schema.fields;
        let columns = pred.0.columns_referenced();
        // Only keys: a plain column, never the state.
        if columns.is_empty()
            || columns.iter().any(|&column| {
                state_fields
                    .get(column)
                    .is_none_or(|field| !matches!(field.dtype, FieldDataType::Plain(_)))
            })
        {
            continue;
        }
        for candidate in &states_group.candidates {
            let Operator::ASAP(ASAPOp::SummaryMerge {
                children,
                group_by: None,
            }) = &candidate.expression.operator
            else {
                continue;
            };
            let [windows] = children.as_slice() else {
                continue;
            };
            if !matches!(
                memo.groups()[windows.0 as usize].expression,
                Operator::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeRangeCover { .. })
            ) {
                continue;
            }
            let window_fields = &memo.groups()[windows.0 as usize]
                .group_properties
                .schema
                .fields;
            let at_windows = |name: &str| window_fields.iter().position(|f| f.name == name);
            let mut missing = false;
            let pred_over_windows = pred.0.map_columns(&mut |column| {
                at_windows(&state_fields[column].name).unwrap_or_else(|| {
                    missing = true;
                    column
                })
            });
            // `S`'s keys, its plain columns, in its order.
            let keys: Option<Vec<usize>> = state_fields
                .iter()
                .filter(|field| matches!(field.dtype, FieldDataType::Plain(_)))
                .map(|field| at_windows(&field.name))
                .collect();
            let Some(keys) = keys.filter(|_| !missing) else {
                continue;
            };
            let filter = Operator::NonASAP(NonASAPOp::Filter {
                pred: Predicate(pred_over_windows),
                child: *windows,
            });
            if !additions
                .iter()
                .any(|(group, known, _)| group.0 as usize == index && *known == filter)
            {
                additions.push((MemoGroupId(index as u32), filter, keys));
            }
        }
    }
    for (group, filter, keys) in additions {
        let filtered = add_group_computing_itself(
            memo,
            filter,
            OriginOfCandidateForMemoGroup::TumblingWindows,
        )?;
        add_candidates_per_input_parameters(
            memo,
            group,
            Operator::ASAP(ASAPOp::SummaryMerge {
                children: vec![filtered],
                group_by: Some(keys),
            }),
            OriginOfCandidateForMemoGroup::TumblingWindows,
        )?;
    }
    Ok(())
}
