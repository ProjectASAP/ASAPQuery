//! Per-group facts the decision tree's levels 3 and 4 read: whether a
//! group's candidates are offered `IngestionTime`, and whether they are
//! offered `AcrossEvaluations`. Each is computed once per group, over the
//! candidates Pass 2 kept (an eliminated candidate reads nothing). Also,
//! per candidate, whether it is offered `OneEvaluation` under search-space
//! pruning rule 5, which counts every satisfied logical edge (an
//! over-count, which only keeps more twins).

use std::collections::{HashMap, HashSet};

use asap_types::ir::operator::arguments::{AtModifier, TimeShift};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};
use asap_types::stages::{
    BindingTime, CandidateForMemoGroup, CandidateForMemoGroupId, LogicalASAPMemoCandidates, Memo,
    MemoGroup, MemoGroupId,
};

/// The candidates of group `group` that Pass 2 kept.
fn kept_candidates<'a>(
    logical: &'a LogicalASAPMemoCandidates,
    eliminated: &'a HashSet<CandidateForMemoGroupId>,
    group: usize,
) -> impl Iterator<Item = &'a CandidateForMemoGroup> + 'a {
    logical.memo.groups()[group]
        .candidates
        .iter()
        .enumerate()
        .filter(move |(index_in_group, _)| {
            !eliminated.contains(&CandidateForMemoGroupId {
                group: MemoGroupId(group as u32),
                index_in_group: *index_in_group,
            })
        })
        .map(|(_, candidate)| candidate)
}

/// Per group, by `MemoGroupId`: whether level 3 offers its candidates
/// `IngestionTime`. Never when the group reads a free variable (its binding time is
/// `Round` or `Ask`: its value is known only when the round or the asker
/// binds the free variable). Otherwise it does when the group is time-independent
/// (it does not depend on the evaluation time, as a chain does not), or
/// when it is an input, directly or through other offered groups, of a
/// candidate of an offered group: an ingestion-time candidate reads only
/// ingestion-time producers.
pub(super) fn ingestion_time_offered_per_group(
    logical: &LogicalASAPMemoCandidates,
    eliminated: &HashSet<CandidateForMemoGroupId>,
) -> Vec<bool> {
    let groups = logical.memo.groups();
    let mut offered: Vec<bool> = groups
        .iter()
        .map(|group| {
            !group.group_properties.depends_on_evaluation_time && !reads_a_free_variable(group)
        })
        .collect();
    let mut pending: Vec<usize> = (0..groups.len()).filter(|&group| offered[group]).collect();
    while let Some(group) = pending.pop() {
        for candidate in kept_candidates(logical, eliminated, group) {
            for input in candidate.expression.operator.children() {
                let input = input.0 as usize;
                if !offered[input] && !reads_a_free_variable(&groups[input]) {
                    offered[input] = true;
                    pending.push(input);
                }
            }
        }
    }
    offered
}

/// Whether `group` reads a free variable: its binding time is later than
/// `Ingestion` (rule R0 of the free variables design).
fn reads_a_free_variable(group: &MemoGroup) -> bool {
    group.group_properties.binding_time > BindingTime::Ingestion
}

/// Per group, by `MemoGroupId`: whether level 4 offers its candidates
/// `AcrossEvaluations`. Never for a group that reads a free variable: its rows
/// change with each binding. Otherwise it does for a chain, for a group evaluated on a
/// known grid (`evaluation_grid_of_group`) and for a time-independent
/// group (its stored result is read wherever it is final,
/// `PhysicalASAPMemoCandidates::delivers_on`), unless
/// the group is read under an absolute `@ T`
/// ([`read_at_absolute_time_per_group`]). Never for a group with no
/// aggregate coverage other than a `Scan` (whose rows are its source's raw
/// data): installation identifies a view by its coverage and refuses one
/// without (`InstallableDagError::ViewWithoutCoverage`). E.g. not the
/// renaming `Project` over a distinct count over a fixed range: the count's
/// state is kept instead.
pub(super) fn across_evaluations_offered_per_group(
    logical: &LogicalASAPMemoCandidates,
    eliminated: &HashSet<CandidateForMemoGroupId>,
) -> Vec<bool> {
    let read_at_absolute_time = read_at_absolute_time_per_group(logical, eliminated);
    logical
        .memo
        .groups()
        .iter()
        .zip(&logical.evaluation_grid_of_group)
        .zip(read_at_absolute_time)
        .map(|((group, evaluation_grid), read_at_absolute_time)| {
            let chain = matches!(
                group.expression,
                Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
            );
            (chain
                || evaluation_grid.is_some()
                || !group.group_properties.depends_on_evaluation_time)
                && !read_at_absolute_time
                && !reads_a_free_variable(group)
                && (group.group_properties.aggregate_coverage.is_some()
                    || matches!(group.expression, Operator::NonASAP(NonASAPOp::Scan { .. })))
        })
        .collect()
}

/// Per group, by `MemoGroupId`: whether its rows depend on raw data read
/// outside a window: a `Scan`, or a group with no `TimeRange`,
/// `TimeRangeCover` or chain ([`Operator::covered_window_ms`]) between it
/// and a `Scan`, by its expression, each group after its inputs.
pub(super) fn reads_raw_data_outside_window_per_group(memo: &Memo) -> Vec<bool> {
    let groups = memo.groups();
    let order = memo
        .topological_order()
        .expect("Pass 2 refuses a memo whose groups read each other in a cycle");
    let mut reads = vec![false; groups.len()];
    for group in order {
        let expression = &groups[group.0 as usize].expression;
        reads[group.0 as usize] = matches!(expression, Operator::NonASAP(NonASAPOp::Scan { .. }))
            || (expression.covered_window_ms().is_none() && inputs_read(expression, &reads));
    }
    reads
}

/// Whether a runtime can keep `operator`, a candidate over input groups
/// that read raw data outside a window by `reads`
/// ([`reads_raw_data_outside_window_per_group`]), across evaluations, a
/// subset of the views installation accepts: a `Scan`, as its source's raw data; a
/// `TimeRange` or `TimeRangeCover` only over no raw data (a window of raw
/// rows is kept as the `Scan`'s raw data); any other operator only when it
/// covers a window or reads no raw data outside one. E.g. not the
/// `TimeShift` of `m offset 30s`, whose rows the kept `Scan` serves with a
/// free query-time shift, nor `COUNT(*)` over every row of a table.
pub(super) fn can_keep_across_evaluations(
    operator: &Operator<MemoGroupId>,
    reads: &[bool],
) -> bool {
    let inputs_read = inputs_read(operator, reads);
    match operator {
        Operator::NonASAP(NonASAPOp::Scan { .. }) => true,
        Operator::NonASAP(NonASAPOp::TimeRange { .. } | NonASAPOp::TimeRangeCover { .. }) => {
            !inputs_read
        }
        _ => operator.covered_window_ms().is_some() || !inputs_read,
    }
}

/// Whether some input group of `operator` reads raw data outside a window,
/// by `reads`.
fn inputs_read(operator: &Operator<MemoGroupId>, reads: &[bool]) -> bool {
    operator
        .children()
        .into_iter()
        .any(|input| reads[input.0 as usize])
}

/// Per group, by `MemoGroupId`: whether it is read under an absolute
/// `@ T`, that is below a `TimeShift` anchored at a timestamp, through any
/// operators except another `@` (which sets its own evaluation time). With
/// no known end of the horizon, how far back such a reader reaches (the
/// horizon end − T + range) is unbounded, so the group is not materialized
/// across evaluations (concepts doc, section 2): in
/// `max_over_time(rate(c[1m])[5m:1m] @ 90)` neither the subquery nor the
/// `rate`, its range or the scan is. A group also read on a relative path
/// counts as read under the anchor.
fn read_at_absolute_time_per_group(
    logical: &LogicalASAPMemoCandidates,
    eliminated: &HashSet<CandidateForMemoGroupId>,
) -> Vec<bool> {
    let anchor = |operator: &Operator<MemoGroupId>| match operator {
        Operator::NonASAP(NonASAPOp::TimeShift {
            shift: TimeShift { at: Some(at), .. },
            ..
        }) => Some(matches!(at, AtModifier::Timestamp(_))),
        _ => None,
    };
    let group_count = logical.memo.groups().len();
    let mut read = vec![false; group_count];
    let mut pending = Vec::new();
    fn mark(input: &MemoGroupId, read: &mut [bool], pending: &mut Vec<usize>) {
        let input = input.0 as usize;
        if !read[input] {
            read[input] = true;
            pending.push(input);
        }
    }
    for group in 0..group_count {
        for candidate in kept_candidates(logical, eliminated, group) {
            if anchor(&candidate.expression.operator) == Some(true) {
                for input in candidate.expression.operator.children() {
                    mark(input, &mut read, &mut pending);
                }
            }
        }
    }
    while let Some(group) = pending.pop() {
        for candidate in kept_candidates(logical, eliminated, group) {
            if anchor(&candidate.expression.operator).is_none() {
                for input in candidate.expression.operator.children() {
                    mark(input, &mut read, &mut pending);
                }
            }
        }
    }
    read
}

/// Rule 5 (`SearchSpacePruning::one_evaluation_by_readers`): the logical
/// candidates more than one reader may read in one evaluation context,
/// the only ones offered `OneEvaluation`. Readers, an upper bound: each
/// satisfied logical edge into a consumer input (two candidates of one
/// consumer group count twice, as readout copies may both be selected; an
/// edge into a consumer anchored with `@ end()` or `@ start()` counts
/// twice, as Stage 3 runs that consumer's inputs in one request context
/// for every query grid it serves), plus each query whose output the
/// candidate's group is. Edges are counted per logical consumer: an
/// optimal plan never selects two lifetimes of one consumer in one
/// context, as its `OneEvaluation` form serves both readers at no more
/// cost.
///
/// Example: in `sum(rate(m[5m])) / count(rate(m[5m]))` the one `rate`
/// candidate has two readers, the `sum` and the `count`.
pub(super) fn one_evaluation_offered_per_candidate(
    logical: &LogicalASAPMemoCandidates,
) -> HashSet<CandidateForMemoGroupId> {
    let memo = &logical.memo;
    let mut readers: HashMap<CandidateForMemoGroupId, usize> = HashMap::new();
    for edge in &logical.edges {
        if edge.satisfies_logical_requirement {
            let anchored = memo
                .candidate(edge.consumer_candidate_id)
                .expression
                .operator
                .request_anchor()
                .is_some();
            *readers.entry(edge.producer_candidate_id).or_default() += if anchored { 2 } else { 1 };
        }
    }
    let mut queries_per_group: HashMap<MemoGroupId, usize> = HashMap::new();
    for (_, group) in memo.output_groups() {
        *queries_per_group.entry(group).or_default() += 1;
    }
    for (group, queries) in queries_per_group {
        for index_in_group in 0..memo.groups()[group.0 as usize].candidates.len() {
            *readers
                .entry(CandidateForMemoGroupId {
                    group,
                    index_in_group,
                })
                .or_default() += queries;
        }
    }
    readers
        .into_iter()
        .filter(|&(_, count)| count > 1)
        .map(|(candidate, _)| candidate)
        .collect()
}
