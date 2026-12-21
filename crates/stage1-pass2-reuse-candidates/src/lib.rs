//! `asap-stage1-pass2-reuse-candidates` — Stage 1, Pass 2: the reuse
//! rules over memo groups, the readouts' required accuracy, dead-candidate
//! elimination and the logical edges. Its entry,
//! [`generate_logical_asap_memo_candidates`], extends Pass 1's memo into
//! the [`LogicalASAPMemoCandidates`](asap_types::stages::LogicalASAPMemoCandidates)
//! Stage 2 expands, e.g. `sum by (job)` and `sum by (job, instance)` of one
//! count reading one state.
//!
//! It depends on `asap-types`, where its input and output are, and on
//! `asap-accuracy` for the readout levels and $\alpha^{\log}$. It depends on
//! no other stage crate, and the planner facade calls it after Pass 1.

/// Steps 4 and 5: dead-candidate elimination and its root causes.
mod dead_candidates;
/// Steps 4 to 6: the possible edges and their $\alpha^{\log}$.
mod edges;
/// Steps 4 to 6: the evaluation grid of each group, which a chain's width
/// must divide.
mod evaluation_grids;
/// Step 3: readout requirements.
mod readout_requirements;
/// Steps 1, 2 and 5: the rules that add groups and candidates.
mod rules;
#[cfg(test)]
mod test_fixtures;
#[cfg(test)]
mod tests;
/// Step 5: search-space pruning rule 1, threshold θ only.
mod threshold_theta;

use std::collections::BTreeSet;

use asap_accuracy::{AccuracyEvidence, ErrorMetricsOfMemo};
use asap_types::deployment_capabilities::DeploymentExclusion;
use asap_types::stages::{
    CandidateError, CandidateForMemoGroupId, FreeVariableServing, LogicalASAPMemoCandidates,
    LogicalEdge, Memo, MemoGroupError, PrunedLogicalCandidate, SearchSpacePruning,
};
use asap_types::workload::QueryWorkloadEntry;
use dead_candidates::eliminate_dead_candidates;
use edges::candidate_edges;
use evaluation_grids::{evaluation_grids, evaluation_period_ms_per_query};
use readout_requirements::set_readout_requirements;
use rules::{chains, lift, rollup, semi_join_below_time_range, topk};
use threshold_theta::cut_edges_of_dominated_thetas;

/// Why Pass 2 failed on a memo: a rule built an expression the node rules
/// reject (a bug in the rule), or the memo's reads form a cycle.
#[derive(Debug, thiserror::Error)]
pub enum Pass2RuleError {
    /// A group, or one of its candidates, reads itself through other groups.
    #[error("memo dependencies contain a cycle")]
    CyclicDependencies,
    /// A rule built a group expression the node rules reject.
    #[error("a rule built a group that breaks the node rules: {0}")]
    Group(#[from] MemoGroupError),
    /// A rule built a candidate expression the node rules reject, or gave
    /// it θ its group's output cannot have.
    #[error("a rule built a candidate that breaks the node rules: {0}")]
    Candidate(CandidateError),
}

/// Stage 1, Pass 2 (concepts doc, section 3, "Stage 1, Pass 2"), in order:
/// 1. rollup from the finest common group;
/// 2. top-k reuse, each free variable semi-join over a scan's time range also
///    below it (`semi_join_below_time_range`), then key selection over the
///    states of groups with free variables and per-binding readouts (`lift`: rules
///    R1, R3 and R4 of the free variables design);
/// 3. reach, caps and readout requirements;
/// 4. dead-candidate elimination over the logical edges;
/// 5. chain groups for the surviving state groups (and each key selection
///    again over their panes), then the edges and
///    dead-candidate elimination again over the memo with them (a merge
///    whose θ serves no consumer);
/// 6. the logical edges between the surviving candidates, with
///    $\alpha^{\log}$ from `evidence` or the theoretical guarantee, every
///    failing edge with its reason (eliminated candidates' included), and the
///    groups each query may read only exactly
///    (`ErrorMetricsOfMemo::exact_only_groups_of_query`).
///
/// Under `search_space_pruning.threshold_theta`, step 5 first cuts each
/// edge out of a θ another θ of its set does as well (`threshold_theta`'s
/// module doc), so the final dead-candidate elimination removes them.
///
/// Step 3 also records the readout values each query's δ is split over,
/// whose bound Stage 3 checks
/// (`LogicalASAPMemoCandidates::readout_values_of_query`).
///
/// `entries[i]` is query `i`'s workload entry (its evaluation grid);
/// `exclusions` are the deployment's (`DeploymentCapabilities::exclusions`),
/// which rule 1 reads for θ ranges. Under `free_variable_serving`
/// `QueryTimeOnly`, step 2 adds no `lift` candidate.
pub fn generate_logical_asap_memo_candidates(
    pass1: Memo,
    entries: &[QueryWorkloadEntry],
    evidence: &dyn AccuracyEvidence,
    exclusions: &[DeploymentExclusion],
    search_space_pruning: SearchSpacePruning,
    free_variable_serving: FreeVariableServing,
) -> Result<LogicalASAPMemoCandidates, Pass2RuleError> {
    let mut memo = pass1;
    rollup::add_rollup_candidates(&mut memo)?;
    topk::add_topk_candidates(&mut memo)?;
    semi_join_below_time_range::add_semi_joins_below_time_ranges(&mut memo)?;
    let serves_free_variables_from_static_states =
        free_variable_serving == FreeVariableServing::StaticStates;
    let key_selections = if serves_free_variables_from_static_states {
        let key_selections = lift::add_key_selection_candidates(&mut memo)?;
        lift::add_per_binding_readout_candidates(&mut memo)?;
        key_selections
    } else {
        Default::default()
    };
    let topological_order = |memo: &Memo| {
        memo.topological_order()
            .ok_or(Pass2RuleError::CyclicDependencies)
    };
    // Readout copies add candidates, not groups: one order serves steps 3
    // and 4.
    let order = topological_order(&memo)?;
    let readout_requirements = set_readout_requirements(&mut memo, &order, evidence)?;
    let candidates_of = |pruned: &[PrunedLogicalCandidate]| -> BTreeSet<CandidateForMemoGroupId> {
        pruned.iter().map(|pruned| pruned.candidate).collect()
    };
    let evaluation_period_ms = evaluation_period_ms_per_query(&memo, entries);
    let evaluation_grids_before_chains = evaluation_grids(&evaluation_period_ms);
    let edges_before_chains = candidate_edges(
        &memo,
        &ErrorMetricsOfMemo::of(&memo, &order),
        &evaluation_grids_before_chains,
        &readout_requirements.readouts_without_per_value_failure_probability,
        evidence,
    );
    let before_chains = eliminate_dead_candidates(&memo, &edges_before_chains);
    chains::add_chain_groups(
        &mut memo,
        &evaluation_period_ms,
        &evaluation_grids_before_chains,
        &candidates_of(&before_chains),
        &edges_before_chains,
    )?;
    if serves_free_variables_from_static_states {
        lift::add_key_selections_over_panes(&mut memo, &key_selections)?;
    }
    rules::filter_below_window_merge::add_filters_below_window_merges(&mut memo)?;
    let order = topological_order(&memo)?;
    let evaluation_grid_of_group =
        evaluation_grids(&evaluation_period_ms_per_query(&memo, entries));
    let error_metrics = ErrorMetricsOfMemo::of(&memo, &order);
    let mut candidate_edges = candidate_edges(
        &memo,
        &error_metrics,
        &evaluation_grid_of_group,
        &readout_requirements.readouts_without_per_value_failure_probability,
        evidence,
    );
    if search_space_pruning.threshold_theta {
        cut_edges_of_dominated_thetas(&memo, &mut candidate_edges, exclusions);
    }
    let pruned = eliminate_dead_candidates(&memo, &candidate_edges);
    let dead = candidates_of(&pruned);
    let logical_edge = |edge: &edges::CandidateEdge| LogicalEdge {
        producer_candidate_id: edge.producer,
        consumer_candidate_id: edge.consumer,
        input_index_of_consumer: edge.input,
        satisfies_logical_requirement: edge.satisfies.is_ok(),
    };
    // Before the dead endpoints are dropped: why each failing edge fails.
    let failing_logical_edges = candidate_edges
        .iter()
        .filter_map(|edge| {
            let reason = edge.satisfies.as_ref().err()?;
            Some((logical_edge(edge), reason.clone()))
        })
        .collect();
    let edges = candidate_edges
        .iter()
        .filter(|edge| !dead.contains(&edge.producer) && !dead.contains(&edge.consumer))
        .map(logical_edge)
        .collect();
    let exact_only_groups_of_query = error_metrics.exact_only_groups_of_query(
        &memo,
        &order,
        &dead,
        &readout_requirements.exact_only_readout_groups_of_query,
    );
    Ok(LogicalASAPMemoCandidates {
        memo,
        edges,
        failing_logical_edges,
        pruned,
        evaluation_grid_of_group,
        exact_only_groups_of_query,
        readout_values_of_query: readout_requirements.readout_values_of_query,
    })
}
