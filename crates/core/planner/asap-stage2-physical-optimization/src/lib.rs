//! Stage 2, physical ASAP-aware optimization (concepts doc, section 3,
//! "Stage 2: physical alternatives").
//!
//! The planner facade calls [`generate_physical_asap_memo_candidates`] on
//! Pass 2's output (`asap_types::stages::LogicalASAPMemoCandidates`): each
//! logical candidate expanded into one physical candidate per offered
//! $(\tau, \ell)$ (decision-tree levels 3 and 4, [`candidate`], over the
//! per-group facts of [`group`]), each logical edge into the physical edges
//! between the two candidates' alternatives with $\alpha^{\log}$ and
//! $\alpha^{\mathrm{phys}}$ ([`edge`]), and the pruned alternatives
//! ([`pruning`]; `asap_types::stages::PhysicalASAPMemoCandidates`). Stage 3
//! selects from that output and builds the plan. The crate depends on no
//! other stage crate.

mod candidate;
mod edge;
mod group;
mod pruning;
#[cfg(test)]
mod test_fixtures;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::ops::Range;

use asap_types::deployment_capabilities::DeploymentExclusion;
use asap_types::plan::PhysicalCandidateId;
use asap_types::stages::{
    CandidateForMemoGroupId, LogicalASAPMemoCandidates, MemoGroupId, PhysicalASAPMemoCandidates,
    PhysicalCandidate, PhysicalEdge, PrunedCandidate, SearchSpacePruning,
};
use asap_types::workload::DataWorkload;

pub use candidate::assumed_in_order_arrival;
use candidate::{offered_physical_properties, OfferedPhysicalProperties};

/// Stage 2: expand every logical candidate of `logical` that survived Pass 2
/// into its physical alternatives (decision-tree levels 3–4: timing and
/// lifetime) the data and the deployment's `exclusions` allow, and every
/// logical edge into its physical edges with $\alpha^{\log}$ and
/// $\alpha^{\mathrm{phys}}$. Every alternative rejected is recorded in the
/// output's `pruned_candidates` with its `PruneReason`: first those a
/// decision-tree prune rule removes ([`candidate`]; among them those one of
/// the deployment's `exclusions` matches, `DeploymentCapabilities::exclusions`
/// as the facade expanded them, e.g. every query-time scan when raw data is
/// not retained), then those that cannot be built or that no query output
/// can read ([`pruning`]). Not offered and not recorded: a value outside a
/// dimension's declared value set (`AcrossEvaluations` on a candidate of a
/// time-dependent group with no known grid, of a group with no aggregate
/// coverage other than a `Scan`, or on a candidate a runtime
/// cannot keep, as the `TimeShift` of `m offset 30s` or `COUNT(*)` over
/// every row of a table), and, under
/// `search_space_pruning`'s `one_evaluation_by_readers` (rule 5),
/// `OneEvaluation` on a candidate at most one reader reads in an
/// evaluation. Costs nothing, and cannot fail on Pass 2's output, whose
/// memo has no cycle; alignment with each
/// execution context is Stage 3's check
/// (`PhysicalASAPMemoCandidates::delivers_on`).
pub fn generate_physical_asap_memo_candidates(
    logical: &LogicalASAPMemoCandidates,
    data: &DataWorkload,
    exclusions: &[DeploymentExclusion],
    search_space_pruning: SearchSpacePruning,
) -> PhysicalASAPMemoCandidates {
    let memo = &logical.memo;
    let eliminated: HashSet<CandidateForMemoGroupId> = logical
        .pruned
        .iter()
        .map(|pruned| pruned.candidate)
        .collect();
    // Rule 5: the candidates two readers may read in one evaluation.
    let one_evaluation_offered = search_space_pruning
        .one_evaluation_by_readers
        .then(|| group::one_evaluation_offered_per_candidate(logical));
    let ingestion_time_offered = group::ingestion_time_offered_per_group(logical, &eliminated);
    let across_evaluations_offered =
        group::across_evaluations_offered_per_group(logical, &eliminated);
    let reads_raw_data_outside_window = group::reads_raw_data_outside_window_per_group(memo);
    let mut pruned_candidates = Vec::new();
    // Levels 3 and 4: the offered alternatives, before pruning, and the
    // alternatives of each logical candidate (a range of `alternatives`).
    let mut alternatives = Vec::new();
    let mut alternatives_of_logical_candidate: HashMap<CandidateForMemoGroupId, Range<usize>> =
        HashMap::new();
    for (group_index, group) in memo.groups().iter().enumerate() {
        for (index_in_group, candidate) in group.candidates.iter().enumerate() {
            let logical_candidate_id = CandidateForMemoGroupId {
                group: MemoGroupId(group_index as u32),
                index_in_group,
            };
            if eliminated.contains(&logical_candidate_id) {
                continue;
            }
            let first = alternatives.len();
            let operator = &candidate.expression.operator;
            for OfferedPhysicalProperties {
                physical_properties,
                prune_reason,
            } in offered_physical_properties(
                memo,
                logical_candidate_id,
                ingestion_time_offered[group_index],
                across_evaluations_offered[group_index]
                    && group::can_keep_across_evaluations(operator, &reads_raw_data_outside_window),
                one_evaluation_offered
                    .as_ref()
                    .is_none_or(|offered| offered.contains(&logical_candidate_id)),
                data,
                exclusions,
            ) {
                let alternative = PhysicalCandidate {
                    logical_candidate_id,
                    physical_properties,
                };
                match prune_reason {
                    Some(reason) => pruned_candidates.push(PrunedCandidate {
                        candidate: alternative,
                        reason,
                    }),
                    None => alternatives.push(alternative),
                }
            }
            alternatives_of_logical_candidate
                .insert(logical_candidate_id, first..alternatives.len());
        }
    }
    let (edges, admissible_producer_alternatives_per_input) =
        edge::expand_edges(logical, &alternatives, &alternatives_of_logical_candidate);
    // Candidates that cannot be built or that no query output reads.
    let prune_reasons = pruning::prune_reasons(
        &alternatives,
        &admissible_producer_alternatives_per_input,
        memo,
    );
    let mut physical_candidate_id_of_alternative = vec![None; alternatives.len()];
    let mut physical_candidates = Vec::new();
    for ((alternative, reason), id) in alternatives
        .into_iter()
        .zip(prune_reasons)
        .zip(&mut physical_candidate_id_of_alternative)
    {
        match reason {
            Some(reason) => pruned_candidates.push(PrunedCandidate {
                candidate: alternative,
                reason,
            }),
            None => {
                *id = Some(PhysicalCandidateId(physical_candidates.len()));
                physical_candidates.push(alternative);
            }
        }
    }
    // $\mathcal E$ over $\mathcal C$: the edges between emitted candidates,
    // renumbered and grouped by (consumer, input).
    let mut edges: Vec<PhysicalEdge> = edges
        .into_iter()
        .filter_map(|edge| {
            Some(PhysicalEdge {
                producer_candidate_id: physical_candidate_id_of_alternative
                    [edge.producer_candidate_id.0]?,
                consumer_candidate_id: physical_candidate_id_of_alternative
                    [edge.consumer_candidate_id.0]?,
                ..edge
            })
        })
        .collect();
    edges.sort_by_key(|edge| (edge.consumer_candidate_id, edge.input_index_of_consumer));
    PhysicalASAPMemoCandidates::new(
        logical.clone(),
        physical_candidates,
        edges,
        pruned_candidates,
    )
}
