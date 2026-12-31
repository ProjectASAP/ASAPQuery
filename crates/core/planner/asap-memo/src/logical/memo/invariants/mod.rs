//! The memo's invariants. A broken one is an [`InvariantViolation`]: a bug
//! in the planner, never a property of the workload.
//!
//! Example used below: `q0 = sum by (job) (rate(m[5m]))` and
//! `q1 = sum(rate(m[5m]))`. Stage 0's groups are G0 `Scan m`, G1 its last
//! 5m, G2 `rate`, G3 `sum by (job)` (q0) and G4 `sum` (q1); Pass 2 adds a
//! candidate of G4 that sums G3.

use std::collections::HashMap;

use super::hash_consing::{expression_hash, same_candidate, same_expression};
use super::{Memo, MemoQuery};
use crate::logical::group::MemoGroupAsInput;
use crate::{
    CandidateForMemoGroupId, GroupProperties, MemoGroup, MemoGroupId, OriginOfCandidateForMemoGroup,
};
use asap_types::ir::{Operator, QueryRoot};
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;

/// Which invariant is broken. The first five are checked before a group or
/// candidate is added ([`Memo::find_or_add_group`],
/// [`Memo::add_candidate`]), the rest after a stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvariantCheck {
    /// A group has one lineage and one sign per output column: G3 has 2
    /// columns, so 2 of each.
    ColumnFactsPerColumn,
    /// A group or candidate reads, and a candidate is added to, only groups
    /// of the memo: reading G9 of 5 groups fails.
    ReadsMissingGroup,
    /// A candidate has one input requirement per input group.
    InputRequirementsPerInput,
    /// A candidate's expression is valid over its input groups: its schema
    /// derives, its inputs validate, and a merge reads states it may merge.
    CandidateNotValidOverInputs,
    /// A candidate's θ fits its group's output.
    CandidateParametersDoNotFit,
    /// A group's parents are the groups whose expression or candidates read
    /// it: G3's include G4.
    ParentGroups,
    /// A group's queries are those that reach it from their root through
    /// expressions and candidates: G3's are q0 and q1.
    ReachedByQueries,
    /// Some query reaches every group.
    OrphanGroup,
    /// No two shareable groups have one expression, and the memo finds each
    /// by its expression.
    DuplicateGroup,
    /// No group holds one candidate twice.
    DuplicateCandidate,
    /// Every candidate has its group's output schema and result kind.
    CandidateSchema,
    /// A stage only adds: it drops no group or candidate, and leaves the
    /// number of queries unchanged.
    StageRemoved,
    /// Every Stage 2 physical candidate names a memo candidate.
    MissingLogicalCandidate,
    /// Each query's plan output has the schema of its Stage 0 group: q0's
    /// is (`job`, value), as G3's is.
    PlanOutputSchema,
}

/// Who broke an invariant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvariantOrigin {
    /// The rule that built the candidate at fault.
    Rule(OriginOfCandidateForMemoGroup),
    /// The stage after which the check failed.
    Stage(&'static str),
    /// The caller of [`Memo::find_or_add_group`], which the memo does not
    /// know.
    GroupInsertion,
}

impl std::fmt::Display for InvariantOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rule(rule) => write!(f, "rule {rule:?}"),
            Self::Stage(stage) => write!(f, "stage {stage}"),
            Self::GroupInsertion => f.write_str("a group insertion"),
        }
    }
}

/// A broken invariant: a planner bug, returned as an error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("planner bug: invariant {check:?} broken{} by {origin}: {detail}", at_group(*.group))]
pub struct InvariantViolation {
    pub check: InvariantCheck,
    /// The group it fails at; `None` when it is no one group of the memo.
    pub group: Option<MemoGroupId>,
    pub origin: InvariantOrigin,
    /// What was found.
    pub detail: String,
}

fn at_group(group: Option<MemoGroupId>) -> String {
    group.map_or_else(String::new, |group| format!(" at group {}", group.0))
}

/// [`InvariantCheck::ColumnFactsPerColumn`] for a new group computing
/// `expression`, with the derived `properties`.
pub(super) fn check_column_facts(
    properties: &GroupProperties,
    expression: &Operator<MemoGroupId>,
) -> Result<(), InvariantViolation> {
    let columns = properties.schema.fields.len();
    let (lineage, signs) = (
        properties.column_lineage.len(),
        properties.column_signs.len(),
    );
    if lineage == columns && signs == columns {
        return Ok(());
    }
    Err(InvariantViolation {
        check: InvariantCheck::ColumnFactsPerColumn,
        group: None,
        origin: InvariantOrigin::GroupInsertion,
        detail: format!(
            "{} has {columns} columns, {lineage} lineages and {signs} signs",
            expression.kind_name()
        ),
    })
}

/// How much a memo holds ([`Memo::size`]), to check that a stage only adds
/// to it.
#[derive(Debug, Clone)]
pub struct MemoSize {
    candidates_per_group: Vec<usize>,
    queries: usize,
}

/// The groups `group`'s expression and candidates read, repeats included.
fn groups_read(group: &MemoGroup) -> impl Iterator<Item = MemoGroupId> + '_ {
    group
        .expression
        .children()
        .into_iter()
        .chain(
            group
                .candidates
                .iter()
                .flat_map(|candidate| candidate.expression.operator.children()),
        )
        .copied()
}

impl Memo {
    /// How much the memo holds, to pass to [`Self::check_stage_only_added`]
    /// after a stage.
    pub fn size(&self) -> MemoSize {
        MemoSize {
            candidates_per_group: self.groups.iter().map(|g| g.candidates.len()).collect(),
            queries: self.queries.len(),
        }
    }

    /// [`InvariantCheck::StageRemoved`] after `stage`, which was given a
    /// memo of size `before`. Sizes suffice: outside this crate a memo
    /// changes only through methods that append, or that set a candidate's
    /// input requirements, so no stage can replace a candidate.
    pub fn check_stage_only_added(
        &self,
        before: &MemoSize,
        stage: &'static str,
    ) -> Result<(), InvariantViolation> {
        let after = self.size();
        let kept = after.queries == before.queries
            && after.candidates_per_group.len() >= before.candidates_per_group.len()
            && (after.candidates_per_group.iter())
                .zip(&before.candidates_per_group)
                .all(|(after, before)| after >= before);
        if kept {
            return Ok(());
        }
        Err(InvariantViolation {
            check: InvariantCheck::StageRemoved,
            group: None,
            origin: InvariantOrigin::Stage(stage),
            detail: format!("{before:?} became {after:?}"),
        })
    }

    /// The invariants from [`InvariantCheck::ParentGroups`] to
    /// [`InvariantCheck::CandidateSchema`], after `stage`.
    pub fn check_consistency(&self, stage: &'static str) -> Result<(), InvariantViolation> {
        let violation = |check, group: usize, detail| InvariantViolation {
            check,
            group: Some(MemoGroupId(group as u32)),
            origin: InvariantOrigin::Stage(stage),
            detail,
        };
        // Both ascending without repeats: groups and queries are visited in
        // order.
        let mut read_by: Vec<Vec<MemoGroupId>> = vec![Vec::new(); self.groups.len()];
        for (g, group) in self.groups.iter().enumerate() {
            let reader = MemoGroupId(g as u32);
            for read in groups_read(group) {
                let readers = &mut read_by[read.0 as usize];
                if readers.last() != Some(&reader) {
                    readers.push(reader);
                }
            }
        }
        let mut reached_by: Vec<Vec<usize>> = vec![Vec::new(); self.groups.len()];
        for (q, MemoQuery { root, .. }) in self.queries.iter().enumerate() {
            let mut to_visit: Vec<MemoGroupId> =
                root.operator_refs().into_iter().copied().collect();
            while let Some(group) = to_visit.pop() {
                let queries = &mut reached_by[group.0 as usize];
                if queries.last() != Some(&q) {
                    queries.push(q);
                    to_visit.extend(groups_read(&self.groups[group.0 as usize]));
                }
            }
        }
        let mut by_expression_hash: HashMap<u64, Vec<usize>> = HashMap::new();
        for (g, group) in self.groups.iter().enumerate() {
            let mut parents = group.parents.clone();
            parents.sort_unstable();
            if parents != read_by[g] {
                return Err(violation(
                    InvariantCheck::ParentGroups,
                    g,
                    format!("lists {parents:?}, is read by {:?}", read_by[g]),
                ));
            }
            if group.queries != reached_by[g] {
                return Err(violation(
                    InvariantCheck::ReachedByQueries,
                    g,
                    format!(
                        "lists {:?}, is reached by {:?}",
                        group.queries, reached_by[g]
                    ),
                ));
            }
            if group.queries.is_empty() {
                return Err(violation(
                    InvariantCheck::OrphanGroup,
                    g,
                    format!("no query reaches {}", group.expression.kind_name()),
                ));
            }
            if group.group_properties.shareable_when_equal {
                let hash = expression_hash(&group.expression);
                let same_hash = by_expression_hash.entry(hash).or_default();
                if let Some(first) = same_hash.iter().find(|&&first| {
                    same_expression(&self.groups[first].expression, &group.expression)
                }) {
                    return Err(violation(
                        InvariantCheck::DuplicateGroup,
                        g,
                        format!("has group {first}'s expression"),
                    ));
                }
                same_hash.push(g);
                let listed = self
                    .groups_by_expression_hash
                    .get(&hash)
                    .is_some_and(|groups| groups.contains(&MemoGroupId(g as u32)));
                if !listed {
                    return Err(violation(
                        InvariantCheck::DuplicateGroup,
                        g,
                        "is not found by its expression".into(),
                    ));
                }
            }
            self.check_candidates(MemoGroupId(g as u32), group)?;
        }
        Ok(())
    }

    /// [`InvariantCheck::DuplicateCandidate`] and
    /// [`InvariantCheck::CandidateSchema`] for the candidates of `group`,
    /// group `id`.
    fn check_candidates(
        &self,
        id: MemoGroupId,
        group: &MemoGroup,
    ) -> Result<(), InvariantViolation> {
        for (i, candidate) in group.candidates.iter().enumerate() {
            let violation = |check, detail| InvariantViolation {
                check,
                group: Some(id),
                origin: InvariantOrigin::Rule(candidate.origin.clone()),
                detail,
            };
            if let Some(earlier) = group.candidates[..i]
                .iter()
                .position(|earlier| same_candidate(earlier, candidate))
            {
                return Err(violation(
                    InvariantCheck::DuplicateCandidate,
                    format!("candidates {earlier} and {i} are the same"),
                ));
            }
            let operator =
                candidate
                    .expression
                    .operator
                    .map_children(|&group_id| MemoGroupAsInput {
                        memo: self,
                        group_id,
                    });
            let (schema, result_kind) = (operator.output_schema(), operator.output_kind());
            let expected = &group.group_properties;
            if schema.as_ref() != Ok(&expected.schema) || result_kind != expected.result_kind {
                return Err(violation(
                    InvariantCheck::CandidateSchema,
                    format!("candidate {i} outputs {result_kind:?} {schema:?}"),
                ));
            }
        }
        Ok(())
    }

    /// [`InvariantCheck::MissingLogicalCandidate`] for `ids`, the memo
    /// candidates that `stage`'s physical candidates name.
    pub fn check_candidates_exist(
        &self,
        ids: impl IntoIterator<Item = CandidateForMemoGroupId>,
        stage: &'static str,
    ) -> Result<(), InvariantViolation> {
        let missing = ids.into_iter().find(|id| {
            self.groups
                .get(id.group.0 as usize)
                .is_none_or(|group| id.index_in_group >= group.candidates.len())
        });
        match missing {
            None => Ok(()),
            Some(id) => Err(InvariantViolation {
                check: InvariantCheck::MissingLogicalCandidate,
                group: Some(id.group),
                origin: InvariantOrigin::Stage(stage),
                detail: format!("the memo has no candidate {}", id.index_in_group),
            }),
        }
    }

    /// [`InvariantCheck::PlanOutputSchema`] for `plan`, which `stage` built
    /// from this memo: each query's plan root is of its memo root's kind (an
    /// operator, or a scalar expression reading as many operators), and each
    /// node it reads has the schema of the group in the same place.
    pub fn check_plan_output_schemas(
        &self,
        plan: &PhysicalASAPDAG,
        stage: &'static str,
    ) -> Result<(), InvariantViolation> {
        let violation = |group, detail| InvariantViolation {
            check: InvariantCheck::PlanOutputSchema,
            group,
            origin: InvariantOrigin::Stage(stage),
            detail,
        };
        let plan_roots = plan.root_nodes_per_query();
        if plan_roots.len() != self.queries.len() {
            return Err(violation(
                None,
                format!(
                    "{} plan roots for {} queries",
                    plan_roots.len(),
                    self.queries.len()
                ),
            ));
        }
        for (q, (MemoQuery { root, .. }, plan_root)) in
            self.queries.iter().zip(&plan_roots).enumerate()
        {
            let (groups, nodes) = (root.operator_refs(), plan_root.operator_refs());
            let same_kind = matches!(root, QueryRoot::Operator(_))
                == matches!(plan_root, QueryRoot::Operator(_));
            if !same_kind || groups.len() != nodes.len() {
                return Err(violation(
                    None,
                    format!("query {q} is {root:?}, its plan root {plan_root:?}"),
                ));
            }
            for (&group, node_id) in groups.into_iter().zip(nodes) {
                let expected = &self.groups[group.0 as usize].group_properties.schema;
                let output = (plan.nodes.iter())
                    .find(|node| node.id == *node_id)
                    .map(|node| &node.output_schema);
                if output != Some(expected) {
                    return Err(violation(
                        Some(group),
                        format!("query {q}'s plan node {node_id:?} outputs {output:?}, not {expected:?}"),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
