//! One test per invariant: each breaks it and expects its
//! [`InvariantViolation`], by editing private fields where the memo's
//! methods cannot. A candidate that is not valid over its inputs, or whose θ
//! does not fit, is in the memo's own tests ([`Memo::add_candidate`]).

use super::*;
use crate::test_support::memo_builders::{group, query};
use crate::test_support::memo_fixtures::{aggregate, range, scan};
use crate::{CandidateError, CandidateForMemoGroup, MemoGroupError};
use asap_types::ir::operator::arguments::Reduction;
use asap_types::ir::operator::AggIntent;
use asap_types::ir::properties::ExecutionDataState;
use asap_types::ir::schema::{DataType, Schema};
use asap_types::ir::{NonASAPOp, ProjectItem, ScalarExpr, Slot};
use asap_types::plan::physical_asap_dag::PhysicalASAPDAGNode;
use asap_types::plan::{Lifetime, ValueSign};
use asap_types::workload::DataWorkload;

/// G0 `Scan m`, G1 its last 5m, and G2 the median per series over G1 (query
/// 0), each with its own expression as its candidate.
fn memo() -> (Memo, [MemoGroupId; 3]) {
    let mut memo = Memo::new(&DataWorkload::default());
    let g0 = group(&mut memo, scan("m", &[("job", DataType::Utf8)], vec![]));
    let g1 = group(&mut memo, range(300_000, g0));
    let g2 = group(&mut memo, quantile(0.5, g1));
    query(&mut memo, g2, None);
    (memo, [g0, g1, g2])
}

fn quantile(q: f64, child: MemoGroupId) -> Operator<MemoGroupId> {
    aggregate(
        Reduction::PerEntity,
        AggIntent::Quantile {
            col: None,
            q: Slot::Value(q),
        },
        child,
    )
}

/// `operator` as a rollup candidate.
fn rollup(operator: Operator<MemoGroupId>) -> CandidateForMemoGroup {
    CandidateForMemoGroup::new(
        operator,
        None,
        OriginOfCandidateForMemoGroup::Rollup,
        Vec::new(),
    )
}

/// The violation `memo` has after a stage.
fn violation(memo: &Memo) -> InvariantViolation {
    memo.check_consistency("stage1_pass2").unwrap_err()
}

/// A memo built through its methods breaks no invariant.
#[test]
fn a_memo_built_through_its_methods_is_consistent() {
    memo().0.check_consistency("stage0").unwrap();
}

/// A sign more than the group's columns is an error, not a panic.
#[test]
fn a_group_with_more_signs_than_columns_fails() {
    let (memo, [g0, ..]) = memo();
    let group = &memo.groups[g0.0 as usize];
    let mut properties = group.group_properties.clone();
    properties.column_signs.push(ValueSign::Unknown);
    let violation = check_column_facts(&properties, &group.expression).unwrap_err();
    assert_eq!(violation.check, InvariantCheck::ColumnFactsPerColumn);
}

/// A group or candidate reading a group the memo does not have, and a
/// candidate added to one, are errors, not panics; a candidate's names its
/// rule.
#[test]
fn a_missing_group_is_an_error() {
    let (mut memo, [_, g1, g2]) = memo();
    let missing = MemoGroupId(9);
    assert!(matches!(
        memo.find_or_add_group(range(60_000, missing)),
        Err(MemoGroupError::Invariant(InvariantViolation {
            check: InvariantCheck::ReadsMissingGroup,
            ..
        }))
    ));
    for (group, read) in [(g2, missing), (missing, g1)] {
        let Err(CandidateError::Invariant(violation)) =
            memo.add_candidate(group, rollup(quantile(0.5, read)))
        else {
            panic!("a missing group was accepted")
        };
        assert_eq!(violation.check, InvariantCheck::ReadsMissingGroup);
        assert_eq!(
            violation.origin,
            InvariantOrigin::Rule(OriginOfCandidateForMemoGroup::Rollup)
        );
    }
}

/// A candidate without one input requirement per input group fails.
#[test]
fn a_candidate_missing_an_input_requirement_fails() {
    let (mut memo, [_, g1, g2]) = memo();
    let mut candidate = rollup(quantile(0.5, g1));
    candidate.input_requirements.clear();
    assert!(matches!(
        memo.add_candidate(g2, candidate),
        Err(CandidateError::Invariant(InvariantViolation {
            check: InvariantCheck::InputRequirementsPerInput,
            ..
        }))
    ));
}

/// A group whose parents miss a group that reads it fails.
#[test]
fn parents_missing_a_reader_fail() {
    let (mut memo, [g0, ..]) = memo();
    memo.groups[g0.0 as usize].parents.clear();
    assert_eq!(violation(&memo).check, InvariantCheck::ParentGroups);
}

/// A group listing a query that does not reach it fails.
#[test]
fn a_query_that_does_not_reach_its_group_fails() {
    let (mut memo, [g0, ..]) = memo();
    memo.groups[g0.0 as usize].queries.push(7);
    assert_eq!(violation(&memo).check, InvariantCheck::ReachedByQueries);
}

/// A group a rule added and nothing reads fails, naming the group and the
/// stage.
#[test]
fn a_group_no_query_reaches_fails() {
    let (mut memo, [_, g1, _]) = memo();
    let orphan = group(&mut memo, quantile(0.9, g1));
    let violation = violation(&memo);
    assert_eq!(violation.check, InvariantCheck::OrphanGroup);
    assert_eq!(violation.group, Some(orphan));
    assert_eq!(violation.origin, InvariantOrigin::Stage("stage1_pass2"));
}

/// Two groups with one expression fail, and so does a group the memo does
/// not find by its expression.
#[test]
fn a_group_not_unique_by_its_expression_fails() {
    let (mut twice, [g0, ..]) = memo();
    let mut copy = twice.groups[g0.0 as usize].clone();
    copy.parents.clear();
    copy.queries.clear();
    let copy_id = MemoGroupId(twice.groups.len() as u32);
    twice.groups.push(copy);
    query(&mut twice, copy_id, None);
    let duplicate = violation(&twice);
    assert_eq!(duplicate.check, InvariantCheck::DuplicateGroup);
    assert_eq!(duplicate.group, Some(copy_id));

    let (mut unlisted, _) = memo();
    unlisted.groups_by_expression_hash.clear();
    assert_eq!(violation(&unlisted).check, InvariantCheck::DuplicateGroup);
}

/// A group holding one candidate twice fails, naming the candidate's rule.
#[test]
fn a_candidate_held_twice_fails() {
    let (mut memo, [_, _, g2]) = memo();
    let candidates = &mut memo.groups[g2.0 as usize].candidates;
    candidates.push(candidates[0].clone());
    let violation = violation(&memo);
    assert_eq!(violation.check, InvariantCheck::DuplicateCandidate);
    assert_eq!(
        violation.origin,
        InvariantOrigin::Rule(OriginOfCandidateForMemoGroup::Pass1)
    );
}

/// A candidate with another output schema than its group fails: G1's keeps
/// only the first column of G0.
#[test]
fn a_candidate_with_another_schema_fails() {
    let (mut memo, [g0, g1, _]) = memo();
    memo.groups[g1.0 as usize].candidates[0].expression.operator =
        Operator::NonASAP(NonASAPOp::Project {
            cols: vec![ProjectItem {
                alias: None,
                expr: ScalarExpr::Column(0),
            }],
            child: g0,
        });
    assert_eq!(violation(&memo).check, InvariantCheck::CandidateSchema);
}

/// A stage that adds passes; one that drops a candidate, or returns another
/// memo, fails.
#[test]
fn a_stage_that_removes_fails() {
    let (mut memo, [_, g1, g2]) = memo();
    let before = memo.size();
    group(&mut memo, quantile(0.9, g1));
    memo.check_stage_only_added(&before, "stage1_pass2")
        .unwrap();
    memo.groups[g2.0 as usize].candidates.pop();
    for after in [memo, Memo::new(&DataWorkload::default())] {
        let violation = after
            .check_stage_only_added(&before, "stage1_pass2")
            .unwrap_err();
        assert_eq!(violation.check, InvariantCheck::StageRemoved);
    }
}

/// A physical candidate naming a candidate its group does not have fails.
#[test]
fn a_physical_candidate_of_no_memo_candidate_fails() {
    let (memo, [_, _, g2]) = memo();
    let id = |index_in_group| CandidateForMemoGroupId {
        group: g2,
        index_in_group,
    };
    memo.check_candidates_exist([id(0)], "stage2").unwrap();
    let violation = memo
        .check_candidates_exist([id(0), id(1)], "stage2")
        .unwrap_err();
    assert_eq!(violation.check, InvariantCheck::MissingLogicalCandidate);
}

/// A plan whose root for query 0 has G2's schema passes; one with another
/// schema, or with no root for the query, fails.
#[test]
fn a_plan_root_with_another_schema_fails() {
    let (memo, [_, _, g2]) = memo();
    let plan = |output_schema| PhysicalASAPDAG {
        nodes: vec![PhysicalASAPDAGNode {
            id: 0,
            payload: scan("m", &[], vec![]).map_children(|_| unreachable!("a scan has no input")),
            output_state: ExecutionDataState::QUERY_ROWS,
            lifetime: Lifetime::None,
            parameters: None,
            output_schema,
            retention_ms: None,
            selected_physical_candidate: None,
            view_coverage: None,
        }],
        edges: vec![],
        roots: vec![0],
        scalar_roots: vec![],
    };
    let own = memo.groups[g2.0 as usize].group_properties.schema.clone();
    memo.check_plan_output_schemas(&plan(own), "stage3")
        .unwrap();
    let other_schema = plan(Schema::default());
    let no_root = PhysicalASAPDAG {
        roots: vec![],
        ..other_schema.clone()
    };
    for broken in [other_schema, no_root] {
        let violation = memo
            .check_plan_output_schemas(&broken, "stage3")
            .unwrap_err();
        assert_eq!(violation.check, InvariantCheck::PlanOutputSchema);
    }
}
