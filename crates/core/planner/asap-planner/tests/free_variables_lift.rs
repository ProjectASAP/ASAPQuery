//! The lift rule's cut with key selection (R1, R4), and the rules it
//! composes with (R7, R8, R9, R10). Each test lowers a SIL intent with
//! free variables (or builds IR for a shape SIL does not lower), runs Pass 1 and
//! Pass 2 and reads the memo's candidates. The triage tables have 300
//! hosts and 1000 users (`data()`).

use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use asap_accuracy::NoMeasuredGuarantees;
use asap_types::accuracy::{AccuracyMetric, AccuracyTarget};
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::operator::{AggIntent, Reduction};
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_types::ir::{
    ASAPOp, FreeVariableId, NonASAPOp, Operator, OperatorNode, ScalarExpr, Slot, TimeRangeKind,
};
use asap_types::stages::{
    BindingTime, CandidateForMemoGroupId, LogicalASAPMemoCandidates, Memo, MemoGroupId,
    OriginOfCandidateForMemoGroup,
};
use asap_types::summary_type::{ExactKind, SketchAlgorithm};
use asap_types::test_support::free_variables::free_variable_relation;

use super::sil_free_variables::{
    column, compare, data, join, passes_over_root, relation_free_variable, scan, sized,
    window_free_variable, with_free_variables, BYTES, DST, HAVING_T, HOST, THR_Q1, TRIAGE_Q1,
    TRIAGE_Q2, WIDTH,
};

// ── Fixtures ────────────────────────────────────────────────────────────

/// The design's triage q2 with a `LIMIT` free variable: the top 3 or 10 users of
/// the hosts in `$Y` by count.
const TRIAGE_Q2_TOP_K: &str = "q2: WITH RATE 0.1 SELECT user, count(*) AS c FROM auth
    WHERE host IN $Y AND ts > $now - INTERVAL '10 minutes' GROUP BY user
    ORDER BY c DESC LIMIT {3: 0.5, 10: 0.5} REQUIRE EXACT;";

/// Passes 1 and 2 over `queries` (intent `name`), every query under
/// `target`.
pub(super) async fn sized_intent(
    name: &str,
    queries: &str,
    target: AccuracyTarget,
) -> LogicalASAPMemoCandidates {
    let lowered = with_free_variables(name, queries).await;
    sized(&lowered, target, &data(), &NoMeasuredGuarantees)
}

/// Passes 1 and 2 over the triage intent with q2 = `q2`, every query
/// under `target`.
pub(super) async fn triage(q2: &str, target: AccuracyTarget) -> LogicalASAPMemoCandidates {
    sized_intent("triage", &format!("{TRIAGE_Q1}\n{q2}"), target).await
}

pub(super) fn expression(memo: &Memo, group: MemoGroupId) -> &Operator<MemoGroupId> {
    &memo.groups()[group.0 as usize].expression
}

pub(super) fn names(memo: &Memo, group: MemoGroupId) -> Vec<String> {
    memo.groups()[group.0 as usize]
        .group_properties
        .schema
        .fields
        .iter()
        .map(|field| field.name.clone())
        .collect()
}

pub(super) fn reads_free_variables(memo: &Memo, group: MemoGroupId) -> bool {
    !memo.groups()[group.0 as usize]
        .group_properties
        .reads_free_variables
        .is_empty()
}

/// The state a key selection reads ([`KeySelection::fine`]): its summary
/// type, its partition columns by name, and the group of the rows it is
/// built over. A `SummaryAgg`, or a `TimeRange` over a
/// `SummaryTumblingWindowChain` (the key selection below the pane merge).
#[derive(Debug, Clone, PartialEq)]
pub(super) struct FineState {
    pub(super) summary_type: FieldDataType,
    pub(super) partition_columns: BTreeSet<String>,
    pub(super) rows: MemoGroupId,
    pub(super) over_panes: bool,
}

pub(super) fn fine_state(memo: &Memo, group: MemoGroupId) -> Option<FineState> {
    let (operator, over_panes) = match expression(memo, group) {
        Operator::NonASAP(NonASAPOp::TimeRange { child, .. }) => (expression(memo, *child), true),
        Operator::NonASAP(NonASAPOp::TimeRangeCover { levels, .. }) => {
            (expression(memo, *levels.first()?), true)
        }
        operator => (operator, false),
    };
    let (summary_type, reduction, rows) = match operator {
        Operator::ASAP(ASAPOp::SummaryAgg {
            summary_type,
            reduction,
            child,
            ..
        })
        | Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
            summary_type,
            reduction,
            child,
            ..
        }) => (summary_type.clone(), reduction, *child),
        _ => return None,
    };
    let row_names = names(memo, rows);
    let partition_columns = reduction
        .group_keys()
        .map(|by| {
            by.keys()
                .iter()
                .map(|&key| row_names[key].clone())
                .collect()
        })
        .unwrap_or_default();
    Some(FineState {
        summary_type,
        partition_columns,
        rows,
        over_panes,
    })
}

/// One candidate the lift rule added (origin `Lift`) that selects keys:
/// `SummaryMerge { group_by }` (when it merges) over semi- or anti-joins
/// with free variable relations over the fine state.
#[derive(Debug, Clone)]
pub(super) struct KeySelection {
    pub(super) candidate: CandidateForMemoGroupId,
    /// The `SummaryMerge`'s `group_by`, by name; `None` without a merge.
    pub(super) merged_by: Option<Vec<String>>,
    /// Each join's kind and free variable, outermost first.
    pub(super) joins: Vec<(JoinKind, FreeVariableId)>,
    pub(super) fine: MemoGroupId,
}

fn lift_candidates(memo: &Memo) -> Vec<CandidateForMemoGroupId> {
    memo.groups()
        .iter()
        .enumerate()
        .flat_map(|(group, g)| {
            g.candidates
                .iter()
                .enumerate()
                .filter(|(_, candidate)| candidate.origin == OriginOfCandidateForMemoGroup::Lift)
                .map(move |(index_in_group, _)| CandidateForMemoGroupId {
                    group: MemoGroupId(group as u32),
                    index_in_group,
                })
        })
        .collect()
}

pub(super) fn key_selections(memo: &Memo) -> Vec<KeySelection> {
    lift_candidates(memo)
        .into_iter()
        .filter_map(|candidate| {
            let mut operator = &memo.candidate(candidate).expression.operator;
            let mut merged_by = None;
            if let Operator::ASAP(ASAPOp::SummaryMerge { children, group_by }) = operator {
                let [input] = children.as_slice() else {
                    return None;
                };
                let input_names = names(memo, *input);
                merged_by = Some(
                    group_by
                        .as_ref()
                        .map(|by| by.iter().map(|&c| input_names[c].clone()).collect())
                        .unwrap_or_default(),
                );
                operator = expression(memo, *input);
            }
            let mut joins = Vec::new();
            let mut fine = None;
            while let Operator::NonASAP(NonASAPOp::Join {
                kind, left, right, ..
            }) = operator
            {
                let Operator::NonASAP(NonASAPOp::FreeVariableRelation { id, .. }) =
                    expression(memo, *right)
                else {
                    return None;
                };
                joins.push((kind.clone(), id.clone()));
                fine = Some(*left);
                operator = expression(memo, *left);
            }
            Some(KeySelection {
                candidate,
                merged_by,
                joins,
                fine: fine?,
            })
        })
        .collect()
}

pub(super) fn set(columns: &[&str]) -> BTreeSet<String> {
    columns.iter().map(|c| c.to_string()).collect()
}

pub(super) fn exact_count() -> FieldDataType {
    FieldDataType::exact(ExactKind::Count)
}

/// Asserts that some key selection merges by `merged_by` (`None`: no
/// merge), joins `joins` and reads a fine state of `summary_type`
/// partitioned by `partitions`, over rows that read no free variable, below or
/// above the pane merge as `over_panes` says.
fn assert_key_selection(
    memo: &Memo,
    merged_by: Option<&[&str]>,
    joins: &[(JoinKind, &str)],
    summary_type: &FieldDataType,
    partitions: &[&str],
    over_panes: bool,
) {
    let found = key_selections(memo).iter().any(|selection| {
        let Some(fine) = fine_state(memo, selection.fine) else {
            return false;
        };
        selection.merged_by.as_deref().map(|by| by.to_vec())
            == merged_by.map(|by| by.iter().map(|c| c.to_string()).collect::<Vec<_>>())
            && selection
                .joins
                .iter()
                .map(|(kind, free_variable)| format!("{kind:?} {}", free_variable.0))
                .collect::<BTreeSet<_>>()
                == joins
                    .iter()
                    .map(|(kind, free_variable)| format!("{kind:?} {free_variable}"))
                    .collect()
            && &fine.summary_type == summary_type
            && fine.partition_columns == set(partitions)
            && fine.over_panes == over_panes
            && !reads_free_variables(memo, fine.rows)
    });
    assert!(
        found,
        "no key selection merged by {merged_by:?}, joining {joins:?}, over {summary_type:?} \
         by {partitions:?} (over panes {over_panes}): {}",
        describe(memo)
    );
}

pub(super) fn describe(memo: &Memo) -> String {
    format!(
        "{:#?}",
        key_selections(memo)
            .iter()
            .map(|selection| (selection, fine_state(memo, selection.fine)))
            .collect::<Vec<_>>()
    )
}

/// `count(*) BY user` (column 2) over `auth ⋉ relation on pred` within
/// 10 minutes ([`measure_over`]).
fn count_by_user_over(
    pred: ScalarExpr,
    relation: Rc<OperatorNode>,
    join_above_window: bool,
) -> Rc<OperatorNode> {
    measure_over(
        AggIntent::Count,
        vec![2],
        Slot::Value(Duration::from_secs(600)),
        pred,
        relation,
        join_above_window,
    )
}

/// `measure` grouped by `keys` over `auth ⋉ relation on pred` within
/// `range`: `TimeRange(range, auth) ⋉ relation` as SIL lowers it when
/// `join_above_window`, else `TimeRange(range, auth ⋉ relation)`. The
/// rules take either.
pub(super) fn measure_over(
    measure: AggIntent,
    keys: Vec<usize>,
    range: Slot<Duration>,
    pred: ScalarExpr,
    relation: Rc<OperatorNode>,
    join_above_window: bool,
) -> Rc<OperatorNode> {
    let windowed = |child| {
        Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::TimeRange {
                range: range.clone(),
                kind: TimeRangeKind::Range,
                child,
            }))
            .expect("a window"),
        )
    };
    let window = match join_above_window {
        true => join(JoinKind::Semi, pred, windowed(scan("auth")), relation),
        false => windowed(join(JoinKind::Semi, pred, scan("auth"), relation)),
    };
    Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Reduction::by(keys)),
            measures: vec![Slot::Value(measure)],
            output_names: vec!["c".into()],
            filters: vec![],
            having: None,
            child: window,
        }))
        .expect("a measure"),
    )
}

pub(super) fn pruned(logical: &LogicalASAPMemoCandidates) -> BTreeSet<CandidateForMemoGroupId> {
    logical.pruned.iter().map(|p| p.candidate).collect()
}

// ── Tests ───────────────────────────────────────────────────────────────

/// Key selection below the merge of a multi-level cover: over the last
/// hour, the (host, user) counts are kept as 10 s windows rolled up into
/// wider ones, which a `TimeRangeCover` reads; the selection of `$Y`'s
/// hosts reads the cover's windows of those hosts only, then merges by
/// `user`, as it does over one level's `TimeRange`.
#[tokio::test]
async fn key_selection_reads_the_selected_keys_of_a_multi_level_cover() {
    let logical = triage(
        &TRIAGE_Q2.replace("10 minutes", "1 hour"),
        AccuracyTarget::exact(),
    )
    .await;
    let memo = &logical.memo;
    let over_a_cover = key_selections(memo).iter().any(|selection| {
        matches!(
            expression(memo, selection.fine),
            Operator::NonASAP(NonASAPOp::TimeRangeCover { .. })
        ) && selection.merged_by.as_deref() == Some(&["user".to_string()][..])
    });
    assert!(over_a_cover, "{}", describe(memo));
}

/// Key selection over a hashmap: the exact count by `user` over the rows of
/// the hosts in `$Y` is also computed from one exact count kept per
/// `(host, user)` over the last 10 minutes of `auth`, which reads no free variable,
/// by selecting the hosts in `$Y` and merging by `user` (C1). The same
/// candidate is added below the pane merge: the selection reads the panes
/// of the selected keys only.
#[tokio::test]
async fn key_selection_reads_a_hashmap_kept_per_host_and_user() {
    let logical = triage(TRIAGE_Q2, AccuracyTarget::exact()).await;
    let memo = &logical.memo;
    for over_panes in [false, true] {
        assert_key_selection(
            memo,
            Some(&["user"]),
            &[(JoinKind::Semi, "triage.Y")],
            &exact_count(),
            &["host", "user"],
            over_panes,
        );
    }
    for selection in key_selections(memo) {
        let fine = &memo.groups()[selection.fine.0 as usize].group_properties;
        assert!(fine.reads_free_variables.is_empty(), "{selection:?}");
        assert_eq!(fine.binding_time, BindingTime::Ingestion, "{selection:?}");
        assert!(
            reads_free_variables(memo, selection.candidate.group),
            "{selection:?}"
        );
    }
}

/// When the free variable's column is a group key, in any key order, the fine state
/// is keyed as the state is and the selected states are the result: no
/// merge, not even one that only reorders the keys.
#[tokio::test]
async fn key_selection_adds_no_merge_when_the_free_variable_column_is_a_group_key() {
    for keys in [&["host"][..], &["user", "host"]] {
        let by = keys.join(", ");
        let logical = triage(
            &format!(
                "q3: SELECT {by}, count(*) AS c FROM auth WHERE host IN $Y
                    AND ts > $now - INTERVAL '10 minutes' GROUP BY {by} REQUIRE EXACT;"
            ),
            AccuracyTarget::exact(),
        )
        .await;
        let memo = &logical.memo;
        assert_key_selection(
            memo,
            None,
            &[(JoinKind::Semi, "triage.Y")],
            &exact_count(),
            keys,
            false,
        );
        assert!(
            key_selections(memo)
                .iter()
                .filter(|selection| fine_state(memo, selection.fine)
                    .is_some_and(|fine| !fine.over_panes))
                .all(|selection| selection.merged_by.is_none()),
            "GROUP BY {by}: {}",
            describe(memo)
        );
    }
}

/// `host NOT IN $Y` selects the partitions outside the binding: the key
/// selection is an anti-join.
#[tokio::test]
async fn not_in_selects_the_partitions_outside_the_binding() {
    let logical = triage(
        &TRIAGE_Q2.replace("host IN $Y", "host NOT IN $Y"),
        AccuracyTarget::exact(),
    )
    .await;
    assert_key_selection(
        &logical.memo,
        Some(&["user"]),
        &[(JoinKind::Anti, "triage.Y")],
        &exact_count(),
        &["host", "user"],
        false,
    );
}

/// A two-column free variable `(host, dst) IN $Y` (IR only) selects by both columns:
/// the fine state is partitioned by `host`, `user` and `dst`.
#[test]
fn a_two_column_free_variable_selects_by_both_columns() {
    let pairs = Schema::new(vec![
        Field::plain("host", DataType::Utf8, false),
        Field::plain("dst", DataType::Utf8, false),
    ]);
    for join_above_window in [true, false] {
        let root = count_by_user_over(
            ScalarExpr::BoolAnd(vec![
                compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
                compare(column(DST), CompareOpKind::Eq, column(WIDTH + 1)),
            ]),
            free_variable_relation("t.Y", &pairs),
            join_above_window,
        );
        let logical = passes_over_root(
            root,
            AccuracyTarget::exact(),
            &[relation_free_variable("t.Y", &pairs)],
        );
        assert_key_selection(
            &logical.memo,
            Some(&["user"]),
            &[(JoinKind::Semi, "t.Y")],
            &exact_count(),
            &["host", "user", "dst"],
            false,
        );
    }
}

/// Key selection follows the capability check. (a) A distinct count of
/// users per `dst` over the hosts in `$Y` selects HLL states kept per
/// `(host, dst)` and merges them by `dst`: HLL merges overlapping inputs as
/// if built over their union. (b) A per-host threshold `host = Y.host AND
/// bytes > Y.thresh` (IR only) is not an equi-join on the free_variable's columns
/// alone: key selection adds nothing (a per-binding readout serves it).
#[tokio::test]
async fn key_selection_follows_the_capability_check() {
    let logical = triage(
        "q3: SELECT dst, count(DISTINCT user) AS d FROM auth WHERE host IN $Y
            AND ts > $now - INTERVAL '10 minutes' GROUP BY dst
            REQUIRE ERROR rel <= 0.05 DELTA 0.05;",
        AccuracyTarget::max_error(0.05)
            .failure_probability(0.05)
            .accuracy_metric(AccuracyMetric::Relative),
    )
    .await;
    assert_key_selection(
        &logical.memo,
        Some(&["dst"]),
        &[(JoinKind::Semi, "triage.Y")],
        &FieldDataType::Sketch(SketchAlgorithm::HLL),
        &["host", "dst"],
        false,
    );

    let thresholds = Schema::new(vec![
        Field::plain("host", DataType::Utf8, false),
        Field::plain("thresh", DataType::Float64, false),
    ]);
    for join_above_window in [true, false] {
        let root = count_by_user_over(
            ScalarExpr::BoolAnd(vec![
                compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
                compare(column(BYTES), CompareOpKind::Gt, column(WIDTH + 1)),
            ]),
            free_variable_relation("t.Y", &thresholds),
            join_above_window,
        );
        let logical = passes_over_root(
            root,
            AccuracyTarget::exact(),
            &[relation_free_variable("t.Y", &thresholds)],
        );
        assert!(
            key_selections(&logical.memo).is_empty(),
            "{}",
            describe(&logical.memo)
        );
    }
}

/// The cut lifts a semi-join over row-wise operators only. (a) SIL puts the
/// 10-minute `TimeRange` above `auth ⋉ Y`: every key selection's fine state
/// is built over `TimeRange(10m, Scan auth)`, which reads no free variable (below the
/// pane merge, over 10 minutes of one chain's or a multi-level cover's
/// windows). (b) A `HAVING count(*) > $T` free variable is a semi-join above the
/// aggregate: the count's states read no free variable, the semi-join is a residual
/// over the finalized counts (R8), and the rule adds nothing.
#[tokio::test]
async fn the_cut_lifts_over_row_wise_operators_only() {
    let logical = triage(TRIAGE_Q2, AccuracyTarget::exact()).await;
    let memo = &logical.memo;
    let selections = key_selections(memo);
    assert!(!selections.is_empty(), "no key selection");
    for selection in &selections {
        let fine = fine_state(memo, selection.fine).expect("a fine state");
        // Below the pane merge, the `TimeRange` (or cover) is over the
        // chain, whose rows are the scan.
        let window = match fine.over_panes {
            true => selection.fine,
            false => fine.rows,
        };
        let (range, child) = match expression(memo, window) {
            Operator::NonASAP(NonASAPOp::TimeRange { range, child, .. }) => (range.clone(), *child),
            Operator::NonASAP(NonASAPOp::TimeRangeCover { range, levels, .. })
                if fine.over_panes =>
            {
                (Slot::Value(*range), levels[0])
            }
            _ => panic!("{selection:?}: rows {:?}", expression(memo, fine.rows)),
        };
        assert_eq!(range, Slot::Value(Duration::from_secs(600)));
        let below = match fine.over_panes {
            true => fine.rows,
            false => child,
        };
        assert!(matches!(
            expression(memo, below),
            Operator::NonASAP(NonASAPOp::Scan { .. })
        ));
    }

    let logical = sized_intent(
        "thr",
        &format!("{THR_Q1}\n{HAVING_T}"),
        AccuracyTarget::exact(),
    )
    .await;
    assert!(lift_candidates(&logical.memo).is_empty());
}

/// Two free variables over one static input (`host IN $Y` bound by q1, `user = $U`
/// bound by the asker) are lifted innermost first into one key selection
/// over the exact counts kept per `(host, user)`; no lifted candidate's
/// fine state reads a free variable.
#[tokio::test]
async fn two_free_variables_are_lifted_innermost_first() {
    let logical = triage(
        &TRIAGE_Q2.replace("host IN $Y", "host IN $Y AND user = $U"),
        AccuracyTarget::exact(),
    )
    .await;
    let memo = &logical.memo;
    assert_key_selection(
        memo,
        Some(&["user"]),
        &[(JoinKind::Semi, "triage.Y"), (JoinKind::Semi, "triage.U")],
        &exact_count(),
        &["host", "user"],
        false,
    );
    for selection in key_selections(memo) {
        assert!(!reads_free_variables(memo, selection.fine), "{selection:?}");
    }
}

/// R9 and R10 need no rule: Pass 1's states over the free variable's rows keep
/// binding time `Round` (a query-time computation), and the count group's
/// own expression over the raw rows (C13) stays a candidate Pass 2 keeps
/// under `REQUIRE EXACT`.
#[tokio::test]
async fn an_exact_computation_with_a_free_variable_inside_stays_at_query_time() {
    let logical = triage(TRIAGE_Q2, AccuracyTarget::exact()).await;
    let memo = &logical.memo;
    let states_over_free_variable_rows: Vec<_> = memo
        .groups()
        .iter()
        .filter(|group| {
            matches!(
                &group.expression,
                Operator::ASAP(ASAPOp::SummaryAgg { child, .. }) if reads_free_variables(memo, *child)
            )
        })
        .collect();
    assert!(!states_over_free_variable_rows.is_empty());
    for group in states_over_free_variable_rows {
        assert_eq!(group.group_properties.binding_time, BindingTime::Round);
        assert!(group
            .candidates
            .iter()
            .any(|c| c.origin == OriginOfCandidateForMemoGroup::Pass1));
    }
    let pruned = pruned(&logical);
    let (index, count) = memo
        .groups()
        .iter()
        .enumerate()
        .find(|(_, group)| {
            matches!(
                &group.expression,
                Operator::NonASAP(NonASAPOp::Aggregate { .. })
            ) && !group.group_properties.reads_free_variables.is_empty()
        })
        .expect("the count over the free variable's rows");
    let own = count
        .candidates
        .iter()
        .position(|c| c.expression.operator == count.expression)
        .expect("the group's own expression is a candidate (C13)");
    assert!(!pruned.contains(&CandidateForMemoGroupId {
        group: MemoGroupId(index as u32),
        index_in_group: own,
    }));
}

/// Every candidate of the design's triage example (q2 with a `LIMIT` free variable)
/// has the legality its table gives. Present: C1 (hashmap per
/// `(host, user)`), C2 and C3 (a heap per host, merged into one whose
/// top-k readout reads `k = 10`, the choice's largest), C13 (raw rows).
/// Absent: C4 and C5 (Pass 1 lists no SpaceSaving, Elastic or UnivMonQ),
/// C6, C7 and C11 (no key listing for a plain Count-Min or Count Sketch;
/// the pairing with a key set is not added), C8 and C9 (no Hydra), C10 (a
/// global heap cannot list a subset's top keys), C12 (HLL, KLL, UnivMon do
/// not count items). Under the triage q2 as written (`REQUIRE EXACT`, no
/// `LIMIT`) Pass 2 keeps only exact states: the C1 path and C13.
#[tokio::test]
async fn every_candidate_of_the_triage_example_has_the_legality_its_table_gives() {
    let logical = triage(TRIAGE_Q2_TOP_K, AccuracyTarget::exact()).await;
    let memo = &logical.memo;
    let semi_y = [(JoinKind::Semi, "triage.Y")];
    // C1, C2, C3.
    assert_key_selection(
        memo,
        Some(&["user"]),
        &semi_y,
        &exact_count(),
        &["host", "user"],
        false,
    );
    for algorithm in [
        SketchAlgorithm::CountMinSketchWithHeap,
        SketchAlgorithm::CountSketchWithHeap,
    ] {
        assert_key_selection(
            memo,
            Some(&[]),
            &semi_y,
            &FieldDataType::Sketch(algorithm),
            &["host"],
            false,
        );
    }
    assert!(memo.groups().iter().any(|group| matches!(
        &group.expression,
        Operator::ASAP(ASAPOp::SummaryEstimate {
            query: asap_types::summary_type::SketchStatistic::TopK { k: 10 },
            ..
        })
    )));
    let state_types: Vec<FieldDataType> = memo
        .groups()
        .iter()
        .filter_map(|group| match &group.expression {
            Operator::ASAP(ASAPOp::SummaryAgg { summary_type, .. }) => Some(summary_type.clone()),
            _ => None,
        })
        .collect();
    // C4, C5, C8, C9.
    for absent in [
        SketchAlgorithm::SpaceSaving,
        SketchAlgorithm::ElasticSketch,
        SketchAlgorithm::UnivMonQ,
        SketchAlgorithm::HydraCountMinSketch,
        SketchAlgorithm::HydraUnivMon,
    ] {
        assert!(
            !state_types.contains(&FieldDataType::Sketch(absent)),
            "{absent:?} state in the memo"
        );
    }
    for selection in key_selections(memo) {
        let Some(fine) = fine_state(memo, selection.fine) else {
            continue;
        };
        let FieldDataType::Sketch(algorithm) = &fine.summary_type else {
            continue;
        };
        // C6, C7, C11, C12: a sketch that lists no keys is never selected
        // from; C10: a heap is never global (K = ∅) under key selection.
        assert!(
            matches!(
                algorithm,
                SketchAlgorithm::CountMinSketchWithHeap | SketchAlgorithm::CountSketchWithHeap
            ),
            "{fine:?}"
        );
        assert_eq!(fine.partition_columns, set(&["host"]), "C10: {fine:?}");
    }
    // C13.
    assert!(memo.groups().iter().any(|group| {
        !group.group_properties.reads_free_variables.is_empty()
            && matches!(
                &group.expression,
                Operator::NonASAP(NonASAPOp::Aggregate { .. })
            )
            && group
                .candidates
                .iter()
                .any(|c| c.expression.operator == group.expression)
    }));

    // REQUIRE EXACT: of the lifted candidates, only exact states are kept.
    let logical = triage(TRIAGE_Q2, AccuracyTarget::exact()).await;
    let pruned = pruned(&logical);
    let kept: Vec<KeySelection> = key_selections(&logical.memo)
        .into_iter()
        .filter(|selection| !pruned.contains(&selection.candidate))
        .collect();
    assert!(!kept.is_empty(), "C1 is not kept");
    for selection in kept {
        let fine = fine_state(&logical.memo, selection.fine).expect("a fine state");
        assert!(
            matches!(fine.summary_type, FieldDataType::ExactAggregate(..)),
            "{fine:?}"
        );
    }
}

/// A cut whose static rows would read a free variable is refused: a window-range
/// free variable (`TimeRange { range: FreeVariable }`) above `auth ⋉ Y` keeps `w` in any
/// state below it, so no key selection is added.
#[test]
fn a_cut_whose_static_rows_read_a_free_variable_is_refused() {
    let hosts = Schema::new(vec![Field::plain("host", DataType::Utf8, false)]);
    for join_above_window in [true, false] {
        let root = measure_over(
            AggIntent::Count,
            vec![2],
            Slot::FreeVariable(FreeVariableId::new("t.w")),
            compare(column(HOST), CompareOpKind::Eq, column(WIDTH)),
            free_variable_relation("t.Y", &hosts),
            join_above_window,
        );
        let logical = passes_over_root(
            root,
            AccuracyTarget::exact(),
            &[
                relation_free_variable("t.Y", &hosts),
                window_free_variable("t.w"),
            ],
        );
        let memo = &logical.memo;
        assert!(key_selections(memo).is_empty(), "{}", describe(memo));
    }
}

/// Pass 2 computes a free variable semi-join below its time range only where the two
/// commute. Over a range window any predicate not reading the time does
/// (`ts = Y.t` does not). An instant window keeps each series' latest row,
/// so a comparison of the sample value (`value > Y.t`) selects different
/// rows before and after it, while a comparison of a label (`host =
/// Y.host`, the same on every row of a series) does not. The series is
/// `logins` `[ts, value, host, user]`, the join above the window.
#[test]
fn a_semi_join_moves_below_an_instant_window_only_by_its_labels() {
    let (value, host) = (1, 2);
    let below_time_range = |kind: TimeRangeKind, column_read: usize, op, free_variable_type| {
        let schema = Schema::new(vec![Field::plain("x", free_variable_type, false)]);
        let logins = Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::Scan {
                source: asap_types::ir::operator::Source::TimeSeries {
                    metric: "logins".into(),
                },
                predicates: vec![],
                schema: Schema::with_time_index(
                    vec![
                        Field::plain("ts", DataType::Timestamp, false),
                        Field::plain("value", DataType::Float64, false),
                        Field::plain("host", DataType::Utf8, true),
                        Field::plain("user", DataType::Utf8, true),
                    ],
                    0,
                    vec![],
                ),
            }))
            .expect("a series scan"),
        );
        let window = Rc::new(
            OperatorNode::new(Operator::NonASAP(NonASAPOp::TimeRange {
                range: Slot::Value(Duration::from_secs(600)),
                kind,
                child: logins,
            }))
            .expect("a window"),
        );
        let selected = join(
            JoinKind::Semi,
            compare(column(column_read), op, column(4)),
            window,
            free_variable_relation("t.Y", &schema),
        );
        let logical = passes_over_root(
            selected,
            AccuracyTarget::exact(),
            &[relation_free_variable("t.Y", &schema)],
        );
        logical.memo.groups().iter().any(|group| {
            group.candidates.iter().any(|candidate| {
                candidate.origin == OriginOfCandidateForMemoGroup::SemiJoinBelowTimeRange
            })
        })
    };
    let label = (host, DataType::Utf8);
    let sample = (value, DataType::Float64);
    let time = (0, DataType::Timestamp);
    for (kind, (column_read, free_variable_type), op, moves) in [
        (TimeRangeKind::Range, label.clone(), CompareOpKind::Eq, true),
        (
            TimeRangeKind::Range,
            sample.clone(),
            CompareOpKind::Gt,
            true,
        ),
        (TimeRangeKind::Range, time, CompareOpKind::Eq, false),
        (TimeRangeKind::Instant, label, CompareOpKind::Eq, true),
        (TimeRangeKind::Instant, sample, CompareOpKind::Gt, false),
    ] {
        assert_eq!(
            below_time_range(kind, column_read, op, free_variable_type),
            moves,
            "{kind:?} over column {column_read}"
        );
    }
}
