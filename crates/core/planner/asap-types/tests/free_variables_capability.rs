//! The capability map (tests T40 to T44 and T46): what each summary
//! type's readouts serve, whether it lists its keys (R7) and adds over
//! disjoint subsets (R3), the new sketch statistics, and the table of legal
//! and illegal (state, free variable) pairs (the capability check). Every
//! expected value is read off the design doc's "Capability map" and
//! "Every candidate for one example" tables (the sketch rows as the pinned
//! `asap_sketchlib` row says today), never computed by the code under test.

use std::collections::BTreeSet;

use asap_types::ir::scalar::ColumnRef;
use asap_types::ir::schema::{DataType, FieldDataType};
use asap_types::ir::FreeVariableId;
use asap_types::summary_type::{
    absorbed_free_variables, lists_keys_after, ExactKind, FreeVariableRead, FreeVariableShape,
    MergedError, Readout, ReadoutCapability, SketchAlgorithm, SketchStatistic, StateAtCut,
    StatisticKind, SummaryTypeCapability,
};

use FreeVariableShape::*;
use MergedError::{Approximate as A, AsIfBuiltOverUnion as U, Exact as E};
use StatisticKind as S;

fn sketch(algorithm: SketchAlgorithm) -> FieldDataType {
    FieldDataType::Sketch(algorithm)
}

fn exact(kind: ExactKind) -> FieldDataType {
    FieldDataType::exact(kind)
}

/// One expected readout: what it reads, its merged error, the free variable shapes
/// its readout parameter serves, whether it adds over disjoint subsets.
fn r(
    kind: StatisticKind,
    error: MergedError,
    served: &[FreeVariableShape],
    adds: bool,
) -> ReadoutCapability {
    ReadoutCapability {
        readout: Readout::Statistic(kind),
        merged_error: error,
        readout_parameters: served.iter().copied().collect(),
        adds_over_disjoint_subsets: adds,
    }
}

fn finalized(served: &[FreeVariableShape], adds: bool) -> ReadoutCapability {
    ReadoutCapability {
        readout: Readout::FinalizedValue,
        merged_error: E,
        readout_parameters: served.iter().copied().collect(),
        adds_over_disjoint_subsets: adds,
    }
}

fn sorted(mut readouts: Vec<ReadoutCapability>) -> Vec<ReadoutCapability> {
    readouts.sort_by_key(|readout| readout.readout);
    readouts
}

/// T40. The capability map, row by row: for each summary type, whether it
/// lists its keys (R7) and each readout with its merged error, the free variable
/// shape its readout parameter absorbs (R2) and whether it adds over disjoint
/// subsets (R3). A Hydra's readouts also serve a row free variable on any
/// combination of its dimensions (the "Hydra subpopulation" readout row),
/// adding as the readout they wrap. The hashmap rows: Sum and Count add,
/// Min and Max do not ("yes for Count, Sum").
#[test]
fn each_capability_row_says_what_its_readouts_serve_and_whether_it_lists_keys() {
    use SketchAlgorithm as Alg;
    let frequency_top_k = |error| {
        vec![
            r(S::ItemFrequency, error, &[KeyValue], true),
            r(S::TopK, A, &[RowCount], false),
        ]
    };
    let univmon = vec![
        r(S::Total, E, &[], true),
        r(S::FrequencyL2, U, &[], false),
        r(S::Distinct, U, &[], false),
        r(S::FrequencyEntropy, A, &[], false),
        r(S::GSum, A, &[FrequencyMomentFunction], false),
    ];
    let kll = vec![
        r(S::Quantile, U, &[QuantileLevel], false),
        r(S::Rank, U, &[Threshold], true),
    ];
    let rows: Vec<(FieldDataType, bool, Vec<ReadoutCapability>)> = vec![
        (
            sketch(Alg::CountMinSketch),
            false,
            vec![
                r(S::ItemFrequency, U, &[KeyValue], true),
                r(S::Total, U, &[], true),
            ],
        ),
        (
            sketch(Alg::CountSketch),
            false,
            vec![r(S::ItemFrequency, U, &[KeyValue], true)],
        ),
        (
            sketch(Alg::CountSketchWithL2Norm),
            false,
            vec![
                r(S::ItemFrequency, U, &[KeyValue], true),
                r(S::FrequencyL2, U, &[], false),
            ],
        ),
        (
            sketch(Alg::CountMinSketchWithHeap),
            true,
            frequency_top_k(U),
        ),
        (sketch(Alg::CountSketchWithHeap), true, frequency_top_k(U)),
        (
            sketch(Alg::CountMinSketchWithSpaceSaving),
            true,
            frequency_top_k(U),
        ),
        (
            sketch(Alg::CountSketchWithSpaceSaving),
            true,
            frequency_top_k(U),
        ),
        (sketch(Alg::CountMinSketchFold), true, frequency_top_k(U)),
        (sketch(Alg::CountSketchFold), true, frequency_top_k(U)),
        (sketch(Alg::HLL), false, vec![r(S::Distinct, U, &[], false)]),
        (
            sketch(Alg::HLLHip),
            false,
            vec![r(S::Distinct, A, &[], false)],
        ),
        (sketch(Alg::KMV), false, vec![r(S::Distinct, U, &[], false)]),
        (sketch(Alg::KLL), false, kll.clone()),
        (sketch(Alg::KLLDynamic), false, kll),
        (
            sketch(Alg::DDSketch),
            false,
            vec![
                r(S::Quantile, U, &[QuantileLevel], false),
                r(S::QuantileInterpolated, U, &[QuantileLevel], false),
            ],
        ),
        (sketch(Alg::SpaceSaving), true, frequency_top_k(A)),
        (sketch(Alg::ElasticSketch), true, frequency_top_k(A)),
        (
            sketch(Alg::CocoSketch),
            true,
            vec![
                r(S::ItemFrequency, A, &[KeyValue], true),
                r(S::PartialKeySum, A, &[GroupKeySubset], true),
            ],
        ),
        (
            sketch(Alg::Bloom),
            false,
            vec![r(S::Membership, U, &[Membership], false)],
        ),
        (
            sketch(Alg::SetAggregator),
            true,
            vec![
                r(S::Distinct, E, &[], false),
                r(S::Membership, E, &[Membership], false),
            ],
        ),
        (sketch(Alg::UnivMon), false, univmon.clone()),
        (sketch(Alg::UnivMonTwoTier), false, univmon),
        (
            sketch(Alg::UnivMonQ),
            true,
            vec![
                r(S::ItemFrequency, U, &[KeyValue], true),
                r(S::FrequencyL2, U, &[], false),
                r(S::Distinct, A, &[], false),
                r(S::Quantile, A, &[QuantileLevel], false),
                r(S::Rank, A, &[Threshold], true),
                r(S::GSum, A, &[FrequencyMomentFunction], false),
                r(S::FrequencyEntropy, A, &[], false),
                r(S::TopK, A, &[RowCount], false),
            ],
        ),
        (
            sketch(Alg::HydraCountMinSketch),
            false,
            vec![
                r(S::ItemFrequency, U, &[KeyValue, Subpopulation], true),
                r(S::Total, U, &[Subpopulation], true),
            ],
        ),
        (
            sketch(Alg::HydraCountSketch),
            false,
            vec![r(S::ItemFrequency, U, &[KeyValue, Subpopulation], true)],
        ),
        (
            sketch(Alg::HydraKLL),
            false,
            vec![
                r(S::Quantile, U, &[QuantileLevel, Subpopulation], false),
                r(S::Rank, U, &[Threshold, Subpopulation], true),
            ],
        ),
        (
            sketch(Alg::HydraHLL),
            false,
            vec![r(S::Distinct, U, &[Subpopulation], false)],
        ),
        (
            sketch(Alg::HydraUnivMon),
            false,
            vec![
                r(S::Total, U, &[Subpopulation], true),
                r(S::Distinct, U, &[Subpopulation], false),
                r(S::FrequencyL2, U, &[Subpopulation], false),
                r(S::FrequencyEntropy, A, &[Subpopulation], false),
            ],
        ),
        (
            exact(ExactKind::Sum),
            true,
            vec![finalized(&[KeyValue, GroupKeySubset], true)],
        ),
        (
            exact(ExactKind::Count),
            true,
            vec![finalized(&[KeyValue, GroupKeySubset], true)],
        ),
        (
            exact(ExactKind::Min),
            true,
            vec![finalized(&[KeyValue, GroupKeySubset], false)],
        ),
        (
            exact(ExactKind::Max),
            true,
            vec![finalized(&[KeyValue, GroupKeySubset], false)],
        ),
    ];
    // Every non-experimental sketch row is listed once.
    let listed: BTreeSet<_> = rows
        .iter()
        .filter_map(|(summary_type, ..)| match summary_type {
            FieldDataType::Sketch(algorithm) => Some(*algorithm),
            _ => None,
        })
        .collect();
    assert_eq!(listed, SketchAlgorithm::ALL.iter().copied().collect());
    for (summary_type, lists_keys, readouts) in rows {
        assert_eq!(
            SummaryTypeCapability::lists_keys(&summary_type),
            lists_keys,
            "{summary_type:?} lists its keys"
        );
        assert_eq!(
            sorted(SummaryTypeCapability::readout_capabilities(&summary_type)),
            sorted(readouts),
            "{summary_type:?}"
        );
    }
}

/// T41. A counter's and IRate's state are read as one finalized value per
/// series, exact, and list their series ("yes, per series").
#[test]
fn a_counter_and_irate_list_their_series() {
    for kind in [ExactKind::Counter, ExactKind::IRate] {
        assert!(SummaryTypeCapability::lists_keys(&exact(kind)), "{kind:?}");
        let readouts = SummaryTypeCapability::readout_capabilities(&exact(kind));
        assert_eq!(
            readouts
                .iter()
                .map(|readout| (readout.readout, readout.merged_error))
                .collect::<Vec<_>>(),
            vec![(Readout::FinalizedValue, E)],
            "{kind:?}"
        );
    }
}

/// T42. The planner's `SketchStatistic` names the five statistics sketchlib's
/// rows list and it could not express (Rank, GSum, Membership,
/// PartialKeySum, Sample), each mapped to its `StatisticKind`, and the
/// capability rows answer them as the map says.
#[test]
fn sketch_statistic_names_every_readout_of_the_map() {
    let rank = SketchStatistic::Rank { value: 1500.0 };
    let membership = SketchStatistic::Membership {
        item: "10.0.0.1".into(),
    };
    let partial_key_sum = SketchStatistic::PartialKeySum {
        keys: vec![ColumnRef::Named("host".into())],
    };
    for (statistic, kind) in [
        (&rank, S::Rank),
        (&SketchStatistic::GSum, S::GSum),
        (&membership, S::Membership),
        (&partial_key_sum, S::PartialKeySum),
        (&SketchStatistic::Sample, S::Sample),
    ] {
        assert_eq!(statistic.kind(), kind, "{statistic:?}");
    }
    let answers = |algorithm, statistic: &SketchStatistic| {
        SummaryTypeCapability::of(&sketch(algorithm)).answers(statistic)
    };
    assert!(answers(SketchAlgorithm::KLL, &rank));
    assert!(!answers(SketchAlgorithm::DDSketch, &rank));
    assert!(answers(SketchAlgorithm::UnivMon, &SketchStatistic::GSum));
    assert!(!answers(SketchAlgorithm::HLL, &SketchStatistic::GSum));
    assert!(answers(SketchAlgorithm::Bloom, &membership));
    assert!(!answers(SketchAlgorithm::HLL, &membership));
    assert!(answers(SketchAlgorithm::CocoSketch, &partial_key_sum));
    assert!(!answers(SketchAlgorithm::CountMinSketch, &partial_key_sum));
}

fn state(
    summary_type: FieldDataType,
    partition_columns: &[&str],
    item_columns: &[&str],
    value_column: Option<&str>,
) -> StateAtCut {
    StateAtCut {
        summary_type,
        partition_columns: partition_columns.iter().map(|c| c.to_string()).collect(),
        item_columns: item_columns.iter().map(|c| c.to_string()).collect(),
        value_column: value_column.map(str::to_string),
    }
}

fn free_variable(id: &str, shape: FreeVariableShape, columns: &[&str]) -> FreeVariableRead {
    FreeVariableRead {
        free_variable: FreeVariableId::new(id),
        shape,
        columns: columns.iter().map(|c| c.to_string()).collect(),
    }
}

fn columns(columns: &[&str]) -> BTreeSet<String> {
    columns.iter().map(|c| c.to_string()).collect()
}

fn ids(ids: &[&str]) -> BTreeSet<FreeVariableId> {
    ids.iter().map(|id| FreeVariableId::new(*id)).collect()
}

/// (case, state, free variables, absorbed, lists its keys after the free variables, the
/// served group's keys).
type LegalityRow = (
    &'static str,
    StateAtCut,
    Vec<FreeVariableRead>,
    &'static [&'static str],
    Option<bool>,
    &'static [&'static str],
);

/// T43. The legal and illegal (state, free variable) pairs: which free variables a state at a cut
/// serves for every value of their domain ([`absorbed_free_variables`]), and
/// whether it still lists the keys a `GROUP BY` above it outputs
/// ([`lists_keys_after`], R7). `absorbed_free_variables` is the capability
/// check: a free variable it does not serve keeps the candidate at query time.
///
/// The triage rows are the design's candidates C1 to C12 for
/// `SELECT user, count(*) FROM auth WHERE host IN $Y AND ts > now() - 10m
/// GROUP BY user ORDER BY count(*) DESC LIMIT $k`, with `Y` = `host IN $Y`
/// and `k` = `LIMIT $k` where the candidate's readout absorbs it (R2).
#[test]
fn a_state_serves_only_the_free_variables_its_row_absorbs() {
    use SketchAlgorithm as Alg;
    let y = || free_variable("triage.Y", KeyValue, &["host"]);
    let k = || free_variable("triage.k", RowCount, &[]);
    let t = || free_variable("thr.T", Threshold, &["bytes"]);
    let count_hashmap = exact(ExactKind::Count);
    // (case, state, free variables, served, lists its keys after the free variables)
    let rows: Vec<LegalityRow> = vec![
        // Threshold free variables: served by a Rank readout over the threshold's
        // own column (open question 3, decided 12-14).
        (
            "KLL over bytes serves bytes > $T",
            state(sketch(Alg::KLL), &[], &[], Some("bytes")),
            vec![t()],
            &["thr.T"],
            None,
            &[],
        ),
        (
            "DDSketch over bytes does not serve bytes > $T",
            state(sketch(Alg::DDSketch), &[], &[], Some("bytes")),
            vec![t()],
            &[],
            None,
            &[],
        ),
        (
            "count(DISTINCT user) WHERE bytes > $T: an HLL over user does not",
            state(sketch(Alg::HLL), &[], &["user"], None),
            vec![t()],
            &[],
            None,
            &[],
        ),
        // C1: hashmap (host, user) -> count; Y by key selection (R4).
        (
            "C1 hashmap keyed by (host, user)",
            state(count_hashmap.clone(), &["host", "user"], &[], None),
            vec![y()],
            &["triage.Y"],
            Some(true),
            &["user"],
        ),
        // C2 to C5: a heap summary over user, one per host; Y by key
        // selection with a merge (R4), k by the TopK readout (R2).
        (
            "C2 Count-Min with heap over user, per host",
            state(
                sketch(Alg::CountMinSketchWithHeap),
                &["host"],
                &["user"],
                None,
            ),
            vec![y(), k()],
            &["triage.Y", "triage.k"],
            Some(true),
            &["user"],
        ),
        (
            "C3 Count Sketch with heap over user, per host",
            state(sketch(Alg::CountSketchWithHeap), &["host"], &["user"], None),
            vec![y(), k()],
            &["triage.Y", "triage.k"],
            Some(true),
            &["user"],
        ),
        (
            "C4 SpaceSaving over user, per host",
            state(sketch(Alg::SpaceSaving), &["host"], &["user"], None),
            vec![y(), k()],
            &["triage.Y", "triage.k"],
            Some(true),
            &["user"],
        ),
        (
            "C4 Elastic over user, per host",
            state(sketch(Alg::ElasticSketch), &["host"], &["user"], None),
            vec![y(), k()],
            &["triage.Y", "triage.k"],
            Some(true),
            &["user"],
        ),
        (
            "C5 UnivMonQ over user, per host",
            state(sketch(Alg::UnivMonQ), &["host"], &["user"], None),
            vec![y(), k()],
            &["triage.Y", "triage.k"],
            Some(true),
            &["user"],
        ),
        // C6 / C11: plain Count-Min over user per host serves Y, but lists
        // no key: alone it is not legal for a GROUP BY that lists users.
        (
            "C11 plain Count-Min over user, per host",
            state(sketch(Alg::CountMinSketch), &["host"], &["user"], None),
            vec![y()],
            &["triage.Y"],
            Some(false),
            &["user"],
        ),
        // C7: one plain Count-Min over (host, user): Y by ItemFrequency
        // per y summed (R3); keys need an exact key set (R7).
        (
            "C7 plain Count-Min over (host, user)",
            state(sketch(Alg::CountMinSketch), &[], &["host", "user"], None),
            vec![y()],
            &["triage.Y"],
            Some(false),
            &["user"],
        ),
        // C8: Hydra Count-Min, dimension host, item user: Y by the
        // subpopulation readout (R3); no key listing.
        (
            "C8 Hydra Count-Min, dimension host, item user",
            state(sketch(Alg::HydraCountMinSketch), &["host"], &["user"], None),
            vec![y()],
            &["triage.Y"],
            Some(false),
            &["user"],
        ),
        // C9 as sketchlib's pinned row says today: Hydra UnivMon has no
        // TopK readout, so k is not served and no key is listed.
        (
            "C9 Hydra UnivMon, dimension host, today",
            state(sketch(Alg::HydraUnivMon), &["host"], &["user"], None),
            vec![y(), k()],
            &["triage.Y"],
            Some(false),
            &["user"],
        ),
        // C12: HLL over user, global: host is neither a partition nor an
        // item column, so nothing serves Y.
        (
            "C12 HLL over user",
            state(sketch(Alg::HLL), &[], &["user"], None),
            vec![y()],
            &[],
            None,
            &["user"],
        ),
        (
            "C12 KLL over user",
            state(sketch(Alg::KLL), &[], &[], Some("user")),
            vec![y()],
            &[],
            None,
            &["user"],
        ),
        // Operator free variables served by a readout parameter (R2).
        (
            "a quantile level: KLL",
            state(sketch(Alg::KLL), &[], &[], Some("bytes")),
            vec![free_variable("q.c0", QuantileLevel, &[])],
            &["q.c0"],
            None,
            &[],
        ),
        (
            "a quantile level: DDSketch",
            state(sketch(Alg::DDSketch), &[], &[], Some("bytes")),
            vec![free_variable("q.c0", QuantileLevel, &[])],
            &["q.c0"],
            None,
            &[],
        ),
        (
            "q4's aggregate function: one UnivMon over dst",
            state(sketch(Alg::UnivMon), &["host"], &["dst"], None),
            vec![free_variable("q4.c0", FrequencyMomentFunction, &[])],
            &["q4.c0"],
            None,
            &[],
        ),
        (
            "q4's aggregate function: an HLL over dst does not",
            state(sketch(Alg::HLL), &["host"], &["dst"], None),
            vec![free_variable("q4.c0", FrequencyMomentFunction, &[])],
            &[],
            None,
            &[],
        ),
        (
            "LIMIT $k: a plain Count-Min does not",
            state(sketch(Alg::CountMinSketch), &[], &["host"], None),
            vec![k()],
            &[],
            None,
            &[],
        ),
        (
            // A Bloom filter's false positives are not matched to a target:
            // only an exact set absorbs an existence free variable.
            "an existence free variable: a Bloom filter does not",
            state(sketch(Alg::Bloom), &[], &["host"], None),
            vec![free_variable("x.H", Membership, &["host"])],
            &[],
            None,
            &[],
        ),
        (
            "an existence free variable: a set (SetAggregator)",
            state(sketch(Alg::SetAggregator), &[], &["host"], None),
            vec![free_variable("x.H", Membership, &["host"])],
            &["x.H"],
            None,
            &[],
        ),
        (
            "an existence free variable: HLL does not",
            state(sketch(Alg::HLL), &[], &["host"], None),
            vec![free_variable("x.H", Membership, &["host"])],
            &[],
            None,
            &[],
        ),
        (
            "a group-key free variable: CocoSketch",
            state(sketch(Alg::CocoSketch), &[], &["region", "service"], None),
            vec![free_variable(
                "g.c0",
                GroupKeySubset,
                &["region", "service"],
            )],
            &["g.c0"],
            None,
            &[],
        ),
        (
            "a group-key free variable: hashmap rolled up (R6)",
            state(count_hashmap.clone(), &["region", "service"], &[], None),
            vec![free_variable(
                "g.c0",
                GroupKeySubset,
                &["region", "service"],
            )],
            &["g.c0"],
            None,
            &[],
        ),
        // Window ranges: a pane chain of a state that merges in time (R5).
        (
            "a window range: KLL merges its panes",
            state(sketch(Alg::KLL), &[], &[], Some("bytes")),
            vec![free_variable("q5.c0", WindowRange, &[])],
            &["q5.c0"],
            None,
            &[],
        ),
        (
            "a window range: HLLHip has no merge",
            state(sketch(Alg::HLLHip), &[], &["user"], None),
            vec![free_variable("q5.c0", WindowRange, &[])],
            &[],
            None,
            &[],
        ),
        (
            "a window range: a counter merges consecutive windows",
            state(exact(ExactKind::Counter), &["instance"], &[], None),
            vec![free_variable("q5.c0", WindowRange, &[])],
            &["q5.c0"],
            None,
            &[],
        ),
        (
            "a window range: IRate does not merge",
            state(exact(ExactKind::IRate), &["instance"], &[], None),
            vec![free_variable("q5.c0", WindowRange, &[])],
            &[],
            None,
            &[],
        ),
        // Exact computations and keys outside the state.
        (
            "an exact computation serves no free variable",
            state(FieldDataType::Plain(DataType::Int64), &["host"], &[], None),
            vec![y()],
            &[],
            None,
            &[],
        ),
        (
            "a hashmap keyed by user does not serve host IN $Y",
            state(count_hashmap, &["user"], &[], None),
            vec![y()],
            &[],
            None,
            &[],
        ),
        (
            "Hydra KLL, dimension host: Y and q per subpopulation",
            state(sketch(Alg::HydraKLL), &["host"], &[], Some("bytes")),
            vec![y(), free_variable("q.c0", QuantileLevel, &[])],
            &["triage.Y", "q.c0"],
            None,
            &[],
        ),
        // R4 needs a state that merges groups: a counter merges only
        // consecutive windows of one series.
        (
            "a counter per instance does not merge instances into other groups",
            state(exact(ExactKind::Counter), &["instance"], &[], None),
            vec![free_variable("x.I", KeyValue, &["instance"])],
            &[],
            None,
            &[],
        ),
        // R4 needs no merge when the free variable's columns are the group's keys:
        // `rate(..) WHERE instance IN $Y GROUP BY instance`.
        (
            "a counter per instance serves instance IN $Y grouped by instance",
            state(exact(ExactKind::Counter), &["instance"], &[], None),
            vec![free_variable("x.I", KeyValue, &["instance"])],
            &["x.I"],
            None,
            &["instance"],
        ),
        // R6: a state that merges groups rolls up to any key subset.
        (
            "a group-key free variable: HLL per (region, service) rolled up",
            state(sketch(Alg::HLL), &["region", "service"], &["user"], None),
            vec![free_variable(
                "g.c0",
                GroupKeySubset,
                &["region", "service"],
            )],
            &["g.c0"],
            None,
            &[],
        ),
    ];
    for (case, state, free_variables, served, lists, group) in rows {
        assert_eq!(
            absorbed_free_variables(&state, &columns(group), &free_variables, None),
            ids(served),
            "{case}"
        );
        if let Some(lists) = lists {
            assert_eq!(
                lists_keys_after(&state, &free_variables),
                lists,
                "{case}: lists keys"
            );
        }
    }
}

/// T44. C10: one global Count-Min with heap over (host, user) is not legal
/// for q2's `GROUP BY user` over the hosts in `$Y`, by R7: after `Y` selects
/// rows by an item column, the heap does not list the subset's user keys (a
/// heavy user within `$Y` need not be in the global heap), and its TopK
/// readout does not absorb `k`.
#[test]
fn a_global_heap_cannot_list_the_keys_of_a_free_variable_subset() {
    let state = state(
        sketch(SketchAlgorithm::CountMinSketchWithHeap),
        &[],
        &["host", "user"],
        None,
    );
    let free_variables = [
        free_variable("triage.Y", KeyValue, &["host"]),
        free_variable("triage.k", RowCount, &[]),
    ];
    assert!(
        !absorbed_free_variables(&state, &columns(&["user"]), &free_variables, None)
            .contains(&FreeVariableId::new("triage.k"))
    );
    assert!(!lists_keys_after(&state, &free_variables));
    // Without `Y` the same heap lists its keys and serves `k`.
    assert_eq!(
        absorbed_free_variables(&state, &columns(&["user"]), &free_variables[1..], None),
        ids(&["triage.k"])
    );
    assert!(lists_keys_after(&state, &free_variables[1..]));
}

/// T46. The capability check matches the target's accuracy metric
/// (design, open question 3): KLL's rank readout absorbs a threshold under
/// an absolute or rank target, not a relative one; KLL's quantile absorbs a
/// quantile level under a rank target only, DDSketch's under a relative
/// target only; an exact hashmap absorbs its key free variable under any target.
/// UnivMon's entropy bounds an absolute error, not a relative one; a Bloom
/// filter's membership bounds none, a set's every metric.
#[test]
fn an_absorbing_readout_must_bound_the_target_metric() {
    use asap_types::accuracy::AccuracyMetric;
    let kll = state(sketch(SketchAlgorithm::KLL), &[], &[], Some("bytes"));
    let ddsketch = state(sketch(SketchAlgorithm::DDSketch), &[], &[], Some("bytes"));
    let hashmap = state(exact(ExactKind::Count), &["host", "user"], &[], None);
    let t = [free_variable("thr.T", Threshold, &["bytes"])];
    let q = [free_variable("q.c0", QuantileLevel, &[])];
    let y = [free_variable("triage.Y", KeyValue, &["host"])];
    let readout = |summary_type: &FieldDataType, kind: StatisticKind| {
        SummaryTypeCapability::readout_capabilities(summary_type)
            .into_iter()
            .find(|readout| readout.readout == Readout::Statistic(kind))
            .expect("the row lists the readout")
    };
    // UnivMon's entropy error is additive in bits: absolute, not relative.
    let univmon = sketch(SketchAlgorithm::UnivMon);
    let entropy = readout(&univmon, S::FrequencyEntropy);
    assert!(entropy.bounds_metric(&univmon, &AccuracyMetric::ABSOLUTE));
    assert!(!entropy.bounds_metric(&univmon, &AccuracyMetric::Relative));
    // A Bloom filter's membership bounds no metric; a set's is exact.
    let bloom = sketch(SketchAlgorithm::Bloom);
    for metric in [
        AccuracyMetric::ABSOLUTE,
        AccuracyMetric::Relative,
        AccuracyMetric::Rank,
    ] {
        assert!(!readout(&bloom, S::Membership).bounds_metric(&bloom, &metric));
    }
    let set = sketch(SketchAlgorithm::SetAggregator);
    assert!(readout(&set, S::Membership).bounds_metric(&set, &AccuracyMetric::Relative));
    let check = |case: &str,
                 state: &StateAtCut,
                 free_variables: &[FreeVariableRead],
                 metric: AccuracyMetric,
                 absorbed: &[&str]| {
        assert_eq!(
            absorbed_free_variables(state, &BTreeSet::new(), free_variables, Some(&metric)),
            ids(absorbed),
            "{case}"
        );
    };
    check(
        "KLL threshold, absolute",
        &kll,
        &t,
        AccuracyMetric::ABSOLUTE,
        &["thr.T"],
    );
    check(
        "KLL threshold, rank",
        &kll,
        &t,
        AccuracyMetric::Rank,
        &["thr.T"],
    );
    check(
        "KLL threshold, relative",
        &kll,
        &t,
        AccuracyMetric::Relative,
        &[],
    );
    check(
        "KLL quantile level, rank",
        &kll,
        &q,
        AccuracyMetric::Rank,
        &["q.c0"],
    );
    check(
        "KLL quantile level, relative",
        &kll,
        &q,
        AccuracyMetric::Relative,
        &[],
    );
    check(
        "DDSketch quantile level, relative",
        &ddsketch,
        &q,
        AccuracyMetric::Relative,
        &["q.c0"],
    );
    check(
        "DDSketch quantile level, rank",
        &ddsketch,
        &q,
        AccuracyMetric::Rank,
        &[],
    );
    check(
        "hashmap key, relative",
        &hashmap,
        &y,
        AccuracyMetric::Relative,
        &["triage.Y"],
    );
}
