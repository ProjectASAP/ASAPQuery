//! Holes in types and the workload (tests T1, T2, T6 to T10 of the holes
//! test plan): the serialized form of `Slot`, and the hole table a
//! workload declares. Expected values are written from the design and the
//! test plan, not computed by the code under test.

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::time::Duration;

use asap_types::canonical_form::{canonical_hash, FloatBits};
use asap_types::ir::operator::arguments::Reduction;
use asap_types::ir::operator::AggIntent;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{HoleId, Slot};
use std::rc::Rc;

use asap_types::ir::operator::arguments::{JoinKind, Source};
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::{
    ExprSemantics, NonASAPOp, Operator, OperatorNode, Predicate, QueryRoot, ScalarExpr,
};
use asap_types::test_support::holes::hole_relation;
use asap_types::workload::parsed_workload::ParsedWorkload;
use asap_types::workload::{
    Hole, HoleDomain, HoleSource, HoleValue, PlanningWorkload, Predictability, Query,
    QueryDependency, QueryRequirements, RepeatedDemand, RepeatingEntry, RepetitionInterval,
    TimestampMs, WeightedValue, WorkloadError,
};
use serde::Serialize;
use serde_json::{json, Value};

fn hash_of<T: Serialize + ?Sized>(value: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    canonical_hash(value, FloatBits::SignedZeros, &mut hasher);
    hasher.finish()
}

/// T1. `Slot::Value(v)` serializes byte for byte like `v`, and hashes alike
/// (invariant I3, ambiguity A4): every IR without holes keeps its JSON and
/// its memo. The node fixture is today's JSON of a 5-minute `TimeRange`'s
/// range field, `{"secs":300,"nanos":0}`.
#[test]
fn a_slot_value_serializes_as_the_bare_value() {
    fn same<T: Serialize + Clone>(value: T) {
        let bare = serde_json::to_string(&value).unwrap();
        let slot = serde_json::to_string(&Slot::Value(value.clone())).unwrap();
        assert_eq!(slot, bare);
        assert_eq!(hash_of(&Slot::Value(value.clone())), hash_of(&value));
    }
    assert_eq!(
        serde_json::to_string(&Slot::Value(Duration::from_secs(300))).unwrap(),
        r#"{"secs":300,"nanos":0}"#
    );
    same(Duration::from_secs(300));
    same(0.99_f64);
    same(10_usize);
    same(Some(3_usize));
    same(Reduction::<usize>::PerEntity);
    same(AggIntent::<usize>::Count);
    same(AggIntent::<usize>::TopK { k: Slot::Value(10) });
}

/// T2. `Slot::Hole(id)` is `{"hole": "<id>"}` both ways; an object with any
/// other key is no hole and, for a `T` that is no such object, refused
/// (A4).
#[test]
fn a_slot_hole_round_trips_as_a_hole_object() {
    let hole: Slot<Duration> = Slot::Hole(HoleId::new("triage.Y"));
    assert_eq!(
        serde_json::to_value(&hole).unwrap(),
        json!({"hole": "triage.Y"})
    );
    let read: Slot<Duration> = serde_json::from_value(json!({"hole": "triage.Y"})).unwrap();
    assert_eq!(read, hole);
    let value: Slot<Duration> = serde_json::from_value(json!({"secs": 300, "nanos": 0})).unwrap();
    assert_eq!(value, Slot::Value(Duration::from_secs(300)));
    for refused in [
        json!({"hole": "triage.Y", "extra": 1}),
        json!({"holes": "triage.Y"}),
        json!({"hole": 3}),
    ] {
        assert!(
            serde_json::from_value::<Slot<Duration>>(refused.clone()).is_err(),
            "{refused}"
        );
    }
    let usize_hole: Slot<usize> = serde_json::from_value(json!({"hole": "q.c0"})).unwrap();
    assert_eq!(usize_hole, Slot::Hole(HoleId::new("q.c0")));
}

/// One repeating SQL entry every 10 s, as a JSON object.
fn entry_json(sql: &str) -> Value {
    serde_json::to_value(RepeatingEntry {
        query: Query(sql.into()),
        demand: RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(10_000),
            evaluation_phase: TimestampMs(0),
            requested_fraction: None,
            exclusive_choice: None,
            alternative_index: None,
        },
        requirements: QueryRequirements::default(),
        predictability: Predictability::Predictable { known_at: None },
        range_evaluation: None,
    })
    .unwrap()
}

/// A SQL workload of two repeating entries (the binder of `$Y`, then its
/// reader) declaring `holes` in its table; no `holes` key when `None`.
fn workload_json(holes: Option<&[Hole]>) -> Value {
    let mut query_workload = json!({
        "language": {"sql": "datafusion_sql"},
        "query_batch": null,
        "repeating_queries": [entry_json(BINDER), entry_json(READER)],
    });
    if let Some(holes) = holes {
        query_workload["holes"] = serde_json::to_value(holes).unwrap();
    }
    json!({"query_workload": query_workload, "data_workload": null})
}

fn workload(holes: &[Hole]) -> PlanningWorkload {
    serde_json::from_value(workload_json(Some(holes))).expect("the workload carries a hole table")
}

fn host_schema() -> Schema {
    Schema::new(vec![Field::plain("host", DataType::Utf8, false)])
}

/// `$Y`: up to `max` hosts, bound by query 0's column 1.
fn y(max: u64) -> Hole {
    Hole {
        id: HoleId::new("triage.Y"),
        domain: HoleDomain::Relation {
            schema: host_schema(),
            max_rows: max,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: HoleSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    }
}

/// A window choice of `alternatives` (seconds, probability).
fn window_choice(alternatives: &[(u64, f64)]) -> Hole {
    Hole {
        id: HoleId::new("q5.c0"),
        domain: HoleDomain::Choice {
            alternatives: alternatives
                .iter()
                .map(|&(secs, probability)| WeightedValue {
                    value: HoleValue::WindowRange(Duration::from_secs(secs)),
                    probability,
                })
                .collect(),
        },
        bound_by: HoleSource::Asker,
    }
}

const BINDER: &str = "SELECT host, count(*) AS c FROM flows GROUP BY host ORDER BY c DESC LIMIT 3";
const READER: &str = "SELECT user, count(*) FROM auth WHERE host IN $Y GROUP BY user";

/// `(ts, host, user)`.
fn table_schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
            Field::plain("user", DataType::Utf8, false),
        ],
        0,
        vec![],
    )
}

fn scan(table: &str) -> Rc<OperatorNode> {
    Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Scan {
            source: Source::Table {
                table_ref: table.into(),
            },
            predicates: vec![],
            schema: table_schema(),
        }))
        .unwrap(),
    )
}

/// `table ⋉ hole on host`.
fn reads(table: &str, hole: &str) -> QueryRoot {
    QueryRoot::Operator(Rc::new(
        OperatorNode::new(Operator::NonASAP(NonASAPOp::Join {
            kind: JoinKind::Semi,
            pred: Predicate(ScalarExpr::Compare {
                left: Box::new(ScalarExpr::Column(1)),
                op: CompareOpKind::Eq,
                right: Box::new(ScalarExpr::Column(3)),
                semantics: ExprSemantics::Sql,
            }),
            left: scan(table),
            right: hole_relation(hole, &host_schema()),
        }))
        .unwrap(),
    ))
}

/// The two-query workload over `roots` (binder, reader), declaring `holes`.
fn parsed(holes: &[Hole], roots: Vec<QueryRoot>) -> ParsedWorkload {
    ParsedWorkload::from_roots(workload(holes), roots).unwrap()
}

/// The binder of `$Y` (query 0) and its reader (query 1).
fn triage_roots() -> Vec<QueryRoot> {
    vec![
        QueryRoot::Operator(scan("flows")),
        reads("auth", "triage.Y"),
    ]
}

/// T6. A workload without a hole table reads and writes back without the
/// key (I3, I8); a hole table round-trips; an entry declares no hole of
/// its own (a declaration is the workload's, once).
#[test]
fn a_workload_without_holes_reads_and_writes_as_before() {
    let old = workload_json(None);
    let read: PlanningWorkload = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(serde_json::to_value(&read).unwrap(), old);

    let with = workload_json(Some(&[y(3)]));
    let read: PlanningWorkload =
        serde_json::from_value(with.clone()).expect("the workload carries a hole table");
    assert_eq!(serde_json::to_value(&read).unwrap(), with);
    assert_eq!(read.query_workload.holes, vec![y(3)]);

    let mut entry = entry_json(READER);
    entry["holes"] = serde_json::to_value([y(3)]).unwrap();
    assert!(serde_json::from_value::<RepeatingEntry>(entry).is_err());
}

/// T7. An upstream must come before its reader (A8): query 0 reading a hole
/// bound by query 1, or by itself, is refused.
#[test]
fn an_upstream_must_precede_its_reader() {
    for upstream in [1, 0] {
        let mut hole = y(3);
        hole.bound_by = HoleSource::Upstream {
            query_index: upstream,
            output_positions: vec![1],
        };
        let roots = vec![
            reads("auth", "triage.Y"),
            QueryRoot::Operator(scan("flows")),
        ];
        let result = parsed(&[hole], roots).validate();
        assert!(
            matches!(
                result,
                Err(WorkloadError::HoleUpstreamNotBefore {
                    query_index: 0,
                    upstream_query_index,
                    ..
                }) if upstream_query_index == upstream
            ),
            "upstream {upstream}: {result:?}"
        );
    }
    assert_eq!(parsed(&[y(3)], triage_roots()).validate(), Ok(()));
}

/// T8. Each hole a query reads is declared once in the table, and each
/// declared hole is read (I6): a second declaration of one id, a hole no
/// declaration names (by an operator or a scalar root), and a declaration
/// no query reads are refused; two readers of one declared hole are valid.
#[test]
fn each_hole_is_declared_once_and_read() {
    let twice = workload(&[y(3), y(10)]);
    assert_eq!(
        twice.validate(),
        Err(WorkloadError::HoleDeclaredTwice {
            hole: "triage.Y".into()
        })
    );
    assert_eq!(
        parsed(&[], triage_roots()).validate(),
        Err(WorkloadError::UndeclaredHole {
            hole: "triage.Y".into(),
            query_index: 1
        })
    );
    let scalar_reader = QueryRoot::Scalar(ScalarExpr::ScalarSubquery(
        match reads("auth", "triage.Y") {
            QueryRoot::Operator(node) => node,
            QueryRoot::Scalar(_) => unreachable!(),
        },
    ));
    assert_eq!(
        parsed(&[], vec![QueryRoot::Operator(scan("flows")), scalar_reader]).validate(),
        Err(WorkloadError::UndeclaredHole {
            hole: "triage.Y".into(),
            query_index: 1
        })
    );
    let two_readers = ParsedWorkload::from_roots(
        serde_json::from_value(json!({
            "query_workload": {
                "language": {"sql": "datafusion_sql"},
                "query_batch": null,
                "repeating_queries": [entry_json(BINDER), entry_json(READER), entry_json(READER)],
                "holes": [y(3)],
            },
            "data_workload": null,
        }))
        .unwrap(),
        vec![
            QueryRoot::Operator(scan("flows")),
            reads("auth", "triage.Y"),
            reads("flows", "triage.Y"),
        ],
    )
    .unwrap();
    assert_eq!(two_readers.validate(), Ok(()));
    let unread = Hole {
        id: HoleId::new("triage.Z"),
        ..y(3)
    };
    assert_eq!(
        parsed(&[y(3), unread], triage_roots()).validate(),
        Err(WorkloadError::UnreadHole {
            hole: "triage.Z".into()
        })
    );
}

fn invalid_domain(hole: Hole) -> bool {
    matches!(
        workload(&[hole]).validate(),
        Err(WorkloadError::InvalidHoleDomain { .. })
    )
}

/// T9. A choice's probabilities are each in (0, 1] and add to 1, it has at
/// least one alternative, and no value twice.
#[test]
fn an_invalid_choice_domain_is_refused() {
    for alternatives in [
        vec![(300, 0.6), (3600, 0.6)],
        vec![],
        vec![(300, 0.0)],
        vec![(300, 0.5), (300, 0.5)],
    ] {
        assert!(
            invalid_domain(window_choice(&alternatives)),
            "{alternatives:?}"
        );
    }
    assert!(!invalid_domain(window_choice(&[(300, 0.6), (3600, 0.4)])));
}

/// T10. A relation's row bound is at least 1 and at least its expected size,
/// and an upstream binds one output position per relation column.
#[test]
fn an_invalid_relation_domain_is_refused() {
    let with = |max: u64, expected: Option<u64>, positions: Vec<usize>| Hole {
        domain: HoleDomain::Relation {
            schema: host_schema(),
            max_rows: max,
            expected_rows: expected,
            holds_heaviest_values: false,
        },
        bound_by: HoleSource::Upstream {
            query_index: 0,
            output_positions: positions,
        },
        ..y(3)
    };
    assert!(invalid_domain(with(0, None, vec![1])));
    assert!(invalid_domain(with(3, Some(5), vec![1])));
    assert!(invalid_domain(with(3, None, vec![0, 1])));
    assert!(!invalid_domain(with(3, Some(2), vec![1])));
}

/// T57. A quantile level is in [0, 1], as a literal one is (0 reads the
/// minimum, 1 the maximum): a choice with a level of 1.5, or of -0.1, is
/// refused; one of 0, 0.5 and 1 is not.
#[test]
fn a_quantile_level_outside_the_unit_interval_is_an_invalid_domain() {
    let levels = |levels: &[f64]| Hole {
        id: HoleId::new("q6.c0"),
        domain: HoleDomain::Choice {
            alternatives: levels
                .iter()
                .map(|&q| WeightedValue {
                    value: HoleValue::QuantileLevel(q),
                    probability: 1.0 / levels.len() as f64,
                })
                .collect(),
        },
        bound_by: HoleSource::Asker,
    };
    assert!(invalid_domain(levels(&[0.5, 1.5])));
    assert!(invalid_domain(levels(&[-0.1, 0.5])));
    assert!(!invalid_domain(levels(&[0.0, 0.5, 1.0])));
}

/// The three-query workload over `roots` (binder of `$Y`, its reader
/// binding `$U`, the reader of `$U`), declaring `holes`.
fn parsed_chain(holes: &[Hole], roots: Vec<QueryRoot>) -> ParsedWorkload {
    let mut json = workload_json(Some(holes));
    json["query_workload"]["repeating_queries"]
        .as_array_mut()
        .unwrap()
        .push(entry_json(READER));
    ParsedWorkload::from_roots(serde_json::from_value(json).unwrap(), roots).unwrap()
}

/// A query starts after the query binding a hole it reads: q1 binding
/// `$Y` and q2 reading it give (0, 1); a chain q1 → q2 → q3 (`$Y`, then
/// `$U` bound by q2) gives (0, 1) and (1, 2); a hole the asker binds gives
/// none.
#[test]
fn dependencies_follow_the_holes_their_queries_read() {
    let dependency = |upstream, dependent| QueryDependency {
        upstream,
        dependent,
    };
    assert_eq!(
        parsed(&[y(3)], triage_roots()).query_dependencies(),
        vec![dependency(0, 1)]
    );
    let u = Hole {
        id: HoleId::new("triage.U"),
        bound_by: HoleSource::Upstream {
            query_index: 1,
            output_positions: vec![1],
        },
        ..y(20)
    };
    let chain = parsed_chain(
        &[y(3), u],
        vec![
            QueryRoot::Operator(scan("flows")),
            reads("auth", "triage.Y"),
            reads("flows", "triage.U"),
        ],
    );
    assert_eq!(
        chain.query_dependencies(),
        vec![dependency(0, 1), dependency(1, 2)]
    );
    let asked = Hole {
        bound_by: HoleSource::Asker,
        ..y(1)
    };
    assert_eq!(
        parsed(&[asked], triage_roots()).query_dependencies(),
        vec![]
    );
}
