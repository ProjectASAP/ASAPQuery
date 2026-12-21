//! Free variables in types and the workload (tests T1, T2, T6 to T10 of the free variables
//! test plan): the serialized form of `Slot`, and the free variable table a
//! workload declares. Expected values are written from the design and the
//! test plan, not computed by the code under test.

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::time::Duration;

use asap_types::canonical_form::{canonical_hash, FloatBits};
use asap_types::ir::operator::arguments::Reduction;
use asap_types::ir::operator::AggIntent;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{FreeVariableId, Slot};
use std::rc::Rc;

use asap_types::ir::operator::arguments::{JoinKind, Source};
use asap_types::ir::scalar::expr_ir::CompareOpKind;
use asap_types::ir::{
    ExprSemantics, NonASAPOp, Operator, OperatorNode, Predicate, QueryRoot, ScalarExpr,
};
use asap_types::test_support::free_variables::free_variable_relation;
use asap_types::workload::parsed_workload::ParsedWorkload;
use asap_types::workload::{
    FreeVariable, FreeVariableDomain, FreeVariableSource, FreeVariableValue, PlanningWorkload,
    Predictability, Query, QueryDependency, QueryRequirements, RepeatedDemand, RepeatingEntry,
    RepetitionInterval, TimestampMs, WeightedValue, WorkloadError,
};
use serde::Serialize;
use serde_json::{json, Value};

fn hash_of<T: Serialize + ?Sized>(value: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    canonical_hash(value, FloatBits::SignedZeros, &mut hasher);
    hasher.finish()
}

/// T1. `Slot::Value(v)` serializes byte for byte like `v`, and hashes alike
/// (invariant I3, ambiguity A4): every IR without free variables keeps its JSON and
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

/// T2. `Slot::FreeVariable(id)` is `{"free_variable": "<id>"}` both ways; an object with any
/// other key is no free variable and, for a `T` that is no such object, refused
/// (A4).
#[test]
fn a_slot_free_variable_round_trips_as_a_free_variable_object() {
    let free_variable: Slot<Duration> = Slot::FreeVariable(FreeVariableId::new("triage.Y"));
    assert_eq!(
        serde_json::to_value(&free_variable).unwrap(),
        json!({"free_variable": "triage.Y"})
    );
    let read: Slot<Duration> =
        serde_json::from_value(json!({"free_variable": "triage.Y"})).unwrap();
    assert_eq!(read, free_variable);
    let value: Slot<Duration> = serde_json::from_value(json!({"secs": 300, "nanos": 0})).unwrap();
    assert_eq!(value, Slot::Value(Duration::from_secs(300)));
    for refused in [
        json!({"free_variable": "triage.Y", "extra": 1}),
        json!({"free_variables": "triage.Y"}),
        json!({"free_variable": 3}),
    ] {
        assert!(
            serde_json::from_value::<Slot<Duration>>(refused.clone()).is_err(),
            "{refused}"
        );
    }
    let usize_free_variable: Slot<usize> =
        serde_json::from_value(json!({"free_variable": "q.c0"})).unwrap();
    assert_eq!(
        usize_free_variable,
        Slot::FreeVariable(FreeVariableId::new("q.c0"))
    );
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
/// reader) declaring `free_variables` in its table; no `free_variables` key when `None`.
fn workload_json(free_variables: Option<&[FreeVariable]>) -> Value {
    let mut query_workload = json!({
        "language": {"sql": "datafusion_sql"},
        "query_batch": null,
        "repeating_queries": [entry_json(BINDER), entry_json(READER)],
    });
    if let Some(free_variables) = free_variables {
        query_workload["free_variables"] = serde_json::to_value(free_variables).unwrap();
    }
    json!({"query_workload": query_workload, "data_workload": null})
}

fn workload(free_variables: &[FreeVariable]) -> PlanningWorkload {
    serde_json::from_value(workload_json(Some(free_variables)))
        .expect("the workload carries a free variable table")
}

fn host_schema() -> Schema {
    Schema::new(vec![Field::plain("host", DataType::Utf8, false)])
}

/// `$Y`: up to `max` hosts, bound by query 0's column 1.
fn y(max: u64) -> FreeVariable {
    FreeVariable {
        id: FreeVariableId::new("triage.Y"),
        domain: FreeVariableDomain::Relation {
            schema: host_schema(),
            max_rows: max,
            expected_rows: None,
            holds_heaviest_values: false,
        },
        bound_by: FreeVariableSource::Upstream {
            query_index: 0,
            output_positions: vec![1],
        },
    }
}

/// A window choice of `alternatives` (seconds, probability).
fn window_choice(alternatives: &[(u64, f64)]) -> FreeVariable {
    FreeVariable {
        id: FreeVariableId::new("q5.c0"),
        domain: FreeVariableDomain::Choice {
            alternatives: alternatives
                .iter()
                .map(|&(secs, probability)| WeightedValue {
                    value: FreeVariableValue::WindowRange(Duration::from_secs(secs)),
                    probability,
                })
                .collect(),
        },
        bound_by: FreeVariableSource::Asker,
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

/// `table ⋉ free_variable on host`.
fn reads(table: &str, free_variable: &str) -> QueryRoot {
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
            right: free_variable_relation(free_variable, &host_schema()),
        }))
        .unwrap(),
    ))
}

/// The two-query workload over `roots` (binder, reader), declaring `free_variables`.
fn parsed(free_variables: &[FreeVariable], roots: Vec<QueryRoot>) -> ParsedWorkload {
    ParsedWorkload::from_roots(workload(free_variables), roots).unwrap()
}

/// The binder of `$Y` (query 0) and its reader (query 1).
fn triage_roots() -> Vec<QueryRoot> {
    vec![
        QueryRoot::Operator(scan("flows")),
        reads("auth", "triage.Y"),
    ]
}

/// T6. A workload without a free variable table reads and writes back without the
/// key (I3, I8); a free variable table round-trips; an entry declares no free variable of
/// its own (a declaration is the workload's, once).
#[test]
fn a_workload_without_free_variables_reads_and_writes_as_before() {
    let old = workload_json(None);
    let read: PlanningWorkload = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(serde_json::to_value(&read).unwrap(), old);

    let with = workload_json(Some(&[y(3)]));
    let read: PlanningWorkload =
        serde_json::from_value(with.clone()).expect("the workload carries a free variable table");
    assert_eq!(serde_json::to_value(&read).unwrap(), with);
    assert_eq!(read.query_workload.free_variables, vec![y(3)]);

    let mut entry = entry_json(READER);
    entry["free_variables"] = serde_json::to_value([y(3)]).unwrap();
    assert!(serde_json::from_value::<RepeatingEntry>(entry).is_err());
}

/// T7. An upstream must come before its reader (A8): query 0 reading a free variable
/// bound by query 1, or by itself, is refused.
#[test]
fn an_upstream_must_precede_its_reader() {
    for upstream in [1, 0] {
        let mut free_variable = y(3);
        free_variable.bound_by = FreeVariableSource::Upstream {
            query_index: upstream,
            output_positions: vec![1],
        };
        let roots = vec![
            reads("auth", "triage.Y"),
            QueryRoot::Operator(scan("flows")),
        ];
        let result = parsed(&[free_variable], roots).validate();
        assert!(
            matches!(
                result,
                Err(WorkloadError::FreeVariableUpstreamNotBefore {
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

/// T8. Each free variable a query reads is declared once in the table, and each
/// declared free variable is read (I6): a second declaration of one id, a free variable no
/// declaration names (by an operator or a scalar root), and a declaration
/// no query reads are refused; two readers of one declared free variable are valid.
#[test]
fn each_free_variable_is_declared_once_and_read() {
    let twice = workload(&[y(3), y(10)]);
    assert_eq!(
        twice.validate(),
        Err(WorkloadError::FreeVariableDeclaredTwice {
            free_variable: "triage.Y".into()
        })
    );
    assert_eq!(
        parsed(&[], triage_roots()).validate(),
        Err(WorkloadError::UndeclaredFreeVariable {
            free_variable: "triage.Y".into(),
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
        Err(WorkloadError::UndeclaredFreeVariable {
            free_variable: "triage.Y".into(),
            query_index: 1
        })
    );
    let two_readers = ParsedWorkload::from_roots(
        serde_json::from_value(json!({
            "query_workload": {
                "language": {"sql": "datafusion_sql"},
                "query_batch": null,
                "repeating_queries": [entry_json(BINDER), entry_json(READER), entry_json(READER)],
                "free_variables": [y(3)],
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
    let unread = FreeVariable {
        id: FreeVariableId::new("triage.Z"),
        ..y(3)
    };
    assert_eq!(
        parsed(&[y(3), unread], triage_roots()).validate(),
        Err(WorkloadError::UnreadFreeVariable {
            free_variable: "triage.Z".into()
        })
    );
}

fn invalid_domain(free_variable: FreeVariable) -> bool {
    matches!(
        workload(&[free_variable]).validate(),
        Err(WorkloadError::InvalidFreeVariableDomain { .. })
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
    let with = |max: u64, expected: Option<u64>, positions: Vec<usize>| FreeVariable {
        domain: FreeVariableDomain::Relation {
            schema: host_schema(),
            max_rows: max,
            expected_rows: expected,
            holds_heaviest_values: false,
        },
        bound_by: FreeVariableSource::Upstream {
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
    let levels = |levels: &[f64]| FreeVariable {
        id: FreeVariableId::new("q6.c0"),
        domain: FreeVariableDomain::Choice {
            alternatives: levels
                .iter()
                .map(|&q| WeightedValue {
                    value: FreeVariableValue::QuantileLevel(q),
                    probability: 1.0 / levels.len() as f64,
                })
                .collect(),
        },
        bound_by: FreeVariableSource::Asker,
    };
    assert!(invalid_domain(levels(&[0.5, 1.5])));
    assert!(invalid_domain(levels(&[-0.1, 0.5])));
    assert!(!invalid_domain(levels(&[0.0, 0.5, 1.0])));
}

/// The three-query workload over `roots` (binder of `$Y`, its reader
/// binding `$U`, the reader of `$U`), declaring `free_variables`.
fn parsed_chain(free_variables: &[FreeVariable], roots: Vec<QueryRoot>) -> ParsedWorkload {
    let mut json = workload_json(Some(free_variables));
    json["query_workload"]["repeating_queries"]
        .as_array_mut()
        .unwrap()
        .push(entry_json(READER));
    ParsedWorkload::from_roots(serde_json::from_value(json).unwrap(), roots).unwrap()
}

/// A query starts after the query binding a free variable it reads: q1 binding
/// `$Y` and q2 reading it give (0, 1); a chain q1 → q2 → q3 (`$Y`, then
/// `$U` bound by q2) gives (0, 1) and (1, 2); a free variable the asker binds gives
/// none.
#[test]
fn dependencies_follow_the_free_variables_their_queries_read() {
    let dependency = |upstream, dependent| QueryDependency {
        upstream,
        dependent,
    };
    assert_eq!(
        parsed(&[y(3)], triage_roots()).query_dependencies(),
        vec![dependency(0, 1)]
    );
    let u = FreeVariable {
        id: FreeVariableId::new("triage.U"),
        bound_by: FreeVariableSource::Upstream {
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
    let asked = FreeVariable {
        bound_by: FreeVariableSource::Asker,
        ..y(1)
    };
    assert_eq!(
        parsed(&[asked], triage_roots()).query_dependencies(),
        vec![]
    );
}
