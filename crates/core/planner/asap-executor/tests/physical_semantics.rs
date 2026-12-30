//! Contract tests inspired by DataFusion's limit, sort and join test matrices.
//! Expectations follow ASAP's IR (notably row-count and IEEE NaN equality).
//! Reference: apache/datafusion e2ca7f3, physical-plan/src/{limit.rs,sorts/sort.rs}.
use asap_executor::{
    expressions::CompiledExpression,
    operators::{Expression, Operator, Reduction, SortKey},
    plan::PhysicalDAG,
    runtime::{Limits, RunContext, Scope},
    values::{SchemaRef, Value},
    Batch,
};
use futures::{executor::block_on, StreamExt};
use planner_types::ir::operator::JoinKind;
use planner_types::ir::scalar::CompareOpKind;
use planner_types::ir::schema::{DataType, Field, FieldDataType};
use planner_types::ir::NonASAPOp;
use planner_types::ir::Predicate;
use planner_types::ir::ScalarExpr;
use planner_types::ir::Slot;
use planner_types::plan::physical_asap_dag::{PhysicalASAPDAGNode, PhysicalASAPOperatorPayload};
use planner_types::plan::{Lifetime, StorageMedium};
use std::sync::Arc;

fn schema(fields: &[(&str, DataType, bool)]) -> SchemaRef {
    Arc::new(planner_types::ir::schema::Schema {
        unique_keys: vec![],
        closed: false,
        fields: fields
            .iter()
            .map(|(name, dtype, nullable)| Field {
                name: (*name).into(),
                dtype: FieldDataType::Plain(dtype.clone()),
                nullable: *nullable,
            })
            .collect(),
        time_index: None,
    })
}
fn context() -> RunContext {
    RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits::default(),
    )
    .unwrap()
}
fn collect(dag: &PhysicalDAG<'_, Batch, SchemaRef>, root: u64) -> Vec<Vec<Value>> {
    let run = context();
    let rows = block_on(async {
        let mut stream = dag.execute(&[root], run.clone()).unwrap().remove(0);
        let mut rows = vec![];
        while let Some(batch) = stream.next().await {
            rows.extend(batch.unwrap().to_rows());
        }
        rows
    });
    assert_eq!(run.retained_bytes(), 0);
    rows
}
fn unary(input: SchemaRef, batches: Vec<Vec<Vec<Value>>>, op: Operator) -> Vec<Vec<Value>> {
    let mut dag = PhysicalDAG::default();
    let batches = batches
        .into_iter()
        .map(|rows| Batch::try_new(input.clone(), rows).unwrap())
        .collect();
    dag.add(
        0,
        vec![],
        Operator::source(input, batches).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], op, Lifetime::None).unwrap();
    collect(&dag, 1)
}
fn keys(rows: &[Vec<Value>]) -> Vec<Vec<Vec<u8>>> {
    rows.iter()
        .map(|r| r.iter().map(|v| v.key().unwrap()).collect())
        .collect()
}
fn eq_predicate() -> Predicate {
    Predicate(ScalarExpr::Compare {
        semantics: planner_types::ir::ExprSemantics::Sql,
        left: Box::new(ScalarExpr::Column(0)),
        op: CompareOpKind::Eq,
        right: Box::new(ScalarExpr::Column(1)),
    })
}
fn join(left: Vec<Value>, right: Vec<Value>, kind: JoinKind, keyed: bool) -> Vec<Vec<Value>> {
    let input = schema(&[("key", DataType::Float64, true)]);
    let output = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        input.clone()
    } else {
        schema(&[
            ("left", DataType::Float64, true),
            ("right", DataType::Float64, true),
        ])
    };
    let op = if keyed {
        Operator::semi_join(input.clone(), input.clone(), vec![(0, 0)]).unwrap()
    } else {
        Operator::relational_join(input.clone(), input.clone(), kind, &eq_predicate(), output)
            .unwrap()
    };
    let mut dag = PhysicalDAG::default();
    for (id, values) in [(0, left), (1, right)] {
        let batches = values
            .into_iter()
            .map(|v| Batch::try_new(input.clone(), vec![vec![v]]).unwrap())
            .collect();
        dag.add(
            id,
            vec![],
            Operator::source(input.clone(), batches).unwrap(),
            Lifetime::None,
        )
        .unwrap();
    }
    dag.add(2, vec![0, 1], op, Lifetime::None).unwrap();
    collect(&dag, 2)
}

// OFFSET/FETCH must be invariant to empty batches and input batch boundaries.
#[test]
fn limit_offset_fetch_matrix() {
    let input = schema(&[("v", DataType::Int64, false)]);
    for chunk in [1, 2, 5, 12] {
        let values = (0..9).map(|n| vec![Value::Int64(n)]).collect::<Vec<_>>();
        let mut batches = vec![vec![]];
        for rows in values.chunks(chunk) {
            batches.push(rows.to_vec());
            batches.push(vec![]);
        }
        for offset in [0, 1, 8, 9, 10, u64::MAX] {
            for n in [0, 1, 3, 12, u64::MAX] {
                let rows = unary(
                    input.clone(),
                    batches.clone(),
                    Operator::limit(input.clone(), n, offset, vec![]).unwrap(),
                );
                let expected = values
                    .iter()
                    .skip(offset.min(9) as usize)
                    .take(n.min(9) as usize)
                    .cloned()
                    .collect::<Vec<_>>();
                assert_eq!(
                    keys(&rows),
                    keys(&expected),
                    "chunk={chunk}, offset={offset}, n={n}"
                );
            }
        }
    }
}

// Zero-column batches still have rows: LIMIT must not infer cardinality from columns.
#[test]
fn limit_preserves_zero_column_row_count() {
    let input = schema(&[]);
    let rows = unary(
        input.clone(),
        vec![vec![vec![]; 5], vec![vec![]; 5]],
        Operator::limit(input, 4, 3, vec![]).unwrap(),
    );
    assert_eq!(rows.len(), 4);
}

// NULL placement is independent of sort direction; ties retain original row order.
#[test]
fn sort_direction_null_placement_and_ties() {
    let input = schema(&[("v", DataType::Int64, true), ("id", DataType::Int64, false)]);
    let values = [Some(2), None, Some(1), Some(2), None];
    let rows = values
        .iter()
        .enumerate()
        .map(|(i, v)| {
            vec![
                v.map(Value::Int64).unwrap_or(Value::Null),
                Value::Int64(i as i64),
            ]
        })
        .collect::<Vec<_>>();
    for (descending, nulls_first, expected) in [
        (false, false, vec![2, 0, 3, 1, 4]),
        (false, true, vec![1, 4, 2, 0, 3]),
        (true, false, vec![0, 3, 2, 1, 4]),
        (true, true, vec![1, 4, 0, 3, 2]),
    ] {
        let op = Operator::sort(
            input.clone(),
            vec![SortKey {
                column: 0,
                descending,
                nulls_first,
            }],
            vec![],
            None,
        )
        .unwrap();
        let result = unary(
            input.clone(),
            vec![rows[..2].to_vec(), vec![], rows[2..].to_vec()],
            op,
        );
        let ids = result
            .iter()
            .map(|r| match r[1] {
                Value::Int64(n) => n,
                _ => unreachable!(),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, expected);
    }
}

// Over ascending input, where every row displaces its group's last kept
// row, and with a text key before the number (`ORDER BY label, v`), a sort
// that keeps the first `fetch` rows of each group answers the same rows, in
// the same order, as a full sort and a per-group limit.
#[test]
fn sort_with_fetch_over_ascending_input_equals_sort_then_limit() {
    let input = schema(&[
        ("g", DataType::Int64, false),
        ("label", DataType::Utf8, true),
        ("v", DataType::Float64, false),
    ]);
    let rows: Vec<Vec<Value>> = (0..300i64)
        .map(|i| {
            let label = match i % 5 {
                0 => Value::Null,
                k => Value::Utf8(format!("l{}", k % 2).into()),
            };
            vec![Value::Int64(i % 4), label, Value::Float64(i as f64 / 3.)]
        })
        .collect();
    let batches = || rows.chunks(17).map(<[_]>::to_vec).collect::<Vec<_>>();
    for groups in [vec![], vec![0]] {
        for (label_descending, value_descending) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let key = vec![
                SortKey {
                    column: 1,
                    descending: label_descending,
                    nulls_first: label_descending,
                },
                SortKey {
                    column: 2,
                    descending: value_descending,
                    nulls_first: false,
                },
            ];
            for fetch in [1, 3, 7, 1000] {
                let fetched = unary(
                    input.clone(),
                    batches(),
                    Operator::sort(input.clone(), key.clone(), groups.clone(), Some(fetch))
                        .unwrap(),
                );
                let mut dag = PhysicalDAG::default();
                let source = batches()
                    .into_iter()
                    .map(|rows| Batch::try_new(input.clone(), rows).unwrap())
                    .collect();
                dag.add(
                    0,
                    vec![],
                    Operator::source(input.clone(), source).unwrap(),
                    Lifetime::None,
                )
                .unwrap();
                dag.add(
                    1,
                    vec![0],
                    Operator::sort(input.clone(), key.clone(), groups.clone(), None).unwrap(),
                    Lifetime::None,
                )
                .unwrap();
                dag.add(
                    2,
                    vec![1],
                    Operator::limit(input.clone(), fetch, 0, groups.clone()).unwrap(),
                    Lifetime::None,
                )
                .unwrap();
                assert_eq!(
                    format!("{fetched:?}"),
                    format!("{:?}", collect(&dag, 2)),
                    "groups {groups:?}, descending {label_descending}/{value_descending}, fetch {fetch}"
                );
            }
        }
    }
}

// A sort that keeps the first `fetch` rows of each group answers the same
// rows, in the same order, as a full sort and a per-group limit: ties in
// input order, NaN after every number, NULLs where the key puts them, also
// across batches and with fewer rows than `fetch` in a group.
#[test]
fn sort_with_fetch_equals_sort_then_limit() {
    let input = schema(&[
        ("g", DataType::Int64, false),
        ("v", DataType::Float64, true),
        ("id", DataType::Int64, false),
    ]);
    let values = [
        Some(3.),
        Some(f64::NAN),
        None,
        Some(3.),
        Some(1.),
        Some(f64::INFINITY),
        Some(3.),
        Some(-0.),
        Some(0.),
        Some(f64::NAN),
        Some(2.),
        None,
        Some(3.),
        Some(-1.),
    ];
    // Groups 0 and 1 hold six or seven rows; group 2 holds one.
    let rows: Vec<Vec<Value>> = values
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let group = if i == 13 { 2 } else { i as i64 % 2 };
            vec![
                Value::Int64(group),
                v.map_or(Value::Null, Value::Float64),
                Value::Int64(i as i64),
            ]
        })
        .collect();
    let batches = || {
        vec![
            rows[..5].to_vec(),
            vec![],
            rows[5..9].to_vec(),
            rows[9..].to_vec(),
        ]
    };
    let ids = |rows: Vec<Vec<Value>>| -> Vec<i64> {
        rows.iter()
            .map(|row| match row[2] {
                Value::Int64(id) => id,
                _ => unreachable!(),
            })
            .collect()
    };
    for groups in [vec![], vec![0]] {
        for (descending, nulls_first) in
            [(true, false), (true, true), (false, false), (false, true)]
        {
            let key = vec![SortKey {
                column: 1,
                descending,
                nulls_first,
            }];
            for fetch in [0, 1, 2, 3, 8] {
                let fetched = unary(
                    input.clone(),
                    batches(),
                    Operator::sort(input.clone(), key.clone(), groups.clone(), Some(fetch))
                        .unwrap(),
                );
                let mut dag = PhysicalDAG::default();
                let source = batches()
                    .into_iter()
                    .map(|rows| Batch::try_new(input.clone(), rows).unwrap())
                    .collect();
                dag.add(
                    0,
                    vec![],
                    Operator::source(input.clone(), source).unwrap(),
                    Lifetime::None,
                )
                .unwrap();
                dag.add(
                    1,
                    vec![0],
                    Operator::sort(input.clone(), key.clone(), groups.clone(), None).unwrap(),
                    Lifetime::None,
                )
                .unwrap();
                dag.add(
                    2,
                    vec![1],
                    Operator::limit(input.clone(), fetch, 0, groups.clone()).unwrap(),
                    Lifetime::None,
                )
                .unwrap();
                let limited = collect(&dag, 2);
                assert_eq!(
                    ids(fetched),
                    ids(limited),
                    "groups {groups:?}, descending {descending}, nulls first {nulls_first}, fetch {fetch}"
                );
            }
        }
    }
}

/// The rows of `ops` run in a chain over `batches` of `input`, or the
/// error the run returns.
fn try_chain(
    input: &SchemaRef,
    batches: Vec<Batch>,
    ops: Vec<Operator>,
) -> Result<Vec<Vec<Value>>, String> {
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(input.clone(), batches).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let root = ops.len() as u64;
    for (index, op) in ops.into_iter().enumerate() {
        dag.add(index as u64 + 1, vec![index as u64], op, Lifetime::None)
            .unwrap();
    }
    block_on(async {
        let mut stream = dag
            .execute(&[root], context())
            .map_err(|error| error.to_string())?
            .remove(0);
        let mut rows = vec![];
        while let Some(batch) = stream.next().await {
            rows.extend(batch.map_err(|error| error.to_string())?.to_rows());
        }
        Ok(rows)
    })
}

/// A linear congruential generator: the same cases on every run.
struct Lcg(u64);
impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

// Over random batches, groups, keys, directions and `fetch`, a sort that
// keeps the first `fetch` rows of each group answers the same rows, or the
// same error, as a full sort and a per-group limit. The keys mix numbers
// (NULL, NaN, ±inf, -0), nullable text (empty, case, unicode, NUL) and maps
// of nullable numbers (a NULL, -0 or NaN value inside), so the test of a
// row against its group's last kept row agrees with the heap's order.
// Every seed (each key kind) runs in every build; a debug build runs 40
// cases per seed, a release build 400.
#[test]
fn sort_with_fetch_equals_sort_then_limit_over_random_rows() {
    const CASES_PER_SEED: usize = if cfg!(debug_assertions) { 40 } else { 400 };
    let input = schema(&[
        ("g", DataType::Utf8, false),
        ("h", DataType::Int64, false),
        ("v", DataType::Float64, true),
        ("w", DataType::Int64, true),
        ("id", DataType::Int64, false),
        ("t", DataType::Utf8, true),
        (
            "m",
            DataType::Map {
                key: Box::new(DataType::Utf8),
                value: Box::new(DataType::Float64),
                value_nullable: true,
            },
            true,
        ),
    ]);
    const TEXTS: [&str; 8] = ["", "a", "A", "b", "ä", "a\u{0}", "zz", "☃"];
    let map = |random: &mut Lcg, nan: bool| {
        if random.below(8) == 0 {
            return Value::Null;
        }
        let mut entries = Vec::new();
        for name in ["a", "b"] {
            if random.below(2) == 0 {
                continue;
            }
            let value = match random.below(7) {
                0 => Value::Null,
                1 => Value::Float64(-0.),
                2 => Value::Float64(0.),
                3 if nan => Value::Float64(f64::NAN),
                _ => Value::Float64(random.below(3) as f64),
            };
            entries.push((Value::Utf8(name.into()), value));
        }
        Value::Map(entries.into())
    };
    for (seed, key_columns, nan_in_map) in [
        (42, vec![2, 3], false),
        (7, vec![2, 3, 5], false),
        (8, vec![5], false),
        (9, vec![6], false),
        (10, vec![2, 5, 6], false),
        (11, vec![6], true),
    ] {
        let mut random = Lcg(seed);
        for case in 0..CASES_PER_SEED {
            let group_count = 1 + random.below(6);
            let distinct_values = 1 + random.below(8);
            let mut id = 0;
            let batches: Vec<Batch> = (0..1 + random.below(30))
                .map(|_| {
                    let rows = (0..random.below(40))
                        .map(|_| {
                            id += 1;
                            vec![
                                Value::Utf8(format!("g{}", random.below(group_count)).into()),
                                Value::Int64(random.below(2) as i64),
                                match random.below(12) {
                                    0 => Value::Null,
                                    1 => Value::Float64(f64::NAN),
                                    2 => Value::Float64(f64::INFINITY),
                                    3 => Value::Float64(f64::NEG_INFINITY),
                                    4 => Value::Float64(-0.),
                                    _ => Value::Float64(random.below(distinct_values) as f64),
                                },
                                if random.below(10) == 0 {
                                    Value::Null
                                } else {
                                    Value::Int64(random.below(3) as i64)
                                },
                                Value::Int64(id),
                                if random.below(5) == 0 {
                                    Value::Null
                                } else {
                                    Value::Utf8(TEXTS[random.below(8) as usize].into())
                                },
                                map(&mut random, nan_in_map),
                            ]
                        })
                        .collect();
                    Batch::try_new(input.clone(), rows).unwrap()
                })
                .collect();
            let groups = [vec![], vec![0], vec![0, 1], vec![5]][case % 4].clone();
            let keys: Vec<SortKey> = (0..1 + random.below(3))
                .map(|_| SortKey {
                    column: key_columns[random.below(key_columns.len() as u64) as usize],
                    descending: random.below(2) == 0,
                    nulls_first: random.below(2) == 0,
                })
                .collect();
            let fetch = [0, 1, 2, 3, 5, 1000][random.below(6) as usize];
            let sort = |fetch| Operator::sort(input.clone(), keys.clone(), groups.clone(), fetch);
            let fetched = try_chain(&input, batches.clone(), vec![sort(Some(fetch)).unwrap()]);
            let limited = try_chain(
                &input,
                batches,
                vec![
                    sort(None).unwrap(),
                    Operator::limit(input.clone(), fetch, 0, groups.clone()).unwrap(),
                ],
            );
            assert_eq!(
                format!("{fetched:?}"),
                format!("{limited:?}"),
                "seed {seed}, case {case}: groups {groups:?}, keys {keys:?}, fetch {fetch}"
            );
        }
    }
}

// Two series identities that differ only in an excluded label rewrite to
// the same identity, so `sum without (instance)` adds them in one group,
// within a batch and across batches.
#[test]
fn identities_equal_but_for_an_excluded_label_aggregate_in_one_group() {
    let input = schema(&[
        ("identity", DataType::Utf8, false),
        ("v", DataType::Float64, false),
    ]);
    let row =
        |identity: &str, value: f64| vec![Value::Utf8(identity.into()), Value::Float64(value)];
    let batches = vec![
        vec![
            row(r#"{"instance":"1","job":"a"}"#, 1.),
            row(r#"{"instance":"2","job":"a"}"#, 2.),
            row(r#"{"instance":"1","job":"b"}"#, 4.),
            row(r#"{"instance":"1","job":"a"}"#, 8.),
        ],
        vec![row(r#"{"instance":"3","job":"a"}"#, 16.)],
    ];
    let project = Operator::project(
        input.clone(),
        vec![
            (
                "identity".into(),
                Expression::LabelIdentity {
                    column: 0,
                    excluding: vec!["instance".into()],
                },
            ),
            ("v".into(), Expression::Column(1)),
        ],
    )
    .unwrap();
    let projected = project.schema();
    let mut dag = PhysicalDAG::default();
    let source = batches
        .into_iter()
        .map(|rows| Batch::try_new(input.clone(), rows).unwrap())
        .collect();
    dag.add(
        0,
        vec![],
        Operator::source(input.clone(), source).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], project, Lifetime::None).unwrap();
    dag.add(
        2,
        vec![1],
        Operator::aggregate(projected, vec![0], vec![("sum".into(), Reduction::Sum(1))]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let mut sums = collect(&dag, 2)
        .into_iter()
        .map(|row| format!("{row:?}"))
        .collect::<Vec<_>>();
    sums.sort();
    assert_eq!(
        sums,
        [
            format!("{:?}", row(r#"{"job":"a"}"#, 27.)),
            format!("{:?}", row(r#"{"job":"b"}"#, 4.)),
        ]
    );
}

// Outer joins preserve unmatched NULLs, while semi/anti joins preserve left multiplicity.
#[test]
fn joins_nulls_duplicates_and_empty_sides() {
    for (kind, expected_len) in [
        (JoinKind::Inner, 4),
        (JoinKind::Left, 6),
        (JoinKind::Right, 6),
        (JoinKind::Full, 8),
        (JoinKind::Semi, 2),
        (JoinKind::Anti, 2),
    ] {
        let left = vec![
            Value::Float64(1.),
            Value::Float64(1.),
            Value::Float64(2.),
            Value::Null,
        ];
        let right = vec![
            Value::Float64(1.),
            Value::Float64(1.),
            Value::Float64(3.),
            Value::Null,
        ];
        let result = join(left, right, kind.clone(), false);
        assert_eq!(result.len(), expected_len, "{kind:?}");
    }
    for (kind, expected_len) in [
        (JoinKind::Inner, 0),
        (JoinKind::Left, 1),
        (JoinKind::Right, 0),
        (JoinKind::Full, 1),
        (JoinKind::Semi, 0),
        (JoinKind::Anti, 1),
    ] {
        assert_eq!(
            join(vec![Value::Float64(7.)], vec![], kind.clone(), false).len(),
            expected_len,
            "{kind:?}"
        );
    }
    let result = join(vec![Value::Float64(7.)], vec![], JoinKind::Left, false);
    assert!(matches!(
        result[0].as_slice(),
        [Value::Float64(7.), Value::Null]
    ));
}

// Changing the semi-join algorithm must not turn IEEE NaN != NaN into a match.
#[test]
fn keyed_semijoin_obeys_ieee_equality_for_nan_and_zero() {
    let left = vec![
        Value::Float64(f64::NAN),
        Value::Float64(-0.),
        Value::Float64(0.),
        Value::Null,
    ];
    let right = vec![Value::Float64(f64::NAN), Value::Float64(0.), Value::Null];
    let keyed = join(left, right, JoinKind::Semi, true);
    let expected = vec![vec![Value::Float64(-0.)], vec![Value::Float64(0.)]];
    assert_eq!(keys(&keyed), keys(&expected));
}

// Group equality intentionally differs from predicate equality: NULL and NaNs group together.
#[test]
fn grouping_canonicalizes_null_nan_and_signed_zero() {
    let input = schema(&[("v", DataType::Float64, true)]);
    let op = Operator::aggregate(
        input.clone(),
        vec![0],
        vec![("count".into(), Reduction::Count)],
    )
    .unwrap();
    let values = vec![
        Value::Null,
        Value::Null,
        Value::Float64(0.),
        Value::Float64(-0.),
        Value::Float64(f64::NAN),
        Value::Float64(f64::from_bits(0x7ff8000000000001)),
    ];
    let result = unary(
        input,
        values.into_iter().map(|v| vec![vec![v]]).collect(),
        op,
    );
    assert_eq!(result.len(), 3);
    assert!(result.iter().all(|r| matches!(r[1], Value::Int64(2))));
}

// Global empty input yields one aggregate row under SQL's rule
// (`with_emit_empty_global`); grouped empty input yields none.
#[test]
fn aggregate_empty_and_all_null_follow_asap_contract() {
    let input = schema(&[("v", DataType::Int64, true)]);
    for batches in [
        vec![],
        vec![vec![]],
        vec![vec![vec![Value::Null], vec![Value::Null]]],
    ] {
        let n = batches.iter().map(Vec::len).sum::<usize>();
        let op = Operator::aggregate(
            input.clone(),
            vec![],
            vec![
                ("count".into(), Reduction::Count),
                ("min".into(), Reduction::Min(0)),
                ("max".into(), Reduction::Max(0)),
            ],
        )
        .unwrap()
        .with_emit_empty_global(true, None)
        .unwrap();
        let result = unary(input.clone(), batches, op);
        assert_eq!(result.len(), 1);
        assert!(matches!(result[0][0], Value::Int64(v) if v == n as i64));
        assert!(matches!(result[0][1], Value::Null));
        assert!(matches!(result[0][2], Value::Null));
    }
    let op = Operator::aggregate(
        input.clone(),
        vec![0],
        vec![("count".into(), Reduction::Count)],
    )
    .unwrap();
    assert!(unary(input, vec![], op).is_empty());
}

// SQL `percentile_cont` and PromQL `quantile` over an Int64 column (a
// count): group `a` interpolates its non-NULL integers 1, 2 and 4; group
// `b`, all NULL, has no percentile (NULL), while its quantile reads no
// value (NaN, as Prometheus' over an empty set).
#[test]
fn percentile_and_quantile_aggregate_int64_values() {
    let input = schema(&[("g", DataType::Utf8, false), ("v", DataType::Int64, true)]);
    let op = Operator::aggregate(
        input.clone(),
        vec![0],
        vec![
            ("p".into(), Reduction::Percentile { column: 1, q: 0.5 }),
            ("q".into(), Reduction::Quantile { column: 1, q: 0.75 }),
        ],
    )
    .unwrap();
    let row = |group: &str, value: Option<i64>| {
        vec![
            Value::Utf8(group.into()),
            value.map_or(Value::Null, Value::Int64),
        ]
    };
    let mut result = unary(
        input,
        vec![vec![
            row("a", Some(4)),
            row("a", None),
            row("a", Some(1)),
            row("b", None),
            row("a", Some(2)),
            row("b", None),
        ]],
        op,
    );
    result.sort_by_key(|r| r[0].key().unwrap());
    assert!(
        matches!(result[0][1], Value::Float64(p) if p == 2.0),
        "{result:?}"
    );
    assert!(
        matches!(result[0][2], Value::Float64(q) if q == 3.0),
        "{result:?}"
    );
    assert!(matches!(result[1][1], Value::Null), "{result:?}");
    assert!(
        matches!(result[1][2], Value::Float64(q) if q.is_nan()),
        "{result:?}"
    );
}

// A precompiled expression with a different input contract must fail during binding.
#[test]
fn projection_rejects_expression_bound_to_another_schema() {
    let original = schema(&[("a", DataType::Int64, false), ("b", DataType::Int64, false)]);
    let current = schema(&[("a", DataType::Int64, false)]);
    let expr = CompiledExpression::compile(&ScalarExpr::Column(1), &original).unwrap();
    assert!(Operator::project(current, vec![("b".into(), Expression::planner(expr))]).is_err());
}

// A valid Planner MIN/MAX schema must bind even for a non-null input column.
#[test]
fn global_extrema_bind_with_planner_derived_schema() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::properties::*;
    use planner_types::ir::schema::*;

    use planner_types::ir::operator::{AggIntent, GroupKeys, Reduction as PlanReduction};
    let input = schema(&[("v", DataType::Int64, false)]);
    for measure in [
        AggIntent::Min { col: Some(0) },
        AggIntent::Max { col: Some(0) },
    ] {
        let planner_input =
            planner_types::ir::schema::Schema::new(vec![planner_types::ir::schema::Field::plain(
                "v",
                DataType::Int64,
                false,
            )]);
        let derived = planner_types::ir::schema::aggregate_output_schema(
            &planner_input,
            &PlanReduction::Reduce(GroupKeys::by(vec![])),
            std::slice::from_ref(&measure),
            &[],
        )
        .unwrap();
        let result = derived.fields[0].clone();
        let output = schema(&[(
            &result.name,
            result.plain_dtype().unwrap().clone(),
            result.nullable,
        )]);
        let node = PhysicalASAPDAGNode {
            id: 1,
            payload: PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Aggregate {
                reduction: Slot::Value(PlanReduction::Reduce(GroupKeys::by(vec![]))),
                measures: vec![Slot::Value(measure)],
                output_names: vec![result.name],
                filters: vec![],
                having: None,
                child: 0,
            }),
            output_state: ExecutionDataState::QUERY_ROWS,
            lifetime: Default::default(),
            parameters: None,
            output_schema: (*output).clone(),
            retention_ms: None,
            selected_physical_candidate: None,
            view_coverage: None,
        };
        let operator = compile_node(&node, std::slice::from_ref(&input), true)
            .expect("global extremum should bind to its Planner schema");
        assert!(operator.schema().fields[0].nullable);
        let empty = unary(input.clone(), vec![], operator.clone());
        assert!(matches!(empty[0][0], Value::Null));
        let nonempty = unary(input.clone(), vec![vec![vec![Value::Int64(7)]]], operator);
        assert!(matches!(nonempty[0][0], Value::Int64(7)));
    }
}

// NaN is a valid numeric input, not a schema error; all six comparisons obey IEEE rules.
#[test]
fn planner_comparisons_handle_nan_without_execution_errors() {
    let input = schema(&[
        ("a", DataType::Float64, false),
        ("b", DataType::Float64, false),
    ]);
    for op in [
        CompareOpKind::Eq,
        CompareOpKind::Ne,
        CompareOpKind::Lt,
        CompareOpKind::Le,
        CompareOpKind::Gt,
        CompareOpKind::Ge,
    ] {
        let expression = ScalarExpr::Compare {
            semantics: planner_types::ir::ExprSemantics::Sql,
            left: Box::new(ScalarExpr::Column(0)),
            op: op.clone(),
            right: Box::new(ScalarExpr::Column(1)),
        };
        let compiled = CompiledExpression::compile(&expression, &input).unwrap();
        for row in [
            [Value::Float64(f64::NAN), Value::Float64(1.)],
            [Value::Float64(1.), Value::Float64(f64::NAN)],
            [Value::Float64(f64::NAN), Value::Float64(f64::NAN)],
        ] {
            let actual = compiled.evaluate(&row).unwrap();
            assert!(matches!(actual,Value::Bool(value) if value == (op == CompareOpKind::Ne)));
        }
    }
}

// At ingestion time a LIMIT consumer of a fan-out node drops its read once it
// has its rows: the node's later batches are not queued for it, and the
// sibling reading the same node still gets every batch.
#[test]
fn limit_consumer_of_an_ingestion_fan_out_drops_its_read() {
    let input = schema(&[("v", DataType::Int64, false)]);
    let mut dag = PhysicalDAG::default();
    let batches: Vec<_> = (0..100)
        .map(|v| Batch::try_new(input.clone(), vec![vec![Value::Int64(v)]]).unwrap())
        .collect();
    let batch_bytes = batches[0].memory_bytes();
    dag.add(
        0,
        vec![],
        Operator::source(input.clone(), batches).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        1,
        vec![0],
        Operator::limit(input.clone(), 1, 0, vec![]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        2,
        vec![0, 1],
        Operator::union(input, 2).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let run = RunContext::new(
        Scope::Ingestion {
            window_start_ms: 0,
            window_end_ms: 1,
        },
        Limits::default(),
    )
    .unwrap();
    let outputs = block_on(dag.execute_ingestion(&[2], run.clone()).unwrap()).unwrap();
    let rows: usize = outputs[0].iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 101);
    // The run holds the 101 output batches it returns and no more: had the
    // LIMIT kept its read, its queue would hold the 99 source batches it
    // never reads.
    assert!(
        run.peak_bytes() <= (101 + 2) * batch_bytes,
        "{}",
        run.peak_bytes()
    );
    drop(outputs);
    assert_eq!(run.retained_bytes(), 0);
}

// Mixed numeric comparisons must not round Int64 values through f64 before comparing.
#[test]
fn mixed_numeric_comparisons_preserve_large_integer_precision() {
    let input = schema(&[
        ("a", DataType::Int64, false),
        ("b", DataType::Float64, false),
    ]);
    let expr = ScalarExpr::Compare {
        semantics: planner_types::ir::ExprSemantics::Sql,
        left: Box::new(ScalarExpr::Column(0)),
        op: CompareOpKind::Gt,
        right: Box::new(ScalarExpr::Column(1)),
    };
    let compiled = CompiledExpression::compile(&expr, &input).unwrap();
    for (a, b, expected) in [
        (9_007_199_254_740_993, 9_007_199_254_740_992.0, true),
        (i64::MAX, 9_223_372_036_854_775_808.0, false),
        (i64::MIN, f64::NEG_INFINITY, true),
    ] {
        assert!(
            matches!(compiled.evaluate(&[Value::Int64(a),Value::Float64(b)]).unwrap(), Value::Bool(v) if v == expected)
        );
    }
}

// Both expression paths must implement all nine combinations of three-valued booleans.
#[test]
fn boolean_truth_tables_agree_between_expression_paths() {
    let input = schema(&[("a", DataType::Bool, true), ("b", DataType::Bool, true)]);
    for and in [true, false] {
        for a in [None, Some(false), Some(true)] {
            for b in [None, Some(false), Some(true)] {
                let parts = vec![ScalarExpr::Column(0), ScalarExpr::Column(1)];
                let planner = if and {
                    ScalarExpr::BoolAnd(parts)
                } else {
                    ScalarExpr::BoolOr(parts)
                };
                let native = if and {
                    Expression::And(
                        Box::new(Expression::Column(0)),
                        Box::new(Expression::Column(1)),
                    )
                } else {
                    Expression::Or(
                        Box::new(Expression::Column(0)),
                        Box::new(Expression::Column(1)),
                    )
                };
                let expected = match (a, b, and) {
                    (Some(false), _, true) | (_, Some(false), true) => Some(false),
                    (Some(true), _, false) | (_, Some(true), false) => Some(true),
                    (None, _, _) | (_, None, _) => None,
                    (Some(a), Some(b), true) => Some(a && b),
                    (Some(a), Some(b), false) => Some(a || b),
                }
                .map(Value::Bool)
                .unwrap_or(Value::Null);
                let row = vec![
                    a.map(Value::Bool).unwrap_or(Value::Null),
                    b.map(Value::Bool).unwrap_or(Value::Null),
                ];
                let compiled = CompiledExpression::compile(&planner, &input).unwrap();
                assert_eq!(
                    compiled.evaluate(&row).unwrap().key().unwrap(),
                    expected.key().unwrap()
                );
                let op = Operator::project(input.clone(), vec![("result".into(), native)]).unwrap();
                let result = unary(input.clone(), vec![vec![row]], op);
                assert_eq!(result[0][0].key().unwrap(), expected.key().unwrap());
            }
        }
    }
}

/// θ of a KLL with k = 512.
fn kll_512() -> planner_types::summary_type::SketchParams {
    planner_types::summary_type::SketchParams::Kll { k: 512 }
}

// Partial/final execution must agree with one build for an uncompacted KLL population.
#[test]
fn kll_partial_merge_and_multiple_evaluations_preserve_population() {
    use planner_types::summary_type::SketchAlgorithm;

    let input = schema(&[("v", DataType::Float64, false)]);
    let family = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let mut dag = PhysicalDAG::default();
    for (id, range) in [(0, 0..64), (1, 64..128), (2, 0..128)] {
        let rows = range.map(|n| vec![Value::Float64(n as f64)]).collect();
        dag.add(
            id,
            vec![],
            Operator::source(
                input.clone(),
                vec![Batch::try_new(input.clone(), rows).unwrap()],
            )
            .unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(
            id + 3,
            vec![id],
            Operator::per_group_summary_build(
                input.clone(),
                family.clone(),
                Some(kll_512()),
                0,
                None,
                vec![],
            )
            .unwrap(),
            Lifetime::OneEvaluation(StorageMedium::Memory),
        )
        .unwrap();
    }
    let state = Operator::per_group_summary_build(input, family, Some(kll_512()), 0, None, vec![])
        .unwrap()
        .schema();
    dag.add(
        6,
        vec![3, 4],
        Operator::union(state.clone(), 2).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        7,
        vec![6],
        Operator::summary_merge(state.clone(), 0, vec![]).unwrap(),
        Lifetime::OneEvaluation(StorageMedium::Memory),
    )
    .unwrap();
    let mut roots = vec![];
    for (i, q) in [0.0, 0.5, 1.0].into_iter().enumerate() {
        for (j, build) in [5, 7].into_iter().enumerate() {
            let id = 8 + (i * 2 + j) as u64;
            dag.add(
                id,
                vec![build],
                Operator::sketch_evaluation(
                    state.clone(),
                    0,
                    planner_types::summary_type::SketchStatistic::Quantile { q },
                    planner_types::summary_type::ReadoutValue::Column,
                )
                .unwrap(),
                Lifetime::None,
            )
            .unwrap();
            roots.push(id);
        }
    }
    for _ in 0..2 {
        let run = context();
        let outputs = block_on(futures::future::join_all(
            dag.execute(&roots, run.clone())
                .unwrap()
                .into_iter()
                .map(|s| s.collect::<Vec<_>>()),
        ));
        for (pair, expected) in outputs.chunks(2).zip([0., 64., 127.]) {
            let value = |batches: &[Result<
                asap_executor::runtime::SharedValue<Batch>,
                asap_executor::Error,
            >]| {
                assert_eq!(batches.len(), 1);
                match batches[0].as_ref().unwrap().to_rows()[0][0] {
                    Value::Float64(v) => v,
                    _ => panic!("quantile must be Float64"),
                }
            };
            assert_eq!(value(&pair[0]), value(&pair[1]));
            assert!((value(&pair[0]) - expected).abs() <= 1.);
        }
        drop(outputs);
        assert_eq!(run.retained_bytes(), 0);
    }
}

// KLL tumbling windows that each compact merge into a state within the calibrated
// single-build rank error: 60 tumbling windows of 1000 values at k = 200.
#[test]
fn compacted_kll_tumbling_windows_merge_within_the_calibrated_rank_error() {
    use planner_types::summary_type::{SketchAlgorithm, SketchStatistic};
    const TUMBLING_WINDOW_COUNT: u64 = 60;
    const ROWS_PER_TUMBLING_WINDOW: u64 = 1000;
    const K: u32 = 200;
    // The planner's empirical 99% KLL rank error, `2.296 / k^0.9723`
    // (`asap_accuracy`'s `kll_rank_error_99`).
    let bound = 2.296 / f64::from(K).powf(0.9723);
    let n = (TUMBLING_WINDOW_COUNT * ROWS_PER_TUMBLING_WINDOW) as f64;
    let input = schema(&[("v", DataType::Float64, false)]);
    let family = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let build = || {
        Operator::per_group_summary_build(
            input.clone(),
            family.clone(),
            Some(planner_types::summary_type::SketchParams::Kll { k: K }),
            0,
            None,
            vec![],
        )
        .unwrap()
    };
    let state = build().schema();
    let mut dag = PhysicalDAG::default();
    for tumbling_window in 0..TUMBLING_WINDOW_COUNT {
        // Tumbling window `p` holds `[p, p + 1) * 1000`, as tumbling windows of a
        // rising value would, so a lost tumbling window shifts every rank.
        let rows = (0..ROWS_PER_TUMBLING_WINDOW)
            .map(|j| {
                vec![Value::Float64(
                    (tumbling_window * ROWS_PER_TUMBLING_WINDOW + j) as f64,
                )]
            })
            .collect();
        dag.add(
            tumbling_window,
            vec![],
            Operator::source(
                input.clone(),
                vec![Batch::try_new(input.clone(), rows).unwrap()],
            )
            .unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(
            TUMBLING_WINDOW_COUNT + tumbling_window,
            vec![tumbling_window],
            build(),
            Lifetime::None,
        )
        .unwrap();
    }
    let union = 2 * TUMBLING_WINDOW_COUNT;
    dag.add(
        union,
        (TUMBLING_WINDOW_COUNT..2 * TUMBLING_WINDOW_COUNT).collect(),
        Operator::union(state.clone(), TUMBLING_WINDOW_COUNT as usize).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        union + 1,
        vec![union],
        Operator::summary_merge(state.clone(), 0, vec![]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    for (i, q) in [0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99]
        .into_iter()
        .enumerate()
    {
        let id = union + 2 + i as u64;
        dag.add(
            id,
            vec![union + 1],
            Operator::sketch_evaluation(
                state.clone(),
                0,
                SketchStatistic::Quantile { q },
                planner_types::summary_type::ReadoutValue::Column,
            )
            .unwrap(),
            Lifetime::None,
        )
        .unwrap();
        let Value::Float64(estimate) = collect(&dag, id)[0][0] else {
            panic!("quantile must be Float64");
        };
        // Value `v` has rank `v / n`.
        let error = (estimate / n - q).abs();
        assert!(error <= bound, "q={q}: rank error {error} > {bound}");
    }
}

// Counter tumbling windows merged in any input order (here A, C, B) give the increase
// of one build over the whole window, including the jumps between tumbling windows
// and a counter reset inside B.
#[test]
fn counter_tumbling_windows_merge_in_any_order() {
    use asap_executor::summary_kernels::exact::ExactAccumulator;
    use planner_types::summary_type::{ExactKind, ExactParams};
    let input = schema(&[
        ("v", DataType::Float64, false),
        ("t", DataType::Timestamp, false),
    ]);
    let family = FieldDataType::ExactAggregate(ExactKind::Counter, ExactParams::Counter);
    let build = || {
        Operator::per_group_summary_build(input.clone(), family.clone(), None, 0, Some(1), vec![])
            .unwrap()
    };
    let state = build().schema();
    let samples = |range: std::ops::Range<i64>| -> Vec<Vec<Value>> {
        range
            .map(|i| {
                // Rises by 3 per sample and resets once, at sample 7.
                let value = if i < 7 { 3 * i } else { 3 * (i - 7) + 1 };
                vec![Value::Float64(value as f64), Value::Timestamp(i * 1_000)]
            })
            .collect()
    };
    let increase = |dag: &PhysicalDAG<'_, Batch, SchemaRef>, root: u64| -> f64 {
        let rows = collect(dag, root);
        let Value::Summary { state, .. } = &rows[0][0] else {
            panic!("summary state expected");
        };
        state
            .as_any()
            .downcast_ref::<ExactAccumulator>()
            .unwrap()
            .evaluation(
                planner_types::summary_type::ExactKind::Counter,
                Some(planner_types::summary_type::CounterReadout::Increase),
                None,
                None,
                None,
            )
            .unwrap()
            .unwrap()
    };
    let mut dag = PhysicalDAG::default();
    // Tumbling windows A = [0, 4), B = [4, 8), C = [8, 12), added as A, C, B.
    for (id, range) in [(0, 0..4), (1, 8..12), (2, 4..8), (3, 0..12)] {
        let batch = Batch::try_new(input.clone(), samples(range)).unwrap();
        dag.add(
            id,
            vec![],
            Operator::source(input.clone(), vec![batch]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(id + 4, vec![id], build(), Lifetime::None).unwrap();
    }
    dag.add(
        8,
        vec![4, 5, 6],
        Operator::union(state.clone(), 3).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        9,
        vec![8],
        Operator::summary_merge(state, 0, vec![]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    assert_eq!(increase(&dag, 9), increase(&dag, 7));
}

// Retained zero-column rows still own Vec headers and must consume the output budget.
#[test]
fn zero_column_output_obeys_memory_limit() {
    use asap_executor::Error;
    let input = schema(&[]);
    let batch = Batch::try_new(input.clone(), vec![vec![]; 200]).unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(input, vec![batch]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let run = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits { max_bytes: 1024 },
    )
    .unwrap();
    let mut stream = dag.execute(&[0], run.clone()).unwrap().remove(0);
    assert!(matches!(
        block_on(stream.next()),
        Some(Err(Error::MemoryLimit))
    ));
    drop(stream);
    assert_eq!(run.retained_bytes(), 0);
}

// Empty exact-state finalization must preserve ordinary global SQL MIN/MAX
// null semantics.
#[test]
fn empty_exact_summary_extrema_agree_with_ordinary_aggregation() {
    use planner_types::summary_type::{ExactKind, ExactParams};

    let input = schema(&[("v", DataType::Float64, false)]);
    for (kind, params) in [
        (ExactKind::Min, ExactParams::Min),
        (ExactKind::Max, ExactParams::Max),
    ] {
        let build = Operator::per_group_summary_build(
            input.clone(),
            FieldDataType::ExactAggregate(kind, params),
            None,
            0,
            None,
            vec![],
        )
        .unwrap()
        .with_emit_empty_global(true, None)
        .unwrap();
        let state = build.schema();
        let mut dag = PhysicalDAG::default();
        dag.add(
            0,
            vec![],
            Operator::source(input.clone(), vec![]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(1, vec![0], build, Lifetime::None).unwrap();
        dag.add(
            2,
            vec![1],
            Operator::exact_evaluation(
                state,
                0,
                asap_executor::summary_kernels::exact::ExactEvaluation {
                    statistic: kind,
                    counter_readout: None,
                    variance_readout: None,
                    lookback_ms: None,
                    offset_ms: 0,
                    anchored_at_ms: None,
                },
            )
            .unwrap(),
            Lifetime::None,
        )
        .unwrap();
        let rows = collect(&dag, 2);
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0][0], Value::Null));
    }
}

/// Rows of `g`, `x` and a nullable Boolean `keep`; `b` has no kept row,
/// and a NULL `keep` drops its row as SQL FILTER does.
fn filtered_input() -> (SchemaRef, Vec<Vec<Value>>) {
    let input = schema(&[
        ("g", DataType::Utf8, false),
        ("x", DataType::Float64, false),
        ("keep", DataType::Bool, true),
    ]);
    let rows = [
        ("a", 1.0, Some(true)),
        ("a", 2.0, None),
        ("b", 3.0, Some(false)),
        ("c", 4.0, Some(true)),
    ]
    .into_iter()
    .map(|(g, x, keep)| {
        vec![
            Value::Utf8(g.into()),
            Value::Float64(x),
            keep.map_or(Value::Null, Value::Bool),
        ]
    })
    .collect();
    (input, rows)
}

fn printed(rows: &[Vec<Value>]) -> Vec<String> {
    let mut rows: Vec<_> = rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Utf8(s) => s.to_string(),
                    Value::Int64(n) => n.to_string(),
                    Value::Float64(x) => format!("{x:?}"),
                    Value::Null => "NULL".into(),
                    other => panic!("unexpected value {other:?}"),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    rows.sort();
    rows
}

fn keep() -> Option<Predicate<usize>> {
    Some(Predicate(ScalarExpr::Column(2)))
}

fn planner_node(
    payload: PhysicalASAPOperatorPayload,
    fields: &[(&str, FieldDataType, bool)],
) -> PhysicalASAPDAGNode {
    PhysicalASAPDAGNode {
        id: 1,
        payload,
        output_state: planner_types::ir::properties::ExecutionDataState::QUERY_ROWS,
        lifetime: Default::default(),
        parameters: None,
        output_schema: planner_types::ir::schema::Schema::new(
            fields
                .iter()
                .map(|(name, dtype, nullable)| Field {
                    name: (*name).into(),
                    dtype: dtype.clone(),
                    nullable: *nullable,
                })
                .collect(),
        ),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    }
}

fn round_trip(operator: Operator) -> Operator {
    serde_json::from_slice(&serde_json::to_vec(&operator).unwrap()).unwrap()
}

/// Per-measure filters keep every group: a filtered COUNT reads 0 and a
/// filtered SUM reads NULL for a group with no kept row, and an unfiltered
/// measure beside them still sees every row. The filters survive
/// serialization.
#[test]
fn measure_filters_keep_groups_without_matching_rows() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::operator::{AggIntent, GroupKeys, Reduction as Plan};

    let (input, rows) = filtered_input();
    let plain = |t: DataType| FieldDataType::Plain(t);
    let node = planner_node(
        PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Plan::Reduce(GroupKeys::by(vec![0]))),
            measures: vec![
                Slot::Value(AggIntent::Count),
                Slot::Value(AggIntent::Sum { col: Some(1) }),
                Slot::Value(AggIntent::Count),
            ],
            output_names: vec!["c".into(), "s".into(), "all".into()],
            filters: vec![keep(), keep(), None],
            having: None,
            child: 0,
        }),
        &[
            ("g", plain(DataType::Utf8), false),
            ("c", plain(DataType::Int64), false),
            ("s", plain(DataType::Float64), true),
            ("all", plain(DataType::Int64), false),
        ],
    );
    let operator = round_trip(compile_node(&node, std::slice::from_ref(&input), true).unwrap());
    assert_eq!(
        printed(&unary(input, vec![rows], operator)),
        ["a 1 1.0 2", "b 0 NULL 1", "c 1 4.0 1"]
    );
}

/// A filtered SUM is NULL for a group without a kept row, so a plan that
/// declares it non-null does not bind.
#[test]
fn filtered_sum_declared_non_null_is_rejected() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::operator::{AggIntent, GroupKeys, Reduction as Plan};
    let (input, _) = filtered_input();
    let node = planner_node(
        PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(Plan::Reduce(GroupKeys::by(vec![0]))),
            measures: vec![Slot::Value(AggIntent::Sum { col: Some(1) })],
            output_names: vec!["s".into()],
            filters: vec![keep()],
            having: None,
            child: 0,
        }),
        &[
            ("g", FieldDataType::Plain(DataType::Utf8), false),
            ("s", FieldDataType::Plain(DataType::Float64), false),
        ],
    );
    assert!(compile_node(&node, &[input], true).is_err());
}

/// A filtered `SummaryAgg` updates its state only from kept rows but keeps
/// a state for every group: an exact count reads 0 and a KLL quantile,
/// declared nullable, reads NULL for the group with no kept row. The
/// filter survives serialization.
#[test]
fn filtered_summary_build_keeps_empty_groups() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::operator::{GroupKeys, Reduction as Plan};
    use planner_types::ir::scalar::ColumnRef;
    use planner_types::ir::ASAPOp;
    use planner_types::summary_type::{
        ExactKind, ExactParams, SketchAlgorithm, SketchStatistic, SummaryUpdate,
    };
    let (input, rows) = filtered_input();
    let kll = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let count = FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count);
    let cases = [
        (
            kll,
            ASAPOp::SummaryEstimate {
                summary_input: 0,
                query: SketchStatistic::Quantile { q: 0.5 },
            },
            (DataType::Float64, true),
            ["a 1.0", "b NULL", "c 4.0"],
        ),
        (
            count,
            ASAPOp::FinalizeExactAccumulator {
                child: 0,
                counter_readout: None,
                variance_readout: None,
            },
            (DataType::Int64, false),
            ["a 1", "b 0", "c 1"],
        ),
    ];
    for (family, read, (result, nullable), expected) in cases {
        let mut build = planner_node(
            PhysicalASAPOperatorPayload::ASAP(ASAPOp::SummaryAgg {
                child: 0,
                summary_type: family.clone(),
                input: SummaryUpdate::column(ColumnRef::Named("x".into())),
                reduction: Plan::Reduce(GroupKeys::by(vec![0])),
                filter: keep(),
            }),
            &[
                ("g", FieldDataType::Plain(DataType::Utf8), false),
                ("state", family, false),
            ],
        );
        asap_executor::physical_planner::test_support::set_build_parameters([&mut build], None);
        let build = round_trip(compile_node(&build, std::slice::from_ref(&input), true).unwrap());
        let read = planner_node(
            PhysicalASAPOperatorPayload::ASAP(read),
            &[
                ("g", FieldDataType::Plain(DataType::Utf8), false),
                ("value", FieldDataType::Plain(result), nullable),
            ],
        );
        let read = compile_node(&read, &[build.schema()], true).unwrap();
        let mut dag = PhysicalDAG::default();
        dag.add(
            0,
            vec![],
            Operator::source(
                input.clone(),
                vec![Batch::try_new(input.clone(), rows.clone()).unwrap()],
            )
            .unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(1, vec![0], build, Lifetime::None).unwrap();
        dag.add(2, vec![1], read, Lifetime::None).unwrap();
        assert_eq!(printed(&collect(&dag, 2)), expected);
    }
}

/// A filtered `SummaryAgg` timed at ingestion binds, as the same build
/// unfiltered does: an ingestion run reads the rows its filter reads.
#[test]
fn filtered_summary_build_binds_at_ingestion_time() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::operator::{GroupKeys, Reduction as Plan};
    use planner_types::ir::properties::ExecutionDataState;
    use planner_types::ir::scalar::ColumnRef;
    use planner_types::ir::ASAPOp;
    use planner_types::summary_type::{ExactKind, ExactParams, SummaryUpdate};
    let (input, _) = filtered_input();
    let family = FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count);
    let build = |filter| {
        let mut node = planner_node(
            PhysicalASAPOperatorPayload::ASAP(ASAPOp::SummaryAgg {
                child: 0,
                summary_type: family.clone(),
                input: SummaryUpdate::column(ColumnRef::Named("x".into())),
                reduction: Plan::Reduce(GroupKeys::by(vec![0])),
                filter,
            }),
            &[
                ("g", FieldDataType::Plain(DataType::Utf8), false),
                ("state", family.clone(), false),
            ],
        );
        node.output_state = ExecutionDataState::INGESTION_SUMMARY;
        compile_node(&node, std::slice::from_ref(&input), true)
    };
    assert!(build(None).is_ok());
    assert!(build(keep()).is_ok());
}

/// PromQL never emits per-measure filters, and over PromQL series identity a
/// filtered measure's empty group would be a NULL its non-nullable output
/// cannot hold, so the filter is rejected there.
#[test]
fn measure_filters_are_rejected_over_promql_series_identity() {
    let mut input = (*schema(&[
        (
            planner_types::ir::schema::PROMQL_SERIES_IDENTITY,
            DataType::Utf8,
            false,
        ),
        ("x", DataType::Float64, false),
        ("keep", DataType::Bool, true),
    ]))
    .clone();
    input.closed = true;
    let input = Arc::new(input);
    assert!(input.has_promql_series_identity());
    let aggregate = Operator::aggregate(
        input.clone(),
        vec![0],
        vec![("m".into(), Reduction::Min(1))],
    )
    .unwrap();
    let error = aggregate
        .with_measure_filters(vec![Some(Expression::Column(2))])
        .err()
        .expect("filtered measure over PromQL series identity");
    assert!(error.to_string().contains("PromQL"), "{error}");
}

/// An exact aggregate node over `input` with one `measure` named `name`,
/// whose output is one non-null `dtype` column.
fn exact_aggregate_node(
    measure: planner_types::ir::operator::AggIntent,
    name: &str,
    dtype: DataType,
) -> PhysicalASAPDAGNode {
    use planner_types::ir::operator::{GroupKeys, Reduction as PlanReduction};
    use planner_types::ir::properties::ExecutionDataState;
    PhysicalASAPDAGNode {
        id: 1,
        payload: PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(PlanReduction::Reduce(GroupKeys::by(vec![]))),
            measures: vec![Slot::Value(measure)],
            output_names: vec![name.into()],
            filters: vec![],
            having: None,
            child: 0,
        }),
        output_state: ExecutionDataState::QUERY_ROWS,
        lifetime: Default::default(),
        parameters: None,
        output_schema: (*schema(&[(name, dtype, false)])).clone(),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    }
}

// A global aggregate follows the result kind of the rows it reads, not
// whether they carry a series identity column. Over `[job, v]`, the output
// of `max by (job) (m)` (no identity column), PromQL's `sum(…)`, `avg`,
// `min`, `max`, `quantile(0.5, …)`, `stddev` and `stdvar` are non-null and
// answer no sample over an empty vector; over the same columns as a SQL
// relation they are nullable and answer one NULL row over no row. Over jobs
// a (1) and b (3) both answer 4, 2, 1, 3, 2, 1 and 1 (mean 2, population
// variance ((1 - 2)² + (3 - 2)²) / 2 = 1).
#[test]
fn a_global_aggregate_follows_its_input_rows_kind() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::operator::AggIntent;

    let input = schema(&[
        ("job", DataType::Utf8, false),
        ("v", DataType::Float64, false),
    ]);
    let rows = vec![
        vec![Value::Utf8("a".into()), Value::Float64(1.0)],
        vec![Value::Utf8("b".into()), Value::Float64(3.0)],
    ];
    for (measure, expected) in [
        (AggIntent::Sum { col: Some(1) }, 4.0),
        (AggIntent::Avg { col: Some(1) }, 2.0),
        (AggIntent::Min { col: Some(1) }, 1.0),
        (AggIntent::Max { col: Some(1) }, 3.0),
        (
            AggIntent::Quantile {
                col: Some(1),
                q: Slot::Value(0.5),
            },
            2.0,
        ),
        (
            AggIntent::StdDev {
                col: Some(1),
                population: true,
            },
            1.0,
        ),
        (
            AggIntent::Variance {
                col: Some(1),
                population: true,
            },
            1.0,
        ),
    ] {
        let mut node = exact_aggregate_node(measure.clone(), "value", DataType::Float64);
        // A PromQL vector: non-null, no sample over an empty vector.
        let promql = compile_node(&node, std::slice::from_ref(&input), false)
            .unwrap_or_else(|error| panic!("{measure:?}: {error}"));
        assert!(
            unary(input.clone(), vec![], promql.clone()).is_empty(),
            "{measure:?}"
        );
        let answer = unary(input.clone(), vec![rows.clone()], promql);
        assert!(
            matches!(answer.as_slice(), [row] if matches!(row[0], Value::Float64(v) if v == expected)),
            "{measure:?}: {answer:?}"
        );
        // A SQL relation: NULL over no row, so a non-null output is refused.
        assert!(compile_node(&node, std::slice::from_ref(&input), true).is_err());
        node.output_schema.fields[0].nullable = true;
        // The rule survives serialization.
        let sql = round_trip(
            compile_node(&node, std::slice::from_ref(&input), true)
                .unwrap_or_else(|error| panic!("{measure:?}: {error}")),
        );
        let empty = unary(input.clone(), vec![], sql.clone());
        assert!(
            matches!(empty.as_slice(), [row] if matches!(row[0], Value::Null)),
            "{measure:?}: {empty:?}"
        );
        let answer = unary(input.clone(), vec![rows.clone()], sql);
        assert!(
            matches!(answer.as_slice(), [row] if matches!(row[0], Value::Float64(v) if v == expected)),
            "{measure:?}: {answer:?}"
        );
    }
}

// Exact frequency intents bind to native reducers over typed keys, without a
// sketch or numeric key conversion; empty and all-NULL input give 0.
#[test]
fn exact_frequency_intents_execute_typed_keys_and_empty_input() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::operator::AggIntent;

    for (dtype, values) in [
        (
            DataType::Utf8,
            vec![Value::Utf8("a".into()), Value::Utf8("b".into())],
        ),
        (
            DataType::Int64,
            vec![
                Value::Int64(9_007_199_254_740_992),
                Value::Int64(9_007_199_254_740_993),
            ],
        ),
        (DataType::Bool, vec![Value::Bool(false), Value::Bool(true)]),
        (
            DataType::Float64,
            vec![Value::Float64(-0.0), Value::Float64(1.0)],
        ),
    ] {
        let input = schema(&[("key", dtype, true)]);
        for (measure, name, expected) in [
            (
                AggIntent::FrequencyL2 { col: Some(0) },
                "frequency_l2",
                8.0_f64.sqrt(),
            ),
            (
                AggIntent::FrequencyEntropy { col: Some(0) },
                "frequency_entropy",
                1.0,
            ),
        ] {
            let node = exact_aggregate_node(measure, name, DataType::Float64);
            let operator = compile_node(&node, std::slice::from_ref(&input), true)
                .expect("exact frequency intent binds");
            let rows = values
                .iter()
                .flat_map(|v| [vec![v.clone()], vec![v.clone()]])
                .chain([vec![Value::Null]])
                .collect();
            let result = unary(input.clone(), vec![rows], operator.clone());
            assert!(
                matches!(result[0][0], Value::Float64(v) if (v - expected).abs() < 1e-12),
                "{name}: {result:?}"
            );
            for batches in [vec![], vec![vec![vec![Value::Null]]]] {
                let result = unary(input.clone(), batches, operator.clone());
                assert!(matches!(result[0][0], Value::Float64(v) if v == 0.0));
            }
        }
    }
}

// Each group gets its own frequency population, with one canonical
// signed-zero identity; entropy is in bits.
#[test]
fn exact_frequency_grouping_and_entropy_bits() {
    let input = schema(&[
        ("group", DataType::Int64, false),
        ("key", DataType::Float64, true),
    ]);
    let operator = Operator::aggregate(
        input.clone(),
        vec![0],
        vec![
            ("l2".into(), Reduction::FrequencyL2(1)),
            ("entropy".into(), Reduction::FrequencyEntropy(1)),
        ],
    )
    .unwrap();
    let rows = vec![
        vec![Value::Int64(1), Value::Float64(-0.0)],
        vec![Value::Int64(1), Value::Float64(0.0)],
        vec![Value::Int64(1), Value::Float64(0.0)],
        vec![Value::Int64(1), Value::Float64(1.0)],
        vec![Value::Int64(2), Value::Float64(2.0)],
        vec![Value::Int64(2), Value::Null],
        vec![Value::Int64(3), Value::Null],
    ];
    let result = unary(input.clone(), vec![rows], operator.clone());
    assert_eq!(result.len(), 3);
    let expected_entropy = -0.75_f64 * 0.75_f64.log2() - 0.25_f64 * 0.25_f64.log2();
    for (row, l2, entropy) in [
        (&result[0], 10.0_f64.sqrt(), expected_entropy),
        (&result[1], 1.0, 0.0),
        (&result[2], 0.0, 0.0),
    ] {
        assert!(matches!(row[1], Value::Float64(v) if (v - l2).abs() < 1e-12));
        assert!(matches!(row[2], Value::Float64(v) if (v - entropy).abs() < 1e-12));
    }
    assert!(unary(input, vec![], operator).is_empty());
}

// A non-finite floating identity is an error, not a frequency key.
#[test]
fn exact_frequency_rejects_non_finite_identities() {
    let input = schema(&[("key", DataType::Float64, false)]);
    let operator = Operator::aggregate(
        input.clone(),
        vec![],
        vec![("l2".into(), Reduction::FrequencyL2(0))],
    )
    .unwrap();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(
            input.clone(),
            vec![Batch::try_new(input, vec![vec![Value::Float64(f64::INFINITY)]]).unwrap()],
        )
        .unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], operator, Lifetime::None).unwrap();
    let run = context();
    let result = block_on(async {
        let mut stream = dag.execute(&[1], run.clone()).unwrap().remove(0);
        stream.next().await.unwrap()
    });
    assert!(result.is_err());
}

// Exact distinct binding keeps typed tuples, skips any tuple with a NULL
// and returns zero on no input.
#[test]
fn exact_cardinality_binds_and_executes_typed_tuples() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::operator::AggIntent;

    let input = schema(&[
        ("key", DataType::Int64, true),
        ("tag", DataType::Utf8, true),
    ]);
    for (cols, expected) in [(vec![0], 2), (vec![0, 1], 3)] {
        let node =
            exact_aggregate_node(AggIntent::Cardinality { cols }, "distinct", DataType::Int64);
        let operator = compile_node(&node, std::slice::from_ref(&input), true)
            .expect("exact distinct intent binds");
        let rows = vec![
            vec![Value::Int64(9_007_199_254_740_992), Value::Utf8("a".into())],
            vec![Value::Int64(9_007_199_254_740_992), Value::Utf8("a".into())],
            vec![Value::Int64(9_007_199_254_740_992), Value::Utf8("b".into())],
            vec![Value::Int64(9_007_199_254_740_993), Value::Utf8("a".into())],
            vec![Value::Null, Value::Utf8("c".into())],
        ];
        let result = unary(input.clone(), vec![rows], operator.clone());
        assert!(matches!(result[0][0], Value::Int64(v) if v == expected));
        for rows in [vec![], vec![vec![Value::Null, Value::Null]]] {
            let result = unary(input.clone(), vec![rows], operator.clone());
            assert!(matches!(result[0][0], Value::Int64(0)));
        }
    }
}

// Distinct uses grouped equality: signed zero and NaN payloads each form one
// identity.
#[test]
fn exact_cardinality_grouping_normalizes_float_identities() {
    let input = schema(&[
        ("group", DataType::Int64, false),
        ("key", DataType::Float64, true),
    ]);
    let operator = Operator::aggregate(
        input.clone(),
        vec![0],
        vec![("distinct".into(), Reduction::Cardinality(vec![1]))],
    )
    .unwrap();
    let result = unary(
        input,
        vec![vec![
            vec![Value::Int64(1), Value::Float64(0.0)],
            vec![Value::Int64(1), Value::Float64(-0.0)],
            vec![Value::Int64(1), Value::Float64(f64::NAN)],
            vec![
                Value::Int64(1),
                Value::Float64(f64::from_bits(f64::NAN.to_bits() + 1)),
            ],
            vec![Value::Int64(2), Value::Null],
        ]],
        operator,
    );
    assert!(matches!(
        result[0].as_slice(),
        [Value::Int64(1), Value::Int64(2)]
    ));
    assert!(matches!(
        result[1].as_slice(),
        [Value::Int64(2), Value::Int64(0)]
    ));
}

/// The value of row `row`'s column `column`: `Some` float, `None` for NULL.
fn float_at(rows: &[Vec<Value>], row: usize, column: usize) -> Option<f64> {
    match rows[row][column] {
        Value::Float64(value) => Some(value),
        Value::Null => None,
        ref other => panic!("a DOUBLE: {other:?}"),
    }
}

fn floats(values: &[Option<f64>]) -> Vec<Vec<Value>> {
    values
        .iter()
        .map(|v| vec![v.map_or(Value::Null, Value::Float64)])
        .collect()
}

/// SQL `STDDEV`/`VAR_SAMP` and `STDDEV_POP`/`VAR_POP` as DataFusion and
/// Postgres define them: NULLs ignored; the sample forms NULL for fewer
/// than two values, the population forms for none; NaN once a value is
/// NaN or infinite.
#[test]
fn sql_variance_and_stddev_follow_their_definitions() {
    let input = schema(&[("v", DataType::Float64, true)]);
    let measures = || {
        vec![
            (
                "var_pop".into(),
                Reduction::Variance {
                    column: 0,
                    population: true,
                },
            ),
            (
                "var_samp".into(),
                Reduction::Variance {
                    column: 0,
                    population: false,
                },
            ),
            (
                "stddev_pop".into(),
                Reduction::StdDev {
                    column: 0,
                    population: true,
                },
            ),
            (
                "stddev_samp".into(),
                Reduction::StdDev {
                    column: 0,
                    population: false,
                },
            ),
        ]
    };
    let run = |values: &[Option<f64>]| {
        // A global SQL aggregate: one row also over no input row.
        let op = Operator::aggregate(input.clone(), vec![], measures())
            .unwrap()
            .with_emit_empty_global(true, None)
            .unwrap();
        let rows = unary(input.clone(), vec![floats(values)], op);
        (0..4).map(|c| float_at(&rows, 0, c)).collect::<Vec<_>>()
    };
    let close = |got: Vec<Option<f64>>, expected: [Option<f64>; 4]| {
        for (got, expected) in got.iter().zip(expected) {
            match (got, expected) {
                (Some(a), Some(b)) => assert!((a - b).abs() < 1e-12, "{got:?} vs {expected:?}"),
                _ => assert_eq!(*got, expected),
            }
        }
    };
    // 1, 2, 4 and a NULL: mean 7/3, squared deviations 14/3.
    close(
        run(&[Some(1.), None, Some(2.), Some(4.)]),
        [
            Some(14. / 9.),
            Some(7. / 3.),
            Some((14f64 / 9.).sqrt()),
            Some((7f64 / 3.).sqrt()),
        ],
    );
    close(run(&[Some(5.)]), [Some(0.), None, Some(0.), None]);
    close(run(&[None]), [None, None, None, None]);
    close(run(&[]), [None, None, None, None]);
    for poison in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        for values in [[Some(poison), Some(1.)], [Some(1.), Some(poison)]] {
            assert!(run(&values).iter().all(|v| v.unwrap().is_nan()));
        }
    }
    // An Int64 column reads as Float64.
    let integers = schema(&[("v", DataType::Int64, false)]);
    let op = Operator::aggregate(
        integers.clone(),
        vec![],
        vec![(
            "var_samp".into(),
            Reduction::Variance {
                column: 0,
                population: false,
            },
        )],
    )
    .unwrap();
    let rows = unary(
        integers,
        vec![vec![vec![Value::Int64(1)], vec![Value::Int64(3)]]],
        op,
    );
    assert_eq!(float_at(&rows, 0, 0), Some(2.));
}

/// Over PromQL series, `stddev` and `stdvar` are population statistics
/// (Welford's update, as Prometheus computes them): a single value has
/// deviation 0, a single infinite one NaN.
#[test]
fn promql_stddev_of_one_series() {
    let mut input = (*schema(&[
        (
            planner_types::ir::schema::PROMQL_SERIES_IDENTITY,
            DataType::Utf8,
            false,
        ),
        ("value", DataType::Float64, false),
    ]))
    .clone();
    input.closed = true;
    let input = Arc::new(input);
    for (value, expected) in [(3., 0.), (f64::INFINITY, f64::NAN)] {
        let op = Operator::aggregate(
            input.clone(),
            vec![],
            vec![(
                "stddev".into(),
                Reduction::StdDev {
                    column: 1,
                    population: true,
                },
            )],
        )
        .unwrap();
        let rows = unary(
            input.clone(),
            vec![vec![vec![Value::Utf8("{}".into()), Value::Float64(value)]]],
            op,
        );
        let got = float_at(&rows, 0, 0).unwrap();
        assert!(
            got == expected || (got.is_nan() && expected.is_nan()),
            "{got}"
        );
    }
}

/// SQL `corr` as DataFusion computes it: over the rows where both inputs
/// are non-NULL, NULL for fewer than two, a constant input, or one input's
/// NaN; NaN when both have one.
#[test]
fn correlation_follows_datafusion() {
    let input = schema(&[
        ("a", DataType::Float64, true),
        ("b", DataType::Float64, true),
    ]);
    let run = |pairs: &[(Option<f64>, Option<f64>)]| {
        let op = Operator::aggregate(
            input.clone(),
            vec![],
            vec![("corr".into(), Reduction::PearsonCorr { left: 0, right: 1 })],
        )
        .unwrap()
        // A global SQL aggregate: one row also over no input row.
        .with_emit_empty_global(true, None)
        .unwrap();
        let rows = pairs
            .iter()
            .map(|(a, b)| {
                vec![
                    a.map_or(Value::Null, Value::Float64),
                    b.map_or(Value::Null, Value::Float64),
                ]
            })
            .collect();
        float_at(&unary(input.clone(), vec![rows], op), 0, 0)
    };
    let line = [
        (Some(1.), Some(3.)),
        (Some(2.), Some(5.)),
        (Some(3.), Some(7.)),
    ];
    assert!((run(&line).unwrap() - 1.).abs() < 1e-12);
    let falling = [(Some(1.), Some(3.)), (Some(2.), Some(1.)), (None, Some(9.))];
    assert!((run(&falling).unwrap() + 1.).abs() < 1e-12);
    // (1, 1), (2, 3), (3, 2): covariance 1/3, both variances 2/3.
    let scattered = [
        (Some(1.), Some(1.)),
        (Some(2.), Some(3.)),
        (Some(3.), Some(2.)),
    ];
    assert!((run(&scattered).unwrap() - 0.5).abs() < 1e-12);
    assert_eq!(run(&[(Some(1.), Some(2.))]), None);
    assert_eq!(run(&[]), None);
    assert_eq!(run(&[(Some(1.), Some(2.)), (Some(1.), Some(5.))]), None);
    assert_eq!(
        run(&[(Some(1.), Some(2.)), (Some(f64::NAN), Some(5.))]),
        None
    );
    assert!(
        run(&[(Some(1.), Some(2.)), (Some(f64::NAN), Some(f64::NAN))])
            .unwrap()
            .is_nan()
    );
}

/// PromQL `group` is 1 for every group, whatever its values.
#[test]
fn group_is_one_per_group() {
    let input = schema(&[
        ("job", DataType::Utf8, false),
        ("v", DataType::Float64, false),
    ]);
    let op = Operator::aggregate(
        input.clone(),
        vec![0],
        vec![("group".into(), Reduction::Group)],
    )
    .unwrap();
    let rows = unary(
        input,
        vec![vec![
            vec![Value::Utf8("a".into()), Value::Float64(f64::NAN)],
            vec![Value::Utf8("a".into()), Value::Float64(-3.)],
            vec![Value::Utf8("b".into()), Value::Float64(0.)],
        ]],
        op,
    );
    assert_eq!(rows.len(), 2);
    assert!((0..2).all(|row| float_at(&rows, row, 1) == Some(1.)));
}

/// `count_values` labels a value as Go's `FormatFloat(v, 'f', -1, 64)`
/// writes it: the shortest round-tripping decimal, never an exponent.
#[test]
fn float_text_matches_go_format_float() {
    let input = schema(&[("v", DataType::Float64, false)]);
    let cases = [
        (1., "1"),
        (2.5, "2.5"),
        (0.1, "0.1"),
        (-0., "-0"),
        (1e21, "1000000000000000000000"),
        (1e-7, "0.0000001"),
        (f64::NAN, "NaN"),
        (f64::INFINITY, "+Inf"),
        (f64::NEG_INFINITY, "-Inf"),
    ];
    let op = Operator::project(
        input.clone(),
        vec![("text".into(), Expression::FloatText(0))],
    )
    .unwrap();
    let rows = unary(
        input,
        vec![cases
            .iter()
            .map(|(v, _)| vec![Value::Float64(*v)])
            .collect()],
        op,
    );
    for (row, (_, text)) in rows.iter().zip(cases) {
        assert!(
            matches!(&row[0], Value::Utf8(got) if got.as_ref() == text),
            "{row:?} vs {text}"
        );
    }
}

/// A compiled sketch evaluation records what its value is read as, so a
/// round trip is exact: a SQL distinct count (a column) stays Int64 and a
/// per-series one Float64. A serialized evaluation whose output type
/// differs from its statistic's `output_type` for the recorded read, or
/// that records none, is refused.
#[test]
fn a_sketch_evaluation_round_trips_with_what_it_is_read_as() {
    use planner_types::summary_type::{ReadoutValue, SketchAlgorithm, SketchStatistic};
    let state: SchemaRef = Arc::new(planner_types::ir::schema::Schema::new(vec![
        Field::plain("g", DataType::Utf8, false),
        Field::new("state", FieldDataType::Sketch(SketchAlgorithm::HLL), false),
    ]));
    let distinct = |read_as| {
        Operator::sketch_evaluation(state.clone(), 1, SketchStatistic::Cardinality, read_as)
            .unwrap()
    };
    for (read_as, dtype) in [
        (ReadoutValue::Column, DataType::Int64),
        (ReadoutValue::SeriesSample, DataType::Float64),
    ] {
        let operator = round_trip(distinct(read_as));
        assert_eq!(
            operator.schema().fields[1].dtype,
            FieldDataType::Plain(dtype)
        );
    }
    // The column count's JSON, edited.
    let column = serde_json::to_value(distinct(ReadoutValue::Column)).unwrap();
    let with = |edit: &dyn Fn(&mut serde_json::Value)| {
        let mut json = column.clone();
        edit(&mut json);
        serde_json::from_value::<Operator>(json)
    };
    assert!(with(&|_| {}).is_ok());
    for dtype in ["float64", "utf8"] {
        let error = with(&|json| {
            json["output"]["fields"][1]["dtype"] = serde_json::json!({ "Plain": dtype });
        })
        .err()
        .unwrap_or_else(|| panic!("a column count declared {dtype} was accepted"));
        assert!(
            error.to_string().contains("native output type differs"),
            "{dtype}: {error}"
        );
    }
    let kind = column["kind"]
        .as_object()
        .and_then(|kind| kind.keys().next().cloned())
        .unwrap();
    let error = with(&|json| {
        json["kind"][&kind]
            .as_object_mut()
            .unwrap()
            .remove("read_as");
    })
    .err()
    .expect("an evaluation without its read was accepted");
    assert!(error.to_string().contains("read as"), "{error}");
    // Read as a series sample (Float64), but declared Int64.
    let error = with(&|json| {
        json["kind"][&kind]["read_as"] = serde_json::json!("SeriesSample");
    })
    .err()
    .expect("a series-sample count declared Int64 was accepted");
    assert!(
        error.to_string().contains("native output type differs"),
        "{error}"
    );
    // An exact evaluation records no read.
    use asap_executor::summary_kernels::exact::ExactEvaluation;
    use planner_types::summary_type::{ExactKind, ExactParams};
    let exact_state: SchemaRef = Arc::new(planner_types::ir::schema::Schema::new(vec![
        Field::plain("g", DataType::Utf8, false),
        Field::new(
            "state",
            FieldDataType::ExactAggregate(ExactKind::Count, ExactParams::Count),
            false,
        ),
    ]));
    let exact = Operator::exact_evaluation(
        exact_state,
        1,
        ExactEvaluation {
            statistic: ExactKind::Count,
            counter_readout: None,
            variance_readout: None,
            lookback_ms: None,
            offset_ms: 0,
            anchored_at_ms: None,
        },
    )
    .unwrap();
    let mut json = serde_json::to_value(&exact).unwrap();
    assert!(serde_json::from_value::<Operator>(json.clone()).is_ok());
    json["kind"][&kind]["read_as"] = serde_json::json!("Column");
    let error = serde_json::from_value::<Operator>(json)
        .err()
        .expect("an exact evaluation with a read was accepted");
    assert!(error.to_string().contains("read as"), "{error}");
}

/// A readout typed alike whichever build it reads (a quantile) compiles as
/// one node, and a type its statistic does not give is refused; a count,
/// whose type depends on the build, compiles only within its plan.
#[test]
fn a_sketch_readout_compiled_alone_takes_its_statistics_type() {
    use asap_executor::physical_planner::compile_node;
    use planner_types::ir::scalar::ColumnRef;
    use planner_types::ir::ASAPOp;
    use planner_types::summary_type::{SketchAlgorithm, SketchStatistic};
    let compiled = |algorithm: SketchAlgorithm, query: SketchStatistic, dtype: DataType| {
        let state: SchemaRef = Arc::new(planner_types::ir::schema::Schema::new(vec![
            Field::plain("g", DataType::Utf8, false),
            Field::new("state", FieldDataType::Sketch(algorithm), false),
        ]));
        let read = planner_node(
            PhysicalASAPOperatorPayload::ASAP(ASAPOp::SummaryEstimate {
                summary_input: 0,
                query,
            }),
            &[
                ("g", FieldDataType::Plain(DataType::Utf8), false),
                ("value", FieldDataType::Plain(dtype), false),
            ],
        );
        compile_node(&read, &[state], true)
    };
    let median = SketchStatistic::Quantile { q: 0.5 };
    assert!(compiled(SketchAlgorithm::KLL, median.clone(), DataType::Float64).is_ok());
    for dtype in [DataType::Int64, DataType::Utf8] {
        let error = compiled(SketchAlgorithm::KLL, median.clone(), dtype.clone())
            .err()
            .unwrap_or_else(|| panic!("a quantile declared {dtype:?} was accepted"));
        assert!(
            error.to_string().contains("native output type differs"),
            "{dtype:?}: {error}"
        );
    }
    let total = SketchStatistic::PointCount {
        key: ColumnRef::SampleValue,
        value: None,
    };
    let error = compiled(SketchAlgorithm::CountMinSketch, total, DataType::Int64)
        .err()
        .expect("a count compiled without its build");
    assert!(
        error.to_string().contains("depends on the build"),
        "{error}"
    );
}
