use super::*;

fn empty_dag() -> PhysicalASAPDAG {
    PhysicalASAPDAG {
        nodes: vec![],
        edges: vec![],
        roots: vec![],
        scalar_roots: vec![],
    }
}

/// An empty DAG (no roots) is invalid.
#[test]
fn an_empty_dag_is_invalid() {
    assert!(matches!(
        compile(&empty_dag(), &[], &[]),
        Err(Error::Invalid(_))
    ));
}

/// The refresh of a `TimeShift(5m)` materialized at ingestion time over an
/// ingestion-time chain, the shift its compile root: the chain slot is read
/// unbounded, so the refresh is refused ("read unbounded"), whether the
/// shift is the root or another node reads it. How a stored shift stamps
/// its rows is not defined in the executor yet.
#[test]
fn a_stored_time_shift_over_a_chain_reads_the_chain_unbounded() {
    use planner_types::ir::operator::Reduction as IrReduction;
    use planner_types::ir::properties::ExecutionDataState;
    use planner_types::ir::schema::Schema;
    use planner_types::stages::{Lifetime, StorageMedium};
    use planner_types::summary_type::{ExactKind, ExactParams, SummaryUpdate};
    let stored = |id: PhysicalASAPNodeId, payload: Payload| PhysicalASAPDAGNode {
        id,
        payload,
        output_state: ExecutionDataState::INGESTION_ROWS,
        lifetime: Lifetime::AcrossEvaluations(StorageMedium::Memory),
        parameters: None,
        output_schema: Schema::default(),
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    };
    let chain = stored(
        0,
        Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
            child: 0,
            summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: IrReduction::PerEntity,
            filter: None,
            tumbling_window_width_ms: 60_000,
        }),
    );
    let shift = stored(
        1,
        Payload::NonASAP(NonASAPOp::TimeShift {
            shift: planner_types::ir::operator::arguments::TimeShift {
                offset_ms: 300_000,
                at: None,
            },
            child: 0,
        }),
    );
    let nodes: BTreeMap<NodeId, &PhysicalASAPDAGNode> = [(0, &chain), (1, &shift)].into();
    let consumers: BTreeMap<NodeId, Vec<NodeId>> = [(0, vec![1])].into();
    let dependencies: BTreeMap<NodeId, Vec<NodeId>> = [(1, vec![0])].into();
    for roots in [BTreeSet::from([1]), BTreeSet::new()] {
        let graph = CompileGraph {
            nodes: &nodes,
            dependencies: &dependencies,
            consumers: &consumers,
            roots: &roots,
        };
        assert_eq!(window_read_above(0, &graph), None);
    }
}

/// A global merge (`group_by: Some([])`) of summary states built from a SQL
/// table's rows reads a `Relation`, so it keeps SQL's one row over no input
/// rows, also when another summary operator sits between the build and the
/// merge: `SummaryMerge([]) ← SummarySubtract ← SummaryAgg ← Scan(t)`, and
/// over a key selection (a semi-join of the states with a free variable relation),
/// which may select no state: the merge returns SQL's one row (a count of
/// 0). Over a PromQL series scan the same tree
/// reads an instant vector (no row over an empty vector).
#[test]
fn a_global_merge_reads_the_rows_its_states_were_built_from() {
    use planner_types::ir::operator::arguments::{JoinKind, Source};
    use planner_types::ir::operator::Reduction as IrReduction;
    use planner_types::ir::scalar::ScalarValue;
    use planner_types::ir::schema::Schema;
    use planner_types::ir::{FreeVariableId, Operator as IrOperator, Predicate, ScalarExpr};
    use planner_types::summary_type::{ExactKind, ExactParams, SummaryUpdate};
    use std::rc::Rc;
    let node = |operator| Rc::new(OperatorNode::with_schema(operator, Schema::default()));
    for (source, expected) in [
        (
            Source::Table {
                table_ref: "t".into(),
            },
            OperatorResultKind::Relation,
        ),
        (
            Source::TimeSeries { metric: "m".into() },
            OperatorResultKind::InstantVector,
        ),
    ] {
        let scan = node(IrOperator::NonASAP(NonASAPOp::Scan {
            source,
            predicates: vec![],
            schema: Schema::default(),
        }));
        let build = node(IrOperator::ASAP(ASAPOp::SummaryAgg {
            child: scan,
            summary_type: FieldDataType::ExactAggregate(ExactKind::Sum, ExactParams::Sum),
            input: SummaryUpdate::column(ColumnRef::SampleValue),
            reduction: IrReduction::PerEntity,
            filter: None,
        }));
        let subtract = node(IrOperator::ASAP(ASAPOp::SummarySubtract {
            left: build.clone(),
            right: build.clone(),
        }));
        // The states of the keys a free variable relation binds: possibly none.
        let selected = node(IrOperator::NonASAP(NonASAPOp::Join {
            kind: JoinKind::Semi,
            pred: Predicate(ScalarExpr::Literal(ScalarValue::Boolean(true))),
            left: build.clone(),
            right: node(IrOperator::NonASAP(NonASAPOp::FreeVariableRelation {
                id: FreeVariableId::new("t.Y"),
                schema: Schema::default(),
            })),
        }));
        for states in [subtract, selected] {
            let merge = OperatorNode::with_schema(
                IrOperator::ASAP(ASAPOp::SummaryMerge {
                    children: vec![states.clone()],
                    group_by: Some(vec![]),
                }),
                Schema::default(),
            );
            assert_eq!(
                input_rows_kind(&merge),
                expected,
                "{}",
                states.operator.kind_name()
            );
        }
    }
}

/// Over every committed sketch and corpus plan snapshot, each sketch
/// `SummaryEstimate` other than top-k gets the same readout value on the
/// Planner's side (the value type the plan stores, which the Planner's IR
/// derived) and on the restored DAG the executor compiles
/// (`OperatorInput::readout_value` of its summary input): the plan stores
/// the statistic's `output_type` for that readout value.
#[test]
fn every_snapshot_estimate_reads_as_the_planner_typed_it() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../asap-planner-cli/tests");
    let mut files = vec![];
    let mut pending = vec![
        root.join("sketch_plan_snapshots"),
        root.join("corpus_snapshots"),
    ];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|e| e == "json") {
                files.push(path);
            }
        }
    }
    let mut checked = 0;
    for path in &files {
        let text = std::fs::read_to_string(path).unwrap();
        let snapshot: serde_json::Value = serde_json::from_str(&text).unwrap();
        let Some(dag) = snapshot.pointer("/selected/dag") else {
            continue;
        };
        let dag: PhysicalASAPDAG = serde_json::from_value(dag.clone())
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let restored = logical::restore(&dag).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        for node in &dag.nodes {
            let Payload::ASAP(ASAPOp::SummaryEstimate { query, .. }) = &node.payload else {
                continue;
            };
            if matches!(query, SketchStatistic::TopK { .. }) {
                continue;
            }
            let Some(ASAPOp::SummaryEstimate { summary_input, .. }) =
                restored[&(node.id as u64)].asap()
            else {
                panic!(
                    "{}: node {} restores as another operator",
                    path.display(),
                    node.id
                );
            };
            let state = summary_input
                .schema
                .fields
                .iter()
                .position(|field| !field.is_plain())
                .expect("a summary state column");
            assert_eq!(
                node.output_schema.fields[state].dtype,
                FieldDataType::Plain(query.output_type(summary_input.readout_value())),
                "{}: node {} ({query:?})",
                path.display(),
                node.id
            );
            checked += 1;
        }
    }
    assert!(
        checked > 0,
        "no sketch estimate in {} snapshots",
        files.len()
    );
}
