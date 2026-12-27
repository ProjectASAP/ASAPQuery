use asap_executor::{
    physical_planner::CompiledPhysicalDAG,
    runtime::{Limits, RunContext, Scope},
    sources::InMemoryDataStore,
    values::Batch,
};
use futures::{executor::block_on, StreamExt, TryStreamExt};
use std::sync::Arc;

/// Run `plan` against `store` and collect each root's batches.
#[allow(dead_code)]
pub fn execute(
    plan: &CompiledPhysicalDAG,
    store: InMemoryDataStore,
    scope: Scope,
) -> Vec<Vec<Batch>> {
    let dag = plan.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(scope, Limits::default()).unwrap();
    let outputs = match context.scope {
        Scope::Ingestion { .. } => {
            block_on(dag.execute_ingestion(plan.roots(), context).unwrap()).unwrap()
        }
        Scope::Query { .. } => dag
            .execute(plan.roots(), context)
            .unwrap()
            .into_iter()
            .map(|stream| block_on(stream.try_collect::<Vec<_>>()).unwrap())
            .collect(),
    };
    outputs
        .into_iter()
        .map(|batches| batches.iter().map(|batch| (**batch).clone()).collect())
        .collect()
}

/// Execute a relational DAG at query time against an in-memory connector
/// for its one scan, scan predicates included; checks that no memory stays
/// reserved afterwards.
#[allow(dead_code)]
pub fn execute_raw_rows(
    root: &std::rc::Rc<asap_types::ir::OperatorNode>,
    rows: Vec<Vec<asap_executor::values::Value>>,
) -> Vec<Vec<asap_executor::values::Value>> {
    execute_raw_rows_at(root, rows, 0)
}

/// [`execute_raw_rows`] evaluated at `evaluation_time_ms` (`now()`, and the
/// end of every trailing window).
#[allow(dead_code)]
pub fn execute_raw_rows_at(
    root: &std::rc::Rc<asap_types::ir::OperatorNode>,
    rows: Vec<Vec<asap_executor::values::Value>>,
    evaluation_time_ms: i64,
) -> Vec<Vec<asap_executor::values::Value>> {
    use asap_executor::physical_planner::compile;
    use asap_types::ir::NonASAPOp;
    use asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload;
    let wire = asap_types::test_support::forwarders::physical_asap_dag_at_query_time(root).unwrap();
    let (source, schema) = wire
        .nodes
        .iter()
        .find_map(|node| match &node.payload {
            PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan { source, .. }) => {
                Some((source.clone(), node.output_schema.clone()))
            }
            _ => None,
        })
        .expect("one scan");
    let input = Arc::new(schema);
    let batch = Batch::try_new(input.clone(), rows).unwrap();
    let store = InMemoryDataStore::default()
        .with_raw_data(source, input, vec![batch])
        .unwrap();
    let root_id = wire.roots[0] as u64;
    let plan = compile(&wire, &[], &[root_id])
        .unwrap()
        .instantiate(Arc::new(store))
        .unwrap();
    let context = RunContext::new(Scope::Query { evaluation_time_ms }, Limits::default()).unwrap();
    let result = block_on(async {
        let mut output = plan.execute(&[root_id], context.clone()).unwrap().remove(0);
        let mut rows = vec![];
        while let Some(batch) = output.next().await {
            rows.extend(batch.unwrap().to_rows());
        }
        rows
    });
    assert_eq!(context.retained_bytes(), 0);
    result
}

/// A store with raw data bound at every distinct `Scan` source of `dag`:
/// `rows(source, schema)` in that `Scan`'s schema.
#[allow(dead_code)]
pub fn raw_data_store(
    dag: &asap_types::plan::physical_asap_dag::PhysicalASAPDAG,
    mut rows: impl FnMut(
        &asap_types::ir::operator::Source,
        &asap_executor::values::SchemaRef,
    ) -> Vec<Vec<asap_executor::values::Value>>,
) -> InMemoryDataStore {
    use asap_types::ir::NonASAPOp;
    use asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload;
    let mut store = InMemoryDataStore::default();
    let mut bound = Vec::new();
    for node in &dag.nodes {
        let PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan { source, .. }) = &node.payload
        else {
            continue;
        };
        if bound.contains(source) {
            continue;
        }
        bound.push(source.clone());
        let schema = Arc::new(node.output_schema.clone());
        let batch = Batch::try_new(schema.clone(), rows(source, &schema)).unwrap();
        store = store
            .with_raw_data(source.clone(), schema, vec![batch])
            .unwrap();
    }
    store
}

/// One raw data sample: every label of its series (`__name__` included),
/// its time and value.
#[derive(Clone)]
#[allow(dead_code)]
pub struct RawDataSample {
    pub labels: std::collections::BTreeMap<String, String>,
    pub timestamp_ms: i64,
    pub value: f64,
}

/// `pairs` as a label set: `labels(&[("job", "a")])` is `{job="a"}`.
#[allow(dead_code)]
pub fn labels(pairs: &[(&str, &str)]) -> std::collections::BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// Run `root`, lowered with its series identity
/// (`with_promql_series_identity`), at query time
/// `evaluation_time_ms` over `samples`, bound at each of its `Scan`s as a
/// runtime binds them: the root's batches.
#[allow(dead_code)]
pub fn execute_series(
    root: &std::rc::Rc<asap_types::ir::OperatorNode>,
    samples: &[RawDataSample],
    evaluation_time_ms: i64,
) -> Vec<Batch> {
    use asap_executor::physical_planner::{compile, promql_rows};
    let dag = asap_types::test_support::forwarders::physical_asap_dag_at_query_time(root).unwrap();
    let store = raw_data_store(&dag, |_, schema| {
        samples
            .iter()
            .map(|s| promql_rows::series_row(schema, &s.labels, s.timestamp_ms, s.value).unwrap())
            .collect()
    });
    let roots = [dag.roots[0] as u64];
    let plan = compile(&dag, &[], &roots).unwrap_or_else(|error| panic!("compile: {error}"));
    execute(&plan, store, Scope::Query { evaluation_time_ms }).remove(0)
}

/// The labels of an answer row, from `schema`'s label columns: its series
/// identity's labels and every other non-empty text column (a label the
/// query grouped by or added).
#[allow(dead_code)]
pub fn series_labels(
    schema: &asap_types::ir::schema::Schema,
    row: &[asap_executor::values::Value],
) -> std::collections::BTreeMap<String, String> {
    use asap_executor::physical_planner::promql_rows;
    use asap_executor::values::Value;
    let mut labels = std::collections::BTreeMap::new();
    for (field, cell) in schema.fields.iter().zip(row) {
        let Value::Utf8(text) = cell else { continue };
        if field.name == asap_types::ir::schema::PROMQL_SERIES_IDENTITY {
            labels.extend(promql_rows::decode_series_identity(text).unwrap());
        } else if !text.is_empty() {
            labels.insert(field.name.clone(), text.to_string());
        }
    }
    labels
}

#[allow(dead_code)]
/// Run the planned `root` (an exact selection) at `evaluation_time_ms`, with
/// each `Scan` reading `rows(source, schema)`: the root's rows, or the
/// run's error.
pub fn run_selected_root(
    root: &std::rc::Rc<asap_types::ir::OperatorNode>,
    evaluation_time_ms: i64,
    rows: impl FnMut(
        &asap_types::ir::operator::Source,
        &asap_executor::values::SchemaRef,
    ) -> Vec<Vec<asap_executor::values::Value>>,
) -> Result<
    (
        asap_executor::values::SchemaRef,
        Vec<Vec<asap_executor::values::Value>>,
    ),
    String,
> {
    let dag = asap_planner_integration_tests::physical_export::physical_asap_dag(root);
    let store = raw_data_store(&dag, rows);
    let roots = [dag.roots[0] as u64];
    let plan = asap_executor::physical_planner::compile(&dag, &[], &roots)
        .unwrap_or_else(|error| panic!("{error}"));
    let schema = Arc::new(
        dag.nodes
            .iter()
            .find(|node| node.id as u64 == roots[0])
            .unwrap()
            .output_schema
            .clone(),
    );
    let bound = plan.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(Scope::Query { evaluation_time_ms }, Limits::default()).unwrap();
    let rows = block_on(async {
        let mut output = bound.execute(&roots, context.clone()).unwrap().remove(0);
        let mut rows = Vec::new();
        while let Some(batch) = output.next().await {
            rows.extend(batch.map_err(|error| error.to_string())?.to_rows());
        }
        Ok::<_, String>(rows)
    });
    assert_eq!(context.retained_bytes(), 0);
    Ok((schema, rows?))
}
