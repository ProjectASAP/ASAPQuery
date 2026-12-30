//! Compile logical computation to native operators with typed external inputs.
//! Compilation needs no readers; deployment resolves inputs after selection.
//! A node without a native lowering fails compilation; the deployment runtime
//! must execute it.
use crate::operators::RowWeight;
use crate::series_identity::SERIES_IDENTITY_COLUMN;
use crate::summary_kernels::exact::ExactEvaluation;
use crate::{
    operators::{Expression, Operator, Reduction, SortKey},
    plan::{Boundedness, Emission, NodeId, PhysicalDAG, PhysicalOperator, PlanProperties},
    values::SchemaRef,
    Batch, Error,
};
use planner_types::ir::operator::asap::evaluated_rows_kind;
use planner_types::ir::operator::input::OperatorInput;
use planner_types::ir::operator::tumbling_window_chain::CoverLevel;
use planner_types::ir::operator::{AggIntent, GroupKeys, Reduction as PlannerReduction};
use planner_types::ir::scalar::{ColumnRef, CompareOpKind};
use planner_types::ir::schema::{DataType, FieldDataType};
use planner_types::ir::Slot;
use planner_types::ir::{
    ASAPOp, NonASAPOp, OperatorNode, OperatorResultKind, ScalarExpr, TimeRangeKind,
};
use planner_types::plan::materialized_view::MaterializedView;
use planner_types::plan::physical_asap_dag::{
    PhysicalASAPDAG, PhysicalASAPDAGNode, PhysicalASAPNodeId,
    PhysicalASAPOperatorPayload as Payload,
};
use planner_types::plan::time_window::{
    absolute_window_computed_from, shift_ms_below_chain, InputRows, TimeIndexedPlan,
};
use planner_types::plan::TimeWindow;
use planner_types::summary_type::{
    ExactKind, ReadoutValue, SketchParams, SketchStatistic, SummaryInputExpr, SummaryTypeCapability,
};
mod logical;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

// The executor's PromQL row encoding is internal: a deployment runtime reads
// raw data at each `Scan` through its `DataStore` and derives the
// materialized views from the installable plan. The Planner's own tests
// reach it with the `test-support` feature.
#[cfg(feature = "test-support")]
pub mod promql_rows;
#[cfg(not(feature = "test-support"))]
pub(crate) mod promql_rows;

mod compiled;
pub use compiled::CompiledPhysicalDAG;

mod lowering;
mod promql_series;
mod relational;
mod scalar_refs;
mod several_operators;
mod time_window;
use time_window::{
    anchored_range_window, below_time_shifts, counter_window, first_input, node_below_shifts,
    time_range_window, time_window_operator, window_below, window_read_above, CompileGraph,
};

mod row_values;

/// Compile computation without opening or retaining deployment readers.
/// Every reachable `Scan` leaf is a raw data slot, read by its `Source`; its
/// predicates must compile over its schema. Every reachable `FreeVariableRelation`
/// leaf is a free variable relation slot, read by its free variable from the
/// run's bindings. Each of `views`
/// ([`PhysicalASAPDAG::materialized_views`]) is a materialized view slot,
/// read by its `MaterializedView`, with its node's `output_schema`; nothing
/// below it is compiled.
pub fn compile(
    dag: &PhysicalASAPDAG,
    views: &[MaterializedView],
    roots: &[NodeId],
) -> Result<CompiledPhysicalDAG, Error> {
    compile_internal(dag, views, roots)
}

#[cfg(test)]
thread_local! {
    /// Planner nodes lowered by this thread, for compile-once tests.
    static LOWERED_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Helper operators are numbered from their Planner node alone, above the u32
/// Planner ID range, so every boundary choice yields a sub-DAG of the same
/// lowering and candidate cuts need not renumber operators. A node lowering to
/// several helpers takes consecutive indices below its base.
///
/// Lowerings number their helpers from 0 up (`helper_id(id, 0)`, then 1,
/// 2, ...), except the projection a `without` grouping adds before the
/// node's own lowering ([`resolve_without`]): it takes the last index,
/// [`WITHOUT_PROJECTION_HELPER`], so no lowering's helpers reach it.
fn helper_id(node: NodeId, index: u64) -> Result<NodeId, Error> {
    if index >= 1 << 16 {
        return Err(invalid(format!("node {node} needs more than 2^16 helpers")));
    }
    Ok(u64::MAX - (node << 16) - index)
}

/// The helper index of a `without` grouping's projection: the last one, so
/// it never collides with the helpers the node's own lowering numbers from
/// 0.
const WITHOUT_PROJECTION_HELPER: u64 = (1 << 16) - 1;

/// The helper index of a `Sort` or `Limit` partitioned `without` over a
/// series identity: it runs over the partition columns the projection
/// appends, and the node itself drops them ([`resolve_without`]).
const WITHOUT_RANKING_HELPER: u64 = 0;

fn compile_internal(
    dag: &PhysicalASAPDAG,
    views: &[MaterializedView],
    roots: &[NodeId],
) -> Result<CompiledPhysicalDAG, Error> {
    preflight_depth(dag)?;
    // Helper IDs lie above the u32 range; a larger Planner ID could collide.
    if let Some(node) = dag.nodes.iter().find(|n| n.id as u64 > u64::from(u32::MAX)) {
        return Err(invalid(format!("Planner node ID {} exceeds u32", node.id)));
    }
    let restored = logical::restore(dag)?;
    dag.validate().map_err(|e| invalid(e.to_string()))?;
    let nodes = dag
        .nodes
        .iter()
        .map(|node| (node.id as u64, node))
        .collect::<BTreeMap<_, _>>();
    let mut dependencies = BTreeMap::<NodeId, Vec<NodeId>>::new();
    // Binary input order is semantic; serialized edge order is not.
    let mut edges = dag.edges.iter().collect::<Vec<_>>();
    edges.sort_by_key(|edge| {
        (
            edge.consumer,
            match edge.role {
                planner_types::plan::physical_asap_dag::EdgeRole::Left => 0,
                planner_types::plan::physical_asap_dag::EdgeRole::Input => 1,
                planner_types::plan::physical_asap_dag::EdgeRole::Right => 2,
                planner_types::plan::physical_asap_dag::EdgeRole::ScalarRef => 3,
            },
        )
    });
    // Per consumer, how many of its inputs (the last ones) its scalar
    // expressions read.
    let mut scalar_ref_input_count = BTreeMap::<NodeId, usize>::new();
    for edge in edges {
        dependencies
            .entry(edge.consumer as u64)
            .or_default()
            .push(edge.producer as u64);
        if edge.role == planner_types::plan::physical_asap_dag::EdgeRole::ScalarRef {
            *scalar_ref_input_count
                .entry(edge.consumer as u64)
                .or_default() += 1;
        }
    }
    let mut views_by_node = BTreeMap::new();
    for view in views {
        let id = view.node_id as NodeId;
        if !nodes.contains_key(&id) {
            return Err(invalid(format!("materialized view {id} is not in the DAG")));
        }
        if views_by_node.insert(id, view).is_some() {
            return Err(invalid(format!("materialized view {id} is given twice")));
        }
    }
    let mut ordered = Vec::new();
    let mut seen = BTreeSet::new();
    let mut pending = roots.iter().map(|&id| (id, false)).collect::<Vec<_>>();
    while let Some((id, expanded)) = pending.pop() {
        if expanded {
            ordered.push(id);
            continue;
        }
        if !seen.insert(id) {
            continue;
        }
        if !nodes.contains_key(&id) {
            return Err(invalid(format!("missing root {id}")));
        }
        pending.push((id, true));
        if !views_by_node.contains_key(&id) {
            for &input in dependencies.get(&id).into_iter().flatten() {
                pending.push((input, false));
            }
        }
    }
    // The consumers of each compiled node, for the windows its reads select.
    let mut consumers = BTreeMap::<NodeId, Vec<NodeId>>::new();
    for (&consumer, producers) in &dependencies {
        if seen.contains(&consumer) && !views_by_node.contains_key(&consumer) {
            for &producer in producers {
                consumers.entry(producer).or_default().push(consumer);
            }
        }
    }
    let compile_roots: BTreeSet<NodeId> = roots.iter().copied().collect();
    let graph = CompileGraph {
        nodes: &nodes,
        dependencies: &dependencies,
        consumers: &consumers,
        roots: &compile_roots,
    };
    let lifetimes = ordered
        .iter()
        .map(|&id| (id, nodes[&id].lifetime))
        .collect();
    let mut physical_dag = CompiledPhysicalDAG::new(roots.to_vec(), lifetimes);
    for id in ordered {
        let node = nodes[&id];
        let auxiliary = helper_id(id, 0)?;
        let output = Arc::new(node.output_schema.clone());
        crate::summaries::capability::validate_schema(&output)?;
        if let Some(view) = views_by_node.get(&id) {
            // A chain's rows are read through the `TimeRange`s above it,
            // which select its windows; any other view's state is read for
            // the window of data it summarizes. Either is exact, so bounded.
            // A view refreshed once is read at its one absolute window.
            // A store keeps each window with the span of data it
            // summarizes, so a chain over `TimeShift(s)` is read `s`
            // further back than its readers read it: its windows are
            // stamped `s` later (ProjectASAP/ASAPPlanner#1704).
            let (read_window, read_at_ms) = match node.payload.chain_tumbling_window_width_ms() {
                Some(_) => (stored_chain_read_window(id, &graph)?, None),
                None => match window_below(id, &graph) {
                    Some(window) => (Some(window), None),
                    None => match absolute_window_computed_from(&graph, id) {
                        Some(window) => (
                            Some(TimeWindow {
                                ends_before_evaluation_ms: 0,
                                length_ms: window.width_ms(),
                            }),
                            Some(window.end_ms),
                        ),
                        None => (None, None),
                    },
                },
            };
            let read_window = read_window
                .ok_or_else(|| invalid(format!("materialized view {id} is read unbounded")))?;
            physical_dag.add_materialized_view(
                id,
                compiled::MaterializedViewSlot {
                    view: (*view).clone(),
                    schema: output,
                    read_window,
                    read_at_ms,
                    cover_reads: cover_reads_of(id, &graph),
                },
            )?;
        } else if let Payload::NonASAP(NonASAPOp::FreeVariableRelation {
            id: free_variable,
            schema,
        }) = &node.payload
        {
            // A free variable relation slot reads the rows the run binds to its free variable.
            if *schema != node.output_schema {
                return Err(invalid(format!(
                    "free variable relation {id}: schema differs from its output schema"
                )));
            }
            physical_dag.add_free_variable_relation(
                id,
                compiled::FreeVariableRelationSlot {
                    free_variable: free_variable.clone(),
                    schema: output,
                },
            )?;
        } else if let Payload::NonASAP(NonASAPOp::Scan {
            source,
            predicates,
            schema,
        }) = &node.payload
        {
            // A raw data slot reads the payload's schema; its predicates
            // compile over it.
            if *schema != node.output_schema {
                return Err(invalid(format!(
                    "scan {id}: schema differs from its output schema"
                )));
            }
            let predicates = predicates
                .iter()
                .map(|predicate| {
                    local_scalar(&predicate.0).and_then(|predicate| {
                        crate::sources::compile_scan_predicate(&predicate, &output)
                    })
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| invalid(format!("scan {id}: {error}")))?;
            // The rows its consumers read; a compile root reads them all.
            let read_window = output
                .time_index
                .and_then(|_| window_read_above(id, &graph));
            physical_dag.add_raw_data(
                id,
                compiled::RawDataSlot {
                    source: source.clone(),
                    schema: output,
                    predicates,
                    read_window,
                },
            )?;
        } else {
            #[cfg(test)]
            LOWERED_NODES.with(|count| count.set(count.get() + 1));
            let mut inputs = dependencies.get(&id).cloned().unwrap_or_default();
            let mut schemas = inputs
                .iter()
                .map(|id| Arc::new(nodes[id].output_schema.clone()))
                .collect::<Vec<_>>();
            if several_operators::lower_to_several_operators(
                id,
                node,
                &inputs,
                &schemas,
                scalar_ref_input_count.get(&id).copied().unwrap_or(0),
                &output,
                &mut physical_dag,
            )
            .map_err(|error| invalid(format!("node {id}: {error}")))?
            {
                continue;
            }
            // Whether an aggregate, summary build or merge reads a SQL
            // relation's rows (or states built from them), which gives it
            // SQL's rules for an empty input and a quantile; no other
            // operator reads it.
            let over_relation = matches!(
                node.payload,
                Payload::NonASAP(NonASAPOp::Aggregate { .. })
                    | Payload::ASAP(
                        ASAPOp::SummaryAgg { .. }
                            | ASAPOp::SummaryTumblingWindowChain { .. }
                            | ASAPOp::SummaryMerge { .. }
                    )
            ) && input_rows_kind(&restored[&id])
                == OperatorResultKind::Relation;
            if matches!(node.payload, Payload::ASAP(ASAPOp::SummaryMerge { .. }))
                && inputs.len() > 1
            {
                if schemas.iter().any(|s| s != &schemas[0]) {
                    return Err(invalid("summary merge inputs have different schemas"));
                }
                physical_dag.add(
                    auxiliary,
                    inputs,
                    Operator::union(schemas[0].clone(), schemas.len())?,
                )?;
                inputs = vec![auxiliary];
                schemas.truncate(1);
            }
            // A `without` grouping groups by the columns it keeps, after
            // removing the excluded labels from a series identity.
            let resolved;
            let node = match resolve_without(node, &schemas)
                .map_err(|error| invalid(format!("node {id}: {error}")))?
            {
                Some((rewritten, projection, appended)) => {
                    if let Some(projection) = projection {
                        let helper = helper_id(id, WITHOUT_PROJECTION_HELPER)?;
                        schemas = vec![projection.schema()];
                        physical_dag.add(helper, inputs, projection)?;
                        inputs = vec![helper];
                    }
                    // A `Sort` or `Limit` partitioned by appended columns
                    // runs over them; its output drops them.
                    if appended > 0 {
                        let mut rewritten = rewritten;
                        rewritten.output_schema = (*schemas[0]).clone();
                        let ranked = compile_node(&rewritten, &schemas, false)
                            .map_err(|error| invalid(format!("node {id}: {error}")))?;
                        let ranked_schema = ranked.schema();
                        let kept = ranked_schema.fields.len() - appended;
                        let columns = (0..kept)
                            .map(|i| (ranked_schema.fields[i].name.clone(), Expression::Column(i)))
                            .collect();
                        let ranking = helper_id(id, WITHOUT_RANKING_HELPER)?;
                        physical_dag.add(ranking, inputs, ranked)?;
                        physical_dag.add(
                            id,
                            vec![ranking],
                            Operator::project(ranked_schema, columns)?
                                .with_output_schema(output)?,
                        )?;
                        continue;
                    }
                    resolved = rewritten;
                    &resolved
                }
                None => node,
            };
            // An exact top-k or `count_values` lowers to a helper operator
            // (none for a `count_values` whose label `without` removes) and
            // the node's own.
            if let Payload::NonASAP(NonASAPOp::Aggregate {
                reduction: Slot::Value(PlannerReduction::Reduce(keys)),
                measures,
                filters,
                having: None,
                ..
            }) = &node.payload
            {
                if let [measure @ (Slot::Value(AggIntent::TopK { .. })
                | Slot::Value(AggIntent::CountValues { .. }))] = measures.as_slice()
                {
                    let [input] = schemas.as_slice() else {
                        return Err(invalid(format!("node {id}: an aggregate reads one input")));
                    };
                    if filters.iter().any(Option::is_some) {
                        return Err(invalid(format!(
                            "node {id}: a filtered top-k or count_values"
                        )));
                    }
                    let (helper_operator, operator) = match measure {
                        Slot::Value(AggIntent::TopK { k, .. }) => {
                            let Some(NonASAPOp::Aggregate { child, .. }) = restored[&id].non_asap()
                            else {
                                unreachable!("an aggregate restores as an aggregate")
                            };
                            lower_exact_topk(child, keys, *k.expect_value() as u64, input, &output)
                        }
                        Slot::Value(AggIntent::CountValues { label }) => {
                            lower_count_values(keys, label, input, &output)
                        }
                        _ => unreachable!("matched a top-k or count_values"),
                    }
                    .map_err(|error| invalid(format!("node {id}: {error}")))?;
                    if let Some(helper_operator) = helper_operator {
                        let helper = helper_id(id, 0)?;
                        physical_dag.add(helper, inputs, helper_operator)?;
                        inputs = vec![helper];
                    }
                    physical_dag.add(id, inputs, operator)?;
                    continue;
                }
            }
            if let Payload::ASAP(ASAPOp::MaintainPopulation { population, .. }) = &node.payload {
                use planner_types::ir::operator::maintained_population::PopulationInput;
                let PopulationInput::CurrentSeries(spec) = &population.input else {
                    return Err(invalid(
                        "native maintained population requires a current-series input",
                    ));
                };
                let [input] = schemas.as_slice() else {
                    return Err(invalid("current-series population requires one input"));
                };
                if spec.without {
                    return Err(invalid(
                        "dynamic without grouping requires label-set projection",
                    ));
                }
                let identity =
                    named_column(input, &ColumnRef::Named(SERIES_IDENTITY_COLUMN.into()))?;
                let coordinate = input
                    .time_index
                    .ok_or_else(|| invalid("current-series input lacks timestamp"))?;
                let value = named_column(input, &ColumnRef::SampleValue)?;
                let lookback = i64::try_from(spec.lookback_ms)
                    .map_err(|_| invalid("current-series lookback overflows"))?;
                physical_dag.add(
                    id,
                    inputs,
                    Operator::current_series(input.clone(), identity, coordinate, value, lookback)?
                        .with_output_schema(output)?,
                )?;
                continue;
            }
            if let Payload::ASAP(ASAPOp::EvaluatePopulation { evaluation, .. }) = &node.payload {
                use planner_types::ir::operator::maintained_population::{
                    PopulationInput, PopulationStatistic,
                };
                let [producer] = inputs.as_slice() else {
                    return Err(invalid("population evaluation requires one input"));
                };
                let Payload::ASAP(ASAPOp::MaintainPopulation { population, .. }) =
                    &nodes[producer].payload
                else {
                    return Err(invalid(
                        "population evaluation requires its declared population",
                    ));
                };
                let PopulationInput::CurrentSeries(spec) = &population.input else {
                    return Err(invalid("current-series population required"));
                };
                if spec.without {
                    return Err(invalid(
                        "dynamic without ranking requires label-set projection",
                    ));
                }
                let input = schemas[0].clone();
                let PopulationStatistic::TopK { k } = evaluation else {
                    let mut chain =
                        row_values::population_aggregate(&input, &spec.grouping, evaluation)?;
                    let last = chain.pop().expect("nonempty chain");
                    let mut inputs = inputs;
                    for (index, operator) in chain.into_iter().enumerate() {
                        let helper = helper_id(id, index as u64)?;
                        physical_dag.add(helper, inputs, operator)?;
                        inputs = vec![helper];
                    }
                    physical_dag.add(id, inputs, last.with_output_schema(output)?)?;
                    continue;
                };
                let groups = spec
                    .grouping
                    .iter()
                    .map(|name| named_column(&input, &ColumnRef::Named(name.clone())))
                    .collect::<Result<Vec<_>, _>>()?;
                let value = named_column(&input, &ColumnRef::SampleValue)?;
                physical_dag.add(
                    id,
                    inputs,
                    top_k_sort(&input, value, groups, *k as u64)?.with_output_schema(output)?,
                )?;
                continue;
            }
            // An exact per-series range reduction over raw data samples
            // (`rate`, `changes`, `stddev_over_time`, …), or `timestamp(v)`
            // over an instant selector, reduces each series' raw data samples
            // in the window natively: a row reduction by the aggregate
            // operator, a function of time-ordered samples by the range
            // function kernel. Any other (e.g. `absent_over_time`) fails to
            // compile.
            if let Payload::NonASAP(NonASAPOp::Aggregate {
                reduction: Slot::Value(PlannerReduction::PerEntity),
                measures,
                filters,
                having: None,
                ..
            }) = &node.payload
            {
                let [measure] = measures.as_slice() else {
                    return Err(invalid("per-entity aggregate has one measure"));
                };
                if filters.iter().any(Option::is_some) {
                    return Err(invalid("filtered aggregate has no native implementation"));
                }
                let ([input], [input_id]) = (schemas.as_slice(), inputs.as_slice()) else {
                    return Err(invalid("per-entity aggregate requires one input"));
                };
                let columns = measure.expect_value().input_cols();
                let value = match columns.first() {
                    Some(column) => *column,
                    None => named_column(input, &ColumnRef::SampleValue)?,
                };
                let coordinate = input
                    .time_index
                    .ok_or_else(|| invalid("temporal input lacks time"))?;
                let groups = (0..input.fields.len())
                    .filter(|&column| column != value && column != coordinate)
                    .collect();
                let reduction = match measure {
                    Slot::Value(AggIntent::Count) => Some(Reduction::Count),
                    Slot::Value(AggIntent::Sum { .. }) => Some(Reduction::Sum(value)),
                    Slot::Value(AggIntent::Avg { .. }) => Some(Reduction::Avg(value)),
                    Slot::Value(AggIntent::Min { .. }) => Some(Reduction::Min(value)),
                    Slot::Value(AggIntent::Max { .. }) => Some(Reduction::Max(value)),
                    Slot::Value(AggIntent::StdDev { population, .. }) => Some(Reduction::StdDev {
                        column: value,
                        population: *population,
                    }),
                    Slot::Value(AggIntent::Variance { population, .. }) => {
                        Some(Reduction::Variance {
                            column: value,
                            population: *population,
                        })
                    }
                    Slot::Value(AggIntent::Quantile { q, .. }) => Some(Reduction::Quantile {
                        column: value,
                        q: *q.expect_value(),
                    }),
                    // A distinct tuple over every listed column.
                    Slot::Value(AggIntent::Cardinality { .. }) => {
                        Some(Reduction::Cardinality(if columns.is_empty() {
                            vec![value]
                        } else {
                            columns
                        }))
                    }
                    Slot::Value(AggIntent::FrequencyL2 { .. }) => {
                        Some(Reduction::FrequencyL2(value))
                    }
                    Slot::Value(AggIntent::FrequencyEntropy { .. }) => {
                        Some(Reduction::FrequencyEntropy(value))
                    }
                    // A function of each series' time-ordered samples.
                    _ if crate::operators::range_function::has_range_function_kernel(
                        measure.expect_value(),
                    ) =>
                    {
                        None
                    }
                    _ => {
                        return Err(invalid(format!(
                            "node {id}: per-entity aggregate {measure:?} has no native \
                             implementation"
                        )))
                    }
                };
                let aggregate = match reduction {
                    Some(reduction) => Operator::aggregate(
                        input.clone(),
                        groups,
                        vec![("value".into(), reduction)],
                    )?,
                    None => {
                        // The window back from the evaluation time, or from
                        // `t` under `@ <t>`.
                        let (window, anchored_at_ms) = match time_range_window(*input_id, &graph) {
                            Some(window) => (window, None),
                            None => anchored_range_window(*input_id, &graph)
                                .map(|(window, at_ms)| (window, Some(at_ms)))
                                .ok_or_else(|| {
                                    invalid(format!(
                                        "node {id}: per-entity {measure:?} requires a bounded \
                                         time range input"
                                    ))
                                })?,
                        };
                        let window = Operator::window(
                            input.clone(),
                            measure.expect_value().clone(),
                            coordinate,
                            value,
                            groups,
                            Some(window),
                        )?;
                        match anchored_at_ms {
                            Some(at_ms) => window.anchored_at(at_ms)?,
                            None => window,
                        }
                    }
                };
                // A PromQL sample is Float64; a count is Int64.
                let reduced = aggregate.schema();
                let project = Operator::project(
                    reduced.clone(),
                    reduced
                        .fields
                        .iter()
                        .enumerate()
                        .map(|(i, field)| {
                            let expression = if field.dtype == FieldDataType::Plain(DataType::Int64)
                                && i + 1 == reduced.fields.len()
                            {
                                Expression::ExactFloat64(i)
                            } else {
                                Expression::Column(i)
                            };
                            (field.name.clone(), expression)
                        })
                        .collect(),
                )?;
                let projected = project.schema();
                physical_dag.add(auxiliary, inputs, aggregate)?;
                physical_dag.add(helper_id(id, 1)?, vec![auxiliary], project)?;
                let stamped = Operator::scope_timestamp(projected, output.clone())?;
                if output
                    .fields
                    .iter()
                    .any(|field| field.name == SERIES_IDENTITY_COLUMN)
                    && !measure.expect_value().keeps_metric_name()
                {
                    // Range functions drop the metric name, as their
                    // summary evaluations do, unless Prometheus keeps it.
                    physical_dag.add(helper_id(id, 2)?, vec![helper_id(id, 1)?], stamped)?;
                    physical_dag.add(
                        id,
                        vec![helper_id(id, 2)?],
                        Operator::series_without_name(output)?,
                    )?;
                } else {
                    physical_dag.add(id, vec![helper_id(id, 1)?], stamped)?;
                }
                continue;
            }
            // Wider windows merged from a narrower chain, refreshed in an
            // ingestion run: the narrower windows inside the wider window
            // ending at the run's end, each stamped with that end, merged
            // per key, then laid out as the chain's rows (window_end, keys,
            // state).
            if let Payload::ASAP(ASAPOp::SummaryMergeWindows {
                tumbling_window_width_ms,
                ..
            }) = &node.payload
            {
                let [input] = schemas.as_slice() else {
                    return Err(invalid("SummaryMergeWindows reads one chain"));
                };
                let time = input
                    .time_index
                    .ok_or_else(|| invalid("SummaryMergeWindows reads a chain's window ends"))?;
                let width_ms = i64::try_from(*tumbling_window_width_ms)
                    .map_err(|_| invalid("tumbling-window width exceeds Int64"))?;
                // Refreshed: the narrower windows inside its newest window.
                // Built for its readers: those inside what they read; the
                // wider windows reaching past it are partial, and a cover
                // takes none of them (so no whole-windows check).
                refuse_merged_windows_over_a_shift(id, &graph)?;
                let (end_offset_ms, length_ms, _) =
                    chain_input_window(id, &graph, "SummaryMergeWindows", None)?;
                let window = Operator::time_range(
                    input.clone(),
                    time,
                    end_offset_ms,
                    length_ms,
                    None,
                    None,
                )?
                .with_tumbling_window_ends_from_epoch(width_ms)?;
                let windowed = window.schema();
                let state = summary_column(&windowed)?;
                // The keys, then the wider window's end.
                let groups = (0..windowed.fields.len())
                    .filter(|&column| column != state && column != time)
                    .collect();
                let merge = Operator::summary_merge(windowed.clone(), state, groups)?
                    .with_emit_empty_global(false, node.parameters.clone())?
                    .with_sealed_output();
                let compact = merge.schema();
                let window_end_in_compact = compact
                    .fields
                    .iter()
                    .position(|field| field.name == crate::operators::TUMBLING_WINDOW_END_COLUMN);
                physical_dag.add(auxiliary, inputs, window)?;
                physical_dag.add(helper_id(id, 1)?, vec![auxiliary], merge)?;
                physical_dag.add(
                    id,
                    vec![helper_id(id, 1)?],
                    Operator::window_end_timestamp(compact, output, window_end_in_compact)?,
                )?;
                continue;
            }
            // A cover's levels: from each, the windows the cover takes from
            // it at this run's evaluation time, then their union.
            if let Payload::NonASAP(NonASAPOp::TimeRangeCover {
                range,
                offset_ms,
                levels,
            }) = &node.payload
            {
                // Each level by its id, widest first, as the payload lists
                // them (the inputs may come in another order).
                let widths = cover_level_widths_ms(levels, &nodes)
                    .ok_or_else(|| invalid("a time-range cover reads chains"))?;
                let levels: Vec<(NodeId, SchemaRef)> = levels
                    .iter()
                    .map(|&level| {
                        let level = level as NodeId;
                        (level, Arc::new(nodes[&level].output_schema.clone()))
                    })
                    .collect();
                let range_ms = i64::try_from(range.as_millis())
                    .map_err(|_| invalid("a time-range cover overflows Int64"))?;
                // Under an offset the range ends that much earlier, on every
                // level's grid.
                let end_offset_ms = i64::try_from(*offset_ms)
                    .map_err(|_| invalid("a time-range cover's offset overflows Int64"))?;
                if widths.iter().any(|&width| *offset_ms % width != 0) {
                    return Err(invalid(
                        "a time-range cover's offset is whole windows of every level",
                    ));
                }
                let mut selected = Vec::with_capacity(levels.len());
                for (index, (level, schema)) in levels.iter().enumerate() {
                    let time = schema
                        .time_index
                        .ok_or_else(|| invalid("a time-range cover reads window ends"))?;
                    let helper = helper_id(id, index as u64 + 1)?;
                    physical_dag.add(
                        helper,
                        vec![*level],
                        Operator::time_range(
                            schema.clone(),
                            time,
                            end_offset_ms,
                            range_ms,
                            None,
                            None,
                        )?
                        .with_cover_level(widths.clone(), index)?,
                    )?;
                    selected.push(helper);
                }
                let first = levels[0].1.clone();
                physical_dag.add(
                    id,
                    selected,
                    Operator::union(first, levels.len())?.with_output_schema(output)?,
                )?;
                continue;
            }
            // A chain refreshed in an ingestion run builds the window of
            // its input ending at the run's end: one row per key, stamped
            // with that `window_end`. Older windows are earlier runs', in
            // the store. Built for its readers instead (at query time, or
            // an unbound view: it then reads what its readers read,
            // [`CompileGraph::input_time_access`]), it
            // builds at each evaluation `T` every window
            // `(T - (k+1)c, T - kc]` its readers read, in one pass: each
            // row is grouped with its key by the end of its window, and
            // each state is stamped with that end, as the stored windows
            // are, for the `TimeRange`s above it to select.
            if let Payload::ASAP(ASAPOp::SummaryTumblingWindowChain {
                summary_type,
                input: update,
                reduction,
                filter,
                tumbling_window_width_ms,
                ..
            }) = &node.payload
            {
                let [input] = schemas.as_slice() else {
                    return Err(invalid("a tumbling-window chain reads one input"));
                };
                let time = input
                    .time_index
                    .ok_or_else(|| invalid("a tumbling-window chain reads a time column"))?;
                let width_ms = i64::try_from(*tumbling_window_width_ms)
                    .map_err(|_| invalid("tumbling-window width exceeds Int64"))?;
                // A time series' stale markers are not samples: the
                // `TimeRange` drops them only when the chain reads the
                // series' `Scan` (through shifts). Over a `Filter` or a
                // `Project` it keeps them, and an exact accumulator then
                // rejects a stale marker passed on unchanged by a `Filter`
                // or a value-copying `Project` (`factory::not_a_stale_marker`).
                // A latest sample that a stale marker ends keeps them.
                let below =
                    node_below_shifts(first_input(id, &dependencies), &nodes, &dependencies);
                let sample_value = match below.map(|below| &nodes[&below].payload) {
                    Some(Payload::NonASAP(NonASAPOp::Scan {
                        source: planner_types::ir::operator::Source::TimeSeries { .. },
                        ..
                    })) if !keeps_stale_markers(summary_type) => {
                        Some(named_column(input, &ColumnRef::SampleValue)?)
                    }
                    _ => None,
                };
                // Refreshed: its newest window, `(T - length_ms, T]`. Built
                // for its readers: the windows they read, whole tumbling
                // windows, read through the shifts below the chain (ProjectASAP/ASAPPlanner#1336).
                // A shift passes its rows through with their own times, so
                // over `TimeShift(s)` the chain keeps the rows in `(T - o -
                // s - length_ms, T - o - s]` and stamps each window `s`
                // later, at an end in `(T - o - length_ms, T - o]`, where the
                // `TimeRange`s above select it. Refreshed, the ingestion
                // run's window is the one it builds, whatever the shifts,
                // stamped `s` later too (ProjectASAP/ASAPPlanner#1704).
                let (read_end_offset_ms, length_ms, built_for_readers) =
                    chain_input_window(id, &graph, "a tumbling-window chain", Some(width_ms))?;
                let shift_ms = shift_ms_below_chain(&graph, id)
                    .ok_or_else(|| invalid("a chain's shifts overflow Int64"))?;
                let filter_end_offset_ms = match built_for_readers {
                    true => read_end_offset_ms
                        .checked_add(shift_ms)
                        .ok_or_else(|| invalid("a chain's read overflows Int64"))?,
                    false => read_end_offset_ms,
                };
                let window = Operator::time_range(
                    input.clone(),
                    time,
                    filter_end_offset_ms,
                    length_ms,
                    sample_value,
                    None,
                )?;
                let window = if built_for_readers {
                    window.with_tumbling_window_ends(width_ms, shift_ms)?
                } else {
                    window
                };
                // The rows the build reads: built for its readers, each
                // followed by its tumbling window's end, which groups each
                // key's rows by window too; the sample time stays the
                // update's time (a counter's rate needs it).
                let windowed = window.schema();
                // The window end's column in `schema`, when built for its
                // readers.
                let window_end_in = |schema: &SchemaRef| {
                    built_for_readers
                        .then(|| {
                            schema
                                .fields
                                .iter()
                                .position(|field| {
                                    field.name == crate::operators::TUMBLING_WINDOW_END_COLUMN
                                })
                                .ok_or_else(|| {
                                    invalid(
                                        "a chain built for its readers has no window-end column",
                                    )
                                })
                        })
                        .transpose()
                };
                let window_end = window_end_in(&windowed)?;
                let build = match reduction {
                    PlannerReduction::PerEntity => {
                        let SummaryInputExpr::Column(value) = &update.weight else {
                            return Err(invalid(
                                "per-entity update requires a projected value column",
                            ));
                        };
                        let value = named_column(&windowed, value)?;
                        let groups = (0..windowed.fields.len())
                            .filter(|&column| column != value && column != time)
                            .collect();
                        Operator::per_group_summary_build(
                            windowed.clone(),
                            summary_type.clone(),
                            node.parameters.clone(),
                            value,
                            Some(time),
                            groups,
                        )?
                    }
                    _ => summary_agg_build(
                        &windowed,
                        summary_type,
                        node.parameters.as_ref(),
                        update,
                        reduction,
                        window_end,
                        over_relation,
                    )?,
                };
                let build = match filter {
                    Some(filter) => build.with_row_filter(expression(&filter.0, &windowed)?)?,
                    None => build,
                };
                let compact = build.schema();
                // The window end's column among the build's output columns.
                let window_end = window_end_in(&compact)?;
                physical_dag.add(auxiliary, inputs, window)?;
                physical_dag.add(helper_id(id, 1)?, vec![auxiliary], build)?;
                physical_dag.add(
                    id,
                    vec![helper_id(id, 1)?],
                    match built_for_readers {
                        true => Operator::window_end_timestamp(compact, output, window_end)?,
                        false => Operator::scope_timestamp(compact, output)?
                            .stamped_later_by(shift_ms)?,
                    },
                )?;
                continue;
            }
            // A `TimeShift` with an `@` anchor evaluates its input once, at
            // the anchor's time minus its offset.
            if let Payload::NonASAP(NonASAPOp::TimeShift {
                shift:
                    planner_types::ir::operator::TimeShift {
                        offset_ms,
                        at: Some(at),
                    },
                ..
            }) = &node.payload
            {
                let [input] = schemas.as_slice() else {
                    return Err(invalid("a time shift reads one input"));
                };
                physical_dag.add(
                    id,
                    inputs,
                    Operator::evaluate_at(input.clone(), *at, *offset_ms)?
                        .with_output_schema(output)?,
                )?;
                continue;
            }
            // A closed row must include either all source labels or the explicit
            // complete-label identity. Projected labels alone are insufficient.
            if let Payload::ASAP(ASAPOp::SummaryAgg {
                summary_type: family,
                input: update,
                reduction: PlannerReduction::PerEntity,
                filter: None,
                ..
            }) = &node.payload
            {
                let [input_id] = inputs.as_slice() else {
                    return Err(invalid("per-entity summary requires one input"));
                };
                // A semi- or anti-join with a free variable relation, above or below
                // the range, only drops series: the summary reads the range
                // and the source below it.
                let Some(NonASAPOp::TimeRange { child, .. }) =
                    below_free_variable_selections(&restored[input_id]).non_asap()
                else {
                    return Err(invalid(
                        "per-entity summary requires a resolved raw time range",
                    ));
                };
                // A latest sample that a stale marker ends reads its range
                // with stale markers: a `TimeRange` of its own over the
                // range's input, and a copy of each free variable semi- or
                // anti-join above the range over it.
                if keeps_stale_markers(family) {
                    inputs = vec![stale_marker_keeping_range(
                        id,
                        *input_id,
                        &graph,
                        &mut physical_dag,
                    )?];
                }
                // A tumbling window reads its window through `TimeShift`s; the
                // deployment supplies the shifted raw rows.
                let source = below_free_variable_selections(below_time_shifts(
                    child,
                    |node| node.non_asap(),
                    Ok,
                )?);
                let Some(NonASAPOp::Scan { schema, .. }) = source.non_asap() else {
                    return Err(invalid("per-entity summary requires a resolved source"));
                };
                // An unkeyed frequency family (UnivMon) counts each value of
                // its one item column once, as a value-frequency build.
                let frequency_item = crate::capability::unit_frequency_column(update)
                    .filter(|_| unkeyed_frequency_family(family));
                if !schema.closed || (update.item.is_some() && frequency_item.is_none()) {
                    return Err(invalid(
                        "per-entity summary requires complete source identity",
                    ));
                }
                crate::capability::validate_summary_kernel(
                    family,
                    node.parameters.as_ref(),
                    update,
                )
                .map_err(Error::Invalid)?;
                let value = match (frequency_item, &update.weight) {
                    (Some(item), _) => item,
                    (None, SummaryInputExpr::Column(value)) => value,
                    (None, _) => {
                        return Err(invalid(
                            "per-entity update requires a projected value column",
                        ))
                    }
                };
                let input = schemas[0].clone();
                let value = named_column(&input, value)?;
                let coordinate = input
                    .time_index
                    .ok_or_else(|| invalid("temporal input lacks time"))?;
                let groups = (0..input.fields.len())
                    .filter(|&column| column != value && column != coordinate)
                    .collect();
                let build = Operator::per_group_summary_build(
                    input,
                    family.clone(),
                    node.parameters.clone(),
                    value,
                    Some(coordinate),
                    groups,
                )?;
                let compact = build.schema();
                physical_dag.add(auxiliary, inputs, build)?;
                physical_dag.add(
                    id,
                    vec![auxiliary],
                    Operator::scope_timestamp(compact, output)?,
                )?;
                continue;
            }
            if let Payload::NonASAP(NonASAPOp::BinaryOp {
                operator,
                return_bool,
                ..
            }) = &node.payload
            {
                let operator = crate::expressions::binary::BinaryOperator::from_logical(
                    operator,
                    *return_bool,
                );
                let query_time = node.output_state.timing
                    == planner_types::ir::properties::ExecutionTiming::QueryTime;
                let label_map = |schema: &SchemaRef| {
                    schema
                        .fields
                        .iter()
                        .any(|f| matches!(f.dtype, FieldDataType::Plain(DataType::Map { .. })))
                };
                // Grouped rows carry their labels as columns; per-series rows
                // carry the series identity.
                if let (true, [left, right]) = (query_time, schemas.as_slice()) {
                    if !label_map(left) && !label_map(right) {
                        let binary = Operator::series_binary(
                            left.clone(),
                            right.clone(),
                            operator.clone(),
                            [false, false],
                        )
                        .map_err(|error| invalid(format!("node {id}: {error}")))?;
                        physical_dag.add(id, inputs, binary.with_output_schema(output)?)?;
                        continue;
                    }
                }
            }
            if let Payload::ASAP(ASAPOp::FinalizeExactAccumulator { .. }) = &node.payload {
                // Exact counts evaluate to Int64; PromQL declares a Float64 sample.
                let evaluation = bind_operation(node, &schemas, over_relation)
                    .map_err(|error| invalid(format!("node {id}: {error}")))?;
                let actual = evaluation.schema();
                let converted = actual.fields.iter().zip(&output.fields).position(|(a, d)| {
                    a.dtype == FieldDataType::Plain(DataType::Int64)
                        && d.dtype == FieldDataType::Plain(DataType::Float64)
                });
                if let Some(column) = converted {
                    let columns = actual
                        .fields
                        .iter()
                        .enumerate()
                        .map(|(i, field)| {
                            (
                                field.name.clone(),
                                if i == column {
                                    Expression::ExactFloat64(i)
                                } else {
                                    Expression::Column(i)
                                },
                            )
                        })
                        .collect();
                    let project =
                        Operator::project(actual, columns)?.with_output_schema(output.clone())?;
                    physical_dag.add(auxiliary, inputs, evaluation)?;
                    if temporal_evaluation_drops_name(node, &schemas) {
                        physical_dag.add(auxiliary - 1, vec![auxiliary], project)?;
                        physical_dag.add(
                            id,
                            vec![auxiliary - 1],
                            Operator::series_without_name(output)?,
                        )?;
                    } else {
                        physical_dag.add(id, vec![auxiliary], project)?;
                    }
                    continue;
                }
            }
            if let Payload::ASAP(ASAPOp::SummaryMerge { .. }) = &node.payload {
                let input = schemas
                    .first()
                    .ok_or_else(|| invalid(format!("node {id}: summary merge requires inputs")))?;
                require_sound_merge(input).map_err(|e| invalid(format!("node {id}: {e}")))?;
                if output.time_index.is_some() {
                    // Tumbling window timestamps describe their own builds. The merged
                    // state covers this evaluation's window, so merge by
                    // series identity and attach the run scope's timestamp,
                    // as a per-series `SummaryAgg` does.
                    let merged = bind_operation(node, &schemas, over_relation)?;
                    let compact = merged.schema();
                    physical_dag.add(helper_id(id, 1)?, inputs, merged)?;
                    physical_dag.add(
                        id,
                        vec![helper_id(id, 1)?],
                        Operator::scope_timestamp(compact, output)?,
                    )?;
                    continue;
                }
            }
            // A window over a table or a time series (and a tumbling window's
            // shift under it) runs natively on the time column.
            if let Some(operator) = time_window_operator(id, &graph, &schemas)
                .map_err(|error| invalid(format!("node {id}: {error}")))?
            {
                physical_dag.add(id, inputs, operator.with_output_schema(output)?)?;
                continue;
            }
            // A sketch readout's type depends on the build it reads.
            let mut operator = match restored[&id].asap() {
                Some(ASAPOp::SummaryEstimate {
                    summary_input,
                    query,
                }) if !matches!(query, SketchStatistic::TopK { .. }) => {
                    compile_estimate(node, &schemas, summary_input.readout_value())
                }
                _ => compile_node(node, &schemas, over_relation),
            }
            .map_err(|error| invalid(format!("node {id}: {error}")))?;
            if operator.is_counter_evaluation() {
                if let Some((offset, lookback, anchored_at_ms)) =
                    counter_window(id, &nodes, &dependencies)?
                {
                    operator = operator.with_counter_window(offset, lookback, anchored_at_ms)?;
                }
            }
            if temporal_evaluation_drops_name(node, &schemas) {
                physical_dag.add(auxiliary, inputs, operator)?;
                physical_dag.add(id, vec![auxiliary], Operator::series_without_name(output)?)?;
            } else {
                physical_dag.add(id, inputs, operator)?;
            }
        }
    }
    physical_dag.validate()?;
    Ok(physical_dag)
}

/// The result kind of the rows `node` reads: its (first) input's, or, when
/// that input is summary states, the kind of the rows they were built from
/// ([`evaluated_rows_kind`]). It decides an aggregate's rule for an empty
/// input: a global aggregate over a SQL table's `Relation` has one row over
/// no input rows (`SELECT count(*) FROM t WHERE false` is 0), over a PromQL
/// vector it has none (`count(sum by (job) (m >= 1000))` is empty when no
/// value reaches 1000), whether or not its input still has a series
/// identity column.
fn input_rows_kind(node: &OperatorNode) -> OperatorResultKind {
    node.operator
        .children()
        .first()
        .map_or(node.result_kind, |input| evaluated_rows_kind(*input))
}

/// Adds to `physical_dag` the rows a per-series `LastOrStaleMarker` build
/// `id` reads from `input` with stale markers kept, and returns the node
/// that holds them: `input` is a `TimeRange` over a scan, or free variable
/// semi- or anti-joins over one (`Semi(TimeRange(Scan), Y)`). The range is
/// compiled again keeping stale markers (helper 1), then each join, bottom
/// up, again over it (helpers 2, 3, ...). The plan's own nodes stay as they
/// are, since another build (`last_over_time`) may read them.
fn stale_marker_keeping_range(
    id: NodeId,
    input: NodeId,
    graph: &CompileGraph<'_>,
    physical_dag: &mut CompiledPhysicalDAG,
) -> Result<NodeId, Error> {
    let (nodes, dependencies) = (graph.nodes, graph.dependencies);
    let schemas_of = |inputs: &[NodeId]| {
        inputs
            .iter()
            .map(|input| Arc::new(nodes[input].output_schema.clone()))
            .collect::<Vec<_>>()
    };
    // The joins above the range, top first, and the range.
    let mut joins = Vec::new();
    let mut range = input;
    while let Payload::NonASAP(op) = &nodes[&range].payload {
        let Some(join) = op.free_variable_join_where(|right| {
            nodes
                .get(&(*right as NodeId))
                .is_some_and(|node| node.payload.is_free_variable_relation())
        }) else {
            break;
        };
        joins.push(range);
        range = *join.left as NodeId;
    }
    let range_inputs = dependencies.get(&range).cloned().unwrap_or_default();
    let window = match &nodes[&range].payload {
        Payload::NonASAP(NonASAPOp::TimeRange { .. }) => {
            time_window_operator(range, graph, &schemas_of(&range_inputs))
                .map_err(|error| invalid(format!("node {id}: {error}")))?
        }
        _ => None,
    }
    .ok_or_else(|| {
        invalid(format!(
            "node {id}: a latest sample that a stale marker ends reads a time range over a scan"
        ))
    })?;
    let mut helper = 1;
    physical_dag.add(
        helper_id(id, helper)?,
        range_inputs,
        window.keeping_stale_markers()?,
    )?;
    let mut below = range;
    for join in joins.into_iter().rev() {
        // The join's inputs, its left input replaced by the copy below,
        // whose rows have the left input's schema.
        let copy_below = helper_id(id, helper)?;
        let (join_inputs, schemas): (Vec<NodeId>, Vec<SchemaRef>) = dependencies
            .get(&join)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|input| {
                let schema = Arc::new(nodes[&input].output_schema.clone());
                (if input == below { copy_below } else { input }, schema)
            })
            .unzip();
        let operator = compile_node(nodes[&join], &schemas, false)
            .map_err(|error| invalid(format!("node {id}: {error}")))?;
        helper += 1;
        physical_dag.add(helper_id(id, helper)?, join_inputs, operator)?;
        below = join;
    }
    helper_id(id, helper)
}

/// Whether a build of `family` reads a time series' stale markers: a
/// latest sample that a stale marker ends (`ExactKind::LastOrStaleMarker`),
/// as an instant selector reads it. Every other state reads its range
/// without them.
fn keeps_stale_markers(family: &FieldDataType) -> bool {
    matches!(
        family,
        FieldDataType::ExactAggregate(ExactKind::LastOrStaleMarker, _)
    )
}

// Temporal summary evaluations produce PromQL vectors, whose range functions drop
// the metric name before matching/filtering. Stored state retains its full identity.
// A series' latest sample (`last_over_time`, an instant selector) keeps it.
fn temporal_evaluation_drops_name(node: &PhysicalASAPDAGNode, inputs: &[SchemaRef]) -> bool {
    let reads_latest_sample = inputs.first().is_some_and(|input| {
        input.fields.iter().any(|field| {
            matches!(
                field.dtype,
                FieldDataType::ExactAggregate(ExactKind::Last | ExactKind::LastOrStaleMarker, _)
            )
        })
    });
    node.output_schema
        .fields
        .iter()
        .any(|field| field.name == SERIES_IDENTITY_COLUMN)
        && match &node.payload {
            Payload::ASAP(ASAPOp::FinalizeExactAccumulator { .. }) => !reads_latest_sample,
            payload => matches!(
                payload,
                Payload::ASAP(ASAPOp::SummaryEstimate {
                    query: SketchStatistic::Quantile { .. }
                        | SketchStatistic::Cardinality
                        | SketchStatistic::PointCount { .. }
                        | SketchStatistic::FrequencyL2
                        | SketchStatistic::FrequencyEntropy
                        // A heap ranking series identities over raw data samples
                        // answers a `sum_over_time` or `count_over_time` per
                        // ranked series.
                        | SketchStatistic::TopK { .. },
                    ..
                })
            ),
        }
}

/// The IR accepts a `SummaryMerge` over any state family; the executor runs
/// one only when the family-capability table gives the family a sound merge.
pub(crate) fn require_sound_merge(input: &SchemaRef) -> Result<(), Error> {
    let state = &input.fields[summary_column(input)?].dtype;
    if SummaryTypeCapability::of(state).merge_inputs.is_none() {
        return Err(invalid(format!(
            "summary merge over {state:?} is unsupported: the family has no sound merge"
        )));
    }
    Ok(())
}

/// Bind a Planner node against the schemas supplied by its deployment edges.
/// This is the same checked path used by complete DAG binding for a node
/// that lowers to one operator, such as `SELECT DISTINCT` (a `Dedup`). A
/// node that lowers to several (an exact top-k, `count_values`, a `without`
/// grouping over a series identity, a `UNION` / `Concat`, a SQL window
/// function, a `Sort` by an expression, PromQL `vector(s)`, or a scalar
/// read of another operator) is lowered only by [`compile`]; here it is
/// refused.
/// `over_relation`: whether the node reads a SQL relation's rows (for
/// summary states, whether they were built from one). Then an aggregate,
/// build or merge into no groups has SQL's one row over no input rows, and
/// a quantile is SQL's percentile. Otherwise (a PromQL vector, a range
/// vector, or states built from either) it has no row and PromQL's
/// quantile.
pub fn compile_node(
    node: &PhysicalASAPDAGNode,
    inputs: &[SchemaRef],
    over_relation: bool,
) -> Result<Operator, Error> {
    for schema in inputs {
        crate::summaries::capability::validate_schema(schema)?;
    }
    bind_operation(node, inputs, over_relation)?
        .with_output_schema(Arc::new(node.output_schema.clone()))
}

/// Compile a `SummaryEstimate` of a sketch statistic other than top-k
/// whose states are read as `read_as` (`OperatorInput::readout_value` of
/// the IR node's summary input): its value is typed by the statistic's one
/// definition (`SketchStatistic::output_type`), the type the Planner gave
/// it.
fn compile_estimate(
    node: &PhysicalASAPDAGNode,
    inputs: &[SchemaRef],
    read_as: ReadoutValue,
) -> Result<Operator, Error> {
    let (Payload::ASAP(ASAPOp::SummaryEstimate { query, .. }), [input]) = (&node.payload, inputs)
    else {
        return Err(invalid(
            "compile_estimate compiles a SummaryEstimate of one input",
        ));
    };
    if matches!(query, SketchStatistic::TopK { .. }) {
        return Err(invalid("a top-k estimate is compiled by compile_node"));
    }
    crate::summaries::capability::validate_schema(input)?;
    // The evaluation's value replaces the state column in place.
    Operator::sketch_evaluation(
        input.clone(),
        summary_column(input)?,
        query.clone(),
        read_as,
    )?
    .with_output_schema(Arc::new(node.output_schema.clone()))
}

/// `over_relation`: whether the node reads a SQL relation's rows (or
/// states built from them), not a PromQL vector's.
fn bind_operation(
    node: &PhysicalASAPDAGNode,
    inputs: &[SchemaRef],
    over_relation: bool,
) -> Result<Operator, Error> {
    if let Payload::NonASAP(NonASAPOp::BinaryOp {
        operator,
        return_bool,
        ..
    }) = &node.payload
    {
        let operator =
            crate::expressions::binary::BinaryOperator::from_logical(operator, *return_bool);
        let [left, right] = inputs else {
            return Err(invalid("binary requires two inputs"));
        };
        if node.output_state.timing == planner_types::ir::properties::ExecutionTiming::IngestionTime
        {
            let value = |schema: &SchemaRef| -> Result<usize, Error> {
                let columns = schema
                    .fields
                    .iter()
                    .enumerate()
                    .filter(|(_, field)| {
                        field.dtype
                            == FieldDataType::Plain(planner_types::ir::schema::DataType::Float64)
                    })
                    .map(|(i, _)| i)
                    .collect::<Vec<_>>();
                match columns.as_slice() {
                    [value] => Ok(*value),
                    _ => Err(invalid("aligned binary requires one value column")),
                }
            };
            let (l, r) = (value(left)?, value(right)?);
            let keys = left
                .fields
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != l)
                .map(|(i, field)| {
                    right
                        .fields
                        .iter()
                        .position(|other| other.name == field.name && other.dtype == field.dtype)
                        .map(|j| (i, j))
                        .ok_or_else(|| invalid("aligned input identities differ"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            return Operator::aligned_binary(
                left.clone(),
                right.clone(),
                keys,
                (l, r),
                operator.clone(),
            );
        }
        return Operator::vector_binary(left.clone(), right.clone(), operator.clone(), false);
    }
    if let Payload::NonASAP(NonASAPOp::Join {
        kind: join_kind,
        pred,
        ..
    }) = &node.payload
    {
        let [left, right] = inputs else {
            return Err(invalid("join requires two inputs"));
        };
        let pred = planner_types::ir::Predicate(local_scalar(&pred.0)?);
        if *join_kind == planner_types::ir::operator::JoinKind::Semi {
            if let Ok(keys) = equijoin_keys(&pred, left, right) {
                return Operator::semi_join(left.clone(), right.clone(), keys);
            }
        }
        return Operator::relational_join(
            left.clone(),
            right.clone(),
            join_kind.clone(),
            &pred,
            Arc::new(node.output_schema.clone()),
        );
    }
    // A per-binding readout: the states, then the outer rows.
    if let Payload::ASAP(ASAPOp::SummaryJoin {
        partition_keys,
        query,
        parameter,
        ..
    }) = &node.payload
    {
        let [inner, outer] = inputs else {
            return Err(invalid("a per-binding readout reads states and outer rows"));
        };
        return Operator::summary_join(
            inner.clone(),
            outer.clone(),
            partition_keys.clone(),
            *query,
            *parameter,
            Arc::new(node.output_schema.clone()),
        );
    }
    // SQL `INTERSECT` / `EXCEPT` [ALL]; a `UNION` lowers to several
    // operators ([`lowering`]).
    if let Payload::NonASAP(NonASAPOp::SetOp { kind, all, .. }) = &node.payload {
        let [left, right] = inputs else {
            return Err(invalid("a set operation reads two inputs"));
        };
        return Operator::set_operation(left.clone(), right.clone(), kind.clone(), *all);
    }
    if let Payload::NonASAP(NonASAPOp::Values { rows, schema, .. }) = &node.payload {
        if !inputs.is_empty() {
            return Err(invalid("Values takes no relational inputs"));
        }
        let empty = Arc::new(planner_types::ir::schema::Schema::default());
        let rows = rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|expr| expression(expr, &empty)?.evaluate(&[]))
                    .collect::<Result<Vec<_>, Error>>()
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let schema = Arc::new(schema.clone());
        return Operator::source(schema.clone(), vec![crate::Batch::try_new(schema, rows)?]);
    }
    let [input] = inputs else {
        return Err(invalid(
            "native Planner binding currently requires a unary operation or an explicit source",
        ));
    };
    match &node.payload {
        Payload::ASAP(ASAPOp::FinalizeExactAccumulator {
            counter_readout,
            variance_readout,
            ..
        }) => {
            let state = summary_column(input)?;
            let statistic = match &input.fields[state].dtype {
                FieldDataType::ExactAggregate(kind, _) => *kind,
                _ => return Err(invalid("exact finalization requires exact state")),
            };
            let evaluation = Operator::exact_evaluation(
                input.clone(),
                state,
                ExactEvaluation {
                    statistic,
                    counter_readout: *counter_readout,
                    variance_readout: *variance_readout,
                    lookback_ms: None,
                    offset_ms: 0,
                    anchored_at_ms: None,
                },
            )?;
            // A sum, min or max is Int64 where the Planner types it so (SQL
            // over an Int64 column), Float64 otherwise; the value replaces
            // the state column in place.
            let declared_whole = node.output_schema.fields.get(state).map(|f| &f.dtype)
                == Some(&FieldDataType::Plain(DataType::Int64));
            let declared_nullable = node
                .output_schema
                .fields
                .get(state)
                .is_some_and(|f| f.nullable);
            match statistic {
                planner_types::summary_type::ExactKind::Sum
                | planner_types::summary_type::ExactKind::Min
                | planner_types::summary_type::ExactKind::Max
                    if declared_whole =>
                {
                    evaluation.with_whole_exact_value()
                }
                planner_types::summary_type::ExactKind::SumOfSquaredDeviations
                    if declared_nullable =>
                {
                    evaluation.with_nullable_value()
                }
                _ => Ok(evaluation),
            }
        }

        Payload::NonASAP(operator) => match operator {
            NonASAPOp::Project { cols, .. } => Operator::project(
                input.clone(),
                cols.iter()
                    .enumerate()
                    .map(|(i, col)| {
                        Ok((
                            node.output_schema
                                .fields
                                .get(i)
                                .ok_or_else(|| invalid("projection width mismatch"))?
                                .name
                                .clone(),
                            match &col.expr {
                                ScalarExpr::Column(index) => Expression::Column(*index),
                                expr => expression(expr, input)?,
                            },
                        ))
                    })
                    .collect::<Result<_, Error>>()?,
            ),
            // A filter keeping whole summary states reads only their keys.
            NonASAPOp::Filter { pred, .. } if !input.is_all_plain() => Operator::filter(
                input.clone(),
                Expression::planner(crate::expressions::CompiledExpression::compile_over_states(
                    &local_scalar(&pred.0)?,
                    input,
                )?),
            ),
            NonASAPOp::Filter { pred, .. } => {
                Operator::filter(input.clone(), expression(&pred.0, input)?)
            }
            NonASAPOp::Sort {
                keys, partition_by, ..
            } => Operator::sort(
                input.clone(),
                lowering::sort_keys(keys, |expr| match expr {
                    ScalarExpr::Column(column) => Ok(*column),
                    _ => Err(invalid(
                        "a sort by an expression lowers to several operators; compile lowers it",
                    )),
                })?,
                groups(input, partition_by)?,
                None,
            ),
            // SQL `DISTINCT`: the first row of each distinct value of `cols`
            // (all columns when empty).
            NonASAPOp::Dedup { cols, .. } => {
                let columns = match cols.is_empty() {
                    true => (0..input.fields.len()).collect(),
                    false => cols.clone(),
                };
                Operator::limit(input.clone(), 1, 0, columns)
            }
            NonASAPOp::PromqlRelabel { dst, value, .. } => Operator::series_relabel(
                input.clone(),
                Arc::new(node.output_schema.clone()),
                dst.clone(),
                promql_series::relabel_value(value, input)?,
            ),
            NonASAPOp::PromqlSeriesSample { by, kind, .. } => {
                Operator::series_sample(input.clone(), groups(input, by)?, *kind)
            }
            NonASAPOp::PromqlInfoEnrich { .. } => Err(invalid(
                "info() joins its info metric, which the plan does not carry as an input",
            )),
            NonASAPOp::Limit {
                n,
                offset,
                partition_by,
                ..
            } => Operator::limit(
                input.clone(),
                n.as_ref().map_or(usize::MAX, |n| *n.expect_value()) as u64,
                *offset as u64,
                groups(input, partition_by)?,
            ),
            NonASAPOp::Aggregate {
                reduction,
                measures,
                output_names,
                filters,
                having: None,
                ..
            } => {
                if measures.len() != output_names.len() {
                    return Err(invalid("aggregate output names differ from measures"));
                }
                // PromQL `absent(v)`: one reduction of every series to at
                // most one synthesized sample.
                if let [Slot::Value(AggIntent::Absent { labels })] = measures.as_slice() {
                    if !matches!(reduction, Slot::Value(PlannerReduction::Reduce(keys)) if *keys == GroupKeys::none())
                        || filters.iter().any(Option::is_some)
                    {
                        return Err(invalid("absent reduces by no key, unfiltered"));
                    }
                    return Operator::absent(
                        input.clone(),
                        labels.clone(),
                        Arc::new(node.output_schema.clone()),
                    );
                }
                let Slot::Value(PlannerReduction::Reduce(keys)) = reduction else {
                    return Err(invalid(
                        "per-entity aggregate requires an explicit entity binding",
                    ));
                };
                // PromQL `histogram_quantile` over classic buckets: one
                // histogram per label set but `le`, interpolated as
                // Prometheus does. The frontend groups `without (le)`.
                if let [Slot::Value(AggIntent::HistogramQuantile { q, le })] = measures.as_slice() {
                    if !(keys.is_without()
                        && keys.keys() == [*le]
                        && filters.iter().all(Option::is_none))
                    {
                        return Err(invalid(
                            "histogram_quantile requires grouping without([le]) and no measure filter",
                        ));
                    }
                    return Operator::series_histogram_quantile(input.clone(), *q, *le);
                }
                let measures = measures
                    .iter()
                    .zip(output_names)
                    .enumerate()
                    .map(|(index, (m, name))| {
                        let column = |col: Option<usize>| {
                            col.map(Ok)
                                .unwrap_or_else(|| named_column(input, &ColumnRef::SampleValue))
                        };
                        let m = match m {
                            Slot::Value(AggIntent::Count) => Reduction::Count,
                            Slot::Value(AggIntent::Cardinality { cols, .. }) => {
                                Reduction::Cardinality(if cols.is_empty() {
                                    vec![column(None)?]
                                } else {
                                    cols.clone()
                                })
                            }
                            Slot::Value(AggIntent::FrequencyL2 { col, .. }) => {
                                Reduction::FrequencyL2(column(*col)?)
                            }
                            Slot::Value(AggIntent::FrequencyEntropy { col, .. }) => {
                                Reduction::FrequencyEntropy(column(*col)?)
                            }
                            Slot::Value(AggIntent::Sum { col }) => Reduction::Sum(column(*col)?),
                            Slot::Value(AggIntent::Avg { col }) => Reduction::Avg(column(*col)?),
                            Slot::Value(AggIntent::Min { col }) => Reduction::Min(column(*col)?),
                            Slot::Value(AggIntent::Max { col }) => Reduction::Max(column(*col)?),
                            Slot::Value(AggIntent::StdDev { col, population }) => {
                                Reduction::StdDev {
                                    column: column(*col)?,
                                    population: *population,
                                }
                            }
                            Slot::Value(AggIntent::Variance { col, population }) => {
                                Reduction::Variance {
                                    column: column(*col)?,
                                    population: *population,
                                }
                            }
                            Slot::Value(AggIntent::PearsonCorr { left, right }) => {
                                Reduction::PearsonCorr {
                                    left: *left,
                                    right: *right,
                                }
                            }
                            Slot::Value(AggIntent::Group) => Reduction::Group,
                            // PromQL `quantile by (G) (φ, v)` exactly: the
                            // group's values, interpolated as Prometheus does
                            // (NaN first). A filtered one has no kernel: the IR
                            // declares it NULL for a group with no matching
                            // row, where Prometheus gives NaN.
                            Slot::Value(AggIntent::Quantile { col, q, .. })
                                if !over_relation
                                    && filters.get(index).is_none_or(Option::is_none) =>
                            {
                                Reduction::Quantile {
                                    column: column(*col)?,
                                    q: *q.expect_value(),
                                }
                            }
                            // A SQL percentile (`approx_percentile_cont`)
                            // exactly: `percentile_cont`, NULL for a group
                            // with no (matching) value.
                            Slot::Value(AggIntent::Quantile { col, q, .. }) if over_relation => {
                                Reduction::Percentile {
                                    column: column(*col)?,
                                    q: *q.expect_value(),
                                }
                            }
                            _ => {
                                return Err(invalid(
                                    "aggregate intent has no native implementation",
                                ))
                            }
                        };
                        Ok((name.clone(), m))
                    })
                    .collect::<Result<_, Error>>()?;
                let groups = groups(input, keys)?;
                let global = groups.is_empty();
                Operator::aggregate(input.clone(), groups, measures)?
                    .with_measure_filters(
                        filters
                            .iter()
                            .map(|f| f.as_ref().map(|f| expression(&f.0, input)).transpose())
                            .collect::<Result<_, Error>>()?,
                    )?
                    .with_emit_empty_global(global && over_relation, None)
            }
            _ => Err(invalid("value operation has no native implementation")),
        },
        Payload::ASAP(ASAPOp::SummaryAgg {
            summary_type: family,
            input: update,
            reduction,
            filter,
            ..
        }) => {
            // Only an unfiltered per-series build reads its range with stale
            // markers (`stale_marker_keeping_range`): refused elsewhere, not
            // answered without them.
            if keeps_stale_markers(family) {
                return Err(invalid(
                    "a latest sample that a stale marker ends is built per series, unfiltered",
                ));
            }
            let build = summary_agg_build(
                input,
                family,
                node.parameters.as_ref(),
                update,
                reduction,
                None,
                over_relation,
            )?;
            match filter {
                Some(filter) => build.with_row_filter(expression(&filter.0, input)?),
                None => Ok(build),
            }
        }
        Payload::ASAP(ASAPOp::SummaryMerge { group_by, .. }) => {
            let state = summary_column(input)?;
            let groups = match group_by {
                // A rollup: each output group merges the input states whose
                // keys match. Counter states join time-ordered windows of
                // one series, never different series, and a Hydra's groups
                // share one state.
                Some(keys) => {
                    let family = &input.fields[state].dtype;
                    if !SummaryTypeCapability::merges_groups(family) {
                        return Err(invalid(format!(
                            "a rollup of {family:?} states: the summary type cannot merge different groups"
                        )));
                    }
                    keys.clone()
                }
                None => (0..input.fields.len())
                    .filter(|&i| i != state && Some(i) != input.time_index)
                    .collect(),
            };
            // A rollup of a relation's states to no keys is a global SQL
            // aggregate: one row, an empty state of the θ the merge
            // carries (the states'), over no input rows.
            let global = groups.is_empty() && group_by.is_some();
            Operator::summary_merge(input.clone(), state, groups)?
                .with_emit_empty_global(global && over_relation, node.parameters.clone())
        }
        Payload::ASAP(ASAPOp::SummaryEstimate { query, .. }) => {
            if let SketchStatistic::TopK { k } = query {
                return Operator::keyed_evaluation(
                    input.clone(),
                    summary_column(input)?,
                    *k,
                    Arc::new(node.output_schema.clone()),
                );
            }
            // A readout typed alike whichever build it reads (a quantile, a
            // norm, an entropy) needs no build; it is recorded as read into
            // a column. A count's type depends on the build, which only
            // `compile` reads, from the IR.
            if query.output_type(ReadoutValue::Column)
                != query.output_type(ReadoutValue::SeriesSample)
            {
                return Err(invalid(
                    "a count's type depends on the build it reads: compile its plan with `compile`",
                ));
            }
            Operator::sketch_evaluation(
                input.clone(),
                summary_column(input)?,
                query.clone(),
                ReadoutValue::Column,
            )
        }
        _ => Err(invalid(
            "physical operation has no native binding; the deployment runtime must execute it",
        )),
    }
}
/// The build for a `SummaryAgg` before its row filter: all groups sharing
/// one state (Hydra), a keyed state per group, or a state per group over
/// one value column. With `window_end`, a column grouped by after the
/// reduction's keys: a query-time chain's window ends. A state per group
/// into no groups over a relation's rows (`over_relation`) has an empty
/// state over no input rows, as a global SQL aggregate has one row.
fn summary_agg_build(
    input: &SchemaRef,
    family: &FieldDataType,
    parameters: Option<&SketchParams>,
    update: &planner_types::summary_type::SummaryUpdate,
    reduction: &PlannerReduction,
    window_end: Option<usize>,
    over_relation: bool,
) -> Result<Operator, Error> {
    let groups = |input: &SchemaRef, keys: &GroupKeys| -> Result<Vec<usize>, Error> {
        let mut columns = groups(input, keys)?;
        columns.extend(window_end);
        Ok(columns)
    };
    // A state per group of `groups` over `value`.
    let per_group = |value: usize, groups: Vec<usize>| -> Result<Operator, Error> {
        let global = groups.is_empty();
        Operator::per_group_summary_build(
            input.clone(),
            family.clone(),
            parameters.cloned(),
            value,
            input.time_index,
            groups,
        )?
        .with_emit_empty_global(global && over_relation, None)
        .map(|build| build.with_nan_ranked_last(over_relation))
    };
    if matches!(
        family,
        FieldDataType::Sketch(planner_types::summary_type::SketchAlgorithm::HydraCountMinSketch)
    ) {
        crate::capability::validate_summary_kernel(family, parameters, update)
            .map_err(Error::Invalid)?;
        let PlannerReduction::Reduce(keys) = reduction else {
            return Err(invalid("an all-groups summary requires explicit groups"));
        };
        let Some(SummaryInputExpr::Column(item)) = &update.item else {
            unreachable!("validated HydraCms item column")
        };
        // Validated: the unit count, a positive integer constant or a
        // non-negative weight column.
        return Operator::all_groups_summary_build(
            input.clone(),
            family.clone(),
            parameters.cloned(),
            named_column(input, item)?,
            row_weight(input, &update.weight)?,
            groups(input, keys)?,
        );
    }
    // An unkeyed frequency family (UnivMon) counts each value of its
    // one item column once: a value-frequency build over that column.
    if let (Some(item), true) = (
        crate::capability::unit_frequency_column(update),
        unkeyed_frequency_family(family),
    ) {
        crate::capability::validate_summary_kernel(family, parameters, update)
            .map_err(Error::Invalid)?;
        let PlannerReduction::Reduce(keys) = reduction else {
            return Err(invalid(
                "summary construction requires explicit grouping columns",
            ));
        };
        return per_group(named_column(input, item)?, groups(input, keys)?);
    }
    if let Some(item) = &update.item {
        let PlannerReduction::Reduce(keys) = reduction else {
            return Err(invalid("keyed summary requires explicit partitions"));
        };
        fn columns(
            expr: &SummaryInputExpr,
            input: &SchemaRef,
            result: &mut Vec<usize>,
        ) -> Result<(), Error> {
            match expr {
                SummaryInputExpr::Column(column) => result.push(named_column(input, column)?),
                SummaryInputExpr::Tuple(items) => {
                    for item in items {
                        columns(item, input, result)?;
                    }
                }
                _ => return Err(invalid("keyed summary needs explicit item columns")),
            }
            Ok(())
        }
        let mut items = Vec::new();
        columns(item, input, &mut items)?;
        return Operator::per_group_keyed_summary_build(
            input.clone(),
            family.clone(),
            parameters.cloned(),
            items,
            row_weight(input, &update.weight)?,
            groups(input, keys)?,
        );
    }
    crate::capability::validate_summary_kernel(family, parameters, update)
        .map_err(Error::Invalid)?;
    let SummaryInputExpr::Column(column) = &update.weight else {
        return Err(invalid(
            "summary update expression must be projected to a column",
        ));
    };
    let PlannerReduction::Reduce(keys) = reduction else {
        return Err(invalid(
            "summary construction requires explicit grouping columns",
        ));
    };
    per_group(named_column(input, column)?, groups(input, keys)?)
}
/// What each row adds in a keyed build: a projected weight column, or a
/// positive integer constant (1 for a row count) read without a column.
fn row_weight(input: &SchemaRef, weight: &SummaryInputExpr) -> Result<RowWeight, Error> {
    match weight {
        SummaryInputExpr::Column(weight) => Ok(RowWeight::Column(named_column(input, weight)?)),
        SummaryInputExpr::Constant(weight) => Ok(RowWeight::Constant(
            crate::capability::constant_row_weight(*weight).map_err(Error::Invalid)?,
        )),
        _ => Err(invalid(
            "keyed summary weight must be a projected column or a constant",
        )),
    }
}
/// Families whose state counts values of one column without keyed items:
/// their unit-frequency update builds over that column.
fn unkeyed_frequency_family(family: &FieldDataType) -> bool {
    matches!(family, FieldDataType::Sketch(kind) if matches!(
        kind,
        planner_types::summary_type::SketchAlgorithm::UnivMon
            | planner_types::summary_type::SketchAlgorithm::HLL
    ))
}
fn summary_column(input: &SchemaRef) -> Result<usize, Error> {
    let columns = input
        .fields
        .iter()
        .enumerate()
        .filter(|(_, f)| !matches!(f.dtype, FieldDataType::Plain(_)))
        .map(|(i, _)| i)
        .collect::<Vec<_>>();
    match columns.as_slice() {
        [column] => Ok(*column),
        _ => Err(invalid("one summary state column required")),
    }
}
/// The column of `input` that `column` names, resolved as the planner
/// resolves it (`resolve_column_ref`): a name must be unique, and the
/// sample value is the `value` column or, after an aggregate renamed it, the
/// one numeric column. An outer `sum by (job)` over `sum without (instance)
/// (m)` updates on `sum` of `[job, $promql_series_identity, sum]`.
fn named_column(input: &SchemaRef, column: &ColumnRef) -> Result<usize, Error> {
    planner_types::ir::scalar::resolve_column_ref(column, input)
        .map_err(|error| invalid(format!("summary update column: {error}")))
}
/// The `Sort` an exact top-k lowers to: the first `k` rows of each
/// `partitions` group by the column `value`, largest first, NULL and NaN
/// last. `topk by (job) (2, m)` keeps each job's two largest samples.
fn top_k_sort(
    input: &SchemaRef,
    value: usize,
    partitions: Vec<usize>,
    k: u64,
) -> Result<Operator, Error> {
    Operator::sort(
        input.clone(),
        vec![SortKey {
            column: value,
            descending: true,
            nulls_first: false,
        }],
        partitions,
        Some(k),
    )
}

/// An exact top-k `Aggregate{Reduce(keys), [TopK{k}]}` over `child` (PromQL
/// `topk`, SQL's heavy hitter) reading `input`, lowered: the first `k` rows
/// of its input per `keys` partition by the ranked value ([`top_k_sort`]),
/// then a projection of its ranked rows' columns. `topk(2, sum by (job)
/// (x))` over job sums `a=7, b=10, c=3` answers `b=10` and `a=7`.
fn lower_exact_topk(
    child: &std::rc::Rc<OperatorNode>,
    keys: &GroupKeys,
    k: u64,
    input: &SchemaRef,
    output: &SchemaRef,
) -> Result<(Option<Operator>, Operator), Error> {
    let ranked = |error: String| invalid(format!("top-k: {error}"));
    let value = planner_types::ir::schema::topk::ranked_column(child)
        .map_err(|error| ranked(error.to_string()))?;
    let columns = planner_types::ir::schema::topk::ranked_row_projection(
        child,
        &PlannerReduction::Reduce(keys.clone()),
        &output.fields[keys.len()].name,
    )
    .map_err(|error| ranked(error.to_string()))?
    .into_iter()
    .map(|item| match item.expr {
        ScalarExpr::Column(column) => {
            Ok((item.alias.unwrap_or_default(), Expression::Column(column)))
        }
        _ => Err(ranked("a ranked row projects columns".into())),
    })
    .collect::<Result<_, _>>()?;
    Ok((
        Some(top_k_sort(input, value, groups(input, keys)?, k)?),
        Operator::project(input.clone(), columns)?.with_output_schema(output.clone())?,
    ))
}

/// PromQL `count_values("l", v)` as `Aggregate{Reduce(keys),
/// [CountValues{l}]}` reading `input`, lowered: a projection adding the
/// value as text in the label `l` ([`Expression::FloatText`]), then a count
/// per group and value text. `l` replaces a grouping label of that name:
/// `count_values by (job) ("job", v)` over `{job=a} 2` and `{job=b} 2`
/// answers `{job="2"} 2`. A `without` grouping that excludes `l` removes it
/// again (the IR's `output` has no `l`), so the count is per group only:
/// `count_values("zone", v) without (instance, zone)` adds no projection.
fn lower_count_values(
    keys: &GroupKeys,
    label: &str,
    input: &SchemaRef,
    output: &SchemaRef,
) -> Result<(Option<Operator>, Operator), Error> {
    let (project, partitions) = if output.fields.iter().any(|field| field.name == label) {
        let value = named_column(input, &ColumnRef::SampleValue)?;
        let project = lowering::widening_projection(
            input,
            [(label.to_string(), Expression::FloatText(value))],
        )?;
        let text = input.fields.len();
        let mut partitions = groups(input, keys)?;
        match partitions
            .iter()
            .position(|&key| input.fields[key].name == label)
        {
            Some(key) => partitions[key] = text,
            None => partitions.push(text),
        }
        (Some(project), partitions)
    } else {
        (None, groups(input, keys)?)
    };
    let counted = project
        .as_ref()
        .map_or_else(|| input.clone(), Operator::schema);
    let aggregate =
        Operator::aggregate(counted, partitions, vec![(String::new(), Reduction::Count)])?
            .with_output_schema(output.clone())?;
    Ok((project, aggregate))
}

/// `node` with its `without` grouping (PromQL `sum without (instance) (m)`)
/// over `inputs` resolved to the columns it keeps
/// ([`without_kept_columns`](planner_types::ir::schema::aggregate_schema::without_kept_columns)),
/// as a `by` grouping; `None` for a node without one. A kept series
/// identity, or label map, keeps every label but the excluded ones and
/// `__name__`: the returned projection rewrites it in place first, for an
/// aggregation (an `Aggregate` or a `SummaryAgg`), whose output keeps that
/// label set. A `Sort` or `Limit` keeps each row's labels, so the
/// projection appends each rewritten label set as a partition column
/// instead, and returns how many it appended: the caller drops them after
/// the node. `topk without (instance) (1, m)` partitions
/// `{__name__=m, job=a, instance=1}` by `{job=a}`. A top-k `Aggregate`
/// over a series identity is refused one.
fn resolve_without(
    node: &PhysicalASAPDAGNode,
    inputs: &[SchemaRef],
) -> Result<Option<(PhysicalASAPDAGNode, Option<Operator>, usize)>, Error> {
    let (keys, output_has_one_label_set_per_group) = match &node.payload {
        // `histogram_quantile` reads its `without([le])` grouping itself.
        Payload::NonASAP(NonASAPOp::Aggregate { measures, .. })
            if matches!(
                measures.as_slice(),
                [Slot::Value(AggIntent::HistogramQuantile { .. })]
            ) =>
        {
            return Ok(None)
        }
        Payload::NonASAP(NonASAPOp::Aggregate {
            reduction: Slot::Value(PlannerReduction::Reduce(keys)),
            measures,
            ..
        }) => {
            let ranking = matches!(measures.as_slice(), [Slot::Value(AggIntent::TopK { .. })]);
            (keys, !ranking)
        }
        Payload::ASAP(ASAPOp::SummaryAgg {
            reduction: PlannerReduction::Reduce(keys),
            ..
        }) => (keys, true),
        Payload::NonASAP(
            NonASAPOp::Sort { partition_by, .. } | NonASAPOp::Limit { partition_by, .. },
        ) => (partition_by, false),
        _ => return Ok(None),
    };
    if !keys.is_without() {
        return Ok(None);
    }
    let [input] = inputs else {
        return Err(invalid("a without grouping reads one input"));
    };
    check_grouping_columns(input, keys.keys())?;
    let excluded: Vec<String> = keys
        .keys()
        .iter()
        .map(|&i| input.fields[i].name.clone())
        .collect();
    // `count_values("zone", v)`'s label replaces a kept label `zone`, as
    // Prometheus overwrites it before grouping: the kept label set drops it
    // too, so `{job=b, zone=z}` and `{job=b}` with the value 2 are one group
    // `{job=b, zone="2"}`. Whether the label itself is output (not when the
    // grouping removes it: an excluded label or `__name__`) is the IR's
    // `output`, which `lower_count_values` reads; removing such a label
    // twice here changes nothing.
    let replaced = match &node.payload {
        Payload::NonASAP(NonASAPOp::Aggregate { measures, .. }) => match measures.as_slice() {
            [Slot::Value(AggIntent::CountValues { label })] => Some(label.clone()),
            _ => None,
        },
        _ => None,
    };
    let removed: Vec<String> = excluded.iter().cloned().chain(replaced).collect();
    let kept =
        planner_types::ir::schema::aggregate_schema::without_kept_columns(input, keys.keys());
    let ranks_rows = matches!(
        node.payload,
        Payload::NonASAP(NonASAPOp::Sort { .. } | NonASAPOp::Limit { .. })
    );
    let mut rewrites = false;
    let columns: Vec<(String, Expression)> = (0..input.fields.len())
        .map(|i| {
            let field = &input.fields[i];
            let expression =
                if !kept.contains(&i) || !planner_types::ir::schema::is_label_set_column(field) {
                    Expression::Column(i)
                } else if field.name == SERIES_IDENTITY_COLUMN {
                    rewrites = true;
                    Expression::LabelIdentity {
                        column: i,
                        excluding: removed
                            .iter()
                            .cloned()
                            .chain(["__name__".to_string()])
                            .collect(),
                    }
                } else {
                    rewrites = true;
                    Expression::LabelSet {
                        column: i,
                        labels: removed.clone(),
                        without: true,
                    }
                };
            (field.name.clone(), expression)
        })
        .collect();
    let (columns, kept, appended) = match (rewrites, output_has_one_label_set_per_group) {
        (false, _) | (true, true) => (columns, kept, 0),
        (true, false) if ranks_rows => {
            // The rows keep their label sets; each kept label-set column's
            // rewrite is appended and partitions in its place.
            let mut all: Vec<(String, Expression)> = (0..input.fields.len())
                .map(|i| (input.fields[i].name.clone(), Expression::Column(i)))
                .collect();
            let mut partition = Vec::with_capacity(kept.len());
            for (i, (_, expression)) in columns.into_iter().enumerate() {
                if !kept.contains(&i) {
                    continue;
                }
                match expression {
                    Expression::Column(_) => partition.push(i),
                    rewritten => {
                        partition.push(all.len());
                        all.push((format!("__without_partition_{i}"), rewritten));
                    }
                }
            }
            let appended = all.len() - input.fields.len();
            (all, partition, appended)
        }
        (true, false) => {
            return Err(invalid(
                "a without top-k over series identity needs each row's labels kept",
            ))
        }
    };
    let mut node = node.clone();
    let kept = GroupKeys::by(kept);
    match &mut node.payload {
        Payload::NonASAP(NonASAPOp::Aggregate { reduction, .. }) => {
            *reduction = Slot::Value(PlannerReduction::Reduce(kept))
        }
        Payload::ASAP(ASAPOp::SummaryAgg { reduction, .. }) => {
            *reduction = PlannerReduction::Reduce(kept)
        }
        Payload::NonASAP(
            NonASAPOp::Sort { partition_by, .. } | NonASAPOp::Limit { partition_by, .. },
        ) => *partition_by = kept,
        _ => unreachable!("matched above"),
    }
    let projection = rewrites
        .then(|| Operator::project(input.clone(), columns))
        .transpose()?;
    Ok(Some((node, projection, appended)))
}
fn groups(input: &SchemaRef, groups: &GroupKeys) -> Result<Vec<usize>, Error> {
    if groups.is_without() {
        return Err(invalid("grouping without requires resolved label columns"));
    }
    check_grouping_columns(input, groups.keys())?;
    Ok(groups.keys().to_vec())
}
/// An error unless every column of `columns` is a column of `input`.
fn check_grouping_columns(input: &SchemaRef, columns: &[usize]) -> Result<(), Error> {
    if columns.iter().any(|&i| i >= input.fields.len()) {
        return Err(invalid("grouping column out of range"));
    }
    Ok(())
}
fn expression(
    expr: &ScalarExpr<PhysicalASAPNodeId>,
    input: &SchemaRef,
) -> Result<Expression, Error> {
    let expr = local_scalar(expr)?;
    Ok(Expression::planner(
        crate::expressions::CompiledExpression::compile(&expr, input)?,
    ))
}

// Bound recursion before invoking the upstream recursive provenance validator.
fn preflight_depth(dag: &PhysicalASAPDAG) -> Result<(), Error> {
    let mut remaining = dag
        .nodes
        .iter()
        .map(|node| (node.id, 0usize))
        .collect::<BTreeMap<_, _>>();
    if remaining.len() != dag.nodes.len() {
        return Err(invalid("duplicate Planner node"));
    }
    let mut consumers = BTreeMap::<_, Vec<_>>::new();
    for edge in &dag.edges {
        if !remaining.contains_key(&edge.producer) {
            return Err(invalid("missing Planner edge producer"));
        }
        *remaining
            .get_mut(&edge.consumer)
            .ok_or_else(|| invalid("missing Planner edge consumer"))? += 1;
        consumers
            .entry(edge.producer)
            .or_default()
            .push(edge.consumer);
    }
    let mut ready = remaining
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(id, _)| *id)
        .collect::<std::collections::VecDeque<_>>();
    let mut depths = BTreeMap::new();
    let mut visited = 0;
    while let Some(id) = ready.pop_front() {
        visited += 1;
        let depth = *depths.get(&id).unwrap_or(&1usize);
        if depth > 128 {
            return Err(invalid("DAG exceeds the supported execution depth of 128"));
        }
        for &consumer in consumers.get(&id).into_iter().flatten() {
            let next = depths.entry(consumer).or_insert(1);
            *next = (*next).max(depth + 1);
            let count = remaining.get_mut(&consumer).expect("validated endpoint");
            *count -= 1;
            if *count == 0 {
                ready.push_back(consumer);
            }
        }
    }
    if visited != dag.nodes.len() {
        return Err(invalid("Planner DAG contains a cycle"));
    }
    Ok(())
}

/// Join predicates address the concatenated left/right schema.
fn semi_join_keys(
    expr: &ScalarExpr,
    left: usize,
    right: usize,
    keys: &mut Vec<(usize, usize)>,
) -> Result<(), Error> {
    match expr {
        ScalarExpr::BoolAnd(parts) => {
            for part in parts {
                semi_join_keys(part, left, right, keys)?;
            }
        }
        ScalarExpr::Compare {
            left: a,
            op: CompareOpKind::Eq,
            right: b,
            ..
        } => {
            let (ScalarExpr::Column(a), ScalarExpr::Column(b)) = (a.as_ref(), b.as_ref()) else {
                return Err(invalid("semi-join requires column equality keys"));
            };
            let (a, b) = if a < b { (*a, *b) } else { (*b, *a) };
            if a >= left || b < left || b >= left + right {
                return Err(invalid("semi-join key must match left to right"));
            }
            keys.push((a, b - left));
        }
        _ => return Err(invalid("unsupported semi-join predicate")),
    }
    Ok(())
}

/// Resolve equality keys against the Planner join's concatenated input schema.
/// Deployments may use these positions to bind their source columns.
pub fn equijoin_keys(
    pred: &planner_types::ir::Predicate,
    left: &planner_types::ir::schema::Schema,
    right: &planner_types::ir::schema::Schema,
) -> Result<Vec<(usize, usize)>, Error> {
    let mut keys = Vec::new();
    semi_join_keys(&pred.0, left.fields.len(), right.fields.len(), &mut keys)?;
    if keys.is_empty() {
        return Err(invalid("semi-join requires explicit matching keys"));
    }
    Ok(keys)
}

fn local_scalar(expr: &ScalarExpr<PhysicalASAPNodeId>) -> Result<ScalarExpr, Error> {
    if !expr.operator_refs().is_empty() {
        return Err(invalid(
            "scalar plan reads require explicit execution bindings",
        ));
    }
    Ok(expr.map_operator_refs(&mut |_| unreachable!("no operator references")))
}

#[cfg(test)]
mod tests;

/// Helpers for the Planner's own tests (`test-support`).
#[cfg(feature = "test-support")]
pub mod test_support;

/// The widths of a cover's levels `levels`, in its order (widest first);
/// `None` when one is not a chain.
fn cover_level_widths_ms(
    levels: &[PhysicalASAPNodeId],
    nodes: &BTreeMap<NodeId, &PhysicalASAPDAGNode>,
) -> Option<Vec<u64>> {
    levels
        .iter()
        .map(|&level| {
            nodes
                .get(&(level as NodeId))
                .and_then(|node| node.payload.chain_tumbling_window_width_ms())
        })
        .collect()
}

/// The window a chain-shaped node `id` (a chain, or `SummaryMergeWindows`,
/// named `what` in errors) reads from its input, `(T - end_offset_ms -
/// length_ms, T - end_offset_ms]`, as `(end_offset_ms, length_ms,
/// built_for_readers)`. Refreshed: its newest window, `(0, length_ms,
/// false)`. Built for its readers: the window they read
/// ([`window_read_above`]), refused unless whole windows of
/// `whole_windows_of_ms` when that is given.
fn chain_input_window(
    id: NodeId,
    graph: &CompileGraph<'_>,
    what: &str,
    whole_windows_of_ms: Option<i64>,
) -> Result<(i64, i64, bool), Error> {
    let millis = |ms: u64| i64::try_from(ms).map_err(|_| invalid("a chain's read overflows Int64"));
    if let InputRows::LastWindow { length_ms } = graph.input_time_access(id).reads {
        return Ok((0, millis(length_ms)?, false));
    }
    let read = window_read_above(id, graph).ok_or_else(|| {
        invalid(format!(
            "node {id}: {what} built for its readers is read outside the time ranges above it"
        ))
    })?;
    let (end_offset_ms, length_ms) = (
        millis(read.ends_before_evaluation_ms)?,
        millis(read.length_ms)?,
    );
    if let Some(width_ms) = whole_windows_of_ms {
        if end_offset_ms % width_ms != 0 || length_ms % width_ms != 0 {
            return Err(invalid(format!(
                "node {id}: a window ({end_offset_ms} ms back, {length_ms} ms wide) is not \
                 whole tumbling windows of {width_ms} ms"
            )));
        }
    }
    Ok((end_offset_ms, length_ms, true))
}

/// The window of data a stored chain `id` is read for: the window its
/// readers read ([`window_read_above`]), further back by the `TimeShift`s
/// below it, whose rows each window summarizes. `None` when it is read
/// unbounded. An error when the shifts move the window after the
/// evaluation time, or when covers read it over shifts (a cover takes
/// windows by their ends, `TimeRangeCover` over shifted windows is not
/// supported).
///
/// Example: `TimeRange(5m)` over a chain over `TimeShift(2m)`: 2 minutes
/// back, 5 minutes long.
fn stored_chain_read_window(
    id: NodeId,
    graph: &CompileGraph<'_>,
) -> Result<Option<TimeWindow>, Error> {
    refuse_merged_windows_over_a_shift(id, graph)?;
    let Some(read) = window_read_above(id, graph) else {
        return Ok(None);
    };
    let shift_ms = shift_ms_below_chain(graph, id)
        .ok_or_else(|| invalid(format!("materialized view {id}: its shifts overflow Int64")))?;
    if shift_ms == 0 {
        return Ok(Some(read));
    }
    if cover_reads_of(id, graph).is_some() {
        return Err(invalid(format!(
            "materialized view {id}: a time-range cover over a chain over a time shift"
        )));
    }
    let ends_before_evaluation_ms = i64::try_from(read.ends_before_evaluation_ms)
        .ok()
        .and_then(|ms| ms.checked_add(shift_ms))
        .and_then(|ms| u64::try_from(ms).ok())
        .ok_or_else(|| {
            invalid(format!(
                "materialized view {id}: a chain over a time shift is read after the evaluation time"
            ))
        })?;
    Ok(Some(TimeWindow {
        ends_before_evaluation_ms,
        ..read
    }))
}

/// Refuses `id` when it is a `SummaryMergeWindows` whose narrowest chain
/// reads its input through `TimeShift`s ([`shift_ms_below_chain`]): its
/// wider windows are refreshed at their own phase and grouped from the
/// epoch, which the narrower windows' shifted stamps do not line up with,
/// so it is refused rather than answered from the wrong windows (ProjectASAP/ASAPPlanner#1704).
/// Example: 5-minute windows merged from a 1-minute chain over
/// `TimeShift(5m)`.
fn refuse_merged_windows_over_a_shift(id: NodeId, graph: &CompileGraph<'_>) -> Result<(), Error> {
    let mut narrowest = id;
    while let Payload::ASAP(ASAPOp::SummaryMergeWindows { .. }) = &graph.nodes[&narrowest].payload {
        match first_input(narrowest, graph.dependencies) {
            Some(input) => narrowest = input,
            None => return Ok(()),
        }
    }
    if narrowest != id && shift_ms_below_chain(graph, narrowest) != Some(0) {
        return Err(invalid(format!(
            "node {id}: wider windows merged from a chain over a time shift"
        )));
    }
    Ok(())
}

/// How the covers reading `id` read it, when every compiled reader of it
/// is a `TimeRangeCover`: per cover, its range, its levels' widths and
/// `id`'s index among them (each distinct read once). A query run then
/// reads only the union of the windows those covers take from `id`
/// (`Scan::materialized_view`). `None` when another operator reads it.
/// Example: a 1 h and a 70 min cover over 5 min and 15 s levels: two
/// reads of the 15 s level, whose edge windows differ.
fn cover_reads_of(id: NodeId, graph: &CompileGraph<'_>) -> Option<Vec<CoverLevel>> {
    let readers = graph.consumers.get(&id)?;
    let mut reads: Vec<CoverLevel> = Vec::new();
    for reader in readers {
        let Payload::NonASAP(NonASAPOp::TimeRangeCover {
            range,
            offset_ms,
            levels,
        }) = &graph.nodes.get(reader)?.payload
        else {
            return None;
        };
        let read = CoverLevel {
            range_ms: u64::try_from(range.as_millis()).ok()?,
            offset_ms: *offset_ms,
            level_widths_ms: cover_level_widths_ms(levels, graph.nodes)?,
            level: levels.iter().position(|&level| level as NodeId == id)?,
        };
        if !reads.contains(&read) {
            reads.push(read);
        }
    }
    (!reads.is_empty()).then_some(reads)
}

/// `node`, or the left input below the semi- and anti-joins with a free variable
/// relation at `node`: each keeps some of its left input's rows (series)
/// as they are. Example: `Semi(TimeRange(Scan), FreeVariableRelation(web.H))`
/// gives `TimeRange(Scan)`.
fn below_free_variable_selections(
    mut node: &std::rc::Rc<OperatorNode>,
) -> &std::rc::Rc<OperatorNode> {
    while let Some(join) = node.non_asap().and_then(NonASAPOp::free_variable_join) {
        node = join.left;
    }
    node
}
