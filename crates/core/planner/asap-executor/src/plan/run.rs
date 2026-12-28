//! How a DAG runs: each node by its plan `Lifetime`, the run's scope and
//! its consumers at each evaluation time, one producer per run of a node
//! (see the crate README).
use super::{Node, NodeId, PhysicalDAG};
use crate::runtime::{IngestionOutputs, Input, Producer, RunContext, RunProducers};
use crate::values::Error;
use futures::TryStreamExt;
use planner_types::stages::Lifetime;
use std::{cell::RefCell, collections::BTreeMap, fmt::Debug, rc::Rc};

/// A query-time run: one output stream per root. Rejects an ingestion
/// scope, and a computed node with [`Lifetime::None`] and more than one
/// consumer (a planner bug), before any operator starts.
pub(crate) fn execute<'r, V: 'r, S: Clone + PartialEq + Debug + 'r>(
    dag: &'r PhysicalDAG<'_, V, S>,
    roots: &[NodeId],
    context: RunContext,
) -> Result<Vec<Input<'r, V>>, Error> {
    if context.evaluation_time_ms().is_none() {
        return Err(Error::Invalid(
            "`execute` takes a query scope; run an ingestion scope with `execute_ingestion`".into(),
        ));
    }
    start(dag, roots, context)
}

/// An ingestion run: every root's batches, the outputs the caller writes.
/// The runtime polls the roots together, so a node feeding several of them
/// is computed once and each batch reaches every consumer. Rejects a query
/// scope.
pub(crate) fn execute_ingestion<'r, V: 'r, S: Clone + PartialEq + Debug + 'r>(
    dag: &'r PhysicalDAG<'_, V, S>,
    roots: &[NodeId],
    context: RunContext,
) -> Result<impl std::future::Future<Output = Result<IngestionOutputs<V>, Error>> + 'r, Error> {
    if context.evaluation_time_ms().is_some() {
        return Err(Error::Invalid(
            "`execute_ingestion` takes an ingestion scope; run a query scope with `execute`".into(),
        ));
    }
    let outputs = start(dag, roots, context)?;
    Ok(futures::future::try_join_all(
        outputs.into_iter().map(TryStreamExt::try_collect),
    ))
}

/// A node runs once per time it is evaluated at: an `@` anchor above it
/// evaluates it at another time than the run's.
type ProducerKey = (NodeId, Option<i64>);

/// How a node runs in a run, from the run's scope, its plan `Lifetime`,
/// whether it is a leaf and how many consumers it has at its evaluation
/// time. This is the one statement of the rule; the crate README describes
/// it for callers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NodeRun {
    /// Query time, a leaf with `Lifetime::None` (a raw data slot, or any
    /// other leaf such as a constant, whose rows the operator keeps) or
    /// `AcrossEvaluations` (a materialized view slot, or raw data kept at
    /// ingestion, whose rows a store keeps). Each consumer reads it on its own and nothing is held.
    /// Stage 3 never gives a query-time `None` result more than one
    /// consumer; a view slot, or a leaf in a hand-built DAG, may have
    /// several. Example: an `AcrossEvaluations` scan read by two queries is
    /// two store reads.
    ReadPerConsumer,
    /// Query time, a `OneEvaluation` node (computed or a leaf) with more
    /// than one consumer: run to the end once before any consumer reads it,
    /// then read by each consumer, as the planner charges one run whose
    /// output is held. Likewise a computed `AcrossEvaluations` node with
    /// more than one consumer: an unbound view, which a compile with its
    /// view slot not bound computes for its readers in the query run, or a
    /// node of a hand-built DAG. Example: a `OneEvaluation` scan read by
    /// three queries is one store read whose batches every query reads; a
    /// stored chain no view slot binds, read by two queries, is built once
    /// and read by both.
    Held,
    /// Every other node: one run whose batches reach each consumer as they
    /// come. At query time it has one consumer (a computed `None` node with
    /// several is a planner bug, which `start` rejects).
    Streamed,
}
fn run_as<V, S>(node: &Node<'_, V, S>, query: bool, consumers: usize) -> NodeRun {
    match (query, node.lifetime, node.inputs.is_empty()) {
        (true, Lifetime::None | Lifetime::AcrossEvaluations(_), true) => NodeRun::ReadPerConsumer,
        (true, Lifetime::OneEvaluation(_) | Lifetime::AcrossEvaluations(_), _) if consumers > 1 => {
            NodeRun::Held
        }
        _ => NodeRun::Streamed,
    }
}

/// A (node, evaluation time) a run reaches. Example: a scan read by both
/// sides of a division at time T has `consumers: 2`, and `input_context` is
/// T's context (another time's under an `@` anchor).
struct ReachedNode {
    consumers: usize,
    /// The run context its inputs run in.
    input_context: RunContext,
}
type Reached = BTreeMap<ProducerKey, ReachedNode>;

/// Visit `id` once per evaluation time, before any operator starts:
/// validate its run context, count its consumers and record its inputs'
/// context.
fn reach<V, S>(
    dag: &PhysicalDAG<'_, V, S>,
    id: NodeId,
    context: &RunContext,
    reached: &mut Reached,
) -> Result<(), Error> {
    let key = (id, context.evaluation_time_ms());
    if let Some(reached) = reached.get_mut(&key) {
        reached.consumers += 1;
        return Ok(());
    }
    let node = &dag.nodes[&id];
    node.operator.validate_context(context)?;
    let input_context = node
        .operator
        .input_context(context)
        .map_err(|source| Error::AtNode {
            node: id,
            operation: node.operator.name().into(),
            source: Box::new(source),
        })?;
    for &child in &node.inputs {
        reach(dag, child, &input_context, reached)?;
    }
    reached.insert(
        key,
        ReachedNode {
            consumers: 1,
            input_context,
        },
    );
    Ok(())
}

fn build<'r, V: 'r, S: 'r>(
    dag: &'r PhysicalDAG<'_, V, S>,
    id: NodeId,
    context: &RunContext,
    reached: &Reached,
    states: &mut BTreeMap<ProducerKey, Rc<RefCell<Producer<'r, V>>>>,
    run_producers: &RunProducers<'r, V>,
) -> Result<Rc<RefCell<Producer<'r, V>>>, Error> {
    let key = (id, context.evaluation_time_ms());
    let node = &dag.nodes[&id];
    let reached_node = &reached[&key];
    let run = run_as(node, key.1.is_some(), reached_node.consumers);
    if run != NodeRun::ReadPerConsumer {
        if let Some(state) = states.get(&key) {
            return Ok(Rc::clone(state));
        }
    }
    let input_context = &reached_node.input_context;
    let mut inputs = Vec::new();
    for &child in &node.inputs {
        inputs.push(Input::subscribe(build(
            dag,
            child,
            input_context,
            reached,
            states,
            run_producers,
        )?));
    }
    let stream = node
        .operator
        .start(inputs, context.clone())
        .map_err(|source| Error::AtNode {
            node: id,
            operation: node.operator.name().into(),
            source: Box::new(source),
        })?;
    let op = node.operator.as_ref();
    let state = Producer::start(
        id,
        node.operator.name().into(),
        stream,
        Box::new(move |value| op.output_bytes(value)),
        context.clone(),
        run == NodeRun::Held,
        match run {
            NodeRun::ReadPerConsumer => 1,
            NodeRun::Held | NodeRun::Streamed => reached_node.consumers,
        },
        run_producers,
    );
    if run != NodeRun::ReadPerConsumer {
        states.insert(key, Rc::clone(&state));
    }
    Ok(state)
}

fn start<'r, V: 'r, S: Clone + PartialEq + Debug + 'r>(
    dag: &'r PhysicalDAG<'_, V, S>,
    roots: &[NodeId],
    context: RunContext,
) -> Result<Vec<Input<'r, V>>, Error> {
    if context.is_cancelled() {
        return Err(Error::Cancelled);
    }
    dag.validate(roots)?;
    let mut reached = Reached::new();
    for &root in roots {
        reach(dag, root, &context, &mut reached)?;
    }
    for (&(id, time), ReachedNode { consumers, .. }) in &reached {
        let node = &dag.nodes[&id];
        if let (Some(time), Lifetime::None, false, 2..) =
            (time, node.lifetime, node.inputs.is_empty(), *consumers)
        {
            return Err(Error::Invalid(format!(
                "node {id} ({}) at evaluation time {time} has {consumers} consumers but \
                 Lifetime::None; a shared query-time output must be OneEvaluation (planner bug)",
                node.operator.name()
            )));
        }
    }
    let mut states = BTreeMap::new();
    let run_producers = RunProducers::default();
    roots
        .iter()
        .map(|&id| {
            build(dag, id, &context, &reached, &mut states, &run_producers).map(Input::subscribe)
        })
        .collect()
}

#[cfg(test)]
mod tests;
