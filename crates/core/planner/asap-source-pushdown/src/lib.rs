//! The planner's source phase, after plan selection: which nodes of a
//! selected plan a source computes before ingest (source pushdown), from the
//! capabilities it declares ([`SourceCapabilities`]). The bottom-up rule
//! ([`assign_to_source`]) returns the source's sub-DAG and the metrics the
//! data plane still reads raw ([`SourceAssignment`]); the data plane writes
//! them as its source's file (for the collector, `collector-views.json`,
//! docs/design/collector-sketch-ingest.md, §1 and §2).
//!
//! A node is assigned to the source if and only if (e) its states do not
//! depend on the order of their samples, (a) its operator and arguments are
//! within the capabilities, (b) every input is assigned (a raw `Scan` is
//! assigned by (a) alone), (c) it runs at ingestion, and (d) it is correct
//! on one source instance's partition of the series; the rules are
//! checked in that order. The
//! assigned nodes whose output leaves the source (the producers of cut
//! edges) are the sub-DAG's roots: a `Scan` among them is the raw path, any
//! other must be a materialized view, or it and every assigned node above it
//! are unassigned, until each is a `Scan` or a view.

#![warn(unreachable_pub)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use asap_types::deployment_capabilities::source::{
    PartitionedBy, ReductionKind, SourceCapabilities, SourceKind, SourceSummary, SummaryInputKind,
};
use asap_types::ir::operator::arguments::{Reduction, Source};
use asap_types::ir::operator::kind::OperatorKind;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::scalar::{ColumnRef, CompareOpKind, ScalarValue};
use asap_types::ir::schema::{holds_order_sensitive_state, FieldDataType};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator, ScalarExpr};
use asap_types::plan::installable_plan::{InstallablePlan, InstallablePlanError};
use asap_types::plan::physical_asap_dag::{
    PhysicalASAPDAG, PhysicalASAPDAGNode, PhysicalASAPNodeId,
};
use asap_types::summary_type::{SketchAlgorithm, SummaryInputExpr, SummaryUpdate};

/// What the source computes before ingest: the source phase's output.
#[derive(Debug, Clone, PartialEq)]
pub struct SourceAssignment {
    /// The sub-DAG the source runs: the assigned nodes but the `Scan`s that
    /// feed no assigned node, and the edges between them, as in the plan.
    /// Its `roots` are the views whose states leave the source.
    pub dag: PhysicalASAPDAG,
    /// Per metric a `Scan` of the plan reads: whether the data plane still
    /// reads its raw samples (a `Scan` of it feeds a node off the source, is
    /// a query root, or runs at query time).
    pub backend_reads_raw: BTreeMap<String, bool>,
    /// Why each other node is not assigned, in node order: the first rule it
    /// fails, in the order (e), (a)–(d).
    pub not_assigned: Vec<(PhysicalASAPNodeId, NotAssigned)>,
}

impl SourceAssignment {
    /// The views the source builds (`dag.roots`): what the parallelism phase
    /// takes as the source's views.
    pub fn views(&self) -> BTreeSet<PhysicalASAPNodeId> {
        self.dag.roots.iter().copied().collect()
    }
}

/// Why a node is not assigned to the source, for the caller's report.
#[derive(Debug, Clone, PartialEq)]
pub enum NotAssigned {
    /// Rule (a), with what is outside the capabilities.
    NotInCapabilities(String),
    /// Rule (b): an input is not assigned.
    InputNotAssigned,
    /// Rule (c): it does not run at ingestion.
    NotAtIngestion,
    /// Rule (d): not correct on one source instance's partition.
    NotLocalToPartition,
    /// v1: a node whose output leaves the source (a sub-DAG root) that
    /// is not a materialized view, or a node above one.
    RootNotAView,
    /// Rule (e): its states depend on the order of their samples (a
    /// counter's, an instant rate's), so the data plane computes its windows
    /// again from raw samples when late ones come, whatever the
    /// capabilities declare.
    OrderSensitive,
}

/// The nodes of the selected `plan` the source computes before ingest, by
/// rules (e), (a)–(d) and the view-root rule, with why each other node is
/// not assigned. Errs for a plan whose views do not derive, or whose
/// sub-DAG does not derive its views on its own.
pub fn assign_to_source(
    plan: &InstallablePlan,
    capabilities: &SourceCapabilities,
) -> Result<SourceAssignment, InstallablePlanError> {
    let dag = &plan.dag;
    let index = Index::new(dag);
    let views: BTreeSet<PhysicalASAPNodeId> = plan
        .materialized_views()?
        .into_iter()
        .map(|view| view.node_id)
        .collect();
    let mut assigned: BTreeSet<PhysicalASAPNodeId> = BTreeSet::new();
    let mut reasons: BTreeMap<PhysicalASAPNodeId, NotAssigned> = BTreeMap::new();
    for id in index.bottom_up() {
        let node = index.node(id);
        let reason = holds_order_sensitive_state(&node.output_schema)
            .then_some(NotAssigned::OrderSensitive)
            .or_else(|| {
                within_capabilities(node, &index, capabilities)
                    .err()
                    .map(NotAssigned::NotInCapabilities)
            })
            .or_else(|| {
                (!index
                    .inputs(id)
                    .iter()
                    .all(|input| assigned.contains(input)))
                .then_some(NotAssigned::InputNotAssigned)
            })
            .or_else(|| {
                (node.output_state.timing != ExecutionTiming::IngestionTime)
                    .then_some(NotAssigned::NotAtIngestion)
            })
            .or_else(|| {
                (!local_to_partition(node, &index, &capabilities.placement.partitioned_by))
                    .then_some(NotAssigned::NotLocalToPartition)
            });
        match reason {
            Some(reason) => {
                reasons.insert(id, reason);
            }
            None => {
                assigned.insert(id);
            }
        }
    }
    // v1: every sub-DAG root that is not a `Scan` must be a view; otherwise it
    // and every assigned node above it go back to the data plane.
    loop {
        let bad = assigned.iter().copied().find(|&id| {
            !index.is_scan(id) && index.is_sub_dag_root(id, &assigned) && !views.contains(&id)
        });
        let Some(bad) = bad else { break };
        for id in index.above(bad) {
            if assigned.remove(&id) {
                reasons.insert(id, NotAssigned::RootNotAView);
            }
        }
    }
    let roots: Vec<PhysicalASAPNodeId> = assigned
        .iter()
        .copied()
        .filter(|&id| !index.is_scan(id) && index.is_sub_dag_root(id, &assigned))
        .collect();
    // The sub-DAG: the assigned nodes other than `Scan`s, and the `Scan`s
    // that feed one.
    let on_source: BTreeSet<PhysicalASAPNodeId> = assigned
        .iter()
        .copied()
        .filter(|&id| {
            !index.is_scan(id)
                || index
                    .consumers(id)
                    .iter()
                    .any(|c| assigned.contains(c) && !index.is_scan(*c))
        })
        .collect();
    let sub_dag = PhysicalASAPDAG {
        nodes: dag
            .nodes
            .iter()
            .filter(|node| on_source.contains(&node.id))
            .cloned()
            .collect(),
        edges: dag
            .edges
            .iter()
            .filter(|edge| on_source.contains(&edge.producer) && on_source.contains(&edge.consumer))
            .cloned()
            .collect(),
        roots,
        scalar_roots: Vec::new(),
    };
    // A metric is still read raw when one of its `Scan`s feeds a node off
    // the source (or is a root), or runs at query time.
    let mut backend_reads_raw: BTreeMap<String, bool> = BTreeMap::new();
    for node in &dag.nodes {
        if let Operator::NonASAP(NonASAPOp::Scan {
            source: Source::TimeSeries { metric },
            ..
        }) = &node.payload
        {
            let read_here = node.output_state.timing != ExecutionTiming::IngestionTime
                || !assigned.contains(&node.id)
                || index.is_query_root(node.id)
                || index
                    .consumers(node.id)
                    .iter()
                    .any(|c| !on_source.contains(c));
            *backend_reads_raw.entry(metric.clone()).or_default() |= read_here;
        }
    }
    if !sub_dag.roots.is_empty() {
        // The source loads it into the planner's types: check that its
        // views derive.
        sub_dag
            .materialized_views()
            .map_err(InstallablePlanError::from)?;
    }
    Ok(SourceAssignment {
        dag: sub_dag,
        backend_reads_raw,
        not_assigned: reasons.into_iter().collect(),
    })
}

/// The DAG with its nodes by id and each node's inputs and consumers.
struct Index<'a> {
    dag: &'a PhysicalASAPDAG,
    nodes: HashMap<PhysicalASAPNodeId, &'a PhysicalASAPDAGNode>,
    inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
    consumers: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
    /// The query roots, operator and scalar: their outputs leave the DAG.
    roots: BTreeSet<PhysicalASAPNodeId>,
}

impl<'a> Index<'a> {
    fn new(dag: &'a PhysicalASAPDAG) -> Self {
        let mut inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
        let mut consumers: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
        for edge in &dag.edges {
            inputs.entry(edge.consumer).or_default().push(edge.producer);
            consumers
                .entry(edge.producer)
                .or_default()
                .push(edge.consumer);
        }
        let roots = dag
            .roots
            .iter()
            .copied()
            .chain(
                dag.scalar_roots
                    .iter()
                    .flat_map(|(_, expr)| expr.operator_refs())
                    .copied(),
            )
            .collect();
        Self {
            dag,
            nodes: dag.nodes.iter().map(|node| (node.id, node)).collect(),
            inputs,
            consumers,
            roots,
        }
    }

    /// The DAG's nodes, every input before its consumers: a depth-first
    /// postorder over the inputs (a valid DAG has no cycle).
    fn bottom_up(&self) -> Vec<PhysicalASAPNodeId> {
        fn visit(
            index: &Index,
            id: PhysicalASAPNodeId,
            placed: &mut BTreeSet<PhysicalASAPNodeId>,
            order: &mut Vec<PhysicalASAPNodeId>,
        ) {
            if !placed.insert(id) {
                return;
            }
            for &input in index.inputs(id) {
                visit(index, input, placed, order);
            }
            order.push(id);
        }
        let mut order = Vec::with_capacity(self.dag.nodes.len());
        let mut placed = BTreeSet::new();
        for node in &self.dag.nodes {
            visit(self, node.id, &mut placed, &mut order);
        }
        order
    }

    /// Node `id` of the DAG.
    fn node(&self, id: PhysicalASAPNodeId) -> &'a PhysicalASAPDAGNode {
        self.nodes[&id]
    }

    /// Whether `id`'s output is a query's result (an operator root or an
    /// operator a scalar root reads): it leaves the DAG.
    fn is_query_root(&self, id: PhysicalASAPNodeId) -> bool {
        self.roots.contains(&id)
    }

    fn inputs(&self, id: PhysicalASAPNodeId) -> &[PhysicalASAPNodeId] {
        self.inputs.get(&id).map_or(&[], Vec::as_slice)
    }

    fn consumers(&self, id: PhysicalASAPNodeId) -> &[PhysicalASAPNodeId] {
        self.consumers.get(&id).map_or(&[], Vec::as_slice)
    }

    fn is_scan(&self, id: PhysicalASAPNodeId) -> bool {
        matches!(
            self.nodes[&id].payload,
            Operator::NonASAP(NonASAPOp::Scan { .. })
        )
    }

    /// Whether assigned node `id`'s output leaves the source, so it is a
    /// root of the source's sub-DAG: a consumer is not assigned, or it is a
    /// query root.
    fn is_sub_dag_root(
        &self,
        id: PhysicalASAPNodeId,
        assigned: &BTreeSet<PhysicalASAPNodeId>,
    ) -> bool {
        self.roots.contains(&id) || self.consumers(id).iter().any(|c| !assigned.contains(c))
    }

    /// `id` and every node above it.
    fn above(&self, id: PhysicalASAPNodeId) -> BTreeSet<PhysicalASAPNodeId> {
        let mut seen = BTreeSet::new();
        let mut pending = vec![id];
        while let Some(id) = pending.pop() {
            if seen.insert(id) {
                pending.extend_from_slice(self.consumers(id));
            }
        }
        seen
    }

    /// The output column names of node `id`.
    fn column_names(&self, id: PhysicalASAPNodeId) -> Vec<&str> {
        self.nodes[&id]
            .output_schema
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect()
    }
}

/// Rule (a): `node`'s operator is listed, with its arguments within that
/// entry's limits and `predicate_ops`, any sketch it builds or reads
/// within `executor.supported_summaries`, and any exact accumulator it
/// builds in `exact_accumulators` ([`within_exact`]). `Err` names what is
/// not.
fn within_capabilities(
    node: &PhysicalASAPDAGNode,
    index: &Index,
    capabilities: &SourceCapabilities,
) -> Result<(), String> {
    let kind = OperatorKind::of(&node.payload);
    let operator = capabilities
        .operator(kind)
        .ok_or_else(|| format!("operator {kind:?}"))?;
    let predicate = |predicate: &ScalarExpr<PhysicalASAPNodeId>| {
        literal_comparisons_only(predicate, &capabilities.predicate_ops)
    };
    let reduction = |reduction: &Reduction| {
        let listed = ReductionKind::of(reduction);
        if operator.reductions.contains(&listed) {
            Ok(())
        } else {
            Err(format!("reduction {listed:?} of {kind:?}"))
        }
    };
    match &node.payload {
        Operator::NonASAP(NonASAPOp::Scan {
            source, predicates, ..
        }) => {
            let listed = SourceKind::of(source);
            if !operator.sources.contains(&listed) {
                return Err(format!("source {listed:?}"));
            }
            predicates.iter().try_for_each(|p| predicate(&p.0))
        }
        Operator::NonASAP(NonASAPOp::Filter { pred, .. }) => predicate(&pred.0),
        Operator::ASAP(
            ASAPOp::SummaryTumblingWindowChain {
                summary_type,
                input,
                reduction: r,
                filter,
                ..
            }
            | ASAPOp::SummaryAgg {
                summary_type,
                input,
                reduction: r,
                filter,
                ..
            },
        ) => {
            reduction(r)?;
            if let Some(filter) = filter {
                predicate(&filter.0)?;
            }
            within_summaries(summary_type, input, node, capabilities)
        }
        Operator::ASAP(ASAPOp::SummaryEstimate {
            summary_input,
            query,
        }) => {
            let algorithm = index
                .node(*summary_input)
                .output_schema
                .fields
                .iter()
                .find_map(|field| match field.dtype {
                    FieldDataType::Sketch(algorithm) => Some(algorithm),
                    _ => None,
                })
                .ok_or("an estimate of no sketch")?;
            let entry = summary_entry(algorithm, capabilities)?;
            if entry.summary.readouts.contains(&query.kind()) {
                Ok(())
            } else {
                Err(format!("readout {:?} of {algorithm:?}", query.kind()))
            }
        }
        _ => Ok(()),
    }
}

/// The capabilities' entry of sketch `algorithm`.
fn summary_entry(
    algorithm: SketchAlgorithm,
    capabilities: &SourceCapabilities,
) -> Result<&SourceSummary, String> {
    capabilities
        .executor
        .supported_summaries
        .iter()
        .find(|entry| entry.summary.summary_type == algorithm)
        .ok_or_else(|| format!("summary {algorithm:?}"))
}

/// A summary build's type, input and θ (`node.parameters`) within the
/// capabilities' summaries.
fn within_summaries(
    summary_type: &FieldDataType,
    input: &SummaryUpdate,
    node: &PhysicalASAPDAGNode,
    capabilities: &SourceCapabilities,
) -> Result<(), String> {
    let algorithm = match summary_type {
        FieldDataType::Sketch(algorithm) => algorithm,
        FieldDataType::ExactAggregate(..) => {
            return within_exact(summary_type, input, capabilities)
        }
        _ => return Err(format!("summary {summary_type:?}")),
    };
    let entry = summary_entry(*algorithm, capabilities)?;
    let input_kind = match (&input.item, &input.weight) {
        (None, SummaryInputExpr::Column(ColumnRef::SampleValue)) => Some(SummaryInputKind::Value),
        (Some(SummaryInputExpr::Column(ColumnRef::Named(_))), _) => Some(SummaryInputKind::Label),
        _ => None,
    };
    if input_kind != Some(entry.input) {
        return Err(format!("input {input:?} of {algorithm:?}"));
    }
    // θ by parameter name through its serde form, `{"<Algorithm>":
    // {"<parameter>": value, ..}}`: the planner's `SketchParams` has no
    // accessor by name.
    let theta = serde_json::to_value(&node.parameters).map_err(|e| e.to_string())?;
    let values = theta
        .as_object()
        .and_then(|by_algorithm| by_algorithm.values().next())
        .and_then(serde_json::Value::as_object);
    for (name, range) in &entry.parameters {
        let value = values
            .and_then(|values| values.get(name))
            .and_then(serde_json::Value::as_f64)
            .ok_or_else(|| format!("{algorithm:?} without parameter {name}"))?;
        if !range.contains(value) {
            return Err(format!("{algorithm:?} {name} = {value}"));
        }
    }
    Ok(())
}

/// An exact accumulator build within the capabilities: its kind is in
/// `exact_accumulators` (the one statement of which exact accumulators a
/// source builds, and the one check the source's loader makes too),
/// and it reads each sample's value (the one input the source folds
/// into an exact state).
fn within_exact(
    summary_type: &FieldDataType,
    input: &SummaryUpdate,
    capabilities: &SourceCapabilities,
) -> Result<(), String> {
    let declared = matches!(
        summary_type,
        FieldDataType::ExactAggregate(kind, _) if capabilities.exact_accumulators.contains(kind)
    );
    if !declared {
        return Err(format!(
            "summary {summary_type:?}, not in exact_accumulators"
        ));
    }
    let reads_sample_value = matches!(
        input,
        SummaryUpdate {
            item: None,
            weight: SummaryInputExpr::Column(ColumnRef::SampleValue),
        }
    );
    if !reads_sample_value {
        return Err(format!("input {input:?} of {summary_type:?}"));
    }
    Ok(())
}

/// A predicate the source evaluates: a conjunction of comparisons of a
/// column with a `Utf8` literal (a label matcher), each with an op of
/// `ops`.
fn literal_comparisons_only<C>(
    predicate: &ScalarExpr<C>,
    ops: &[CompareOpKind],
) -> Result<(), String> {
    match predicate {
        ScalarExpr::BoolAnd(all) => all
            .iter()
            .try_for_each(|part| literal_comparisons_only(part, ops)),
        ScalarExpr::Compare {
            left, op, right, ..
        } => match (&**left, &**right) {
            (ScalarExpr::Column(_), ScalarExpr::Literal(ScalarValue::Utf8(_)))
            | (ScalarExpr::Literal(ScalarValue::Utf8(_)), ScalarExpr::Column(_))
                if ops.contains(op) =>
            {
                Ok(())
            }
            _ => Err(format!("predicate op {op:?}")),
        },
        _ => Err("a predicate that is not a conjunction of label comparisons".into()),
    }
}

/// Rule (d): whether `node` is correct on one instance's series, as
/// `partitioned_by` places them. Operators that keep each series' rows to
/// that series are; one grouping series into groups `G` only when each
/// group is on one instance (`{"labels": L}` with `L ⊆ G`); any other
/// operator (joins, binary operators, sorting, limits, populations, ...)
/// is not.
fn local_to_partition(
    node: &PhysicalASAPDAGNode,
    index: &Index,
    partitioned_by: &PartitionedBy,
) -> bool {
    // The input grouped and the group keys' column indexes in it.
    let (child, keys, without): (PhysicalASAPNodeId, Vec<usize>, bool) = match &node.payload {
        Operator::NonASAP(
            NonASAPOp::Scan { .. }
            | NonASAPOp::Filter { .. }
            | NonASAPOp::Project { .. }
            | NonASAPOp::TimeRange { .. }
            | NonASAPOp::TimeShift { .. }
            | NonASAPOp::TimeRangeCover { .. },
        )
        | Operator::ASAP(
            ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. }
            | ASAPOp::SummaryMergeWindows { .. }
            | ASAPOp::SummaryMerge { group_by: None, .. },
        ) => return true,
        // A grouping still to be chosen (a free variable) may not be local.
        Operator::NonASAP(NonASAPOp::Aggregate {
            reduction, child, ..
        }) => match reduction.value() {
            None => return false,
            Some(Reduction::PerEntity) => return true,
            Some(Reduction::Reduce(keys)) => (*child, keys.keys().to_vec(), keys.is_without()),
        },
        Operator::ASAP(
            ASAPOp::SummaryTumblingWindowChain {
                reduction, child, ..
            }
            | ASAPOp::SummaryAgg {
                reduction, child, ..
            },
        ) => match reduction {
            Reduction::PerEntity => return true,
            Reduction::Reduce(keys) => (*child, keys.keys().to_vec(), keys.is_without()),
        },
        Operator::ASAP(ASAPOp::SummaryMerge {
            children,
            group_by: Some(keys),
        }) => match children.as_slice() {
            [child] => (*child, keys.clone(), false),
            _ => return false,
        },
        _ => return false,
    };
    let PartitionedBy::Labels(labels) = partitioned_by else {
        return false;
    };
    let columns = index.column_names(child);
    let named: BTreeSet<&str> = keys
        .iter()
        .filter_map(|&column| columns.get(column).copied())
        .collect();
    labels.iter().all(|label| {
        let in_keys = named.contains(label.as_str());
        if without {
            columns.contains(&label.as_str()) && !in_keys
        } else {
            in_keys
        }
    })
}
