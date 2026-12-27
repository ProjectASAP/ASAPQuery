//! Reader-independent physical computation and checked deployment instantiation.
use super::*;
use crate::sources::{DataStore, Scan};
use planner_types::plan::materialized_view::MaterializedView;
use planner_types::stages::Lifetime;

#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(serde::Serialize))]
enum Node {
    /// A materialized view slot: the view's stored states, read by its
    /// `MaterializedView`.
    MaterializedView(MaterializedViewSlot),
    /// A raw data slot: a `Scan` leaf, read by its `Source`.
    RawData(RawDataSlot),
    /// A free variable relation slot: a `FreeVariableRelation` leaf, read by its free variable from
    /// the rows the run binds to it.
    FreeVariableRelation(FreeVariableRelationSlot),
    Operator {
        inputs: Vec<NodeId>,
        operator: Operator,
    },
}

/// A materialized view the compiled DAG reads, computed once at compile time.
#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(serde::Serialize))]
pub(super) struct MaterializedViewSlot {
    pub(super) view: MaterializedView,
    /// The view node's schema.
    pub(super) schema: SchemaRef,
    /// The rows a read selects, back from the evaluation time: for a
    /// chain, the windows the `TimeRange`s above it select; for any other
    /// view, the data its state summarizes.
    pub(super) read_window: TimeWindow,
    /// For a view refreshed once over an absolute window, its end:
    /// `read_window` is back from it in every run.
    pub(super) read_at_ms: Option<i64>,
    /// A chain read only as a level of `TimeRangeCover`s, each read: a query
    /// run reads only the union of the windows they take from it.
    pub(super) cover_reads:
        Option<Vec<planner_types::ir::operator::tumbling_window_chain::CoverLevel>>,
}

/// A `Scan` leaf, computed once at compile time: what [`CompiledPhysicalDAG::instantiate`]
/// turns into a `Scan` reading `source` from the run's [`DataStore`].
#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(serde::Serialize))]
pub(super) struct RawDataSlot {
    pub(super) source: planner_types::ir::operator::Source,
    pub(super) schema: SchemaRef,
    /// The `Scan`'s predicates, compiled over `schema`.
    pub(super) predicates: Vec<crate::expressions::CompiledExpression>,
    /// The rows its consumers read, back from the evaluation time; `None`
    /// when one reads every row.
    pub(super) read_window: Option<TimeWindow>,
}

/// A `FreeVariableRelation` leaf: what [`CompiledPhysicalDAG::instantiate`] turns
/// into a `Scan` reading the rows the run's [`DataStore`] binds to `free_variable`.
#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(serde::Serialize))]
pub(super) struct FreeVariableRelationSlot {
    pub(super) free_variable: planner_types::ir::FreeVariableId,
    pub(super) schema: SchemaRef,
}

/// Selected native operators and input slots. Rebinding never repeats lowering.
/// Derived inside the executor and never persisted; tests serialize it only
/// to inspect the selected operators.
#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(serde::Serialize))]
pub struct CompiledPhysicalDAG {
    nodes: BTreeMap<NodeId, Node>,
    roots: Vec<NodeId>,
    /// The plan lifetime of each compiled Planner node, which the runtime
    /// runs it by (see `NodeRun` in the runtime). A helper node the lowering
    /// adds is not in it and has `Lifetime::None`. Example: node 1, a stored view,
    /// maps to `AcrossEvaluations(Memory)`, and node 3, a query-time output
    /// two queries read, to `OneEvaluation(Memory)`.
    lifetimes: BTreeMap<NodeId, Lifetime>,
}

impl CompiledPhysicalDAG {
    /// Assemble already-lowered operators; leaves read no data store (for
    /// example [`Operator::source`] holds its rows). Every node runs as
    /// `Lifetime::None`, so at query time a computed node may have at most
    /// one consumer; for a shared one, build a [`PhysicalDAG`] with
    /// `add(…, lifetime)`.
    pub fn from_operators(
        operators: BTreeMap<NodeId, (Vec<NodeId>, Operator)>,
        roots: Vec<NodeId>,
    ) -> Result<Self, Error> {
        let mut result = Self::new(roots, BTreeMap::new());
        for (id, (inputs, operator)) in operators {
            result.add(id, inputs, operator)?;
        }
        result.validate()?;
        Ok(result)
    }
    pub(super) fn new(roots: Vec<NodeId>, lifetimes: BTreeMap<NodeId, Lifetime>) -> Self {
        Self {
            nodes: BTreeMap::new(),
            roots,
            lifetimes,
        }
    }
    pub(super) fn add_materialized_view(
        &mut self,
        id: NodeId,
        slot: MaterializedViewSlot,
    ) -> Result<(), Error> {
        self.insert(id, Node::MaterializedView(slot))
    }
    pub(super) fn add_raw_data(&mut self, id: NodeId, slot: RawDataSlot) -> Result<(), Error> {
        self.insert(id, Node::RawData(slot))
    }
    pub(super) fn add_free_variable_relation(
        &mut self,
        id: NodeId,
        slot: FreeVariableRelationSlot,
    ) -> Result<(), Error> {
        self.insert(id, Node::FreeVariableRelation(slot))
    }
    pub(super) fn add(
        &mut self,
        id: NodeId,
        inputs: Vec<NodeId>,
        operator: Operator,
    ) -> Result<(), Error> {
        self.insert(id, Node::Operator { inputs, operator })
    }
    fn insert(&mut self, id: NodeId, node: Node) -> Result<(), Error> {
        if self.nodes.insert(id, node).is_some() {
            return Err(invalid(format!("duplicate physical node {id}")));
        }
        Ok(())
    }
    /// Identify the external input whose rows survive unchanged at this output.
    /// Protocol adapters can retain labels that are outside a closed physical schema.
    pub fn row_source(&self, id: NodeId) -> Option<NodeId> {
        match self.nodes.get(&id)? {
            Node::MaterializedView(_) | Node::RawData(_) | Node::FreeVariableRelation(_) => {
                Some(id)
            }
            Node::Operator { inputs, operator } => {
                let index = operator.row_preserving_input()?;
                self.row_source(*inputs.get(index)?)
            }
        }
    }

    /// Selected operator name, for plan inspection without decoding its wire format.
    /// Certified candidate pruning checks authoritative-key coverage inside this operator.
    pub fn certified_pruning_keys(&self, id: NodeId) -> Option<&[(usize, usize)]> {
        match self.nodes.get(&id)? {
            Node::Operator { operator, .. } => operator.certified_pruning_keys(),
            Node::MaterializedView(_) | Node::RawData(_) | Node::FreeVariableRelation(_) => None,
        }
    }
    /// The operator node `id` runs, by name: the Planner's own tests check
    /// which operator lowering chose (`test-support`).
    #[cfg(any(test, feature = "test-support"))]
    pub fn operator_name(&self, id: NodeId) -> Option<&str> {
        match self.nodes.get(&id)? {
            Node::MaterializedView(_) => Some("MaterializedView"),
            Node::RawData(_) => Some("Scan"),
            Node::FreeVariableRelation(_) => Some("FreeVariableRelation"),
            Node::Operator { operator, .. } => Some(operator.name()),
        }
    }

    pub fn roots(&self) -> &[NodeId] {
        &self.roots
    }
    /// The schema of a node's output, without opening deployment readers.
    pub fn output_schema(&self, id: NodeId) -> Result<SchemaRef, Error> {
        match self
            .nodes
            .get(&id)
            .ok_or_else(|| invalid("missing output"))?
        {
            Node::MaterializedView(MaterializedViewSlot { schema, .. })
            | Node::RawData(RawDataSlot { schema, .. })
            | Node::FreeVariableRelation(FreeVariableRelationSlot { schema, .. }) => {
                Ok(schema.clone())
            }
            Node::Operator { operator, .. } => Ok(operator.output_schema()),
        }
    }
    /// Validate using schema-only sources. No deployment reader is available.
    pub fn validate(&self) -> Result<(), Error> {
        self.unbound().map(|_| ())
    }
    /// The DAG with a reader-free bounded stand-in for every input slot.
    fn unbound(&self) -> Result<PhysicalDAG<'_, Batch, SchemaRef>, Error> {
        let mut dag = PhysicalDAG::default();
        for (&id, node) in &self.nodes {
            let lifetime = self.lifetime(id);
            match node {
                Node::MaterializedView(MaterializedViewSlot { schema, .. })
                | Node::RawData(RawDataSlot { schema, .. })
                | Node::FreeVariableRelation(FreeVariableRelationSlot { schema, .. }) => {
                    dag.add(id, vec![], UnboundInput(schema.clone()), lifetime)?
                }
                Node::Operator { inputs, operator } => {
                    dag.add(id, inputs.clone(), operator.clone(), lifetime)?
                }
            }
        }
        dag.validate(&self.roots)?;
        Ok(dag)
    }
    /// Bind every input slot to `store` and validate. Opens no reader:
    /// each slot becomes a `Scan` that reads `store` when the run starts, a
    /// raw data slot by its `Source`, a materialized view slot by its
    /// `MaterializedView` and a free variable relation slot by its free variable.
    pub fn instantiate(
        &self,
        store: Arc<dyn DataStore>,
    ) -> Result<PhysicalDAG<'static, Batch, SchemaRef>, Error> {
        let mut dag = PhysicalDAG::default();
        for (&id, node) in &self.nodes {
            let lifetime = self.lifetime(id);
            match node {
                Node::MaterializedView(slot) => {
                    let scan = Scan::materialized_view(
                        store.clone(),
                        slot.view.clone(),
                        slot.schema.clone(),
                        slot.read_window,
                        slot.read_at_ms,
                        slot.cover_reads.clone(),
                    );
                    dag.add(id, vec![], scan, lifetime)?;
                }
                Node::FreeVariableRelation(slot) => {
                    let scan = Scan::free_variable_relation(
                        store.clone(),
                        slot.free_variable.clone(),
                        slot.schema.clone(),
                    );
                    dag.add(id, vec![], scan, lifetime)?;
                }
                Node::RawData(slot) => {
                    let scan = Scan::raw_data(
                        store.clone(),
                        slot.source.clone(),
                        slot.schema.clone(),
                        slot.predicates.clone(),
                        slot.read_window,
                    );
                    dag.add(id, vec![], scan, lifetime)?;
                }
                Node::Operator { inputs, operator } => {
                    dag.add(id, inputs.clone(), operator.clone(), lifetime)?
                }
            }
        }
        dag.validate(&self.roots)?;
        Ok(dag)
    }
    fn lifetime(&self, id: NodeId) -> Lifetime {
        self.lifetimes.get(&id).copied().unwrap_or_default()
    }
}
/// Stands in for an input slot when validating or deriving properties.
struct UnboundInput(SchemaRef);
impl PhysicalOperator<Batch, SchemaRef> for UnboundInput {
    fn name(&self) -> &str {
        "UnresolvedInput"
    }
    fn input_schemas(&self) -> Vec<SchemaRef> {
        vec![]
    }
    fn output_schema(&self) -> SchemaRef {
        self.0.clone()
    }
    fn properties(&self, _: &[PlanProperties]) -> PlanProperties {
        PlanProperties {
            boundedness: Boundedness::Bounded,
            emission: Emission::Unknown,
        }
    }
    fn output_bytes(&self, batch: &Batch) -> usize {
        batch.memory_bytes()
    }
    fn start<'a>(
        &'a self,
        _: Vec<crate::runtime::Input<'a, Batch>>,
        _: crate::runtime::RunContext,
    ) -> Result<crate::runtime::OutputStream<'a, Batch>, Error> {
        Err(invalid("physical input must be resolved before execution"))
    }
}
