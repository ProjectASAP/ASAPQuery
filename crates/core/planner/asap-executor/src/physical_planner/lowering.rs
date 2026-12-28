//! What compiling one Planner node adds to the DAG when it lowers to
//! several native operators ([`super::several_operators`]): helper
//! operators under helper ids ([`helper_id`]), then the node's own
//! operator, and the projections that widen and narrow rows around them.
use super::*;

/// What compiling one Planner node adds to the DAG: helper operators, then
/// the node's own.
pub(super) struct Lowering<'a> {
    pub(super) id: NodeId,
    pub(super) dag: &'a mut CompiledPhysicalDAG,
    /// The index ([`helper_id`]) the next helper takes.
    next_helper_index: u64,
}

impl<'a> Lowering<'a> {
    /// The lowering of node `id` into `dag`, before any helper is added.
    pub(super) fn new(id: NodeId, dag: &'a mut CompiledPhysicalDAG) -> Self {
        Self {
            id,
            dag,
            next_helper_index: 0,
        }
    }

    /// Add `operator` over `inputs` as the next helper: its id and schema.
    pub(super) fn helper(
        &mut self,
        inputs: Vec<NodeId>,
        operator: Operator,
    ) -> Result<(NodeId, SchemaRef), Error> {
        let id = helper_id(self.id, self.next_helper_index)?;
        self.next_helper_index += 1;
        let schema = operator.schema();
        self.dag.add(id, inputs, operator)?;
        Ok((id, schema))
    }

    /// Add the node's own `operator` over `inputs`, typed as `output`.
    pub(super) fn finish(
        self,
        inputs: Vec<NodeId>,
        operator: Operator,
        output: &SchemaRef,
    ) -> Result<(), Error> {
        self.dag.add(
            self.id,
            inputs,
            operator.with_output_schema(output.clone())?,
        )
    }
}

/// A projection of `input`'s columns, then `appended`: `count_values`'
/// value text, a sort key's value, a window function's argument.
pub(super) fn widening_projection(
    input: &SchemaRef,
    appended: impl IntoIterator<Item = (String, Expression)>,
) -> Result<Operator, Error> {
    let columns = input
        .fields
        .iter()
        .enumerate()
        .map(|(i, field)| (field.name.clone(), Expression::Column(i)))
        .chain(appended)
        .collect();
    Operator::project(input.clone(), columns)
}

/// `input` (node `input_id`) with `exprs`' values projected after its
/// columns, as the next helper: its id and schema.
pub(super) fn widen<'e>(
    lowering: &mut Lowering<'_>,
    input_id: NodeId,
    input: &SchemaRef,
    exprs: impl Iterator<Item = &'e ScalarExpr<PhysicalASAPNodeId>>,
) -> Result<(NodeId, SchemaRef), Error> {
    let appended = exprs
        .enumerate()
        .map(|(index, expr)| Ok((format!("$computed_{index}"), expression(expr, input)?)))
        .collect::<Result<Vec<_>, Error>>()?;
    lowering.helper(vec![input_id], widening_projection(input, appended)?)
}

/// A projection of `input`'s first `width` columns (then column `extra`, if
/// any) as `output`.
pub(super) fn narrow(
    input: &SchemaRef,
    width: usize,
    extra: Option<usize>,
    output: &SchemaRef,
) -> Result<Operator, Error> {
    let columns = (0..width)
        .chain(extra)
        .zip(&output.fields)
        .map(|(column, field)| (field.name.clone(), Expression::Column(column)))
        .collect();
    Operator::project(input.clone(), columns)?.with_output_schema(output.clone())
}

/// The native sort keys of the Planner's `keys`, each key's column given
/// by `column_of` (an error for a key it cannot place).
pub(super) fn sort_keys(
    keys: &[planner_types::ir::scalar::SortKey<PhysicalASAPNodeId>],
    mut column_of: impl FnMut(&ScalarExpr<PhysicalASAPNodeId>) -> Result<usize, Error>,
) -> Result<Vec<SortKey>, Error> {
    keys.iter()
        .map(|key| {
            Ok(SortKey {
                column: column_of(&key.expr)?,
                descending: !key.ascending,
                nulls_first: key.nulls_first,
            })
        })
        .collect()
}
