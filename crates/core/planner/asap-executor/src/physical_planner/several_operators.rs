//! Planner nodes that lower to several native operators: helper operators
//! under helper ids ([`helper_id`]), then the node's own operator under the
//! node's id. A node one operator implements lowers in `bind_operation`
//! instead, so [`compile_node`] compiles it too.
//!
//! `SELECT x FROM t UNION ALL SELECT x FROM u` over branches whose columns
//! differ in nullability lowers to one projection per differing branch
//! (helpers 0, 1) and the union (the node's own operator).
use super::lowering::Lowering;
use super::scalar_refs::ReadInputs;
use super::*;
use super::{promql_series, relational, scalar_refs};

/// Compile `node` when it lowers to several operators, adding them to
/// `dag`: `Ok(false)` for any other node. `inputs` are the node's
/// producers (`schemas` their outputs), the ones its scalar expressions
/// read last; `scalar_ref_input_count` counts those.
pub(super) fn lower_to_several_operators(
    id: NodeId,
    node: &PhysicalASAPDAGNode,
    inputs: &[NodeId],
    schemas: &[SchemaRef],
    scalar_ref_input_count: usize,
    output: &SchemaRef,
    dag: &mut CompiledPhysicalDAG,
) -> Result<bool, Error> {
    let Payload::NonASAP(operator) = &node.payload else {
        return Ok(false);
    };
    let lowering = Lowering::new(id, dag);
    let reads = ReadInputs {
        inputs,
        schemas,
        scalar_ref_input_count,
    };
    match operator {
        NonASAPOp::Filter { .. } | NonASAPOp::Project { .. } if scalar_ref_input_count > 0 => {
            scalar_refs::bind_scalar_refs(lowering, operator, reads, output)?
        }
        NonASAPOp::PromqlVectorFromScalar(expr) => {
            promql_series::vector_from_scalar(lowering, expr, &reads, output)?
        }
        _ if scalar_ref_input_count > 0 => {
            return Err(invalid(
                "only a Filter, a Project or vector(s) binds a scalar read of another operator",
            ))
        }
        NonASAPOp::SetOp {
            kind: planner_types::ir::operator::RelationalSetOpKind::Union,
            all,
            ..
        } => relational::union(lowering, inputs, schemas, *all, output)?,
        NonASAPOp::Concat { .. } => relational::union(lowering, inputs, schemas, true, output)?,
        NonASAPOp::SQLWindowFunc { .. } => {
            relational::sql_window(lowering, operator, inputs, schemas, output)?
        }
        NonASAPOp::Sort { keys, .. }
            if keys
                .iter()
                .any(|key| !matches!(key.expr, ScalarExpr::Column(_))) =>
        {
            relational::sort_by_expressions(lowering, operator, inputs, schemas, output)?
        }
        _ => return Ok(false),
    }
    Ok(true)
}
