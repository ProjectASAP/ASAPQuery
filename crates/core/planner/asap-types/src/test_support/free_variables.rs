//! Building and reading IR with free variables in tests. A slot is replaced by a
//! free variable through the serialized form (`Slot::FreeVariable` as `{"free_variable": "<id>"}`),
//! which reaches any slot of any node by a JSON pointer.

use std::rc::Rc;

use serde_json::Value;

use crate::ir::schema::Schema;
use crate::ir::{FreeVariableId, NonASAPOp, Operator, OperatorNode};

/// The serialized form of `Slot::FreeVariable(id)`.
fn free_variable_json(id: &str) -> Value {
    serde_json::json!({ "free_variable": id })
}

/// The leaf `FreeVariableRelation { id, schema }`: a relation of `schema`
/// whose rows arrive at binding time.
pub fn free_variable_relation(id: &str, schema: &Schema) -> Rc<OperatorNode> {
    Rc::new(OperatorNode::with_schema(
        Operator::NonASAP(NonASAPOp::FreeVariableRelation {
            id: FreeVariableId::new(id),
            schema: schema.clone(),
        }),
        schema.clone(),
    ))
}

/// `node` with the slot at JSON `pointer` (relative to the node, e.g.
/// `/operator/NonASAP/TimeRange/range` or
/// `/operator/NonASAP/Aggregate/measures/0/q`) replaced by
/// `Slot::FreeVariable(id)`. Its schema is kept.
pub fn with_free_variable(node: &OperatorNode, pointer: &str, id: &str) -> Rc<OperatorNode> {
    let mut json = serde_json::to_value(node).expect("an IR node serializes");
    *json
        .pointer_mut(pointer)
        .unwrap_or_else(|| panic!("no field at {pointer}")) = free_variable_json(id);
    Rc::new(
        serde_json::from_value(json)
            .unwrap_or_else(|error| panic!("the field at {pointer} is not a Slot: {error}")),
    )
}

/// Every `Slot::FreeVariable` in `node`'s tree, with the JSON pointer of the slot
/// (e.g. `/operator/NonASAP/TimeRange/range`), in document order.
pub fn free_variables_in(node: &OperatorNode) -> Vec<(String, FreeVariableId)> {
    let json = serde_json::to_value(node).expect("an IR node serializes");
    let mut out = Vec::new();
    walk(&json, String::new(), &mut |pointer, value| {
        if let Some(id) = value
            .as_object()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.get("free_variable"))
            .and_then(Value::as_str)
        {
            out.push((pointer.to_string(), FreeVariableId::new(id)));
        }
    });
    out
}

/// Every `FreeVariableRelation` leaf in `node`'s tree: its id and schema, with
/// the JSON pointer of the node holding it, in document order.
pub fn free_variable_relations_in(node: &OperatorNode) -> Vec<(String, FreeVariableId, Schema)> {
    let json = serde_json::to_value(node).expect("an IR node serializes");
    let mut out = Vec::new();
    walk(&json, String::new(), &mut |pointer, value| {
        if let Some(relation) = value.get("FreeVariableRelation") {
            let id = relation["id"].as_str().expect("an id string");
            let schema = serde_json::from_value(relation["schema"].clone()).expect("a schema");
            out.push((pointer.to_string(), FreeVariableId::new(id), schema));
        }
    });
    out
}

/// Whether `node` is a `FreeVariableRelation` leaf, and its id.
pub fn free_variable_relation_id(node: &OperatorNode) -> Option<FreeVariableId> {
    match &node.operator {
        Operator::NonASAP(NonASAPOp::FreeVariableRelation { id, .. }) => Some(id.clone()),
        _ => None,
    }
}

/// Calls `visit` with every JSON value under `value` and its pointer.
pub fn walk(value: &Value, pointer: String, visit: &mut impl FnMut(&str, &Value)) {
    visit(&pointer, value);
    match value {
        Value::Object(object) => {
            for (key, child) in object {
                walk(child, format!("{pointer}/{key}"), visit);
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                walk(child, format!("{pointer}/{index}"), visit);
            }
        }
        _ => {}
    }
}

/// The JSON pointer of the shallowest object key `key` in `node`'s tree
/// (e.g. `"TimeRange"` gives `/operator/NonASAP/TimeRange` for a
/// `TimeRange` node, before any of its children's); `None` when absent.
pub fn pointer_to(node: &OperatorNode, key: &str) -> Option<String> {
    let json = serde_json::to_value(node).expect("an IR node serializes");
    let mut found: Option<String> = None;
    walk(&json, String::new(), &mut |pointer, value| {
        if value.get(key).is_some() && value.is_object() {
            let candidate = format!("{pointer}/{key}");
            let depth = |p: &str| p.matches('/').count();
            if found
                .as_deref()
                .is_none_or(|f| depth(&candidate) < depth(f))
            {
                found = Some(candidate);
            }
        }
    });
    found
}
