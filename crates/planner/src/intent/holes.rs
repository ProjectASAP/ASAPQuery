//! Lowering an intent with its holes in the IR ([`lower_intents_with_holes`]):
//! each row hole becomes a semi- or anti-join with a `HoleRelation` leaf,
//! and a weighted choice becomes one query whose differing operator field
//! is a `Slot::Hole`. No placeholder is left in the result.
//!
//! The lowering starts from `lower_intents`' workload: each query's text
//! with placeholders, lowered to IR, then rewritten. A placeholder
//! conjunct becomes a join where the conjunct stood: above a `Scan` whose
//! predicates held it, in place of a `Filter` conjunct, or above an
//! `Aggregate` whose `HAVING` held it. The alternatives of a choice are
//! anti-unified: they must be equal everywhere but at slot positions
//! (`TimeRange.range`, `Limit.n`, `Quantile.q`, `TopK.k`), and each
//! position that differs becomes the choice's hole.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use asap_frontend_sil::{Intent, IntentQuery};
use asap_frontend_sql::lower_sql;
use asap_types::ir::operator::arguments::JoinKind;
use asap_types::ir::scalar::expr_ir::{CompareOpKind, ScalarValue};
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{
    ExprSemantics, HoleId, NonASAPOp, Operator, OperatorNode, Predicate, ScalarExpr,
};
use asap_types::workload::{Hole, HoleDomain, HoleSource, HoleValue, WeightedValue};
use serde_json::Value;

use super::{BindSlot, IntentError, IntentRoundQuery, LoweredIntents};
use crate::SqlCatalog;

/// The intents' queries lowered with their holes in the IR (the lowering
/// with holes): row holes as semi- or anti-joins with a `HoleRelation`
/// leaf, operator holes as `Slot::Hole`, and no placeholder anywhere.
/// `plan_intents` plans [`lower_intents`](super::lower_intents)'s workload,
/// not this one.
#[derive(Debug, Clone)]
pub struct IntentsWithHoles {
    /// One per written query that lowers, in round order: a query with a
    /// weighted choice is one query (`q5`), not one per alternative. The
    /// workload these queries form has its entries in this order, which an
    /// upstream hole's `query_index` refers to.
    pub queries: Vec<QueryWithHoles>,
    /// The holes the queries read, each declared once: the workload's hole
    /// table.
    pub holes: Vec<Hole>,
    /// The written queries the lowering with holes does not support, with
    /// the reason: `(query_id, reason)`. Example: a hole under `OR`, or a
    /// choice whose alternatives differ outside a slot position.
    pub unsupported: Vec<(String, String)>,
}

/// One written query lowered with its holes in the IR.
#[derive(Debug, Clone)]
pub struct QueryWithHoles {
    pub query_id: String,
    pub root: Rc<OperatorNode>,
}

/// Lower `intents` with their holes in the IR, reading each query's text
/// with placeholders, its bind slots and its binder's result column from
/// `lowered` ([`lower_intents`](super::lower_intents)' output). Hole ids
/// are `{intent}.{variable}` for a row hole and `{query}.c0` for a
/// query's choice (one choice per query). A query `lower_sql` fails to
/// lower is an error; a shape the lowering with holes does not support is
/// listed in `unsupported` with its reason.
pub async fn lower_intents_with_holes(
    intents: &[Intent],
    lowered: &LoweredIntents,
    catalog: &SqlCatalog,
) -> Result<IntentsWithHoles, IntentError> {
    let texts: Vec<String> = lowered
        .workload
        .query_workload
        .entries()
        .map(|entry| entry.query.0)
        .collect();
    let round_queries: BTreeMap<&str, &IntentRoundQuery> = lowered
        .intent_rounds
        .iter()
        .flat_map(|round| &round.queries)
        .map(|query| (query.query_id.as_str(), query))
        .collect();
    let mut lowering = Lowering {
        result: IntentsWithHoles {
            queries: Vec::new(),
            holes: Vec::new(),
            unsupported: Vec::new(),
        },
        roots: BTreeMap::new(),
        written_ids: BTreeMap::new(),
    };
    for intent in intents {
        // The written queries, in round order, each with its alternatives.
        let mut written: Vec<(String, Vec<&IntentQuery>)> = Vec::new();
        for query in &intent.queries {
            let written_id = query
                .exclusive_choice
                .as_ref()
                .map_or(&query.query_id, |choice| &choice.choice_query_id);
            match written.iter_mut().find(|(id, _)| id == written_id) {
                Some((_, alternatives)) => alternatives.push(query),
                None => written.push((written_id.clone(), vec![query])),
            }
        }
        for (written_id, alternatives) in written {
            let mut roots = Vec::new();
            for query in &alternatives {
                let round_query = round_queries[query.query_id.as_str()];
                let root = lower_sql(&texts[round_query.query_index], catalog)
                    .await
                    .map_err(|source| IntentError::Lowering {
                        query_id: query.query_id.clone(),
                        source,
                    })?;
                lowering
                    .written_ids
                    .insert(query.query_id.clone(), written_id.clone());
                lowering.roots.insert(query.query_id.clone(), root.clone());
                roots.push((root, round_query));
            }
            match lowering.query_with_holes(&intent.name, &written_id, &alternatives, &roots) {
                Ok((query, holes)) => {
                    let table = &mut lowering.result.holes;
                    if let Some(hole) = holes
                        .iter()
                        .find(|hole| table.iter().any(|t| t.id == hole.id && t != *hole))
                    {
                        let reason =
                            format!("hole {} is declared differently by two queries", hole.id.0);
                        lowering.result.unsupported.push((written_id, reason));
                        continue;
                    }
                    for hole in holes {
                        if !table.iter().any(|t| t.id == hole.id) {
                            table.push(hole);
                        }
                    }
                    lowering.result.queries.push(query);
                }
                Err(reason) => lowering.result.unsupported.push((written_id, reason)),
            }
        }
    }
    Ok(lowering.result)
}

/// The state of one [`lower_intents_with_holes`] call.
struct Lowering {
    result: IntentsWithHoles,
    /// Each lowered query's root with placeholders, by its id in
    /// `lower_intents` (`q1`, `q3#0`): a binder's result column names a
    /// hole relation's column.
    roots: BTreeMap<String, Rc<OperatorNode>>,
    /// Each lowered query's written query id (`q3` for `q3#0`).
    written_ids: BTreeMap<String, String>,
}

impl Lowering {
    /// The written query `written_id` of intent `intent` from its
    /// alternatives' roots with placeholders, and the holes it reads, or why
    /// it is not supported.
    fn query_with_holes(
        &self,
        intent: &str,
        written_id: &str,
        alternatives: &[&IntentQuery],
        roots: &[(Rc<OperatorNode>, &IntentRoundQuery)],
    ) -> Result<(QueryWithHoles, Vec<Hole>), String> {
        let mut holes = Vec::new();
        let mut rewritten = Vec::new();
        for (root, round_query) in roots {
            let mut row_holes = round_query
                .bind_slots
                .iter()
                .map(|slot| self.row_hole(intent, slot, round_query))
                .collect::<Result<Vec<_>, _>>()?;
            let root = rewrite(root, &mut row_holes, &mut HashMap::new())?;
            if holds_a_placeholder(&root, &row_holes) {
                return Err("a hole stands where no semi-join can replace it: \
                            under OR or NOT, or outside a WHERE or HAVING conjunct"
                    .to_string());
            }
            for row_hole in row_holes {
                let hole = row_hole.declaration();
                if !holes.contains(&hole) {
                    holes.push(hole);
                }
            }
            rewritten.push(root);
        }
        let root = match rewritten.as_slice() {
            [root] => root.clone(),
            _ => {
                let choice = HoleId::new(format!("{written_id}.c0"));
                let (root, values) = anti_unify(&rewritten, &choice)?;
                holes.push(Hole {
                    id: choice,
                    domain: HoleDomain::Choice {
                        alternatives: values
                            .into_iter()
                            .zip(alternatives)
                            .map(|(value, query)| WeightedValue {
                                value,
                                probability: query
                                    .exclusive_choice
                                    .as_ref()
                                    .map_or(1.0, |choice| choice.probability),
                            })
                            .collect(),
                    },
                    bound_by: HoleSource::Asker,
                });
                root
            }
        };
        let query = QueryWithHoles {
            query_id: written_id.to_string(),
            root,
        };
        Ok((query, holes))
    }

    /// The row hole of `slot` in `round_query`: bound by the binder its
    /// dependency names, else by the asker.
    fn row_hole(
        &self,
        intent: &str,
        slot: &BindSlot,
        round_query: &IntentRoundQuery,
    ) -> Result<RowHole, String> {
        let data_type = match &slot.placeholder_values[0] {
            ScalarValue::Utf8(_) => DataType::Utf8,
            ScalarValue::Int64(_) => DataType::Int64,
            ScalarValue::Float64(_) => DataType::Float64,
            other => return Err(format!("a placeholder of type {other:?}")),
        };
        let binder = match round_query
            .depends_on
            .iter()
            .find(|dependency| dependency.variable == slot.variable)
        {
            Some(dependency) => {
                let written = &self.written_ids[&dependency.upstream_query_id];
                let query_index = self
                    .result
                    .queries
                    .iter()
                    .position(|query| &query.query_id == written)
                    .ok_or_else(|| format!("its binder {written} is not supported"))?;
                let column = self.roots[&dependency.upstream_query_id].schema.fields
                    [dependency.output_position]
                    .name
                    .clone();
                Some((
                    column,
                    HoleSource::Upstream {
                        query_index,
                        output_positions: vec![dependency.output_position],
                    },
                ))
            }
            None => None,
        };
        let (column, bound_by) = match binder {
            Some((column, source)) => (Some(column), source),
            None => (None, HoleSource::Asker),
        };
        Ok(RowHole {
            id: HoleId::new(format!("{intent}.{}", slot.variable)),
            placeholders: slot.placeholder_values.clone(),
            data_type,
            column,
            bound_by,
            max_rows: slot.planned_value_count,
        })
    }
}

/// A row hole of one query: the placeholders `lower_intents` put for it,
/// and what declares it. `column` is the binder's result column name; for
/// a hole the asker binds, the name of the column it is first compared
/// with.
struct RowHole {
    id: HoleId,
    placeholders: Vec<ScalarValue>,
    data_type: DataType,
    column: Option<String>,
    bound_by: HoleSource,
    max_rows: u64,
}

impl RowHole {
    fn schema(&self) -> Schema {
        let name = self.column.clone().unwrap_or_else(|| self.id.0.clone());
        Schema::new(vec![Field::plain(name, self.data_type.clone(), false)])
    }

    /// The hole relation leaf.
    fn relation(&self) -> Rc<OperatorNode> {
        let schema = self.schema();
        Rc::new(OperatorNode::with_schema(
            Operator::NonASAP(NonASAPOp::HoleRelation {
                id: self.id.clone(),
                schema: schema.clone(),
            }),
            schema,
        ))
    }

    /// The hole's declaration: a relation of the binder's column, at most
    /// the bind slot's size; one row for a hole the asker binds.
    fn declaration(&self) -> Hole {
        let expected_rows = match self.bound_by {
            HoleSource::Asker => Some(1),
            HoleSource::Upstream { .. } => None,
        };
        Hole {
            id: self.id.clone(),
            domain: HoleDomain::Relation {
                schema: self.schema(),
                max_rows: self.max_rows,
                expected_rows,
            },
            bound_by: self.bound_by.clone(),
        }
    }

    /// Whether `expr`, cast or not, is one of the hole's placeholders.
    fn is_placeholder(&self, expr: &ScalarExpr) -> bool {
        let mut expr = expr;
        while let ScalarExpr::Cast { expr: inner, .. } = expr {
            expr = inner;
        }
        let ScalarExpr::Literal(literal) = expr else {
            return false;
        };
        self.placeholders
            .iter()
            .any(|placeholder| match (placeholder, literal) {
                (ScalarValue::Int64(a), ScalarValue::Float64(b)) => *a as f64 == *b,
                (a, b) => a == b,
            })
    }
}

/// `node` with every placeholder conjunct of `holes` replaced by a semi- or
/// anti-join with the hole's relation, each shared node rewritten once.
fn rewrite(
    node: &Rc<OperatorNode>,
    holes: &mut [RowHole],
    rewritten: &mut HashMap<*const OperatorNode, Rc<OperatorNode>>,
) -> Result<Rc<OperatorNode>, String> {
    if let Some(done) = rewritten.get(&Rc::as_ptr(node)) {
        return Ok(done.clone());
    }
    let mut failure = None;
    let operator = node.operator.map_children(|child| {
        rewrite(child, holes, rewritten).unwrap_or_else(|reason| {
            failure.get_or_insert(reason);
            child.clone()
        })
    });
    if let Some(reason) = failure {
        return Err(reason);
    }
    let with_schema = |operator| Rc::new(OperatorNode::with_schema(operator, node.schema.clone()));
    let result = match operator {
        Operator::NonASAP(NonASAPOp::Scan {
            source,
            predicates,
            schema,
        }) => {
            let (joins, kept) = split(
                predicates
                    .iter()
                    .flat_map(|p| p.0.conjuncts().into_iter().cloned())
                    .collect(),
                &schema,
                holes,
            );
            let predicates = match joins.is_empty() {
                true => predicates,
                false => kept.into_iter().map(Predicate).collect(),
            };
            let scan = with_schema(Operator::NonASAP(NonASAPOp::Scan {
                source,
                predicates,
                schema,
            }));
            joined(scan, joins, holes)
        }
        Operator::NonASAP(NonASAPOp::Filter { pred, child }) => {
            let (joins, kept) = split(
                pred.0.conjuncts().into_iter().cloned().collect(),
                &child.schema,
                holes,
            );
            let joined = joined(child, joins, holes);
            match kept.len() {
                0 => joined,
                _ => with_schema(Operator::NonASAP(NonASAPOp::Filter {
                    pred: Predicate(ScalarExpr::conjunction(kept)),
                    child: joined,
                })),
            }
        }
        Operator::NonASAP(NonASAPOp::Aggregate {
            reduction,
            measures,
            output_names,
            filters,
            having: Some(having),
            child,
        }) => {
            let (joins, kept) = split(
                having.0.conjuncts().into_iter().cloned().collect(),
                &node.schema,
                holes,
            );
            let aggregate = with_schema(Operator::NonASAP(NonASAPOp::Aggregate {
                reduction,
                measures,
                output_names,
                filters,
                having: (!kept.is_empty()).then(|| Predicate(ScalarExpr::conjunction(kept))),
                child,
            }));
            joined(aggregate, joins, holes)
        }
        operator => with_schema(operator),
    };
    rewritten.insert(Rc::as_ptr(node), result.clone());
    Ok(result)
}

/// One placeholder conjunct turned into a join: the hole (by index), the
/// join kind, and the predicate over `left ++ relation`, with the
/// relation's column standing where the placeholder stood.
struct HoleJoin {
    hole: usize,
    kind: JoinKind,
    /// The expression compared with the hole, over the left input.
    compared: ScalarExpr,
    op: CompareOpKind,
    /// Whether the hole was the left operand (`$T < bytes`).
    hole_on_left: bool,
}

/// `exprs`, conjuncts over `input`, split into the ones that are a
/// comparison or IN list with one hole's placeholders, as joins, and the
/// others. `x NOT IN $Y` also keeps `x IS NOT NULL` when `x` may be NULL:
/// SQL drops such a row, which an anti-join on `x = Y.y` would keep.
fn split(
    exprs: Vec<ScalarExpr>,
    input: &Schema,
    holes: &[RowHole],
) -> (Vec<HoleJoin>, Vec<ScalarExpr>) {
    let mut joins = Vec::new();
    let mut kept = Vec::new();
    for expr in exprs {
        match hole_join(&expr, holes) {
            Some(join) => {
                let nullable = match &join.compared {
                    ScalarExpr::Column(index) => {
                        input.fields.get(*index).is_none_or(|f| f.nullable)
                    }
                    _ => true,
                };
                if join.kind == JoinKind::Anti && nullable {
                    kept.push(ScalarExpr::IsNotNull(Box::new(join.compared.clone())));
                }
                joins.push(join);
            }
            None => kept.push(expr),
        }
    }
    (joins, kept)
}

/// The one hole of `holes` whose placeholders `matches` accepts; `None` when
/// none does, or several do (two Int64 placeholders a cast to Float64
/// made equal), which leaves the conjunct a placeholder and the query
/// unsupported.
fn the_hole(holes: &[RowHole], matches: impl Fn(&RowHole) -> bool) -> Option<usize> {
    let mut found = (0..holes.len()).filter(|&index| matches(&holes[index]));
    let first = found.next()?;
    found.next().is_none().then_some(first)
}

fn hole_join(expr: &ScalarExpr, holes: &[RowHole]) -> Option<HoleJoin> {
    let holds = |e: &ScalarExpr| holes.iter().any(|hole| contains_placeholder(e, hole));
    match expr {
        ScalarExpr::InList {
            expr: compared,
            list,
            negated,
        } => {
            let hole = the_hole(holes, |hole| {
                !list.is_empty() && list.iter().all(|item| hole.is_placeholder(item))
            })?;
            (!holds(compared)).then(|| HoleJoin {
                hole,
                kind: if *negated {
                    JoinKind::Anti
                } else {
                    JoinKind::Semi
                },
                compared: (**compared).clone(),
                op: CompareOpKind::Eq,
                hole_on_left: false,
            })
        }
        ScalarExpr::Compare {
            left, op, right, ..
        } => {
            let on = |side: &ScalarExpr| the_hole(holes, |hole| hole.is_placeholder(side));
            let (hole, compared, hole_on_left) = match (on(left), on(right)) {
                (None, Some(hole)) => (hole, left, false),
                (Some(hole), None) => (hole, right, true),
                _ => return None,
            };
            (!holds(compared)).then(|| HoleJoin {
                hole,
                kind: JoinKind::Semi,
                compared: (**compared).clone(),
                op: op.clone(),
                hole_on_left,
            })
        }
        _ => None,
    }
}

/// `left` under one join per `joins`, innermost first.
fn joined(left: Rc<OperatorNode>, joins: Vec<HoleJoin>, holes: &mut [RowHole]) -> Rc<OperatorNode> {
    joins.into_iter().fold(left, |left, join| {
        let hole = &mut holes[join.hole];
        if hole.column.is_none() {
            hole.column = match &join.compared {
                ScalarExpr::Column(index) => left.schema.fields.get(*index).map(|f| f.name.clone()),
                _ => None,
            };
        }
        let relation_column = ScalarExpr::Column(left.schema.fields.len());
        let (lhs, rhs) = match join.hole_on_left {
            true => (relation_column, join.compared),
            false => (join.compared, relation_column),
        };
        let schema = left.schema.clone();
        Rc::new(OperatorNode::with_schema(
            Operator::NonASAP(NonASAPOp::Join {
                kind: join.kind,
                pred: Predicate(ScalarExpr::Compare {
                    left: Box::new(lhs),
                    op: join.op,
                    right: Box::new(rhs),
                    semantics: ExprSemantics::Sql,
                }),
                left,
                right: hole.relation(),
            }),
            schema,
        ))
    })
}

fn contains_placeholder(expr: &ScalarExpr, hole: &RowHole) -> bool {
    hole.is_placeholder(expr)
        || expr
            .children()
            .into_iter()
            .any(|child| contains_placeholder(child, hole))
}

/// Whether any scalar expression in `root`'s tree still holds a
/// placeholder of `holes`.
fn holds_a_placeholder(root: &Rc<OperatorNode>, holes: &[RowHole]) -> bool {
    super::scalar_exprs_of(root)
        .into_iter()
        .any(|expr| holes.iter().any(|hole| contains_placeholder(expr, hole)))
}

/// One tree from the alternatives `roots` of a choice: equal to each
/// everywhere but at slot positions, which hold `Slot::Hole(choice)`, with
/// each alternative's value there. Nodes whose schema differs between the
/// alternatives (a column named after the slot's value) get the schema
/// derived with the hole. Fails when the alternatives differ elsewhere, or
/// differently at two slots (two choices in one query).
fn anti_unify(
    roots: &[Rc<OperatorNode>],
    choice: &HoleId,
) -> Result<(Rc<OperatorNode>, Vec<HoleValue>), String> {
    let trees: Vec<Value> = roots
        .iter()
        .map(|root| serde_json::to_value(root.as_ref()).expect("an IR node serializes"))
        .collect();
    let mut merged = trees[0].clone();
    let mut unify = AntiUnification {
        choice,
        values: None,
        schema_nodes: Vec::new(),
        failure: None,
    };
    unify.walk(&trees, &mut merged, String::new());
    if let Some(reason) = unify.failure {
        return Err(reason);
    }
    let values = unify
        .values
        .ok_or("the alternatives of the choice are equal")?;
    unify.schema_nodes.sort();
    unify.schema_nodes.dedup();
    // Deepest first, so a parent derives over its children's new schemas.
    unify
        .schema_nodes
        .sort_by_key(|pointer| std::cmp::Reverse(pointer.matches('/').count()));
    for pointer in unify.schema_nodes {
        let node_json = merged.pointer(&pointer).expect("a node").clone();
        let node: OperatorNode = serde_json::from_value(node_json).map_err(|e| e.to_string())?;
        let derived = OperatorNode::new(node.operator).map_err(|e| e.to_string())?;
        *merged
            .pointer_mut(&format!("{pointer}/schema"))
            .expect("a schema") =
            serde_json::to_value(&derived.schema).expect("a schema serializes");
    }
    let root: OperatorNode = serde_json::from_value(merged).map_err(|e| e.to_string())?;
    Ok((Rc::new(root), values))
}

/// The walk of [`anti_unify`].
struct AntiUnification<'a> {
    choice: &'a HoleId,
    /// Each alternative's value at the slots found so far.
    values: Option<Vec<HoleValue>>,
    /// The JSON pointers of the nodes whose schema differs.
    schema_nodes: Vec<String>,
    failure: Option<String>,
}

impl AntiUnification<'_> {
    fn walk(&mut self, trees: &[Value], merged: &mut Value, pointer: String) {
        if self.failure.is_some() || trees.iter().all(|tree| *tree == trees[0]) {
            return;
        }
        // A name after the slot's value (a schema field, a default output
        // name): the default name and the schema derived with the hole.
        if let Some(node) = pointer.strip_suffix("/schema") {
            self.schema_nodes.push(node.to_string());
            return;
        }
        if let Some((names, _)) = pointer.rsplit_once('/') {
            if let Some(node) = names.strip_suffix("/output_names") {
                let node = node.rsplit_once("/operator").map_or(node, |(node, _)| node);
                self.schema_nodes.push(node.to_string());
                *merged = Value::String(String::new());
                return;
            }
        }
        match &trees[0] {
            Value::Object(first)
                if trees.iter().all(|tree| {
                    tree.as_object()
                        .is_some_and(|object| object.keys().eq(first.keys()))
                }) =>
            {
                for key in first.keys() {
                    let children: Vec<Value> = trees.iter().map(|tree| tree[key].clone()).collect();
                    let at = format!("{pointer}/{key}");
                    match slot_values(&children, &pointer, first, key) {
                        Some(values) if children.iter().any(|child| *child != children[0]) => {
                            match &self.values {
                                Some(seen) if *seen != values => {
                                    self.failure =
                                        Some("a query with more than one choice".to_string());
                                }
                                _ => self.values = Some(values),
                            }
                            merged[key] = serde_json::json!({ "hole": self.choice.0 });
                        }
                        _ => self.walk(&children, &mut merged[key], at),
                    }
                }
            }
            Value::Array(first)
                if trees.iter().all(|tree| {
                    tree.as_array()
                        .is_some_and(|array| array.len() == first.len())
                }) =>
            {
                for index in 0..first.len() {
                    let children: Vec<Value> =
                        trees.iter().map(|tree| tree[index].clone()).collect();
                    self.walk(&children, &mut merged[index], format!("{pointer}/{index}"));
                }
            }
            _ => {
                self.failure = Some(
                    if pointer.contains("/measures/") || pointer.contains("/reduction") {
                        "the output schema depends on the choice"
                    } else {
                        "the alternatives differ outside a slot position"
                    }
                    .to_string(),
                );
            }
        }
    }
}

/// Each alternative's value of field `key` of `object` (at `pointer`) when
/// the field is a slot position: a time range's `range`, a limit's `n`, a
/// quantile measure's `q` or a top-k measure's `k`; `None` elsewhere.
fn slot_values(
    values: &[Value],
    pointer: &str,
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Option<Vec<HoleValue>> {
    let kind = object.get("kind").and_then(Value::as_str);
    let value = |value: &Value| -> Option<HoleValue> {
        match (key, kind) {
            ("range", _) if pointer.ends_with("/TimeRange") => Some(HoleValue::WindowRange(
                serde_json::from_value::<Duration>(value.clone()).ok()?,
            )),
            ("n", _) if pointer.ends_with("/Limit") => {
                Some(HoleValue::RowCount(usize::try_from(value.as_u64()?).ok()?))
            }
            ("q", Some("quantile")) => Some(HoleValue::QuantileLevel(value.as_f64()?)),
            ("k", Some("top_k")) => {
                Some(HoleValue::RowCount(usize::try_from(value.as_u64()?).ok()?))
            }
            _ => None,
        }
    };
    values.iter().map(value).collect()
}
